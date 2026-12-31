//! Throttling: rate limits per client address and per file, all off by
//! default.
//!
//! - **Per client address**: COMPOUNDs and written bytes per second. Every
//!   connection and mount of a host shares them.
//! - **Per file**: written bytes per second and WRITEs at a time.
//!
//! The rates are token buckets that hold one second's worth. A refusal
//! charges nothing and is answered with NFS4ERR_DELAY, never with
//! NFS4ERR_RESOURCE: the Linux client waits and repeats the first, and hands
//! the second to the application as an error.

use crate::server::lock_recover;
use crate::slot::FileKey;
use std::collections::HashMap;
use std::hash::Hash;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

/// Token bucket for rate limiting.
struct Bucket {
    tokens: f64,
    last: Instant,
}

/// The buckets of one limit. A key without a bucket has a full one.
struct Buckets<K> {
    rate: f64,
    /// Tokens in a full bucket: one second's worth, but room for one request.
    size: f64,
    map: HashMap<K, Bucket>,
    /// Sweep when the map has grown to this.
    next_sweep: usize,
}

const MIN_SWEEP: usize = 1024;

impl<K: Copy + Eq + Hash> Buckets<K> {
    fn new(rate: f64) -> Self {
        Buckets {
            rate,
            size: rate.max(1.0),
            map: HashMap::new(),
            next_sweep: MIN_SWEEP,
        }
    }

    /// What `amount` costs: at most a full bucket, or it would never pass.
    fn cost(&self, amount: u64) -> f64 {
        (amount as f64).min(self.size)
    }

    fn refill(&self, b: &Bucket, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(b.last).as_secs_f64();
        (b.tokens + elapsed * self.rate).min(self.size)
    }

    fn tokens(&self, key: K, now: Instant) -> f64 {
        self.map
            .get(&key)
            .map_or(self.size, |b| self.refill(b, now))
    }

    fn charge(&mut self, key: K, cost: f64, now: Instant) {
        if self.map.len() >= self.next_sweep && !self.map.contains_key(&key) {
            self.sweep(now);
        }
        let tokens = self.tokens(key, now) - cost;
        self.map.insert(key, Bucket { tokens, last: now });
    }

    /// Drop the buckets that are full by now. Nobody gains by this: a new
    /// bucket is full too.
    fn sweep(&mut self, now: Instant) {
        let mut map = std::mem::take(&mut self.map);
        map.retain(|_, b| self.refill(b, now) < self.size);
        self.map = map;
        self.next_sweep = MIN_SWEEP.max(2 * self.map.len());
    }
}

/// Throttle configuration. 0 means unlimited, for each limit.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ThrottleConfig {
    /// Max COMPOUNDs per second per client address, however many operations
    /// each has.
    pub client_ops_per_sec: f64,
    /// Max written bytes per second per client address.
    pub client_bytes_per_sec: f64,
    /// Max written bytes per second per file.
    pub file_bytes_per_sec: f64,
    /// Max WRITEs at a time per file.
    pub file_max_writers: usize,
}

/// The limit that refused a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Limit {
    ClientOps,
    ClientBytes,
    FileBytes,
    FileWriters,
}

/// The names of the limits in the metrics, in the order of [`Limit`].
const LIMIT_NAMES: [&str; 4] = ["client_ops", "client_bytes", "file_bytes", "file_writers"];

/// Throttle state.
pub struct Throttle {
    config: ThrottleConfig,
    // Locked in this order.
    client_ops: Mutex<Buckets<IpAddr>>,
    client_bytes: Mutex<Buckets<IpAddr>>,
    file_bytes: Mutex<Buckets<FileKey>>,
    /// Writers per file; no entry for none.
    file_writers: Mutex<HashMap<FileKey, usize>>,
    /// Refused requests, by [`Limit`].
    throttled: [AtomicU64; 4],
}

/// A WRITE that [`Throttle::admit_file`] let in. Its place among the file's
/// writers is free again when this is dropped.
pub struct WriterGuard<'a> {
    /// None: writers are not limited.
    place: Option<(&'a Throttle, FileKey)>,
}

impl Drop for WriterGuard<'_> {
    fn drop(&mut self) {
        let Some((throttle, file)) = self.place else {
            return;
        };
        let mut writers = lock_recover(&throttle.file_writers);
        if let Some(n) = writers.get_mut(&file) {
            *n -= 1;
            if *n == 0 {
                writers.remove(&file);
            }
        }
    }
}

impl Throttle {
    pub fn new(config: ThrottleConfig) -> Self {
        Throttle {
            client_ops: Mutex::new(Buckets::new(config.client_ops_per_sec)),
            client_bytes: Mutex::new(Buckets::new(config.client_bytes_per_sec)),
            file_bytes: Mutex::new(Buckets::new(config.file_bytes_per_sec)),
            file_writers: Mutex::new(HashMap::new()),
            throttled: Default::default(),
            config,
        }
    }

    fn refuse(&self, limit: Limit) -> Limit {
        self.throttled[limit as usize].fetch_add(1, Ordering::Relaxed);
        limit
    }

    /// Admit a whole COMPOUND that writes `write_bytes`, before any of it
    /// runs, and charge both limits of the client or neither.
    pub fn admit(&self, client: IpAddr, write_bytes: u64) -> Result<(), Limit> {
        let client = client.to_canonical();
        let mut ops =
            (self.config.client_ops_per_sec > 0.0).then(|| lock_recover(&self.client_ops));
        let mut bytes = (self.config.client_bytes_per_sec > 0.0 && write_bytes > 0)
            .then(|| lock_recover(&self.client_bytes));
        let now = Instant::now();
        if let Some(b) = &ops {
            if b.tokens(client, now) < b.cost(1) {
                return Err(self.refuse(Limit::ClientOps));
            }
        }
        if let Some(b) = &mut bytes {
            let cost = b.cost(write_bytes);
            if b.tokens(client, now) < cost {
                return Err(self.refuse(Limit::ClientBytes));
            }
            b.charge(client, cost, now);
        }
        if let Some(b) = &mut ops {
            let cost = b.cost(1);
            b.charge(client, cost, now);
        }
        Ok(())
    }

    /// Admit a WRITE of `bytes` to `file`: it is charged and counted as a
    /// writer until the guard is dropped, or neither.
    pub fn admit_file(&self, file: FileKey, bytes: u64) -> Result<WriterGuard<'_>, Limit> {
        let max_writers = self.config.file_max_writers;
        let mut rate = (self.config.file_bytes_per_sec > 0.0 && bytes > 0)
            .then(|| lock_recover(&self.file_bytes));
        let mut writers = (max_writers > 0).then(|| lock_recover(&self.file_writers));
        if let Some(w) = &writers {
            if w.get(&file).is_some_and(|n| *n >= max_writers) {
                return Err(self.refuse(Limit::FileWriters));
            }
        }
        if let Some(b) = &mut rate {
            let (cost, now) = (b.cost(bytes), Instant::now());
            if b.tokens(file, now) < cost {
                return Err(self.refuse(Limit::FileBytes));
            }
            b.charge(file, cost, now);
        }
        let place = writers.as_mut().map(|w| {
            *w.entry(file).or_insert(0) += 1;
            (self, file)
        });
        Ok(WriterGuard { place })
    }

    /// Forget the clients and files whose budget is full again. Called when
    /// a connection closes; one that connects again right away still finds
    /// what it has left.
    pub fn sweep(&self) {
        let now = Instant::now();
        lock_recover(&self.client_ops).sweep(now);
        lock_recover(&self.client_bytes).sweep(now);
        lock_recover(&self.file_bytes).sweep(now);
    }

    /// How many requests each limit refused.
    pub fn throttled(&self) -> [(&'static str, u64); 4] {
        std::array::from_fn(|i| (LIMIT_NAMES[i], self.throttled[i].load(Ordering::Relaxed)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Only full buckets go, and the map is swept as it grows.
    #[test]
    fn full_buckets_are_forgotten() {
        let start = Instant::now();
        let mut b = Buckets::new(10.0);
        b.charge(1u32, 10.0, start);
        b.charge(2, 1.0, start);
        b.sweep(start + Duration::from_millis(200));
        assert!(b.map.contains_key(&1), "1 has used up its budget");
        assert!(!b.map.contains_key(&2), "2 has a full bucket again");
        assert_eq!(b.tokens(1, start + Duration::from_millis(200)), 2.0);

        // A new client every 10 ms: the ones of the last second remain.
        for i in 0..100_000u32 {
            let now = start + Duration::from_millis(10 * u64::from(i));
            b.charge(i, 10.0, now);
            assert!(b.map.len() <= MIN_SWEEP + 1);
        }
    }
}
