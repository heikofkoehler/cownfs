//! Reader pins (plan step 2b; design "Readers and garbage collection").
//!
//! A reader that uses an older generation than the head (a read
//! replica, a backup) writes `pins/<node-id>` naming the lowest
//! generation it still reads, and refreshes it. The owner never deletes
//! a segment that died after the lowest live pin, and never trims a
//! manifest at or above it. A pin protects every generation from its
//! own upward: a segment some generation `h >= p` uses died after `h`,
//! so after `p` too.
//!
//! A pin carries an expiry time; one past it is ignored (the reader
//! crashed). Heartbeat-based expiry comes with phase 3.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use crate::gc::now_secs;
use crate::keys::VolumeKeys;
use crate::Bucket;

const PIN_MAGIC: &str = "cowpin1";

/// One reader's pin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pin {
    pub node: String,
    pub generation: u64,
    /// Wall-clock seconds after which the pin no longer counts.
    pub expires_secs: u64,
}

impl Pin {
    pub fn encode(&self) -> Vec<u8> {
        format!(
            "{PIN_MAGIC} {} {} {}\n",
            self.node, self.generation, self.expires_secs
        )
        .into_bytes()
    }

    pub fn decode(raw: &[u8]) -> io::Result<Self> {
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "malformed pin");
        let text = std::str::from_utf8(raw).map_err(|_| bad())?;
        let mut it = text.split_whitespace();
        if it.next() != Some(PIN_MAGIC) {
            return Err(bad());
        }
        let node = it.next().ok_or_else(bad)?.to_string();
        let generation = it.next().and_then(|g| g.parse().ok()).ok_or_else(bad)?;
        let expires_secs = it.next().and_then(|g| g.parse().ok()).ok_or_else(bad)?;
        if it.next().is_some() {
            return Err(bad());
        }
        Ok(Self {
            node,
            generation,
            expires_secs,
        })
    }
}

/// Write (or move) `node`'s pin to `generation`, valid for `ttl`.
pub fn write_pin(
    bucket: &dyn Bucket,
    keys: &VolumeKeys,
    node: &str,
    generation: u64,
    ttl: Duration,
) -> io::Result<()> {
    let key = keys.pin(node)?;
    let pin = Pin {
        node: node.to_string(),
        generation,
        expires_secs: now_secs() + ttl.as_secs().max(1),
    };
    bucket.put(&key, pin.encode())
}

pub fn remove_pin(bucket: &dyn Bucket, keys: &VolumeKeys, node: &str) -> io::Result<()> {
    bucket.delete(&keys.pin(node)?)
}

/// Every pin of the volume that has not expired at `now_secs`.
/// Malformed pins count as generation 0 (protect everything): a reader
/// newer than this code may have written them.
pub fn live_pins(bucket: &dyn Bucket, keys: &VolumeKeys, now_secs: u64) -> io::Result<Vec<Pin>> {
    let mut pins = Vec::new();
    for key in bucket.list_after(&keys.pins_dir(), None)? {
        let Some(raw) = bucket.get(&key)? else {
            continue;
        };
        match Pin::decode(&raw) {
            Ok(p) if p.expires_secs >= now_secs => pins.push(p),
            Ok(_) => {}
            Err(_) => pins.push(Pin {
                node: key,
                generation: 0,
                expires_secs: u64::MAX,
            }),
        }
    }
    Ok(pins)
}

/// The lowest generation a live reader holds, if any.
pub fn min_pin(bucket: &dyn Bucket, keys: &VolumeKeys) -> io::Result<Option<u64>> {
    Ok(live_pins(bucket, keys, now_secs())?
        .iter()
        .map(|p| p.generation)
        .min())
}

/// A pin that is removed when dropped.
pub struct PinGuard {
    bucket: Arc<dyn Bucket>,
    keys: VolumeKeys,
    node: String,
}

impl PinGuard {
    pub fn new(bucket: Arc<dyn Bucket>, keys: VolumeKeys, node: &str) -> Self {
        Self {
            bucket,
            keys,
            node: node.to_string(),
        }
    }

    pub fn set(&self, generation: u64, ttl: Duration) -> io::Result<()> {
        write_pin(
            self.bucket.as_ref(),
            &self.keys,
            &self.node,
            generation,
            ttl,
        )
    }
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        let _ = remove_pin(self.bucket.as_ref(), &self.keys, &self.node);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemObjectStore;

    #[test]
    fn pins_roundtrip_expire_and_drop() {
        let p = Pin {
            node: "r1".into(),
            generation: 7,
            expires_secs: 99,
        };
        assert_eq!(Pin::decode(&p.encode()).unwrap(), p);
        assert!(Pin::decode(b"cowpin1 r1 7").is_err());
        assert!(Pin::decode(b"nope r1 7 9").is_err());

        let b: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let k = VolumeKeys::new("r", "v").unwrap();
        assert_eq!(min_pin(b.as_ref(), &k).unwrap(), None);
        let g = PinGuard::new(b.clone(), k.clone(), "r1");
        g.set(12, Duration::from_secs(60)).unwrap();
        write_pin(b.as_ref(), &k, "r2", 9, Duration::from_secs(60)).unwrap();
        assert_eq!(min_pin(b.as_ref(), &k).unwrap(), Some(9));
        // Expired pins do not count; malformed ones protect everything.
        b.put(
            &k.pin("r2").unwrap(),
            Pin {
                node: "r2".into(),
                generation: 1,
                expires_secs: 5,
            }
            .encode(),
        )
        .unwrap();
        assert_eq!(min_pin(b.as_ref(), &k).unwrap(), Some(12));
        b.put(&k.pin("r3").unwrap(), b"garbage".to_vec()).unwrap();
        assert_eq!(min_pin(b.as_ref(), &k).unwrap(), Some(0));
        b.delete(&k.pin("r3").unwrap()).unwrap();
        drop(g);
        assert_eq!(min_pin(b.as_ref(), &k).unwrap(), None);
    }
}
