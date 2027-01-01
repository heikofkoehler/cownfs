//! The duplicate request cache: the replies to the last COMPOUNDs of every
//! client, for all connections and volumes of a server.
//!
//! A client whose connection breaks sends what is unanswered again on a new
//! one, byte for byte. A change must not run a second time then: the repeated
//! RENAME would fail although the first one worked. So a repeated call gets
//! the reply of the first one, if that one still runs when it is done.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::server::lock_recover;

/// Parts of the table with a lock of their own. The address of a client
/// chooses one.
const SHARDS: usize = 64;

/// About what an entry and a client take in memory besides the reply and the
/// credential.
const ENTRY: usize = 200;
const CLIENT: usize = 200;

/// What the cache may hold.
#[derive(Debug, Clone)]
pub struct DrcLimits {
    /// Bytes per client address. Its newest reply stays even if it is larger.
    pub per_client: usize,
    /// Bytes of all clients. Each of the 64 parts has an equal share.
    pub total: usize,
    /// How long a reply is kept. Longer than a lease, because a client may
    /// take that long to come back. Not much longer: a client that starts
    /// with the same xids each time must not get an old reply for a new call.
    pub keep: Duration,
}

impl Default for DrcLimits {
    fn default() -> Self {
        DrcLimits {
            per_client: 256 * 1024,
            total: 64 * 1024 * 1024,
            keep: Duration::from_secs(120),
        }
    }
}

/// What makes two calls of one client address the same call. The credential
/// is compared as it is and not by a sum: whatever else may go wrong, nobody
/// gets the reply of another user.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CallId {
    xid: u32,
    /// Length and sum of everything behind the credential.
    len: usize,
    sum: u64,
    cred: Arc<[u8]>,
}

/// What a repeated call wants to know of the first one: its reply, or None if
/// it was forgotten.
type Then = Box<dyn FnOnce(Option<Arc<[u8]>>) + Send>;

/// A call that runs, or whose reply waits.
#[derive(Default)]
struct Run(Mutex<RunState>);

#[derive(Default)]
struct RunState {
    /// How it ended.
    over: Option<Option<Arc<[u8]>>>,
    /// The repeated calls.
    then: Vec<Then>,
}

enum State {
    Running(Arc<Run>),
    /// The reply with its record mark.
    Done(Arc<[u8]>),
}

/// Never without a call.
struct Client {
    calls: HashMap<CallId, State>,
    /// The calls that are done and when they were, oldest first.
    done: VecDeque<(CallId, Instant)>,
    /// Of what is done, and [`CLIENT`]. Calls that run are limited by the
    /// connections and by the replies that may wait.
    bytes: usize,
}

impl Client {
    /// Forget the oldest reply. Returns how many bytes that frees.
    fn evict(&mut self) -> usize {
        let Some((id, _)) = self.done.pop_front() else {
            return 0;
        };
        let Some(State::Done(reply)) = self.calls.remove(&id) else {
            unreachable!("a call that is done has a reply");
        };
        let size = size(&id, &reply);
        self.bytes -= size;
        size
    }

    /// Forget what is older than `keep`. Returns how many bytes that frees.
    fn expire(&mut self, now: Instant, keep: Duration) -> usize {
        let mut freed = 0;
        let old = |at: &Instant| now.saturating_duration_since(*at) >= keep;
        while self.done.front().is_some_and(|(_, at)| old(at)) {
            freed += self.evict();
        }
        freed
    }
}

fn size(id: &CallId, reply: &[u8]) -> usize {
    reply.len() + id.cred.len() + ENTRY
}

#[derive(Default)]
struct Shard {
    clients: HashMap<IpAddr, Client>,
    /// Of all clients.
    bytes: usize,
}

impl Shard {
    /// Get down to `max` bytes: first what is too old, then the oldest reply
    /// of whoever has most. Returns how many replies the limit cost.
    fn shrink(&mut self, max: usize, now: Instant, keep: Duration) -> u64 {
        let Shard { clients, bytes } = self;
        clients.retain(|_, c| {
            *bytes -= c.expire(now, keep);
            let used = !c.calls.is_empty();
            if !used {
                *bytes -= c.bytes;
            }
            used
        });
        let mut evicted = 0;
        while *bytes > max {
            let some = clients.iter_mut().filter(|(_, c)| !c.done.is_empty());
            let Some((&ip, most)) = some.max_by_key(|(_, c)| c.bytes) else {
                break;
            };
            *bytes -= most.evict();
            evicted += 1;
            if most.calls.is_empty() {
                *bytes -= most.bytes;
                clients.remove(&ip);
            }
        }
        evicted
    }
}

/// The numbers for the metrics.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DrcNumbers {
    /// Repeated calls that got the reply of one that was done.
    pub done: u64,
    /// Repeated calls that got the reply of one that still ran.
    pub running: u64,
    /// Replies forgotten because of a limit in bytes.
    pub evicted: u64,
    /// Bytes held now.
    pub bytes: usize,
}

/// See the module.
pub struct ReplyCache {
    shards: Box<[Mutex<Shard>]>,
    /// Secret, so that nobody can look for calls with the same sum.
    key: RandomState,
    limits: DrcLimits,
    done: AtomicU64,
    running: AtomicU64,
    evicted: AtomicU64,
}

/// What to do with a call.
pub enum Claimed {
    /// Run it.
    Run(Claim),
    /// It ran already: this is the reply.
    Reply(Arc<[u8]>),
    /// It runs, on this or another connection.
    Running(Follow),
}

/// A repeated call whose first one runs.
pub struct Follow {
    cache: Arc<ReplyCache>,
    run: Arc<Run>,
}

impl Follow {
    /// Call `f` with the reply once there is one, or with None once the first
    /// call is forgotten: then this one has not run either, and the client has
    /// to send it again. `f` is called once, here or by whoever ends the first
    /// call. It must not block.
    pub fn then(self, f: impl FnOnce(Option<Arc<[u8]>>) + Send + 'static) {
        let Follow { cache, run } = self;
        let f = move |reply: Option<Arc<[u8]>>| {
            if reply.is_some() {
                cache.running.fetch_add(1, Relaxed);
            }
            f(reply);
        };
        let mut state = lock_recover(&run.0);
        match state.over.clone() {
            None => state.then.push(Box::new(f)),
            Some(reply) => {
                drop(state);
                f(reply);
            }
        }
    }
}

enum Look {
    Mine(Arc<Run>),
    Running(Arc<Run>),
    Done(Arc<[u8]>),
}

impl Default for ReplyCache {
    fn default() -> Self {
        Self::new(DrcLimits::default())
    }
}

impl ReplyCache {
    pub fn new(limits: DrcLimits) -> Self {
        ReplyCache {
            shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
            key: RandomState::new(),
            limits,
            done: AtomicU64::new(0),
            running: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
        }
    }

    /// `cred` and `rest` are those of [`crate::rpc::Call`].
    pub fn id(&self, xid: u32, cred: (u32, &[u8]), rest: &[u8]) -> CallId {
        let mut sum = self.key.build_hasher();
        sum.write(rest);
        let (flavor, body) = cred;
        CallId {
            xid,
            len: rest.len(),
            sum: sum.finish(),
            cred: [&flavor.to_be_bytes(), body].concat().into(),
        }
    }

    /// Ask to run the call `id` of the client `ip`. Does not wait.
    pub fn claim(self: &Arc<Self>, ip: IpAddr, id: CallId) -> Claimed {
        let ip = ip.to_canonical();
        let cache = Arc::clone(self);
        match self.look(ip, &id, Instant::now()) {
            Look::Mine(run) => Claimed::Run(Claim {
                cache,
                ip,
                id,
                run,
                ended: false,
            }),
            Look::Done(reply) => {
                self.done.fetch_add(1, Relaxed);
                Claimed::Reply(reply)
            }
            Look::Running(run) => Claimed::Running(Follow { cache, run }),
        }
    }

    fn shard(&self, ip: IpAddr) -> MutexGuard<'_, Shard> {
        lock_recover(&self.shards[self.key.hash_one(ip) as usize % SHARDS])
    }

    /// Find the call or enter it as one that runs, in one step: of two that
    /// are the same, one gets [`Look::Mine`].
    fn look(&self, ip: IpAddr, id: &CallId, now: Instant) -> Look {
        let mut shard = self.shard(ip);
        let Shard { clients, bytes } = &mut *shard;
        let client = clients.entry(ip).or_insert_with(|| {
            *bytes += CLIENT;
            Client {
                calls: HashMap::new(),
                done: VecDeque::new(),
                bytes: CLIENT,
            }
        });
        *bytes -= client.expire(now, self.limits.keep);
        match client.calls.get(id) {
            Some(State::Done(reply)) => Look::Done(Arc::clone(reply)),
            Some(State::Running(run)) => Look::Running(Arc::clone(run)),
            None => {
                let run = Arc::<Run>::default();
                let state = State::Running(Arc::clone(&run));
                client.calls.insert(id.clone(), state);
                Look::Mine(run)
            }
        }
    }

    pub fn numbers(&self) -> DrcNumbers {
        DrcNumbers {
            done: self.done.load(Relaxed),
            running: self.running.load(Relaxed),
            evicted: self.evicted.load(Relaxed),
            bytes: self.shards.iter().map(|s| lock_recover(s).bytes).sum(),
        }
    }
}

/// The right to run a call. Dropped without [`Self::finish`], also by a
/// panic, the call is forgotten: it may run again. It may go to another
/// thread, and the connection that the call came in on may be gone.
pub struct Claim {
    cache: Arc<ReplyCache>,
    ip: IpAddr,
    id: CallId,
    run: Arc<Run>,
    ended: bool,
}

impl Claim {
    /// Remember `reply`, with its record mark. Only for a reply that may be
    /// sent, and before it is: a client that loses it must find it here.
    pub fn finish(mut self, reply: Arc<[u8]>) {
        self.end(Some(reply), Instant::now());
    }

    fn end(&mut self, reply: Option<Arc<[u8]>>, now: Instant) {
        if std::mem::replace(&mut self.ended, true) {
            return;
        }
        let limits = &self.cache.limits;
        let mut shard = self.cache.shard(self.ip);
        let Shard { clients, bytes } = &mut *shard;
        let client = clients.get_mut(&self.ip).expect("it has a call that runs");
        if let Some(reply) = &reply {
            let size = size(&self.id, reply);
            let done = State::Done(Arc::clone(reply));
            client.calls.insert(self.id.clone(), done);
            client.done.push_back((self.id.clone(), now));
            client.bytes += size;
            *bytes += size;
            let mut evicted = 0;
            while client.bytes > limits.per_client && client.done.len() > 1 {
                *bytes -= client.evict();
                evicted += 1;
            }
            let max = limits.total / SHARDS;
            if *bytes > max {
                evicted += shard.shrink(max, now, limits.keep);
            }
            self.cache.evicted.fetch_add(evicted, Relaxed);
        } else {
            client.calls.remove(&self.id);
            if client.calls.is_empty() {
                *bytes -= client.bytes;
                clients.remove(&self.ip);
            }
        }
        drop(shard);
        // A call that saw this one run, but did not say yet what it wants,
        // finds the end in `over`.
        let mut state = lock_recover(&self.run.0);
        state.over = Some(reply.clone());
        let then = std::mem::take(&mut state.then);
        drop(state);
        then.into_iter().for_each(|f| f(reply.clone()));
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.end(None, Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::mpsc;

    const KEEP: Duration = Duration::from_secs(120);

    fn cache(per_client: usize, total: usize) -> Arc<ReplyCache> {
        Arc::new(ReplyCache::new(DrcLimits {
            per_client,
            total,
            keep: KEEP,
        }))
    }

    fn ip(n: u32) -> IpAddr {
        IpAddr::V4(n.into())
    }

    fn id(xid: u32) -> CallId {
        CallId {
            xid,
            len: 0,
            sum: 0,
            cred: [1, 2, 3].into(),
        }
    }

    /// Run the call `xid` with a reply of `len` bytes.
    fn run(c: &Arc<ReplyCache>, n: u32, xid: u32, len: usize, now: Instant) {
        let Look::Mine(run) = c.look(ip(n), &id(xid), now) else {
            panic!("{xid} is there already");
        };
        let mut claim = Claim {
            cache: Arc::clone(c),
            ip: ip(n),
            id: id(xid),
            run,
            ended: false,
        };
        claim.end(Some(vec![xid as u8; len].into()), now);
        check(c);
    }

    /// The xids a client would get a reply for, oldest first.
    fn has(c: &ReplyCache, n: u32) -> Vec<u32> {
        let shard = c.shard(ip(n));
        let client = shard.clients.get(&ip(n));
        client.map_or(Vec::new(), |c| c.done.iter().map(|(i, _)| i.xid).collect())
    }

    /// The bytes counted are those of the entries, and no client is empty.
    fn check(c: &ReplyCache) {
        for shard in &c.shards {
            let shard = shard.lock().unwrap();
            let mut all = 0;
            for client in shard.clients.values() {
                let (mut done, mut bytes) = (0, CLIENT);
                for (id, state) in &client.calls {
                    if let State::Done(reply) = state {
                        done += 1;
                        bytes += size(id, reply);
                    }
                }
                assert!(!client.calls.is_empty());
                assert_eq!((done, bytes), (client.done.len(), client.bytes));
                all += bytes;
            }
            assert_eq!(all, shard.bytes);
        }
    }

    fn is_mine(c: Claimed) -> Claim {
        match c {
            Claimed::Run(claim) => claim,
            Claimed::Reply(_) => panic!("a reply"),
            Claimed::Running(_) => panic!("it runs"),
        }
    }

    #[test]
    fn a_client_has_a_limit() {
        let c = cache(10 * 1024, 1 << 30);
        let now = Instant::now();
        for xid in 0..100 {
            run(&c, 1, xid, 100, now);
        }
        // 10 KiB hold 33 entries of 303 bytes and the client itself.
        assert_eq!(has(&c, 1), (67..100).collect::<Vec<_>>());
        assert_eq!(c.numbers().evicted, 67);
        // The newest stays, even if it is too large by itself.
        run(&c, 1, 100, 20 * 1024, now);
        assert_eq!(has(&c, 1), [100]);
        run(&c, 1, 101, 1, now);
        assert_eq!(has(&c, 1), [101]);
        // Nobody else paid for that.
        run(&c, 2, 0, 1, now);
        run(&c, 1, 102, 20 * 1024, now);
        assert_eq!(has(&c, 2), [0]);
    }

    #[test]
    fn all_clients_together_have_a_limit() {
        let total = 4 * 1024 * 1024;
        let c = cache(256 * 1024, total);
        let now = Instant::now();
        // One that has much pays for the others first.
        for xid in 0..200 {
            run(&c, 0, xid, 100, now);
        }
        for n in 1..10_000 {
            for xid in 0..3 {
                run(&c, n, xid, 100, now);
            }
        }
        assert!(c.numbers().bytes <= total);
        assert!(c.numbers().bytes > total / 2);
        assert!(has(&c, 0).len() <= 3);
        // Larger than the share of a shard: not kept, and no limit is broken.
        run(&c, 1, 9, total, now);
        assert!(has(&c, 1).is_empty());
        assert!(c.numbers().bytes <= total);
    }

    #[test]
    fn a_reply_is_kept_for_a_time() {
        let c = cache(1 << 20, 1 << 30);
        let start = Instant::now();
        run(&c, 1, 1, 10, start);
        run(&c, 1, 2, 10, start + KEEP / 2);
        let found = |xid, at| match c.look(ip(1), &id(xid), at) {
            Look::Done(r) => r.len() == 10,
            _ => false,
        };
        let last = start + KEEP - Duration::from_millis(1);
        assert!(found(1, last) && found(2, last));
        assert!(!found(1, start + KEEP));
        assert!(found(2, start + KEEP));
        check(&c);
    }

    /// Clients that never come back are forgotten when the room is needed.
    #[test]
    fn old_replies_go_first() {
        let c = cache(1 << 20, SHARDS * 2000);
        let start = Instant::now();
        let shard = |n| c.key.hash_one(ip(n)) as usize % SHARDS;
        let mut same = (1..).filter(|&n| shard(n) == shard(0));
        let (a, b) = (same.next().unwrap(), same.next().unwrap());
        run(&c, a, 1, 700, start);
        run(&c, b, 1, 10, start + KEEP);
        run(&c, b, 2, 10, start + KEEP);
        run(&c, b, 3, 400, start + KEEP);
        assert!(has(&c, a).is_empty());
        assert_eq!(has(&c, b), [1, 2, 3]);
        assert_eq!(c.numbers().evicted, 0);
        assert!(!c.shard(ip(a)).clients.contains_key(&ip(a)));
    }

    #[test]
    fn another_call_is_another_call() {
        let c = cache(1 << 20, 1 << 30);
        let one = id(1);
        is_mine(c.claim(ip(1), one.clone())).finish(b"one"[..].into());
        let others = [
            CallId {
                xid: 2,
                ..one.clone()
            },
            CallId {
                len: 1,
                ..one.clone()
            },
            CallId {
                sum: 1,
                ..one.clone()
            },
            CallId {
                cred: [1, 2, 4].into(),
                ..one.clone()
            },
        ];
        for other in others {
            drop(is_mine(c.claim(ip(1), other)));
        }
        drop(is_mine(c.claim(ip(2), one.clone())));
        // The same address, written in the way of IPv6.
        let IpAddr::V4(v4) = ip(1) else { panic!() };
        let mapped = IpAddr::V6(v4.to_ipv6_mapped());
        assert!(matches!(c.claim(mapped, one), Claimed::Reply(r) if *r == *b"one"));
        check(&c);
    }

    /// What to send to a repeated call, and how often it was told.
    fn follow(c: &Arc<ReplyCache>, xid: u32) -> mpsc::Receiver<Option<Arc<[u8]>>> {
        let (tx, rx) = mpsc::channel();
        match c.claim(ip(1), id(xid)) {
            Claimed::Running(f) => f.then(move |reply| tx.send(reply).unwrap()),
            _ => panic!("it does not run"),
        }
        rx
    }

    /// Everyone who asks while a call runs gets its reply. If there is none,
    /// they learn that, and the call may run again.
    #[test]
    fn repeated_calls_learn_the_end() {
        let c = cache(1 << 20, 1 << 30);
        for reply in [None, Some(&b"reply"[..])] {
            let first = is_mine(c.claim(ip(1), id(1)));
            let others: Vec<_> = (0..3).map(|_| follow(&c, 1)).collect();
            // One that looked before the end, and asks after it.
            let Claimed::Running(late) = c.claim(ip(1), id(1)) else {
                panic!("it does not run")
            };
            assert!(others.iter().all(|o| o.try_recv().is_err()));
            match reply {
                Some(r) => first.finish(r.into()),
                None => drop(first),
            }
            for o in others {
                assert_eq!(o.recv().unwrap().as_deref(), reply);
                assert!(o.recv().is_err(), "told twice");
            }
            let (tx, rx) = mpsc::channel();
            late.then(move |reply| tx.send(reply).unwrap());
            assert_eq!(rx.recv().unwrap().as_deref(), reply);
            check(&c);
        }
        assert_eq!((c.numbers().running, c.numbers().done), (4, 0));
        assert!(matches!(c.claim(ip(1), id(1)), Claimed::Reply(r) if *r == *b"reply"));
        assert_eq!(c.numbers().done, 1);
    }

    #[test]
    fn a_panic_ends_the_call() {
        let c = cache(1 << 20, 1 << 30);
        let claim = is_mine(c.claim(ip(1), id(1)));
        let other = follow(&c, 1);
        let thread = std::thread::spawn(move || {
            let _claim = claim;
            panic!("on purpose");
        });
        assert!(thread.join().is_err());
        assert_eq!(other.recv().unwrap(), None);
        assert_eq!(c.numbers().bytes, 0);
        drop(is_mine(c.claim(ip(1), id(1))));
    }

    /// Eight threads send the same few calls again and again, and some of the
    /// claims end on another thread. No call runs twice at a time, none runs
    /// again once it has a reply, and everyone who asks is told once.
    #[test]
    fn no_call_runs_twice() {
        const CALLS: usize = 4;
        for round in 0..300 {
            let c = cache(1 << 20, 1 << 30);
            let active: Arc<[AtomicUsize; CALLS]> = Arc::default();
            let replied: Arc<[AtomicUsize; CALLS]> = Arc::default();
            let asked = Arc::new(AtomicUsize::new(0));
            let told = Arc::new(AtomicUsize::new(0));
            let (tx, rx) = mpsc::channel::<(Claim, usize, bool)>();
            let ender = {
                let (active, replied) = (active.clone(), replied.clone());
                std::thread::spawn(move || {
                    for (claim, n, reply) in rx {
                        active[n].fetch_sub(1, SeqCst);
                        if reply {
                            replied[n].fetch_add(1, SeqCst);
                            claim.finish([n as u8].into());
                        }
                    }
                })
            };
            let threads: Vec<_> = (0..8)
                .map(|t| {
                    let (c, active, replied) = (c.clone(), active.clone(), replied.clone());
                    let (asked, told, tx) = (asked.clone(), told.clone(), tx.clone());
                    std::thread::spawn(move || {
                        for i in 0..40 {
                            let n = (i * (t + 1) + round) % CALLS;
                            match c.claim(ip(1), id(n as u32)) {
                                Claimed::Run(claim) => {
                                    assert_eq!(active[n].fetch_add(1, SeqCst), 0);
                                    assert_eq!(replied[n].load(SeqCst), 0);
                                    std::thread::yield_now();
                                    tx.send((claim, n, (i + t) % 3 == 0)).unwrap();
                                }
                                Claimed::Reply(r) => assert_eq!(*r, [n as u8]),
                                Claimed::Running(f) => {
                                    asked.fetch_add(1, SeqCst);
                                    let told = told.clone();
                                    f.then(move |r| {
                                        assert!(r.is_none_or(|r| *r == [n as u8]));
                                        told.fetch_add(1, SeqCst);
                                    });
                                }
                            }
                        }
                    })
                })
                .collect();
            drop(tx);
            for t in threads {
                t.join().unwrap();
            }
            ender.join().unwrap();
            assert_eq!(asked.load(SeqCst), told.load(SeqCst));
            check(&c);
        }
    }
}
