//! What the opens of clients cost in memory, and that one OPEN or CLOSE costs
//! the same with a million others (v40-state-partitioning §4.1).
//!
//! ```text
//! cargo test --release -p churnfs-nfs --test open_state_scale -- \
//!     --include-ignored --nocapture
//! ```

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use churnfs_nfs::nfs4::StateId;
use churnfs_nfs::slot::FileKey;
use churnfs_nfs::state::{LockArgs, Locker, Modes, StateManager};

/// Counts what is allocated.
struct Counting;

static NOW: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        NOW.fetch_add(l.size(), Relaxed);
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        NOW.fetch_sub(l.size(), Relaxed);
        System.dealloc(p, l)
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// One test at a time: they share the counter and the clock.
static ALONE: Mutex<()> = Mutex::new(());

fn volume(n: u64) -> [u8; 16] {
    let mut id = [0xa5; 16];
    // Spread like the random IDs of real volumes.
    id[..8].copy_from_slice(&n.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_be_bytes());
    id
}

fn client(sm: &StateManager, n: u64) -> u64 {
    let (id, confirm) = sm.setclientid([1; 8], n.to_be_bytes().to_vec(), 0).unwrap();
    sm.confirm(id, confirm, 0).unwrap();
    id
}

/// The middle time of an OPEN, a look at the open, what a READ with its state ID
/// does for the lease, and its CLOSE, in nanoseconds, by a client that nobody else is, in volumes that have opens.
fn step_ns(sm: &StateManager, cid: u64, owner: &[u8]) -> [u128; 4] {
    let mut times: [Vec<u128>; 4] = Default::default();
    for i in 0..20_000u64 {
        let file = FileKey::live(volume(i % 1000), 1_000_000 + i);
        let seqid = 2 * i as u32;
        let t = Instant::now();
        let o = sm.open(seqid, cid, owner.to_vec(), file, 3, 0, false);
        times[0].push(t.elapsed().as_nanos());
        let id = o.unwrap().stateid;
        let t = Instant::now();
        assert!(sm.find_open(&id).is_some());
        times[1].push(t.elapsed().as_nanos());
        let t = Instant::now();
        drop(sm.use_state(&id).unwrap());
        times[2].push(t.elapsed().as_nanos());
        let t = Instant::now();
        sm.close(&id, seqid + 1).unwrap();
        times[3].push(t.elapsed().as_nanos());
    }
    times.map(|mut t| {
        t.sort();
        t[t.len() / 2]
    })
}

fn opens_of_many_volumes(clients: u64, volumes: u64, opens: u64) {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let sm = StateManager::new();
    sm.set_lease(Duration::from_secs(3600));
    let cids: Vec<u64> = (0..clients).map(|n| client(&sm, n)).collect();
    let me = client(&sm, u64::MAX);
    let empty = step_ns(&sm, me, b"first");

    let mut ids: Vec<(StateId, usize)> = Vec::with_capacity(opens as usize);
    // The last number of each owner.
    let mut numbers = vec![0u32; 10 * clients as usize];
    let before = NOW.load(Relaxed);
    let start = Instant::now();
    for i in 0..opens {
        // Each client has 10 owners, as if 10 processes had the files open.
        let client = (i % volumes % clients) as usize;
        let of = 10 * client + (i % 10) as usize;
        let owner = format!("open id:{:08}", i % 10).into_bytes();
        let file = FileKey::live(volume(i % volumes), 2 + i / volumes);
        numbers[of] += 1;
        let o = sm.open(numbers[of], cids[client], owner, file, 3, 0, false);
        ids.push((o.unwrap().stateid, of));
    }
    let filled = start.elapsed();
    let each = (NOW.load(Relaxed) - before) / opens as usize;
    let full = step_ns(&sm, me, b"second");

    let of_one = |n: u64| {
        let t = Instant::now();
        let found = sm.opens_of(&volume(n)).len() as u64;
        assert_eq!(found, opens / volumes);
        t.elapsed()
    };
    let mut times: Vec<Duration> = (0..1000).map(|n| of_one(n % volumes)).collect();
    times.sort();
    println!(
        "{opens} opens in {volumes} volumes by {clients} clients: {each} bytes each, made in \
         {filled:?}; the opens of one volume {:?}; \
         OPEN, find_open, use_state, CLOSE in ns: empty {empty:?}, full {full:?}",
        times[500]
    );
    assert!(each <= 500, "{each} bytes for an open");
    for (empty, full) in empty.iter().zip(full) {
        // Larger tables are less often in the cache of the CPU, and in a
        // debug build other tests run beside this one.
        let slack = if cfg!(debug_assertions) { 20_000 } else { 1000 };
        assert!(full <= 2 * empty + slack, "{full} ns, alone {empty} ns");
    }

    locks_of_few_volumes(&sm, me, volumes);

    for (id, of) in &ids {
        numbers[*of] += 1;
        sm.close(id, numbers[*of]).unwrap();
    }
    assert!((0..volumes).all(|n| !sm.has_opens(&volume(n))));
    // Room in the tables of IDs, and the owners that are kept for a repetition.
    let left = NOW.load(Relaxed) - before;
    println!("after the last CLOSE: {left} bytes");
}

/// Locks in one of a hundred volumes: the others have no entry. Few entries stay
/// of locks without a range, and none after the CLOSE.
fn locks_of_few_volumes(sm: &StateManager, cid: u64, volumes: u64) {
    let locked = volumes / 100;
    let file = |n: u64| FileKey::live(volume(n * 100), 2);
    let open = |n: u64| {
        let owner = b"locker".to_vec();
        let open = sm.open(n as u32 + 1, cid, owner, file(n), 3, 0, false);
        open.unwrap().stateid
    };
    let opens: Vec<StateId> = (0..locked).map(open).collect();
    let lock = |locker: Locker, n, offset| {
        let args = LockArgs {
            locker,
            file: file(n),
            locktype: 2,
            offset,
            length: 1,
            reclaim: false,
        };
        // In the order in which a client sends them: one number for both.
        let seqid = match locker {
            Locker::New { .. } => locked as u32 + n as u32 + 1,
            Locker::Existing(_) => 2,
        };
        sm.lock_step(seqid, args).unwrap()
    };
    let before = NOW.load(Relaxed);
    let t = Instant::now();
    // Two ranges each.
    let ids: Vec<StateId> = (0..locked)
        .map(|n| {
            let new = Locker::New {
                open: &opens[n as usize],
                client: Some(cid),
                owner: &n.to_be_bytes(),
                seqid: 1,
            };
            let first = lock(new, n, 0);
            lock(Locker::Existing(&first), n, 2)
        })
        .collect();
    let took = t.elapsed() / (2 * locked) as u32;
    let size = NOW.load(Relaxed) - before;
    let each = size / locked as usize;
    println!("{locked} files with a lock: {each} bytes each, a LOCK {took:?}");
    // And the tables themselves, which are empty until now.
    let most = 1000 * locked as usize + (64 << 10);
    assert!(size <= most, "{each} bytes for a lock");
    for n in 0..volumes {
        let want = if n % 100 == 0 { 2 } else { 0 };
        assert_eq!(sm.locks_of(&volume(n)).len(), want);
    }
    let t = Instant::now();
    for n in 0..locked {
        // The byte between its two ranges, for another owner.
        sm.test_lock(cid, b"asks", file(n), 2, 1, 1).unwrap();
    }
    println!("a LOCKT {:?}", t.elapsed() / locked as u32);
    let t = Instant::now();
    for id in &ids {
        sm.unlock_step(3, id, 0, u64::MAX).unwrap();
    }
    println!("a LOCKU {:?}", t.elapsed() / locked as u32);
    let left = |n| sm.locks_of(&volume(n));
    assert!((0..volumes).flat_map(left).all(|lock| lock.length == 0));
    let left = (0..volumes).flat_map(left).count() as u64;
    assert_eq!(left, locked.min(1_024));
    // Half of them.
    let released = left / 2;
    let t = Instant::now();
    for n in locked - released..locked {
        sm.release_owner(cid, &n.to_be_bytes()).unwrap();
    }
    println!("a RELEASE_LOCKOWNER {:?}", t.elapsed() / released as u32);
    let held = |n| sm.locks_of(&volume(n)).len() as u64;
    assert_eq!((0..volumes).map(held).sum::<u64>(), left - released);
    let t = Instant::now();
    for (n, id) in (2 * locked as u32 + 1..).zip(&opens) {
        sm.close(id, n).unwrap();
    }
    println!("their CLOSE {:?}", t.elapsed() / locked as u32);
    assert!((0..volumes).all(|n| sm.locks_of(&volume(n)).is_empty()));
}

#[test]
fn opens_of_a_few_volumes() {
    opens_of_many_volumes(20, 2_000, 10_000);
}

#[test]
#[ignore = "seconds and 600 MB in release; nightly"]
fn a_million_opens() {
    opens_of_many_volumes(1_000, 250_000, 1_000_000);
}

/// How long a client with a million opens is in the way of others when its
/// lease ends, and what many opens of one file cost: those are looked through.
#[test]
#[ignore = "prints numbers"]
fn large_clients_and_busy_files() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let sm = StateManager::new();
    sm.set_lease(Duration::from_secs(3600));
    let me = client(&sm, 1);
    for n in [1_000u64, 10_000, 100_000] {
        let file = FileKey::live(volume(n), 2);
        for i in 0..n {
            let owner = i.to_be_bytes().to_vec();
            sm.apply_record(&churnfs_nfs::state::StateLogRecord::Open {
                clientid: me,
                owner,
                file,
                modes: Modes::of(1, 0),
                stateid: StateId {
                    seqid: 0,
                    other: {
                        let mut o = [n.ilog10() as u8; 12];
                        o[4..].copy_from_slice(&i.to_be_bytes());
                        o
                    },
                },
                seqid: 1,
                answer: None,
            });
        }
        let t = Instant::now();
        for i in 0..100u32 {
            let owner = format!("{n} {i}").into_bytes();
            sm.open(1, me, owner, file, 1, 0, false).unwrap();
        }
        println!("OPEN of a file with {n} opens: {:?}", t.elapsed() / 100);
    }

    let large = client(&sm, 2);
    for i in 0..1_000_000u64 {
        let file = FileKey::live(volume(i % 250_000), i);
        let seqid = i as u32 + 1;
        let o = sm.open(seqid, large, b"o".to_vec(), file, 3, 0, false);
        o.unwrap();
    }
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        let others = s.spawn(|| {
            let (mut longest, mut n) = (Duration::ZERO, 0u32);
            while !done.load(Relaxed) {
                let file = FileKey::live(volume(n as u64), u64::MAX);
                let t = Instant::now();
                let o = sm.open(2 * n + 1, me, b"x".to_vec(), file, 3, 0, false);
                sm.close(&o.unwrap().stateid, 2 * n + 2).unwrap();
                longest = longest.max(t.elapsed());
                n += 1;
            }
            (longest, n)
        });
        // Started again: what it had goes.
        let (id, confirm) = sm
            .setclientid([2; 8], 2u64.to_be_bytes().to_vec(), 0)
            .unwrap();
        let t = Instant::now();
        sm.confirm(id, confirm, 0).unwrap();
        let took = t.elapsed();
        done.store(true, Relaxed);
        let (longest, n) = others.join().unwrap();
        println!(
            "a million opens of one client removed in {took:?}; meanwhile {n} OPENs with \
             CLOSE of another one, the longest {longest:?}"
        );
    });
    assert!(!sm.has_opens(&volume(3)));
}

/// SETCLIENTID looks at the lease of every client, and RENEW, OPEN and LOCK at
/// those of one part of the table.
#[test]
#[ignore = "prints numbers"]
fn many_clients() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let sm = StateManager::new();
    sm.set_lease(Duration::from_secs(3600));
    let before = NOW.load(Relaxed);
    let clients = 20_000;
    let ids: Vec<u64> = (0..clients).map(|n| client(&sm, n)).collect();
    let each = (NOW.load(Relaxed) - before) / clients as usize;
    let middle = |mut times: Vec<Duration>| {
        times.sort();
        times[times.len() / 2]
    };
    let register = |n: u64| {
        let name = n.to_be_bytes().to_vec();
        let t = Instant::now();
        sm.setclientid([1; 8], name, 0).unwrap();
        t.elapsed()
    };
    let renew = |id: &u64| {
        let t = Instant::now();
        sm.renew(*id).unwrap();
        t.elapsed()
    };
    let (mut opens, mut locks) = (Vec::new(), Vec::new());
    for (ino, &cid) in ids.iter().enumerate() {
        let file = FileKey::live(volume(0), ino as u64);
        let t = Instant::now();
        let o = sm.open(1, cid, b"o".to_vec(), file, 3, 0, false);
        opens.push(t.elapsed());
        let args = LockArgs {
            locker: Locker::New {
                open: &o.unwrap().stateid,
                client: Some(cid),
                owner: b"l",
                seqid: 1,
            },
            file,
            locktype: 2,
            offset: 0,
            length: 1,
            reclaim: false,
        };
        let t = Instant::now();
        sm.lock_step(2, args).unwrap();
        locks.push(t.elapsed());
    }
    println!(
        "{clients} clients: {each} bytes each, SETCLIENTID {:?}, RENEW {:?}, OPEN {:?}, LOCK {:?}",
        middle((0..1000).map(register).collect()),
        middle(ids.iter().map(renew).collect()),
        middle(opens),
        middle(locks)
    );
}
