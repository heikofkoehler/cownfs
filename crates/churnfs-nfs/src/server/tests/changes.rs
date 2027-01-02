//! Changes that fetch without the lock of the volume: what others do in
//! between counts, and a request that is refused leaves nothing behind.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering::SeqCst};
use std::sync::Mutex;

use super::*;
use crate::nfs4::{FATTR4_MODE, GUARDED4, NF4DIR, NFS4ERR_DQUOT, NFS4ERR_NOENT};
use churnfs_core::health::{patiently, unavailable};
use churnfs_object::keys::test_id;
use churnfs_object::{open_volume, ETag, FaultBucket, Fetched};

/// A store that calls back at each GET. An error is an outage.
struct Hook {
    store: FaultBucket,
    #[allow(clippy::type_complexity)]
    call: Mutex<Option<Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>>>,
}

impl Hook {
    fn set(&self, call: impl Fn() -> std::io::Result<()> + Send + Sync + 'static) {
        *self.call.lock().unwrap() = Some(Arc::new(call));
    }

    fn called(&self) -> std::io::Result<()> {
        let call = self.call.lock().unwrap().clone();
        call.map_or(Ok(()), |call| call())
    }
}

impl Bucket for Hook {
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        self.called()?;
        self.store.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> std::io::Result<Option<Vec<u8>>> {
        self.called()?;
        self.store.get_range(key, start, len)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> std::io::Result<Fetched> {
        self.called()?;
        self.store.get_if_changed(key, known)
    }
    churnfs_object::pass_on!(
        store: list_after delete head list_meta put_create_etag put_etag put_if_match
    );
}

/// A server of a volume of which nothing is in memory. In the root are a file
/// "f" of user 6 with three blocks, and the directories "d" with many names
/// and "e" without any.
struct Cold {
    hook: Arc<Hook>,
    shared: Shared,
    slot: Arc<VolumeSlot>,
    f: u64,
    d: u64,
    e: u64,
}

fn populated() -> MemObjectStore {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
    let d = fs.mkdir(ROOT_INO, b"d", 0o777, 6, 0).unwrap();
    for i in 0..200 {
        let name = format!("n{i}");
        let ino = fs.create(d, name.as_bytes(), 0o666, 6, 0).unwrap();
        fs.write(ino, 0, &[i as u8; 5000]).unwrap();
    }
    let f = fs.create(ROOT_INO, b"f", 0o666, 6, 0).unwrap();
    fs.write(f, 0, &[7; 3 * 4096]).unwrap();
    fs.mkdir(ROOT_INO, b"e", 0o777, 6, 0).unwrap();
    fs.commit().unwrap();
    sink.wait_gc();
    copy(&store)
}

fn copy(store: &MemObjectStore) -> MemObjectStore {
    let copy = MemObjectStore::new();
    for k in store.object_keys() {
        copy.put(&k, store.get(&k).unwrap().unwrap()).unwrap();
    }
    copy
}

impl Cold {
    fn new() -> Cold {
        Self::on(populated())
    }

    fn on(store: MemObjectStore) -> Cold {
        let hook = Arc::new(Hook {
            store: FaultBucket::new(Arc::new(store)),
            call: Mutex::default(),
        });
        let (fs, sink) = open_volume(hook.clone(), "r", test_id("v"), "n1").unwrap();
        sink.wait_gc();
        let find = |name| fs.lookup(ROOT_INO, name).unwrap().unwrap().0;
        let (f, d, e) = (find(b"f"), find(b"d"), find(b"e"));
        sink.device().set_cache_segments(0);
        let shared = Shared::new_volume(fs, sink);
        shared.set_txg_interval_ms(3_600_000);
        let slot = shared.slot();
        slot.fs.read().unwrap().set_node_cache_cap(1);
        Cold {
            hook,
            shared,
            slot,
            f,
            d,
            e,
        }
    }

    /// The lock of the volume, which the request that waits must not hold.
    fn free_lock(slot: &VolumeSlot) -> RwLockWriteGuard<'_, Fs> {
        let begin = Instant::now();
        loop {
            if let Ok(fs) = slot.fs.try_write() {
                return fs;
            }
            assert!(begin.elapsed() < LIMIT, "a GET with the lock held");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn run(&self, uid: u32, ops: Vec<Op>) -> u32 {
        let mut s = session(&self.shared);
        s.cred.uid = uid;
        let res = s.run(&Compound { tag: b"", ops });
        res.last().unwrap().status
    }

    fn at(&self, ino: u64) -> Op {
        put(self.slot.uuid(), ino)
    }

    fn client(&self, n: u8) -> u64 {
        register(&self.shared, n)
    }
}

/// A new client, registered as real ones are.
fn register(shared: &Shared, n: u8) -> u64 {
    let mut s = session(shared);
    let r = s.exec(&Op::SetClientId {
        verifier: [n; 8],
        client_name: vec![n],
        callback_prog: 0,
        netid: String::new(),
        addr: String::new(),
    });
    assert_eq!(r.status, NFS4_OK);
    let mut r = Reader::new(&r.body);
    let clientid = r.u64().unwrap();
    let verifier = r.opaque_fixed(8).unwrap().try_into().unwrap();
    let r = s.exec(&Op::SetClientIdConfirm { clientid, verifier });
    assert_eq!(r.status, NFS4_OK);
    clientid
}

fn open(clientid: u64, createmode: u32, name: &[u8], size: Option<u64>) -> Op {
    let size = size.map(|s| (FATTR4_SIZE, s.to_be_bytes().to_vec()));
    Op::Open {
        seqid: 1,
        share_access: 3,
        share_deny: 0,
        clientid,
        owner: b"o".to_vec(),
        opentype: OPEN4_CREATE,
        createmode,
        createattrs: size.into_iter().collect(),
        createverf: [0; 8],
        claim_type: 0,
        filename: name.to_vec(),
    }
}

fn write(offset: u64, len: usize) -> Op {
    Op::Write {
        stateid: StateId {
            seqid: 0,
            other: [0; 12],
        },
        offset,
        stable: UNSTABLE4,
        data: vec![9; len],
    }
}

/// Run a request again and again. Each time `meddle` happens one GET later,
/// while that GET waits, until the request ends before that. `check` gets the
/// status too.
fn race(
    uid: u32,
    ops: impl Fn(&Cold) -> Vec<Op>,
    meddle: impl Fn(&Shared, &mut Fs),
    check: impl Fn(&Cold, u32, &Fs),
) {
    /// Also after a panic, or the request never ends.
    struct Over(Arc<AtomicBool>);
    impl Drop for Over {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }
    let store = populated();
    for late in 0.. {
        let c = Cold::on(copy(&store));
        let ops = ops(&c);
        let gets = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let over = Over(done.clone());
        let (n, me) = (gets.clone(), std::thread::current().id());
        // The store does not answer from that GET on, but to this thread.
        c.hook.set(move || {
            let mine = std::thread::current().id() == me;
            if mine || done.load(SeqCst) || n.fetch_add(1, SeqCst) < late {
                return Ok(());
            }
            Err(unavailable(std::io::ErrorKind::Other, "not yet"))
        });
        let (status, met) = std::thread::scope(|s| {
            let over = over;
            let request = s.spawn(|| c.run(uid, ops));
            while !request.is_finished() && gets.load(SeqCst) <= late {
                std::thread::yield_now();
            }
            let met = gets.load(SeqCst) > late;
            if met {
                let mut fs = Cold::free_lock(&c.slot);
                patiently(|| meddle(&c.shared, &mut fs));
            }
            drop(over);
            (request.join().unwrap(), met)
        });
        let fs = c.slot.fs.read().unwrap();
        fs.check().unwrap();
        fs.check_writable().unwrap();
        assert_eq!(counter(&c.shared, "churnfs_changes_under_lock_total"), 0);
        if !met {
            assert_eq!(status, NFS4_OK);
            assert!(late >= 3, "only {late} GETs");
            return;
        }
        check(&c, status, &fs);
    }
}

#[test]
fn a_write_meets_a_chmod() {
    race(
        5,
        |c| vec![c.at(c.f), write(100, 5000)],
        |_, fs| {
            let (f, _) = fs.lookup(ROOT_INO, b"f").unwrap().unwrap();
            let attrs = SetAttrs {
                mode: Some(0o600),
                ..Default::default()
            };
            fs.setattr(f, &attrs).unwrap();
        },
        |c, status, fs| {
            assert_eq!(status, NFS4ERR_ACCESS);
            assert_eq!(fs.read(c.f, 0, 99_999).unwrap(), [7; 3 * 4096]);
        },
    );
}

#[test]
fn a_write_meets_a_quota() {
    race(
        6,
        |c| vec![c.at(c.f), write(3 * 4096 - 5, 50_000)],
        |_, fs| fs.set_quota(6, 1).unwrap(),
        |c, status, fs| {
            assert_eq!(status, NFS4ERR_DQUOT);
            assert_eq!(fs.read(c.f, 0, 99_999).unwrap(), [7; 3 * 4096]);
        },
    );
}

#[test]
fn a_truncating_open_meets_a_share_reservation() {
    race(
        5,
        |c| {
            let id = c.client(1);
            vec![c.at(ROOT_INO), open(id, UNCHECKED4, b"f", Some(0))]
        },
        |shared, fs| {
            let (f, _) = fs.lookup(ROOT_INO, b"f").unwrap().unwrap();
            let id = register(shared, 2);
            let key = shared.slot().key(f);
            let deny_write = 2;
            let open = shared.state.open(1, id, vec![2], key, 1, deny_write, false);
            open.unwrap();
        },
        |c, status, fs| {
            assert_eq!(status, NFS4ERR_SHARE_DENIED);
            assert_eq!(fs.read(c.f, 0, 99_999).unwrap(), [7; 3 * 4096]);
            // Nothing is left of the entry that an earlier try made.
            let opens = c.shared.state.opens_of(&c.slot.uuid());
            assert_eq!(opens.len(), 1);
            assert_eq!(opens[0].owner, [2]);
        },
    );
}

/// The same with all in memory, where another OPEN can come at any moment: one
/// that is refused has not emptied the file.
#[test]
fn a_refused_open_has_not_emptied_the_file() {
    const LAST: u32 = 6_000;
    let c = Cold::new();
    c.slot.fs.read().unwrap().set_node_cache_cap(1 << 20);
    let (writer, rival) = (c.client(1), c.client(2));
    let run = |op: Op| {
        let compound = Compound {
            tag: b"",
            ops: vec![c.at(ROOT_INO), op],
        };
        let status = session(&c.shared).run(&compound).last().unwrap().status;
        let opens = c.shared.state.opens_of(&c.slot.uuid());
        (status, opens)
    };
    // The OPEN of the writer that begins now.
    let now = AtomicU32::new(0);
    let wait_for = |n| {
        while now.load(SeqCst) < n {
            std::hint::spin_loop();
        }
    };
    let mut seen = [0; 2];
    std::thread::scope(|s| {
        // Opens the file beside one OPEN, and closes it beside the next.
        s.spawn(|| {
            let mut step = 0;
            for n in (1..LAST).step_by(2) {
                step += 1;
                let mut denies = open(rival, UNCHECKED4, b"f", None);
                if let Op::Open {
                    seqid,
                    share_access,
                    share_deny,
                    opentype,
                    ..
                } = &mut denies
                {
                    (*seqid, *share_access, *share_deny, *opentype) = (step, 1, 2, 0);
                }
                wait_for(n);
                let (_, opens) = run(denies);
                wait_for(n + 1);
                for o in opens.iter().filter(|o| o.clientid == rival) {
                    step += 1;
                    c.shared.state.close(&o.stateid, step).unwrap();
                }
            }
        });
        let mut step = 0;
        for n in 1..=LAST {
            step += 1;
            let full = c.slot.fs.write().unwrap().write(c.f, 0, &[7; 4096]);
            full.unwrap();
            let mut empties = open(writer, UNCHECKED4, b"f", Some(0));
            if let Op::Open { seqid, .. } = &mut empties {
                *seqid = step;
            }
            now.store(n, SeqCst);
            let (status, opens) = run(empties);
            let size = c.slot.fs.read().unwrap().getattr(c.f).unwrap().size;
            for o in opens.iter().filter(|o| o.clientid == writer) {
                step += 1;
                c.shared.state.close(&o.stateid, step).unwrap();
            }
            let refused = status == NFS4ERR_SHARE_DENIED;
            let fine = refused && size > 0 || (status, size) == (NFS4_OK, 0);
            if !fine {
                now.store(LAST, SeqCst); // the other one ends
                panic!("status {status}, {size} bytes, after {seen:?}");
            }
            seen[refused as usize] += 1;
        }
    });
    assert!(seen.iter().all(|n| *n > 0), "{seen:?}");
}

/// A move begins while an OPEN is under way, and is given up. Without a reply
/// the client sends it again, and has the file open once. One that came after
/// the gate was closed has not begun, so any number is good.
#[test]
fn an_open_meets_a_closed_gate() {
    let c = Cold::new();
    let id = c.client(1);
    let ops = || vec![c.at(ROOT_INO), open(id, UNCHECKED4, b"f", None)];
    let slot = c.slot.clone();
    c.hook.set(move || {
        slot.close_gate();
        Ok(())
    });
    let mut s = session(&c.shared);
    s.cred.uid = 6;
    let compound = Compound {
        tag: b"",
        ops: ops(),
    };
    s.run(&compound);
    assert!(s.close, "the new owner may not know this open");
    c.hook.set(|| Ok(()));
    assert_eq!(c.run(6, ops()), NFS4ERR_DELAY);
    c.slot.open_gate();
    assert_eq!(c.run(6, ops()), NFS4_OK);
    let opens = c.shared.state.opens_of(&c.slot.uuid());
    assert_eq!((opens.len(), opens[0].stateid.seqid), (1, 0));
    c.slot.close_gate();
    let mut next = ops();
    let Some(Op::Open { seqid, .. }) = next.last_mut() else {
        unreachable!()
    };
    *seqid = 2;
    assert_eq!(c.run(6, next), NFS4ERR_DELAY);
    c.slot.open_gate();
    c.shared.state.close(&opens[0].stateid, 2).unwrap();
}

/// An OPEN that waits for the store when the server stops, as one that gets
/// NFS4ERR_DELAY: nothing is open, and the same number and the next one run.
#[test]
fn an_open_that_waits_when_the_server_stops() {
    for next in [1, 2] {
        let c = Cold::new();
        let id = c.client(1);
        c.hook.store.set_down(true);
        let ops = vec![c.at(ROOT_INO), open(id, UNCHECKED4, b"f", Some(0))];
        let health = c.shared.state.health();
        std::thread::scope(|s| {
            let request = s.spawn(|| c.run(6, ops));
            let begin = Instant::now();
            while health.waits() == 0 {
                assert!(begin.elapsed() < LIMIT, "it does not wait");
                std::thread::sleep(Duration::from_millis(5));
            }
            // The same request on another connection does not begin.
            let ops = vec![c.at(ROOT_INO), open(id, UNCHECKED4, b"f", Some(0))];
            assert_eq!(c.run(6, ops), NFS4ERR_DELAY);
            health.stop();
            assert_eq!(request.join().unwrap(), NFS4ERR_DELAY);
        });
        c.hook.store.heal();
        let state = &c.shared.state;
        assert!(!state.client_has_state(id));
        let key = c.slot.key(c.f);
        state
            .open(next, id, b"o".to_vec(), key, 3, 0, false)
            .unwrap();
        let fs = c.slot.fs.read().unwrap();
        assert_eq!(fs.getattr(c.f).unwrap().size, 3 * 4096);
    }
}

#[test]
fn a_create_meets_the_same_name() {
    race(
        5,
        |c| vec![c.at(c.d), open(c.client(1), GUARDED4, b"new", None)],
        |_, fs| {
            let (d, _) = fs.lookup(ROOT_INO, b"d").unwrap().unwrap();
            fs.create(d, b"new", 0o600, 9, 9).unwrap();
        },
        |c, status, fs| {
            assert_eq!(status, NFS4ERR_EXIST);
            let (new, _) = fs.lookup(c.d, b"new").unwrap().unwrap();
            assert_eq!(fs.getattr(new).unwrap().uid, 9);
        },
    );
}

#[test]
fn a_mkdir_meets_the_removal_of_the_parent() {
    race(
        5,
        |c| {
            let create = Op::Create {
                ftype: NF4DIR,
                linkdata: Vec::new(),
                name: b"new".to_vec(),
                attrs: vec![(FATTR4_MODE, 0o755u32.to_be_bytes().to_vec())],
            };
            vec![c.at(c.e), create]
        },
        |_, fs| fs.rmdir(ROOT_INO, b"e").unwrap(),
        |c, status, fs| {
            assert!([NFS4ERR_STALE, NFS4ERR_NOENT].contains(&status), "{status}");
            assert!(matches!(fs.getattr(c.e), Err(FsError::NotFound)));
        },
    );
}

/// A REMOVE that starts again several times takes the layouts once, and one
/// that finds nothing to remove takes none.
#[test]
fn a_remove_recalls_layouts_when_it_succeeds() {
    let recalled = |c: &Cold, ino| {
        let layouts = c.shared.layouts.lock().unwrap();
        let found = layouts.find(&[1; 16], c.slot.key(ino), 0, 4096);
        found.unwrap().recalled
    };
    let remove = |c: &Cold| {
        let mut layouts = c.shared.layouts.lock().unwrap();
        layouts.layout_get([1; 16], c.slot.key(c.f), 0, 4096);
        vec![c.at(ROOT_INO), Op::Remove(b"f".to_vec())]
    };
    race(
        0,
        remove,
        |_, fs| fs.rename(ROOT_INO, b"f", ROOT_INO, b"g").unwrap(),
        |c, status, _| {
            assert_eq!(status, NFS4ERR_NOENT);
            assert!(!recalled(c, c.f));
        },
    );
    let c = Cold::new();
    assert_eq!(c.run(0, remove(&c)), NFS4_OK);
    assert!(counter(&c.shared, "churnfs_changes_again_total") >= 3);
    assert!(recalled(&c, c.f));
}

/// A change that waits for a store that is away when the server stops. Nobody
/// gets an answer that says it was done, and nothing was.
#[test]
fn a_change_that_waits_when_the_server_stops() {
    let c = Cold::new();
    c.hook.store.set_down(true);
    let ops = vec![c.at(c.d), Op::Remove(b"n7".to_vec())];
    let health = c.shared.state.health();
    std::thread::scope(|s| {
        let request = s.spawn(|| c.run(0, ops));
        let begin = Instant::now();
        while health.waits() == 0 {
            assert!(begin.elapsed() < LIMIT, "it does not wait");
            std::thread::sleep(Duration::from_millis(5));
        }
        // It does not keep the lock.
        drop(Cold::free_lock(&c.slot));
        health.stop();
        assert_eq!(request.join().unwrap(), NFS4ERR_DELAY);
    });
    c.hook.store.heal();
    let fs = c.slot.fs.read().unwrap();
    fs.check_writable().unwrap();
    assert!(fs.lookup(c.d, b"n7").unwrap().is_some());
    fs.check().unwrap();
}

/// A change that gets nowhere waits under the lock, so that it ends. It takes
/// what it has along.
#[test]
fn the_last_try_is_under_the_lock() {
    let c = Cold::new();
    let mut s = session(&c.shared);
    ok(&mut s, &[c.at(c.d)]);
    let forget = || {
        let mut fs = c.slot.fs.write().unwrap();
        fs.commit().unwrap();
        fs.set_node_cache_cap(1);
    };
    let counters = || {
        let n = |name| counter(&c.shared, name);
        let again = n("churnfs_changes_again_total");
        (again, n("churnfs_changes_under_lock_total"))
    };
    let remove = |name: &'static [u8]| move |fs: &mut Fs| fs.unlink(c.d, name).map_err(fs_to_nfs);
    assert_eq!(s.change_times(0, remove(b"n1")), Ok(()));
    assert_eq!(counters(), (0, 1));
    forget();
    assert_eq!(s.change_times(1, remove(b"n2")), Ok(()));
    assert_eq!(counters(), (1, 2));
    forget();
    assert_eq!(s.change(remove(b"n3")), Ok(()));
    let (again, under_lock) = counters();
    assert!(again > 3 && under_lock == 2, "{again}, {under_lock}");
    // An outage ends each of them the same way, and nothing was changed.
    for tries in [1, CHANGES] {
        c.hook.store.heal();
        forget();
        c.hook.store.set_down(true);
        assert_eq!(s.change_times(tries, remove(b"n4")), Err(NFS4ERR_DELAY));
    }
    c.hook.store.heal();
    let fs = c.slot.fs.read().unwrap();
    assert!(fs.lookup(c.d, b"n4").unwrap().is_some());
    fs.check().unwrap();
}

/// Only one change at a time has very many blocks in memory, and it keeps
/// neither the lock of the volume nor small changes.
#[test]
fn large_changes_take_turns() {
    let c = Cold::new();
    const LEN: usize = 1500 * 4096;
    let big = {
        let mut fs = c.slot.fs.write().unwrap();
        let big = fs.create(ROOT_INO, b"big", 0o666, 0, 0).unwrap();
        fs.write(big, 0, &vec![1; LEN]).unwrap();
        fs.commit().unwrap();
        big
    };
    let turns = Arc::new(AtomicUsize::new(0));
    let (slot, seen) = (c.slot.clone(), turns.clone());
    c.hook.set(move || {
        drop(Cold::free_lock(&slot));
        seen.fetch_add(slot.large.try_lock().is_err() as usize, SeqCst);
        Ok(())
    });
    let change = |name: &[u8]| {
        let mut s = session(&c.shared);
        ok(&mut s, &[c.at(ROOT_INO)]);
        s.change(|fs| {
            fs.read(big, 0, LEN).map_err(fs_to_nfs)?;
            fs.create(ROOT_INO, name, 0o644, 0, 0).map_err(fs_to_nfs)
        })
    };
    std::thread::scope(|s| {
        let both = [s.spawn(|| change(b"x")), s.spawn(|| change(b"y"))];
        for t in both {
            t.join().unwrap().unwrap();
        }
    });
    assert!(turns.load(SeqCst) > 0, "nobody took a turn");
    // While somebody else has the turn, a large change waits and a small one
    // does not.
    let turn = c.slot.large_change();
    c.slot.fs.read().unwrap().set_node_cache_cap(1);
    std::thread::scope(|s| {
        let waits = s.spawn(|| change(b"z"));
        let mut small = session(&c.shared);
        ok(&mut small, &[c.at(c.f), write(0, 100)]);
        std::thread::sleep(Duration::from_millis(300));
        assert!(!waits.is_finished());
        drop(turn);
        waits.join().unwrap().unwrap();
    });
    assert!(c.slot.large.try_lock().is_ok());
    assert_eq!(counter(&c.shared, "churnfs_changes_under_lock_total"), 0);
}
