//! P91: a request that waits for the object store to read stops nobody else
//! (docs/architecture.md, "Reads and the lock").

#[path = "common/mod.rs"]
mod common;

use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::{
    FileHandle, FATTR4_CHANGE, FATTR4_SIZE, NFS4ERR_DELAY, NFS4_OK, UNSTABLE4,
};
use churnfs_nfs::server::Shared;
use churnfs_nfs::xdr::Writer;
use churnfs_object::{
    create_volume, open_volume, Bucket, BucketOp, Fault, FaultBucket, GcPolicy, MemObjectStore,
    ObjectVolume,
};
use common::{NfsClient, Ops, Reply, TestServer};

const TIMEOUT: Duration = Duration::from_secs(60);
/// Each GET takes so long ...
const SLOW: Duration = Duration::from_secs(2);
/// ... and a request that needs none no longer than this. Much more than it
/// takes, since the machine may be busy.
const SOON: Duration = Duration::from_secs(1);
const LEN: usize = 3 * 4096;
const COLD: usize = 1000;

/// A server of a volume with the directory "cold", which is not in memory,
/// and "warm", which is.
struct Rig {
    net: Arc<FaultBucket>,
    _sink: Arc<ObjectVolume>,
    srv: TestServer,
    /// Inode and generation of "cold", and of a file and a symlink in it.
    dir: (u64, u32),
    file: (u64, u32),
    link: (u64, u32),
    warm_dir: u64,
    warm: u64,
}

impl Rig {
    fn new() -> Rig {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = create_volume(store.clone(), "r", "v", "n1", 1 << 18).unwrap();
        let cold = fs.mkdir(ROOT_INO, b"cold", 0o755, 0, 0).unwrap();
        let (mut file, mut link) = (0, 0);
        for i in 0..COLD {
            let ino = fs
                .create(cold, format!("f{i}").as_bytes(), 0o644, 0, 0)
                .unwrap();
            if i == COLD / 2 {
                fs.write(ino, 0, &[7; LEN]).unwrap();
                file = ino;
                link = fs.symlink(cold, b"link", b"target", 0, 0).unwrap();
            }
        }
        fs.snapshot_create(b"s").unwrap();
        fs.commit().unwrap();
        // Later and so in another segment.
        let warm_dir = fs.mkdir(ROOT_INO, b"warm", 0o755, 0, 0).unwrap();
        let warm = fs.create(warm_dir, b"w", 0o644, 0, 0).unwrap();
        fs.write(warm, 0, &[1; LEN]).unwrap();
        let with_gen = |fs: &Fs, ino| (ino, fs.getattr(ino).unwrap().gen as u32);
        let (dir, file, link) = (
            with_gen(&fs, cold),
            with_gen(&fs, file),
            with_gen(&fs, link),
        );
        fs.commit().unwrap();
        sink.wait_gc();
        drop((fs, sink));

        let net = Arc::new(FaultBucket::new(store as Arc<dyn Bucket>));
        let (fs, sink) = open_volume(net.clone(), "r", "v", "n1").unwrap();
        sink.set_gc_policy(GcPolicy {
            idle_commit_interval: Duration::from_secs(3600),
            compact_live_percent: 0,
            ..sink.gc_policy()
        });
        sink.wait_gc();
        // Nodes stay in memory, segments do not.
        sink.device().set_cache_segments(0);
        fs.set_node_cache_cap(1);
        fs.set_node_cache_cap(100_000);
        let uuid = fs.uuid();
        let shared = Shared::new_volume(fs, sink.clone());
        // No commit in between: what it uploads is not in memory any more.
        // The first one is under way already, with the default interval.
        shared.set_txg_interval_ms(3_600_000);
        std::thread::sleep(Duration::from_secs(1));
        let r = Rig {
            net,
            _sink: sink,
            srv: common::spawn_shared(shared, uuid),
            dir,
            file,
            link,
            warm_dir,
            warm,
        };
        let mut c = r.client();
        for (_, ops) in r.warm_ops() {
            c.check_ok(b"warm up", ops);
        }
        // Once more, now that the WRITE has made its blocks.
        let before = r.gets();
        for (_, ops) in r.warm_ops() {
            c.check_ok(b"warm", ops);
        }
        assert_eq!(r.gets(), before, "a cached file needs the store");
        r
    }

    fn gets(&self) -> u64 {
        self.net.calls(BucketOp::Get)
    }

    fn client(&self) -> NfsClient {
        let c = NfsClient::connect(&self.srv.addr);
        c.set_reply_timeout(Duration::from_secs(300));
        c
    }

    fn at(&self, ino: u64) -> Ops {
        let mut ops = Ops::new();
        ops.putfh(&self.srv.uuid, ino);
        ops
    }

    /// Requests that need nothing from the store.
    fn warm_ops(&self) -> Vec<(&'static str, Ops)> {
        let mut write = self.at(self.warm);
        write.write(0, UNSTABLE4, &[2; 4096]);
        let mut getattr = self.at(self.warm);
        getattr.getattr(&[FATTR4_SIZE, FATTR4_CHANGE]);
        let mut lookup = self.at(self.warm_dir);
        lookup.lookup(b"w");
        vec![("WRITE", write), ("GETATTR", getattr), ("LOOKUP", lookup)]
    }

    fn start(&self, ops: Ops) -> mpsc::Receiver<(u32, Vec<Reply>)> {
        let mut c = self.client();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(c.call(b"slow", ops));
        });
        rx
    }

    /// A GET is under way, and no more are finished than there were.
    fn wait_for_get(&self, before: u64) {
        let begin = Instant::now();
        while self.gets() == before {
            assert!(begin.elapsed() < TIMEOUT, "it reads nothing");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Others work on cached files. A writer that waits for the lock also
    /// keeps out the readers that come after it.
    fn nobody_waits(&self, what: &str) {
        let (mut one, mut two) = (self.client(), self.client());
        // To fail rather than hang.
        one.set_reply_timeout(5 * SLOW);
        two.set_reply_timeout(5 * SLOW);
        for _ in 0..2 {
            let mut all = self.warm_ops().into_iter();
            let (_, write) = all.next().unwrap();
            let begin = Instant::now();
            std::thread::scope(|s| {
                let writer = s.spawn(|| one.check_ok(b"write", write));
                std::thread::sleep(Duration::from_millis(50));
                for (op, ops) in all {
                    two.check_ok(b"others", ops);
                    let took = begin.elapsed();
                    assert!(took < SOON, "{op} waited {took:?} for a {what}");
                }
                writer.join().unwrap();
            });
            let took = begin.elapsed();
            assert!(took < SOON, "WRITE waited {took:?} for a {what}");
        }
    }
}

fn a_cold_read_stops_nobody(what: &str, ops: impl FnOnce(&Rig) -> Ops) {
    let r = Rig::new();
    let ops = ops(&r);
    r.net.set_delay(BucketOp::Get, SLOW);
    let before = r.gets();
    let answer = r.start(ops);
    r.wait_for_get(before);
    r.nobody_waits(what);
    assert!(answer.try_recv().is_err(), "{what} was not slow");
    r.net.heal();
    let (status, replies) = answer.recv_timeout(TIMEOUT).expect(what);
    assert_eq!(status, NFS4_OK, "{what}: {replies:?}");
    match (what, replies.last().unwrap()) {
        ("READ", Reply::Read { data, .. }) => assert_eq!(data, &[7; LEN]),
        ("READLINK", Reply::Link(to)) => assert_eq!(to, b"target"),
        ("READDIR", Reply::Dir { entries, .. }) => assert!(entries.len() > 10),
        ("READ" | "READLINK" | "READDIR", r) => panic!("{what}: {r:?}"),
        _ => {}
    }
}

#[test]
fn a_cold_read_data() {
    a_cold_read_stops_nobody("READ", |r| {
        let mut ops = r.at(r.file.0);
        ops.read(0, LEN as u32);
        ops
    });
}

#[test]
fn a_cold_readdir() {
    a_cold_read_stops_nobody("READDIR", |r| {
        let mut ops = r.at(r.dir.0);
        ops.readdir(0, 8192, &[FATTR4_SIZE]);
        ops
    });
}

#[test]
fn a_cold_lookup() {
    a_cold_read_stops_nobody("LOOKUP", |r| {
        let mut ops = r.at(r.dir.0);
        ops.lookup(b"f500");
        ops
    });
}

#[test]
fn a_cold_getattr() {
    a_cold_read_stops_nobody("GETATTR", |r| {
        let mut ops = r.at(r.file.0);
        ops.getattr(&[FATTR4_SIZE]);
        ops
    });
}

#[test]
fn a_cold_readlink() {
    a_cold_read_stops_nobody("READLINK", |r| {
        let mut ops = r.at(r.link.0);
        ops.readlink();
        ops
    });
}

#[test]
fn a_cold_access() {
    a_cold_read_stops_nobody("ACCESS", |r| {
        let mut ops = r.at(r.file.0);
        ops.access(1);
        ops
    });
}

/// A handle with a generation is compared with the inode.
#[test]
fn a_cold_putfh() {
    a_cold_read_stops_nobody("PUTFH", |r| {
        assert_ne!(r.file.1, 0);
        let mut fh = Writer::new();
        FileHandle {
            fs_uuid: r.srv.uuid,
            inode: r.file.0,
            gen: r.file.1,
        }
        .encode(&mut fh);
        let mut ops = Ops::new();
        ops.putfh_raw(fh.bytes());
        ops
    });
}

#[test]
fn a_cold_read_data_in_a_snapshot() {
    a_cold_read_stops_nobody("READ", |r| {
        let mut ops = r.at(ROOT_INO);
        for name in [&b".snapshots"[..], b"s", b"cold", b"f500"] {
            ops.lookup(name);
        }
        ops.read(0, LEN as u32);
        ops
    });
}

#[test]
fn a_cold_readdir_in_a_snapshot() {
    a_cold_read_stops_nobody("READDIR", |r| {
        let mut ops = r.at(ROOT_INO);
        for name in [&b".snapshots"[..], b"s", b"cold"] {
            ops.lookup(name);
        }
        ops.readdir(0, 8192, &[FATTR4_SIZE]);
        ops
    });
}

/// After a change a request cannot end with NFS4ERR_DELAY. It waits for the
/// store, and the others work on.
#[test]
fn a_read_after_a_change_waits_without_the_lock() {
    let r = Rig::new();
    let mut ops = r.at(r.warm);
    // A block in memory: a change still reads under the lock (item 3.22).
    ops.write(0, UNSTABLE4, &[3; 4096]);
    ops.putfh(&r.srv.uuid, r.file.0);
    ops.read(0, LEN as u32);
    r.net.set_down(true);
    let before = r.gets();
    let answer = r.start(ops);
    r.wait_for_get(before);
    r.nobody_waits("READ after a change");
    std::thread::sleep(SOON);
    r.nobody_waits("READ after a change");
    assert!(answer.try_recv().is_err(), "it did not wait");
    // One that only reads is told to come again.
    let mut ops = r.at(r.file.0);
    ops.getattr(&[FATTR4_SIZE]);
    assert_eq!(r.client().call(b"read", ops).0, NFS4ERR_DELAY);
    r.net.heal();
    let (status, replies) = answer.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(status, NFS4_OK, "{replies:?}");
    let Some(Reply::Read { data, .. }) = replies.last() else {
        panic!("{replies:?}");
    };
    assert_eq!(data, &[7; LEN]);
}

/// A listing for which a GET fails is no listing, never a shorter one.
#[test]
fn a_listing_is_whole_or_an_error() {
    let r = Rig::new();
    let mut c = r.client();
    let list = || {
        let mut ops = r.at(r.dir.0);
        ops.readdir(0, 1 << 20, &[FATTR4_SIZE]);
        ops
    };
    let forget = || {
        let slot = r.srv.shared.slot();
        slot.fs.read().unwrap().set_node_cache_cap(1);
        slot.fs.read().unwrap().set_node_cache_cap(100_000);
    };
    let (mut delayed, mut n) = (0, 1);
    loop {
        forget();
        let before = r.gets();
        r.net.fail_nth(BucketOp::Get, "/seg/", n, Fault::Before);
        let (status, replies) = c.call(b"list", list());
        let made = (r.gets() - before) as usize;
        r.net.heal();
        if status == NFS4ERR_DELAY {
            delayed += 1;
        } else {
            let Some(Reply::Dir { entries, eof, .. }) = replies.last() else {
                panic!("{status} {replies:?}");
            };
            assert_eq!((entries.len(), *eof), (COLD + 1, true), "GET {n}");
        }
        if made < n {
            break;
        }
        n += 5;
    }
    assert!(delayed > 3, "{delayed}");
}
