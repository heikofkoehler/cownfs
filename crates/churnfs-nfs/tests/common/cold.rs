//! A server of an object volume of which a part is not in memory, for the tests
//! of requests that wait for the store (docs/architecture.md, "Reads and the
//! lock"). Include it next to `common`.
#![allow(dead_code)]

use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::{FATTR4_CHANGE, FATTR4_SIZE, UNSTABLE4};
use churnfs_nfs::server::Shared;
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, open_volume, Bucket, BucketOp, FaultBucket, GcPolicy, MemObjectStore,
    ObjectVolume,
};

use crate::common::{self, NfsClient, Ops, Reply, TestServer};

pub const TIMEOUT: Duration = Duration::from_secs(60);
/// Each GET takes so long ...
pub const SLOW: Duration = Duration::from_secs(2);
/// ... and a request that needs none no longer than this. Much more than it
/// takes, since the machine may be busy.
pub const SOON: Duration = Duration::from_secs(1);
pub const LEN: usize = 3 * 4096;
/// Files in "cold", called f0, f1, ... All are empty but the one in the middle.
pub const COLD: usize = 1000;

/// A server of a volume with the directory "cold", which is not in memory,
/// and "warm", which is.
pub struct Rig {
    pub net: Arc<FaultBucket>,
    _sink: Arc<ObjectVolume>,
    pub srv: TestServer,
    /// Inode and generation of "cold", and of a file and a symlink in it.
    pub dir: (u64, u32),
    pub file: (u64, u32),
    pub link: (u64, u32),
    warm_dir: u64,
    pub warm: u64,
}

impl Rig {
    pub fn new() -> Rig {
        Self::with(|_| ())
    }

    /// What `more` adds is not in memory either.
    pub fn with(more: impl FnOnce(&mut Fs)) -> Rig {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, sink) =
            create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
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
            if i % 100 == 99 {
                // Short segments, so they go into a pack.
                fs.debug_close_segment();
            }
        }
        fs.mkdir(ROOT_INO, b"empty", 0o755, 0, 0).unwrap();
        fs.snapshot_create(b"s").unwrap();
        fs.commit().unwrap();
        assert!(sink.stats().packs > 0);
        more(&mut fs);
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
        let (fs, sink) = open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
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

    pub fn gets(&self) -> u64 {
        self.net.calls(BucketOp::Get) + self.net.calls(BucketOp::GetRange)
    }

    /// Each GET takes long from now on.
    pub fn slow(&self) {
        self.net.set_delay(BucketOp::Get, SLOW);
        self.net.set_delay(BucketOp::GetRange, SLOW);
    }

    pub fn client(&self) -> NfsClient {
        let c = NfsClient::connect(&self.srv.addr);
        c.set_reply_timeout(Duration::from_secs(300));
        c
    }

    pub fn at(&self, ino: u64) -> Ops {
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

    pub fn start(&self, ops: Ops) -> mpsc::Receiver<(u32, Vec<Reply>)> {
        let mut c = self.client();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(c.call(b"slow", ops));
        });
        rx
    }

    /// A GET is under way, and no more are finished than there were.
    pub fn wait_for_get(&self, before: u64) {
        let begin = Instant::now();
        while self.gets() == before {
            assert!(begin.elapsed() < TIMEOUT, "it reads nothing");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Others work on cached files. A writer that waits for the lock also
    /// keeps out the readers that come after it.
    pub fn nobody_waits(&self, what: &str) {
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
