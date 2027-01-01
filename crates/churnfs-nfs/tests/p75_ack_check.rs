//! P75: check acknowledgements under real concurrency, through the server:
//! NFS clients change files on an object volume while store calls fail and
//! other nodes take the volume over. See ack_common for the rule and for
//! how to replay a seed; ack_check.rs of churnfs-object is the same check
//! at the engine.
//!
//! Only COMMIT and FILE_SYNC WRITE acknowledge. In this server either
//! covers everything the same client did before. A plain reply to CREATE,
//! RENAME or REMOVE is not counted: the server does not make these durable
//! before it answers yet (a later item of the federation plan, "durable
//! metadata replies").

#[path = "../../churnfs-object/tests/ack_common/mod.rs"]
mod ack_common;
#[path = "common/mod.rs"]
mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use ack_common::{count, gc_policy, Ctx, Kind, Op, Owner, Rng, Store, World, WORKERS};
use churnfs_core::engine::FaultPoint;
use churnfs_nfs::nfs4::{FILE_SYNC4, NFS4ERR_IO, NFS4_OK, UNSTABLE4};
use churnfs_object::{BucketOp, Fault, FaultBucket};
use common::{establish_client, NfsClient, Ops, Reply, TestServer};

/// Changes per client and owner.
const OPS: u64 = 25;
const LIVES: u64 = 2;

const SERVER: Kind = Kind {
    name: "server",
    test: "-p churnfs-nfs --test p75_ack_check ack_check_server",
    run: server_scenario,
    min_acks: 15,
};

/// What the clients of one server share.
struct Life {
    ctx: Arc<Ctx>,
    world: Arc<World>,
    n: u64,
    addr: SocketAddr,
    uuid: [u8; 16],
    ops: AtomicU64,
    /// Clients still running.
    left: AtomicUsize,
    /// Another owner may have the volume.
    replaced: AtomicBool,
    /// Held while faults are armed, and while there must be none.
    faults: Mutex<()>,
}

struct Running {
    net: Arc<FaultBucket>,
    life: Arc<Life>,
    threads: Vec<JoinHandle<()>>,
    srv: TestServer,
}

fn start(ctx: &Arc<Ctx>, world: &Arc<World>, n: u64, owner: Owner, eager: bool) -> Running {
    let Owner { fs, net, sink } = owner;
    sink.set_gc_policy(gc_policy(eager));
    ctx.event(n, "main", format!("serving generation {}", fs.generation()));
    let srv = common::spawn_server_with(fs);
    srv.shared.set_txg_interval_ms(2);
    let life = Arc::new(Life {
        ctx: Arc::clone(ctx),
        world: Arc::clone(world),
        n,
        addr: srv.addr,
        uuid: srv.uuid,
        ops: AtomicU64::new(0),
        left: AtomicUsize::new(WORKERS),
        replaced: AtomicBool::new(false),
        faults: Mutex::new(()),
    });
    let mut threads: Vec<_> = (0..WORKERS)
        .map(|w| {
            let life = Arc::clone(&life);
            std::thread::spawn(move || {
                let who = format!("client {w}");
                life.ctx.guard(n, &who, || Client::new(&life, w).run());
                life.left.fetch_sub(1, SeqCst);
            })
        })
        .collect();
    let (l, slot) = (Arc::clone(&life), srv.shared.slot());
    let faulty = Arc::clone(&net);
    let generation = move || sink.last_manifest().generation;
    threads.push(std::thread::spawn(move || {
        let mut rng = Rng::new(l.ctx.seed, n, 100);
        // The server repeats a commit until the store takes it, so there
        // must be one between two faults.
        let mut last = None;
        while l.left.load(SeqCst) > 0 && !l.ctx.failed() {
            let now = Some(generation());
            if now != last {
                last = now;
                let _faults = l.faults.lock().unwrap();
                if let Some(point) = arm(&l, &faulty, &mut rng) {
                    slot.fs.write().unwrap().set_fault_point(point);
                }
            }
            rng.sleep_up_to(Duration::from_millis(100));
        }
    }));
    // Some commits get several short segments, which go into a pack.
    let (l, slot) = (Arc::clone(&life), srv.shared.slot());
    threads.push(std::thread::spawn(move || {
        while l.left.load(SeqCst) > 0 && !l.ctx.failed() {
            slot.fs.write().unwrap().debug_close_segment();
            std::thread::sleep(Duration::from_millis(1));
        }
    }));
    Running {
        net,
        life,
        threads,
        srv,
    }
}

/// A COMMIT whose commit fails gets an error. Then, while there are no faults
/// and nobody else has the volume, it must succeed, whatever failed before.
/// The clients go on meanwhile.
fn recovers(run: &Running, dir: u64) {
    let life = &run.life;
    let who = "recovery";
    let _faults = life.faults.lock().unwrap();
    run.net.heal();
    let slot = run.srv.shared.slot();
    slot.fs.write().unwrap().clear_fault_point();
    let mut nfs = NfsClient::connect(&life.addr);
    let mut commit = || {
        let mut ops = Ops::new();
        ops.putfh(&life.uuid, dir);
        ops.commit();
        nfs.call(b"commit", ops).0
    };
    // Most faults are outages, which nobody is told of, and the error of the
    // others can be gone before the client wakes up: a new ticket of another
    // client clears it, and the next commit answers both. So the faults that
    // are drawn may never reach a client; this one is repeated until it does.
    let told = (0..100).any(|_| {
        slot.fs
            .write()
            .unwrap()
            .set_fault_point(FaultPoint::AfterFlush);
        let status = commit();
        slot.fs.write().unwrap().clear_fault_point();
        if status != NFS4_OK && status != NFS4ERR_IO {
            let what = format!("COMMIT with a fault: status {status}");
            life.ctx.fail(life.n, who, what);
        }
        status == NFS4ERR_IO
    });
    if !told {
        life.ctx
            .fail(life.n, who, "no COMMIT was told of 100 commits that failed");
    }
    count(&life.ctx.counters.failed_commits);
    life.ctx.event(life.n, who, "no faults now");
    // The first one can still get the error of an attempt from before.
    if commit() != NFS4_OK {
        let status = commit();
        if status != NFS4_OK {
            let what = format!("COMMIT failed without a fault: status {status}");
            life.ctx.fail(life.n, who, what);
        }
    }
}

/// Draw a fault. The server waits 100 ms after a failed commit, so there
/// are fewer than at the engine. No reads of segments fail: a change could
/// stop halfway, and only the server binary ends then (see p74).
fn arm(life: &Life, net: &FaultBucket, rng: &mut Rng) -> Option<FaultPoint> {
    use BucketOp::{Get, PutCreate, SegmentCreate};
    use Fault::{After, Before};
    let fail = |op, part, n, fault| {
        let what = format!("{op:?} {part} call {n}: {fault:?}");
        life.ctx.fault(life.n, what);
        net.fail_nth(op, part, n, fault);
    };
    match rng.below(9) {
        0 => fail(PutCreate, "/manifest/", 1, Before),
        1 => fail(PutCreate, "/manifest/", 1, After),
        2 => {
            fail(PutCreate, "/manifest/", 1, After);
            fail(Get, "/manifest/", 1, Before);
        }
        3 => fail(SegmentCreate, "", 1, Before),
        4 => fail(SegmentCreate, "", 1, After),
        5 => {
            // An outage of three tries.
            for n in 1..=3 {
                fail(PutCreate, "/manifest/", n, Before);
            }
        }
        6 => net.set_delay(PutCreate, Duration::from_micros(rng.below(3000))),
        _ => {
            let point = [
                FaultPoint::AfterFlush,
                FaultPoint::AfterBitmap,
                FaultPoint::AfterSync,
                FaultPoint::AfterSlotWrite,
            ][rng.below(4) as usize];
            life.ctx.fault(life.n, format!("{point:?}"));
            return Some(point);
        }
    }
    None
}

struct Client<'a> {
    life: &'a Life,
    rng: Rng,
    dir: usize,
    who: String,
    nfs: NfsClient,
    id: u64,
    inos: HashMap<String, u64>,
}

impl<'a> Client<'a> {
    fn new(life: &'a Life, w: usize) -> Self {
        let mut nfs = NfsClient::connect(&life.addr);
        let id = establish_client(&mut nfs, format!("client {w}").as_bytes());
        Client {
            life,
            rng: Rng::new(life.ctx.seed, life.n, 1 + w as u64),
            dir: life.n as usize % 2 * WORKERS + w,
            who: format!("client {w}"),
            nfs,
            id,
            inos: HashMap::new(),
        }
    }

    fn run(&mut self) {
        let dir = self.life.world.dirs[self.dir];
        let names: Vec<String> = {
            let track = self.life.world.track(self.dir);
            track.last().keys().cloned().collect()
        };
        for name in names {
            let found = self.nfs.lookup_fh(&self.life.uuid, dir, name.as_bytes());
            let ino = found.expect("a file of the last owner").inode;
            self.inos.insert(name, ino);
        }
        for _ in 0..OPS {
            if self.life.ctx.failed() || !self.change() {
                return;
            }
            // COMMIT; half of the times once more if it fails, with nothing
            // new to write.
            while self.rng.one_in(3) {
                let k = self.applied();
                let mut ops = Ops::new();
                ops.putfh(&self.life.uuid, dir);
                ops.commit();
                let status = self.nfs.call(b"commit", ops).0;
                if !self.settle(k, status) {
                    return;
                }
                if status == NFS4_OK || self.rng.one_in(2) {
                    break;
                }
            }
        }
    }

    fn applied(&self) -> u64 {
        self.life.world.track(self.dir).applied()
    }

    /// Handle the answer to a COMMIT or FILE_SYNC WRITE that covers state
    /// `k`. Returns false if this client must stop.
    fn settle(&mut self, k: u64, status: u32) -> bool {
        let life = self.life;
        if status == NFS4_OK {
            life.world
                .check_ack(&life.ctx, life.n, &self.who, self.dir, k);
            return true;
        }
        let what = format!("state {k} not acknowledged: status {status}");
        life.ctx.event(life.n, &self.who, &what);
        if life.replaced.load(SeqCst) {
            count(&life.ctx.counters.fenced);
            return false;
        }
        if status != NFS4ERR_IO {
            life.ctx.fail(life.n, &self.who, what);
        }
        count(&life.ctx.counters.failed_commits);
        true
    }

    /// Change the directory. Returns false if this client must stop.
    fn change(&mut self) -> bool {
        let life = self.life;
        let dir = life.world.dirs[self.dir];
        // The new state is possible as soon as the request is sent.
        let (op, k) = {
            let mut track = life.world.track(self.dir);
            let op = loop {
                let op = Op::draw(&mut self.rng, track.last());
                if !matches!(op, Op::Truncate(..)) {
                    break op;
                }
            };
            let next = op.apply(track.last());
            track.push(next);
            (op, track.applied())
        };
        life.ctx
            .event(life.n, &self.who, format!("state {k}: {op}"));
        let mut ops = Ops::new();
        let mut sync = false;
        match &op {
            Op::Create(n) => {
                ops.putfh(&life.uuid, dir);
                ops.open_create(self.id, b"owner", 3, n.as_bytes(), 0o644);
                ops.getfh();
            }
            Op::Write(n, off, data) => {
                sync = self.rng.one_in(3);
                ops.putfh(&life.uuid, self.inos[n]);
                ops.write(*off, if sync { FILE_SYNC4 } else { UNSTABLE4 }, data);
            }
            Op::Rename(a, b) => {
                ops.putfh(&life.uuid, dir);
                ops.savefh();
                ops.rename(a.as_bytes(), b.as_bytes());
            }
            Op::Unlink(n) => {
                ops.putfh(&life.uuid, dir);
                ops.remove(n.as_bytes());
            }
            Op::Truncate(..) => unreachable!(),
        }
        let Some((status, replies)) = self.nfs.try_call(b"change", ops) else {
            // The new owner may not have the change.
            if !life.replaced.load(SeqCst) {
                life.ctx.fail(life.n, &self.who, "connection closed");
            }
            count(&life.ctx.counters.fenced);
            return false;
        };
        life.ops.fetch_add(1, SeqCst);
        if sync {
            return self.settle(k, status);
        }
        if status != NFS4_OK {
            if life.replaced.load(SeqCst) {
                count(&life.ctx.counters.fenced);
            } else {
                let what = format!("{op}: status {status}");
                life.ctx.fail(life.n, &self.who, what);
            }
            return false;
        }
        match op {
            Op::Create(n) => {
                let Some(Reply::Fh(fh)) = replies.last() else {
                    panic!("no file handle: {replies:?}");
                };
                self.inos.insert(n, fh.inode);
            }
            Op::Rename(a, b) => {
                let ino = self.inos.remove(&a).unwrap();
                self.inos.insert(b, ino);
            }
            Op::Unlink(n) => {
                self.inos.remove(&n);
            }
            _ => {}
        }
        true
    }
}

/// Every restart is a takeover: the new owner opens the volume while the
/// old server still runs, so the commit of its clean shutdown is fenced and
/// cannot hide a loss.
fn server_scenario(ctx: &Arc<Ctx>) {
    let mut rng = Rng::new(ctx.seed, 0, 0);
    let (world, mut owner) = World::volume();
    let world = Arc::new(world);
    let Store::Volume(base) = &world.store else {
        unreachable!()
    };
    let eager = rng.one_in(4);
    let mut node = 0;
    let mut old: Option<Running> = None;
    let finish = |old: Running| {
        for t in old.threads {
            t.join().unwrap();
        }
        world.check_life(ctx, old.life.n, old.life.n as usize % 2);
        drop(old.srv);
    };
    for n in 0..LIVES {
        let run = start(ctx, &world, n, owner, eager);
        if let Some(old) = old.take() {
            finish(old);
        }
        let at = rng.below(WORKERS as u64 * OPS * 3 / 4);
        while run.life.ops.load(SeqCst) < at && run.life.left.load(SeqCst) > 0 {
            std::thread::sleep(Duration::from_micros(100));
        }
        if !ctx.failed() {
            recovers(&run, world.dirs[0]);
        }
        node += rng.below(2); // the same node or another one
        run.life.replaced.store(true, SeqCst);
        count(&ctx.counters.takeovers);
        old = Some(run);
        owner = match Owner::take_over(base, &format!("n{node}")) {
            Ok(o) => o,
            Err(e) => {
                ctx.fail(n, "main", format!("the next owner cannot open: {e}"));
                break;
            }
        };
        let gen = owner.fs.generation();
        ctx.event(n, "main", format!("n{node} opened generation {gen}"));
        if ctx.failed() {
            break;
        }
    }
    finish(old.unwrap());
}

#[test]
fn ack_check_server() {
    if let Some(c) = ack_common::run_fixed(&SERVER, &[1, 2]) {
        assert!(c.failed_commits.load(SeqCst) > 0, "no COMMIT failed");
        assert!(c.fenced.load(SeqCst) > 0, "no client met the new owner");
        assert!(c.packs.load(SeqCst) > 0, "no commit made a pack");
    }
}

/// Random seeds for CHURNFS_ACK_SECS seconds.
#[test]
#[ignore = "nightly"]
fn ack_check_server_nightly() {
    ack_common::run_nightly(&[&SERVER]);
}
