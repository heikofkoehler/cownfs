//! Check acknowledgements under real concurrency, at the engine: volumes
//! with random store faults, takeovers and half-applied stops, and images
//! with commits that fail between their steps. See ack_common for the rule
//! and for how to replay a seed.

mod ack_common;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, RwLock};
use std::thread::JoinHandle;
use std::time::Duration;

use ack_common::{count, gc_policy, Counters, Ctx, Kind, Op, Owner, Rng, Store, World, WORKERS};
use churnfs_core::engine::{FaultPoint, Fs, FsError};
use churnfs_core::store::StoreError;
use churnfs_core::txg::TxgCoord;
use churnfs_object::{BucketOp, Fault, FaultBucket, MemObjectDevice};

/// Changes per worker and owner.
const OPS: u64 = 25;

const VOLUME: Kind = Kind {
    name: "volume",
    test: "-p churnfs-object --test ack_check ack_check_volume",
    run: volume_scenario,
    min_acks: 30,
};
const IMAGE: Kind = Kind {
    name: "image",
    test: "-p churnfs-object --test ack_check ack_check_image",
    run: image_scenario,
    min_acks: 40,
};

/// How the time of an owner ends.
#[derive(Debug, Clone, Copy, PartialEq)]
enum End {
    /// Dropped at a random step of a commit; the same node opens again.
    Crash,
    /// Another node takes the volume over while this one still works.
    Takeover,
    /// What is read from the store is damaged until a change stops halfway.
    HalfApplied,
}

/// What the threads of one owner share.
struct Life {
    ctx: Arc<Ctx>,
    world: Arc<World>,
    n: u64,
    end: End,
    fs: Arc<RwLock<Fs>>,
    txg: Arc<TxgCoord>,
    /// None: an image.
    net: Option<Arc<FaultBucket>>,
    ops: AtomicU64,
    /// Workers still running.
    left: AtomicUsize,
    /// Another node may own the volume.
    replaced: AtomicBool,
    /// A read from the store may fail, and so a change halfway.
    reads_fail: AtomicBool,
}

/// Is this the error of an injected fault?
fn injected(e: &FsError) -> bool {
    matches!(
        e,
        FsError::Store(StoreError::Io(_) | StoreError::Corrupt { .. })
            | FsError::Corrupt(_)
            | FsError::InjectedFault(_)
    )
}

impl Life {
    fn start(
        ctx: &Arc<Ctx>,
        world: &Arc<World>,
        n: u64,
        end: End,
        fs: Fs,
        net: Option<Arc<FaultBucket>>,
    ) -> (Arc<Life>, Vec<JoinHandle<()>>) {
        ctx.event(n, "main", format!("owner starts, end: {end:?}"));
        let txg = fs.txg();
        let life = Arc::new(Life {
            ctx: Arc::clone(ctx),
            world: Arc::clone(world),
            n,
            end,
            fs: Arc::new(RwLock::new(fs)),
            txg,
            net,
            ops: AtomicU64::new(0),
            left: AtomicUsize::new(WORKERS),
            replaced: AtomicBool::new(false),
            reads_fail: AtomicBool::new(false),
        });
        if let Store::Image(_, _, live) = &world.store {
            *live.lock().unwrap() = Some(Arc::clone(&life.fs));
        }
        // Changes and tickets of others hide a failed stage that the engine
        // forgot. So one worker is alone at times.
        let mut rng = Rng::new(ctx.seed, n, 101);
        let alone = rng.one_in(3).then(|| rng.below(WORKERS as u64) as usize);
        let mut threads: Vec<_> = (0..WORKERS)
            .map(|w| {
                let life = Arc::clone(&life);
                std::thread::spawn(move || {
                    let who = format!("worker {w}");
                    life.ctx.guard(n, &who, || {
                        if alone.is_some_and(|a| a != w) {
                            return;
                        }
                        Worker {
                            rng: Rng::new(life.ctx.seed, n, 1 + w as u64),
                            dir: life.bank() * WORKERS + w,
                            who: who.clone(),
                            life: &life,
                        }
                        .run()
                    });
                    life.left.fetch_sub(1, SeqCst);
                })
            })
            .collect();
        let l = Arc::clone(&life);
        threads.push(std::thread::spawn(move || {
            l.ctx.guard(n, "committer", || l.committer());
            // After a panic: nobody may wait for ever.
            while l.left.load(SeqCst) > 0 {
                l.txg.set_error("the committer is gone".into());
                std::thread::sleep(Duration::from_millis(1));
            }
        }));
        (life, threads)
    }

    fn bank(&self) -> usize {
        self.n as usize % 2
    }

    fn event(&self, who: &str, what: impl std::fmt::Display) {
        self.ctx.event(self.n, who, what);
    }

    fn fail(&self, who: &str, what: impl std::fmt::Display) {
        self.ctx.fail(self.n, who, what);
    }

    /// Can the filesystem go on after an error? If not, check that it had a
    /// reason to stop.
    fn goes_on(&self, who: &str, state: Result<(), FsError>) -> bool {
        match state {
            Ok(()) => return true,
            Err(FsError::Fenced) if self.replaced.load(SeqCst) => {}
            Err(FsError::HalfApplied(_)) if self.reads_fail.load(SeqCst) => {}
            Err(e) => self.fail(who, format!("stopped without a reason: {e}")),
        }
        false
    }

    /// Background commits in a loop, with faults, until every worker is
    /// done. It must go on after Fenced and HalfApplied, or a waiter whose
    /// ticket cleared the error would wait for ever.
    fn committer(&self) {
        let who = "committer";
        let mut rng = Rng::new(self.ctx.seed, self.n, 100);
        loop {
            let last = self.left.load(SeqCst) == 0;
            if last && self.end == End::Takeover {
                return;
            }
            // Not always: this commit makes the crash below harmless.
            if last && rng.one_in(2) && self.fs.read().unwrap().check_writable().is_ok() {
                return self.recovers(rng);
            }
            self.arm(&mut rng);
            // A crash can come after each step.
            let steps = if last { rng.below(4) } else { 3 };
            if let Err(e) = self.cycle(steps, rng.one_in(2)) {
                self.event(who, format!("commit failed: {e}"));
                let stopped = matches!(e, FsError::Fenced | FsError::HalfApplied(_));
                if !stopped {
                    if !injected(&e) {
                        self.fail(who, format!("commit failed: {e}"));
                    }
                    count(&self.ctx.counters.failed_commits);
                } else {
                    self.goes_on(who, Err(e));
                }
                if rng.one_in(2) || self.ctx.failed() {
                    self.txg.set_error("a commit failed".into());
                }
            }
            if last {
                return self.event(who, format!("crash after {steps} steps of a commit"));
            }
            rng.sleep_up_to(Duration::from_millis(2));
        }
    }

    /// The workers are done and nobody else has the volume: without faults
    /// the next change and commit must succeed, whatever failed before.
    fn recovers(&self, rng: Rng) {
        let who = "recovery";
        // First what is committed now: a new commit could save a lost change.
        self.world.check_all(&self.ctx, self.n, None);
        if let Some(net) = &self.net {
            net.heal();
        }
        self.fs.write().unwrap().clear_fault_point();
        self.reads_fail.store(false, SeqCst);
        self.event(who, "no more faults");
        let mut worker = Worker {
            life: self,
            rng,
            dir: self.bank() * WORKERS,
            who: who.into(),
        };
        if !worker.change() {
            return; // reported
        }
        let r = self.fs.write().unwrap().commit();
        match r {
            Ok(()) => {
                let k = worker.applied();
                self.world.check_ack(&self.ctx, self.n, who, worker.dir, k);
            }
            Err(e) => self.fail(who, format!("commit failed without a fault: {e}")),
        }
    }

    /// One background commit, or its first `steps` steps. The server holds
    /// one guard for stage and write; without it, changes and tickets come
    /// in between.
    fn cycle(&self, steps: u64, one_guard: bool) -> Result<(), FsError> {
        if steps == 0 {
            return Ok(());
        }
        let mut fs = self.fs.read().unwrap();
        let Some(p) = fs.prepare_sync()? else {
            return Ok(());
        };
        if !one_guard {
            drop(fs);
            std::thread::yield_now();
            fs = self.fs.read().unwrap();
        }
        if steps >= 2 {
            fs.write_sync(&p)?;
        }
        drop(fs);
        if steps >= 3 {
            self.fs.write().unwrap().finish_sync(p)?;
        }
        Ok(())
    }

    /// Draw the faults of one commit.
    fn arm(&self, rng: &mut Rng) {
        use BucketOp::{Get, PutCreate, SegmentCreate, SegmentRead};
        use Fault::{After, Before, Broken, Short};
        let mut points = vec![
            FaultPoint::AfterFlush,
            FaultPoint::AfterBitmap,
            FaultPoint::AfterSync,
            FaultPoint::AfterSlotWrite,
        ];
        let point = |points: &[FaultPoint], rng: &mut Rng| {
            let p = points[rng.below(points.len() as u64) as usize];
            self.ctx.fault(self.n, format!("{p:?}"));
            self.fs.write().unwrap().set_fault_point(p);
        };
        let Some(net) = &self.net else {
            points.extend([FaultPoint::AfterQuotaTable, FaultPoint::AfterFinalSync]);
            if rng.one_in(2) {
                point(&points, rng);
            }
            return;
        };
        let fail = |op, part, n, fault| {
            self.ctx
                .fault(self.n, format!("{op:?} {part} call {n}: {fault:?}"));
            net.fail_nth(op, part, n, fault);
        };
        if self.end == End::HalfApplied && rng.one_in(4) {
            self.reads_fail.store(true, SeqCst);
            let n = 1 + rng.below(60) as usize;
            let fault = if rng.one_in(2) {
                Broken
            } else {
                Short(rng.below(5000) as usize)
            };
            fail(SegmentRead, "", n, fault);
        }
        if rng.one_in(2) {
            return;
        }
        // Never Short on a manifest: the log compares bytes, so a cut read
        // would look like another owner. Real clients report it as an error.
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
                self.reads_fail.store(true, SeqCst);
                fail(SegmentCreate, "", 1, After);
                fail(SegmentRead, "", 1, Before);
            }
            6 => {
                self.reads_fail.store(true, SeqCst);
                self.ctx.fault(self.n, "store is down");
                net.set_down(true);
                // Not by the committer: a change that waits for the store
                // keeps it out.
                let (net, long) = (Arc::clone(net), rng.below(20));
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(long));
                    net.set_down(false);
                });
            }
            7 => net.set_delay(PutCreate, Duration::from_micros(rng.below(3000))),
            _ => point(&points, rng),
        }
    }
}

struct Worker<'a> {
    life: &'a Life,
    rng: Rng,
    dir: usize,
    who: String,
}

impl Worker<'_> {
    fn run(&mut self) {
        let mut left = OPS;
        while left > 0 && !self.life.ctx.failed() {
            left -= 1;
            if !self.change() {
                return;
            }
            match self.rng.below(4) {
                0 | 1 => {
                    if !self.acknowledge() {
                        return;
                    }
                }
                2 => {
                    let (k, ticket) = (self.applied(), self.ticket());
                    let mut alive = true;
                    for _ in 0..(1 + self.rng.below(3)).min(left) {
                        left -= 1;
                        alive = alive && self.change();
                    }
                    // Also after a takeover: if this is acknowledged, the
                    // new owner must have it.
                    let r = ticket.and_then(|t| self.wait(t));
                    if !self.settle(k, r) || !alive {
                        return;
                    }
                }
                _ => {}
            }
        }
    }

    fn applied(&self) -> u64 {
        self.life.world.track(self.dir).applied()
    }

    /// Change the directory. Returns false if the filesystem has stopped.
    fn change(&mut self) -> bool {
        let life = self.life;
        let mut track = life.world.track(self.dir);
        let op = Op::draw(&mut self.rng, track.last());
        let mut fs = life.fs.write().unwrap();
        // All tree reads here are under the write lock. That matters while
        // the node cache is tiny: concurrent readers could evict each
        // other's nodes and panic.
        let r = apply(&mut fs, life.world.dirs[self.dir], &op);
        // Some commits get several short segments, which go into a pack.
        if life.ops.fetch_add(1, SeqCst) % 8 == 7 && life.net.is_some() {
            fs.debug_close_segment();
        }
        match r {
            Ok(()) => {
                let next = op.apply(track.last());
                track.push(next);
                life.event(&self.who, format!("state {}: {op}", track.applied()));
                true
            }
            Err(e) => {
                life.event(&self.who, format!("{op}: {e}"));
                let on = life.goes_on(&self.who, fs.check_writable());
                // It goes on, so nothing changed: the next check proves it.
                if on && !(injected(&e) && life.reads_fail.load(SeqCst)) {
                    life.fail(&self.who, format!("{op}: {e}"));
                }
                if fs.is_fenced() {
                    count(&life.ctx.counters.fenced);
                }
                on
            }
        }
    }

    fn ticket(&mut self) -> Result<u64, FsError> {
        let fs = &self.life.fs;
        if self.rng.below(3) < 2 {
            Ok(fs.read().unwrap().mark_txg_dirty())
        } else if self.life.end == End::HalfApplied {
            fs.write().unwrap().commit_async() // tiny node cache, see change()
        } else {
            fs.read().unwrap().commit_async()
        }
    }

    fn wait(&self, ticket: u64) -> Result<(), FsError> {
        let lost = |e| FsError::Store(StoreError::Io(std::io::Error::other(e)));
        self.life.txg.wait(ticket).map_err(lost)
    }

    /// Handle the answer for state `k`; true if it is acknowledged or the
    /// worker can go on.
    fn settle(&mut self, k: u64, r: Result<(), FsError>) -> bool {
        let life = self.life;
        let Err(e) = r else {
            life.world
                .check_ack(&life.ctx, life.n, &self.who, self.dir, k);
            return true;
        };
        life.event(&self.who, format!("state {k} not acknowledged: {e}"));
        let fs = life.fs.read().unwrap();
        let on = life.goes_on(&self.who, fs.check_writable());
        if on && !injected(&e) {
            life.fail(&self.who, format!("commit failed: {e}"));
        }
        if fs.is_fenced() {
            count(&life.ctx.counters.fenced);
        }
        on
    }

    /// Get the current state acknowledged. If that fails, half of the times
    /// try again with no new change: an engine that forgot a failed stage
    /// finds nothing to commit then.
    fn acknowledge(&mut self) -> bool {
        loop {
            let k = self.applied();
            let r = if self.rng.one_in(4) {
                self.life.fs.write().unwrap().commit()
            } else {
                self.ticket().and_then(|t| self.wait(t))
            };
            let failed = r.is_err();
            if !self.settle(k, r) {
                return false;
            }
            if !failed || self.rng.one_in(2) || self.life.ctx.failed() {
                return true;
            }
        }
    }
}

fn apply(fs: &mut Fs, dir: u64, op: &Op) -> Result<(), FsError> {
    let ino = |fs: &Fs, name: &str| {
        let found = fs.lookup(dir, name.as_bytes())?;
        found.map(|(ino, _)| ino).ok_or(FsError::NotFound)
    };
    match op {
        Op::Create(n) => fs.create(dir, n.as_bytes(), 0o644, 0, 0).map(|_| ()),
        Op::Write(n, off, data) => fs.write(ino(fs, n)?, *off, data),
        Op::Truncate(n, size) => fs.truncate(ino(fs, n)?, *size),
        Op::Rename(a, b) => fs.rename(dir, a.as_bytes(), dir, b.as_bytes()),
        Op::Unlink(n) => fs.unlink(dir, n.as_bytes()),
    }
}

/// Wait for the threads of an owner and close it without a commit.
fn finish(ctx: &Ctx, (life, threads): (Arc<Life>, Vec<JoinHandle<()>>)) {
    for t in threads {
        t.join().unwrap();
    }
    if !ctx.failed() {
        let state = life.fs.read().unwrap().check_writable();
        if matches!(state, Err(FsError::HalfApplied(_))) {
            count(&ctx.counters.half_applied);
        }
    }
    if let Store::Image(_, _, live) = &life.world.store {
        *live.lock().unwrap() = None;
    }
    let life = Arc::into_inner(life).expect("no thread is left");
    drop(Arc::into_inner(life.fs).expect("no reader is left"));
}

fn volume_scenario(ctx: &Arc<Ctx>) {
    let mut rng = Rng::new(ctx.seed, 0, 0);
    let (world, mut owner) = World::volume();
    let world = Arc::new(world);
    let Store::Volume(base) = &world.store else {
        unreachable!()
    };
    let eager = rng.one_in(4);
    let lives = 3 + rng.below(3);
    let mut node = 0;
    let mut old = None;
    for n in 0..lives {
        let end = match rng.below(8) {
            0..=2 => End::Crash,
            3..=5 => End::Takeover,
            _ => End::HalfApplied,
        };
        let Owner { fs, net, sink } = owner;
        sink.set_gc_policy(gc_policy(eager));
        if end == End::HalfApplied {
            // Nodes and blocks come from the store every time.
            fs.set_node_cache_cap(2);
            sink.device().set_cache_segments(0);
        }
        let (life, threads) = Life::start(ctx, &world, n, end, fs, Some(net));
        if let Some(old) = old.take() {
            finish(ctx, old);
            world.check_life(ctx, n - 1, (life.bank() + 1) % 2);
        }
        if end == End::Takeover {
            let at = rng.below(WORKERS as u64 * OPS * 3 / 4);
            while life.ops.load(SeqCst) < at && life.left.load(SeqCst) > 0 {
                std::thread::sleep(Duration::from_micros(100));
            }
            node += 1;
            life.replaced.store(true, SeqCst);
            count(&ctx.counters.takeovers);
            old = Some((life, threads));
        } else {
            finish(ctx, (life, threads));
            count(&ctx.counters.crashes);
        }
        owner = match Owner::take_over(base, &format!("n{node}")) {
            Ok(o) => o,
            Err(e) => {
                ctx.fail(n, "main", format!("the next owner cannot open: {e}"));
                if let Some(old) = old {
                    finish(ctx, old);
                }
                return;
            }
        };
        let gen = owner.fs.generation();
        ctx.event(n, "main", format!("n{node} opened generation {gen}"));
        if old.is_none() {
            world.check_life(ctx, n, n as usize % 2);
        }
        if ctx.failed() {
            break;
        }
    }
    if let Some(old) = old {
        finish(ctx, old);
        world.check_life(ctx, lives - 1, (lives as usize - 1) % 2);
    }
}

fn image_scenario(ctx: &Arc<Ctx>) {
    const BLOCKS: u64 = 4096;
    let mut rng = Rng::new(ctx.seed, 0, 0);
    let (world, mut fs) = World::image(BLOCKS);
    let world = Arc::new(world);
    let Store::Image(store, ..) = &world.store else {
        unreachable!()
    };
    for n in 0..3 + rng.below(3) {
        finish(ctx, Life::start(ctx, &world, n, End::Crash, fs, None));
        count(&ctx.counters.crashes);
        let dev = MemObjectDevice::with_store(Arc::clone(store), "", BLOCKS);
        fs = match Fs::open_on(Arc::new(dev)) {
            Ok(fs) => fs,
            Err(e) => return ctx.fail(n, "main", format!("cannot open again: {e}")),
        };
        world.check_life(ctx, n, n as usize % 2);
        if ctx.failed() {
            return;
        }
    }
}

#[test]
fn the_rule() {
    ack_common::check_the_rule();
}

/// The seeds here and below cover every end of an owner, and find an engine
/// that forgets a failed stage more often than others do.
#[test]
fn ack_check_volume() {
    let Some(c) = ack_common::run_fixed(&VOLUME, &[1, 2, 3, 4, 5, 14, 30, 37]) else {
        return;
    };
    let Counters {
        failed_commits,
        takeovers,
        half_applied,
        crashes,
        fenced,
        packs,
        ..
    } = &c;
    for (name, n) in [
        ("failed commits", failed_commits),
        ("takeovers", takeovers),
        ("half-applied stops", half_applied),
        ("crashes", crashes),
        ("fenced workers", fenced),
        ("packs", packs),
    ] {
        assert!(n.load(SeqCst) > 0, "the seeds covered no {name}");
    }
}

#[test]
fn ack_check_image() {
    if let Some(c) = ack_common::run_fixed(&IMAGE, &[1, 12, 14, 16]) {
        assert!(c.failed_commits.load(SeqCst) > 0);
    }
}

/// Random seeds for CHURNFS_ACK_SECS seconds.
#[test]
#[ignore = "nightly"]
fn ack_check_nightly() {
    ack_common::run_nightly(&[&VOLUME, &IMAGE]);
}
