//! Shared by the acknowledgement checks of churnfs-object (ack_check.rs, the
//! engine) and churnfs-nfs (p75_ack_check.rs, the server): several threads
//! change files and wait for commits while random store calls fail and other
//! nodes take the volume over. After every acknowledgement the newest
//! committed generation must contain what was acknowledged.
//!
//! The rule for every check: each worker owns one directory and numbers the
//! states it puts it through. The committed directory must equal one of
//! these states, not older than the last acknowledged one. Changes that were
//! not acknowledged may or may not be there.
//!
//! At the level `local` (`World::local`) what was acknowledged may be missing if
//! the newest manifest says so: by its mark while the owner lives, by its loss
//! after a takeover. It must still be one of the states.
//!
//! A seed fixes the operations and the faults drawn, NOT the timing of the
//! threads. A failing seed may need several runs to fail again:
//! `CHURNFS_ACK_SEED=<n>` repeats it up to 100 times.
#![allow(dead_code)]

use std::collections::{BTreeMap, VecDeque};
use std::io::Write;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::{
    create_volume, open_volume, open_volume_read_only, Bucket, FaultBucket, GcPolicy, ManifestLog,
    MemObjectDevice, MemObjectStore, ObjectVolume, VolumeKeys,
};

/// Worker threads of one owner; each has its own directory.
pub const WORKERS: usize = 4;
/// Owners use the two banks of directories in turn, so the other bank shows
/// whether old acknowledged data stays.
pub const DIRS: usize = 2 * WORKERS;
const NAMES: usize = 8;
const BLOCK: u64 = 4096;
const HANG: Duration = Duration::from_secs(60);

// -- random numbers --------------------------------------------------------

/// Splitmix64. Every thread has its own stream.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64, life: u64, role: u64) -> Self {
        let mut r = Rng(seed);
        for n in [life, role] {
            r.0 = r.next() ^ n;
        }
        r
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// True once in `n` times.
    pub fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn bytes(&mut self, n: usize) -> Vec<u8> {
        let mut v = Vec::with_capacity(n + 8);
        while v.len() < n {
            v.extend_from_slice(&self.next().to_le_bytes());
        }
        v.truncate(n);
        v
    }

    pub fn sleep_up_to(&mut self, d: Duration) {
        std::thread::sleep(Duration::from_micros(self.below(d.as_micros() as u64 + 1)));
    }
}

fn random_seed() -> u64 {
    use std::io::Read;
    let mut b = [0u8; 4];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut b))
        .expect("/dev/urandom readable");
    u32::from_le_bytes(b) as u64
}

// -- the model -------------------------------------------------------------

/// The files of one directory.
pub type State = BTreeMap<String, Vec<u8>>;

/// One change of a worker's directory. Each is a single `Fs` call, so no
/// commit may contain a part of it.
pub enum Op {
    Create(String),
    Write(String, u64, Vec<u8>),
    Truncate(String, u64),
    Rename(String, String),
    Unlink(String),
}

impl std::fmt::Display for Op {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Op::Create(n) => write!(f, "create {n}"),
            Op::Write(n, off, d) => write!(f, "write {n} at {off}, {} bytes", d.len()),
            Op::Truncate(n, size) => write!(f, "truncate {n} to {size}"),
            Op::Rename(a, b) => write!(f, "rename {a} to {b}"),
            Op::Unlink(n) => write!(f, "unlink {n}"),
        }
    }
}

impl Op {
    /// A random change that is valid in `s`.
    pub fn draw(rng: &mut Rng, s: &State) -> Op {
        let used: Vec<&String> = s.keys().collect();
        let free: Vec<String> = (0..NAMES)
            .map(|i| format!("f{i}"))
            .filter(|n| !s.contains_key(n))
            .collect();
        if used.is_empty() {
            return Op::Create(free[0].clone());
        }
        let file = used[rng.below(used.len() as u64) as usize].clone();
        let other = used[rng.below(used.len() as u64) as usize].clone();
        let new = (!free.is_empty()).then(|| free[rng.below(free.len() as u64) as usize].clone());
        match (rng.below(16), new) {
            (0..=2, Some(new)) => Op::Create(new),
            (3 | 4, Some(new)) => Op::Rename(file, new),
            (5 | 6, _) if other != file => Op::Rename(file, other),
            (7, _) => Op::Unlink(file),
            (8, _) => Op::Truncate(file, rng.below(4 * BLOCK)),
            _ => {
                let size = s[&file].len() as u64;
                let off = if rng.one_in(2) {
                    0
                } else {
                    rng.below(size.min(4 * BLOCK) + 1)
                };
                let len = match rng.below(4) {
                    0 => 1,
                    1 => BLOCK,
                    _ => 1 + rng.below(3 * BLOCK),
                };
                Op::Write(file, off, rng.bytes(len as usize))
            }
        }
    }

    pub fn apply(&self, s: &State) -> State {
        let mut s = s.clone();
        match self {
            Op::Create(n) => {
                s.insert(n.clone(), Vec::new());
            }
            Op::Write(n, off, data) => {
                let f = s.get_mut(n).unwrap();
                let (off, end) = (*off as usize, *off as usize + data.len());
                f.resize(f.len().max(end), 0);
                f[off..end].copy_from_slice(data);
            }
            Op::Truncate(n, size) => s.get_mut(n).unwrap().resize(*size as usize, 0),
            Op::Rename(a, b) => {
                let f = s.remove(a).unwrap();
                s.insert(b.clone(), f);
            }
            Op::Unlink(n) => {
                s.remove(n);
            }
        }
        s
    }
}

/// What may be committed for one directory.
pub struct Track {
    /// Numbered states, ascending. Some below the floor are kept, only to
    /// tell a lost change from a corrupt one.
    states: VecDeque<(u64, State)>,
    /// The newest acknowledged state.
    floor: u64,
    /// The newest state found in a committed generation.
    seen: u64,
    /// The newest manifest says that acknowledged changes may be missing.
    may_lack: bool,
}

impl Track {
    pub fn new(s: State) -> Self {
        Track {
            states: VecDeque::from([(0, s)]),
            floor: 0,
            seen: 0,
            may_lack: false,
        }
    }

    pub fn applied(&self) -> u64 {
        self.states.back().unwrap().0
    }

    pub fn last(&self) -> &State {
        &self.states.back().unwrap().1
    }

    pub fn push(&mut self, s: State) {
        self.states.push_back((self.applied() + 1, s));
    }

    /// State `k` was acknowledged.
    pub fn ack(&mut self, k: u64) {
        self.floor = self.floor.max(k);
        while self.states[0].0 + 20 < self.floor.min(self.seen) {
            self.states.pop_front();
        }
    }

    /// Check a committed state against the rule. Different numbers can have
    /// equal states (create, then unlink): the lowest valid one counts, so
    /// that this never reports a sound state.
    pub fn judge(&mut self, got: &State) -> Result<u64, String> {
        let low = match self.may_lack {
            true => self.seen,
            false => self.floor.max(self.seen),
        };
        let of = |(k, s): &(u64, State)| (s == got).then_some(*k);
        if let Some(k) = self.states.iter().filter(|(k, _)| *k >= low).find_map(of) {
            self.seen = k;
            return Ok(k);
        }
        let (floor, seen, applied) = (self.floor, self.seen, self.applied());
        Err(match self.states.iter().rev().find_map(of) {
            Some(k) if k < floor => format!(
                "acknowledged but lost: state {k} is committed, \
                 {floor} was acknowledged, {applied} applied"
            ),
            Some(k) => format!("committed state went back from {seen} to {k}"),
            None => format!(
                "mixed or corrupt state: it matches none of the states up to {applied} \
                 ({floor} was acknowledged)\n  committed: {}\n  {floor}: {}\n  {applied}: {}",
                describe(got),
                self.states
                    .iter()
                    .find(|(k, _)| *k == floor)
                    .map_or(String::new(), |(_, s)| describe(s)),
                describe(self.last())
            ),
        })
    }

    /// The owner is gone: only the committed state `k` is left.
    fn adopt(&mut self, k: u64) {
        self.states.retain(|(i, _)| *i == k);
        self.floor = k;
        self.seen = k;
    }
}

fn describe(s: &State) -> String {
    let files: Vec<String> = s
        .iter()
        .map(|(n, d)| {
            let sum = churnfs_core::checksum::checksum32(d);
            format!("{n}:{}:{sum:08x}", d.len())
        })
        .collect();
    format!("[{}]", files.join(" "))
}

// -- one scenario ----------------------------------------------------------

#[derive(Default)]
pub struct Counters {
    pub scenarios: AtomicU64,
    /// Acknowledgements whose change was found in a committed generation.
    pub acks: AtomicU64,
    /// The newest generation moved on too often to be read. The check at
    /// the end of the owner's life covers these.
    pub deferred: AtomicU64,
    pub faults: AtomicU64,
    pub failed_commits: AtomicU64,
    pub takeovers: AtomicU64,
    pub half_applied: AtomicU64,
    pub crashes: AtomicU64,
    /// Workers that ended because their owner was fenced.
    pub fenced: AtomicU64,
    /// Packs of segments in the store, seen at the end of each owner.
    pub packs: AtomicU64,
}

pub fn count(c: &AtomicU64) {
    c.fetch_add(1, SeqCst);
}

impl Counters {
    fn all(&self) -> [&AtomicU64; 10] {
        [
            &self.scenarios,
            &self.acks,
            &self.deferred,
            &self.faults,
            &self.failed_commits,
            &self.takeovers,
            &self.half_applied,
            &self.crashes,
            &self.fenced,
            &self.packs,
        ]
    }

    /// The summary line; the nightly job looks for it. Fails if fewer than
    /// `min_acks` acknowledgements per scenario were checked.
    fn report(&self, kind: &Kind, min_acks: u64) {
        let [n, acks, deferred, faults, failed, takeovers, half, crashes, fenced, packs] =
            self.all().map(|c| c.load(SeqCst));
        println!(
            "ack check: {}: {n} scenarios, {acks} acknowledgements checked, {deferred} deferred, \
             {faults} faults drawn, {failed} failed commits, {takeovers} takeovers, {half} half-applied stops, \
             {crashes} crashes, {fenced} fenced workers, {packs} packs",
            kind.name
        );
        assert!(
            acks > 0 && acks >= n * min_acks,
            "{}: only {acks} acknowledgements checked in {n} scenarios, \
             expected at least {min_acks} each on average",
            kind.name
        );
    }
}

/// How to run one kind of scenario.
pub struct Kind {
    pub name: &'static str,
    /// Arguments of `cargo test` that run its fixed seeds.
    pub test: &'static str,
    pub run: fn(&Arc<Ctx>),
    /// Acknowledgements to check per scenario, on average: well below the
    /// normal number, but far above that of an engine that can hardly
    /// commit.
    pub min_acks: u64,
}

/// The state of a running scenario.
pub struct Ctx {
    pub seed: u64,
    start: Instant,
    events: Mutex<VecDeque<String>>,
    failure: Mutex<Option<String>>,
    failed: AtomicBool,
    pub counters: Counters,
}

impl Ctx {
    fn new(seed: u64) -> Arc<Self> {
        Arc::new(Ctx {
            seed,
            start: Instant::now(),
            events: Mutex::default(),
            failure: Mutex::default(),
            failed: AtomicBool::new(false),
            counters: Counters::default(),
        })
    }

    /// Remember what `who` in life `life` did.
    pub fn event(&self, life: u64, who: &str, what: impl std::fmt::Display) {
        let ms = self.start.elapsed().as_secs_f64() * 1e3;
        let line = format!("{ms:9.2} ms  life {life}  {who:<9}  {what}");
        let mut ev = self.events.lock().unwrap();
        if ev.len() == 100 {
            ev.pop_front();
        }
        ev.push_back(line);
    }

    /// A fault was drawn. It may hit nothing if no matching call comes.
    pub fn fault(&self, life: u64, what: impl std::fmt::Display) {
        count(&self.counters.faults);
        self.event(life, "faults", what);
    }

    /// Record a failure; the first one counts. All threads then stop.
    pub fn fail(&self, life: u64, who: &str, what: impl std::fmt::Display) {
        let mut f = self.failure.lock().unwrap();
        if f.is_none() {
            self.event(life, who, format!("FAILED: {what}"));
            *f = Some(format!("life {life}, {who}: {what}"));
        }
        self.failed.store(true, SeqCst);
    }

    pub fn failed(&self) -> bool {
        self.failed.load(SeqCst)
    }

    /// Run a thread's body; a panic fails the scenario.
    pub fn guard(&self, life: u64, who: &str, f: impl FnOnce()) {
        if let Err(p) = catch_unwind(AssertUnwindSafe(f)) {
            let msg = p
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()));
            self.fail(life, who, format!("panic: {}", msg.unwrap_or_default()));
        }
    }

    fn dump(&self, kind: &Kind, what: &str) -> String {
        let events: Vec<String> = self.events.lock().unwrap().iter().cloned().collect();
        format!(
            "ack check failed: {} seed {}\n{what}\n\
             replay: CHURNFS_ACK_SEED={} cargo test {} -- --nocapture\n\
             last events:\n{}\n",
            kind.name,
            self.seed,
            self.seed,
            kind.test,
            events.join("\n")
        )
    }
}

/// Run one scenario; panics with its seed and last events if it fails.
fn run_seed(kind: &'static Kind, seed: u64, total: &Counters) {
    println!("ack check: {} seed {seed}", kind.name);
    let ctx = Ctx::new(seed);
    let (done, hung) = mpsc::channel::<()>();
    let dog = {
        let ctx = Arc::clone(&ctx);
        std::thread::spawn(move || {
            if hung.recv_timeout(HANG) == Err(mpsc::RecvTimeoutError::Timeout) {
                // Not eprintln: the test harness would capture it, and
                // exit() would lose it.
                let msg = ctx.dump(kind, &format!("no end after {HANG:?}"));
                let _ = std::io::stderr().write_all(msg.as_bytes());
                std::process::exit(101);
            }
        })
    };
    ctx.guard(0, "main", || (kind.run)(&ctx));
    drop(done);
    dog.join().unwrap();
    let failure = ctx.failure.lock().unwrap().take();
    if let Some(what) = failure {
        panic!("{}", ctx.dump(kind, &what));
    }
    count(&ctx.counters.scenarios);
    for (t, c) in total.all().into_iter().zip(ctx.counters.all()) {
        t.fetch_add(c.load(SeqCst), SeqCst);
    }
}

fn env(name: &str) -> Option<u64> {
    let v = std::env::var(name).ok()?;
    Some(v.parse().unwrap_or_else(|_| panic!("{name}={v}")))
}

/// Run the fixed seeds, or up to 100 times the one in CHURNFS_ACK_SEED.
/// Returns None in that case: its coverage says nothing.
pub fn run_fixed(kind: &'static Kind, seeds: &[u64]) -> Option<Counters> {
    let total = Counters::default();
    if let Some(seed) = env("CHURNFS_ACK_SEED") {
        for _ in 0..100 {
            run_seed(kind, seed, &total);
        }
        total.report(kind, 0);
        return None;
    }
    for &seed in seeds {
        run_seed(kind, seed, &total);
    }
    total.report(kind, kind.min_acks);
    Some(total)
}

/// Run new random seeds for CHURNFS_ACK_SECS seconds (default 60).
pub fn run_nightly(kinds: &[&'static Kind]) {
    let limit = Duration::from_secs(env("CHURNFS_ACK_SECS").unwrap_or(60));
    let start = Instant::now();
    // Each kind has its own, so that none can hide behind another.
    let totals: Vec<_> = kinds.iter().map(|_| Counters::default()).collect();
    let mut seed = random_seed();
    while start.elapsed() < limit {
        for (kind, total) in kinds.iter().zip(&totals) {
            run_seed(kind, seed, total);
        }
        seed += 1;
    }
    for (kind, total) in kinds.iter().zip(&totals) {
        total.report(kind, kind.min_acks);
    }
}

// -- the store and its checks ----------------------------------------------

/// Where the filesystem lives, without the injected faults.
pub enum Store {
    Volume(Arc<MemObjectStore>),
    /// An image: its blocks, their number, and the open filesystem.
    Image(Arc<MemObjectStore>, u64, Mutex<Option<Arc<RwLock<Fs>>>>),
}

pub struct World {
    pub store: Store,
    pub dirs: Vec<u64>,
    /// Lock order: tracks in ascending order, then the `Fs`.
    pub tracks: Vec<Mutex<Track>>,
    /// The epoch of the owner, if its log may acknowledge too. 0: it has none.
    pub local: AtomicU64,
}

/// `(generation, contents of the directories)`
type Seen = (u64, Vec<State>);

/// Whether the newest manifest says that changes of `epoch` may be missing.
fn may_lack(base: &Arc<MemObjectStore>, epoch: u64) -> bool {
    let bucket = Arc::clone(base) as Arc<dyn Bucket>;
    let (_, m) =
        open_volume_read_only(bucket, "r", test_id("v"), None).expect("the newest manifest");
    m.log.is_some_and(|l| l.epoch == epoch) || m.loss.is_some_and(|l| l.epoch == epoch)
}

fn read_dirs(fs: &Fs, dirs: &[u64], fsck: bool) -> Result<Seen, FsError> {
    let mut out = Vec::new();
    for &d in dirs {
        let mut s = State::new();
        for (name, ino, _) in fs.readdir(d)? {
            let size = fs.getattr(ino)?.size as usize;
            s.insert(
                String::from_utf8_lossy(&name).into_owned(),
                fs.read(ino, 0, size)?,
            );
        }
        out.push(s);
    }
    if fsck {
        fs.check()?;
    }
    Ok((fs.generation(), out))
}

fn head(base: &Arc<MemObjectStore>) -> Result<u64, String> {
    let keys = VolumeKeys::new("r", test_id("v")).unwrap();
    match ManifestLog::in_bucket(Arc::clone(base) as Arc<dyn Bucket>, &keys).head(0) {
        Ok(Some(m)) => Ok(m.generation),
        other => Err(format!("no newest manifest: {:?}", other.err())),
    }
}

impl Store {
    /// Read `dirs` as a crash now would leave them. None: a volume moved on
    /// too fast. The reader is a new open every time, so it shares no cache
    /// with the running filesystem.
    fn view(&self, dirs: &[u64], fsck: bool) -> Result<Option<Seen>, String> {
        match self {
            Store::Volume(base) => {
                for _ in 0..20 {
                    let before = head(base)?;
                    let bucket = Arc::clone(base) as Arc<dyn Bucket>;
                    let r = open_volume_read_only(bucket, "r", test_id("v"), None)
                        .and_then(|(fs, _)| read_dirs(&fs, dirs, fsck));
                    match r {
                        Ok(seen) => return Ok(Some(seen)),
                        // GC may delete what a generation needs once it is
                        // not the newest any more. Only then try again.
                        Err(e) if head(base)? == before => {
                            return Err(format!("generation {before} is damaged: {e}"))
                        }
                        Err(_) => {}
                    }
                }
                Ok(None)
            }
            Store::Image(store, blocks, live) => {
                let copy = MemObjectStore::new();
                {
                    // Without writers and commits the copy is one instant.
                    let live = live.lock().unwrap().clone();
                    let _still = live.as_ref().map(|fs| fs.write().unwrap());
                    for k in store.object_keys() {
                        copy.put(&k, store.get(&k).unwrap().unwrap()).unwrap();
                    }
                }
                let dev = MemObjectDevice::with_store(Arc::new(copy), "", *blocks);
                Fs::open_on(Arc::new(dev))
                    .and_then(|fs| read_dirs(&fs, dirs, fsck))
                    .map(Some)
                    .map_err(|e| format!("the image is damaged: {e}"))
            }
        }
    }
}

impl World {
    /// Put the test's directories into a new filesystem, and enough other
    /// files for trees of several levels.
    fn populate(fs: &mut Fs) -> Vec<u64> {
        let dirs = (0..DIRS)
            .map(|i| {
                let name = format!("d{i}");
                fs.mkdir(ROOT_INO, name.as_bytes(), 0o755, 0, 0).unwrap()
            })
            .collect();
        let fill = fs.mkdir(ROOT_INO, b"fill", 0o755, 0, 0).unwrap();
        for i in 0..200 {
            let name = format!("a file to fill the trees {i:03}");
            fs.create(fill, name.as_bytes(), 0o644, 0, 0).unwrap();
        }
        fs.commit().unwrap();
        dirs
    }

    fn new(store: Store, dirs: Vec<u64>) -> Self {
        World {
            store,
            dirs,
            tracks: (0..DIRS)
                .map(|_| Mutex::new(Track::new(State::new())))
                .collect(),
            local: AtomicU64::new(0),
        }
    }

    pub fn volume() -> (World, Owner) {
        let base = Arc::new(MemObjectStore::new());
        let net = faulty(&base);
        let bucket = Arc::clone(&net) as Arc<dyn Bucket>;
        let (mut fs, sink) = create_volume(bucket, "r", test_id("v"), "n0", 1 << 16).unwrap();
        let dirs = Self::populate(&mut fs);
        let world = World::new(Store::Volume(base), dirs);
        (world, Owner { fs, net, sink })
    }

    pub fn image(blocks: u64) -> (World, Fs) {
        let store = Arc::new(MemObjectStore::new());
        let dev = MemObjectDevice::with_store(Arc::clone(&store), "", blocks);
        let mut fs = Fs::format_on(Arc::new(dev), blocks).unwrap();
        let dirs = Self::populate(&mut fs);
        let store = Store::Image(store, blocks, Mutex::new(None));
        (World::new(store, dirs), fs)
    }

    pub fn track(&self, dir: usize) -> MutexGuard<'_, Track> {
        self.tracks[dir].lock().unwrap()
    }

    /// Asked before the state is read, which only gets newer.
    fn may_lack(&self) -> bool {
        match (&self.store, self.local.load(SeqCst)) {
            (Store::Volume(base), epoch) if epoch > 0 => may_lack(base, epoch),
            _ => false,
        }
    }

    /// State `k` of `dir` was acknowledged: it must be committed.
    pub fn check_ack(&self, ctx: &Ctx, life: u64, who: &str, dir: usize, k: u64) {
        let mut t = self.track(dir);
        t.ack(k);
        t.may_lack = self.may_lack();
        match self.store.view(&self.dirs[dir..=dir], false) {
            Ok(Some((gen, s))) => match t.judge(&s[0]) {
                Ok(found) => {
                    count(&ctx.counters.acks);
                    let what = format!("state {k} acknowledged, {found} in generation {gen}");
                    ctx.event(life, who, what);
                }
                Err(e) => ctx.fail(life, who, format!("generation {gen}: {e}")),
            },
            Ok(None) => count(&ctx.counters.deferred),
            Err(e) => ctx.fail(life, who, e),
        }
    }

    /// The owner that used `bank` in `life` is gone, its threads have ended
    /// and the next owner has opened the store. Check all directories, and
    /// go on from what is committed in this bank. After a takeover this
    /// shows that the old owner acknowledged nothing that the new one does
    /// not have, however late.
    pub fn check_life(&self, ctx: &Ctx, life: u64, bank: usize) {
        self.check_all(ctx, life, Some(bank));
        if let Store::Volume(store) = &self.store {
            let keys = store.object_keys();
            let packs = keys.iter().filter(|k| k.contains("/pack/")).count();
            ctx.counters.packs.fetch_add(packs as u64, SeqCst);
        }
    }

    /// Check all directories. `ended`: the bank whose owner is gone.
    pub fn check_all(&self, ctx: &Ctx, life: u64, ended: Option<usize>) {
        let mut tracks: Vec<_> = (0..DIRS).map(|d| self.track(d)).collect();
        let may_lack = self.may_lack();
        let view = loop {
            match self.store.view(&self.dirs, true) {
                Ok(None) => continue,
                Ok(Some(v)) => break v,
                Err(e) => return ctx.fail(life, "end check", e),
            }
        };
        ctx.event(life, "end check", format!("generation {}", view.0));
        for (d, (t, s)) in tracks.iter_mut().zip(&view.1).enumerate() {
            t.may_lack = may_lack;
            match t.judge(s) {
                Ok(k) if ended == Some(d / WORKERS) => t.adopt(k),
                Ok(_) => {}
                Err(e) => ctx.fail(
                    life,
                    "end check",
                    format!("directory {d}, generation {}: {e}", view.0),
                ),
            }
        }
    }
}

/// An open volume and its own faulty connection to the store. Faults of one
/// owner reach neither the next one nor the checks.
pub struct Owner {
    pub fs: Fs,
    pub net: Arc<FaultBucket>,
    pub sink: Arc<ObjectVolume>,
}

fn faulty(base: &Arc<MemObjectStore>) -> Arc<FaultBucket> {
    Arc::new(FaultBucket::new(Arc::clone(base) as Arc<dyn Bucket>))
}

impl Owner {
    /// Take the volume over as `node`, also from an owner that still
    /// commits: then the open can lose the race for a generation.
    pub fn take_over(base: &Arc<MemObjectStore>, node: &str) -> Result<Owner, FsError> {
        let net = faulty(base);
        for _ in 0..1000 {
            let bucket = Arc::clone(&net) as Arc<dyn Bucket>;
            match open_volume(bucket, "r", test_id("v"), node) {
                Ok((fs, sink)) => return Ok(Owner { fs, net, sink }),
                Err(FsError::Fenced) => {}
                Err(e) => return Err(e),
            }
        }
        Err(FsError::Fenced)
    }
}

/// By default an idle GC commit could save changes that were wrongly
/// acknowledged, so there are none. `eager` collects and compacts at once.
pub fn gc_policy(eager: bool) -> GcPolicy {
    if eager {
        return GcPolicy {
            compact_live_percent: 50,
            compact_after: 0,
            merge_objects: 8,
            ..GcPolicy::eager()
        };
    }
    GcPolicy {
        idle_commit_interval: Duration::from_secs(3600),
        ..GcPolicy::default()
    }
}

// -- tests of the rule -----------------------------------------------------

/// Called by a test of ack_check.rs.
pub fn check_the_rule() {
    let state = |files: &[(&str, &str)]| -> State {
        files
            .iter()
            .map(|(n, d)| (n.to_string(), d.as_bytes().to_vec()))
            .collect()
    };
    let states = [
        state(&[]),
        state(&[("a", "1")]),
        state(&[("a", "2")]),
        state(&[("b", "2")]),
        state(&[]),
    ];
    let track = |floor| {
        let mut t = Track::new(states[0].clone());
        for s in &states[1..] {
            t.push(s.clone());
        }
        t.ack(floor);
        t
    };
    // Not acknowledged: every whole state is fine.
    for (k, s) in states.iter().enumerate() {
        assert_eq!(track(0).judge(s), Ok(if k == 4 { 0 } else { k as u64 }));
    }
    let err = |t: &mut Track, s: &State| t.judge(s).unwrap_err();
    // Below the floor, unless an equal state is above it.
    assert!(err(&mut track(2), &states[1]).starts_with("acknowledged but lost"));
    assert_eq!(track(2).judge(&states[2]), Ok(2));
    assert_eq!(track(2).judge(&states[0]), Ok(4));
    // Never applied, a wrong content, a name too many.
    for s in [
        &[("a", "3")][..],
        &[("b", "1")],
        &[("a", "2"), ("b", "2")],
        &[("b", "2"), ("c", "")],
    ] {
        assert!(err(&mut track(2), &state(s)).starts_with("mixed"));
    }
    // Never back, also without an acknowledgement.
    let mut t = track(0);
    assert_eq!(t.judge(&states[3]), Ok(3));
    assert!(err(&mut t, &states[2]).starts_with("committed state went back"));
    // The next owner goes on from what is committed.
    t.adopt(3);
    assert_eq!((t.applied(), t.last()), (3, &states[3]));
    assert!(err(&mut t, &states[4]).starts_with("mixed"));
}
