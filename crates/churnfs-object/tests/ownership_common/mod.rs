//! A store whose calls a test lets through one by one, and with it every
//! order in which an owner's beat and a takeover can meet. The same with the
//! code's decisions only, and every moment in time, is src/liveness/model.rs.

#![allow(dead_code)]

use std::io;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_object::liveness::{
    acquire_volume, read_session, LivenessPolicy, NodeLease, SessionObject, SessionState,
};
use churnfs_object::{
    create_volume, Bucket, BucketOp, ClusterKeys, CreateError, ETag, Fetched, ObjectMeta,
    ObjectVolume, ReplaceError,
};

/// A call held by a [`Gate`].
#[derive(Debug, Clone)]
pub struct Call {
    id: u64,
    pub op: BucketOp,
    pub key: String,
    data: Vec<u8>,
    expected: Option<ETag>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Has not reached the store.
    Held,
    /// May go to the store.
    Go,
    /// The store has answered; the caller does not know yet.
    Answered,
    /// The caller gets the answer.
    Reply,
    /// The caller gets an error.
    Fail,
}

type Pick = Box<dyn Fn(BucketOp, &str) -> bool + Send>;

#[derive(Default)]
struct Calls {
    hold: Option<Pick>,
    held: Vec<(Call, State)>,
    next: u64,
}

impl Calls {
    fn state(&mut self, id: u64) -> Option<&mut State> {
        let found = self.held.iter_mut().find(|(c, _)| c.id == id);
        found.map(|(_, s)| s)
    }
}

/// One node's way to the store. Calls it is told to hold stop before they
/// reach the store and again before their answer reaches the caller.
pub struct Gate {
    inner: Arc<dyn Bucket>,
    calls: Mutex<Calls>,
    changed: Condvar,
}

impl Gate {
    pub fn new(inner: Arc<dyn Bucket>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            calls: Mutex::default(),
            changed: Condvar::new(),
        })
    }

    /// From now on hold the calls that `pick` says.
    pub fn hold(&self, pick: impl Fn(BucketOp, &str) -> bool + Send + 'static) {
        self.calls.lock().unwrap().hold = Some(Box::new(pick));
    }

    /// Hold nothing any more, and let everything through.
    pub fn open(&self) {
        let mut c = self.calls.lock().unwrap();
        c.hold = None;
        for (_, s) in c.held.iter_mut() {
            *s = match *s {
                State::Held => State::Go,
                State::Answered => State::Reply,
                s => s,
            };
        }
        self.changed.notify_all();
    }

    /// The oldest call that waits to reach the store, or `None` if none
    /// comes within `limit`.
    pub fn next(&self, limit: Duration) -> Option<Call> {
        let end = Instant::now() + limit;
        let mut c = self.calls.lock().unwrap();
        loop {
            if let Some((call, _)) = c.held.iter().find(|(_, s)| *s == State::Held) {
                return Some(call.clone());
            }
            let left = end.checked_duration_since(Instant::now())?;
            c = self.changed.wait_timeout(c, left).unwrap().0;
        }
    }

    fn set(&self, call: &Call, to: State, until: impl Fn(Option<State>) -> bool) {
        let mut c = self.calls.lock().unwrap();
        *c.state(call.id).expect("a held call") = to;
        self.changed.notify_all();
        while !until(c.state(call.id).copied()) {
            c = self.changed.wait(c).unwrap();
        }
    }

    /// Let the store answer `call`. The caller does not see it yet.
    pub fn serve(&self, call: &Call) {
        self.set(call, State::Go, |s| s != Some(State::Go));
    }

    /// Give the caller the answer.
    pub fn reply(&self, call: &Call) {
        self.set(call, State::Reply, |s| s.is_none());
    }

    pub fn pass(&self, call: &Call) {
        self.serve(call);
        self.reply(call);
    }

    /// The caller gets an error. After [`Gate::serve`] only the answer is
    /// lost; before it, the call is still on its way: see
    /// [`Gate::deliver`].
    pub fn fail(&self, call: &Call) {
        self.set(call, State::Fail, |s| s.is_none());
    }

    /// A write that failed for its caller reaches the store after all. It
    /// may be refused there.
    pub fn deliver(&self, call: &Call) {
        let data = call.data.clone();
        match (call.op, &call.expected) {
            (BucketOp::Put, _) => self.inner.put(&call.key, data).unwrap(),
            (BucketOp::PutCreate, _) => drop(self.inner.put_create(&call.key, data)),
            (BucketOp::PutIfMatch, Some(t)) => drop(self.inner.put_if_match(&call.key, data, t)),
            _ => panic!("{call:?} is not a write"),
        }
    }

    fn through<T, E: From<io::Error>>(
        &self,
        op: BucketOp,
        key: &str,
        data: &[u8],
        expected: Option<&ETag>,
        run: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let id = {
            let mut c = self.calls.lock().unwrap();
            if !c.hold.as_ref().is_some_and(|pick| pick(op, key)) {
                drop(c);
                return run();
            }
            c.next += 1;
            let call = Call {
                id: c.next,
                op,
                key: key.to_string(),
                data: data.to_vec(),
                expected: expected.cloned(),
            };
            c.held.push((call, State::Held));
            self.changed.notify_all();
            c.next
        };
        let wait_past = |state: State| {
            let mut c = self.calls.lock().unwrap();
            while c.state(id).copied() == Some(state) {
                c = self.changed.wait(c).unwrap();
            }
            c
        };
        let mut c = wait_past(State::Held);
        let mut answer = None;
        if c.state(id).copied() == Some(State::Go) {
            drop(c);
            answer = Some(run());
            c = self.calls.lock().unwrap();
            let open = c.hold.is_none();
            *c.state(id).unwrap() = if open { State::Reply } else { State::Answered };
            self.changed.notify_all();
            drop(c);
            c = wait_past(State::Answered);
        }
        let failed = c.state(id).copied() == Some(State::Fail);
        c.held.retain(|(call, _)| call.id != id);
        self.changed.notify_all();
        match answer {
            Some(answer) if !failed => answer,
            _ => Err(io::Error::new(io::ErrorKind::TimedOut, "no answer in time").into()),
        }
    }
}

impl Bucket for Gate {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.through(BucketOp::PutCreate, key, &data.clone(), None, || {
            self.inner.put_create(key, data)
        })
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.through(BucketOp::Get, key, &[], None, || self.inner.get(key))
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        self.through(BucketOp::GetRange, key, &[], None, || {
            self.inner.get_range(key, start, len)
        })
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        self.through(BucketOp::List, dir, &[], None, || {
            self.inner.list_after(dir, after)
        })
    }
    fn delete(&self, key: &str) -> io::Result<()> {
        self.through(BucketOp::Delete, key, &[], None, || self.inner.delete(key))
    }
    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.through(BucketOp::Put, key, &data.clone(), None, || {
            self.inner.put(key, data)
        })
    }
    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        self.through(BucketOp::Head, key, &[], None, || self.inner.head(key))
    }
    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        self.through(BucketOp::List, dir, &[], None, || {
            self.inner.list_meta(dir, after)
        })
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        self.through(BucketOp::Get, key, &[], None, || {
            self.inner.get_if_changed(key, known)
        })
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.through(BucketOp::PutCreate, key, &data.clone(), None, || {
            self.inner.put_create_etag(key, data)
        })
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        self.through(BucketOp::Put, key, &data.clone(), None, || {
            self.inner.put_etag(key, data)
        })
    }
    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        self.through(
            BucketOp::PutIfMatch,
            key,
            &data.clone(),
            Some(expected),
            || self.inner.put_if_match(key, data, expected),
        )
    }
}

/// The session object of `lease`.
pub fn session_of(store: &Arc<dyn Bucket>, root: &str, lease: &NodeLease) -> SessionObject {
    let found = read_session(store.as_ref(), root, lease.node(), lease.session()).unwrap();
    found.expect("no session object").0.expect("malformed")
}

pub fn session_key(root: &str, lease: &NodeLease) -> String {
    let keys = ClusterKeys::new(root).unwrap();
    keys.session(lease.node(), lease.session()).unwrap()
}

/// The operations a beat can be, with and without `If-Match`.
pub fn is_write(op: BucketOp) -> bool {
    matches!(op, BucketOp::Put | BucketOp::PutIfMatch)
}

pub const HOUR: Duration = Duration::from_secs(3600);

/// Short, but long enough for a real store and many tests at once.
pub fn policy() -> LivenessPolicy {
    LivenessPolicy {
        interval: Duration::from_millis(100),
        stale_after: Duration::from_millis(1000),
        margin: Duration::from_millis(500),
    }
}

/// The same `T`, but no rounds of its own: the test runs them.
pub fn by_hand() -> LivenessPolicy {
    LivenessPolicy {
        interval: HOUR,
        ..policy()
    }
}

type Taker = (Fs, Arc<ObjectVolume>, Arc<NodeLease>);

/// The four steps of the owner's beat and the three of the taker in every
/// order: 35.
pub fn all_orders() -> Vec<String> {
    let mut out = Vec::new();
    for bits in 0u32..1 << 7 {
        if bits.count_ones() == 3 {
            let step = |i: u32| if bits >> i & 1 == 1 { 'Q' } else { 'P' };
            out.push((0..7).map(step).collect());
        }
    }
    assert_eq!(out.len(), 35);
    out
}

/// Owner P was silent for `T + margin` and wakes up while Q takes the volume
/// over. `order` names whose step is next.
///
/// - P's steps: its beat reaches the store; P gets the answer; the store
///   answers the read that follows if the beat was refused; P gets that.
///   Without `If-Match` the read comes first, and then the beat.
/// - Q's steps: the last read of P's session, the break, and the takeover
///   manifest. Q is another node, or the next process of P's node (`q_node` is
///   "p"): that one breaks the session before it has one of its own.
///
/// Without `If-Match` a process can find that another one wrote over its
/// object, and give up. With it, never.
///
/// Returns what happened if both served at some moment.
pub fn run_order(store: &Arc<dyn Bucket>, root: &str, order: &str, q_node: &str) -> Option<String> {
    let (p_gate, q_gate) = (Gate::new(store.clone()), Gate::new(store.clone()));
    let (p_store, q_store): (Arc<dyn Bucket>, Arc<dyn Bucket>) = (p_gate.clone(), q_gate.clone());
    let (mut fs, _) = create_volume(store.clone(), root, "v", "mkfs", 1 << 20).unwrap();
    fs.commit().unwrap();
    drop(fs);
    let p_lease = NodeLease::start(p_store.clone(), root, "p", by_hand()).unwrap();
    let (mut p_fs, p, _) = acquire_volume(&p_store, root, "v", &p_lease, |_| {}).unwrap();
    let ino = p_fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    p_fs.write(ino, 0, b"old").unwrap();
    p_fs.commit().unwrap();
    p.wait_gc();

    // Q reads P's session again and again. Every read, the break and the
    // manifest wait for us.
    let same_node = q_node == "p";
    let no_tag = ETag::new("x".into());
    let if_match = !matches!(
        store.put_if_match(&format!("{root}/probe"), Vec::new(), &no_tag),
        Err(ReplaceError::Io(_))
    );
    let breaks = match if_match {
        true => BucketOp::PutIfMatch,
        false => BucketOp::Put,
    };
    let watched = session_key(root, &p_lease);
    let broke = AtomicBool::new(false);
    q_gate.hold(move |op, key| match op {
        BucketOp::PutCreate => key.contains("/manifest/"),
        // What it reads after the break is no step of its own.
        BucketOp::Get => key == watched && !broke.load(SeqCst),
        op => key == watched && op == breaks && !broke.swap(true, SeqCst),
    });
    let (tx, taken) = mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(|| {
            let tx = tx;
            let gave_up = |e: &dyn std::fmt::Display| {
                assert!(same_node && !if_match, "{order}: Q gave up: {e}");
            };
            let lease = match NodeLease::start(q_store.clone(), root, q_node, policy()) {
                Ok(lease) => lease,
                Err(e) => return gave_up(&e),
            };
            match acquire_volume(&q_store, root, "v", &lease, |_| {}) {
                Ok((fs, sink, _)) => tx.send((fs, sink, lease)).unwrap(),
                Err(e) => gave_up(&e),
            }
        });
        let long = Duration::from_secs(20);
        // Until the next read is the last one, or the break has come already.
        let mut q_call = q_gate.next(long);
        let first = Instant::now();
        while q_call.as_ref().is_some_and(|c| c.op == BucketOp::Get)
            && first.elapsed() < policy().takeover_wait() + Duration::from_millis(20)
        {
            q_gate.pass(&q_call.take().unwrap());
            q_call = q_gate.next(long);
        }
        assert!(!p.serving(), "silent for longer than T");

        // P wakes up: its round begins before any of the steps.
        p_gate.hold(|_, _| true);
        let round = s.spawn(|| p_lease.round());
        let mut p_call = p_gate.next(long);
        let mut stored = false;
        let mut taker: Option<Taker> = None;
        let mut seen = None;
        let gone = std::cell::Cell::new(false);
        let mut look = |taker: &mut Option<Taker>| {
            if taker.is_none() {
                let got = taken.try_recv();
                gone.set(matches!(got, Err(mpsc::TryRecvError::Disconnected)));
                *taker = got.ok();
                if taker.is_some() {
                    q_gate.open();
                }
            }
            let Some((q_fs, q, _)) = taker else {
                return;
            };
            if seen.is_some() || !p.serving() || !q.serving() {
                return;
            }
            // What a client would see: Q acknowledges a write, then P still
            // answers a read.
            q_fs.write(ino, 0, b"new").unwrap();
            q_fs.commit().unwrap();
            let read = p_fs.read(ino, 0, 3).unwrap();
            if p.serving() {
                let read = String::from_utf8_lossy(&read).into_owned();
                seen = Some(format!(
                    "{order}: both serve; P reads '{read}' after Q committed 'new'"
                ));
            }
        };

        for who in order.chars() {
            if who == 'P' {
                // The store gets the next call, or P its answer.
                match p_call.take() {
                    Some(call) if !stored => {
                        p_gate.serve(&call);
                        stored = true;
                        p_call = Some(call);
                    }
                    Some(call) => {
                        p_gate.reply(&call);
                        stored = false;
                        while p_call.is_none() && !round.is_finished() {
                            p_call = p_gate.next(Duration::from_millis(1));
                        }
                    }
                    None => {}
                }
            } else if let Some(call) = q_call.take() {
                q_gate.pass(&call);
                let goes_on = match call.op {
                    // The break comes, unless Q has seen a new beat.
                    BucketOp::Get => session_of(store, root, &p_lease).seq < 3,
                    BucketOp::PutCreate => false,
                    // The manifest comes, unless the break was refused, or Q
                    // does not trust it yet.
                    _ => {
                        let state = session_of(store, root, &p_lease).state;
                        if_match && state == SessionState::Broken
                    }
                };
                if !goes_on {
                    // Q has the volume, or waits again. Do not wait for it.
                    q_gate.open();
                }
                while goes_on && q_call.is_none() && taker.is_none() && !gone.get() {
                    q_call = q_gate.next(Duration::from_millis(1));
                    look(&mut taker);
                    // Not the last read yet.
                    if q_call.as_ref().is_some_and(|c| c.op == BucketOp::Get) {
                        q_gate.pass(&q_call.take().unwrap());
                    }
                }
            }
            look(&mut taker);
        }
        p_gate.open();
        q_gate.open();
        let end = Instant::now() + long;
        while taker.is_none() || p.serving() {
            look(&mut taker);
            if gone.get() {
                return seen;
            }
            assert!(Instant::now() < end, "{order}: Q never took over");
            std::thread::sleep(Duration::from_millis(1));
        }
        round.join().unwrap();
        let (_, q, lease) = taker.as_ref().unwrap();
        while !q.serving() && (if_match || !lease.is_replaced()) {
            assert!(Instant::now() < end, "{order}: Q never served");
            lease.round();
        }
        drop(taker);
        seen
    })
}

/// Run all orders at once, each on a volume of its own, and return what
/// went wrong.
pub fn overlaps(store: &Arc<dyn Bucket>, root: &str, q_node: &str) -> Vec<String> {
    std::thread::scope(|s| {
        let runs: Vec<_> = all_orders()
            .into_iter()
            .map(|order| {
                s.spawn(move || run_order(store, &format!("{root}/{order}"), &order, q_node))
            })
            .collect();
        runs.into_iter().filter_map(|r| r.join().unwrap()).collect()
    })
}
