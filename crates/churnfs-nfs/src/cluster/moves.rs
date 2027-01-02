//! What a volume takes along when it moves, and what its new owner lets clients
//! reclaim. Two nodes in one process; the test says when each acts.

use super::*;
use crate::nfs4::{
    NfsError, StateId, NFS4ERR_GRACE, NFS4ERR_NO_GRACE, NFS4ERR_RECLAIM_BAD, NFS4_OK, WRITE_LT,
};
use crate::server::PARKED;
use crate::slot::FileKey;
use crate::state::{LockArgs, Locker, StateManager};
use churnfs_core::engine::ROOT_INO;
use churnfs_object::keys::test_id;
use churnfs_object::manifest::{LogMark, Loss};
use churnfs_object::{BucketOp, Fault, FaultBucket, Manifest, MemObjectStore};

const LONG: Duration = Duration::from_secs(3600);
/// For what only hangs if something is broken.
const LIMIT: Duration = Duration::from_secs(60);

struct Node {
    agent: Arc<ClusterAgent>,
    shared: Shared,
    net: Arc<FaultBucket>,
    events: Arc<Mutex<Vec<AgentEvent>>>,
}

fn volume() -> VolumeId {
    test_id("va")
}

/// A volume that nobody has. `lost`: who takes it finds that its last owner may
/// have confirmed changes that are gone.
fn store(lost: bool) -> Arc<MemObjectStore> {
    let store = Arc::new(MemObjectStore::new());
    let made = churnfs_object::create_volume(store.clone(), "c", volume(), "n0", 1 << 16);
    drop(made.unwrap());
    if lost {
        let log = log(&store);
        let head = log.head(0).unwrap().unwrap();
        let mut marked = head.next();
        marked.log = Some(LogMark {
            log: [7; 16],
            epoch: head.epoch,
            seq: 1,
            change: head.change_counter,
            time: 1_700_000_000,
        });
        log.commit(&head, &marked).unwrap();
    }
    store
}

fn log(store: &Arc<MemObjectStore>) -> ManifestLog {
    let keys = VolumeKeys::new("c", volume()).unwrap();
    ManifestLog::in_bucket(store.clone(), &keys)
}

fn newest(store: &Arc<MemObjectStore>) -> Manifest {
    log(store).head(0).unwrap().unwrap()
}

fn loss(store: &Arc<MemObjectStore>) -> Option<Loss> {
    newest(store).loss
}

impl Node {
    fn new(store: &Arc<MemObjectStore>, name: &str) -> Node {
        let net = Arc::new(FaultBucket::new(store.clone()));
        let cfg = ClusterConfig {
            bucket: net.clone(),
            liveness_bucket: Some(store.clone()),
            root: "c".into(),
            node: name.into(),
            liveness: LivenessPolicy::default(),
            gc: None,
            grace: LONG,
            address_of: Arc::new(|n: &str| n.to_string()),
        };
        let mut shared = Shared::new(placeholder_fs());
        // The tests commit.
        shared.set_txg_interval_ms(PARKED);
        let events = Arc::new(Mutex::new(Vec::new()));
        let ev = Arc::clone(&events);
        let report = move |e| ev.lock().unwrap().push(e);
        let agent = ClusterAgent::new(cfg, &mut shared, report).unwrap();
        Node {
            agent,
            shared,
            net,
            events,
        }
    }

    fn take(&self) {
        let control = Control {
            assignments: [(volume(), self.agent.node().to_string())].into(),
            ..Control::default()
        };
        *self.agent.control.lock().unwrap() = Some(Arc::new(control));
        self.agent.acquire(volume(), "a").unwrap();
        assert_eq!(self.agent.owned_volume(), Some(volume()));
    }

    fn hand_to(&self, to: &str) {
        let control = Control {
            generation: 1,
            assignments: [(volume(), to.to_string())].into(),
            moving: [volume()].into(),
            ..Control::default()
        };
        self.agent.act(&Arc::default(), Some(&control)).unwrap();
    }

    fn noted(&self, text: &str) -> bool {
        let events = self.events.lock().unwrap();
        let has = |e: &AgentEvent| matches!(e, AgentEvent::Note(m) if m.contains(text));
        events.iter().any(has)
    }

    fn released(&self) -> bool {
        let events = self.events.lock().unwrap();
        let released = |e: &AgentEvent| matches!(e, AgentEvent::Released { .. });
        events.iter().any(released)
    }

    fn state(&self) -> &StateManager {
        &self.shared.state
    }

    fn commit(&self) {
        self.shared.slot().fs.write().unwrap().commit().unwrap();
    }

    fn end_grace(&self) {
        assert!(self.state().end_grace(&volume().0));
    }

    fn in_grace(&self) -> bool {
        self.state().in_grace(&volume().0)
    }

    fn client(&self, n: u8) -> u64 {
        let state = self.state();
        let (id, confirm) = state.setclientid([n; 8], vec![n], 0).unwrap();
        state.confirm(id, confirm, 0).unwrap();
        id
    }

    /// An open of an owner that is as new as the client.
    fn open(&self, client: u64, reclaim: bool) -> Result<StateId, NfsError> {
        let o = (self.state()).open(1, client, b"o".to_vec(), file(), 3, 0, reclaim);
        o.map(|o| o.stateid)
    }

    /// The state ID of the lock, or the status.
    fn lock(&self, n: u32, locker: Locker, at: u64, reclaim: bool) -> Result<StateId, u32> {
        let args = LockArgs {
            locker,
            file: file(),
            locktype: WRITE_LT,
            offset: at,
            length: 10,
            reclaim,
        };
        self.state().lock_step(n, args).map_err(|e| match e {
            NfsError::Status(s) => s,
            _ => crate::nfs4::NFS4ERR_DENIED,
        })
    }
}

fn file() -> FileKey {
    FileKey::live(volume().0, ROOT_INO)
}

fn new_owner(open: &StateId) -> Locker<'_> {
    Locker::New {
        open,
        client: None,
        owner: b"l",
        seqid: 1,
    }
}

/// The takeover may have lost changes: opens are given back and locks are not.
/// The volume says so until a grace period is complete, and then one commit
/// takes it back.
#[test]
fn a_loss_ends_with_a_whole_grace_period() {
    let store = store(true);
    let n1 = Node::new(&store, "n1");
    n1.take();
    assert!(n1.in_grace() && loss(&store).unwrap().open);
    let c = n1.client(1);
    let open = n1.open(c, true).unwrap();
    let lock = |n, reclaim| n1.lock(n, new_owner(&open), 0, reclaim);
    assert_eq!(lock(2, true), Err(NFS4ERR_RECLAIM_BAD));
    assert_eq!(lock(3, false), Err(NFS4ERR_GRACE));
    let commits = || {
        let before = newest(&store).generation;
        for _ in 0..3 {
            n1.agent.shared.state.end_grace_periods();
            n1.commit();
        }
        newest(&store).generation - before
    };
    assert_eq!(commits(), 0);
    assert!(loss(&store).unwrap().open);
    n1.end_grace();
    assert!(loss(&store).unwrap().open, "no commit yet");
    assert_eq!(commits(), 1);
    assert!(!loss(&store).unwrap().open);
    assert_eq!(commits(), 0);
    assert_eq!(lock(4, true), Err(NFS4ERR_NO_GRACE));
    lock(5, false).unwrap();
    let _ = n1.agent.lease().stop();
}

/// The owner ends in its grace period, which is then not complete: the next one
/// cannot tell what its clients know.
#[test]
fn a_grace_period_that_was_cut_short_counts_for_nothing() {
    let store = store(true);
    let n1 = Node::new(&store, "n1");
    n1.take();
    n1.commit();
    // It says that it has stopped.
    n1.agent.lease().stop().unwrap();
    let n2 = Node::new(&store, "n2");
    n2.take();
    assert!(n2.in_grace() && loss(&store).unwrap().open);
    let open = n2.open(n2.client(1), true).unwrap();
    let lock = n2.lock(2, new_owner(&open), 0, true);
    assert_eq!(lock, Err(NFS4ERR_RECLAIM_BAD));
    let _ = n2.agent.lease().stop();
}

/// A move inside the grace period and after it, with a loss and without.
#[test]
fn the_grace_period_moves_along_unless_it_is_over() {
    for (lost, over) in [(false, false), (true, false), (false, true), (true, true)] {
        let what = format!("lost: {lost}, over: {over}");
        let store = store(lost);
        let (n1, n2) = (Node::new(&store, "n1"), Node::new(&store, "n2"));
        n1.take();
        let [a, b] = [1, 2].map(|n| n1.client(n));
        let [open, late] = [a, b].map(|c| n1.open(c, true).unwrap());
        let mut held = None;
        if !lost {
            held = Some(n1.lock(2, new_owner(&open), 0, true).unwrap());
        }
        if over {
            n1.end_grace();
        }
        let verifier = n1.shared.slot().verifier();
        n1.hand_to("n2");
        assert!(n1.released(), "{what}");
        assert!(n1.state().at_rest(&volume().0) && n1.state().knows(a));
        n2.take();
        assert_ne!(n2.shared.slot().verifier(), verifier);
        assert_eq!(n2.in_grace(), !over, "{what}");
        assert_eq!(n2.noted("state records, no grace period"), over);
        assert_eq!(n2.noted("state records, a grace period"), !over);
        assert_eq!(loss(&store).map(|l| l.open), lost.then_some(!over));
        // What was reclaimed there is here.
        if let Some(lock) = held {
            let more = n2.lock(2, Locker::Existing(&lock), 20, !over);
            more.unwrap();
        }
        let got = n2.lock(2, new_owner(&late), 40, true);
        let want = match (lost, over) {
            (_, true) => NFS4ERR_NO_GRACE,
            (true, false) => NFS4ERR_RECLAIM_BAD,
            (false, false) => NFS4_OK,
        };
        assert_eq!(got.err().unwrap_or(NFS4_OK), want, "{what}");
        for n in [n1, n2] {
            let _ = n.agent.lease().stop();
        }
    }
}

/// A move is given up after the state was stored, which is then deleted again.
/// That fails once, and nothing changes in the volume until the next move, which
/// cannot store its state. The new owner must not take the first one for it: the
/// locks are others now.
#[test]
fn a_state_that_was_stored_in_vain_is_never_read() {
    let store = store(false);
    let (n1, n2) = (Node::new(&store, "n1"), Node::new(&store, "n2"));
    n1.take();
    n1.end_grace();
    let [a, b] = [1, 2].map(|n| n1.client(n));
    let open = n1.open(a, false).unwrap();
    let locked = n1.lock(2, new_owner(&open), 0, false).unwrap();
    let states = || store.list_after("c/vol", None).unwrap();
    let stored = || states().iter().filter(|k| k.contains("/state/")).count();
    for left in [0, 1] {
        if left > 0 {
            n1.net
                .fail_nth(BucketOp::Delete, "/state/", 1, Fault::Before);
        }
        let puts = n1.net.calls(BucketOp::Put);
        n1.hand_to("no node");
        assert!(!n1.released() && n1.shared.slot().serving());
        assert!(n1.noted("hand off"));
        assert!(n1.net.calls(BucketOp::Put) > puts, "it was not stored");
        assert_eq!(stored(), left, "{:?}", states());
    }

    n1.state().unlock_step(2, &locked, 0, 10).unwrap();
    let theirs = n1.open(b, false).unwrap();
    n1.lock(2, new_owner(&theirs), 0, false).unwrap();
    n1.net.fail_nth(BucketOp::Put, "/state/", 1, Fault::Before);
    n1.hand_to("n2");
    assert!(n1.released() && n1.noted("state not stored"));
    n2.take();
    assert!(n2.in_grace());
    assert!(!n2.state().has_opens(&volume().0) && !n2.state().has_locks(&volume().0));
    for n in [n1, n2] {
        let _ = n.agent.lease().stop();
    }
}

/// A move that is given up in the grace period leaves it as it was.
#[test]
fn a_grace_period_goes_on_if_the_volume_stays() {
    let store = store(true);
    let n1 = Node::new(&store, "n1");
    n1.take();
    n1.hand_to("no node");
    assert!(n1.in_grace() && n1.state().next_grace_end().is_some());
    assert!(n1.shared.slot().serving());
    n1.end_grace();
    n1.commit();
    assert!(!loss(&store).unwrap().open);
    let _ = n1.agent.lease().stop();
}

/// An OPEN has failed, and whoever tells its client is about to take the open
/// back when the volume moves. Nobody would ever close it at the new owner.
#[test]
fn a_move_waits_for_opens_that_are_taken_back() {
    let store = store(false);
    let (n1, n2) = (Node::new(&store, "n1"), Node::new(&store, "n2"));
    n1.take();
    n1.end_grace();
    let c = n1.client(1);
    let open = n1.open(c, false).unwrap();
    let slot = n1.shared.slot();
    let settling = slot.settling();
    std::thread::scope(|s| {
        let moves = s.spawn(|| n1.hand_to("n2"));
        let begin = Instant::now();
        while slot.serving() {
            assert!(begin.elapsed() < LIMIT, "the gate is open");
            std::thread::yield_now();
        }
        // If it did not wait, it would copy the open now.
        std::thread::sleep(Duration::from_millis(300));
        assert!(!moves.is_finished());
        n1.state().close(&open, 2).unwrap();
        drop(settling);
    });
    assert!(n1.released());
    n2.take();
    assert!(n2.noted("took over 0 state records"));
    assert!(!n2.state().has_opens(&volume().0));
    for n in [n1, n2] {
        let _ = n.agent.lease().stop();
    }
}

/// However a volume goes, nothing of it stays, and its clients do.
#[test]
fn a_volume_that_is_gone_leaves_nothing() {
    for fenced in [false, true] {
        let store = store(false);
        let n1 = Node::new(&store, "n1");
        n1.take();
        let c = n1.client(1);
        let open = n1.open(c, true).unwrap();
        n1.lock(2, new_owner(&open), 0, true).unwrap();
        let layouts = || n1.shared.layouts.lock().unwrap();
        layouts().layout_get([1; 16], file(), 0, 4096);
        let other = FileKey::live([8; 16], 1);
        layouts().layout_get([1; 16], other, 0, 4096);
        let slot = n1.shared.slot();
        if fenced {
            // Somebody else opens it.
            let store: Arc<dyn Bucket> = store.clone();
            churnfs_object::open_volume(store, "c", volume(), "tool").unwrap();
            slot.fs.write().unwrap().mark_txg_dirty();
            assert!(slot.fs.write().unwrap().commit().is_err());
            n1.agent.round().unwrap();
            let volume = volume();
            assert!(n1
                .events
                .lock()
                .unwrap()
                .contains(&AgentEvent::Fenced { volume }));
        } else {
            n1.hand_to("n2");
        }
        assert!(n1.state().at_rest(&volume().0) && !n1.in_grace());
        assert!(layouts().find(&[1; 16], file(), 0, 1).is_none());
        assert!(layouts().find(&[1; 16], other, 0, 1).is_some());
        n1.state().renew(c).unwrap();
        let _ = n1.agent.lease().stop();
    }
}
