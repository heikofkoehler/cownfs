//! The clock that a test sets ([`churnfs_object::lab`]). A program of its own,
//! because that clock is one of the whole process: the sessions of other tests
//! would end by it.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use churnfs_core::engine::ROOT_INO;
use churnfs_object::keys::test_id;
use churnfs_object::lab::{off, Lab, Rule};
use churnfs_object::{
    acquire_volume, create_volume, open_volume, Bucket, LivenessPolicy, MemObjectStore, NodeLease,
};

const SECOND: Duration = Duration::from_secs(1);

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[test]
fn a_lease_ends_by_the_simulated_clock() {
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    create_volume(Arc::clone(&store), "c", test_id("v"), "mkfs", 4096).unwrap();
    // It beats only when the test says so.
    let policy = LivenessPolicy {
        interval: Duration::from_secs(3600),
        stale_after: 10 * SECOND,
        margin: 5 * SECOND,
    };
    let (began, lab) = (unix_secs(), Lab::enter());
    let lease = NodeLease::start(Arc::clone(&store), "c", "n", policy).unwrap();
    let (mut fs, volume, _) =
        acquire_volume(&store, "c", test_id("v"), &lease, |m| panic!("{m}")).unwrap();
    fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();

    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(volume.stats().since_confirmed, Some(Duration::ZERO));
    lab.pass(9 * SECOND);
    assert_eq!(volume.stats().since_confirmed, Some(9 * SECOND));
    assert_eq!(volume.stats().since_commit, 9 * SECOND);
    assert!(volume.serving());
    lab.pass(SECOND);
    assert!(!volume.serving());
    lease.round();
    assert!(volume.serving());
    assert_eq!(lab.now(), 10 * SECOND);

    // The time in a manifest.
    lab.pass(1000 * SECOND);
    lease.stop().unwrap();
    drop((fs, volume));
    let (fs, volume) = open_volume(Arc::clone(&store), "c", test_id("v"), "m").unwrap();
    let ended = volume.last_manifest().old_epochs.last().unwrap().ended_secs;
    assert!((began + 1010..began + 1100).contains(&ended), "{ended}");
    drop((fs, volume));

    lab.switch_off(Some(Rule::Lease));
    assert!(off(Rule::Lease) && !off(Rule::Mark));
    drop(lab);
    assert!(!off(Rule::Lease));
    let (_fs, volume) = open_volume(store, "c", test_id("v"), "o").unwrap();
    let ended = volume.last_manifest().old_epochs.last().unwrap().ended_secs;
    assert!(ended <= unix_secs());
}
