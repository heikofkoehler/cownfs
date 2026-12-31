//! The namespace and control logs: polling them costs one GET and no
//! LIST, and a writer that slept while others appended and trimmed does
//! not lose its change (`LogTail`; its own rules are tested in
//! `caslog.rs`).

use std::sync::Arc;

use churnfs_object::namespace::{Control, ControlLog, Junction, NamespaceLog};
use churnfs_object::{
    Bucket, BucketOp, CasLog, ClusterKeys, Fault, FaultBucket, MemObjectStore, ObjectCasLog,
};

const ROOT: &str = "r";

fn store() -> (Arc<FaultBucket>, Arc<dyn Bucket>) {
    let f = Arc::new(FaultBucket::new(Arc::new(MemObjectStore::new())));
    (Arc::clone(&f), f)
}

fn junction(n: &str) -> Junction {
    let mut uuid = [0; 16];
    uuid[..n.len()].copy_from_slice(n.as_bytes());
    Junction {
        name: n.into(),
        volume: format!("vol-{n}"),
        uuid,
        number: 0,
    }
}

fn add(ns: &NamespaceLog, n: &str) {
    ns.update(|js| {
        js.push(junction(n));
        Ok(())
    })
    .unwrap();
}

fn names(ns: &NamespaceLog) -> Vec<String> {
    let head = ns.head().unwrap();
    head.junctions.into_iter().map(|j| j.name).collect()
}

fn control(generation: u64, controller: &str) -> Control {
    Control {
        generation,
        controller: controller.into(),
        ..Control::default()
    }
}

#[test]
fn polling_does_not_list() {
    let (f, bucket) = store();
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    let ctl = ControlLog::new(Arc::clone(&bucket), ROOT).unwrap();
    add(&ns, "a");
    assert!(ctl.append(&control(1, "n1")).unwrap());
    ns.head().unwrap();
    ctl.head().unwrap();
    let calls = || (f.calls(BucketOp::List), f.calls(BucketOp::Get));
    for poll in [
        &(|| assert_eq!(ns.head().unwrap().generation, 1)) as &dyn Fn(),
        &|| assert_eq!(ctl.head().unwrap(), Some(control(1, "n1"))),
    ] {
        let before = calls();
        for _ in 0..10 {
            poll();
        }
        assert_eq!(calls(), (before.0, before.1 + 10), "(LIST, GET)");
    }
}

/// A computes its table, then sleeps while B appends and the log is
/// trimmed so far that A's number is free again.
#[test]
fn a_junction_added_after_a_long_sleep_is_not_lost() {
    let (_, bucket) = store();
    let (a, b) = (
        NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap(),
        NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap(),
    );
    add(&b, "first");
    let raw = ObjectCasLog::new(
        Arc::clone(&bucket),
        ClusterKeys::new(ROOT).unwrap().ns_dir(),
    );
    let mut slept = false;
    let done = a
        .update(|js| {
            if !slept {
                slept = true;
                for n in ["b1", "b2", "b3"] {
                    add(&b, n);
                }
                raw.trim_below(4).unwrap();
            }
            js.push(junction("mine"));
            Ok(())
        })
        .unwrap();
    let all = ["b1", "b2", "b3", "first", "mine"];
    assert_eq!(names(&NamespaceLog::new(bucket, ROOT).unwrap()), all);
    assert_eq!(names(&a), all);
    assert_eq!(names(&b), all);
    assert_eq!(done, a.head().unwrap());
}

/// The same for a decision: it must not be reported as made.
#[test]
fn a_decision_made_after_a_long_sleep_is_refused() {
    let (_, bucket) = store();
    let a = ControlLog::new(Arc::clone(&bucket), ROOT).unwrap();
    let b = ControlLog::new(Arc::clone(&bucket), ROOT).unwrap();
    assert!(b.append(&control(1, "b")).unwrap());
    let head = a.head().unwrap().unwrap();
    for g in 2..=6 {
        b.head().unwrap();
        assert!(b.append(&control(g, "b")).unwrap());
    }
    ObjectCasLog::new(bucket, ClusterKeys::new(ROOT).unwrap().ctl_dir())
        .trim_below(4)
        .unwrap();
    assert!(!a.append(&control(head.generation + 1, "a")).unwrap());
    assert_eq!(a.head().unwrap(), Some(control(6, "b")));
    assert_eq!(b.head().unwrap(), Some(control(6, "b")));
}

/// A read that returned rubbish is not remembered.
#[test]
fn a_damaged_read_is_repeated() {
    let (f, bucket) = store();
    let ns = NamespaceLog::new(Arc::clone(&bucket), ROOT).unwrap();
    let ctl = ControlLog::new(bucket, ROOT).unwrap();
    add(&ns, "a");
    ctl.append(&control(1, "n1")).unwrap();
    f.fail_nth(BucketOp::Get, "/ns/", 1, Fault::Short(5));
    f.fail_nth(BucketOp::Get, "/ctl/", 1, Fault::Short(5));
    ns.head().unwrap_err();
    ctl.head().unwrap_err();
    assert_eq!(names(&ns), ["a"]);
    assert_eq!(ctl.head().unwrap(), Some(control(1, "n1")));
}

/// A move before the first decision has no controller to name. It must not
/// write an entry that nobody can read.
#[test]
fn a_move_needs_a_controller() {
    let (_, bucket) = store();
    let ctl = ControlLog::new(Arc::clone(&bucket), ROOT).unwrap();
    let e = ctl.reassign("vol-a", "n1").unwrap_err().to_string();
    assert!(e.contains("no controller yet"), "{e}");
    assert_eq!(ctl.head().unwrap(), None);
    assert!(ctl.append(&control(1, "n1")).unwrap());
    let c = ctl.reassign("vol-a", "n1").unwrap();
    assert_eq!((c.generation, c.volume_of("n1")), (2, Some("vol-a")));
    assert_eq!(ctl.head().unwrap(), Some(c));
}
