//! Names of volumes outside a cluster: who gets one, and what a lost answer
//! or a late request can do.

mod common;
mod ownership_common;

use std::sync::Arc;
use std::time::Duration;

use churnfs_object::keys::test_id;
use churnfs_object::names::{
    claim, look_up, refuse_old_volume, release, resolve, Claim, VolumeRef,
};
use churnfs_object::{
    create_volume, open_volume, Bucket, BucketOp, Fault, FaultBucket, MemObjectStore, VolumeId,
};
use common::on_each_store;
use ownership_common::Gate;

const LONG: Duration = Duration::from_secs(20);

const OPS: [BucketOp; 8] = [
    BucketOp::PutCreate,
    BucketOp::Put,
    BucketOp::Get,
    BucketOp::GetRange,
    BucketOp::Head,
    BucketOp::List,
    BucketOp::Delete,
    BucketOp::PutIfMatch,
];

fn faulty() -> (Arc<MemObjectStore>, Arc<FaultBucket>) {
    let store = Arc::new(MemObjectStore::new());
    (store.clone(), Arc::new(FaultBucket::new(store)))
}

fn text(store: &MemObjectStore) -> String {
    let raw = store.get("r/names/a").unwrap().unwrap();
    String::from_utf8(raw).unwrap()
}

#[test]
fn a_name_leads_to_its_volume_with_one_request() {
    let (_, net) = faulty();
    let calls = || OPS.map(|op| net.calls(op));
    let id = test_id("v");
    assert_eq!(claim(net.as_ref(), "r", "a", id).unwrap(), Claim::Ours);
    let before = calls();
    let by = |s: &str| resolve(net.as_ref(), "r", &VolumeRef::parse(s).unwrap());
    assert_eq!(by("a").unwrap(), id);
    let mut want = before;
    want[BucketOp::Get as usize] += 1;
    assert_eq!(calls(), want);
    assert_eq!(by(&id.to_string()).unwrap(), id);
    assert_eq!(calls(), want, "a uuid needs no request");
    let e = by("b").unwrap_err().to_string();
    assert!(
        e.contains(r#"no volume "b" in r. If it belongs to a cluster"#),
        "{e}"
    );
}

/// Both find the name unused and make their volume before one of them gets it.
#[test]
fn two_creates_of_one_name() {
    on_each_store("names2", |connect, root| {
        let store = connect();
        let barrier = std::sync::Barrier::new(2);
        let create = |v: &str| {
            let store = connect();
            assert_eq!(look_up(store.as_ref(), root, "a").unwrap(), None);
            barrier.wait();
            let made = create_volume(store.clone(), root, test_id(v), "mkfs", 1 << 16);
            drop(made.unwrap());
            barrier.wait();
            claim(store.as_ref(), root, "a", test_id(v)).unwrap()
        };
        let got = std::thread::scope(|s| {
            let other = s.spawn(|| create("v1"));
            [create("v0"), other.join().unwrap()]
        });
        let first = match got {
            [Claim::Ours, Claim::Taken(id)] => (test_id("v0"), id),
            [Claim::Taken(id), Claim::Ours] => (test_id("v1"), id),
            _ => panic!("{got:?}"),
        };
        assert_eq!(first.0, first.1);
        assert_eq!(look_up(store.as_ref(), root, "a").unwrap(), Some(first.0));
        // The other volume is whole, and has no name.
        for v in ["v0", "v1"] {
            let (fs, _) = open_volume(store.clone(), root, test_id(v), "n").unwrap();
            fs.check().unwrap();
        }
    });
}

#[test]
fn a_lost_answer() {
    let id = test_id("v");
    for free in [false, true] {
        let op = [BucketOp::PutCreate, BucketOp::PutIfMatch][usize::from(free)];
        let start = || {
            let (store, net) = faulty();
            if free {
                claim(&*store, "r", "a", test_id("old")).unwrap();
                release(&*store, "r", "a", test_id("old")).unwrap();
            }
            (store, net)
        };
        for (fault, sent) in [(Fault::After, 1), (Fault::Before, 2), (Fault::Broken, 2)] {
            let (store, net) = start();
            net.fail_nth(op, "names/", 1, fault);
            assert_eq!(claim(net.as_ref(), "r", "a", id).unwrap(), Claim::Ours);
            assert_eq!(net.calls(op), sent, "{fault:?}");
            assert_eq!(text(&store), format!("cowname1 {id}\n"));
        }
        // It may have the name or not: no answer is an error, and the same
        // call finds out later.
        for fault in [Fault::After, Fault::Before] {
            let (_, net) = start();
            net.fail_nth(op, "names/", 1, fault);
            let nth = 1 + usize::from(free);
            net.fail_nth(BucketOp::Get, "names/", nth, Fault::Before);
            claim(net.as_ref(), "r", "a", id).unwrap_err();
            net.heal();
            assert_eq!(claim(net.as_ref(), "r", "a", id).unwrap(), Claim::Ours);
        }
        // It ends.
        let (_, net) = start();
        for n in 1..=20 {
            net.fail_nth(op, "names/", n, Fault::Before);
        }
        claim(net.as_ref(), "r", "a", id).unwrap_err();
    }
}

/// The object of a name stays and never has the same content again, so no
/// request that arrives late changes who has the name.
#[test]
fn a_name_is_used_again() {
    on_each_store("names3", |connect, root| {
        let gate = Gate::new(connect());
        let store: Arc<dyn Bucket> = gate.clone();
        let [first, second] = ["v1", "v2"].map(test_id);
        let leads_to = || look_up(store.as_ref(), root, "a").unwrap();
        let take = |id| claim(store.as_ref(), root, "a", id).unwrap();
        let give_back = |id| release(store.as_ref(), root, "a", id).unwrap();
        // `run` has to send its write again, since the first one fails. That
        // one is on its way still.
        let twice = |op, run: &(dyn Fn() + Sync)| {
            gate.hold(move |o, key| o == op && key.contains("/names/"));
            std::thread::scope(|s| {
                let running = s.spawn(run);
                let late = gate.next(LONG).unwrap();
                gate.hold(|_, _| false);
                gate.fail(&late);
                running.join().unwrap();
                late
            })
        };
        let taken = twice(BucketOp::PutCreate, &|| {
            assert_eq!(take(first), Claim::Ours)
        });
        assert_eq!(take(second), Claim::Taken(first));
        // Only the volume that has the name gives it back.
        give_back(second);
        assert_eq!(leads_to(), Some(first));
        let given_back = twice(BucketOp::PutIfMatch, &|| give_back(first));
        assert_eq!(leads_to(), None);
        gate.deliver(&taken);
        assert_eq!(leads_to(), None, "a late create took the name");
        let r = VolumeRef::Name("a".into());
        let e = resolve(store.as_ref(), root, &r).unwrap_err().to_string();
        assert!(e.contains(&format!("it was removed ({first})")), "{e}");

        let again = twice(BucketOp::PutIfMatch, &|| {
            assert_eq!(take(second), Claim::Ours)
        });
        gate.deliver(&given_back);
        gate.deliver(&taken);
        assert_eq!(leads_to(), Some(second));
        give_back(first);
        assert_eq!(leads_to(), Some(second));
        give_back(second);
        gate.deliver(&again);
        assert_eq!(leads_to(), None);
        let raw = store.get(&format!("{root}/names/a")).unwrap().unwrap();
        assert_eq!(raw, format!("cowname1 free was={second}\n").into_bytes());
    });
}

#[test]
fn an_answer_to_a_release_is_lost() {
    for (fault, sent) in [(Fault::After, 1), (Fault::Before, 2)] {
        let (store, net) = faulty();
        claim(net.as_ref(), "r", "a", test_id("v")).unwrap();
        net.fail_nth(BucketOp::PutIfMatch, "names/", 1, fault);
        release(net.as_ref(), "r", "a", test_id("v")).unwrap();
        assert_eq!(net.calls(BucketOp::PutIfMatch), sent, "{fault:?}");
        assert_eq!(
            text(&store),
            format!("cowname1 free was={}\n", test_id("v"))
        );
    }
}

/// What earlier versions have under `vol/<name>/` is not hidden by a new name.
#[test]
fn an_old_volume_is_refused() {
    let (store, net) = faulty();
    let refused = |root: &str, name: &str| {
        let lists = net.calls(BucketOp::List);
        let r = refuse_old_volume(net.as_ref(), root, name);
        assert_eq!(net.calls(BucketOp::List), lists + 1);
        r.map_err(|e| e.to_string())
    };
    assert_eq!(refused("r", "vol"), Ok(()));
    // The first manifests are trimmed.
    for key in [
        "r/vol/vol/manifest/00000000000000000017",
        "vol/top/manifest/1",
    ] {
        store.put(key, b"CoW".to_vec()).unwrap();
    }
    let e = refused("r", "vol").unwrap_err();
    assert!(
        e.starts_with("r/vol was made by an earlier version of ChurnFS"),
        "{e}"
    );
    assert!(
        e.contains("remove the objects under r/vol/vol/ first"),
        "{e}"
    );
    assert!(refused("", "top").is_err() && refused("r", "vol1").is_ok());
    let r = VolumeRef::Name("vol".into());
    assert_eq!(resolve(net.as_ref(), "r", &r).unwrap_err().to_string(), e);
    // A volume of this version is in nobody's way.
    let id: VolumeId = test_id("v");
    drop(create_volume(store.clone(), "r", id, "n", 1 << 16).unwrap());
    assert_eq!(refused("r", "v"), Ok(()));
}
