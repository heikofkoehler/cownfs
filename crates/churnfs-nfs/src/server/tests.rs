//! How a session keeps the volume of its filehandles. A server that is no node of
//! a cluster has one volume; these tests put in two by hand.

use std::sync::mpsc;
use std::time::{Duration, Instant};

use super::*;
use crate::cluster::{placeholder_fs, AgentEvent, ClusterAgent, ClusterConfig};
use crate::nfs4::{
    Compound, FileHandle, Op, SnapFileHandle, StateId, FATTR4_SIZE, FATTR4_TYPE,
    NFS4ERR_BADSESSION, NFS4ERR_DENIED, NFS4ERR_MOVED, NFS4ERR_SHARE_DENIED, NFS4ERR_XDEV, NFS4_OK,
    OPEN4_CREATE, OP_PUTFH, UNCHECKED4, UNSTABLE4,
};
use crate::xdr::Reader;
use churnfs_object::keys::test_id;
use churnfs_object::namespace::{Junction, NamespaceLog};
use churnfs_object::{create_volume, Bucket, LivenessPolicy, MemObjectStore, VolumeId};

mod changes;
#[path = "../../tests/common/log_disk.rs"]
mod log_disk;

const LIMIT: Duration = Duration::from_secs(20);

/// A server with the volumes X and Y; both have a file "f", the same inode.
fn two_volumes() -> (Shared, Arc<VolumeSlot>, Arc<VolumeSlot>, u64) {
    let volume = |data: &[u8]| {
        let mut fs = placeholder_fs();
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, data).unwrap();
        (fs, ino)
    };
    let ((x, ino), (y, same)) = (volume(b"in x"), volume(b"in y"));
    assert_eq!(ino, same);
    let shared = Shared::new(x);
    let x = shared.slot();
    let y = shared.make_slot(y, None);
    shared.slots.insert_another(Arc::clone(&y));
    (shared, x, y, ino)
}

fn session(shared: &Shared) -> Session {
    let ip = std::net::Ipv4Addr::LOCALHOST.into();
    let mut s = Session::new(shared, "test".into(), ip, ExportRule::everyone());
    s.cred = Cred {
        uid: 0,
        gid: 0,
        groups: Vec::new(),
    };
    s
}

fn put(uuid: [u8; 16], inode: u64) -> Op {
    Op::PutFh(AnyFileHandle::Live(FileHandle {
        fs_uuid: uuid,
        inode,
        gen: 0,
    }))
}

fn getattr() -> Op {
    Op::GetAttr(AttrMask {
        words: vec![1 << FATTR4_TYPE, 0],
    })
}

fn ok(s: &mut Session, ops: &[Op]) {
    for op in ops {
        assert_eq!(s.exec(op).status, NFS4_OK, "{op:?}");
    }
}

fn holds(s: &Session, slot: &Arc<VolumeSlot>, fh: Fh) -> bool {
    s.cfh == Some(fh) && s.slot.as_ref().is_some_and(|have| Arc::ptr_eq(have, slot))
}

/// RENAME and LINK between two volumes are refused before either is locked:
/// here both are locked already.
#[test]
fn rename_and_link_between_volumes_lock_nothing() {
    let (shared, x, y, ino) = two_volumes();
    let rename = || Op::Rename {
        old: b"f".to_vec(),
        new: b"g".to_vec(),
    };
    for (saved, op) in [(ROOT_INO, rename()), (ino, Op::Link(b"g".to_vec()))] {
        for (from, to) in [(&x, &y), (&y, &x)] {
            let mut s = session(&shared);
            ok(
                &mut s,
                &[
                    put(from.uuid(), saved),
                    Op::SaveFh,
                    put(to.uuid(), ROOT_INO),
                ],
            );
            let op = op.clone();
            let (tx, rx) = mpsc::channel();
            let locks = (x.fs.write().unwrap(), y.fs.write().unwrap());
            let t = std::thread::spawn(move || {
                let _ = tx.send(s.exec(&op).status);
            });
            let status = rx.recv_timeout(LIMIT);
            drop(locks);
            t.join().unwrap();
            assert_eq!(status, Ok(NFS4ERR_XDEV));
        }
    }
    // Within one volume both work, and only there.
    let mut s = session(&shared);
    ok(&mut s, &[put(x.uuid(), ROOT_INO), Op::SaveFh, rename()]);
    let has = |slot: &VolumeSlot, name: &[u8]| {
        let fs = slot.fs.read().unwrap();
        fs.lookup(ROOT_INO, name).unwrap().is_some()
    };
    assert!(has(&x, b"g") && !has(&x, b"f"));
    assert!(has(&y, b"f") && !has(&y, b"g"));
}

#[test]
fn restorefh_brings_back_handle_and_volume() {
    let (shared, x, y, ino) = two_volumes();
    let mut s = session(&shared);
    ok(&mut s, &[put(x.uuid(), ino), Op::SaveFh]);
    ok(&mut s, &[put(y.uuid(), ROOT_INO)]);
    assert!(holds(&s, &y, Fh::Live(ROOT_INO)));
    ok(&mut s, &[Op::Lookup(b"f".to_vec())]);
    assert!(holds(&s, &y, Fh::Live(ino)), "LOOKUP stays in the volume");
    ok(&mut s, &[Op::RestoreFh]);
    assert!(holds(&s, &x, Fh::Live(ino)));

    // An idle connection holds no volume.
    let ops = vec![put(x.uuid(), ino), Op::SaveFh];
    let res = s.run(&Compound { tag: b"", ops });
    assert!(res.iter().all(|r| r.status == NFS4_OK));
    assert!(s.cfh.is_none() && s.slot.is_none());
    assert!(s.saved_fh.is_none() && s.saved_slot.is_none());
}

/// Too much is uncommitted: a change has to wait, or fails if the commits do.
/// The error of one volume is not for the others.
#[test]
fn a_full_volume_holds_back_its_changes() {
    let (shared, x, y, _) = two_volumes();
    // The same without a thread that commits.
    let quiet = |old: Arc<VolumeSlot>| {
        shared.slots.remove(&old.uuid()).unwrap();
        let mut fs = placeholder_fs();
        fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.set_dirty_backpressure_threshold(0);
        let slot = Arc::new(VolumeSlot::new(fs, None, Arc::default(), Arc::default()));
        shared.slots.insert_another(Arc::clone(&slot));
        slot
    };
    let (x, y) = (quiet(x), quiet(y));
    let mut s = session(&shared);
    let mut held = |from: Op, op: Op| {
        s.refused = false;
        let ops = vec![from, op];
        let result = s.hold_back(&Compound { tag: b"", ops });
        let status = result.map(|r| r.status);
        assert_eq!(s.refused, status == Some(NFS4ERR_DELAY));
        status
    };
    let in_x = || put(x.uuid(), ROOT_INO);
    let in_y = || put(y.uuid(), ROOT_INO);
    let change = || Op::Remove(b"f".to_vec());
    let (delay, io) = (Some(NFS4ERR_DELAY), Some(NFS4ERR_IO));
    for from in [in_x(), in_y()] {
        assert_eq!(held(from, change()), delay);
    }
    x.set_failing(true);
    assert_eq!(held(in_x(), change()), io);
    assert_eq!(held(in_x(), getattr()), None);
    assert_eq!(held(in_y(), change()), delay);
    assert_eq!(held(in_x(), in_y()), None);

    // Only x is full.
    let fs = y.fs.read().unwrap();
    fs.set_dirty_backpressure_threshold(u64::MAX);
    drop(fs);
    assert_eq!(held(in_x(), change()), io);
    assert_eq!(held(in_y(), change()), None);
    shared.slots.remove(&y.uuid());
    assert_eq!(held(Op::PutRootFh, change()), io);

    // In a cluster the root leads to any volume, and this asks none of them.
    let mut node = shared.clone();
    node.cluster = Some(Arc::new(ClusterView::new([1; 16])));
    let mut other = session(&node);
    let mut held_there = |ops| other.hold_back(&Compound { tag: b"", ops });
    assert!(held_there(vec![Op::PutRootFh, change()]).is_none());
    let result = held_there(vec![in_x(), change()]).unwrap();
    assert_eq!(result.status, NFS4ERR_IO);

    // The error stands at the first operation after SEQUENCE.
    let sequence = Op::Sequence {
        sessionid: [0; 16],
        sequenceid: 1,
        slotid: 0,
        cachethis: false,
    };
    let result = held_there(vec![sequence, in_x(), change()]).unwrap();
    assert_eq!((result.opnum, result.status), (OP_PUTFH, NFS4ERR_IO));

    // Perhaps another node has it by now.
    x.close_gate();
    assert_eq!(held(in_x(), change()), delay);
}

/// From the root of a cluster only the volume that a request goes to can hold it
/// back. The others are not even looked at.
#[test]
fn a_full_volume_holds_back_those_who_go_there() {
    // No thread commits here: a request does it itself.
    let quiet = || {
        let interval = Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX));
        let mut fs = placeholder_fs();
        fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        Arc::new(VolumeSlot::new(fs, None, interval, Arc::default()))
    };
    let (mut shared, x, y) = (Shared::new(placeholder_fs()), quiet(), quiet());
    view(
        &mut shared,
        vec![junction("x", x.uuid()), junction("y", y.uuid())],
    );
    for slot in [&x, &y] {
        shared.slots.insert_another(Arc::clone(slot));
    }
    let threshold = |bytes| {
        let fs = x.fs.read().unwrap();
        fs.set_dirty_backpressure_threshold(bytes);
    };
    threshold(0);
    let go = |volume: &str, op: Op| vec![Op::PutRootFh, Op::Lookup(volume.into()), op];
    let run = |ops: Vec<Op>| {
        let (mut s, (tx, rx)) = (session(&shared), mpsc::channel());
        std::thread::spawn(move || {
            let out = s.run(&Compound { tag: b"", ops });
            let all: Vec<u32> = out.iter().map(|r| r.status).collect();
            let _ = tx.send(all);
        });
        rx.recv_timeout(LIMIT)
    };
    let create = |name: &str| Op::Create {
        ftype: 2,
        linkdata: Vec::new(),
        name: name.into(),
        attrs: Vec::new(),
    };
    let clientid = client(&shared, [1; 8], vec![1]);
    let open = || Op::Open {
        seqid: 1,
        clientid,
        owner: b"o".to_vec(),
        share_access: 3,
        share_deny: 0,
        opentype: OPEN4_CREATE,
        createmode: UNCHECKED4,
        createattrs: Vec::new(),
        createverf: [0; 8],
        claim_type: 0,
        filename: b"new".to_vec(),
    };
    // Whoever looked at x would wait here.
    let lock = x.fs.write().unwrap();
    assert_eq!(run(go("y", create("d"))), Ok(vec![NFS4_OK; 3]));
    drop(lock);
    // The whole request can be sent again.
    assert_eq!(run(go("x", create("d"))), Ok(vec![NFS4ERR_DELAY]));
    assert_eq!(run(go("x", open())), Ok(vec![NFS4ERR_DELAY]));
    assert_eq!(run(go("x", getattr())), Ok(vec![NFS4_OK; 3]));
    // Also if it goes out of another volume by "..".
    let round = vec![
        put(y.uuid(), ROOT_INO),
        Op::LookupP,
        Op::Lookup(b"x".to_vec()),
        create("d"),
    ];
    assert_eq!(run(round), Ok(vec![NFS4ERR_DELAY]));
    x.set_failing(true);
    assert_eq!(run(go("x", create("d"))), Ok(vec![NFS4_OK, NFS4ERR_IO]));
    assert_eq!(run(go("y", create("e"))), Ok(vec![NFS4_OK; 3]));
    x.set_failing(false);
    // The number of the OPEN was not used.
    threshold(u64::MAX);
    assert_eq!(run(go("x", open())), Ok(vec![NFS4_OK; 3]));
}

/// The node hears which volumes clients wait for, by name or by filehandle, and
/// nothing of those that it serves.
#[test]
fn a_node_hears_for_what_its_clients_wait() {
    let (mut shared, x, _, _) = two_volumes();
    let absent = [7; 16];
    let names = vec![junction("x", x.uuid()), junction("a", absent)];
    view(&mut shared, names);
    let heard = Arc::new(Mutex::new(Vec::new()));
    let tell = Arc::clone(&heard);
    let cl = shared.cluster.as_ref().unwrap();
    cl.set_waits(move |vol| tell.lock().unwrap().push(vol.0));
    let mut s = session(&shared);
    ok(&mut s, &[Op::PutRootFh, Op::Lookup(b"x".to_vec())]);
    ok(&mut s, &[put(x.uuid(), ROOT_INO), Op::PutRootFh]);
    assert!(heard.lock().unwrap().is_empty());
    assert_eq!(s.exec(&Op::Lookup(b"a".to_vec())).status, NFS4ERR_DELAY);
    assert_eq!(*heard.lock().unwrap(), [absent]);
    s.exec(&put(absent, ROOT_INO));
    assert_eq!(*heard.lock().unwrap(), [absent, absent]);
}

/// The log gets ready while the volume is about to move, and the move is given up.
/// Then the volume gets the log. If it was refused for another reason, nobody asks
/// again.
#[test]
fn a_move_that_is_given_up_does_not_cost_the_log() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let volume = |name| create_volume(Arc::clone(&bucket), "r", test_id(name), "n1", 1024).unwrap();
    use crate::local_log::{Durability, Limits, LocalReplies};
    let local = LocalReplies::new(Durability::Local, Limits::default());
    let slot = |fs, sink: &Arc<ObjectVolume>| {
        VolumeSlot::new(fs, Some(Arc::clone(sink)), Arc::default(), local.clone())
    };
    let refused = |s: &VolumeSlot| s.no_log.load(std::sync::atomic::Ordering::SeqCst);
    let (fs, sink) = volume("v");
    let s = slot(fs, &sink);
    let log = log_disk::LogDisk::new().log(local.clone());
    local.use_log(churnfs_object::NodeLog::of(log), "");
    sink.begin_handoff("n2").unwrap();
    s.attach_log();
    assert!(sink.log().is_none() && !refused(&s));
    assert!(sink.cancel_handoff());
    s.attach_log();
    assert!(sink.log().is_some() && !refused(&s));

    // An image has no log.
    let (_fs, sink) = volume("w");
    let s = slot(placeholder_fs(), &sink);
    s.attach_log();
    assert!(sink.log().is_none() && refused(&s));
}

/// Each op works on the volume of its handle: data, verifier and open state.
#[test]
fn ops_use_the_volume_of_the_handle() {
    let (shared, x, y, ino) = two_volumes();
    assert_ne!(x.verifier(), y.verifier());
    let mut s = session(&shared);
    ok(&mut s, &[put(y.uuid(), ino)]);
    let write = Op::Write {
        stateid: StateId {
            seqid: 0,
            other: [0; 12],
        },
        offset: 0,
        stable: UNSTABLE4,
        data: b"NEW!".to_vec(),
    };
    let commit = Op::Commit {
        offset: 0,
        count: 0,
    };
    for op in [write, commit] {
        let r = s.exec(&op);
        assert_eq!(r.status, NFS4_OK);
        assert!(r.body.ends_with(&y.verifier()), "{op:?}");
    }
    let data = |slot: &VolumeSlot| slot.fs.read().unwrap().read(ino, 0, 4).unwrap();
    assert_eq!(data(&x), b"in x");
    assert_eq!(data(&y), b"NEW!");

    // Two clients open the same inode number and deny each other everything.
    let mut open = |uuid, n: u8| {
        let clientid = client(&shared, [n; 8], vec![n]);
        ok(&mut s, &[put(uuid, ROOT_INO)]);
        let r = s.exec(&Op::Open {
            seqid: 1,
            clientid,
            owner: b"o".to_vec(),
            share_access: 3,
            share_deny: 3,
            opentype: 0,
            createmode: 0,
            createattrs: Vec::new(),
            createverf: [0; 8],
            claim_type: 0,
            filename: b"f".to_vec(),
        });
        r.status
    };
    assert_eq!(open(x.uuid(), 1), NFS4_OK);
    assert_eq!(open(y.uuid(), 2), NFS4_OK);
    assert_eq!(open(x.uuid(), 3), NFS4ERR_SHARE_DENIED);
}

/// The number of a live file may be one that a file in a snapshot had in the
/// open state, where the snapshot was once in the high half of it.
#[test]
fn a_file_in_a_snapshot_is_no_live_one() {
    let (shared, x, _, ino) = two_volumes();
    let (snap, live) = {
        let mut fs = x.fs.write().unwrap();
        let snap = fs.snapshot_create(b"s").unwrap();
        let free = (snap << 32 | ino) - fs.debug_use_numbers(0).unwrap().start;
        fs.debug_use_numbers(free).unwrap();
        (snap, fs.create(ROOT_INO, b"g", 0o644, 0, 0).unwrap())
    };
    assert_eq!(live, snap << 32 | ino);
    let mut s = session(&shared);
    let mut open = |from: Op, n: u8, name: &[u8]| {
        let clientid = client(&shared, [n; 8], vec![n]);
        ok(&mut s, &[from]);
        let r = s.exec(&Op::Open {
            seqid: 1,
            clientid,
            owner: b"o".to_vec(),
            share_access: 1,
            share_deny: 3,
            opentype: 0,
            createmode: 0,
            createattrs: Vec::new(),
            createverf: [0; 8],
            claim_type: 0,
            filename: name.to_vec(),
        });
        r.status
    };
    let in_snapshot = || {
        Op::PutFh(AnyFileHandle::Snap(SnapFileHandle {
            fs_uuid: x.uuid(),
            snap_id: snap as u32,
            inode: ROOT_INO,
        }))
    };
    assert_eq!(open(in_snapshot(), 1, b"f"), NFS4_OK);
    assert_eq!(open(put(x.uuid(), ROOT_INO), 2, b"g"), NFS4_OK);
    assert_eq!(open(in_snapshot(), 3, b"f"), NFS4ERR_SHARE_DENIED);
    assert_eq!(shared.state.opens_of(&x.uuid()).len(), 2);
}

/// A client that is registered and confirmed.
fn client(shared: &Shared, verifier: [u8; 8], name: Vec<u8>) -> u64 {
    let (id, confirm) = shared.state.setclientid(verifier, name, 0).unwrap();
    shared.state.confirm(id, confirm, 0).unwrap();
    id
}

/// The reply to an OPEN of a file that exists names the size only if the
/// file was emptied.
#[test]
fn open_names_the_attributes_it_set() {
    let (shared, x, _, _) = two_volumes();
    let clientid = client(&shared, [1; 8], vec![1]);
    let mut s = session(&shared);
    for (size, want) in [(2, 0), (1 << 20, 0), (0, 1 << FATTR4_SIZE)] {
        ok(&mut s, &[put(x.uuid(), ROOT_INO)]);
        let r = s.exec(&Op::Open {
            seqid: 1,
            clientid,
            owner: b"o".to_vec(),
            share_access: 3,
            share_deny: 0,
            opentype: OPEN4_CREATE,
            createmode: UNCHECKED4,
            createattrs: vec![(FATTR4_SIZE, u64::to_be_bytes(size).to_vec())],
            createverf: [0; 8],
            claim_type: 0,
            filename: b"f".to_vec(),
        });
        assert_eq!(r.status, NFS4_OK);
        // After the state ID, the change_info4 and the flags.
        let attrset = &r.body[16 + 20 + 4..];
        assert_eq!(
            attrset[..8],
            [[0, 0, 0, 2], u32::to_be_bytes(want)].concat()
        );
    }
}

fn junction(name: &str, uuid: [u8; 16]) -> Junction {
    Junction {
        name: name.into(),
        uuid: VolumeId(uuid),
        number: 0,
    }
}

/// A namespace log of its own, and a way to change its junctions.
struct Names(NamespaceLog);

impl Names {
    fn new() -> Self {
        Self(NamespaceLog::new(Arc::new(MemObjectStore::new()), "r").unwrap())
    }

    fn add(&self, junctions: &[Junction]) {
        self.0
            .update(|js| {
                js.extend_from_slice(junctions);
                Ok(())
            })
            .unwrap();
    }

    fn remove(&self, name: &str) {
        self.0
            .update(|js| {
                js.retain(|j| j.name != name);
                Ok(())
            })
            .unwrap();
    }

    /// As the rounds of a node do.
    fn show(&self, cl: &ClusterView) {
        cl.set_table(self.0.table().unwrap());
    }
}

fn view(shared: &mut Shared, junctions: Vec<Junction>) {
    let cl = ClusterView::new([1; 16]);
    let names = Names::new();
    names.add(&junctions);
    names.show(&cl);
    shared.cluster = Some(Arc::new(cl));
}

/// A server that shows the namespace of `names`.
fn root_of(names: &Names) -> (Shared, Arc<ClusterView>) {
    let mut shared = Shared::new(placeholder_fs());
    let cl = Arc::new(ClusterView::new([1; 16]));
    names.show(&cl);
    shared.cluster = Some(Arc::clone(&cl));
    (shared, cl)
}

/// A page of the root's listing after `cookie`: the entries with their
/// cookies, and whether it was the last page.
fn page(shared: &Shared, cookie: u64, maxcount: u32) -> (Vec<(u64, String)>, bool) {
    let mut s = session(shared);
    ok(&mut s, &[Op::PutRootFh]);
    let r = s.exec(&Op::ReadDir {
        cookie,
        cookieverf: [0; 8],
        dircount: maxcount,
        maxcount,
        mask: AttrMask { words: vec![] },
    });
    assert_eq!(r.status, NFS4_OK);
    let mut body = Reader::new(&r.body);
    assert_eq!(body.u64().unwrap(), 0);
    let mut entries = Vec::new();
    while body.bool().unwrap() {
        let cookie = body.u64().unwrap();
        let name = String::from_utf8(body.opaque().unwrap().to_vec()).unwrap();
        for _ in 0..body.u32().unwrap() {
            body.u32().unwrap();
        }
        body.opaque().unwrap();
        entries.push((cookie, name));
    }
    (entries, body.bool().unwrap())
}

/// What was there all the time is listed once, whatever else changes between
/// the pages. Two nodes answer them in turn.
#[test]
fn a_listing_survives_changes_of_the_namespace() {
    let names = Names::new();
    let all: Vec<Junction> = (0..20u8)
        .map(|i| junction(&format!("m{i:02}"), [i + 1; 16]))
        .collect();
    names.add(&all);
    let nodes = [root_of(&names), root_of(&names)];
    let (mut cookie, mut listed) = (0, Vec::new());
    for i in 0..40 {
        let (entries, eof) = page(&nodes[i % 2].0, cookie, 100);
        assert!(!entries.is_empty() && entries.len() < 5, "{entries:?}");
        cookie = entries.last().unwrap().0;
        listed.extend(entries.into_iter().map(|(_, n)| n));
        if eof {
            break;
        }
        if i == 0 {
            names.remove(&listed[0]);
        }
        // Sorts before all that are left.
        if i < 3 {
            names.add(&[junction(&format!("a{i}"), [100 + i as u8; 16])]);
        }
        nodes.iter().for_each(|(_, cl)| names.show(cl));
    }
    let mut old: Vec<&String> = listed.iter().filter(|n| n.starts_with('m')).collect();
    old.sort();
    let want: Vec<&String> = all.iter().map(|j| &j.name).collect();
    assert_eq!(old, want);
    assert_eq!(listed[20..], ["a0", "a1", "a2"]);
    // Cookies that NFS reserves, and one beyond the end.
    let shared = &nodes[0].0;
    assert_eq!(page(shared, u64::MAX, 100), (vec![], true));
}

#[test]
fn the_root_changes_only_with_its_junctions() {
    let names = Names::new();
    names.add(&[junction("a", [1; 16])]);
    let (_, cl) = root_of(&names);
    let change = || cl.change();
    let before = change();
    names.show(&cl);
    // A new entry of the log with the same junctions.
    names.add(&[]);
    names.show(&cl);
    assert_eq!(cl.table().ns().generation, 2);
    assert_eq!(change(), before);
    names.add(&[junction("b", [2; 16])]);
    names.show(&cl);
    assert_eq!(change(), before + 1);
}

#[test]
fn the_namespace_root_has_no_volume() {
    let mut shared = Shared::new(placeholder_fs());
    let slot = shared.slot();
    let uuid = slot.uuid();
    view(&mut shared, vec![junction("a", uuid)]);
    let mut s = session(&shared);
    ok(&mut s, &[Op::PutRootFh, Op::SaveFh]);
    assert!(s.cfh.is_none() && s.slot.is_none() && s.saved_slot.is_none());
    ok(&mut s, &[Op::Lookup(b"a".to_vec())]);
    assert!(holds(&s, &slot, Fh::Live(ROOT_INO)) && s.ns_cfh.is_none());
    ok(&mut s, &[Op::RestoreFh]);
    assert!(s.cfh.is_none() && s.slot.is_none() && s.saved_slot.is_none());
    assert!(s.ns_cfh.is_some());
    // And back: LOOKUPP leaves the volume.
    ok(&mut s, &[put(uuid, ROOT_INO), Op::SaveFh, Op::LookupP]);
    assert!(s.cfh.is_none() && s.slot.is_none());
    ok(&mut s, &[Op::RestoreFh]);
    assert!(holds(&s, &slot, Fh::Live(ROOT_INO)));
}

/// The volume may go away between the lookup of the namespace layer and the
/// one of PUTFH: the client must ask again, not fail.
#[test]
fn putfh_of_a_volume_that_just_went() {
    let mut shared = Shared::new(placeholder_fs());
    let uuid = shared.slot().uuid();
    let fh = AnyFileHandle::Live(FileHandle {
        fs_uuid: uuid,
        inode: ROOT_INO,
        gen: 0,
    });
    shared.slots.remove(&uuid);
    let status = |shared: &Shared| session(shared).check_fh(&fh).err();
    assert_eq!(status(&shared), Some(NFS4ERR_INVAL));
    assert_eq!(session(&shared).exec(&Op::PutRootFh).status, NFS4ERR_DELAY);
    view(&mut shared, Vec::new());
    assert_eq!(status(&shared), Some(NFS4ERR_DELAY));
}

/// In a single-volume mode a closed gate stops the whole COMPOUND, in a
/// cluster only what concerns the volume.
#[test]
fn a_closed_gate() {
    let mut shared = Shared::new(placeholder_fs());
    let slot = shared.slot();
    let uuid = slot.uuid();
    let ops = |ops| Compound { tag: b"", ops };
    let run = |shared: &Shared, c: Compound| -> Vec<u32> {
        session(shared).run(&c).iter().map(|r| r.status).collect()
    };
    let renew = || ops(vec![Op::Renew { clientid: 1 }]);
    slot.close_gate();
    assert_eq!(run(&shared, renew()), [NFS4ERR_DELAY]);
    assert_eq!(run(&shared, ops(vec![Op::PutRootFh])), [NFS4ERR_DELAY]);
    slot.open_gate();
    assert_eq!(run(&shared, ops(vec![Op::PutRootFh])), [NFS4_OK]);

    view(&mut shared, vec![junction("a", uuid)]);
    slot.close_gate();
    assert_ne!(run(&shared, renew()), [NFS4ERR_DELAY]);
    let lookup = || ops(vec![Op::PutRootFh, Op::Lookup(b"a".to_vec())]);
    // The answer is for the first operation, whichever it was.
    assert_eq!(run(&shared, lookup()), [NFS4ERR_DELAY]);
    let putfh = ops(vec![put(uuid, ROOT_INO)]);
    assert_eq!(run(&shared, putfh), [NFS4ERR_DELAY]);
    slot.open_gate();
    assert_eq!(run(&shared, lookup()), [NFS4_OK, NFS4_OK]);
}

/// Over the wire these need a 4.1 session; see also p83_volume_slots.rs.
#[test]
fn layout_ops_need_a_filehandle() {
    let shared = Shared::new(placeholder_fs()).with_ds_addr("127.0.0.1:1".into());
    let mut s = session(&shared);
    let ops = [
        Op::LayoutGet {
            offset: 0,
            length: 4096,
            minlength: 0,
        },
        Op::LayoutCommit {
            offset: 0,
            length: 4096,
            blocks: Vec::new(),
            new_size: None,
        },
        Op::LayoutReturn {
            offset: 0,
            length: 4096,
        },
    ];
    for op in &ops {
        assert_eq!(s.exec(op).status, NFS4ERR_BADSESSION);
    }
    s.session41 = Some([1; 16]);
    for op in &ops {
        assert_eq!(s.exec(op).status, NFS4ERR_NOFILEHANDLE);
    }
}

#[test]
fn a_replaced_image_gets_its_own_slot() {
    let shared = Shared::new_read_only(placeholder_fs(), None);
    let failed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let f = Arc::clone(&failed);
    shared.set_on_half_applied(Arc::new(move |_: &str| {
        f.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }));
    let old = shared.slot();
    let mut new = placeholder_fs();
    let ino = new.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    new.write(ino, 4096, &[1; 4096]).unwrap();
    new.commit().unwrap();
    let uuid = new.uuid();
    shared.follow(new);
    let slot = shared.slot();
    assert_eq!(slot.uuid(), uuid);
    assert!(shared.slots.get(&old.uuid()).is_none());
    assert_ne!(slot.verifier(), old.verifier());

    // The hook set for the first one holds for this one too.
    let mut fs = slot.fs.write().unwrap();
    assert_eq!(fs.read(ino, 4096, 1).unwrap(), [1]);
    assert!(fs.snapshot_list().unwrap().is_empty());
    let mut faults = churnfs_core::block::FaultInjector::new();
    faults.fail_reads = true;
    fs.set_device_faults(faults);
    // Writes the block, then cannot read what was in the block that the new
    // tree node gets.
    assert!(fs.write(ino, 0, &[2; 4096]).is_err());
    assert_eq!(failed.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A reload that began before the promotion must not put a read-only copy
/// back, neither of the same volume nor of another one.
#[test]
fn a_reload_cannot_undo_a_promotion() {
    let path = std::env::temp_dir().join(format!("churnfs-reload-{}.img", std::process::id()));
    let mut primary = Fs::format(&path, 1024).unwrap();
    let shared = Shared::new_read_only(Fs::open_read_only(&path).unwrap(), Some(path.clone()));
    let ino = primary.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    primary.write(ino, 0, b"confirmed").unwrap();
    primary.commit().unwrap();
    assert!(shared.promote().is_err(), "the primary still lives");
    assert!(shared.is_read_only());
    drop(primary);

    let late = Fs::open_read_only(&path).unwrap();
    shared.promote().unwrap();
    let slot = shared.slot();
    let sees = || slot.fs.read().unwrap().read(ino, 0, 99).unwrap();
    assert_eq!(sees(), b"confirmed");
    slot.fs
        .write()
        .unwrap()
        .write(ino, 0, b"CONFIRMED")
        .unwrap();
    shared.follow(late);
    shared.follow(placeholder_fs());
    assert!(Arc::ptr_eq(&slot, &shared.slot()));
    slot.fs.read().unwrap().check_writable().unwrap();
    assert_eq!(sees(), b"CONFIRMED");

    // The sync thread runs.
    let (txg, coord) = {
        let fs = slot.fs.read().unwrap();
        (fs.mark_txg_dirty(), fs.txg())
    };
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || tx.send(coord.wait(txg).is_ok()));
    assert_eq!(rx.recv_timeout(LIMIT), Ok(true));
    let fs = Fs::open_read_only(&path).unwrap();
    assert_eq!(fs.read(ino, 0, 99).unwrap(), b"CONFIRMED");
    fs.check().unwrap();
    std::fs::remove_file(&path).unwrap();
    let _ = std::fs::remove_file(path.with_extension("img.lock"));
}

/// `close` waits for whoever still uses the volume.
#[test]
fn close_waits_for_a_held_slot() {
    let shared = Shared::new(placeholder_fs());
    let slot = shared.slot();
    let other = shared.clone();
    assert!(!shared.close(Duration::from_millis(50)));
    drop((slot, other));
    assert!(Shared::new(placeholder_fs()).close(LIMIT));
}

/// A node hands its volume off while a session is in it: DELAY at the next
/// operation, then a referral.
#[test]
fn a_session_in_a_volume_that_moved_away() {
    let bucket: Arc<dyn Bucket> = Arc::new(churnfs_object::MemObjectStore::new());
    let (fs, _sink) = create_volume(Arc::clone(&bucket), "c", test_id("va"), "mkfs", 4096).unwrap();
    let uuid = fs.uuid();
    drop(fs);
    let ns = NamespaceLog::new(Arc::clone(&bucket), "c").unwrap();
    ns.add(&bucket, "c", "a", test_id("va")).unwrap();
    let node = |name: &str| {
        let cfg = ClusterConfig {
            bucket: Arc::clone(&bucket),
            liveness_bucket: None,
            root: "c".into(),
            node: name.into(),
            liveness: LivenessPolicy {
                interval: Duration::from_millis(50),
                stale_after: LIMIT,
                margin: Duration::from_millis(200),
            },
            gc: None,
            grace: Duration::ZERO,
            address_of: Arc::new(|n: &str| n.to_string()),
        };
        let mut shared = Shared::new(placeholder_fs());
        let placeholder = shared.slot().uuid();
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let r = Arc::clone(&released);
        let agent = ClusterAgent::new(cfg, &mut shared, move |e| {
            if matches!(e, AgentEvent::Released { .. }) {
                r.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        })
        .unwrap();
        // The placeholder is gone, and no volume is there yet.
        assert!(shared.slots.all().is_empty());
        // The node can say so once it has read the junctions.
        let mut s = session(&shared);
        assert_eq!(s.exec(&put(placeholder, ROOT_INO)).status, NFS4ERR_DELAY);
        agent.round().unwrap();
        assert_eq!(s.exec(&put(placeholder, ROOT_INO)).status, NFS4ERR_STALE);
        drop(s);
        (shared, agent, released)
    };
    let deadline = Instant::now() + LIMIT;
    let wait = |done: &dyn Fn() -> bool, agents: &[&Arc<ClusterAgent>]| {
        while !done() {
            assert!(Instant::now() < deadline, "timed out");
            for a in agents {
                a.round().unwrap();
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let (shared, n1, released) = node("n1");
    wait(&|| n1.owned_volume().is_some(), &[&n1]);
    let mut s = session(&shared);
    ok(&mut s, &[put(uuid, ROOT_INO), getattr()]);
    let slot = shared.slot();

    let (_shared2, n2, _) = node("n2");
    n2.round().unwrap();
    n1.request_move("a", "n2").unwrap();
    wait(
        &|| released.load(std::sync::atomic::Ordering::SeqCst),
        &[&n1],
    );
    assert!(shared.slots.all().is_empty() && !slot.serving());
    assert_eq!(s.exec(&getattr()).status, NFS4ERR_DELAY);
    ok(&mut s, &[put(uuid, ROOT_INO)]);
    assert_eq!(s.exec(&getattr()).status, NFS4ERR_MOVED);
    wait(&|| n2.owned_volume().is_some(), &[&n2]);
    let _ = (n1.lease().stop(), n2.lease().stop());
}

/// LOCK reaches the state table with
/// the key of the current volume.
#[test]
fn locks_are_per_volume() {
    let (shared, x, y, ino) = two_volumes();
    let mut s = session(&shared);
    let mut lock = |uuid, n: u8| {
        let clientid = client(&shared, [n; 8], vec![n]);
        let key = shared.slots.get(&uuid).unwrap().key(ino);
        let state = &shared.state;
        let open = state
            .open(1, clientid, b"o".to_vec(), key, 3, 0, false)
            .unwrap();
        ok(&mut s, &[put(uuid, ino)]);
        let r = s.exec(&Op::Lock {
            locktype: 2,
            reclaim: false,
            offset: 0,
            length: 10,
            new_lock_owner: true,
            open_seqid: 1,
            open_stateid: open.stateid,
            lock_seqid: 0,
            lock_stateid: StateId {
                seqid: 0,
                other: [0; 12],
            },
            lock_owner: (clientid, b"l".to_vec()),
        });
        r.status
    };
    assert_eq!(lock(x.uuid(), 1), NFS4_OK);
    assert_eq!(lock(y.uuid(), 2), NFS4_OK);
    assert_eq!(lock(x.uuid(), 3), NFS4ERR_DENIED);
}

/// The volume moves away in the middle of a request, and its locks with it. What a
/// LOCKT then finds free may be locked at the next owner, so nobody is told, even if
/// all that the request changed is stored.
#[test]
fn a_lockt_after_the_volume_has_moved_is_not_answered() {
    let (shared, x, _, ino) = two_volumes();
    let [a, b] = [1, 2].map(|n| client(&shared, [n; 8], vec![n]));
    let (state, file) = (&shared.state, x.key(ino));
    let open = state.open(1, a, b"o".to_vec(), file, 3, 0, false).unwrap();
    let locker = crate::state::Locker::New {
        open: &open.stateid,
        client: None,
        owner: b"l",
        seqid: 0,
    };
    let args = crate::state::LockArgs {
        locker,
        file,
        locktype: 2,
        offset: 0,
        length: 9,
        reclaim: false,
    };
    state.lock(None, args).unwrap();
    let write = Op::Write {
        stateid: StateId {
            seqid: 0,
            other: [0; 12],
        },
        offset: 0,
        stable: crate::nfs4::FILE_SYNC4,
        data: b"data".to_vec(),
    };
    let ask = Op::LockT {
        locktype: 2,
        offset: 0,
        length: 9,
        clientid: b,
        owner: b"l".to_vec(),
    };
    let statuses = |out: &[crate::nfs4::OpResult]| out.iter().map(|r| r.status).collect::<Vec<_>>();
    // Here: the conflict.
    let mut s = session(&shared);
    let mut out = Vec::new();
    s.run_each(&[put(x.uuid(), ino), write.clone(), ask.clone()], &mut out);
    assert_eq!(statuses(&out), [NFS4_OK, NFS4_OK, NFS4ERR_DENIED]);
    assert!(!s.close && !s.refused);
    // Without a change before it, the client may ask again.
    let mut s = session(&shared);
    ok(&mut s, &[put(x.uuid(), ino)]);
    x.close_gate();
    state.drop_volume(&x.uuid());
    let mut out = Vec::new();
    s.run_each(std::slice::from_ref(&ask), &mut out);
    assert!(s.refused && !s.close);
    // After one that is stored there is no reply.
    for (ops, close) in [(vec![write.clone()], false), (vec![write, ask], true)] {
        let mut s = session(&shared);
        ok(&mut s, &[put(x.uuid(), ino)]);
        let mut out = Vec::new();
        s.run_each(&ops, &mut out);
        assert!(
            out.iter().all(|r| r.status == NFS4_OK),
            "{:?}",
            statuses(&out)
        );
        assert_eq!((s.close, s.refused), (close, false));
    }
}

/// A server of a volume with the file "f" of `len` bytes, of which nothing is
/// in memory.
fn cold_volume(len: usize) -> (Shared, Arc<churnfs_object::FaultBucket>, u64) {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    let data: Vec<u8> = (0..len).map(|i| (i / 4096) as u8).collect();
    fs.write(ino, 0, &data).unwrap();
    fs.commit().unwrap();
    sink.wait_gc();
    drop((fs, sink));
    let net = Arc::new(churnfs_object::FaultBucket::new(store));
    let (fs, sink) = churnfs_object::open_volume(net.clone(), "r", test_id("v"), "n1").unwrap();
    sink.wait_gc();
    sink.device().set_cache_segments(0);
    fs.set_node_cache_cap(1);
    (Shared::new_volume(fs, sink), net, ino)
}

fn counter(shared: &Shared, name: &str) -> u64 {
    let text = shared.metrics.render(&shared.connections, &shared.throttle);
    let line = text.lines().find(|l| l.starts_with(name)).expect(name);
    line.split(' ').nth(1).unwrap().parse().unwrap()
}

/// A request that gets nowhere waits under the lock, so that it ends.
#[test]
fn the_last_look_is_under_the_lock() {
    let (shared, net, ino) = cold_volume(5 * 4096);
    let s = session(&shared);
    let slot = shared.slot();
    let counters = || {
        (
            counter(&shared, "churnfs_reads_again_total"),
            counter(&shared, "churnfs_reads_under_lock_total"),
        )
    };
    let read = |fs: &Fs| fs.read(ino, 4 * 4096, 4096).map_err(fs_to_nfs);
    assert_eq!(s.look_times(1, &slot, read), Ok(vec![4; 4096]));
    assert_eq!(counters(), (1, 1));
    // With enough looks nobody waits there.
    slot.fs.read().unwrap().set_node_cache_cap(1);
    assert_eq!(s.look_in(&slot, read), Ok(vec![4; 4096]));
    let (again, under_lock) = counters();
    assert!((3..10).contains(&again) && under_lock == 1, "{again}");
    // An outage ends both the same way.
    net.set_down(true);
    for looks in [0, 1, LOOKS] {
        slot.fs.read().unwrap().set_node_cache_cap(1);
        assert_eq!(s.look_times(looks, &slot, read), Err(NFS4ERR_DELAY));
    }
}

/// The looks of one READ count as one read.
#[test]
fn readahead_grows_over_cold_reads() {
    const LEN: usize = 64 * 1024;
    let (shared, _, ino) = cold_volume(40 * LEN);
    let mut s = session(&shared);
    ok(&mut s, &[put(shared.slot().uuid(), ino)]);
    for i in 0..8 {
        let again = counter(&shared, "churnfs_reads_again_total");
        let r = s.op_read((i * LEN) as u64, LEN as u32);
        assert_eq!(r.status, NFS4_OK);
        assert!(counter(&shared, "churnfs_reads_again_total") > again);
    }
    let slot = shared.slot();
    let fs = slot.fs.read().unwrap();
    assert_eq!(fs.plan_read(ino, 8 * LEN as u64, LEN), 1024 * 1024);
}

/// Changes of one request share a ticket. The log has to have the last of them, and
/// one that it did not get only a commit confirms.
#[test]
fn a_joined_ticket_waits_for_the_last_change() {
    use super::waiting::{Fate, Ticket};
    use crate::local_log::{Durability, Limits, LocalReplies};
    let hour = Duration::from_secs(3600);
    let limits = Limits {
        unsaved: hour,
        slow: hour,
        quiet: hour,
    };
    let local = LocalReplies::new(Durability::Local, limits);
    let log = log_disk::LogDisk::new().log(local.clone());
    local.use_log(churnfs_object::NodeLog::of(log), "");
    let mut shared = Shared::new(placeholder_fs());
    shared.slots.remove(&shared.slot().uuid());
    shared.set_txg_interval_ms(PARKED);
    shared.set_local_replies(local.clone());
    let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (fs, sink) = create_volume(store, "r", test_id("v"), "n1", 1 << 18).unwrap();
    let slot = shared.make_slot(fs, Some(sink));
    let mkdir = |name: &[u8]| {
        let mut fs = slot.fs.write().unwrap();
        fs.mkdir(ROOT_INO, name, 0o755, 0, 0).unwrap();
        (fs.mark_txg_dirty(), fs.last_seq())
    };
    mkdir(b"mark");
    slot.fs.write().unwrap().commit().unwrap();
    assert!(slot.log_confirms());
    let coord = slot.fs.read().unwrap().txg();
    let ticket = |id, log| Ticket {
        slot: Arc::clone(&slot),
        coord: Arc::clone(&coord),
        id,
        log,
        only: true,
        names: true,
        opened: Vec::new(),
        opnum: 0,
        at: 0,
        start: Instant::now(),
    };
    // Of the same txg, and of the next one.
    for (round, later) in [0, 1].into_iter().enumerate() {
        let (id, first) = mkdir(format!("a{round}").as_bytes());
        let (_, second) = mkdir(format!("b{round}").as_bytes());
        assert!(first < second);
        let mut t = ticket(id, first);
        t.join(ticket(id + later, second));
        // All of that was on its way before.
        t.join(ticket(0, None));
        let mut beside = ticket(id, first);
        beside.join(ticket(id + later, None));
        coord.logged(first.unwrap());
        assert_eq!(ticket(id, first).fate(), Fate::Logged);
        assert_eq!((t.fate(), beside.fate()), (Fate::Open, Fate::Open));
        coord.logged(second.unwrap());
        assert_eq!((t.fate(), beside.fate()), (Fate::Logged, Fate::Open));
    }
    slot.fs.write().unwrap().commit().unwrap();
}

/// A request writes to X, which the log confirms, and then to Y, which waits for
/// a commit. That says nothing of X: another node may have it by then.
#[test]
fn the_owner_is_asked_for_what_the_log_confirmed() {
    use crate::local_log::{Durability, Limits, LocalReplies};
    let hour = Duration::from_secs(3600);
    let limits = Limits {
        unsaved: hour,
        slow: hour,
        quiet: hour,
    };
    let local = LocalReplies::new(Durability::Local, limits);
    let log = log_disk::LogDisk::new().log(local.clone());
    local.use_log(churnfs_object::NodeLog::of(log), "");
    let mut shared = Shared::new(placeholder_fs());
    shared.slots.remove(&shared.slot().uuid());
    shared.set_txg_interval_ms(PARKED);
    shared.set_local_replies(local.clone());
    let volume = |name| {
        let store: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = create_volume(store, "r", test_id(name), "n1", 1 << 18).unwrap();
        let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.commit().unwrap();
        let slot = shared.make_slot(fs, Some(sink));
        shared.slots.insert_another(Arc::clone(&slot));
        (slot, ino)
    };
    let ((x, ino), (y, _)) = (volume("x"), volume("y"));
    {
        let mut fs = x.fs.write().unwrap();
        fs.write(ino, 0, b"mark").unwrap();
        fs.commit().unwrap();
    }
    let write = || Op::Write {
        stateid: StateId {
            seqid: 0,
            other: [0; 12],
        },
        offset: 0,
        stable: crate::nfs4::FILE_SYNC4,
        data: b"data".to_vec(),
    };
    let ops = vec![put(x.uuid(), ino), write(), put(y.uuid(), ino), write()];
    let (tx, rx) = mpsc::channel();
    let s = shared.clone();
    let runs = std::thread::spawn(move || {
        let mut s = session(&s);
        let out = s.run(&Compound { tag: b"", ops });
        tx.send((out.len(), s.close)).unwrap();
    });
    let until = |what: &str, done: &dyn Fn() -> bool| {
        let begin = Instant::now();
        while !done() {
            assert!(begin.elapsed() < LIMIT, "{what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    };
    until("X is confirmed", &|| local.confirmed() == [1, 0]);
    until("Y waits", &|| y.fs.read().unwrap().last_seq() == Some(1));
    x.volume().unwrap().set_stale_bound(Some(Duration::ZERO));
    y.fs.write().unwrap().commit().unwrap();
    until("Y is confirmed", &|| local.confirmed() == [1, 1]);
    assert!(rx.recv_timeout(Duration::from_millis(300)).is_err());
    x.volume().unwrap().set_stale_bound(None);
    assert_eq!(rx.recv_timeout(LIMIT), Ok((4, false)));
    runs.join().unwrap();
}

/// A READ or WRITE that waits for the volume keeps its client, and the reply
/// begins a whole lease.
#[test]
fn a_waiting_request_keeps_its_client() {
    let (shared, x, _, ino) = two_volumes();
    let state = &shared.state;
    let (client, confirm) = state.setclientid([1; 8], b"c".to_vec(), 0).unwrap();
    state.confirm(client, confirm, 0).unwrap();
    let file = FileKey::live(x.uuid(), ino);
    let open = state.open(1, client, b"o".to_vec(), file, 3, 0, false);
    let stateid = open.unwrap().stateid;
    let read = Op::Read {
        stateid: stateid.clone(),
        offset: 0,
        count: 4,
    };
    let write = Op::Write {
        stateid,
        offset: 0,
        stable: UNSTABLE4,
        data: b"data".to_vec(),
    };
    for op in [read, write] {
        let mut s = session(&shared);
        ok(&mut s, &[put(x.uuid(), ino)]);
        let lock = x.fs.write().unwrap();
        let ops = [op.clone()];
        let t = std::thread::spawn(move || {
            let mut out = Vec::new();
            s.run_each(&ops, &mut out);
            (out[0].status, s)
        });
        let begin = Instant::now();
        while state.uses_of(client) == 0 {
            assert!(begin.elapsed() < LIMIT, "{op:?} is no use");
            std::thread::sleep(Duration::from_millis(1));
        }
        state.end_lease(client);
        state.reap_expired();
        assert!(state.client_has_state(client), "{op:?}");
        drop(lock);
        let (status, s) = t.join().unwrap();
        assert_eq!(status, NFS4_OK, "{op:?}");
        drop(s);
        assert_eq!(state.uses_of(client), 0);
        state.reap_expired();
        assert!(state.client_has_state(client), "{op:?}");
    }
}
