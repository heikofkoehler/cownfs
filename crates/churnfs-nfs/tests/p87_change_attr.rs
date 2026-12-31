//! The change attribute as a client sees it (item 3.19): it moves with every
//! change, and the change_info4 of an operation on a directory holds the
//! directory's values right before and after that operation, so that a client
//! can keep what it has cached.

#[path = "common/mod.rs"]
mod common;

use std::sync::Barrier;

use churnfs_core::engine::ROOT_INO;
use churnfs_nfs::nfs4::{
    FATTR4_CHANGE, FATTR4_MODE, FATTR4_SIZE, FILE_SYNC4, GUARDED4, NFS4ERR_EXIST, NFS4_OK,
    OPEN4_CREATE, UNCHECKED4, UNSTABLE4,
};
use common::{
    attr_u64, av_u32, av_u64, create_file, establish_client, spawn_concurrent_server, ChangeInfo,
    NfsClient, Ops, Reply,
};

fn change(c: &mut NfsClient, uuid: &[u8; 16], ino: u64) -> u64 {
    attr_u64(
        &c.getattr(uuid, ino, &[FATTR4_CHANGE]).unwrap(),
        FATTR4_CHANGE,
    )
}

/// The inode of `name` in `dir`.
fn lookup(c: &mut NfsClient, uuid: &[u8; 16], dir: u64, name: &[u8]) -> u64 {
    let mut ops = Ops::new();
    ops.putfh(uuid, dir);
    ops.lookup(name);
    ops.getfh();
    match &c.check_ok(b"lookup", ops)[2] {
        Reply::Fh(fh) => fh.inode,
        r => panic!("{r:?}"),
    }
}

fn mkdir(c: &mut NfsClient, uuid: &[u8; 16], name: &[u8]) -> u64 {
    let mut ops = Ops::new();
    ops.putfh(uuid, ROOT_INO);
    ops.create_dir(name, 0o755);
    c.check_ok(b"mkdir", ops);
    lookup(c, uuid, ROOT_INO, name)
}

/// Every operation that changes a directory reports what GETATTR said before
/// and says after it.
#[test]
fn change_info_is_the_change_attribute() {
    let srv = spawn_concurrent_server(4096);
    let uuid = srv.uuid;
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"p87-info");
    let a = mkdir(&mut c, &uuid, b"a");
    let b = mkdir(&mut c, &uuid, b"b");
    create_file(&mut c, &uuid, id, a, b"f", 0o644);
    let f = lookup(&mut c, &uuid, a, b"f");

    // The saved filehandle is `from`, the current one `dir`; `dirs` are the
    // directories that the reply speaks of.
    let mut run = |what: &str, from: u64, dir: u64, dirs: &[u64], op: &dyn Fn(&mut Ops)| {
        let before: Vec<u64> = dirs.iter().map(|&d| change(&mut c, &uuid, d)).collect();
        let mut ops = Ops::new();
        ops.putfh(&uuid, from);
        ops.savefh();
        ops.putfh(&uuid, dir);
        op(&mut ops);
        c.check_ok(what.as_bytes(), ops);
        let got = c.changes.clone();
        let want: Vec<ChangeInfo> = dirs
            .iter()
            .zip(before)
            .map(|(&d, before)| ChangeInfo {
                atomic: true,
                before,
                after: change(&mut c, &uuid, d),
            })
            .collect();
        assert_eq!(got, want, "{what}");
        for info in got {
            assert!(info.after > info.before, "{what}: {info:?}");
        }
    };
    run("mkdir", a, a, &[a], &|ops| ops.create_dir(b"sub", 0o755));
    run("symlink", a, a, &[a], &|ops| ops.create_symlink(b"s", b"t"));
    run("open", a, a, &[a], &|ops| {
        ops.open_create(id, b"o1", 3, b"new", 0o644)
    });
    run("open, size and mode", a, a, &[a], &|ops| {
        let attrs = [(FATTR4_SIZE, av_u64(5000)), (FATTR4_MODE, av_u32(0o444))];
        ops.open(id, b"o2", 3, OPEN4_CREATE, GUARDED4, &attrs, 0, b"new2")
    });
    run("link", f, b, &[b], &|ops| ops.link(b"other"));
    run("rename in one", a, a, &[a, a], &|ops| {
        ops.rename(b"f", b"f2")
    });
    run("rename", a, b, &[a, b], &|ops| ops.rename(b"f2", b"f"));
    run("rename a directory", a, b, &[a, b], &|ops| {
        ops.rename(b"sub", b"sub")
    });
    run("rename over", a, b, &[a, b], &|ops| {
        ops.rename(b"new", b"other")
    });
    run("remove", a, a, &[a], &|ops| ops.remove(b"s"));
    run("remove a directory", b, b, &[b], &|ops| ops.remove(b"sub"));

    // Nothing moves, and the reply says so.
    let before = change(&mut c, &uuid, b);
    let mut ops = Ops::new();
    ops.putfh(&uuid, b);
    ops.savefh();
    ops.rename(b"f", b"f");
    c.check_ok(b"rename onto itself", ops);
    let same = ChangeInfo {
        atomic: true,
        before,
        after: before,
    };
    assert_eq!(c.changes, [same, same]);
    assert_eq!(change(&mut c, &uuid, b), before);
}

/// The size stays and both writes fall into one second: only the change
/// attribute tells another client that its cache is old.
#[test]
fn a_write_of_the_same_size_is_seen() {
    let srv = spawn_concurrent_server(4096);
    let uuid = srv.uuid;
    let mut writer = NfsClient::connect(&srv.addr);
    let mut reader = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut writer, b"p87-write");
    let f = create_file(&mut writer, &uuid, id, ROOT_INO, b"f", 0o644);
    let mut last = 0;
    for i in 0..100u8 {
        let mut ops = Ops::new();
        ops.putfh(&uuid, f);
        ops.write(
            0,
            if i % 10 == 0 { FILE_SYNC4 } else { UNSTABLE4 },
            &[i; 100],
        );
        writer.check_ok(b"write", ops);
        let now = change(&mut reader, &uuid, f);
        assert!(now > last, "write {i}: {now} after {last}");
        last = now;
        assert_eq!(change(&mut reader, &uuid, f), last, "reading moves nothing");
    }
}

/// Linux takes different values in the reply to an OPEN with O_CREAT to mean
/// that this OPEN has made the file.
#[test]
fn open_says_whether_it_made_the_file() {
    let srv = spawn_concurrent_server(4096);
    let uuid = srv.uuid;
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"p87-open");
    let mut n = 0u32;
    let mut open = |op: &dyn Fn(&mut Ops, &[u8])| -> (u32, Vec<ChangeInfo>, u64, u64) {
        n += 1;
        let before = change(&mut c, &uuid, ROOT_INO);
        let mut ops = Ops::new();
        ops.putfh(&uuid, ROOT_INO);
        op(&mut ops, &n.to_le_bytes());
        let (st, _) = c.call(b"open", ops);
        let infos = c.changes.clone();
        (st, infos, before, change(&mut c, &uuid, ROOT_INO))
    };
    let size0 = [(FATTR4_SIZE, av_u64(0))];
    let info = |before, after| ChangeInfo {
        atomic: true,
        before,
        after,
    };

    let (st, infos, b, a) = open(&|ops, o| ops.open_create(id, o, 3, b"f", 0o444));
    assert_eq!((st, infos), (NFS4_OK, vec![info(b, a)]));
    assert_ne!(a, b, "made");
    #[rustfmt::skip]
    let same: [(&str, &dyn Fn(&mut Ops, &[u8])); 3] = [
        ("exists", &|ops, o| ops.open_create(id, o, 3, b"f", 0o644)),
        ("truncated", &|ops, o| ops.open(id, o, 3, OPEN4_CREATE, UNCHECKED4, &size0, 0, b"f")),
        ("without create", &|ops, o| ops.open_nocreate(id, o, 1, b"f")),
    ];
    for (what, op) in same {
        let (st, infos, b, a) = open(op);
        assert_eq!((st, infos), (NFS4_OK, vec![info(b, b)]), "{what}");
        assert_eq!(a, b, "{what}");
    }
    let (st, infos, b, a) =
        open(&|ops, o| ops.open(id, o, 3, OPEN4_CREATE, GUARDED4, &size0, 0, b"f"));
    assert_eq!((st, infos, a), (NFS4ERR_EXIST, vec![], b));

    let (st, infos, b, a) = open(&|ops, o| ops.open_exclusive(id, o, 3, b"x", b"verifier"));
    assert_eq!((st, infos), (NFS4_OK, vec![info(b, a)]));
    assert_ne!(a, b, "made exclusively");
    // The client sends it again if it has not seen the reply.
    let (st, infos, b, a) = open(&|ops, o| ops.open_exclusive(id, o, 3, b"x", b"verifier"));
    assert_eq!((st, infos, a), (NFS4_OK, vec![info(b, b)], b));
    let (st, infos, b, a) = open(&|ops, o| ops.open_exclusive(id, o, 3, b"x", b"another!"));
    assert_eq!((st, infos, a), (NFS4ERR_EXIST, vec![], b));
}

/// With several clients at work in one directory, the pairs of all replies
/// form one chain: no operation comes between the two values of another.
#[test]
fn change_infos_form_one_chain() {
    const CLIENTS: usize = 8;
    const EACH: usize = 40;
    let srv = spawn_concurrent_server(16384);
    let uuid = srv.uuid;
    let mut c = NfsClient::connect(&srv.addr);
    let d = mkdir(&mut c, &uuid, b"d");
    let first = change(&mut c, &uuid, d);
    let start = Barrier::new(CLIENTS);
    let mut infos: Vec<ChangeInfo> = std::thread::scope(|s| {
        let threads: Vec<_> = (0..CLIENTS)
            .map(|t| {
                let (addr, start) = (srv.addr, &start);
                s.spawn(move || {
                    let mut c = NfsClient::connect(&addr);
                    let id = establish_client(&mut c, format!("p87-{t}").as_bytes());
                    let mut infos = Vec::new();
                    start.wait();
                    for i in 0..EACH {
                        let name = format!("{t}-{i}");
                        let mut ops = Ops::new();
                        ops.putfh(&uuid, d);
                        match i % 4 {
                            0 => ops.create_dir(name.as_bytes(), 0o755),
                            1 => ops.open_create(id, name.as_bytes(), 3, name.as_bytes(), 0o644),
                            2 => ops.create_symlink(name.as_bytes(), b"t"),
                            _ => ops.remove(format!("{t}-{}", i - 3).as_bytes()),
                        }
                        c.check_ok(name.as_bytes(), ops);
                        infos.extend(&c.changes);
                    }
                    infos
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    assert_eq!(infos.len(), CLIENTS * EACH);
    infos.sort_by_key(|i| i.before);
    let mut at = first;
    for info in &infos {
        assert!(info.atomic);
        assert_eq!(info.before, at, "a gap before {info:?}");
        assert!(info.after > info.before);
        at = info.after;
    }
    assert_eq!(at, change(&mut c, &uuid, d));
}

/// The list of snapshots is a directory too.
#[test]
fn a_snapshot_changes_the_list_of_snapshots() {
    let srv = spawn_concurrent_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let id = establish_client(&mut c, b"p87-snap");
    let f = create_file(&mut c, &srv.uuid, id, ROOT_INO, b"f", 0o644);
    let get = |c: &mut NfsClient, path: &[&[u8]]| {
        let mut ops = Ops::new();
        ops.putrootfh();
        for name in path {
            ops.lookup(name);
        }
        ops.getattr(&[FATTR4_CHANGE]);
        match c.check_ok(b"getattr", ops).pop() {
            Some(Reply::Attrs(a)) => attr_u64(&a, FATTR4_CHANGE),
            r => panic!("{r:?}"),
        }
    };
    let list: &[&[u8]] = &[b".snapshots"];
    let first = get(&mut c, list);
    assert_eq!(get(&mut c, list), first);
    let slot = srv.shared.slot();
    let snap = slot.fs.write().unwrap().snapshot_create(b"s").unwrap();
    let second = get(&mut c, list);
    assert!(second > first, "{second} after {first}");

    // What is in the snapshot keeps its value.
    let frozen = change(&mut c, &srv.uuid, f);
    let mut ops = Ops::new();
    ops.putfh(&srv.uuid, f);
    ops.write(0, UNSTABLE4, b"new");
    c.check_ok(b"write", ops);
    assert_eq!(get(&mut c, &[b".snapshots", b"s", b"f"]), frozen);
    assert!(change(&mut c, &srv.uuid, f) > frozen);
    assert_eq!(get(&mut c, list), second);

    slot.fs.write().unwrap().snapshot_delete(snap).unwrap();
    assert!(get(&mut c, list) > second);
}
