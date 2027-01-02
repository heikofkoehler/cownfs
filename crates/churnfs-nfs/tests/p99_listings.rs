//! A client that lists a directory page by page finds each entry that stays,
//! once, whatever comes and goes between two pages, and whoever answers: the
//! cookie is the place of an entry, which it keeps.

#[path = "common/mod.rs"]
mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::FATTR4_FILEID;
use churnfs_nfs::server::Shared;
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, open_volume, MemObjectStore};
use common::{spawn_server_on, spawn_server_with, NfsClient, Ops, Reply, TestServer};

/// Some entries for each page.
const SMALL: u32 = 1000;

/// The names of the page after `cookie` with their cookies, and whether it is
/// the last one.
fn page(c: &mut NfsClient, dir: impl Fn(&mut Ops), cookie: u64) -> (Vec<(Vec<u8>, u64)>, bool) {
    let mut ops = Ops::new();
    dir(&mut ops);
    ops.readdir(cookie, SMALL, &[FATTR4_FILEID]);
    match c.check_ok(b"page", ops).pop() {
        Some(Reply::Dir { entries, eof }) => {
            let page = entries.into_iter().map(|e| (e.name, e.cookie));
            (page.collect(), eof)
        }
        r => panic!("{r:?}"),
    }
}

fn name(i: usize) -> Vec<u8> {
    // Every seventh takes more than one record.
    let len = if i.is_multiple_of(7) { 120 } else { 0 };
    format!("f{i:05}{}", "-".repeat(len)).into_bytes()
}

fn fill(fs: &mut Fs, files: usize) -> u64 {
    let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
    for i in 0..files {
        fs.create(d, &name(i), 0o644, 0, 0).unwrap();
    }
    fs.commit().unwrap();
    d
}

/// A node with a volume in memory, where a change is stored at once.
fn node(files: usize) -> (TestServer, Arc<MemObjectStore>, u64) {
    let store = Arc::new(MemObjectStore::new());
    let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n1", 1 << 18).unwrap();
    let d = fill(&mut fs, files);
    let uuid = fs.uuid();
    let srv = common::spawn_shared(Shared::new_volume(fs, sink), uuid);
    (srv, store, d)
}

fn image(tag: &str) -> std::path::PathBuf {
    let img = std::env::temp_dir().join(format!("churnfs-p99-{}-{tag}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    img
}

/// What `rm -r` does.
#[test]
fn what_is_removed_hides_nothing() {
    const FILES: usize = 3000;
    let (srv, _store, d) = node(FILES);
    let uuid = srv.uuid;
    let mut c = NfsClient::connect(&srv.addr);
    let (mut cookie, mut removed, mut pages) = (0, 0, 0);
    loop {
        let (names, eof) = page(&mut c, |ops| ops.putfh(&uuid, d), cookie);
        pages += 1;
        for (name, at) in names {
            let mut ops = Ops::new();
            ops.putfh(&uuid, d);
            ops.remove(&name);
            c.check_ok(b"remove", ops);
            removed += 1;
            cookie = at;
        }
        if eof {
            break;
        }
    }
    assert!(pages > 100, "{pages} pages");
    assert_eq!(removed, FILES);
    let mut ops = Ops::new();
    ops.putfh(&uuid, ROOT_INO);
    ops.remove(b"d");
    c.check_ok(b"rmdir", ops);
    drop(c);
}

#[test]
fn what_is_new_shows_nothing_twice() {
    const FILES: usize = 1000;
    let (srv, _store, d) = node(FILES);
    let uuid = srv.uuid;
    let mut c = NfsClient::connect(&srv.addr);
    let (mut cookie, mut seen, mut new) = (0, BTreeSet::new(), 0);
    loop {
        let (names, eof) = page(&mut c, |ops| ops.putfh(&uuid, d), cookie);
        for (name, at) in names {
            assert!(at > cookie.max(2) && at < i64::MAX as u64, "cookie {at}");
            cookie = at;
            let text = String::from_utf8_lossy(&name).into_owned();
            assert!(seen.insert(name), "{text} twice");
        }
        if eof {
            break;
        }
        // Before the others by name, and behind them.
        for first in ["a", "x"] {
            let mut ops = Ops::new();
            ops.putfh(&uuid, d);
            ops.create_dir(format!("{first}{new:05}").as_bytes(), 0o755);
            c.check_ok(b"mkdir", ops);
        }
        new += 1;
    }
    assert!(new > 30);
    assert!((0..FILES).all(|i| seen.contains(&name(i))));
    drop(c);
}

/// The first half comes from one server, the second one from another. Between
/// them, all that was listed is removed.
fn go_on(first: TestServer, d: u64, files: usize, next: impl FnOnce() -> TestServer) {
    let uuid = first.uuid;
    let mut seen = BTreeSet::new();
    let mut cookie = 0;
    let mut c = NfsClient::connect(&first.addr);
    while seen.len() < files / 2 {
        let (names, eof) = page(&mut c, |ops| ops.putfh(&uuid, d), cookie);
        assert!(!eof);
        cookie = names.last().unwrap().1;
        seen.extend(names.into_iter().map(|e| e.0));
    }
    for name in &seen {
        let mut ops = Ops::new();
        ops.putfh(&uuid, d);
        ops.remove(name);
        c.check_ok(b"remove", ops);
    }
    drop(c);
    first.shared.slot().fs.write().unwrap().commit().unwrap();
    drop(first);
    let srv = next();
    let mut c = NfsClient::connect(&srv.addr);
    loop {
        let (names, eof) = page(&mut c, |ops| ops.putfh(&uuid, d), cookie);
        for (name, at) in names {
            assert!(seen.insert(name), "twice");
            cookie = at;
        }
        if eof {
            break;
        }
    }
    assert_eq!(seen.len(), files);
}

#[test]
fn a_listing_goes_on_after_a_restart() {
    let img = image("restart");
    let mut fs = common::format_image(&img, 1 << 14);
    let d = fill(&mut fs, 500);
    go_on(spawn_server_with(fs), d, 500, || spawn_server_on(&img));
    std::fs::remove_file(&img).unwrap();
}

#[test]
fn a_listing_goes_on_at_another_node() {
    let (n1, store, d) = node(500);
    let uuid = n1.uuid;
    go_on(n1, d, 500, || {
        let (fs, sink) = open_volume(store, "r", test_id("v"), "n2").unwrap();
        common::spawn_shared(Shared::new_volume(fs, sink), uuid)
    });
}

/// The list of snapshots too.
#[test]
fn a_deleted_snapshot_hides_no_other() {
    let img = image("snap");
    let mut fs = common::format_image(&img, 1 << 14);
    let snaps: Vec<_> = (0..60)
        .map(|i| fs.snapshot_create(format!("s{i:02}").as_bytes()).unwrap())
        .collect();
    fs.commit().unwrap();
    let srv = spawn_server_with(fs);
    let uuid = srv.uuid;
    let list = |ops: &mut Ops| {
        ops.putfh(&uuid, ROOT_INO);
        ops.lookup(b".snapshots");
    };
    let mut c = NfsClient::connect(&srv.addr);
    let (mut cookie, mut seen) = (0, Vec::new());
    loop {
        let (names, eof) = page(&mut c, list, cookie);
        for (name, at) in names {
            assert!(at > cookie.max(2), "cookie {at}");
            seen.push(name);
            cookie = at;
        }
        if eof {
            break;
        }
        // One that was listed.
        let slot = srv.shared.slot();
        let mut fs = slot.fs.write().unwrap();
        fs.snapshot_delete(snaps[seen.len() - 1]).unwrap();
    }
    let all: Vec<_> = (0..60).map(|i| format!("s{i:02}").into_bytes()).collect();
    assert_eq!(seen, all);
    drop(c);
    drop(srv);
    std::fs::remove_file(&img).unwrap();
}
