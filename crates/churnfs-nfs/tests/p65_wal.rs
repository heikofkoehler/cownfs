//! Step 6: persistent state WAL.
//!
//! With --state-wal, mutations are fsynced to a WAL. On restart, the
//! server replays the WAL instead of forcing clients through reclaim:
//! the client's pre-restart clientid and open stateid remain valid.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::{OPEN4_CREATE, UNCHECKED4, WRITE_LT};
use common::{establish_client, free_port, NfsClient, Ops, Reply};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn server_bin() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_BIN_EXE_churnfs-server"))
}

fn wait_ready(port: u16) {
    let addr = format!("127.0.0.1:{port}");
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        if std::net::TcpStream::connect(&addr).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("server did not start on {addr}");
}

fn start(img: &Path, port: u16, wal: &Path) -> Child {
    let child = Command::new(server_bin())
        .arg(img)
        .arg(format!("127.0.0.1:{port}"))
        .arg("--state-wal")
        .arg(wal)
        .arg("--grace-period-secs")
        .arg("0")
        .arg("--server-id")
        .arg("77")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn server");
    wait_ready(port);
    child
}

fn kill9(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
    std::thread::sleep(Duration::from_millis(300));
}

#[test]
fn wal_replay_restores_state() {
    let dir = std::env::temp_dir();
    let pid = std::process::id();
    let img = dir.join(format!("churnfs-wal-{pid}.img"));
    let wal = dir.join(format!("churnfs-wal-{pid}.wal"));
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(&wal);

    let uuid = {
        let mut fs = Fs::format(&img, 8192).expect("format");
        fs.commit().expect("commit");
        common::close_image(fs, &img)
    };

    let port = free_port();

    // Start server with WAL.
    let mut server = start(&img, port, &wal);

    // Establish client, create and open a file.
    let open = |c: &mut NfsClient, clientid| {
        let mut ops = Ops::new();
        ops.putrootfh();
        ops.open_step(2, clientid, b"owner", 3, 0, 0, &[], 0, b"w.txt");
        match &c.check_ok(b"open", ops)[1] {
            Reply::Open { stateid } => *stateid,
            r => panic!("open failed: {r:?}"),
        }
    };
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let (clientid, stateid, ino) = {
        let mut c = NfsClient::connect(&addr);
        let clientid = establish_client(&mut c, b"wal-client");
        let ino = common::create_file(&mut c, &uuid, clientid, ROOT_INO, b"w.txt", 0o644);
        let stateid = open(&mut c, clientid);
        (clientid, stateid, ino)
    };

    // Kill -9 (no clean shutdown; WAL must have it all).
    kill9(&mut server);
    assert!(wal.exists(), "WAL file should exist");

    // Restart with the same WAL.
    let mut server2 = start(&img, port, &wal);

    // The pre-restart clientid should map to the same client (SETCLIENTID
    // with same name/verifier returns the same id, no reclaim needed).
    // More importantly: the old open stateid should still be valid —
    // use it for a CLOSE. If the WAL replay failed, this would be
    // STALE_STATEID.
    {
        let mut c = NfsClient::connect(&addr);
        // Re-establish with same verifier/name -> same clientid.
        let cid2 = establish_client(&mut c, b"wal-client");
        assert_eq!(cid2, clientid, "clientid should survive WAL replay");
        // The client did not get the reply to its last OPEN.
        assert_eq!(open(&mut c, clientid), stateid, "a repeated OPEN");
        // Use the old stateid: close the open.
        let mut ops = Ops::new();
        ops.putfh(&uuid, ino);
        ops.close(3, &stateid);
        let res = c.call(b"close", ops).1;
        match &res[1] {
            Reply::Ok => {}
            r => panic!("close with replayed stateid failed: {r:?}"),
        }
    }

    let _ = server2.kill();
    let _ = server2.wait();
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(&wal);
}

/// The part of a state ID that counts.
fn number(stateid: &[u8; 16]) -> u32 {
    u32::from_be_bytes(stateid[..4].try_into().unwrap())
}

/// After a restart an owner has locked just what it had: of two ranges one and
/// a half, and nothing of a file that it unlocked as a whole or closed. It goes
/// on with the state IDs of its locks.
#[test]
fn locked_ranges_survive_a_restart() {
    let dir = std::env::temp_dir();
    let pid = std::process::id();
    let img = dir.join(format!("churnfs-wal-locks-{pid}.img"));
    let wal = dir.join(format!("churnfs-wal-locks-{pid}.wal"));
    let _ = std::fs::remove_file(&wal);
    let uuid = common::close_image(Fs::format(&img, 8192).expect("format"), &img);
    let port = free_port();
    let mut server = start(&img, port, &wal);
    let addr = format!("127.0.0.1:{port}").parse().unwrap();

    let mut c = NfsClient::connect(&addr);
    let [a, b] = [&b"a"[..], b"b"].map(|name| establish_client(&mut c, name));
    let open = |c: &mut NfsClient, n, id, name: &[u8]| {
        let mut ops = Ops::new();
        ops.putrootfh();
        let create = (OPEN4_CREATE, UNCHECKED4);
        ops.open_step(n, id, b"o", 3, create.0, create.1, &[], 0, name);
        ops.getfh();
        match &c.check_ok(b"open", ops)[1..] {
            [Reply::Open { stateid }, Reply::Fh(fh)] => (*stateid, fh.inode),
            r => panic!("{r:?}"),
        }
    };
    // Each file has its own lock owner.
    let lock = |c: &mut NfsClient, n, id, (open, ino): &([u8; 16], u64), offset, length| {
        let mut ops = Ops::new();
        ops.putfh(&uuid, *ino);
        ops.lock_new(n, id, WRITE_LT, offset, length, open, &ino.to_be_bytes());
        c.call(b"lock", ops).1.pop().unwrap()
    };
    let unlock = |c: &mut NfsClient, n, reply: Reply, offset, length| {
        let Reply::Lock { stateid } = reply else {
            panic!("{reply:?}")
        };
        let mut ops = Ops::new();
        ops.locku(WRITE_LT, n, &stateid, offset, length);
        match c.check_ok(b"locku", ops)[0] {
            Reply::Lock { stateid } => stateid,
            ref r => panic!("{r:?}"),
        }
    };
    let whole = open(&mut c, 1, a, b"whole");
    let parts = open(&mut c, 2, a, b"parts");
    let locked = lock(&mut c, 3, a, &whole, 0, 10);
    let in_whole = unlock(&mut c, 1, locked, 0, u64::MAX);
    lock(&mut c, 4, a, &parts, 0, 10);
    let locked = lock(&mut c, 5, a, &parts, 20, 10);
    let in_parts = unlock(&mut c, 1, locked, 25, 100);
    let closed = open(&mut c, 6, a, b"closed");
    lock(&mut c, 7, a, &closed, 0, 10);
    let mut ops = Ops::new();
    ops.close(8, &closed.0);
    c.check_ok(b"close", ops);

    for restarted in [false, true] {
        if restarted {
            drop(c);
            kill9(&mut server);
            server = start(&img, port, &wal);
            c = NfsClient::connect(&addr);
        }
        // Of another client with the same opens. What it gets, it gives back.
        let mut n = if restarted { 100 } else { 0 };
        let [whole, parts, closed] = [&b"whole"[..], b"parts", b"closed"].map(|name| {
            n += 1;
            open(&mut c, n, b, name)
        });
        for (file, offset, length, free) in [
            (&whole, 0, 10, true),
            (&closed, 0, 10, true),
            (&parts, 0, 1, false),
            (&parts, 9, 1, false),
            (&parts, 10, 10, true),
            (&parts, 24, 1, false),
            (&parts, 25, u64::MAX, true),
        ] {
            n += 1;
            let got = lock(&mut c, n, b, file, offset, length);
            let what = format!("{offset} {length}, restarted: {restarted}, {got:?}");
            assert_eq!(matches!(got, Reply::Lock { .. }), free, "{what}");
            if free {
                unlock(&mut c, 1, got, offset, length);
            }
        }
    }
    for ((_, ino), stateid) in [(&whole, &in_whole), (&parts, &in_parts)] {
        let mut ops = Ops::new();
        ops.putfh(&uuid, *ino);
        ops.lock_owned(2, WRITE_LT, 50, 10, stateid, false);
        let Reply::Lock { stateid: next } = c.check_ok(b"lock", ops)[1] else {
            panic!("no lock")
        };
        assert_eq!(number(&next), number(stateid) + 1);
    }
    drop(c);
    kill9(&mut server);
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(&wal);
}

/// A file of another version ends the server before it opens the volume, and
/// stays as it is: the build that wrote it can still use it.
#[test]
fn wal_of_another_version_stops_the_start() {
    let dir = std::env::temp_dir();
    let pid = std::process::id();
    let img = dir.join(format!("churnfs-wal-old-{pid}.img"));
    let wal = dir.join(format!("churnfs-wal-old-{pid}.wal"));
    let _ = std::fs::remove_file(&img);
    common::close_image(Fs::format(&img, 8192).expect("format"), &img);
    let volume = std::fs::read(&img).unwrap();
    let mut old = b"CWAL\x01\0\0\0\x4d\0\0\0\x01".to_vec();
    old.resize(40, 0);
    std::fs::write(&wal, &old).unwrap();

    let out = Command::new(server_bin())
        .arg(&img)
        .arg(format!("127.0.0.1:{}", free_port()))
        .arg("--state-wal")
        .arg(&wal)
        .output()
        .expect("run server");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    let want = format!(
        "error: state WAL {}: open state of version 1, this build reads 5: \
         delete the file or start the build that wrote it",
        wal.display()
    );
    assert!(err.contains(&want), "{err}");
    assert!(!err.contains("panicked"), "{err}");
    assert_eq!(std::fs::read(&wal).unwrap(), old);
    assert!(std::fs::read(&img).unwrap() == volume, "volume was changed");
    let _ = std::fs::remove_file(&img);
    let _ = std::fs::remove_file(&wal);
}
