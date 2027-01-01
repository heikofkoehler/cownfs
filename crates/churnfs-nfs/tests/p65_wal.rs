//! Step 6: persistent state WAL.
//!
//! With --state-wal, mutations are fsynced to a WAL. On restart, the
//! server replays the WAL instead of forcing clients through reclaim:
//! the client's pre-restart clientid and open stateid remain valid.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::{Fs, ROOT_INO};
use common::{establish_client, free_port, NfsClient, Ops, Reply};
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
        fs.uuid()
    };

    let port = free_port();

    // Start server with WAL.
    let mut server: Child = Command::new(server_bin())
        .arg(&img)
        .arg(format!("127.0.0.1:{port}"))
        .arg("--state-wal")
        .arg(&wal)
        .arg("--grace-period-secs")
        .arg("0")
        .arg("--server-id")
        .arg("77")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn server");
    wait_ready(port);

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
    let mut server2: Child = Command::new(server_bin())
        .arg(&img)
        .arg(format!("127.0.0.1:{port}"))
        .arg("--state-wal")
        .arg(&wal)
        .arg("--grace-period-secs")
        .arg("0")
        .arg("--server-id")
        .arg("77")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn server2");
    wait_ready(port);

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

/// A file of another version ends the server before it opens the volume, and
/// stays as it is: the build that wrote it can still use it.
#[test]
fn wal_of_another_version_stops_the_start() {
    let dir = std::env::temp_dir();
    let pid = std::process::id();
    let img = dir.join(format!("churnfs-wal-old-{pid}.img"));
    let wal = dir.join(format!("churnfs-wal-old-{pid}.wal"));
    let _ = std::fs::remove_file(&img);
    Fs::format(&img, 8192).expect("format");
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
        "error: state WAL {}: open state of version 1, this build reads 3: \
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
