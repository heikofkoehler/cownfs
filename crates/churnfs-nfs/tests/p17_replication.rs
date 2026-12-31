//! Phase 1c: end-to-end replication test.
//!
//! Primary -> replica via churnfs-replicate send/receive. Verifies that
//! incremental replication advances the replica to the primary's state.

#[path = "common/port.rs"]
mod port;

use port::free_port;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};

use churnfs_core::engine::Fs;

fn test_dir(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("churnfs-repl-test-{}-{}", name, std::process::id()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_churnfs-replicate"))
}

fn start_receiver(image: &PathBuf, port: u16) -> Child {
    let child = Command::new(bin())
        .args([
            "receive",
            image.to_str().unwrap(),
            &format!("127.0.0.1:{port}"),
        ])
        .spawn()
        .expect("spawn receive");
    // Give the receiver time to bind. macOS is slower than Linux;
    // 200ms raced on macOS (connection refused). 1s is safe.
    std::thread::sleep(Duration::from_millis(1000));
    child
}

fn run_sender(primary: &PathBuf, port: u16, state: &PathBuf) {
    let out = Command::new(bin())
        .args([
            "send",
            primary.to_str().unwrap(),
            &format!("127.0.0.1:{port}"),
            "--state",
            state.to_str().unwrap(),
        ])
        .output()
        .expect("run send");
    assert!(
        out.status.success(),
        "send failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn wait_for_exit(mut child: Child) {
    let start = std::time::Instant::now();
    loop {
        match child.try_wait().unwrap() {
            Some(status) => {
                assert!(status.success(), "receiver exited with {status}");
                return;
            }
            None => {
                if start.elapsed() > Duration::from_secs(10) {
                    child.kill().ok();
                    panic!("receiver did not exit in time");
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

#[test]
fn replicate_incremental() {
    let dir = test_dir("incr");
    let primary = dir.join("primary.img");
    let replica = dir.join("replica.img");
    let state = dir.join("repl.state");

    // Build primary with some data.
    let mut fs = Fs::format(&primary, 512).unwrap();
    let ino1 = fs.create(1, b"a.txt", 0o644, 1000, 1000).unwrap();
    fs.write(ino1, 0, b"hello replica").unwrap();
    fs.commit().unwrap();
    drop(fs);

    // Replica starts as a copy.
    std::fs::copy(&primary, &replica).unwrap();

    // Round 1: full send (no state file yet).
    let port = free_port();
    let rx = start_receiver(&replica, port);

    run_sender(&primary, port, &state);
    wait_for_exit(rx);

    // Verify replica has the data.
    let fs2 = Fs::open(&replica).unwrap();
    let (ino, _) = fs2.lookup(1, b"a.txt").unwrap().unwrap();
    assert_eq!(fs2.read(ino, 0, 99).unwrap(), b"hello replica");
    drop(fs2);

    // More changes on primary.
    let mut fs = Fs::open(&primary).unwrap();
    let ino2 = fs.create(1, b"b.txt", 0o644, 1000, 1000).unwrap();
    fs.write(ino2, 0, b"second file with more content").unwrap();
    fs.write(ino1, 0, b"modified content").unwrap();
    fs.commit().unwrap();
    drop(fs);

    // Round 2: incremental send.
    let port = free_port();
    let rx = start_receiver(&replica, port);

    run_sender(&primary, port, &state);
    wait_for_exit(rx);

    // Verify replica caught up.
    let fs2 = Fs::open(&replica).unwrap();
    let (ino, _) = fs2.lookup(1, b"a.txt").unwrap().unwrap();
    assert_eq!(fs2.read(ino, 0, 99).unwrap(), b"modified content");
    let (ino, _) = fs2.lookup(1, b"b.txt").unwrap().unwrap();
    assert_eq!(
        fs2.read(ino, 0, 99).unwrap(),
        b"second file with more content"
    );
    // Generations must match.
    let fsp = Fs::open(&primary).unwrap();
    assert_eq!(fs2.generation(), fsp.generation());
    drop(fs2);
    drop(fsp);

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn replicate_empty_diff_is_noop() {
    let dir = test_dir("noop");
    let primary = dir.join("primary.img");
    let replica = dir.join("replica.img");
    let state = dir.join("repl.state");

    let mut fs = Fs::format(&primary, 256).unwrap();
    fs.commit().unwrap();
    drop(fs);
    std::fs::copy(&primary, &replica).unwrap();

    // Full send.
    let port = free_port();
    let rx = start_receiver(&replica, port);

    run_sender(&primary, port, &state);
    wait_for_exit(rx);

    // Incremental with no changes — should send ~0 data blocks.
    let port = free_port();
    let rx = start_receiver(&replica, port);

    run_sender(&primary, port, &state);
    wait_for_exit(rx);

    // Replica still opens cleanly at the same generation.
    let fsp = Fs::open(&primary).unwrap();
    let fsr = Fs::open(&replica).unwrap();
    assert_eq!(fsp.generation(), fsr.generation());

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn replicate_drive_writes_status() {
    let dir = test_dir("drive");
    let primary = dir.join("primary.img");
    let replica = dir.join("replica.img");
    let state = dir.join("repl.state");

    let mut fs = Fs::format(&primary, 256).unwrap();
    fs.commit().unwrap();
    drop(fs);
    std::fs::copy(&primary, &replica).unwrap();

    // Receiver only accepts one connection; drive with interval 1 and let
    // it fail after the first successful replication.
    let port = free_port();
    let rx = start_receiver(&replica, port);

    let mut drive = Command::new(bin())
        .args([
            "drive",
            primary.to_str().unwrap(),
            &format!("127.0.0.1:{port}"),
            "--state",
            state.to_str().unwrap(),
            "--interval",
            "1",
        ])
        .spawn()
        .expect("spawn drive");
    // First replication succeeds, receiver exits; subsequent attempts fail.
    wait_for_exit(rx);
    std::thread::sleep(Duration::from_secs(3));
    drive.kill().ok();
    drive.wait().ok();

    // Status file must exist with valid JSON showing the failure.
    let status_path = {
        let mut p = state.clone();
        p.set_extension("status");
        p
    };
    let data = std::fs::read_to_string(&status_path).expect("status file exists");
    assert!(
        data.contains("\"consecutive_failures\""),
        "has failure count"
    );
    assert!(data.contains("\"lag_seconds\""), "has lag metric");
    assert!(data.contains("\"generations_behind\""), "has behind metric");
    // At least one success happened before the receiver went away.
    assert!(
        data.contains("\"last_success_unix\": 0") == false,
        "should have one success: {data}"
    );

    // The `status` subcommand reads it back.
    let out = Command::new(bin())
        .args([
            "status",
            primary.to_str().unwrap(),
            "--state",
            state.to_str().unwrap(),
        ])
        .output()
        .expect("run status");
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("consecutive_failures"));

    std::fs::remove_dir_all(&dir).ok();
}

/// A finished receiver or sender: whether it succeeded, and its messages.
fn result(out: Output) -> (bool, String) {
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn receiver(image: &Path, addr: &str) -> Child {
    Command::new(bin())
        .args(["receive", image.to_str().unwrap(), addr])
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap()
}

/// The results of the sender and of the receiver.
fn transfer(primary: &Path, state: &Path, replica: &Path) -> ((bool, String), (bool, String)) {
    let addr = format!("127.0.0.1:{}", free_port());
    let rx = receiver(replica, &addr);
    let end = Instant::now() + Duration::from_secs(20);
    let tx = loop {
        let tx = Command::new(bin())
            .args(["send", primary.to_str().unwrap(), &addr])
            .args(["--state", state.to_str().unwrap()])
            .output()
            .unwrap();
        let tx = result(tx);
        // The receiver may not listen yet.
        if !tx.1.contains("connect:") || Instant::now() > end {
            break tx;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    (tx, result(rx.wait_with_output().unwrap()))
}

/// Sends `bytes` after the greeting; the receiver's result.
fn send_raw(replica: &Path, bytes: &[u8]) -> (bool, String) {
    let addr = format!("127.0.0.1:{}", free_port());
    let rx = receiver(replica, &addr);
    let end = Instant::now() + Duration::from_secs(20);
    let mut s = loop {
        match TcpStream::connect(&addr) {
            Ok(s) => break s,
            Err(e) => assert!(Instant::now() < end, "{e}"),
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    s.write_all(&0x434F_5752u32.to_be_bytes()).unwrap();
    s.write_all(&1u32.to_be_bytes()).unwrap();
    s.write_all(bytes).unwrap();
    s.shutdown(std::net::Shutdown::Write).unwrap();
    let _ = s.read_to_end(&mut Vec::new());
    result(rx.wait_with_output().unwrap())
}

/// The first message, with tree roots that nobody looks at.
fn begin(tag: u8, uuid: &[u8; 16], blocks: u64) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend([0; 4 * 12 + 8]);
    m.extend(uuid);
    m.extend(blocks.to_be_bytes());
    m
}

fn block(id: u64, fill: u8) -> Vec<u8> {
    let mut m = vec![2];
    m.extend(id.to_be_bytes());
    m.extend([fill; 4096]);
    m
}

fn write_file(image: &Path, name: &[u8]) {
    let mut fs = Fs::open(image).unwrap();
    let ino = fs.create(1, name, 0o644, 0, 0).unwrap();
    fs.write(ino, 0, name).unwrap();
    fs.commit().unwrap();
}

fn assert_equal(primary: &Path, replica: &Path, names: &[&[u8]]) {
    let (p, r) = (Fs::open(primary).unwrap(), Fs::open(replica).unwrap());
    assert_eq!((r.uuid(), r.generation()), (p.uuid(), p.generation()));
    r.check().unwrap();
    for name in names {
        let (ino, _) = r.lookup(1, name).unwrap().unwrap();
        assert_eq!(r.read(ino, 0, 99).unwrap(), *name);
    }
}

#[test]
fn receive_overwrites_no_other_file() {
    let dir = test_dir("other-file");
    let (primary, photos) = (dir.join("primary.img"), dir.join("photos.tar"));
    drop(Fs::format(&primary, 512).unwrap());
    write_file(&primary, b"a");
    let content = vec![0x5A; 512 * 4096];
    std::fs::write(&photos, &content).unwrap();
    let ((sent, _), (received, _)) = {
        // One attempt is enough here.
        let addr = format!("127.0.0.1:{}", free_port());
        let rx = receiver(&photos, &addr);
        std::thread::sleep(Duration::from_millis(1000));
        let tx = Command::new(bin())
            .args(["send", primary.to_str().unwrap(), &addr])
            .output()
            .unwrap();
        (result(tx), result(rx.wait_with_output().unwrap()))
    };
    assert!(std::fs::read(&photos).unwrap() == content, "overwritten");
    assert!(!sent && !received);
    // It does not even wait for a sender.
    let mut rx = receiver(&photos, &format!("127.0.0.1:{}", free_port()));
    let end = Instant::now() + Duration::from_secs(10);
    while rx.try_wait().unwrap().is_none() {
        if Instant::now() > end {
            rx.kill().unwrap();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let (ok, err) = result(rx.wait_with_output().unwrap());
    assert!(!ok && err.contains("not a churnfs image"), "{err}");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn receive_refuses_what_does_not_fit() {
    let dir = test_dir("misfit");
    let replica = dir.join("replica.img");
    let uuid = Fs::format(&replica, 512).unwrap().uuid();
    let before = std::fs::read(&replica).unwrap();
    let (full, changes) = (begin(6, &[9; 16], 512), begin(1, &uuid, 512));
    let cases = [
        ("before the first", block(100, 1)),
        ("before the first", [&[3][..], &[0; 8]].concat()),
        ("another image", begin(1, &[9; 16], 512)),
        ("block count", begin(6, &[9; 16], 513)),
        ("unknown message", [&full[..], &full].concat()),
        ("unknown message", [&changes[..], &full].concat()),
        ("past the end", [&full[..], &block(512, 1)].concat()),
        ("past the end", [&changes[..], &block(u64::MAX, 1)].concat()),
    ];
    for (i, (what, message)) in cases.iter().enumerate() {
        let (ok, err) = send_raw(&replica, message);
        assert!(!ok && err.contains(what), "case {i}: {err}");
        assert!(
            std::fs::read(&replica).unwrap() == before,
            "case {i}: {err}"
        );
    }
    // The beginning is accepted.
    let (ok, err) = send_raw(&replica, &changes);
    assert!(!ok && err.contains("unexpected EOF"), "{err}");
    std::fs::remove_dir_all(&dir).ok();
}

/// The way of the README, then a replica that was replaced by a new image.
#[test]
fn a_replaced_replica_needs_a_full_transfer() {
    let dir = test_dir("replaced");
    let (primary, replica) = (dir.join("primary.img"), dir.join("replica.img"));
    let state = dir.join("primary.img.repl");
    drop(Fs::format(&primary, 1024).unwrap());
    drop(Fs::format(&replica, 1024).unwrap());
    write_file(&primary, b"a");
    let (tx, rx) = transfer(&primary, &state, &replica);
    assert!(tx.0 && rx.0, "{tx:?} {rx:?}");
    assert!(tx.1.contains("full send"), "{tx:?}");
    assert_equal(&primary, &replica, &[b"a"]);
    write_file(&primary, b"b");
    let (tx, rx) = transfer(&primary, &state, &replica);
    assert!(tx.0 && rx.0, "{tx:?} {rx:?}");
    assert!(tx.1.contains("incremental send"), "{tx:?}");
    assert_equal(&primary, &replica, &[b"a", b"b"]);

    std::fs::remove_file(&replica).unwrap();
    drop(Fs::format(&replica, 1024).unwrap());
    let before = std::fs::read(&replica).unwrap();
    write_file(&primary, b"c");
    let (tx, rx) = transfer(&primary, &state, &replica);
    assert!(!tx.0 && !rx.0, "{tx:?} {rx:?}");
    // Both sides say what to do.
    for err in [&tx.1, &rx.1] {
        assert!(err.contains(".repl on the primary"), "{err}");
    }
    assert!(std::fs::read(&replica).unwrap() == before);

    std::fs::remove_file(&state).unwrap();
    let (tx, rx) = transfer(&primary, &state, &replica);
    assert!(tx.0 && rx.0, "{tx:?} {rx:?}");
    assert_equal(&primary, &replica, &[b"a", b"b", b"c"]);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_broken_off_full_transfer_can_be_repeated() {
    let dir = test_dir("repeat");
    let (primary, replica) = (dir.join("primary.img"), dir.join("replica.img"));
    let uuid = Fs::format(&primary, 1024).unwrap().uuid();
    drop(Fs::format(&replica, 1024).unwrap());
    write_file(&primary, b"a");
    // Garbage over the trees and the bitmap, and then the line breaks.
    let mut message = begin(6, &uuid, 1024);
    for id in 2..40 {
        message.extend(block(id, 0xEE));
    }
    let (ok, err) = send_raw(&replica, &message);
    assert!(!ok && err.contains("unexpected EOF"), "{err}");
    let (tx, rx) = transfer(&primary, &dir.join("state"), &replica);
    assert!(tx.0 && rx.0, "{tx:?} {rx:?}");
    assert_equal(&primary, &replica, &[b"a"]);
    std::fs::remove_dir_all(&dir).ok();
}
