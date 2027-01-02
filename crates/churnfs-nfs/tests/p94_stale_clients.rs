//! Client IDs and state IDs of an earlier start of the server: they are
//! refused as stale, so that clients reclaim what they held, and none of them
//! equals an ID of this start. A registration that is not confirmed yet does
//! not disturb the confirmed one.

#[path = "common/mod.rs"]
mod common;

use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_nfs::nfs4::*;
use churnfs_nfs::state::{StateLogRecord, StateManager};
use common::{establish_client, free_port, spawn_server, NfsClient, Ops, Reply};
use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

const STALE_STATEID: u32 = 10023;
const CLID_INUSE: u32 = 10017;
const LIMIT: Duration = Duration::from_secs(30);

/// A server process on an image. Dropped, it is killed without a chance to
/// clean up.
struct Server {
    child: Child,
    addr: SocketAddr,
}

impl Server {
    fn start(img: &Path, args: &[&str]) -> Server {
        let addr: SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
            .arg(img)
            .arg(addr.to_string())
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn churnfs-server");
        let server = Server { child, addr };
        let start = Instant::now();
        while std::net::TcpStream::connect(addr).is_err() {
            assert!(start.elapsed() < LIMIT, "the server did not start");
            std::thread::sleep(Duration::from_millis(20));
        }
        server
    }

    fn client(&self) -> NfsClient {
        NfsClient::connect(&self.addr)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// An image with these files, in a directory that goes with it.
struct Image {
    dir: PathBuf,
    img: PathBuf,
    uuid: [u8; 16],
    files: Vec<u64>,
}

impl Image {
    fn new(name: &str, files: &[&str]) -> Image {
        let dir = std::env::temp_dir().join(format!("churnfs-p94-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let img = dir.join("img");
        let mut fs = Fs::format(&img, 8192).unwrap();
        let create = |f: &&str| fs.create(ROOT_INO, f.as_bytes(), 0o666, 0, 0).unwrap();
        let files = files.iter().map(create).collect();
        fs.commit().unwrap();
        let uuid = common::close_image(fs, &img);
        Image {
            dir,
            img,
            uuid,
            files,
        }
    }
}

impl Drop for Image {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

type Sid = [u8; 16];

fn call(c: &mut NfsClient, op: impl FnOnce(&mut Ops)) -> (u32, Reply) {
    let mut ops = Ops::new();
    op(&mut ops);
    let (status, mut res) = c.call(b"p94", ops);
    (status, res.pop().unwrap())
}

fn open(c: &mut NfsClient, id: u64, owner: &str, flags: u32, name: &str) -> Result<Sid, u32> {
    let reply = call(c, |o| {
        o.putrootfh();
        o.open_nocreate(id, owner.as_bytes(), flags, name.as_bytes());
    });
    match reply {
        (NFS4_OK, Reply::Open { stateid }) => Ok(stateid),
        (status, _) => Err(status),
    }
}

/// Opens for reading and writing once the grace period is over.
fn open_after_grace(c: &mut NfsClient, id: u64, name: &str) -> Sid {
    let start = Instant::now();
    loop {
        // A step that failed may come again with its number.
        let (status, reply) = call(c, |o| {
            o.putrootfh();
            o.open_step(
                1,
                id,
                b"after",
                3,
                OPEN4_NOCREATE,
                0,
                &[],
                0,
                name.as_bytes(),
            );
        });
        if let Reply::Open { stateid } = reply {
            return stateid;
        }
        assert_eq!(status, NFS4ERR_GRACE);
        assert!(start.elapsed() < LIMIT, "the grace period does not end");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn close(c: &mut NfsClient, sid: &Sid) -> u32 {
    call(c, |o| o.close(2, sid)).0
}

fn generation(sid: &Sid) -> [u8; 4] {
    sid[8..12].try_into().unwrap()
}

/// The server is killed and starts again with the same options. Another client
/// registers first and must not get the ID of the one that was there.
fn after_a_crash(args: &[&str]) {
    let image = Image::new(&format!("crash{}", args.len()), &["f"]);
    let ino = image.files[0];
    let server = Server::start(&image.img, &[args, &["--grace-period-secs", "0"]].concat());
    let mut x = server.client();
    let old = establish_client(&mut x, b"x");
    let old_open = open(&mut x, old, "o", 3, "f").unwrap();
    let (status, reply) = call(&mut x, |o| {
        o.putfh(&image.uuid, ino);
        o.lock_new(2, old, WRITE_LT, 0, 100, &old_open, b"l");
    });
    let Reply::Lock { stateid: old_lock } = reply else {
        panic!("{status} {reply:?}");
    };
    drop(server);

    let server = Server::start(&image.img, &[args, &["--grace-period-secs", "3"]].concat());
    let mut y = server.client();
    let y_id = establish_client(&mut y, b"y");
    assert_ne!(y_id, old);
    let mut x = server.client();
    let (status, _) = call(&mut x, |o| o.renew(old));
    assert_eq!(status, NFS4ERR_STALE_CLIENTID, "RENEW");
    let status = open(&mut x, old, "o", 3, "f").unwrap_err();
    assert_eq!(status, NFS4ERR_STALE_CLIENTID, "OPEN");
    assert_eq!(close(&mut x, &old_open), STALE_STATEID, "CLOSE");
    let (status, _) = call(&mut x, |o| o.open_downgrade(&old_open, 2, 1, 0));
    assert_eq!(status, STALE_STATEID, "OPEN_DOWNGRADE");
    let (status, _) = call(&mut x, |o| o.locku(WRITE_LT, 1, &old_lock, 0, 100));
    assert_eq!(status, STALE_STATEID, "LOCKU");
    let (status, _) = call(&mut x, |o| {
        o.putfh(&image.uuid, ino);
        o.lock_new(2, old, WRITE_LT, 0, 100, &old_open, b"l");
    });
    assert_eq!(status, STALE_STATEID, "LOCK");
    let (status, _) = call(&mut x, |o| {
        o.putfh(&image.uuid, ino);
        o.lock_more(WRITE_LT, 200, 10, &old_lock);
    });
    assert_eq!(status, STALE_STATEID, "LOCK of an owner with a lock");

    // So it registers again and reclaims what it held.
    let new = establish_client(&mut x, b"x");
    assert!(new != old && new != y_id);
    let (status, reply) = call(&mut x, |o| {
        o.putfh(&image.uuid, ino);
        o.open_reclaim(new, b"o", 3);
    });
    let Reply::Open { stateid: new_open } = reply else {
        panic!("{status} {reply:?}");
    };
    let (status, reply) = call(&mut x, |o| {
        o.putfh(&image.uuid, ino);
        o.lock_new_reclaim(2, new, WRITE_LT, 0, 100, &new_open, b"l", true);
    });
    assert_eq!(status, NFS4_OK, "{reply:?}");
    let y_open = open_after_grace(&mut y, y_id, "f");
    let (status, reply) = call(&mut y, |o| {
        o.putfh(&image.uuid, ino);
        o.lock_new(2, y_id, WRITE_LT, 50, 10, &y_open, b"l");
    });
    assert_eq!(status, NFS4ERR_DENIED);
    let held = matches!(reply, Reply::LockDenied { clientid, .. } if clientid == new);
    assert!(held, "{reply:?}");
}

#[test]
fn clients_reclaim_after_a_crash() {
    after_a_crash(&[]);
}

#[test]
fn clients_reclaim_after_a_crash_with_a_server_id() {
    after_a_crash(&["--server-id", "7"]);
}

/// With --state-wal the IDs of earlier starts stay valid. Those of this one
/// must differ from them, or a CLOSE closes the file of another.
#[test]
fn a_replayed_log_and_new_opens_share_no_id() {
    let names: Vec<String> = (0..9).map(|n| format!("f{n}")).collect();
    let image = Image::new("wal", &names.iter().map(|n| &n[..]).collect::<Vec<_>>());
    let wal = image.dir.join("wal");
    let args = ["--grace-period-secs", "0", "--state-wal"];
    let args = [&args[..], &[wal.to_str().unwrap()]].concat();
    let mut sids: Vec<Sid> = Vec::new();
    let mut ids = HashSet::new();
    for start in 0..3 {
        let server = Server::start(&image.img, &args);
        let mut c = server.client();
        ids.insert(establish_client(&mut c, b"x"));
        let id = *ids.iter().next().unwrap();
        for name in &names[start * 3..][..3] {
            // Nobody else may write.
            sids.push(open(&mut c, id, name, 0x23, name).unwrap());
        }
        // A client that is new registers under an ID of its own.
        let other = establish_client(&mut c, format!("y{start}").as_bytes());
        assert_ne!(other, id);
        if start < 2 {
            continue;
        }
        let mut open_files: Vec<&String> = names.iter().collect();
        for (sid, name) in sids.iter().zip(&names) {
            assert_eq!(close(&mut c, sid), NFS4_OK, "{name}");
            open_files.retain(|n| *n != name);
            for n in &names {
                let want = match open_files.contains(&n) {
                    true => Err(NFS4ERR_SHARE_DENIED),
                    false => Ok(()),
                };
                let got = open(&mut c, other, "probe", 2, n);
                assert_eq!(got.map(drop), want, "{n} after closing {name}");
            }
        }
    }
    assert_eq!(ids.len(), 1, "the client keeps its ID");
    assert_eq!(sids.iter().collect::<HashSet<_>>().len(), 9);
    let generations: HashSet<_> = sids.iter().map(generation).collect();
    assert_eq!(generations.len(), 3);
}

/// Somebody registers under the name of a client and does not confirm: the
/// client keeps its ID, its opens and its locks.
#[test]
fn an_unconfirmed_registration_disturbs_nobody() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let x = establish_client(&mut c, b"x");
    let y = establish_client(&mut c, b"y");
    let ino = common::create_file(&mut c, &srv.uuid, x, ROOT_INO, b"f", 0o666);
    let sid = open(&mut c, x, "o", 3, "f").unwrap();
    let y_sid = open(&mut c, y, "o", 3, "f").unwrap();
    let lock = |c: &mut NfsClient, id, sid: &Sid| {
        call(c, |o| {
            o.putfh(&srv.uuid, ino);
            o.lock_new(2, id, WRITE_LT, 0, 10, sid, b"l");
        })
        .0
    };
    assert_eq!(lock(&mut c, x, &sid), NFS4_OK);

    let (status, reply) = call(&mut c, |o| o.setclientid(&[9; 8], b"x"));
    assert_eq!(status, NFS4_OK, "{reply:?}");
    assert_eq!(lock(&mut c, y, &y_sid), NFS4ERR_DENIED);
    assert_eq!(call(&mut c, |o| o.renew(x)).0, NFS4_OK);
    open(&mut c, x, "o2", 3, "f").unwrap();
    // After the OPEN and the LOCK.
    assert_eq!(call(&mut c, |o| o.close(3, &sid)).0, NFS4_OK);
}

/// A lock owner names its second range with the state ID of the first one. Called
/// stale, that would make the client reclaim everything.
#[test]
fn the_id_of_a_held_lock_is_not_stale() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let x = establish_client(&mut c, b"x");
    let ino = common::create_file(&mut c, &srv.uuid, x, ROOT_INO, b"f", 0o666);
    let sid = open(&mut c, x, "o", 3, "f").unwrap();
    let (_, reply) = call(&mut c, |o| {
        o.putfh(&srv.uuid, ino);
        o.lock_new(2, x, WRITE_LT, 0, 10, &sid, b"l");
    });
    let Reply::Lock { stateid } = reply else {
        panic!("{reply:?}");
    };
    let (status, _) = call(&mut c, |o| {
        o.putfh(&srv.uuid, ino);
        o.lock_more(WRITE_LT, 20, 10, &stateid);
    });
    assert_eq!(status, NFS4_OK);
}

/// The ID of a client with open files belongs to the user who registered it.
#[test]
fn another_user_cannot_take_over_a_client() {
    let srv = spawn_server(4096);
    let mut c = NfsClient::connect(&srv.addr);
    let admin = establish_client(&mut c, b"admin");
    common::create_file(&mut c, &srv.uuid, admin, ROOT_INO, b"f", 0o666);
    c.set_cred(1000, 1000, &[]);
    let x = establish_client(&mut c, b"x");
    let sid = open(&mut c, x, "o", 3, "f").unwrap();
    c.set_cred(1001, 1001, &[]);
    for verifier in [[1; 8], [0xA1; 8]] {
        let (status, _) = call(&mut c, |o| o.setclientid(&verifier, b"x"));
        assert_eq!(status, CLID_INUSE);
    }
    c.set_cred(1000, 1000, &[]);
    assert_eq!(close(&mut c, &sid), NFS4_OK);
    c.set_cred(1001, 1001, &[]);
    assert_ne!(establish_client(&mut c, b"x"), x);
}

/// A standby connects to its primary again after it has learned of clients.
#[test]
fn a_standby_that_connects_again_goes_on() {
    let primary = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = primary.local_addr().unwrap().to_string();
    let standby = Arc::new(StateManager::new());
    let tailed = Arc::clone(&standby);
    std::thread::spawn(move || churnfs_nfs::state_log::tail_forever(&addr, tailed, 1, || {}));
    primary.set_nonblocking(true).unwrap();
    for seq in 1..=3u64 {
        let start = Instant::now();
        let mut conn = loop {
            match primary.accept() {
                Ok((conn, _)) => break conn,
                Err(_) => assert!(start.elapsed() < LIMIT, "no connection {seq}"),
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        conn.set_nonblocking(false).unwrap();
        let mut hello = [0; 13];
        conn.read_exact(&mut hello).unwrap();
        assert_eq!(&hello[..5], b"CWTL\x06");
        assert_eq!(hello[5..], seq.to_be_bytes());
        let record = StateLogRecord::ClientConfirmed {
            clientid: seq,
            verifier: [1; 8],
            name: seq.to_be_bytes().to_vec(),
        }
        .encode();
        let mut out = b"\x01CWTL\x06\0\0\0".to_vec();
        out.extend(seq.to_be_bytes());
        out.extend((record.len() as u32).to_be_bytes());
        out.extend(record);
        conn.write_all(&out).unwrap();
    }
    let start = Instant::now();
    while standby.client_count() < 3 {
        assert!(start.elapsed() < LIMIT, "{}", standby.client_count());
        std::thread::sleep(Duration::from_millis(10));
    }
}
