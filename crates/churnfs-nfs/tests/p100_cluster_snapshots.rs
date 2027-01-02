//! P100: snapshots of a volume in a cluster, by a call on the admin port of any
//! node (item V3.4).
//!
//! Each test sends calls like a tool would, to one node or another, while
//! commits are held, nodes die or volumes move. What an answer says is compared
//! with what is in the store. The cluster is in common/nodes.rs; here every node
//! of it gets an admin port.

#[path = "common/mod.rs"]
mod common;
#[path = "common/nodes.rs"]
mod nodes;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use churnfs_core::engine::{FsError, MadeBy, NewFork, SnapEntry, SnapOrigin, ROOT_INO};
use churnfs_nfs::admin_client::post;
use churnfs_nfs::nfs4::{FILE_SYNC4, UNSTABLE4};
use churnfs_nfs::server::serve_metrics_until;
use churnfs_object::keys::test_id;
use churnfs_object::open_volume_read_only;
use common::{create_file, establish_client, free_port, NfsClient, Ops, Reply};
use nodes::{content, Fate, Ledger, Rig, RigOptions, Spoil, BLOCK, ROOT};

const TOKEN: &str = "the-token-of-the-test";

/// Nothing takes this long unless it hangs.
const LIMIT: Duration = Duration::from_secs(120);

type Map = Arc<Mutex<BTreeMap<String, u16>>>;

/// An admin port for every node.
struct Ports {
    /// Where the others find the port of a node.
    at: Map,
    /// The nodes that calls were passed on to, in order.
    asked: Arc<Mutex<Vec<String>>>,
    /// The next nodes to ask instead of the right ones.
    wrong: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl Ports {
    fn open(rig: &Rig) -> Ports {
        Ports::with(rig, |_| TOKEN)
    }

    fn with(rig: &Rig, token: impl Fn(&str) -> &'static str) -> Ports {
        let mut ports = Ports {
            at: Arc::default(),
            asked: Arc::default(),
            wrong: Arc::default(),
            stop: Arc::default(),
            threads: Vec::new(),
        };
        for name in rig.alive() {
            let mut shared = rig.node(&name).shared.clone();
            shared.admin_token = Some(token(&name).into());
            let (at, asked, wrong) = (
                Arc::clone(&ports.at),
                Arc::clone(&ports.asked),
                Arc::clone(&ports.wrong),
            );
            shared.admin_at = Some(Arc::new(move |addr: &str| {
                let node = addr.strip_prefix("addr-").expect("an address of the rig");
                let node = wrong.lock().unwrap().pop().unwrap_or(node.to_string());
                asked.lock().unwrap().push(node.clone());
                format!("127.0.0.1:{}", at.lock().unwrap()[&node])
            }));
            let (port, stop) = (free_port(), Arc::clone(&ports.stop));
            ports.at.lock().unwrap().insert(name, port);
            ports.threads.push(std::thread::spawn(move || {
                serve_metrics_until(&format!("127.0.0.1:{port}"), &shared, &stop).unwrap();
            }));
            let begin = Instant::now();
            while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
                assert!(begin.elapsed() < LIMIT, "no admin port");
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        ports
    }

    fn of(&self, node: &str) -> String {
        format!("127.0.0.1:{}", self.at.lock().unwrap()[node])
    }

    /// Nothing listens there any more, for those who ask from now on.
    fn close(&self, node: &str) {
        self.at.lock().unwrap().insert(node.into(), free_port());
    }

    /// One call to `node`.
    fn ask(&self, node: &str, call: &str) -> (u16, String) {
        ask(&self.of(node), call)
    }

    /// The same as from another node.
    fn pass_on(&self, node: &str, call: &str) -> (u16, String) {
        let end = Instant::now() + LIMIT;
        let path = format!("/snapshot/{call}");
        post(&self.of(node), &path, Some(TOKEN), true, end).expect("an answer")
    }

    /// A call that is sent again until it is done or refused.
    fn settle(&self, node: &str, call: &str) -> (u16, String) {
        let begin = Instant::now();
        loop {
            match self.ask(node, call) {
                (503, why) => assert!(begin.elapsed() < LIMIT, "{call}: {why}"),
                answer => return answer,
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// The same, and it must be done.
    #[track_caller]
    fn done(&self, node: &str, call: &str) -> String {
        let (status, text) = self.settle(node, call);
        assert_eq!(status, 200, "{call}: {text}");
        text
    }
}

impl Drop for Ports {
    fn drop(&mut self) {
        self.stop.store(true, SeqCst);
        for t in self.threads.drain(..) {
            // A panic of the test must not hang here.
            if !std::thread::panicking() {
                t.join().unwrap();
            }
        }
    }
}

fn ask(addr: &str, call: &str) -> (u16, String) {
    let end = Instant::now() + LIMIT;
    let path = format!("/snapshot/{call}");
    post(addr, &path, Some(TOKEN), false, end).expect("an answer")
}

/// The call that makes snapshot `name` of the volume `a`, with its own ID.
fn create(name: &str) -> String {
    static IDS: AtomicUsize = AtomicUsize::new(1);
    let id = IDS.fetch_add(1, SeqCst);
    format!("create?volume=a&name={name}&id={id:032x}")
}

/// Number and `new` of the answer to a create.
#[track_caller]
fn made(text: &str) -> (u64, bool) {
    let lines: Vec<&str> = text.lines().collect();
    let [id, new] = lines[..] else {
        panic!("{text}");
    };
    let id = id.strip_prefix("snapshot ").unwrap().parse().unwrap();
    (id, new == "new 1")
}

/// The snapshots of `vol` in the store.
fn in_store(rig: &Rig, vol: &str) -> Vec<SnapEntry> {
    let store = Arc::clone(&rig.store) as _;
    let (fs, _) = open_volume_read_only(store, ROOT, test_id(vol), None).unwrap();
    fs.check().unwrap();
    fs.snapshot_page(0, 1000).unwrap()
}

fn names(list: &[SnapEntry]) -> Vec<&str> {
    list.iter()
        .map(|e| std::str::from_utf8(&e.name).unwrap())
        .collect()
}

/// A file with one block, which a client overwrites.
struct File {
    c: NfsClient,
    uuid: [u8; 16],
    ino: u64,
}

impl File {
    fn new(rig: &Rig, vol: usize) -> File {
        let (mut c, uuid) = (rig.connect(vol), rig.vols[vol].uuid);
        let id = establish_client(&mut c, b"file");
        let ino = create_file(&mut c, &uuid, id, ROOT_INO, b"f", 0o644);
        File { c, uuid, ino }
    }

    /// Returns once the write is confirmed.
    fn write(&mut self, seed: u64) {
        self.write_as(FILE_SYNC4, seed);
    }

    fn write_as(&mut self, stable: u32, seed: u64) {
        let mut ops = Ops::new();
        ops.putfh(&self.uuid, self.ino);
        ops.write(0, stable, &content("f", 0, seed));
        self.c.check_ok(b"write", ops);
    }
}

/// What a client finds as `f` in `.snapshots/<name>`.
fn read_in(c: &mut NfsClient, uuid: &[u8; 16], name: &[u8]) -> Result<Vec<u8>, u32> {
    let mut ops = Ops::new();
    ops.putfh(uuid, ROOT_INO);
    for part in [b".snapshots".as_slice(), name, b"f"] {
        ops.lookup(part);
    }
    ops.read(0, BLOCK as u32);
    match c.call(b"read", ops) {
        (0, mut replies) => match replies.pop() {
            Some(Reply::Read { data, .. }) => Ok(data),
            r => panic!("{r:?}"),
        },
        (status, _) => Err(status),
    }
}

/// A node that does not own `va`.
fn another(rig: &Rig) -> String {
    let owner = rig.owner("va");
    rig.alive().into_iter().find(|n| *n != owner).unwrap()
}

/// 1 volume, and the other nodes are free.
fn small() -> RigOptions {
    RigOptions {
        volumes: 1,
        nodes: 3,
        controller: 3,
        ..RigOptions::default()
    }
}

/// Every node makes one, while others write. Each holds what was confirmed
/// before the call, and nothing that was sent after the answer.
#[test]
fn any_node_makes_a_snapshot() {
    let rig = Rig::new(RigOptions::default());
    let ports = Ports::open(&rig);
    let load = rig.write_all(1);
    let mut file = File::new(&rig, 0);
    let uuid = rig.vols[0].uuid;
    let by_uuid = churnfs_object::VolumeId(uuid).to_string();
    let mut last = 0;
    for (i, node) in rig.alive().iter().enumerate() {
        let (i, name) = (i as u64, format!("of-{node}"));
        file.write(i);
        let call = create(&name);
        let call = match i % 2 {
            0 => call,
            _ => call.replace("volume=a", &format!("volume={by_uuid}")),
        };
        let (id, new) = made(&ports.done(node, &call));
        assert!(new && id > last, "{id} after {last}");
        last = id;
        // At once, and not after the next commit.
        assert!(names(&in_store(&rig, "va")).contains(&name.as_str()));
        file.write(100 + i);
        // The same call again changes nothing, wherever it arrives.
        for node in rig.alive() {
            assert_eq!(made(&ports.done(&node, &call)), (id, false));
        }
    }
    let mut c = rig.connect(0);
    for (i, node) in rig.alive().iter().enumerate() {
        let data = read_in(&mut c, &uuid, format!("of-{node}").as_bytes());
        assert!(data == Ok(content("f", 0, i as u64)), "{node}");
    }
    // Each node that is no owner passed its calls on, and nobody else did.
    assert!(ports
        .asked
        .lock()
        .unwrap()
        .iter()
        .all(|n| *n == rig.owner("va")));
    let list = in_store(&rig, "va");
    assert_eq!(list.len(), 4);
    assert!(list
        .iter()
        .all(|e| e.origin.by == MadeBy::Admin && e.origin.made > 0));
    for vol in ["vb", "vc"] {
        assert!(in_store(&rig, vol).is_empty());
    }
    load.goes_on(&rig, &[0, 1, 2]);
    drop(ports);
    Ledger::check(&[load.stop()], rig);
}

/// No answer before the commit, which a crash could still take back.
#[test]
fn an_answer_waits_for_the_store() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (owner, other) = (rig.owner("va"), another(&rig));
    let id = made(&ports.done(&other, &create("first"))).0;
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        for call in [create("x"), format!("delete?volume=a&snapshot={id}")] {
            done.store(false, SeqCst);
            rig.line(&owner).hold(&rig.manifests("va"));
            let (ports, other, done) = (&ports, &other, &done);
            let call = s.spawn(move || {
                let answer = ports.ask(other, &call);
                done.store(true, SeqCst);
                answer
            });
            rig.until("the commit is sent", |r| r.line(&owner).is_held());
            let before = in_store(&rig, "va").len();
            std::thread::sleep(Duration::from_millis(500));
            assert!(!done.load(SeqCst), "an answer without a commit");
            rig.line(&owner).let_go(Fate::Lost);
            let (status, text) = call.join().unwrap();
            assert_eq!(status, 200, "{text}");
            assert_ne!(in_store(&rig, "va").len(), before, "{text}");
        }
    });
}

/// A client writes all the time, so there is always something to commit. What is
/// said about a snapshot that is stored does not wait for that.
#[test]
fn a_writer_holds_up_no_answer() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (owner, other) = (rig.owner("va"), another(&rig));
    let mut file = File::new(&rig, 0);
    let (stop, writes) = (AtomicBool::new(false), AtomicUsize::new(0));
    std::thread::scope(|s| {
        // Ends the writer also if the test fails.
        struct Stop<'a>(&'a AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(true, SeqCst);
            }
        }
        let _stop = Stop(&stop);
        s.spawn(|| {
            while !stop.load(SeqCst) {
                let n = writes.fetch_add(1, SeqCst);
                file.write_as(UNSTABLE4, n as u64);
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        let call = create("x");
        let id = made(&ports.done(&other, &call)).0;
        let gone = made(&ports.done(&other, &create("gone"))).0;
        let gone = format!("delete?volume=a&snapshot={gone}");
        assert_eq!(ports.done(&other, &gone), "deleted 1\n");

        // A commit with nothing but writes, and there are more after it.
        rig.line(&owner).hold(&rig.manifests("va"));
        rig.until("a commit is sent", |r| r.line(&owner).is_held());
        let before = writes.load(SeqCst);
        rig.until("writes go on", |_| writes.load(SeqCst) > before + 2);
        for node in [&owner, &other] {
            for (call, status, want) in [
                (&call, 200, format!("snapshot {id}\nnew 0\n")),
                (&gone, 200, "deleted 0\n".into()),
                (&"list?volume=a".into(), 200, format!("{id}\tx\tadmin\t")),
                (&create("x"), 409, "there is another".into()),
            ] {
                let (found, text) = ports.ask(node, call);
                assert_eq!(found, status, "{call}: {text}");
                assert!(text.starts_with(&want), "{call}: {text}");
            }
        }
        assert!(rig.line(&owner).is_held());
        rig.line(&owner).let_go(Fate::Lost);
        ports.done(&other, &create("y"));
    });
    assert_eq!(names(&in_store(&rig, "va")), ["x", "y"]);
}

/// The owner dies while its commit is under way. The same call to another node
/// finds the snapshot, or makes it: there is one in the end.
fn the_owner_dies(fate: Fate) {
    let mut rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (owner, epoch) = rig.owners()["va"].clone();
    let other = another(&rig);
    ports.done(&other, &create("first"));

    let call = create("x");
    rig.line(&owner).hold(&rig.manifests("va"));
    std::thread::scope(|s| {
        let sent = s.spawn(|| ports.ask(&owner, &call));
        rig.until("the commit is sent", |r| r.line(&owner).is_held());
        rig.kill(&[&owner]);
        ports.close(&owner);
        rig.line(&owner).let_go(fate);
        // Nobody knows.
        let (status, text) = sent.join().unwrap();
        assert_eq!(status, 503, "{text}");
    });
    let (id, new) = made(&ports.done(&other, &call));
    assert_eq!(new, fate == Fate::Lost);
    rig.until_taken("va", epoch);
    let list = in_store(&rig, "va");
    assert_eq!(names(&list), ["first", "x"]);
    assert_eq!(list[1].id, id);
    assert_eq!(made(&ports.done(&other, &call)), (id, false));
}

#[test]
fn the_owner_dies_after_the_commit() {
    the_owner_dies(Fate::Stored);
}

#[test]
fn the_owner_dies_before_the_commit() {
    the_owner_dies(Fate::Lost);
}

/// The same for a deletion. Then a new snapshot has the name of the old one: a
/// late copy of the call does not touch it.
fn the_owner_dies_deleting(fate: Fate) {
    let mut rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (owner, epoch) = rig.owners()["va"].clone();
    let other = another(&rig);
    let old = made(&ports.done(&other, &create("x"))).0;
    let call = format!("delete?volume=a&snapshot={old}");

    rig.line(&owner).hold(&rig.manifests("va"));
    std::thread::scope(|s| {
        let sent = s.spawn(|| ports.ask(&owner, &call));
        rig.until("the commit is sent", |r| r.line(&owner).is_held());
        rig.kill(&[&owner]);
        ports.close(&owner);
        rig.line(&owner).let_go(fate);
        assert_eq!(sent.join().unwrap().0, 503);
    });
    let want = match fate {
        Fate::Stored => "deleted 0\n",
        Fate::Lost => "deleted 1\n",
    };
    assert_eq!(ports.done(&other, &call), want);
    rig.until_taken("va", epoch);
    assert!(in_store(&rig, "va").is_empty());

    let (new, _) = made(&ports.done(&other, &create("x")));
    assert!(new > old);
    assert_eq!(ports.done(&other, &call), "deleted 0\n");
    assert_eq!(in_store(&rig, "va")[0].id, new);
    let never = format!("delete?volume=a&snapshot={}", new + 1000);
    assert_eq!(ports.settle(&other, &never).0, 404);
}

#[test]
fn the_owner_dies_after_a_deletion() {
    the_owner_dies_deleting(Fate::Stored);
}

#[test]
fn the_owner_dies_before_a_deletion() {
    the_owner_dies_deleting(Fate::Lost);
}

/// The store takes no manifest, and the owner lives. The call ends with 503;
/// the same one tells later what became of it.
#[test]
fn a_call_during_an_outage() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (other, call) = (another(&rig), create("x"));
    // Learns who the owner is.
    ports.done(&other, "list?volume=a");
    rig.spoiled.add(&rig.manifests("va"), Spoil::Error);
    let (status, text) = ports.ask(&other, &call);
    assert_eq!(status, 503, "{text}");
    assert!(text.contains("send the same call again"), "{text}");
    assert_eq!(ports.ask(&other, "list?volume=a").0, 503, "not stored");
    rig.spoiled.clear();
    let (id, new) = made(&ports.done(&other, &call));
    assert!(!new);
    let list = in_store(&rig, "va");
    assert_eq!((list.len(), list[0].id), (1, id));
}

/// A node that was replaced knows an old state. It must not answer from it, also
/// where there is nothing to commit.
#[test]
fn a_replaced_node_says_nothing() {
    let mut rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (owner, epoch) = rig.owners()["va"].clone();
    let other = another(&rig);
    let again = create("x");
    let id = made(&ports.done(&owner, &again)).0;
    let gone = made(&ports.done(&owner, &create("gone"))).0;
    let gone = format!("delete?volume=a&snapshot={gone}");
    assert_eq!(ports.done(&owner, &gone), "deleted 1\n");
    let calls = [again, gone, "list?volume=a".into(), create("late")];

    rig.cut(&owner);
    rig.until_taken("va", epoch);
    let delete = format!("delete?volume=a&snapshot={id}");
    assert_eq!(ports.done(&other, &delete), "deleted 1\n");
    for call in &calls {
        let (status, text) = ports.pass_on(&owner, call);
        assert!([421, 503].contains(&status), "{call}: {status} {text}");
    }
    assert!(in_store(&rig, "va").is_empty());
}

/// While a move begins, or the lease has run out, the volume is still there but
/// may belong to another node. No call changes it or tells anything about it.
#[test]
fn a_closed_gate_lets_no_call_in() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let owner = rig.owner("va");
    let again = create("x");
    ports.done(&owner, &again);
    let gone = made(&ports.done(&owner, &create("gone"))).0;
    let gone = format!("delete?volume=a&snapshot={gone}");
    ports.done(&owner, &gone);
    let calls = [again, gone, "list?volume=a".into(), create("late")];
    let slot = rig.node(&owner).shared.slots.all().remove(0);
    slot.close_gate();
    for call in &calls {
        let (status, text) = ports.pass_on(&owner, call);
        assert_eq!(status, 503, "{call}: {text}");
    }
    assert_eq!(slot.fs.read().unwrap().snapshot_list().unwrap().len(), 1);
    slot.open_gate();
    for call in &calls {
        let (status, text) = ports.pass_on(&owner, call);
        assert_eq!(status, 200, "{call}: {text}");
    }
    assert_eq!(names(&in_store(&rig, "va")), ["x", "late"]);
}

/// Snapshots while the volume moves from node to node.
#[test]
fn calls_while_the_volume_moves() {
    let rig = Rig::new(RigOptions {
        nodes: 5,
        controller: 5,
        ..small()
    });
    let ports = Ports::open(&rig);
    let (stop, count) = (AtomicBool::new(false), AtomicUsize::new(0));
    let confirmed = std::thread::scope(|s| {
        let calls = s.spawn(|| {
            let mut confirmed = Vec::new();
            while !stop.load(SeqCst) {
                let i = confirmed.len();
                let node = format!("n{}", i % 5 + 1);
                let id = made(&ports.done(&node, &create(&format!("s{i}")))).0;
                confirmed.push((id, format!("s{i}")));
                count.store(i + 1, SeqCst);
            }
            confirmed
        });
        let goes_on = |rig: &Rig| {
            let before = count.load(SeqCst);
            rig.until("calls go on", |_| count.load(SeqCst) >= before + 3);
        };
        for _ in 0..2 {
            goes_on(&rig);
            let (_, epoch) = rig.owners()["va"].clone();
            let to = rig.spares().into_iter().find(|n| {
                // One that had the volume has ended.
                n != "n5" && rig.node(n).acquired("va").is_none()
            });
            let to = to.unwrap();
            rig.node("n5").agent.request_move("a", &to).unwrap();
            rig.until_taken("va", epoch);
            assert_eq!(rig.owner("va"), to);
        }
        goes_on(&rig);
        stop.store(true, SeqCst);
        calls.join().unwrap()
    });
    let list = in_store(&rig, "va");
    let found: Vec<(u64, String)> = (list.iter().zip(names(&list)))
        .map(|(e, n)| (e.id, n.to_string()))
        .collect();
    assert_eq!(found, confirmed);
}

/// The node that is asked remembers a wrong owner, or one whose port is closed.
/// It looks again. And a call that was passed on once stays where it is.
#[test]
fn a_wrong_owner_is_asked_first() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let owner = rig.owner("va");
    let mut free = rig.alive();
    free.retain(|n| *n != owner);
    let (other, third) = (&free[0], &free[1]);
    for closed in [false, true] {
        ports.asked.lock().unwrap().clear();
        ports.wrong.lock().unwrap().push(third.clone());
        if closed {
            ports.close(third);
        }
        // One call, and not one that the caller repeats.
        let (status, text) = ports.ask(other, &create(&format!("x{closed}")));
        assert_eq!(status, 200, "{text}");
        assert!(made(&text).1);
        let asked = ports.asked.lock().unwrap().clone();
        assert_eq!(asked, [third.clone(), owner.clone()]);
    }
    ports.asked.lock().unwrap().clear();
    assert_eq!(ports.pass_on(other, &create("y")).0, 421);
    assert!(ports.asked.lock().unwrap().is_empty());
    assert_eq!(names(&in_store(&rig, "va")), ["xfalse", "xtrue"]);
}

#[test]
fn what_is_refused() {
    let mut rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (owner, other) = (rig.owner("va"), another(&rig));
    let id = made(&ports.done(&other, &create("x"))).0;
    let end = || Instant::now() + LIMIT;
    for token in [None, Some("wrong")] {
        for node in [&owner, &other] {
            let path = format!("/snapshot/{}", create("y"));
            let r = post(&ports.of(node), &path, token, false, end()).unwrap();
            assert_eq!(r.0, 401, "{}", r.1);
        }
    }
    let slot = rig.node(&owner).shared.slots.all().remove(0);
    let fork = NewFork {
        name: b"fork",
        uuid: [1; 16],
        ..Default::default()
    };
    slot.fs.write().unwrap().fork_add(id, &fork).unwrap();
    for node in [&owner, &other] {
        let uuid = churnfs_object::VolumeId([7; 16]);
        for (call, status, text) in [
            (create("x"), 409, "another snapshot"),
            (format!("delete?volume=a&snapshot={id}"), 409, "has forks"),
            (
                format!("delete?volume=a&snapshot={}", id + 1000),
                404,
                "never",
            ),
            ("list?volume=zz".into(), 404, "no volume zz"),
            (format!("list?volume={uuid}"), 404, "no volume"),
            ("list".into(), 400, "volume is missing"),
            (create("daily-1"), 400, "schedule"),
            (create("x%2fy"), 400, "name"),
            (create("y") + "&expiry=5", 400, "unknown parameter expiry"),
            ("rename?volume=a".into(), 404, "create, delete or list"),
        ] {
            let (found, why) = ports.settle(node, &call);
            assert_eq!(found, status, "{call}: {why}");
            assert!(why.contains(text), "{call}: {why}");
        }
    }
    assert_eq!(names(&in_store(&rig, "va")), ["x"]);
    drop(slot);

    // Nobody is left who could take the volume over.
    let last = rig.alive().into_iter().find(|n| *n != owner && *n != other);
    rig.kill(&[&owner, last.as_deref().unwrap()]);
    rig.kill(&[&other]);
    ports.close(&owner);
    let (status, text) = ports.ask(&other, "list?volume=a");
    assert_eq!(status, 503, "{text}");
}

/// What a wrong setup says.
#[test]
fn nodes_with_different_tokens_or_no_port() {
    let rig = Rig::new(small());
    let owner = rig.owner("va");
    let at_owner = owner.clone();
    let ports = Ports::with(&rig, move |n| match n == at_owner {
        true => "its-own-token",
        false => TOKEN,
    });
    let other = another(&rig);
    let (status, text) = ports.ask(&other, "list?volume=a");
    assert_eq!(status, 503);
    assert!(text.contains("refused the token"), "{text}");
    assert!(text.contains(&ports.of(&owner)), "{text}");
    ports.close(&owner);
    let (status, text) = ports.ask(&other, "list?volume=a");
    assert_eq!(status, 503);
    for part in [&ports.of(&owner), "--admin-addr", "--admin-token-file"] {
        assert!(text.contains(part), "{text}");
    }
}

/// A name may hold anything but a slash and a zero, and arrives as it was sent.
#[test]
fn names_with_strange_characters() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let other = another(&rig);
    let mut file = File::new(&rig, 0);
    file.write(1);
    let all = [
        "a b&c=d?e#f",
        "100%",
        "+1",
        "gr\u{fc}n \u{1f600}",
        "tab\there\n",
    ];
    for name in all {
        let coded = churnfs_nfs::admin_client::encode(name.as_bytes());
        ports.done(&other, &create(&coded));
    }
    let list = ports.done(&other, "list?volume=a");
    let mut c = rig.connect(0);
    assert_eq!(list.lines().count(), all.len());
    for (line, name) in list.lines().zip(all) {
        let fields: Vec<&str> = line.split('\t').collect();
        assert_eq!(fields.len(), 7, "{line}");
        let plain = churnfs_nfs::admin_client::decode(fields[1]).unwrap();
        assert_eq!(plain, name.as_bytes());
        assert_eq!((fields[2], fields[6]), ("admin", "0"));
        let data = read_in(&mut c, &rig.vols[0].uuid, name.as_bytes());
        assert!(data == Ok(content("f", 0, 1)), "{name}: {:?}", data.err());
    }
    // In pages.
    let (mut after, mut pages) = ("0".to_string(), String::new());
    loop {
        let page = ports.done(&other, &format!("list?volume=a&limit=2&after={after}"));
        let (lines, more) = match page.split_once("more ") {
            Some((lines, more)) => (lines, Some(more.trim().to_string())),
            None => (page.as_str(), None),
        };
        pages += lines;
        match more {
            Some(last) => after = last,
            None => break,
        }
    }
    assert_eq!(pages, list);
}

/// Calls that wait do not fill the port: one too many is refused, and the
/// others that an operator needs are answered.
#[test]
fn too_many_calls_at_once() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let owner = rig.owner("va");
    let get = |path: &str| {
        let mut s = std::net::TcpStream::connect(ports.of(&owner)).unwrap();
        s.set_read_timeout(Some(LIMIT)).unwrap();
        write!(s, "GET {path} HTTP/1.1\r\n\r\n").unwrap();
        let mut text = String::new();
        s.read_to_string(&mut text).unwrap();
        text
    };
    rig.line(&owner).hold(&rig.manifests("va"));
    let answers = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for i in 0..33 {
            let (ports, owner, answers) = (&ports, &owner, &answers);
            s.spawn(move || {
                let answer = ports.ask(owner, &create(&format!("s{i}")));
                answers.lock().unwrap().push(answer);
            });
        }
        rig.until("one is refused", |_| !answers.lock().unwrap().is_empty());
        for path in ["/healthz", "/metrics"] {
            assert!(get(path).starts_with("HTTP/1.1 200"), "{path}");
        }
        let (status, text) = answers.lock().unwrap()[0].clone();
        assert!(status == 503 && text.contains("32 such calls"), "{text}");
        assert_eq!(answers.lock().unwrap().len(), 1);
        rig.until("the commit is sent", |r| r.line(&owner).is_held());
        rig.line(&owner).let_go(Fate::Lost);
    });
    let answers = answers.into_inner().unwrap();
    assert!(answers[1..].iter().all(|a| a.0 == 200), "{answers:?}");
    assert_eq!(in_store(&rig, "va").len(), 32);
}

/// Numbers for snapshots are handed out by commits. A call that finds none left
/// waits for one.
#[test]
fn more_snapshots_than_numbers() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (owner, other) = (rig.owner("va"), another(&rig));
    let slot = rig.node(&owner).shared.slots.all().remove(0);
    rig.line(&owner).hold(&rig.manifests("va"));
    let mut n = 0;
    loop {
        let name = format!("before-{n}");
        let r = (slot.fs.write().unwrap()).snapshot_make(name.as_bytes(), &SnapOrigin::default());
        match r {
            Ok(_) => n += 1,
            Err(FsError::Later(_)) => break,
            Err(e) => panic!("{e}"),
        }
        assert!(n < 1000, "numbers without end");
    }
    drop(slot);
    std::thread::scope(|s| {
        let call = s.spawn(|| ports.ask(&other, &create("x")));
        rig.until("the commit is sent", |r| r.line(&owner).is_held());
        rig.line(&owner).let_go(Fate::Lost);
        let (status, text) = call.join().unwrap();
        assert_eq!(status, 200, "{text}");
    });
    let list = in_store(&rig, "va");
    assert_eq!(list.len(), n + 1);
    assert_eq!(list[n].name, b"x");
}

/// One call needs one commit, however much is in the volume.
#[test]
fn a_call_costs_one_commit() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let (owner, other) = (rig.owner("va"), another(&rig));
    let mut costs = Vec::new();
    for files in [0, 2000] {
        let slot = rig.node(&owner).shared.slots.all().remove(0);
        for i in 0..files {
            let mut fs = slot.fs.write().unwrap();
            let name = format!("file-{i}");
            let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
            fs.write(ino, 0, name.as_bytes()).unwrap();
        }
        // Everything before it is committed, and nothing follows.
        let quiet = || rig.stored("va").len();
        ports.done(&other, "list?volume=a");
        let mut before = quiet();
        rig.until("no more commits", |_| {
            std::thread::sleep(Duration::from_millis(500));
            let was = std::mem::replace(&mut before, quiet());
            was == before
        });
        ports.done(&other, &create(&format!("with-{files}")));
        costs.push(quiet() - before);
    }
    assert!(costs.iter().all(|c| *c <= 2), "{costs:?}");
    assert_eq!(costs[0], costs[1]);
}

/// Passes connections on to `to`. Of the first one the answer is lost.
fn bad_line(to: String) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let mut s = s.unwrap();
            let (mut request, mut buf) = (Vec::new(), [0; 4096]);
            while !request.ends_with(b"\r\n\r\n") {
                let n = s.read(&mut buf).unwrap();
                request.extend_from_slice(&buf[..n]);
            }
            let mut there = std::net::TcpStream::connect(&to).unwrap();
            there.write_all(&request).unwrap();
            let mut answer = Vec::new();
            there.read_to_end(&mut answer).unwrap();
            if seen.fetch_add(1, SeqCst) > 0 {
                s.write_all(&answer).unwrap();
            }
        }
    });
    (addr, count)
}

/// The tool sends a call again whose answer was lost, and there is one snapshot.
#[test]
fn the_tool_repeats_a_call() {
    let rig = Rig::new(small());
    let ports = Ports::open(&rig);
    let dir = std::env::temp_dir().join(format!("churnfs-p100-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let token = dir.join("token");
    std::fs::write(&token, TOKEN).unwrap();
    let run = |at: &str, what: &str, more: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_churnfs-snapshot"))
            .args([what, "--admin", at, "--token-file"])
            .arg(&token)
            .args(more)
            .output()
            .unwrap();
        let text = |b: Vec<u8>| String::from_utf8(b).unwrap();
        (out.status.success(), text(out.stdout), text(out.stderr))
    };
    let (owner, other) = (ports.of(&rig.owner("va")), ports.of(&another(&rig)));
    let (bad, calls) = bad_line(other.clone());

    let (ok, out, err) = run(&bad, "create", &["a", "my snapshot"]);
    assert!(ok, "{err}");
    assert_eq!(calls.load(SeqCst), 2, "{err}");
    let list = in_store(&rig, "va");
    assert_eq!(names(&list), ["my snapshot"]);
    let id = list[0].id.to_string();
    assert_eq!(
        out,
        format!("Snapshot 'my snapshot' created with id {id}\n")
    );
    // The ID was told, and another process finds the snapshot with it.
    let call = err.lines().find_map(|l| l.strip_prefix("--id ")).unwrap();
    let (ok, again, _) = run(&owner, "create", &["--id", call, "a", "my snapshot"]);
    assert!(ok);
    assert_eq!(again, out);
    let (ok, _, err) = run(&owner, "create", &["a", "my snapshot"]);
    assert!(!ok && err.contains("another snapshot"), "{err}");

    let (ok, out, _) = run(&other, "list", &["a"]);
    assert!(
        ok && out.contains(&format!("\n{id}\tmy snapshot\tadmin\t")),
        "{out}"
    );
    let (ok, _, err) = run(&other, "delete", &["a", "my snapshot"]);
    assert!(!ok && err.contains("usage"), "{err}");
    for want in ["deleted.", "was deleted before."] {
        let (ok, out, _) = run(&other, "delete", &["a", &id]);
        assert!(ok && out.contains(want), "{out}");
    }
    assert!(in_store(&rig, "va").is_empty());
    std::fs::remove_dir_all(&dir).ok();
}
