use super::*;
use crate::nfs4::{NFS4ERR_LOCKS_HELD, NFS4_OK};
use std::time::Duration;

mod volumes;

/// The volume of [`key`].
const VOL: [u8; 16] = [9; 16];

fn key(ino: u64) -> FileKey {
    FileKey::live(VOL, ino)
}

fn begin_grace(sm: &StateManager, length: Duration) {
    sm.begin_grace(&VOL, length, false, None);
}

/// Takes back an OPEN that made this open.
fn forget(sm: &StateManager, id: &StateId) -> bool {
    let step = sm.find_open(id).map_or(0, |open| open.seqid);
    sm.take_back(&Opened::new(id.clone(), step))
}

/// Would this OPEN be refused for the share modes of others?
fn is_shared(sm: &StateManager, client: u64, owner: &[u8], ino: u64, modes: (u32, u32)) -> bool {
    let args = OpenArgs {
        client,
        owner,
        file: key(ino),
        access: modes.0,
        deny: modes.1,
        claim: Claim::Name,
    };
    match sm.reserve(None, args) {
        Ok(_) => true,
        Err(e) => {
            assert_eq!(e, NfsError::Status(NFS4ERR_SHARE_DENIED));
            false
        }
    }
}

/// A lock owner that is new, or begins again with this number.
fn new_owner<'a>(open: &'a StateId, owner: &'a [u8], seqid: u32) -> Locker<'a> {
    Locker::New {
        open,
        client: None,
        owner,
        seqid,
    }
}

fn range(locker: Locker, file: FileKey, locktype: u32, offset: u64, length: u64) -> LockArgs {
    LockArgs {
        locker,
        file,
        locktype,
        offset,
        length,
        reclaim: false,
    }
}

/// The open that the client has of this file, or makes now.
fn open_of(sm: &StateManager, client: u64, file: FileKey) -> Result<StateId, NfsError> {
    let opens = sm.opens_of(&file.volume);
    let has = opens
        .into_iter()
        .find(|o| (o.clientid, o.file) == (client, file));
    let open = match has {
        Some(open) => open,
        None => {
            let owner = format!("{file:?}").into_bytes();
            sm.open(1, client, owner, file, 3, 0, false)?
        }
    };
    Ok(open.stateid)
}

/// A LOCK without a step, as in NFSv4.1. It opens the file if that is needed.
fn lock_at(
    sm: &StateManager,
    client: u64,
    owner: &[u8],
    file: FileKey,
    locktype: u32,
    offset: u64,
    length: u64,
) -> Result<StateId, NfsError> {
    let open = open_of(sm, client, file)?;
    let locker = new_owner(&open, owner, 0);
    sm.lock(None, range(locker, file, locktype, offset, length))
}

fn status<T>(status: u32) -> Result<T, NfsError> {
    Err(NfsError::Status(status))
}

/// Registers a client and confirms it.
fn client(sm: &StateManager, verifier: [u8; 8], name: Vec<u8>) -> u64 {
    let (id, confirm) = sm.setclientid(verifier, name, 0).unwrap();
    sm.confirm(id, confirm, 0).unwrap();
    id
}

#[test]
fn lease_expiry_reaps_state() {
    let sm = StateManager::with_lease(Duration::from_millis(100));
    let cid = client(&sm, [1u8; 8], b"test".to_vec());
    // Create an open.
    sm.open(1, cid, b"owner".to_vec(), key(1), 3, 0, false)
        .unwrap();
    assert!(sm.client_has_state(cid));
    // Wait for lease to expire.
    std::thread::sleep(Duration::from_millis(150));
    sm.reap_expired();
    // State should be gone.
    assert!(!sm.client_has_state(cid));
    // Open should fail with stale clientid.
    assert!(sm
        .open(1, cid, b"owner2".to_vec(), key(1), 3, 0, false)
        .is_err());
}

/// A late RENEW, OPEN or LOCK keeps the state, until it is reaped.
#[test]
fn a_late_renew_counts_until_the_state_is_reaped() {
    let sm = StateManager::new();
    let cid = client(&sm, [1u8; 8], b"test".to_vec());
    let open = |n| sm.open(n, cid, b"owner".to_vec(), key(1), 3, 0, false);
    open(1).unwrap();
    let lock = || lock_at(&sm, cid, b"l", key(1), 2, 0, 9);
    lock().unwrap();
    for late in 0..3 {
        sm.end_lease(cid);
        match late {
            0 => assert!(sm.renew(cid).is_ok()),
            1 => drop(open(2).unwrap()),
            _ => drop(lock().unwrap()),
        }
        sm.reap_expired();
        assert!(sm.client_has_state(cid));
    }
    sm.end_lease(cid);
    sm.reap_expired();
    assert!(sm.renew(cid).is_err() && open(3).is_err() && lock().is_err());
}

/// An imported client with the name of another expires: the other one
/// keeps its name.
#[test]
fn an_expired_client_takes_no_other_name_along() {
    let sm = StateManager::with_server_id(1);
    let own = client(&sm, [2; 8], b"c".to_vec());
    let imported = (2 << 32) | 7;
    sm.import_records(&[StateLogRecord::ClientConfirmed {
        clientid: imported,
        verifier: [1; 8],
        name: b"c".to_vec(),
    }]);
    sm.end_lease(imported);
    sm.reap_expired();
    assert!(sm.renew(imported).is_err());
    assert_eq!(sm.setclientid([2; 8], b"c".to_vec(), 0).unwrap().0, own);
}

/// A node takes over state while clients renew, open and register.
#[test]
fn an_import_and_requests_do_not_block_each_other() {
    let sm = std::sync::Arc::new(StateManager::with_server_id(1));
    let cid = client(&sm, [1; 8], b"a".to_vec());
    // In the same bucket.
    let imported = (2 << 32) | cid & 0xffff_ffff;
    let (done, end) = std::sync::mpsc::channel();
    let import = StateLogRecord::ClientConfirmed {
        clientid: imported,
        verifier: [1; 8],
        name: b"b".to_vec(),
    };
    let expired = StateLogRecord::ClientExpired { clientid: imported };
    for thread in 0..2 {
        let (sm, done) = (sm.clone(), done.clone());
        let (import, expired) = (import.clone(), expired.clone());
        std::thread::spawn(move || {
            for _ in 0..100_000 {
                if thread == 0 {
                    sm.apply_record(&import);
                    sm.apply_record(&expired);
                } else {
                    assert!(sm.renew(cid).is_ok());
                }
            }
            done.send(()).unwrap();
        });
    }
    for _ in 0..2 {
        end.recv_timeout(Duration::from_secs(60)).expect("deadlock");
    }
}

/// Whoever asks for what expired clients hold gets it, and they get it
/// back neither with a RENEW nor with another request.
#[test]
fn a_conflict_frees_what_expired_clients_hold() {
    let sm = StateManager::new();
    let clients: Vec<u64> = (0..4u8)
        .map(|n| {
            let cid = client(&sm, [n; 8], vec![n]);
            cid
        })
        .collect();
    let lock = |c: u64, kind| lock_at(&sm, c, b"l", key(1), kind, 0, 9);
    let open = |n, c: u64, deny| sm.open(n, c, b"o".to_vec(), key(1), 3, deny, false);
    // Three readers share a lock, the fourth client wants to write.
    for &c in &clients[..3] {
        open(1, c, 0).unwrap();
        lock(c, 1).unwrap();
    }
    let waits = open(1, clients[3], 0).unwrap();
    sm.end_lease(clients[0]);
    sm.end_lease(clients[1]);
    assert!(lock(clients[3], 2).is_err(), "the third is alive");
    sm.close(&waits.stateid, 2).unwrap();
    sm.end_lease(clients[2]);
    assert!(open(3, clients[3], 3).is_ok());
    assert!(lock(clients[3], 2).is_ok());
    for &c in &clients[..3] {
        assert!(sm.renew(c).is_err() && lock(c, 1).is_err() && open(2, c, 0).is_err());
    }
}

/// Records are counted always, and kept only for a standby.
#[test]
fn the_log_is_kept_on_request() {
    for keep in [false, true] {
        let sm = StateManager::new();
        if keep {
            sm.keep_log();
        }
        let cid = client(&sm, [1u8; 8], b"c".to_vec());
        for i in 0..10_000u64 {
            let owner = i.to_be_bytes().to_vec();
            sm.open(1, cid, owner, key(i), 3, 0, false).unwrap();
        }
        assert_eq!(sm.log_next_seq(), 10_002);
        assert_eq!(
            sm.log.lock().unwrap().records.len(),
            if keep { 10_001 } else { 0 }
        );
        if keep {
            let (tail, oldest) = sm.log_since(10_000).unwrap();
            let seqs: Vec<_> = tail.iter().map(|(seq, _)| *seq).collect();
            assert_eq!((seqs, oldest), (vec![10_000, 10_001], 1));
            assert!(sm.log_since(10_002).unwrap().0.is_empty());
            assert!(sm.log_since(u64::MAX).unwrap().0.is_empty());
        } else {
            // From here on there is no gap, and what is lost is refused.
            sm.keep_log();
            sm.open(1, cid, b"o".to_vec(), key(1), 3, 0, false).unwrap();
            assert!(sm.log_since(10_001).is_err());
            assert_eq!(sm.log_since(10_002).unwrap().0.len(), 1);
        }
    }
}

#[test]
fn share_deny_conflict() {
    let sm = StateManager::new();
    let cid1 = client(&sm, [1u8; 8], b"c1".to_vec());
    let cid2 = client(&sm, [2u8; 8], b"c2".to_vec());
    // c1 opens with DENY_WRITE.
    sm.open(1, cid1, b"o1".to_vec(), key(1), 3, 2, false)
        .unwrap();
    // c2 tries to open for WRITE — should be denied.
    let res = sm.open(1, cid2, b"o2".to_vec(), key(1), 2, 0, false);
    assert!(res.is_err());
}

#[test]
fn lock_conflict() {
    let sm = StateManager::new();
    let cid1 = client(&sm, [1u8; 8], b"c1".to_vec());
    let cid2 = client(&sm, [2u8; 8], b"c2".to_vec());
    // c1 locks [0,1000) WRITE.
    lock_at(&sm, cid1, b"l1", key(1), 2, 0, 1000).unwrap();
    // c2 tries overlapping [500,1500) — should fail.
    assert!(lock_at(&sm, cid2, b"l2", key(1), 2, 500, 1000).is_err());
    // c2 locks non-overlapping [2000,3000) — should succeed.
    lock_at(&sm, cid2, b"l2", key(1), 2, 2000, 1000).unwrap();
}

/// Logs written before the blocking types were normalized hold
/// WRITEW_LT(4); such a replayed lock must still conflict.
#[test]
fn replayed_blocking_lock_conflicts() {
    let sm = StateManager::new();
    let cid = client(&sm, [2u8; 8], b"c2".to_vec());
    let holder = cid + 1;
    sm.apply_record(&StateLogRecord::ClientConfirmed {
        clientid: holder,
        verifier: [1; 8],
        name: b"c1".to_vec(),
    });
    sm.apply_record(&StateLogRecord::Lock(LockRecord {
        clientid: holder,
        owner: b"l1".to_vec(),
        file: key(1),
        offset: 0,
        length: 1000,
        locktype: 4,
        stateid: sm.new_stateid(),
        seqid: 0,
        open: [0; 12],
    }));
    let err = lock_at(&sm, cid, b"l2", key(1), 1, 500, 1000).unwrap_err();
    assert_eq!(
        err,
        NfsError::LockDenied(LockDenied {
            offset: 0,
            length: 1000,
            locktype: 2,
            clientid: holder,
            owner: b"l1".to_vec(),
        })
    );
}

// --- Server-qualified ids (docs/v40-state-partitioning.md §4.2) ---

/// Every start has a generation of its own, also with the same server ID,
/// and counts from another number: no ID comes twice.
#[test]
fn no_start_repeats_an_id_of_another() {
    let (mut clients, mut states) = (HashSet::new(), HashSet::new());
    let (mut client_seqs, mut state_seqs) = (HashSet::new(), HashSet::new());
    for n in 0..1000 {
        let sm = StateManager::with_server_id(n % 3);
        assert!(sm.server_id() != 0 && sm.boot_gen() != 0);
        assert!(n % 3 == 0 || sm.server_id() == n % 3);
        for name in [b"a", b"b"] {
            let cid = client(&sm, [1; 8], name.to_vec());
            assert_eq!(StateManager::clientid_generation(cid), sm.boot_gen());
            assert!(clients.insert(cid));
            let o = sm.open(1, cid, b"o".to_vec(), key(1), 1, 0, false);
            let sid = o.unwrap().stateid;
            assert!(states.insert(sid.other));
            assert!(sm.owns_stateid(&sid));
            client_seqs.insert(cid as u32);
            state_seqs.insert(sid.other[8..].to_vec());
        }
    }
    assert!(client_seqs.len() > 1900 && state_seqs.len() > 1900);
}

#[test]
fn two_servers_never_issue_same_clientid() {
    // The failover hazard: a standby must never reissue the dead
    // primary's clientids.
    let primary = StateManager::with_server_id(7);
    let standby = StateManager::with_server_id(8);
    let mut seen = std::collections::HashSet::new();
    for i in 0..100 {
        let c1 = client(&primary, [1u8; 8], format!("p{i}").into_bytes());
        let c2 = client(&standby, [1u8; 8], format!("s{i}").into_bytes());
        assert!(seen.insert(c1), "primary reissued clientid {c1:#x}");
        assert!(
            seen.insert(c2),
            "standby aliased primary's clientid {c2:#x}"
        );
    }
}

#[test]
fn stateid_carries_server_id_and_boot_gen() {
    let sm = StateManager::with_server_id(42);
    let cid = client(&sm, [1u8; 8], b"c1".to_vec());
    let o = sm
        .open(1, cid, b"o1".to_vec(), key(1), 3, 0, false)
        .unwrap();
    assert_eq!(StateManager::stateid_server_id(&o.stateid), 42);
    assert!(sm.owns_stateid(&o.stateid));
    // A stateid from another server is not ours.
    let other = StateManager::with_server_id(43);
    assert!(!other.owns_stateid(&o.stateid));
}

#[test]
fn stateid_does_not_alias_across_boots() {
    // Two boots of the same server id get different boot generations,
    // so a pre-restart stateid can never equal a post-restart one.
    // (With overwhelming probability; /dev/urandom-backed.)
    let boot1 = StateManager::with_server_id(9);
    let boot2 = StateManager::with_server_id(9);
    let cid1 = client(&boot1, [1u8; 8], b"c".to_vec());
    let cid2 = client(&boot2, [1u8; 8], b"c".to_vec());
    let o1 = boot1
        .open(1, cid1, b"o".to_vec(), key(1), 3, 0, false)
        .unwrap();
    let o2 = boot2
        .open(1, cid2, b"o".to_vec(), key(1), 3, 0, false)
        .unwrap();
    assert_ne!(
        StateManager::stateid_boot_gen(&o1.stateid),
        StateManager::stateid_boot_gen(&o2.stateid),
        "boot generations collided"
    );
    assert_ne!(o1.stateid, o2.stateid);
    assert!(boot1.owns_stateid(&o1.stateid));
    assert!(!boot1.owns_stateid(&o2.stateid));
    assert!(!boot2.owns_stateid(&o1.stateid));
}

#[test]
fn set_server_id_rejected_after_registration() {
    let sm = StateManager::new();
    sm.set_server_id(0);
    assert_ne!(sm.server_id(), 0);
    sm.set_server_id(5);
    assert_eq!(sm.server_id(), 5);
    let cid = client(&sm, [1u8; 8], b"c".to_vec());
    let o = sm.open(1, cid, b"o".to_vec(), key(1), 1, 0, false).unwrap();
    assert_eq!(StateManager::stateid_server_id(&o.stateid), 5);
    // Changing the id after ids were issued would break the
    // no-aliasing invariant: must panic.
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        sm.set_server_id(6);
    }));
    assert!(r.is_err());
}

// --- Bucketed concurrency (no global state lock) ---

#[test]
fn concurrent_disjoint_clients_no_deadlock() {
    use std::sync::{Arc, Barrier};
    let sm = Arc::new(StateManager::with_server_id(1));
    let n = 32usize;
    let barrier = Arc::new(Barrier::new(n));
    let mut handles = vec![];
    for i in 0..n {
        let sm = sm.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let v = [i as u8; 8];
            let cid = client(&sm, v, format!("client-{i}").into_bytes());
            // Each client opens/closes its own files: no conflicts expected.
            for j in 0..20u64 {
                let rec = sm
                    .open(
                        1,
                        cid,
                        format!("owner-{j}").into_bytes(),
                        key(1000 + j),
                        3,
                        0,
                        false,
                    )
                    .expect("disjoint open failed");
                sm.close(&rec.stateid, 2).expect("close failed");
            }
            assert!(sm.renew(cid).is_ok());
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(sm.client_count(), n);
}

#[test]
fn concurrent_conflicting_opens_exactly_one_wins() {
    // Two clients racing to OPEN the same file with mutually conflicting
    // share modes: the cross-bucket conflict check must stay exact, so
    // exactly one wins and the other gets DENIED.
    use std::sync::{Arc, Barrier};
    let sm = Arc::new(StateManager::new());
    let cid1 = client(&sm, [1u8; 8], b"c1".to_vec());
    let cid2 = client(&sm, [2u8; 8], b"c2".to_vec());
    // Sanity: the two clients land in different buckets.
    assert_ne!(cid1 & 63, cid2 & 63);
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = vec![];
    for cid in [cid1, cid2] {
        let sm = sm.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            // OPEN for WRITE with DENY_WRITE: conflicts with any writer.
            sm.open(1, cid, b"o".to_vec(), key(777), 2, 2, false)
        }));
    }
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let oks = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(
        oks, 1,
        "exactly one conflicting open must win, got {results:?}"
    );
}

// --- SETCLIENTID and its CONFIRM (RFC 7530 §16.33.5, §16.34.5) ---

fn open_one(sm: &StateManager, cid: u64, n: u32) -> Result<StateId, NfsError> {
    sm.open(n, cid, b"o".to_vec(), key(5), 3, 0, false)
        .map(|o| o.stateid)
}

/// An open whose OPEN failed goes, and the next node does not hear of it
/// either. One that its owner uses further stays.
#[test]
fn an_open_is_forgotten_unless_it_changed() {
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let other = client(&sm, [1; 8], b"y".to_vec());
    let deny = |n| sm.open(n, other, b"o".to_vec(), key(5), 3, 3, false);
    let sid = open_one(&sm, cid, 1).unwrap();
    let denied = |n| assert_eq!(deny(n).unwrap_err(), NfsError::Status(NFS4ERR_SHARE_DENIED));
    denied(1);
    assert!(forget(&sm, &sid));
    assert!(sm.find_open(&sid).is_none());
    assert!(!forget(&sm, &sid));
    let held = deny(1).unwrap().stateid;
    sm.close(&held, 2).unwrap();

    let sid = open_one(&sm, cid, 1).unwrap();
    open_one(&sm, cid, 2).unwrap();
    assert!(!forget(&sm, &sid));
    denied(3);
}

/// The same start of a client registers again, for another callback
/// address or after a lost reply: same ID, another verifier, and nothing
/// it holds is touched.
#[test]
fn a_second_setclientid_of_one_start_keeps_everything() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let sid = open_one(&sm, cid, 1).unwrap();
    let (again, c1) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
    assert_eq!(again, cid);
    // Not confirmed yet: the client goes on as before.
    sm.renew(cid).unwrap();
    open_one(&sm, cid, 2).unwrap();
    // A third one replaces the second.
    let (again, c2) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
    assert!(again == cid && c1 != c2);
    assert_eq!(sm.confirm(cid, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
    sm.confirm(cid, c2, 0).unwrap();
    // The state ID changed with the second OPEN of the same owner.
    let bumped = StateId { seqid: 1, ..sid };
    sm.close(&bumped, 3).unwrap();
    assert_eq!(sm.client_count(), 1);
}

/// A client that started again gets a new ID. What its earlier start
/// held goes with the CONFIRM and not before.
#[test]
fn a_new_start_of_a_client_takes_effect_with_the_confirm() {
    let sm = StateManager::new();
    sm.keep_log();
    let old = client(&sm, [1; 8], b"x".to_vec());
    let sid = open_one(&sm, old, 1).unwrap();
    let (new, confirm) = sm.setclientid([2; 8], b"x".to_vec(), 0).unwrap();
    assert_ne!(old, new);
    assert_eq!(sm.renew(new), Err(NFS4ERR_STALE_CLIENTID));
    assert!(open_one(&sm, new, 1).is_err());
    sm.renew(old).unwrap();
    assert!(sm.find_open(&sid).is_some());
    assert_eq!(sm.client_count(), 1);

    sm.confirm(new, confirm, 0).unwrap();
    assert!(sm.find_open(&sid).is_none());
    assert_eq!(sm.renew(old), Err(NFS4ERR_EXPIRED));
    assert_eq!(
        sm.close(&sid, 2),
        Err(NfsError::Status(NFS4ERR_EXPIRED)),
        "its state was here"
    );
    open_one(&sm, new, 1).unwrap();
    // A standby or a replay ends with the same.
    let other = StateManager::new();
    for (_, record) in sm.log_since(1).unwrap().0 {
        other.apply_record(&record);
    }
    assert!(other.renew(old).is_err() && !other.client_has_state(old));
    assert!(other.renew(new).is_ok() && other.client_has_state(new));
}

/// Nobody is confirmed yet: each SETCLIENTID replaces the one before.
#[test]
fn of_several_registrations_only_the_last_can_be_confirmed() {
    let sm = StateManager::new();
    for (v1, v2) in [(1, 1), (1, 2)] {
        let name = vec![v1, v2];
        let (id1, c1) = sm.setclientid([v1; 8], name.clone(), 0).unwrap();
        let (id2, c2) = sm.setclientid([v2; 8], name.clone(), 0).unwrap();
        assert!(id1 != id2 && c1 != c2);
        assert_eq!(sm.confirm(id1, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
        assert_eq!(sm.confirm(id2, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
        sm.confirm(id2, c2, 0).unwrap();
        sm.renew(id2).unwrap();
    }
}

/// The reply to a CONFIRM was lost: the same call is OK again and costs
/// the client nothing. An older one is refused.
#[test]
fn a_repeated_confirm_is_ok_until_the_next() {
    let sm = StateManager::new();
    let (cid, c1) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
    sm.confirm(cid, c1, 0).unwrap();
    open_one(&sm, cid, 1).unwrap();
    sm.confirm(cid, c1, 0).unwrap();
    assert!(sm.client_has_state(cid));
    let (_, c2) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
    sm.confirm(cid, c1, 0).unwrap();
    sm.confirm(cid, c2, 0).unwrap();
    assert_eq!(sm.confirm(cid, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
    assert!(sm.client_has_state(cid));
    assert_eq!(sm.confirm(cid + 1, c2, 0), Err(NFS4ERR_STALE_CLIENTID));
}

/// Another user may take over the name of a client only while that has
/// nothing open, and may not confirm for it.
#[test]
fn the_name_of_a_client_belongs_to_its_user() {
    let sm = StateManager::new();
    let name = || b"x".to_vec();
    let (cid, confirm) = sm.setclientid([1; 8], name(), 7).unwrap();
    assert_eq!(sm.confirm(cid, confirm, 8), Err(NFS4ERR_CLID_INUSE));
    sm.confirm(cid, confirm, 7).unwrap();
    assert_eq!(sm.confirm(cid, confirm, 8), Err(NFS4ERR_CLID_INUSE));
    open_one(&sm, cid, 1).unwrap();
    for v in [1, 2] {
        let r = sm.setclientid([v; 8], name(), 8);
        assert_eq!(r, Err(NFS4ERR_CLID_INUSE));
    }
    sm.setclientid([1; 8], name(), 7).unwrap();
    // Nothing open: allowed, unless that changes before the CONFIRM.
    let sid = open_one(&sm, cid, 2).unwrap();
    sm.close(&sid, 3).unwrap();
    let (other, confirm) = sm.setclientid([1; 8], name(), 8).unwrap();
    assert_ne!(other, cid);
    open_one(&sm, cid, 4).unwrap();
    assert_eq!(sm.confirm(other, confirm, 8), Err(NFS4ERR_CLID_INUSE));
    assert!(sm.client_has_state(cid));
    let sid = open_one(&sm, cid, 5).unwrap();
    sm.close(&sid, 6).unwrap();
    let (other, confirm) = sm.setclientid([1; 8], name(), 8).unwrap();
    sm.confirm(other, confirm, 8).unwrap();
    assert_eq!(sm.renew(cid), Err(NFS4ERR_EXPIRED));
    assert_eq!(sm.client_count(), 1);

    // Logs and moves do not hold the user: anybody may come back.
    let moved = StateManager::new();
    open_one(&sm, other, 1).unwrap();
    moved.import_records(&sm.export_records());
    let (id, confirm) = moved.setclientid([1; 8], name(), 9).unwrap();
    assert_eq!(id, other);
    moved.confirm(id, confirm, 9).unwrap();
    assert!(moved.client_has_state(id));
    let r = moved.setclientid([1; 8], name(), 8);
    assert_eq!(r, Err(NFS4ERR_CLID_INUSE));
}

/// A registration that nobody confirms ends after a lease, and with the
/// client whose ID it has.
#[test]
fn a_registration_does_not_stay_for_ever() {
    let sm = StateManager::with_lease(Duration::from_millis(50));
    sm.set_max_clients(2);
    let (a, ca) = sm.setclientid([1; 8], b"a".to_vec(), 0).unwrap();
    let b = client(&sm, [1; 8], b"b".to_vec());
    sm.setclientid([2; 8], b"b".to_vec(), 0).unwrap();
    // The second one of b does not count, and b may always come back.
    assert_eq!(sm.client_count(), 2);
    let full = sm.setclientid([1; 8], b"c".to_vec(), 0);
    assert_eq!(full, Err(NFS4ERR_DELAY));
    std::thread::sleep(Duration::from_millis(80));
    sm.renew(b).unwrap();
    sm.reap_expired();
    assert_eq!(sm.client_count(), 1);
    assert_eq!(sm.confirm(a, ca, 0), Err(NFS4ERR_STALE_CLIENTID));
    sm.setclientid([1; 8], b"c".to_vec(), 0).unwrap();

    let (same, confirm) = sm.setclientid([1; 8], b"b".to_vec(), 0).unwrap();
    assert_eq!(same, b);
    sm.end_lease(b);
    sm.reap_bucket(StateManager::bucket_idx(b));
    assert_eq!(sm.renew(b), Err(NFS4ERR_EXPIRED));
    assert_eq!(sm.confirm(b, confirm, 0), Err(NFS4ERR_STALE_CLIENTID));
}

/// STALE tells a client to reclaim. Only an ID that this process never
/// knew gets it, not one whose state was here and has been removed.
#[test]
fn stale_and_expired_ids_are_told_apart() {
    let (a, b) = (StateManager::new(), StateManager::new());
    let (x, y) = (
        client(&a, [1; 8], b"x".to_vec()),
        client(&a, [1; 8], b"y".to_vec()),
    );
    let sid = open_one(&a, x, 1).unwrap();
    let close = |sm: &StateManager, sid: &StateId| match sm.close(sid, 2) {
        Err(NfsError::Status(status)) => status,
        r => panic!("{r:?}"),
    };
    assert_eq!(b.renew(x), Err(NFS4ERR_STALE_CLIENTID));
    assert_eq!(close(&b, &sid), NFS4ERR_STALE_STATEID);
    b.import_records(&a.export_records());
    b.renew(x).unwrap();
    b.end_lease(x);
    b.reap_expired();
    for gone in [x, y + 1] {
        assert_eq!(b.renew(gone), Err(NFS4ERR_EXPIRED), "{gone:x}");
    }
    assert_eq!(close(&b, &sid), NFS4ERR_EXPIRED);

    a.end_lease(x);
    a.reap_expired();
    assert_eq!(a.renew(x), Err(NFS4ERR_EXPIRED));
    assert_eq!(close(&a, &sid), NFS4ERR_EXPIRED);
    // Not issued yet.
    assert_eq!(a.renew(y + 1), Err(NFS4ERR_STALE_CLIENTID));
    for other in [[0; 12], [0xff; 12]] {
        let special = StateId { seqid: 1, other };
        assert_eq!(close(&a, &special), NFS4ERR_BAD_STATEID);
    }
}

/// A log may name an open after its client expired: the two were written by
/// different threads.
#[test]
fn a_replay_leaves_no_state_of_an_earlier_start() {
    let from = StateManager::new();
    let cid = client(&from, [1; 8], b"x".to_vec());
    open_one(&from, cid, 1).unwrap();
    lock_at(&from, cid, b"l", key(5), 2, 0, 9).unwrap();
    let records = from.export_records();
    assert_eq!(records.len(), 3);

    let sm = StateManager::new();
    sm.import_records(&records[1..]);
    assert!(sm.export_records().is_empty());
    agrees_with_itself(&sm);
    sm.import_records(&records);
    sm.import_records(&records[..1]);
    assert!(
        sm.client_has_state(cid),
        "a client that is known keeps its state"
    );
    agrees_with_itself(&sm);
}

#[test]
fn a_counter_wraps_past_zero() {
    for first in [0, 1, u32::MAX - 1, u32::MAX] {
        let c = Counter::new(first);
        assert!(!c.has_issued(first) && !c.has_issued(0));
        let taken: Vec<u32> = (0..4).map(|_| c.take()).collect();
        assert!(taken.iter().all(|&n| n != 0 && c.has_issued(n)));
        assert_eq!(taken.iter().collect::<HashSet<_>>().len(), 4);
        assert!(!c.has_issued(0) && !c.has_issued(taken[3].wrapping_add(1)));
        assert!(!c.has_issued(first.wrapping_sub(2)));
    }
}

/// The earlier start of a client still opens files while the new one
/// confirms: nothing of it is left behind.
#[test]
fn a_confirm_leaves_no_open_of_the_earlier_start() {
    let sm = Arc::new(StateManager::new());
    for v in 0..200u8 {
        let old = client(&sm, [v; 8], b"x".to_vec());
        let (new, confirm) = sm.setclientid([v + 1; 8], b"x".to_vec(), 0).unwrap();
        let opens = Arc::clone(&sm);
        let (tx, started) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let start = Instant::now();
            for i in 0u64.. {
                assert!(start.elapsed() < Duration::from_secs(20), "still open");
                let owner = i.to_be_bytes().to_vec();
                if let Err(e) = opens.open(1, old, owner, key(i), 1, 0, false) {
                    return e;
                }
                let _ = tx.send(());
            }
            unreachable!()
        });
        started.recv().unwrap();
        sm.confirm(new, confirm, 0).unwrap();
        assert_eq!(thread.join().unwrap(), NfsError::Status(NFS4ERR_EXPIRED));
        assert!(!sm.client_has_state(old));
        agrees_with_itself(&sm);
    }
}

/// No state without a confirmed client, no name without a record, and all
/// tables say the same: names, clients with their owners, files and state IDs.
fn agrees_with_itself(sm: &StateManager) {
    let names = sm.names.lock().unwrap();
    let mut clients = 0;
    let (mut opens, mut closed, mut locks) = (0, 0, 0);
    let mut by_start = 0;
    for (idx, bucket) in sm.buckets.iter().enumerate() {
        let b = bucket.lock().unwrap();
        for (id, c) in &b.clients {
            assert_eq!(StateManager::bucket_idx(*id), idx);
            assert!(names.by_name[&c.name].clients.contains(id));
            let entered = [false, true].map(|moved| names.has_start(&c.verifier, moved, *id));
            by_start += entered.iter().filter(|entered| **entered).count();
            assert!(c.confirm.is_none() || !entered[1]);
            locks += c.held.locks.len();
            let (o, c) = sm.check_held(*id, &c.held);
            (opens, closed) = (opens + o, closed + c);
        }
        clients += b.clients.len();
    }
    assert_eq!(names.starts(), by_start, "a verifier of nobody");
    assert_eq!(sm.opens.count(), (opens, opens + closed), "opens of nobody");
    assert_eq!(sm.locks.count(), (locks, locks), "locks of nobody");
    let (mut named, mut pending) = (0, 0);
    for (name, known) in &names.by_name {
        assert!(!known.clients.is_empty() || known.pending.is_some());
        named += known.clients.len();
        if let Some(p) = &known.pending {
            pending += 1;
            assert_eq!(names.pending.get(&p.clientid), Some(name));
        }
    }
    assert_eq!((named, pending), (clients, names.pending.len()));
}

/// Random sequences against a plain table of the rules in the RFC.
#[test]
fn clients_follow_the_rfc() {
    #[derive(Clone, Debug)]
    struct Rec {
        id: u64,
        v: u8,
        name: u8,
        confirm: Option<[u8; 8]>,
        user: Option<u32>,
        files: usize,
    }
    let mut seed = 1u64;
    let mut rand = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    for _ in 0..300 {
        let mut sm = StateManager::new();
        // In the order in which SETCLIENTID finds them.
        let mut confirmed: Vec<Rec> = Vec::new();
        let mut pending: Vec<Rec> = Vec::new();
        // All pairs ever returned, and the IDs whose state was here.
        let mut returned: Vec<(u64, [u8; 8])> = vec![(1, [1; 8])];
        let mut known_here: HashSet<u64> = HashSet::new();
        for step in 0..60u64 {
            let (name, v) = (rand(3) as u8, rand(3) as u8);
            let user = rand(4).saturating_sub(2) as u32;
            let (id, confirm) = returned[rand(returned.len() as u64) as usize];
            let other = |r: &Rec| r.user.is_some_and(|u| u != user);
            match rand(12) {
                0..=3 => {
                    let first = confirmed.iter().find(|r| r.name == name).cloned();
                    let got = sm.setclientid([v; 8], vec![name], user);
                    if first.as_ref().is_some_and(|f| other(f) && f.files > 0) {
                        assert_eq!(got, Err(NFS4ERR_CLID_INUSE));
                        continue;
                    }
                    let (id, confirm) = got.unwrap();
                    match first {
                        Some(f) if f.v == v && !other(&f) => assert_eq!(id, f.id),
                        _ => assert!(returned.iter().all(|r| r.0 != id)),
                    }
                    assert!(returned.iter().all(|r| r.1 != confirm));
                    returned.push((id, confirm));
                    known_here.insert(id);
                    pending.retain(|r| r.name != name);
                    pending.push(Rec {
                        id,
                        v,
                        name,
                        confirm: Some(confirm),
                        user: Some(user),
                        files: 0,
                    });
                }
                4..=6 => {
                    let got = sm.confirm(id, confirm, user);
                    let is_it = |r: &&Rec| r.id == id && r.confirm == Some(confirm);
                    let Some(p) = pending.iter().find(is_it).cloned() else {
                        let want = match confirmed.iter().find(is_it) {
                            None => Err(NFS4ERR_STALE_CLIENTID),
                            Some(c) if other(c) => Err(NFS4ERR_CLID_INUSE),
                            Some(_) => Ok(()),
                        };
                        assert_eq!(got, want);
                        continue;
                    };
                    if other(&p) {
                        assert_eq!(got, Err(NFS4ERR_CLID_INUSE));
                        continue;
                    }
                    pending.retain(|r| r.id != id);
                    if let Some(c) = confirmed.iter_mut().find(|c| c.id == id) {
                        (c.confirm, c.user) = (p.confirm, p.user);
                    } else {
                        let same = |r: &&Rec| r.name == p.name;
                        if confirmed
                            .iter()
                            .filter(same)
                            .any(|c| other(c) && c.files > 0)
                        {
                            assert_eq!(got, Err(NFS4ERR_CLID_INUSE));
                            continue;
                        }
                        confirmed.retain(|c| c.name != p.name || c.v == p.v && !other(c));
                        confirmed.insert(0, p);
                    }
                    assert_eq!(got, Ok(()));
                }
                7 | 8 => {
                    let owner = step.to_be_bytes().to_vec();
                    let got = if rand(2) == 0 {
                        sm.open(1, id, owner, key(step), 3, 0, false).map(drop)
                    } else {
                        lock_at(&sm, id, &owner, key(step), 2, 0, 9).map(drop)
                    };
                    match confirmed.iter_mut().find(|c| c.id == id) {
                        Some(c) => {
                            c.files += 1;
                            got.unwrap();
                        }
                        None => assert!(got.is_err()),
                    }
                }
                9 => {
                    // The lease of a client ends.
                    if let Some(i) = confirmed.iter().position(|c| c.id == id) {
                        sm.end_lease(id);
                        sm.reap_expired();
                        confirmed.remove(i);
                        pending.retain(|p| p.id != id);
                    }
                }
                10 => {
                    // A move to a node that may know a client already, or
                    // a restart with a log.
                    let records = sm.export_records();
                    sm = StateManager::new();
                    pending.clear();
                    known_here.clear();
                    confirmed.iter().for_each(|c| {
                        known_here.insert(c.id);
                    });
                    for c in &mut confirmed {
                        (c.confirm, c.user) = (None, None);
                    }
                    if rand(2) == 0 {
                        let (id, confirm) = sm.setclientid([v; 8], vec![name], user).unwrap();
                        sm.confirm(id, confirm, user).unwrap();
                        returned.push((id, confirm));
                        known_here.insert(id);
                        let own = Rec {
                            id,
                            v,
                            name,
                            confirm: Some(confirm),
                            user: Some(user),
                            files: 0,
                        };
                        confirmed.insert(0, own);
                    }
                    // Records come in the order of the buckets.
                    let order: Vec<u64> = records
                        .iter()
                        .filter_map(|r| match r {
                            StateLogRecord::ClientConfirmed { clientid, .. } => Some(*clientid),
                            _ => None,
                        })
                        .collect();
                    confirmed.sort_by_key(|c| order.iter().position(|id| *id == c.id));
                    sm.import_records(&records);
                }
                _ => {
                    // A crash.
                    if rand(4) == 0 {
                        sm = StateManager::new();
                        (confirmed, pending) = Default::default();
                        known_here.clear();
                    }
                }
            }
            agrees_with_itself(&sm);
            for (id, _) in &returned {
                let c = confirmed.iter().find(|c| c.id == *id);
                assert_eq!(sm.client_has_state(*id), c.is_some_and(|c| c.files > 0));
                let want = match c {
                    Some(_) => Ok(()),
                    None if pending.iter().any(|p| p.id == *id) => Err(NFS4ERR_STALE_CLIENTID),
                    None if known_here.iter().any(|k| k >> 32 == id >> 32) => Err(NFS4ERR_EXPIRED),
                    None => Err(NFS4ERR_STALE_CLIENTID),
                };
                assert_eq!(sm.renew(*id), want, "{id:x}");
            }
        }
    }
}

// --- Grace period / reclaim (RFC 7530 §8.4) ---

fn confirmed_client(sm: &StateManager, name: &[u8]) -> u64 {
    let cid = client(&sm, [9u8; 8], name.to_vec());
    cid
}

#[test]
fn grace_reclaim_open_accepted() {
    let sm = StateManager::new();
    begin_grace(&sm, LEASE_DURATION);
    assert!(sm.in_grace(&VOL));
    let cid = confirmed_client(&sm, b"c1");
    // Reclaim during grace: granted.
    let rec = sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, true).unwrap();
    assert_eq!(rec.file, key(7));
    assert!(sm.client_has_state(cid));
}

#[test]
fn grace_new_open_rejected() {
    let sm = StateManager::new();
    begin_grace(&sm, LEASE_DURATION);
    let cid = confirmed_client(&sm, b"c1");
    let err = sm
        .open(1, cid, b"o".to_vec(), key(7), 3, 0, false)
        .unwrap_err();
    assert_eq!(err, NfsError::Status(NFS4ERR_GRACE));
}

#[test]
fn no_grace_reclaim_open_rejected() {
    let sm = StateManager::new();
    assert!(!sm.in_grace(&VOL));
    let cid = confirmed_client(&sm, b"c1");
    let err = sm
        .open(1, cid, b"o".to_vec(), key(7), 3, 0, true)
        .unwrap_err();
    assert_eq!(err, NfsError::Status(NFS4ERR_NO_GRACE));
}

#[test]
fn grace_expiry_resumes_normal_opens() {
    let sm = StateManager::new();
    begin_grace(&sm, Duration::from_millis(50));
    let cid = confirmed_client(&sm, b"c1");
    assert!(sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, false).is_err());
    std::thread::sleep(Duration::from_millis(80));
    assert!(!sm.in_grace(&VOL));
    // Grace over: normal open works, reclaim is rejected.
    sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, false).unwrap();
    let err = sm
        .open(1, cid, b"o2".to_vec(), key(8), 3, 0, true)
        .unwrap_err();
    assert_eq!(err, NfsError::Status(NFS4ERR_NO_GRACE));
}

#[test]
fn grace_reclaim_skips_share_conflicts() {
    // Post-restart there is nothing to conflict with: two clients
    // reclaiming mutually conflicting opens both succeed.
    let sm = StateManager::new();
    begin_grace(&sm, LEASE_DURATION);
    let cid1 = confirmed_client(&sm, b"c1");
    let cid2 = confirmed_client(&sm, b"c2");
    sm.open(1, cid1, b"o1".to_vec(), key(7), 2, 2, true)
        .unwrap();
    sm.open(1, cid2, b"o2".to_vec(), key(7), 2, 2, true)
        .unwrap();
}

#[test]
fn grace_lock_reclaim_rules() {
    let sm = StateManager::new();
    begin_grace(&sm, LEASE_DURATION);
    let cid = confirmed_client(&sm, b"c1");
    let reclaim = |n, locker: Locker, offset| {
        let args = range(locker, key(7), 2, offset, 9);
        let args = LockArgs {
            reclaim: true,
            ..args
        };
        sm.lock_step(n, args)
    };
    // The open comes first: nothing is given to who names none.
    for other in [[0; 12], *b"abcdefghijkl"] {
        let open = StateId { seqid: 0, other };
        let got = reclaim(1, new_owner(&open, b"l", 1), 0);
        assert!(got.is_err(), "{got:?}");
    }
    let open = sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, true).unwrap();
    let open = open.stateid;
    // The first range with the open, the others with the lock.
    let id = reclaim(2, new_owner(&open, b"l", 5), 0).unwrap();
    let id = reclaim(6, Locker::Existing(&id), 20).unwrap();
    assert_eq!(id.seqid, 1);
    // Without the flag it is a new lock.
    let more = |n, offset| sm.lock_step(n, range(Locker::Existing(&id), key(7), 2, offset, 9));
    assert_eq!(more(7, 40), status(NFS4ERR_GRACE));
    let new = range(new_owner(&open, b"l2", 1), key(7), 2, 60, 9);
    assert_eq!(sm.lock_step(3, new), status(NFS4ERR_GRACE));
    assert!(sm.end_grace(&VOL));
    let late = new_owner(&open, b"l3", 1);
    assert_eq!(reclaim(3, late, 80), status(NFS4ERR_NO_GRACE));
    let late = reclaim(7, Locker::Existing(&id), 80);
    assert_eq!(late, status(NFS4ERR_NO_GRACE));
    more(7, 40).unwrap();
    let held = sm.locks_of(&key(7).volume);
    let held: Vec<_> = held.iter().map(|l| (l.offset, l.length)).collect();
    assert_eq!(held, [(0, 9), (20, 9), (40, 9)]);
    agrees_with_itself(&sm);
}

#[test]
fn admission_control_caps_new_clients() {
    use crate::nfs4::NFS4ERR_DELAY;
    use std::time::Duration;
    let sm = StateManager::with_lease(Duration::from_millis(50));
    sm.set_max_clients(2);
    assert!(!sm.at_client_cap());
    // Two fresh registrations succeed.
    let cid1 = client(&sm, [1u8; 8], b"c1".to_vec());
    let _cid2 = client(&sm, [2u8; 8], b"c2".to_vec());
    assert!(sm.at_client_cap());
    assert_eq!(sm.client_count(), 2);
    // Third fresh client gets DELAY.
    let err = sm.setclientid([3u8; 8], b"c3".to_vec(), 0).unwrap_err();
    assert_eq!(err, NFS4ERR_DELAY);
    // Re-establishment of a known client is still allowed at the cap.
    let cid1b = client(&sm, [9u8; 8], b"c1".to_vec());
    assert_ne!(cid1b, cid1);
    assert_eq!(sm.client_count(), 2);
    // After leases expire, a new client fits again.
    std::thread::sleep(Duration::from_millis(100));
    let cid3 = client(&sm, [3u8; 8], b"c3".to_vec());
    assert_ne!(cid3, cid1);
}

#[test]
fn admission_control_unlimited_by_default() {
    let sm = StateManager::new();
    assert_eq!(sm.max_clients(), 0);
    assert!(!sm.at_client_cap());
    for i in 0..100 {
        sm.setclientid([i as u8; 8], format!("c{i}").into_bytes(), 0)
            .unwrap();
    }
    assert_eq!(sm.client_count(), 100);
}

/// Plan 5b: state exported by one server and imported by another
/// keeps its clientids and stateids; a client already registered
/// under the same name keeps its own registration.
#[test]
fn exported_state_moves_to_another_server() {
    let a = StateManager::with_server_id(11);
    let cid = client(&a, [1; 8], b"c1".to_vec());
    let o = a.open(0, cid, b"o".to_vec(), key(42), 3, 0, false).unwrap();
    let recs = a.export_records();
    assert_eq!(recs.len(), 2);

    let b = StateManager::with_server_id(22);
    let own = client(&b, [2; 8], b"c1".to_vec());
    assert_eq!(b.import_records(&recs), 2);
    assert!(b.renew(cid).is_ok(), "imported client known");
    assert!(b.renew(own).is_ok(), "own client kept");
    assert_eq!(b.find_open(&o.stateid).map(|r| r.file), Some(key(42)));
    b.close(&o.stateid, 1).unwrap();
    // Removing the imported client leaves the other's name alone.
    b.apply_record(&StateLogRecord::ClientExpired { clientid: cid });
    let again = client(&b, [2; 8], b"c1".to_vec());
    assert_eq!(again, own);
}

/// Inode numbers repeat between volumes: opens and locks conflict only
/// within one.
#[test]
fn volumes_do_not_conflict() {
    let sm = StateManager::new();
    let client = |n: u8| {
        let id = client(&sm, [n; 8], vec![n]);
        id
    };
    let (c1, c2) = (client(1), client(2));
    let (x, y) = (key(7), FileKey::live([8; 16], 7));
    // c1 has X/7 open and denies everybody else everything.
    let all = sm.open(1, c1, b"o".to_vec(), x, 3, 3, false).unwrap();
    assert!(sm.open(1, c2, b"o".to_vec(), x, 1, 0, false).is_err());
    sm.open(1, c2, b"o".to_vec(), y, 3, 3, false).unwrap();
    sm.close(&all.stateid, 2).unwrap();
    let lock = |c, file| lock_at(&sm, c, b"l", file, WRITE_LT, 0, 100);
    lock(c1, x).unwrap();
    assert!(matches!(lock(c2, x), Err(NfsError::LockDenied(_))));
    lock(c2, y).unwrap();
}

/// The same with a file in a snapshot and the live one.
#[test]
fn snapshots_do_not_conflict() {
    let sm = StateManager::new();
    let (c1, c2) = (client(&sm, [1; 8], vec![1]), client(&sm, [2; 8], vec![2]));
    let live = FileKey::live([9; 16], 1 << 32 | 7);
    let snap = |snap| FileKey {
        snap,
        ..FileKey::live([9; 16], 7)
    };
    for (n, file) in [(1, live), (2, snap(1)), (3, snap(2))] {
        sm.open(n, c1, b"o".to_vec(), file, 1, 3, false).unwrap();
        assert!(sm.open(1, c2, b"o".to_vec(), file, 1, 0, false).is_err());
    }
    let files = sm.opens_of(&[9; 16]);
    assert_eq!(files.len(), 3);
    for o in files {
        lock_at(&sm, c1, b"l", o.file, 1, 0, 9).unwrap();
    }
    assert_eq!(sm.locks_of(&[9; 16]).len(), 3);
}

/// The WAL, the tail stream and the state a move hands over hold these bytes.
/// Other ones need another [`STATE_VERSION`].
#[test]
fn record_bytes() {
    let stateid = StateId {
        seqid: 0x01020304,
        other: *b"abcdefghijkl",
    };
    let clientid = 0x1122334455667788;
    let file = FileKey {
        volume: *b"the volume's ID.",
        snap: 0x0a0b0c0d,
        ino: 0x99aabbccddeeff00,
    };
    let owner = b"own".to_vec();
    let records: [(StateLogRecord, &[u8]); 10] = [
        (
            StateLogRecord::ClientConfirmed {
                clientid,
                verifier: *b"verifier",
                name: b"name".to_vec(),
            },
            b"\x01\x11\x22\x33\x44\x55\x66\x77\x88verifier\0\0\0\x04name",
        ),
        (
            StateLogRecord::ClientExpired { clientid },
            b"\x02\x11\x22\x33\x44\x55\x66\x77\x88",
        ),
        (
            StateLogRecord::Open {
                clientid,
                owner: owner.clone(),
                file,
                modes: Modes::of(3, 2),
                stateid: stateid.clone(),
                seqid: 5,
                answer: None,
            },
            b"\x03\x11\x22\x33\x44\x55\x66\x77\x88\0\0\0\x03own\
              the volume's ID.\x0a\x0b\x0c\x0d\x99\xaa\xbb\xcc\xdd\xee\xff\0\
              \x40\0\x01\x02\x03\x04abcdefghijkl\0\0\0\x05\0",
        ),
        (
            StateLogRecord::Open {
                clientid,
                owner: owner.clone(),
                file,
                modes: Modes::of(1, 0),
                stateid: stateid.clone(),
                seqid: 5,
                answer: Some(OpenAnswer {
                    request: 0x0102030405060708,
                    before: 9,
                    after: 10,
                    atomic: true,
                    attrset: [0x10, 0x20],
                    snap: 11,
                    ino: 12,
                    synced: false,
                }),
            },
            b"\x03\x11\x22\x33\x44\x55\x66\x77\x88\0\0\0\x03own\
              the volume's ID.\x0a\x0b\x0c\x0d\x99\xaa\xbb\xcc\xdd\xee\xff\0\
              \0\x10\x01\x02\x03\x04abcdefghijkl\0\0\0\x05\x01\
              \x01\x02\x03\x04\x05\x06\x07\x08\0\0\0\0\0\0\0\x09\0\0\0\0\0\0\0\x0a\x01\
              \0\0\0\x10\0\0\0\x20\0\0\0\x0b\0\0\0\0\0\0\0\x0c\0",
        ),
        (
            StateLogRecord::Close {
                stateid: stateid.clone(),
                seqid: 6,
            },
            b"\x04\x01\x02\x03\x04abcdefghijkl\0\0\0\x06",
        ),
        (
            StateLogRecord::OpenDowngrade {
                stateid: stateid.clone(),
                share_access: 1,
                share_deny: 0,
                seqid: 7,
            },
            b"\x05\x01\x02\x03\x04abcdefghijkl\0\0\0\x01\0\0\0\0\0\0\0\x07",
        ),
        (
            // The owner has the lock and no range.
            StateLogRecord::Lock(LockRecord {
                clientid,
                owner: owner.clone(),
                file,
                offset: 0,
                length: 0,
                locktype: 1,
                stateid: stateid.clone(),
                seqid: 5,
                open: *b"mnopqrstuvwx",
            }),
            b"\x06\x11\x22\x33\x44\x55\x66\x77\x88\0\0\0\x03own\
              the volume's ID.\x0a\x0b\x0c\x0d\x99\xaa\xbb\xcc\xdd\xee\xff\0\
              \0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x01\
              \x01\x02\x03\x04abcdefghijkl\0\0\0\x05mnopqrstuvwx",
        ),
        (
            StateLogRecord::Lock(LockRecord {
                clientid,
                owner: owner.clone(),
                file,
                offset: 16,
                length: u64::MAX,
                locktype: 2,
                stateid: stateid.clone(),
                seqid: 5,
                open: *b"mnopqrstuvwx",
            }),
            b"\x06\x11\x22\x33\x44\x55\x66\x77\x88\0\0\0\x03own\
              the volume's ID.\x0a\x0b\x0c\x0d\x99\xaa\xbb\xcc\xdd\xee\xff\0\
              \0\0\0\0\0\0\0\x10\xff\xff\xff\xff\xff\xff\xff\xff\0\0\0\x02\
              \x01\x02\x03\x04abcdefghijkl\0\0\0\x05mnopqrstuvwx",
        ),
        (
            StateLogRecord::Unlock {
                stateid,
                offset: 1,
                length: 2,
                seqid: 3,
            },
            b"\x07\x01\x02\x03\x04abcdefghijkl\
              \0\0\0\0\0\0\0\x01\0\0\0\0\0\0\0\x02\0\0\0\x03",
        ),
        (
            StateLogRecord::ReleaseOwner { clientid, owner },
            b"\x08\x11\x22\x33\x44\x55\x66\x77\x88\0\0\0\x03own",
        ),
    ];
    assert_eq!(STATE_VERSION, 7);
    for (rec, bytes) in records {
        assert_eq!(rec.encode(), bytes, "{rec:?}");
        let (back, used) = StateLogRecord::decode(bytes).unwrap();
        assert_eq!(used, bytes.len());
        assert_eq!(format!("{back:?}"), format!("{rec:?}"));
        for cut in 0..bytes.len() {
            assert!(StateLogRecord::decode(&bytes[..cut]).is_none());
        }
    }
}

// --- Records of opens (item 4.4) ---

/// Applies the log of `from` to a new manager, as a replay and a standby do.
fn replayed(from: &StateManager) -> StateManager {
    let sm = StateManager::new();
    for (_, record) in from.log_since(1).unwrap().0 {
        sm.apply_record(&record);
    }
    sm
}

/// What is closed in the log stays closed after a replay, also if the state ID
/// changed before.
#[test]
fn a_replayed_log_ends_with_the_same_opens() {
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = |n, ino, access| sm.open(n, cid, b"o".to_vec(), key(ino), access, 0, false);
    open(1, 1, 1).unwrap();
    let a = open(2, 1, 3).unwrap().stateid;
    let b = open(3, 2, 3).unwrap().stateid;
    let a = sm.open_downgrade(&a, 4, 1, 0).unwrap();
    let other = replayed(&sm);
    let (ours, theirs) = (sm.find_open(&a).unwrap(), other.find_open(&a).unwrap());
    assert_eq!(format!("{ours:?}"), format!("{theirs:?}"));
    sm.close(&a, 5).unwrap();
    let other = replayed(&sm);
    assert!(other.find_open(&a).is_none() && other.find_open(&b).is_some());
    sm.close(&b, 6).unwrap();
    assert!(!replayed(&sm).client_has_state(cid));
}

/// OPEN_DOWNGRADE changes the state ID that CLOSE then names.
#[test]
fn a_replay_closes_what_was_downgraded() {
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let sid = open_one(&sm, cid, 1).unwrap();
    let sid = sm.open_downgrade(&sid, 2, 3, 0).unwrap();
    sm.close(&sid, 3).unwrap();
    assert!(!replayed(&sm).client_has_state(cid));
}

/// Taking an open back runs on the thread that answers all clients. It costs
/// the same however many others there are.
#[test]
fn taking_an_open_back_does_not_search() {
    let sm = StateManager::new();
    let clients: Vec<u64> = (0..200u8).map(|n| client(&sm, [n; 8], vec![n])).collect();
    let cost = |sm: &StateManager| {
        let take_back = |i: u64| {
            let owner = b"back".to_vec();
            let open = sm.open(1, clients[0], owner, key(1 << 40 | i), 3, 0, false);
            let id = open.unwrap().stateid;
            let start = Instant::now();
            assert!(forget(&sm, &id));
            start.elapsed()
        };
        (0..200).map(take_back).min().unwrap()
    };
    let empty = cost(&sm);
    // Without the check for conflicts, which is not what this is about.
    begin_grace(&sm, LEASE_DURATION);
    for i in 0..100_000u64 {
        let cid = clients[i as usize % clients.len()];
        let owner = i.to_be_bytes().to_vec();
        sm.open(1, cid, owner, key(i), 3, 0, true).unwrap();
    }
    assert!(sm.end_grace(&VOL));
    let full = cost(&sm);
    let most = empty * 20 + Duration::from_micros(20);
    assert!(full <= most, "{empty:?} without others, {full:?} with");
}

/// A file that takes nothing until somebody reads `out`: a pipe that is full.
#[cfg(unix)]
struct StuckFile {
    path: std::path::PathBuf,
    out: std::fs::File,
}

#[cfg(unix)]
impl StuckFile {
    fn new(name: &str) -> StuckFile {
        use std::io::Write;
        use std::os::unix::{ffi::OsStrExt, fs::OpenOptionsExt};
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("churnfs-{name}-{pid}.fifo"));
        let _ = std::fs::remove_file(&path);
        let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c` is a path that ends with a zero.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        let open = |flags| {
            let mut o = std::fs::OpenOptions::new();
            o.read(true).write(true).custom_flags(flags);
            o.open(&path).unwrap()
        };
        let (out, mut fill) = (open(0), open(libc::O_NONBLOCK));
        for size in [4096, 1] {
            while fill.write(&vec![0; size]).is_ok() {}
        }
        StuckFile { path, out }
    }
}

#[cfg(unix)]
impl Drop for StuckFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Nor does it wait for the disk of `--state-wal`, which everybody else would
/// then wait for too.
#[cfg(unix)]
#[test]
fn taking_an_open_back_does_not_wait_for_the_wal() {
    use std::io::Read;
    let sm = Arc::new(StateManager::new());
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let id = open_one(&sm, cid, 1).unwrap();
    let mut stuck = StuckFile::new("back");
    sm.set_wal(crate::state_wal::StateWal::open(&stuck.path).unwrap().0);
    let (tx, done) = std::sync::mpsc::channel();
    let back = Arc::clone(&sm);
    std::thread::spawn(move || tx.send(forget(&back, &id)));
    let went_back = done.recv_timeout(Duration::from_secs(5));
    // Lets the file go on.
    std::thread::spawn(move || {
        let mut buf = [0; 4096];
        while stuck.out.read(&mut buf).is_ok() {}
    });
    assert_eq!(went_back, Ok(true));
    assert!(!sm.client_has_state(cid));
}

/// The opens of `file`: client, access and deny.
fn modes(sm: &StateManager, file: FileKey) -> Vec<(u64, u32, u32)> {
    let opens = sm.opens_of(&file.volume).into_iter();
    let of_file = opens.filter(|o| o.file == file);
    of_file
        .map(|o| (o.clientid, o.share_access, o.share_deny))
        .collect()
}

fn exclude_each_other(opens: &[(u64, u32, u32)]) -> bool {
    let conflict = |a: &(u64, u32, u32), b: &(u64, u32, u32)| a.1 & b.2 != 0 || a.2 & b.1 != 0;
    let others = |i: usize| opens.iter().skip(i + 1);
    (0..opens.len()).any(|i| others(i).any(|o| conflict(&opens[i], o)))
}

/// Clients open, downgrade, close and lose the same file at random. Returns
/// whether two of them ever had it with modes that exclude each other.
fn race_for_one_file(sm: &Arc<StateManager>, rounds: u32) -> bool {
    // What each thread has been granted and not given up yet.
    let held: Arc<Mutex<HashMap<u8, (u64, u32, u32)>>> = Arc::default();
    let broken = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let start = Arc::new(std::sync::Barrier::new(6));
    let threads: Vec<_> = (0..6u8)
        .map(|t| {
            let (sm, held, broken) = (Arc::clone(sm), Arc::clone(&held), Arc::clone(&broken));
            let start = Arc::clone(&start);
            std::thread::spawn(move || {
                let mut seed = 0x9e37_79b9u64 * (t as u64 + 1);
                let mut rand = move |n: u64| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    seed % n
                };
                let mut cid = client(&sm, [0; 8], vec![t]);
                let mut n = 0;
                start.wait();
                for round in 0..rounds {
                    if broken.load(Ordering::Relaxed) {
                        return;
                    }
                    let (access, deny) = (1 + rand(3) as u32, rand(4) as u32);
                    // Less first, so that OPEN_DOWNGRADE has something to go
                    // back to.
                    let low = if access == 3 { 1 } else { access };
                    n += 1;
                    let open = |n, access, deny| {
                        sm.open(n, cid, b"o".to_vec(), key(1), access, deny, false)
                    };
                    let Ok(first) = open(n, low, 0) else {
                        continue;
                    };
                    n += 1;
                    let more = open(n, access, deny);
                    let (access, deny) = if more.is_ok() {
                        (access, deny)
                    } else {
                        (low, 0)
                    };
                    let conflict = {
                        let mut held = held.lock().unwrap();
                        held.insert(t, (cid, access, deny));
                        let all: Vec<_> = held.values().copied().collect();
                        exclude_each_other(&all)
                    };
                    if conflict {
                        broken.store(true, Ordering::Relaxed);
                        return;
                    }
                    let mut id = more.as_ref().unwrap_or(&first).stateid.clone();
                    if more.is_ok() && rand(2) == 0 {
                        held.lock().unwrap().insert(t, (cid, low, 0));
                        n += 1;
                        id = sm.open_downgrade(&id, n, low, 0).unwrap();
                    }
                    // Given up before the others can have it.
                    held.lock().unwrap().remove(&t);
                    match rand(8) {
                        0 => {
                            sm.end_lease(cid);
                            if rand(2) == 0 {
                                sm.reap_expired();
                            }
                            let verifier = (round as u64 + 1).to_be_bytes();
                            cid = client(&sm, verifier, vec![t]);
                        }
                        1 if more.is_err() => assert!(forget(&sm, &id)),
                        _ => {
                            n += 1;
                            sm.close(&id, n).unwrap();
                        }
                    }
                }
            })
        })
        .collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
    broken.load(Ordering::Relaxed)
}

/// No open is granted against the modes of another one, and a standby that has
/// any part of the log never sees two that exclude each other.
#[test]
fn a_race_for_a_file_has_one_winner() {
    let sm = Arc::new(StateManager::new());
    sm.keep_log();
    assert!(!race_for_one_file(&sm, 5_000));
    agrees_with_itself(&sm);
    let standby = StateManager::new();
    for (seq, record) in sm.log_since(1).unwrap().0 {
        standby.apply_record(&record);
        let opens = modes(&standby, key(1));
        assert!(!exclude_each_other(&opens), "{seq} {record:?}: {opens:?}");
    }
    agrees_with_itself(&standby);
    let (mut ours, mut theirs) = (modes(&sm, key(1)), modes(&standby, key(1)));
    ours.sort();
    theirs.sort();
    assert_eq!(ours, theirs);

    // The test finds it if the file is released between check and record.
    let sm = Arc::new(StateManager::new());
    sm.opens.gap.store(true, Ordering::Relaxed);
    assert!(race_for_one_file(&sm, 1_000_000));
}

/// The client that holds a file is removed, but its opens are still in the
/// tables: they are in nobody's way, and nothing stays of them.
#[test]
fn opens_of_a_client_that_is_gone_do_not_count() {
    let sm = StateManager::new();
    let (gone, next) = (
        client(&sm, [1; 8], b"x".to_vec()),
        client(&sm, [1; 8], b"y".to_vec()),
    );
    for i in 0..10 {
        sm.open(i / 3, gone, vec![i as u8 % 3], key(i as u64), 3, 3, false)
            .unwrap();
    }
    let closed = sm.open(11, gone, b"c".to_vec(), key(99), 3, 3, false);
    sm.close(&closed.unwrap().stateid, 12).unwrap();
    let held = {
        let mut names = sm.names.lock().unwrap();
        StateManager::take_out(&mut names, &mut sm.bucket(gone), gone)
    };
    assert_eq!(sm.opens_of(&key(1).volume).len(), 0);
    let open = |ino| sm.open(1, next, b"o".to_vec(), key(ino), 3, 3, false);
    assert!(is_shared(&sm, next, b"o", 3, (3, 3)));
    let a = open(4).unwrap().stateid;
    sm.sweep(gone, held);
    agrees_with_itself(&sm);
    assert_eq!(modes(&sm, key(4)), [(next, 3, 3)]);
    sm.close(&a, 2).unwrap();
    assert!(!sm.has_opens(&key(4).volume));
}

/// A client whose lease is over keeps its open until somebody wants the file.
#[test]
fn an_expired_client_gives_way() {
    let sm = StateManager::new();
    let (old, new) = (
        client(&sm, [1; 8], b"x".to_vec()),
        client(&sm, [1; 8], b"y".to_vec()),
    );
    for owner in [b"o1", b"o2"] {
        sm.open(1, old, owner.to_vec(), key(1), 1, 2, false)
            .unwrap();
    }
    assert!(!is_shared(&sm, new, b"o", 1, (2, 0)));
    sm.end_lease(old);
    assert!(is_shared(&sm, new, b"o", 1, (2, 0)));
    sm.open(1, new, b"o".to_vec(), key(1), 2, 0, false).unwrap();
    assert!(!sm.client_has_state(old));
    agrees_with_itself(&sm);
}

/// Nothing is kept for a volume without opens, and the opens of one are found
/// by its ID.
#[test]
fn opens_are_found_by_volume() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let file = |volume: u8, ino| FileKey::live([volume; 16], ino);
    let mut ids = Vec::new();
    for volume in 0..200u8 {
        for ino in [0, 5, u64::MAX] {
            let f = file(volume, ino);
            let n = ids.len() as u32 + 1;
            let o = sm.open(n, cid, b"o".to_vec(), f, 3, 0, false).unwrap();
            ids.push(o.stateid);
        }
    }
    for volume in 0..200u8 {
        let opens = sm.opens_of(&[volume; 16]);
        let inos: Vec<u64> = opens.iter().map(|o| o.file.ino).collect();
        assert_eq!(inos, [0, 5, u64::MAX]);
        assert!(opens.iter().all(|o| o.file.volume == [volume; 16]));
    }
    assert!(!sm.has_opens(&[200; 16]) && sm.opens_of(&[200; 16]).is_empty());
    for (i, id) in ids.iter().enumerate() {
        assert!(sm.has_opens(&[(i / 3) as u8; 16]));
        sm.close(id, 601 + i as u32).unwrap();
        assert_eq!(sm.has_opens(&[(i / 3) as u8; 16]), i % 3 < 2);
    }
    // Only the last CLOSE can come again.
    assert_eq!(sm.opens.count(), (0, 1));
    agrees_with_itself(&sm);
}

/// Of the owners without an open, a client keeps the newest ones, so that the
/// server knows a repetition of their last CLOSE.
#[test]
fn few_idle_owners_are_kept() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let owners = 0..500u32;
    let close = |id: &StateId| sm.close(id, 2);
    let ids: Vec<StateId> = owners
        .map(|i| {
            let owner = i.to_be_bytes().to_vec();
            let o = sm.open(1, cid, owner, key(1), 3, 0, false).unwrap();
            close(&o.stateid).unwrap();
            o.stateid
        })
        .collect();
    agrees_with_itself(&sm);
    assert_eq!(sm.opens.count(), (0, 128));
    for (i, id) in ids.iter().enumerate() {
        let want = match i < 500 - 128 {
            true => Err(NfsError::Status(NFS4ERR_EXPIRED)),
            false => Ok(()),
        };
        assert_eq!(close(id), want, "{i}");
    }
    sm.end_lease(cid);
    sm.reap_expired();
    assert_eq!(sm.opens.count(), (0, 0));
}

/// The numbers of an owner and of a state ID go on after the largest.
#[test]
fn sequence_numbers_wrap() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = |n| sm.open(n, cid, b"o".to_vec(), key(1), 3, 0, false);
    let id = open(u32::MAX - 1).unwrap().stateid;
    let bad = Err(NfsError::Status(NFS4ERR_BAD_SEQID));
    assert_eq!(sm.close(&id, u32::MAX - 2), bad);
    let id = sm.open_downgrade(&id, u32::MAX, 3, 0).unwrap();
    assert_eq!(sm.close(&id, u32::MAX), bad);
    assert_eq!(sm.close(&id, u32::MAX - 1), bad);
    sm.close(&id, 0).unwrap();
    sm.close(&id, 0).unwrap();

    let other = open(1).unwrap().stateid.other;
    let set = |seqid| {
        sm.apply_downgrade(&StateId { seqid, other }, 3, 0, 1);
        StateId { seqid, other }
    };
    let last = set(u32::MAX);
    let first = open(2).unwrap().stateid;
    // 0 is that of a new open, which may be taken back.
    assert_eq!(first, StateId { seqid: 1, other });
    let old = Err(NfsError::Status(NFS4ERR_OLD_STATEID));
    assert_eq!(sm.close(&last, 3), old);
    sm.close(&first, 3).unwrap();
}

/// A planned move: what an owner has open, its number and a step that the
/// client may repeat are known at the next node.
#[test]
fn a_moved_owner_goes_on() {
    let a = StateManager::new();
    let cid = client(&a, [1; 8], b"x".to_vec());
    let open = |n, ino| a.open(n, cid, b"o".to_vec(), key(ino), 3, 0, false);
    let (x, y, z) = (
        open(7, 1).unwrap(),
        open(8, 2).unwrap(),
        open(9, 3).unwrap(),
    );
    let down = a.open_downgrade(&x.stateid, 10, 3, 0).unwrap();

    let b = StateManager::new();
    b.import_records(&a.export_records());
    agrees_with_itself(&b);
    assert_eq!(b.open_downgrade(&x.stateid, 10, 3, 0).unwrap(), down);
    let bad = Err(NfsError::Status(NFS4ERR_BAD_SEQID));
    for id in [&down, &y.stateid, &z.stateid] {
        assert_eq!(b.close(id, 10), bad);
    }
    // Once more, with what was done here.
    b.close(&down, 11).unwrap();
    let c = StateManager::new();
    c.import_records(&b.export_records());
    c.close(&y.stateid, 12).unwrap();
    c.close(&y.stateid, 12).unwrap();
    c.close(&z.stateid, 13).unwrap();
    assert!(!c.client_has_state(cid));
    agrees_with_itself(&c);
}

/// What a step of the owner `no` of client `cid` is told before it runs.
fn told(begun: &Begun) -> &'static str {
    match begun {
        Begun::Unknown => "unknown",
        Begun::Run(_) => "runs",
        Begun::Again(_) => "again",
        Begun::Refused => "refused",
        Begun::Busy => "busy",
    }
}

/// The table at the top of `steps`, line by line, with numbers that wrap.
#[test]
fn the_number_of_a_step_decides() {
    for l in [5, u32::MAX - 1, u32::MAX, 0] {
        let sm = StateManager::new();
        sm.keep_log();
        let cid = client(&sm, [1; 8], b"x".to_vec());
        let name = StepOwner::Name {
            client: cid,
            owner: b"o",
        };
        let at = |d: i32| l.wrapping_add(d as u32);
        // An OPEN with request ID 1, and the answers for the numbers around L.
        let around = |sm: &StateManager, request| {
            [-2, -1, 0, 1, 2, 3].map(|d| {
                let begun = sm.begin_step(name, at(d), Asked::Open(request));
                let told = told(&begun);
                // The state is as before.
                if let Begun::Run(mut step) = begun {
                    step.undo();
                }
                told
            })
        };
        // Nobody knows the owner, before and after a step that failed.
        assert_eq!(around(&sm, 1), ["runs"; 6]);
        drop(sm.begin_step(name, at(0), Asked::Open(1)));
        assert_eq!(around(&sm, 1), ["runs"; 6]);

        let open = |sm: &StateManager, n| {
            let begun = sm.begin_step(name, n, Asked::Open(1));
            let Begun::Run(step) = begun else {
                panic!("{}", told(&begun))
            };
            let args = OpenArgs {
                client: cid,
                owner: b"o",
                file: key(1),
                access: 3,
                deny: 0,
                claim: Claim::Name,
            };
            let open = sm.reserve(Some(&step), args).unwrap();
            open.confirm(Some(step), OpenAnswer::default()).unwrap()
        };
        open(&sm, at(0));
        let (no, yes) = ("refused", "runs");
        // It succeeded: with the same request, and with another.
        assert_eq!(around(&sm, 1), [no, no, "again", yes, no, no]);
        assert_eq!(around(&sm, 2), [no, no, no, yes, no, no]);
        // It came by a log or a move.
        let moved = StateManager::new();
        moved.import_records(&sm.export_records());
        for next in [replayed(&sm), moved] {
            assert_eq!(around(&next, 1), [no, no, "again", yes, yes, yes]);
            assert_eq!(around(&next, 2), [no, no, no, yes, yes, yes]);
            // Until the first step there, also one that fails.
            drop(next.begin_step(name, at(3), Asked::Open(2)));
            assert_eq!(around(&next, 2), [no, no, no, no, no, yes]);
        }
        // A step under way, whatever the other asks for.
        let begun = sm.begin_step(name, at(1), Asked::Open(2));
        assert_eq!(around(&sm, 1), ["busy"; 6]);
        assert_eq!(around(&sm, 2), ["busy"; 6]);
        agrees_with_itself(&sm);
        // It failed: the same number, or the next one.
        drop(begun);
        assert_eq!(around(&sm, 2), [no, no, no, yes, yes, no]);
        drop(sm.begin_step(name, at(2), Asked::Open(2)));
        assert_eq!(around(&sm, 2), [no, no, no, no, yes, yes]);
        agrees_with_itself(&sm);
    }
}

/// The modes that OPEN_DOWNGRADE may name are those of some of the OPENs
/// together, and what it leaves is their union: all sets of up to three OPENs
/// against a plain list.
#[test]
fn open_downgrade_goes_back_to_what_was_opened() {
    let pairs: Vec<(u32, u32)> = (1..4).flat_map(|a| (0..4).map(move |d| (a, d))).collect();
    let all = |opens: &[(u32, u32)]| {
        let add = |all: (u32, u32), o: &(u32, u32)| (all.0 | o.0, all.1 | o.1);
        opens.iter().fold((0, 0), add)
    };
    for i in 0..12 * 12 * 12 {
        let opens = [pairs[i % 12], pairs[i / 12 % 12], pairs[i / 144]];
        let modes = opens.iter().map(|(a, d)| Modes::of(*a, *d));
        let modes = modes.reduce(Modes::with).unwrap();
        assert_eq!((modes.access(), modes.deny()), all(&opens));
        for to in &pairs {
            let fits = |o: &&(u32, u32)| o.0 & !to.0 == 0 && o.1 & !to.1 == 0;
            let left: Vec<(u32, u32)> = opens.iter().filter(fits).copied().collect();
            let want = (!left.is_empty() && all(&left) == *to).then(|| {
                let left = left.iter().map(|(a, d)| Modes::of(*a, *d));
                left.reduce(Modes::with).unwrap()
            });
            assert_eq!(modes.down_to(to.0, to.1), want, "{opens:?} to {to:?}");
        }
    }
}

/// Random steps of a few owners against plain tables, with failures,
/// repetitions and wrong numbers; the log and a move give the same at each
/// step.
#[test]
fn opens_follow_their_owners() {
    /// What a step asks for; an open by its state ID.
    #[derive(Clone, Debug, PartialEq)]
    enum Ask {
        Open(u64, u32, u32),
        Close([u8; 12]),
        Downgrade([u8; 12], u32, u32),
        Lock([u8; 12], u64),
    }
    #[derive(Clone, Debug)]
    struct Model {
        owner: usize,
        ino: u64,
        id: StateId,
        pairs: Vec<(u32, u32)>,
    }
    impl Model {
        fn modes(&self) -> (u32, u32) {
            let add = |all: (u32, u32), o: &(u32, u32)| (all.0 | o.0, all.1 | o.1);
            self.pairs.iter().fold((0, 0), add)
        }
    }
    /// The last step of an owner. `done`: it succeeded, with this answer.
    #[derive(Clone, Debug, Default)]
    struct Steps {
        known: bool,
        n: u32,
        done: Option<(Ask, Option<StateId>)>,
        loose: bool,
    }
    impl Steps {
        fn verdict(&self, n: u32, ask: &Ask) -> &'static str {
            match n.wrapping_sub(self.n) as i32 {
                _ if !self.known => "runs",
                0 if self.done.is_none() => "runs",
                0 if self.done.as_ref().unwrap().0 == *ask => "again",
                1 => "runs",
                2.. if self.loose => "runs",
                _ => "refused",
            }
        }
    }
    let mut seed = 7u64;
    let mut rand = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let mut seen: HashMap<&str, u32> = HashMap::new();
    for round in 0..400u32 {
        let mut sm = StateManager::new();
        sm.keep_log();
        let clients = [1u8, 2].map(|n| client(&sm, [n; 8], vec![n]));
        // Two owners of each client: as they are, and as the log has them.
        let mut steps: [Steps; 4] = Default::default();
        let mut logged = steps.clone();
        let mut opens: Vec<Model> = Vec::new();
        for turn in 0..80u32 {
            let owner = rand(4) as usize;
            let (cid, name) = (clients[owner / 2], vec![owner as u8 % 2]);
            let own: Vec<usize> = (0..opens.len())
                .filter(|i| opens[*i].owner == owner)
                .collect();
            if rand(8) == 0 {
                // A replay and a move know the same.
                let log = replayed(&sm);
                let moved = StateManager::new();
                moved.import_records(&sm.export_records());
                for (next, steps) in [(&log, &logged), (&moved, &steps)] {
                    agrees_with_itself(next);
                    assert_eq!(next.opens_of(&key(1).volume).len(), opens.len());
                    for o in &opens {
                        let r = next.find_open(&o.id).expect("lost");
                        assert_eq!((r.share_access, r.share_deny), o.modes());
                        assert_eq!(r.seqid, steps[o.owner].n);
                    }
                }
                if rand(2) == 0 {
                    // Goes on there, with a log that begins with what came.
                    let records: Vec<_> = if rand(2) == 0 {
                        steps = logged.clone();
                        let (all, _) = sm.log_since(1).unwrap();
                        all.into_iter().map(|(_, r)| r).collect()
                    } else {
                        // An owner without an open does not move, and a last
                        // step that is not about one is not known.
                        for (i, s) in steps.iter_mut().enumerate() {
                            s.known = opens.iter().any(|o| o.owner == i);
                            let moves = |a: &Ask| matches!(a, Ask::Open(..) | Ask::Downgrade(..));
                            s.done.take_if(|(ask, _)| !moves(ask));
                        }
                        sm.export_records()
                    };
                    steps.iter_mut().for_each(|s| s.loose = true);
                    logged = steps.clone();
                    sm = StateManager::new();
                    sm.keep_log();
                    for r in records {
                        sm.apply_record(&r);
                        let _ = sm.log_append(r);
                    }
                }
                continue;
            }

            // Any step, or the last one again.
            let last = steps[owner].done.as_ref().map(|(ask, _)| ask.clone());
            let of = |r: u64| {
                own.get(r as usize % own.len().max(1))
                    .map(|i| opens[*i].clone())
            };
            let (access, deny) = (1 + rand(3) as u32, rand(8).saturating_sub(4) as u32);
            let ask = match (rand(10), last, of(rand(9))) {
                (0..=2, Some(last), _) => last,
                (3..=5, _, _) | (_, _, None) => Ask::Open(rand(3), access, deny),
                (6, _, Some(o)) => Ask::Close(o.id.other),
                (7, _, Some(o)) => Ask::Lock(o.id.other, rand(3)),
                (_, _, Some(o)) => Ask::Downgrade(o.id.other, access, deny),
            };
            let n = match steps[owner].known {
                true => steps[owner]
                    .n
                    .wrapping_add([0, 0, 1, 1, 1, 1, 2, u32::MAX][rand(8) as usize]),
                false => [1, 7, u32::MAX - 1, u32::MAX, 0][rand(5) as usize],
            };
            let open = match &ask {
                Ask::Open(ino, ..) => own.iter().find(|i| opens[**i].ino == *ino),
                Ask::Close(id) | Ask::Downgrade(id, ..) | Ask::Lock(id, _) => {
                    own.iter().find(|i| opens[**i].id.other == *id)
                }
            }
            .copied();
            let id = match (&ask, open) {
                (Ask::Open(..), _) => StateId {
                    seqid: 0,
                    other: [0; 12],
                },
                (_, Some(i)) => opens[i].id.clone(),
                (Ask::Close(other) | Ask::Downgrade(other, ..) | Ask::Lock(other, _), None) => {
                    StateId {
                        seqid: 0,
                        other: *other,
                    }
                }
            };
            let who = match &ask {
                Ask::Open(..) => StepOwner::Name {
                    client: cid,
                    owner: &name,
                },
                _ => StepOwner::Of(&id),
            };
            let asked = match &ask {
                Ask::Open(ino, a, d) => Asked::Open(ino << 8 | (a << 4 | d) as u64),
                Ask::Close(other) => Asked::Close(*other),
                Ask::Downgrade(other, a, d) => Asked::Downgrade(*other, *a, *d),
                Ask::Lock(other, r) => Asked::Lock(request_id(other) ^ r),
            };
            let begun = sm.begin_step(who, n, asked);
            let want = steps[owner].verdict(n, &ask);
            *seen.entry(want).or_default() += 1;
            assert_eq!(told(&begun), want, "{ask:?} {n} after {:?}", steps[owner]);
            let step = match begun {
                Begun::Run(step) => step,
                Begun::Again(answer) => {
                    let first = &steps[owner].done.as_ref().unwrap().1;
                    let again = match answer {
                        Answer::Open(o) => Some(o.0.id),
                        Answer::Closed => None,
                        Answer::State(id) => Some(id),
                    };
                    assert_eq!(again, *first);
                    continue;
                }
                _ => continue,
            };
            // Meanwhile nobody else comes in between.
            assert_eq!(told(&sm.begin_step(who, n, asked)), "busy");
            agrees_with_itself(&sm);
            let conflict = |a: u32, d: u32, m: (u32, u32)| a & m.1 != 0 || d & m.0 != 0;
            // None: it fails.
            let mut done: Option<Option<StateId>> = None;
            let fails = rand(6) == 0;
            match &ask {
                _ if fails => drop(step),
                Ask::Open(ino, a, d) => {
                    let args = OpenArgs {
                        client: cid,
                        owner: &name,
                        file: key(*ino),
                        access: *a,
                        deny: *d,
                        claim: Claim::Name,
                    };
                    let refused = opens
                        .iter()
                        .any(|o| o.ino == *ino && conflict(*a, *d, o.modes()));
                    let open_now = sm.reserve(Some(&step), args);
                    assert_eq!(open_now.is_err(), refused);
                    match open_now {
                        Err(e) => {
                            assert_eq!(e, NfsError::Status(NFS4ERR_SHARE_DENIED));
                            drop(step);
                        }
                        // It fails after the entry was made.
                        Ok(_) if rand(6) == 0 => drop(step),
                        Ok(r) => {
                            let opened = r.confirm(Some(step), OpenAnswer::default()).unwrap();
                            if rand(5) == 0 {
                                // Its commit failed, and somebody else waited
                                // for that too.
                                assert!(sm.take_back(&opened));
                                assert!(!sm.take_back(&opened));
                                // The log has both.
                                logged[owner].known = true;
                                logged[owner].n = n;
                                logged[owner].done = None;
                                logged[owner].loose = false;
                                steps[owner].known = true;
                            } else {
                                done = Some(Some(opened.id.clone()));
                                match open {
                                    Some(i) => {
                                        let o = &mut opens[i];
                                        assert_eq!(opened.id.other, o.id.other);
                                        assert_eq!(opened.id.seqid, o.id.seqid + 1);
                                        (o.id, _) = (opened.id, o.pairs.push((*a, *d)));
                                    }
                                    None => opens.push(Model {
                                        owner,
                                        ino: *ino,
                                        id: opened.id,
                                        pairs: vec![(*a, *d)],
                                    }),
                                }
                            }
                        }
                    }
                }
                Ask::Close(_) => {
                    let closed = sm.do_close(Some(step), &id);
                    assert_eq!(closed.is_ok(), open.is_some());
                    if let Some(i) = open {
                        opens.remove(i);
                        done = Some(None);
                    }
                }
                Ask::Downgrade(_, a, d) => {
                    let fits = |p: &(u32, u32)| p.0 & !a == 0 && p.1 & !d == 0;
                    let left = open.map(|i| {
                        let mut o = opens[i].clone();
                        o.pairs.retain(fits);
                        o
                    });
                    let left = left.filter(|o| !o.pairs.is_empty() && o.modes() == (*a, *d));
                    let down = sm.do_open_downgrade(Some(step), &id, *a, *d);
                    assert_eq!(down.is_ok(), left.is_some());
                    if let (Ok(id), Some(mut o)) = (down, left) {
                        assert_eq!(id.seqid, o.id.seqid + 1);
                        o.id = id.clone();
                        opens[open.unwrap()] = o;
                        done = Some(Some(id));
                    }
                }
                Ask::Lock(_, r) => {
                    let lock_owner = [round, turn, *r as u32].map(u32::to_be_bytes).concat();
                    // A byte of its own, with a type that the open allows.
                    let (ino, access) = open.map_or((0, 1), |i| (opens[i].ino, opens[i].modes().0));
                    let kind = if access & 1 != 0 { 1 } else { 2 };
                    let locker = new_owner(&id, &lock_owner, *r as u32);
                    let args = range(locker, key(ino), kind, 4 * turn as u64 + r, 1);
                    let got = sm.lock(Some(step), args);
                    assert_eq!(got.is_ok(), open.is_some());
                    done = got.ok().map(Some);
                }
            }
            let mut s = Steps {
                known: steps[owner].known || done.is_some(),
                n,
                done: done.map(|answer| (ask.clone(), answer)),
                loose: false,
            };
            if s.done.is_some() && !matches!(ask, Ask::Lock(..)) {
                logged[owner] = s.clone();
            }
            if !s.known {
                s = Steps::default();
            }
            steps[owner] = s;
            agrees_with_itself(&sm);
            assert_eq!(sm.opens_of(&key(1).volume).len(), opens.len());
            for o in &opens {
                let r = sm.find_open(&o.id).expect("lost");
                assert_eq!((r.share_access, r.share_deny), o.modes());
                assert_eq!(r.stateid, o.id);
                assert_eq!(r.seqid, steps[o.owner].n);
            }
        }
    }
    for what in ["runs", "again", "refused"] {
        assert!(seen[what] > 500, "{seen:?}");
    }
}

/// A client is removed and comes back with the same IDs, by a log or a move,
/// before its old opens are out of the tables.
#[test]
fn a_client_comes_back_while_its_opens_are_removed() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = |n, owner: &[u8], ino| {
        let o = sm.open(n, cid, owner.to_vec(), key(ino), 3, 0, false);
        o.unwrap().stateid
    };
    let (a, b) = (open(1, b"a", 1), open(1, b"b", 2));
    let all = sm.export_records();
    let lost = open(2, b"b", 3);
    let held = {
        let mut names = sm.names.lock().unwrap();
        StateManager::take_out(&mut names, &mut sm.bucket(cid), cid)
    };
    // In another order, so that the owners get other numbers.
    sm.import_records(&all[..1]);
    assert!(!sm.client_has_state(cid));
    for id in [&a, &b, &lost] {
        assert!(sm.find_open(id).is_none());
        assert_eq!(sm.close(id, 9), Err(NfsError::Status(NFS4ERR_EXPIRED)));
    }
    all[1..].iter().rev().for_each(|r| sm.apply_record(r));
    let new = open(3, b"b", 3);
    assert_ne!(new.other, lost.other);
    sm.sweep(cid, held);
    agrees_with_itself(&sm);
    assert!(sm.find_open(&lost).is_none());
    for (n, id) in [(2, &a), (4, &b), (5, &new)] {
        sm.close(id, n).unwrap();
    }
    agrees_with_itself(&sm);
}

/// A client whose OPEN waits for the store keeps what it has, also if its lease
/// ends meanwhile and others want its files.
#[test]
fn a_client_with_a_step_under_way_does_not_expire() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let other = client(&sm, [1; 8], b"y".to_vec());
    sm.open(1, cid, b"o".to_vec(), key(1), 3, 3, false).unwrap();
    let who = StepOwner::Name {
        client: cid,
        owner: b"o",
    };
    let begun = sm.begin_step(who, 2, Asked::Open(1));
    sm.end_lease(cid);
    sm.reap_expired();
    assert!(!is_shared(&sm, other, b"o", 1, (1, 0)));
    assert!(sm.client_has_state(cid));
    drop(begun);
    assert!(is_shared(&sm, other, b"o", 1, (1, 0)));
    assert!(!sm.client_has_state(cid));
    agrees_with_itself(&sm);
}

// --- Requests that name a client (item 4.9) ---

/// Whether the client has state once all whose lease is over are gone.
fn lives(sm: &StateManager, cid: u64) -> bool {
    sm.reap_expired();
    sm.client_has_state(cid)
}

/// A request with any state ID of a client keeps it until the last one ends,
/// and for a whole lease after that.
#[test]
fn a_use_keeps_the_client() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let lock = lock_at(&sm, cid, b"l", key(1), 2, 0, 9).unwrap();
    let no_range = lock_at(&sm, cid, b"m", key(1), 2, 20, 9).unwrap();
    let no_range = sm.unlock(None, &no_range, 0, u64::MAX).unwrap();
    let open = open_of(&sm, cid, key(1)).unwrap();
    let closed = sm.open(1, cid, b"o".to_vec(), key(2), 3, 0, false).unwrap();
    sm.close(&closed.stateid, 2).unwrap();
    // The number does not count: item 6.4 looks at it.
    let old = StateId {
        seqid: open.seqid.wrapping_sub(1),
        ..open.clone()
    };
    for id in [&open, &lock, &no_range, &closed.stateid, &old] {
        sm.end_lease(cid);
        let one = sm.use_state(id).expect("a known ID");
        let two = sm.use_client(cid).expect("a known client");
        sm.end_lease(cid);
        assert!(lives(&sm, cid));
        drop(one);
        sm.end_lease(cid);
        assert!(lives(&sm, cid), "one still runs");
        drop(two);
        assert!(lives(&sm, cid), "a whole lease follows");
    }
    sm.end_lease(cid);
    assert!(!lives(&sm, cid));
    assert!(sm.use_client(cid).is_none());
    let special = [0, 0xff].map(|byte| StateId {
        seqid: 0,
        other: [byte; 12],
    });
    for id in [&open, &lock, &special[0], &special[1]] {
        assert!(sm.use_state(id).is_none());
    }
}

/// The client confirms the same start again while a request of it runs.
#[test]
fn confirm_of_the_same_start_keeps_running_uses() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    open_of(&sm, cid, key(1)).unwrap();
    let runs = sm.use_client(cid).unwrap();
    assert_eq!(client(&sm, [1; 8], b"x".to_vec()), cid);
    sm.end_lease(cid);
    assert!(lives(&sm, cid));
    drop(runs);
    sm.end_lease(cid);
    assert!(!lives(&sm, cid));
}

/// A client that starts again loses its state at once, also while an old request
/// runs. The end of that one is nothing to the client after it, nor to the same
/// one if a move brings it back.
#[test]
fn a_new_start_ends_what_still_runs() {
    let sm = StateManager::new();
    let first = client(&sm, [1; 8], b"x".to_vec());
    let open = open_of(&sm, first, key(1)).unwrap();
    let records = sm.export_records();
    let runs = [(); 2].map(|_| sm.use_state(&open).unwrap());
    let second = client(&sm, [2; 8], b"x".to_vec());
    assert!(!sm.client_has_state(first));
    open_of(&sm, second, key(2)).unwrap();
    let [one, two] = runs;
    sm.end_lease(second);
    drop(one);
    assert!(!lives(&sm, second));

    sm.import_records(&records);
    assert_eq!(sm.uses_of(first), 0);
    let runs = sm.use_state(&open).unwrap();
    drop(two);
    assert_eq!(sm.uses_of(first), 1);
    drop(runs);
    sm.end_lease(first);
    assert!(!lives(&sm, first));
}

/// Opens that came by a move live by the use of the volume: the client renews
/// only the ID that it has here.
#[test]
fn moved_state_lives_by_its_use() {
    let from = StateManager::new();
    let moved = client(&from, [1; 8], b"x".to_vec());
    let open = open_of(&from, moved, key(1)).unwrap();
    let to = StateManager::new();
    let known = client(&to, [1; 8], b"x".to_vec());
    to.import_records(&from.export_records());
    to.end_lease(moved);
    to.end_lease(known);
    drop(to.use_state(&open).unwrap());
    assert!(lives(&to, moved));
    assert!(to.renew(known).is_err(), "the other ID was not used");
}

/// What item 4.10 does with two IDs of one client: one lease for both.
#[test]
fn records_can_share_a_lease() {
    let sm = StateManager::new();
    let known = client(&sm, [1; 8], b"x".to_vec());
    let moved = client(&sm, [1; 8], b"y".to_vec());
    let opens = [(known, 1), (moved, 2)].map(|(cid, ino)| open_of(&sm, cid, key(ino)).unwrap());
    let lease = Arc::clone(&sm.bucket(known).clients[&known].lease);
    let client = |b: &mut Bucket| b.clients.get_mut(&moved).unwrap().lease = lease;
    client(&mut sm.bucket(moved));
    let both = |live: bool| {
        sm.reap_expired();
        let have = [known, moved].map(|cid| sm.client_has_state(cid));
        assert_eq!(have, [live; 2]);
    };
    for cid in [known, moved] {
        sm.end_lease(known);
        sm.renew(cid).unwrap();
        both(true);
    }
    for open in &opens {
        let runs = sm.use_state(open).unwrap();
        sm.end_lease(known);
        both(true);
        drop(runs);
        both(true);
    }
    sm.end_lease(moved);
    both(false);
}

/// A READ must not wait for a lock that all clients share.
#[test]
fn a_use_takes_no_shared_lock() {
    let sm = Arc::new(StateManager::new());
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = open_of(&sm, cid, key(1)).unwrap();
    let held = (
        sm.names.lock().unwrap(),
        sm.bucket(cid + 1),
        sm.adopted.lock().unwrap(),
        sm.log.lock().unwrap(),
    );
    let (tx, rx) = std::sync::mpsc::channel();
    let other = Arc::clone(&sm);
    std::thread::spawn(move || {
        drop(other.use_state(&open).unwrap());
        let _ = tx.send(());
    });
    assert!(rx.recv_timeout(Duration::from_secs(60)).is_ok());
    drop(held);
}

/// Leases that end at once, and somebody who removes clients all the time.
#[test]
fn uses_and_the_reaper() {
    use std::sync::atomic::AtomicBool;
    /// Also after a panic, or the other thread never ends.
    struct Over<'a>(&'a AtomicBool);
    impl Drop for Over<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let sm = StateManager::new();
    let over = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            while !over.load(Ordering::Relaxed) {
                sm.reap_expired();
            }
        });
        let _over = Over(&over);
        let (mut uses, mut seqid) = (0, 0);
        while uses < 20_000 {
            sm.set_lease(Duration::from_secs(3600));
            let cid = client(&sm, [1; 8], b"x".to_vec());
            seqid += 1;
            let open = sm.open(seqid, cid, b"o".to_vec(), key(1), 3, 0, false);
            let open = open.unwrap().stateid;
            sm.set_lease(Duration::ZERO);
            while let Some(runs) = sm.use_state(&open) {
                assert!(sm.client_has_state(cid), "removed while a request runs");
                drop(runs);
                uses += 1;
                if uses % 100 == 0 {
                    sm.reap_expired();
                }
            }
        }
    });
    agrees_with_itself(&sm);
}

/// An OPEN is under way while its client goes, and comes back with the same ID
/// by a move: the OPEN fails and touches nothing of the new one.
#[test]
fn a_step_of_a_client_that_was_replaced_changes_nothing() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let args = |ino| OpenArgs {
        client: cid,
        owner: b"o",
        file: key(ino),
        access: 3,
        deny: 0,
        claim: Claim::Name,
    };
    let begin = |sm| {
        let who = StepOwner::Name {
            client: cid,
            owner: b"o",
        };
        let begun = StateManager::begin_step(sm, who, 7, Asked::Open(1));
        let Begun::Run(step) = begun else {
            panic!("{}", told(&begun))
        };
        step
    };
    let (early, late) = (begin(&sm), 9);
    let reserved = sm.reserve(Some(&early), args(1)).unwrap();
    let all = {
        let elsewhere = StateManager::new();
        elsewhere.import_records(&sm.export_records());
        let open = elsewhere.open(late, cid, b"o".to_vec(), key(2), 3, 0, false);
        open.unwrap();
        elsewhere.export_records()
    };
    let held = {
        let mut names = sm.names.lock().unwrap();
        StateManager::take_out(&mut names, &mut sm.bucket(cid), cid)
    };
    sm.sweep(cid, held);
    sm.import_records(&all);
    let gone = Err(NfsError::Status(NFS4ERR_EXPIRED));
    assert_eq!(sm.reserve(Some(&early), args(3)).map(drop), gone);
    let answer = OpenAnswer::default();
    assert_eq!(reserved.confirm(Some(early), answer).map(drop), gone);
    agrees_with_itself(&sm);
    let opens = sm.opens_of(&key(2).volume);
    assert_eq!(
        (opens.len(), opens[0].file, opens[0].seqid),
        (1, key(2), late)
    );
}

// --- Byte-range locks (item 4.6) ---

/// Random LOCKs, LOCKUs, CLOSEs and releases against a table of bytes, where the
/// last one stands for all behind it. A LOCKT before each LOCK says what that gets
/// and changes nothing. At each step a replay of the log has the same locks, and so
/// has the next node after a move.
#[test]
fn locks_follow_a_table_of_bytes() {
    const BYTES: u64 = 24;
    type Bytes = [u32; BYTES as usize + 1];
    /// The state ID of a lock, its bytes, and the open owner whose open it goes
    /// with. By owner, of which each client has two, and file.
    type Table = HashMap<(usize, usize), (StateId, Bytes, usize)>;
    let covers = |offset: u64, length: u64| {
        let end = offset.saturating_add(length).min(BYTES + 1);
        offset as usize..end as usize
    };
    let files = [key(1), FileKey::live([8; 16], 1)];
    let mut seed = 3u64;
    let mut rand = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let all = |sm: &StateManager| -> Vec<LockRecord> {
        let mut all: Vec<_> = files.iter().flat_map(|f| sm.locks_of(&f.volume)).collect();
        all.sort_by_key(|l| (l.stateid.other, l.offset));
        all
    };
    let mut seen: HashMap<&str, u32> = HashMap::new();
    for _ in 0..200 {
        let mut sm = StateManager::new();
        sm.keep_log();
        let (mut standby, mut followed) = (StateManager::new(), 1);
        let mut starts = 0;
        let mut start = |sm: &StateManager, n: u8| {
            starts += 1;
            client(sm, [starts; 8], vec![n])
        };
        let mut clients = [0, 1, 2].map(|n| start(&sm, n));
        // An open owner and a lock owner have the same name. The number of the
        // last step of each, and for lock owners that of the last one in the log.
        let (mut of_opens, mut of_locks, mut logged) = ([0u32; 6], [0u32; 6], [0u32; 6]);
        let mut opens: HashMap<(usize, usize), StateId> = HashMap::new();
        let mut table = Table::new();
        // A client whose lease has ended, while its locks are still there.
        let mut late: Option<usize> = None;
        for _ in 0..130 {
            let owner = match late {
                Some(gone) => (2 * gone + 2) % 6,
                None => rand(6) as usize,
            };
            let (cid, name) = (clients[owner / 2], [owner as u8 % 2]);
            let f = rand(2) as usize;
            let mut offset = rand(BYTES);
            let mut length = match rand(4) {
                0 => u64::MAX,
                _ => 1 + rand(BYTES - offset),
            };
            if late.is_some() {
                (offset, length) = (0, u64::MAX);
            }
            let bytes = covers(offset, length);
            let action = match late {
                Some(_) => 0,
                None => rand(26),
            };
            match action {
                0..=11 => {
                    let kind = 1 + rand(2) as u32;
                    let conflicts = |((o, g), (_, has, _)): (&(usize, usize), &_)| {
                        let has: &Bytes = has;
                        let both = |b: &u32| *b != 0 && (*b == 2 || kind == 2);
                        *o != owner && *g == f && has[bytes.clone()].iter().any(both)
                    };
                    let refused = table.iter().any(conflicts);
                    // A LOCK finds the expired client itself if nobody asked.
                    let asked = (late.is_none() || rand(2) == 0).then(|| {
                        let held = |sm: &StateManager| {
                            (sm.log_next_seq(), format!("{:?}", sm.export_records()))
                        };
                        let before = held(&sm);
                        let asked = sm.test_lock(cid, &name, files[f], kind, offset, length);
                        assert!(late.is_some() || held(&sm) == before);
                        asked
                    });
                    let known = table.get(&(owner, f)).cloned();
                    let known = known.filter(|_| rand(2) == 0);
                    let mut via = None;
                    let got = if let Some((id, ..)) = &known {
                        let n = of_locks[owner].wrapping_add(1);
                        of_locks[owner] = n;
                        let lock = |id: &StateId| {
                            let locker = Locker::Existing(id);
                            sm.lock_step(n, range(locker, files[f], kind, offset, length))
                        };
                        let with = |d: u32| StateId {
                            seqid: id.seqid.wrapping_add(d),
                            ..id.clone()
                        };
                        assert_eq!(lock(&with(u32::MAX)), status(NFS4ERR_OLD_STATEID));
                        assert_eq!(lock(&with(1)), status(NFS4ERR_BAD_STATEID));
                        *seen.entry("existing").or_default() += 1;
                        lock(id)
                    } else {
                        // Also with the open of the other owner of this client.
                        let by = if rand(4) == 0 { owner ^ 1 } else { owner };
                        let mut next = || {
                            of_opens[by] = of_opens[by].wrapping_add(1);
                            of_opens[by]
                        };
                        let open = opens.entry((by, f)).or_insert_with(|| {
                            let name = vec![by as u8 % 2];
                            let open = sm.open(next(), cid, name, files[f], 3, 0, false);
                            open.unwrap().stateid
                        });
                        let first = rand(1 << 32) as u32;
                        let locker = new_owner(open, &name, first);
                        let args = range(locker, files[f], kind, offset, length);
                        let got = sm.lock_step(next(), args);
                        if got.is_ok() {
                            (via, of_locks[owner]) = (Some(by), first);
                        }
                        got
                    };
                    if let Some(asked) = asked {
                        assert_eq!(asked, got.clone().map(drop));
                    }
                    match got {
                        Ok(id) => {
                            assert!(!refused);
                            *seen.entry("granted").or_default() += 1;
                            logged[owner] = of_locks[owner];
                            let new = (id.clone(), [0; BYTES as usize + 1], owner);
                            let is_new = !table.contains_key(&(owner, f));
                            let (was, has, open) = table.entry((owner, f)).or_insert(new);
                            assert!(is_new || id.seqid == was.seqid + 1);
                            assert_eq!(id.other, was.other);
                            (*was, *open) = (id, via.unwrap_or(*open));
                            has[bytes].fill(kind);
                        }
                        Err(NfsError::LockDenied(d)) => {
                            assert!(refused);
                            *seen.entry("denied").or_default() += 1;
                            let holder = clients.iter().position(|c| *c == d.clientid).unwrap();
                            let (_, has, _) = &table[&(2 * holder + d.owner[0] as usize, f)];
                            let found = covers(d.offset, d.length);
                            assert!(found.start < bytes.end && bytes.start < found.end);
                            assert!(has[found].iter().all(|b| *b == d.locktype));
                            assert!(d.locktype == 2 || kind == 2);
                        }
                        Err(e) => panic!("{e:?}"),
                    }
                }
                12..=17 => {
                    let Some((id, has, _)) = table.get_mut(&(owner, f)) else {
                        continue;
                    };
                    let old = id.clone();
                    let n = of_locks[owner].wrapping_add(1);
                    let unlock = |id, n| sm.unlock_step(n, id, offset, length);
                    let far = n.wrapping_sub(3);
                    assert_eq!(unlock(&old, far), status(NFS4ERR_BAD_SEQID));
                    *id = unlock(&old, n).unwrap();
                    assert_eq!((id.seqid, id.other), (old.seqid + 1, old.other));
                    has[bytes].fill(0);
                    let runs = has.chunk_by(|a, b| a == b).filter(|run| run[0] != 0);
                    *seen.entry("split").or_default() += (runs.count() > 1) as u32;
                    *seen.entry("empty").or_default() += has.iter().all(|b| *b == 0) as u32;
                    // The reply was lost; and a wrong state ID.
                    assert_eq!(unlock(&old, n).as_ref(), Ok(&*id));
                    let next = n.wrapping_add(1);
                    assert_eq!(unlock(&old, next), status(NFS4ERR_OLD_STATEID));
                    (of_locks[owner], logged[owner]) = (next, n);
                }
                18 => {
                    let Some(open) = opens.remove(&(owner, f)) else {
                        continue;
                    };
                    of_opens[owner] = of_opens[owner].wrapping_add(1);
                    sm.close(&open, of_opens[owner]).unwrap();
                    let before = table.len();
                    table.retain(|(_, g), (_, _, by)| (*g, *by) != (f, owner));
                    *seen.entry("closed").or_default() += (before - table.len()) as u32;
                }
                19 => {
                    // The lease of a client ends, and the next LOCK is that of
                    // another one for the whole file.
                    let gone = rand(3) as usize;
                    sm.end_lease(clients[gone]);
                    table.retain(|(o, _), _| o / 2 != gone);
                    opens.retain(|(o, _), _| o / 2 != gone);
                    late = Some(gone);
                    continue;
                }
                20..=23 => {
                    // Often it unlocks all in a file first.
                    for f in (0..2).filter(|_| rand(2) == 0) {
                        if let Some((id, has, _)) = table.get_mut(&(owner, f)) {
                            let n = of_locks[owner].wrapping_add(1);
                            *id = sm.unlock_step(n, id, 0, u64::MAX).unwrap();
                            has.fill(0);
                            (of_locks[owner], logged[owner]) = (n, n);
                        }
                    }
                    let of_owner = |((o, _), _): &(&(usize, usize), &_)| *o == owner;
                    let has: Vec<&Bytes> =
                        table.iter().filter(of_owner).map(|(_, l)| &l.1).collect();
                    let held = has.iter().any(|has| has.iter().any(|b| *b != 0));
                    let (what, known) = (["released", "held"][held as usize], !has.is_empty());
                    *seen.entry(what).or_default() += known as u32;
                    let before = sm.log_next_seq();
                    let got = sm.release_owner(cid, &name);
                    if held {
                        assert_eq!(got, status(NFS4ERR_LOCKS_HELD));
                    } else {
                        assert_eq!(got, Ok(()));
                        table.retain(|(o, _), _| *o != owner);
                    }
                    let records = sm.log_next_seq() - before;
                    assert_eq!(records, (known && !held) as u64);
                }
                _ => {
                    // The next node has the same, and goes on.
                    let records = sm.export_records();
                    let (next, log) = (StateManager::new(), StateManager::new());
                    next.import_records(&records);
                    // Twice is the same as once.
                    next.import_records(&records);
                    log.import_records(&records);
                    agrees_with_itself(&next);
                    assert_eq!(all(&next), all(&sm));
                    next.keep_log();
                    logged = of_locks;
                    (sm, standby, followed) = (next, log, 1);
                }
            }
            if let Some(gone) = late.take() {
                sm.reap_expired();
                clients[gone] = start(&sm, gone as u8);
            }
            for (seq, record) in sm.log_since(followed).unwrap().0 {
                standby.apply_record(&record);
                followed = seq + 1;
            }
            agrees_with_itself(&sm);
            agrees_with_itself(&standby);
            for (sm, numbers) in [(&sm, &of_locks), (&standby, &logged)] {
                let mut found = Table::new();
                let mut ranges = 0;
                for l in &all(sm) {
                    let client = clients.iter().position(|c| *c == l.clientid).unwrap();
                    let owner = 2 * client + l.owner[0] as usize;
                    let f = files.iter().position(|f| *f == l.file).unwrap();
                    let by = opens.iter().find(|(_, id)| id.other == l.open);
                    let by = by.expect("a lock without an open").0 .0;
                    let new = (l.stateid.clone(), [0; BYTES as usize + 1], by);
                    let (id, has, _) = found.entry((owner, f)).or_insert(new);
                    assert_eq!((&*id, l.seqid), (&l.stateid, numbers[owner]));
                    has[covers(l.offset, l.length)].fill(l.locktype);
                    ranges += (l.length > 0) as usize;
                }
                assert_eq!(found, table);
                // And none is in two parts that could be one.
                let runs = |(_, has, _): &(StateId, Bytes, usize)| {
                    let runs = has.chunk_by(|a, b| a == b);
                    runs.filter(|run| run[0] != 0).count()
                };
                assert_eq!(table.values().map(runs).sum::<usize>(), ranges);
            }
        }
        sm.reap_expired();
        for ((owner, _), open) in opens {
            of_opens[owner] = of_opens[owner].wrapping_add(1);
            sm.close(&open, of_opens[owner]).unwrap();
        }
        assert_eq!(sm.locks.count(), (0, 0));
        agrees_with_itself(&sm);
        assert!(clients.iter().all(|c| !sm.client_has_state(*c)));
    }
    for what in [
        "granted", "existing", "denied", "split", "empty", "closed", "released", "held",
    ] {
        assert!(seen[what] > 300, "{seen:?}");
    }
}

/// The ends of the 64 bits.
#[test]
fn ranges_at_the_last_bytes() {
    let sm = StateManager::new();
    let [a, b] = [1, 2].map(|n| client(&sm, [n; 8], vec![n]));
    let last = u64::MAX;
    let lock = |c, offset, length| lock_at(&sm, c, b"l", key(1), 2, offset, length);
    let id = lock(a, last - 1, 1).unwrap();
    assert!(lock(b, 0, last - 1).is_ok());
    assert!(lock(b, last, last).is_ok());
    assert!(lock(b, last - 1, last).is_err());
    sm.unlock(None, &id, last - 1, 1).unwrap();
    assert!(lock(b, last - 1, 1).is_ok());
    let found = sm.locks_of(&key(1).volume);
    let found = found.iter().map(|l| (l.clientid, l.offset, l.length));
    assert_eq!(found.collect::<Vec<_>>(), [(a, 0, 0), (b, 0, last)]);
}

/// LOCK, LOCKU and LOCKT look at the locks of their file and at no other client:
/// they work while somebody has the names and all other buckets locked.
#[test]
fn a_lock_looks_at_no_other_client() {
    let sm = Arc::new(StateManager::new());
    let me = client(&sm, [1; 8], b"me".to_vec());
    for n in 0..1_000u64 {
        let other = client(&sm, [1; 8], n.to_be_bytes().to_vec());
        lock_at(&sm, other, b"l", key(100 + n), 2, 0, 9).unwrap();
    }
    let open = open_of(&sm, me, key(1)).unwrap();
    let own = StateManager::bucket_idx(me);
    let _names = sm.names.lock().unwrap();
    let others = (0..NUM_BUCKETS).filter(|i| *i != own);
    let _others: Vec<_> = others.map(|i| sm.buckets[i].lock().unwrap()).collect();
    let (tx, done) = std::sync::mpsc::channel();
    let sm = Arc::clone(&sm);
    std::thread::spawn(move || {
        let new = range(new_owner(&open, b"l", 1), key(1), 2, 0, 9);
        let id = sm.lock_step(2, new).unwrap();
        let more = range(Locker::Existing(&id), key(1), 2, 20, 9);
        let id = sm.lock_step(2, more).unwrap();
        sm.test_lock(me, b"m", key(1), 2, 9, 9).unwrap();
        let _ = tx.send(sm.unlock_step(3, &id, 0, 9));
    });
    done.recv_timeout(Duration::from_secs(20)).unwrap().unwrap();
}

/// Two clients want ranges that share a byte: one gets it.
#[test]
fn a_race_for_a_byte_has_one_winner() {
    let sm = StateManager::new();
    let clients = [1, 2].map(|n| client(&sm, [n; 8], vec![n]));
    let start = std::sync::Barrier::new(2);
    for round in 0..3_000 {
        let lock = |n: usize| {
            start.wait();
            lock_at(&sm, clients[n], b"l", key(1), 2, n as u64 * 9, 10)
        };
        let got = std::thread::scope(|s| {
            let other = s.spawn(|| lock(1));
            [lock(0), other.join().unwrap()]
        });
        let won: Vec<_> = got.iter().flatten().collect();
        assert_eq!(won.len(), 1, "round {round}: {got:?}");
        sm.unlock(None, won[0], 0, u64::MAX).unwrap();
    }
    agrees_with_itself(&sm);
}

/// LOCK with the state ID of the lock and LOCKU follow the table at the top of
/// `steps`: random numbers and requests, of which some fail, also where the
/// numbers wrap.
#[test]
fn steps_of_a_lock_owner() {
    /// Unlock or lock, with which state ID and range.
    type Ask = (bool, StateId, u64, u64);
    let mut seed = 5u64;
    let mut rand = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let mut seen: HashMap<&str, u32> = HashMap::new();
    for first in [5, u32::MAX - 20, u32::MAX, 0] {
        let sm = StateManager::new();
        let [cid, other] = [1, 2].map(|n| client(&sm, [n; 8], vec![n]));
        lock_at(&sm, other, b"l", key(1), 2, 100, 9).unwrap();
        let open = open_of(&sm, cid, key(1)).unwrap();
        let new = range(new_owner(&open, b"l", first), key(1), 2, 0, 9);
        let mut id = sm.lock_step(2, new).unwrap();
        // The last step, and what it was answered if it succeeded. The first one
        // is none that can come again here.
        let (mut l, mut done) = (first, Some((None, id.clone())));
        for _ in 0..1_000 {
            let n = l.wrapping_add([0, 0, 1, 1, 1, 2, u32::MAX][rand(7) as usize]);
            let last = done.as_ref().and_then(|(ask, _)| ask.clone());
            let ask: Ask = match last.filter(|_| rand(3) == 0) {
                Some(last) => last,
                None => {
                    // Free, taken by the other client, and no range at all.
                    let (offset, length) =
                        [(0, 5), (20, 5), (102, 5), (7, 0), (u64::MAX, 2)][rand(5) as usize];
                    (rand(2) == 0, id.clone(), offset, length)
                }
            };
            let (unlocks, named, offset, length) = &ask;
            let got = match unlocks {
                true => sm.unlock_step(n, named, *offset, *length),
                false => {
                    let args = range(Locker::Existing(named), key(1), 2, *offset, *length);
                    sm.lock_step(n, args)
                }
            };
            let bad = match *length {
                0 | 2 => Some(NFS4ERR_INVAL),
                _ if *named != id => Some(NFS4ERR_OLD_STATEID),
                _ => None,
            };
            let what = match n.wrapping_sub(l) {
                0 if done.is_none() => "runs",
                0 if done.as_ref().unwrap().0.as_ref() == Some(&ask) => "again",
                1 => "runs",
                _ => "refused",
            };
            *seen.entry(what).or_default() += 1;
            match what {
                "again" => assert_eq!(got, Ok(done.as_ref().unwrap().1.clone())),
                "refused" => assert_eq!(got, status(NFS4ERR_BAD_SEQID)),
                _ => {
                    l = n;
                    done = None;
                    if let Some(bad) = bad {
                        assert_eq!(got, status(bad));
                    } else if !unlocks && *offset == 102 {
                        assert!(matches!(got, Err(NfsError::LockDenied(_))), "{got:?}");
                    } else {
                        id.seqid += 1;
                        assert_eq!(got, Ok(id.clone()));
                        done = Some((Some(ask), id.clone()));
                    }
                }
            }
            agrees_with_itself(&sm);
        }
    }
    for what in ["runs", "again", "refused"] {
        assert!(seen[what] > 200, "{seen:?}");
    }
}

/// A client may name a lock owner that the server knows as a new one: it forgot
/// it, and uses the name again. Its numbers begin again, its ranges stay.
#[test]
fn a_lock_owner_begins_again() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = open_of(&sm, cid, key(1)).unwrap();
    let begin = |n, first, at| {
        let args = range(new_owner(&open, b"l", first), key(1), 2, at, 9);
        sm.lock_step(n, args).unwrap()
    };
    let mut id = begin(2, 7, 0);
    for (n, first) in [(3, 0), (4, 900), (5, 900), (6, u32::MAX)] {
        let again = begin(n, first, n as u64 * 10);
        assert_eq!((again.other, again.seqid), (id.other, id.seqid + 1));
        let late = sm.unlock_step(first.wrapping_add(2), &again, 500, 9);
        assert_eq!(late, status(NFS4ERR_BAD_SEQID));
        id = sm
            .unlock_step(first.wrapping_add(1), &again, 500, 9)
            .unwrap();
    }
    assert_eq!(sm.locks_of(&key(1).volume).len(), 5);
    agrees_with_itself(&sm);
}

/// No byte has two owners, where all locks are for writing.
fn no_byte_twice(sm: &StateManager) {
    let mut found = sm.locks_of(&key(1).volume);
    found.retain(|l| l.length > 0);
    found.sort_by_key(|l| l.offset);
    for pair in found.windows(2) {
        let end = pair[0].offset + pair[0].length;
        assert!(end <= pair[1].offset, "{pair:?}");
    }
}

/// CLOSE frees the locks that go with its open, and no others.
#[test]
fn close_frees_its_locks() {
    let sm = StateManager::new();
    sm.keep_log();
    let [a, b] = [1, 2].map(|n| client(&sm, [n; 8], vec![n]));
    let open = |owner: &[u8]| {
        let open = sm.open(1, a, owner.to_vec(), key(1), 3, 0, false);
        open.unwrap().stateid
    };
    let (one, two) = (open(b"1"), open(b"2"));
    let lock = |n, open, owner: &[u8], at| {
        let args = range(new_owner(open, owner, 1), key(1), 2, at, 10);
        sm.lock_step(n, args).unwrap()
    };
    lock(2, &one, b"l1", 0);
    lock(2, &two, b"l2", 20);
    // It names the second open last, so it goes with that.
    lock(3, &one, b"l3", 40);
    lock(3, &two, b"l3", 60);
    let has = |sm: &StateManager| {
        let all = sm.locks_of(&key(1).volume).into_iter();
        let mut all: Vec<_> = all.filter(|l| l.clientid == a).map(|l| l.offset).collect();
        all.sort();
        all
    };
    assert_eq!(has(&sm), [0, 20, 40, 60]);
    sm.close(&one, 4).unwrap();
    for sm in [&sm, &replayed(&sm)] {
        assert_eq!(has(sm), [20, 40, 60]);
        agrees_with_itself(sm);
    }
    let want = |at| lock_at(&sm, b, b"l", key(1), 2, at, 10);
    want(0).unwrap();
    for at in [20, 40, 60] {
        assert!(matches!(want(at), Err(NfsError::LockDenied(_))));
    }
    sm.close(&two, 4).unwrap();
    for at in [20, 40, 60] {
        want(at).unwrap();
    }
    assert!(has(&sm).is_empty() && !sm.client_has_state(a));
    agrees_with_itself(&sm);
    let other = StateManager::new();
    for (_, record) in sm.log_since(1).unwrap().0 {
        other.apply_record(&record);
        no_byte_twice(&other);
    }
}

/// The same for an OPEN whose commit failed after another reply had told the
/// client of it.
#[test]
fn an_open_that_is_taken_back_takes_its_locks_along() {
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = open_of(&sm, cid, key(1)).unwrap();
    let new = range(new_owner(&open, b"l", 1), key(1), 2, 0, 9);
    sm.lock_step(2, new).unwrap();
    assert!(sm.take_back(&Opened::new(open.clone(), 1)));
    for sm in [&sm, &replayed(&sm)] {
        assert_eq!(sm.locks.count(), (0, 0));
        assert!(!sm.client_has_state(cid));
        agrees_with_itself(sm);
    }
}

/// Whoever gets the bytes of a closed file is behind the CLOSE in the log.
#[test]
fn a_lock_after_a_close_is_later_in_the_log() {
    let sm = StateManager::new();
    sm.keep_log();
    let clients = [1, 2, 3].map(|n| client(&sm, [n; 8], vec![n]));
    let opens = clients.map(|c| open_of(&sm, c, key(1)).unwrap());
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        for (c, open) in clients.iter().zip(&opens).skip(1) {
            let (sm, done) = (&sm, &done);
            s.spawn(move || {
                let args = range(new_owner(open, b"l", 0), key(1), 2, 0, 9);
                // The log keeps only so many records.
                let mut left = 100_000;
                while left > 0 && !done.load(Ordering::Relaxed) {
                    if let Ok(id) = sm.lock(None, args) {
                        sm.unlock(None, &id, 0, 9).unwrap();
                        left -= 1;
                    }
                    sm.renew(*c).unwrap();
                }
            });
        }
        let cid = clients[0];
        let mut closed = 0;
        for n in 0..20_000u32 {
            let open = sm.open(2 * n, cid, b"o".to_vec(), key(1), 3, 0, false);
            let open = open.unwrap().stateid;
            let args = range(new_owner(&open, b"l", 0), key(1), 2, 0, 9);
            closed += sm.lock(None, args).is_ok() as u32;
            sm.close(&open, 2 * n + 1).unwrap();
        }
        done.store(true, Ordering::Relaxed);
        assert!(closed > 0);
    });
    let other = StateManager::new();
    for (_, record) in sm.log_since(1).unwrap().0 {
        other.apply_record(&record);
        no_byte_twice(&other);
    }
    agrees_with_itself(&other);
}

/// The open goes, and its lock with it, while a LOCKU is under way: that finds
/// nothing, the client does not expire before its end, and nothing of the owner
/// is left.
#[test]
fn a_lock_step_and_the_end_of_its_lock() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = open_of(&sm, cid, key(1)).unwrap();
    let new = range(new_owner(&open, b"l", 1), key(1), 2, 0, 9);
    let id = sm.lock_step(2, new).unwrap();
    let begun = sm.begin_step(StepOwner::OfLock(&id), 2, Asked::Lock(1));
    assert_eq!(told(&begun), "runs");
    // Its end would set the number.
    assert_eq!(sm.lock_step(3, new), status(NFS4ERR_DELAY));
    assert_eq!(sm.unlock_step(2, &id, 0, 9), status(NFS4ERR_DELAY));
    sm.close(&open, 4).unwrap();
    assert!(sm.locks_of(&key(1).volume).is_empty());
    agrees_with_itself(&sm);
    sm.end_lease(cid);
    sm.reap_expired();
    assert_eq!(sm.client_count(), 1);
    let Begun::Run(step) = begun else { panic!() };
    let late = sm.unlock(Some(step), &id, 0, 9);
    assert_eq!(late, status(NFS4ERR_EXPIRED));
    agrees_with_itself(&sm);
    let locks = |b: &Bucket| b.clients[&cid].held.find(super::clients::Kind::Lock, b"l");
    assert_eq!(locks(&sm.bucket(cid)), None);
    sm.reap_expired();
    assert_eq!(sm.client_count(), 0);
}

/// One owner in one file, and one client, can have only so many ranges. What
/// makes no more of them always works.
#[test]
fn ranges_are_limited() {
    const OF_OWNER: u64 = 16_384;
    const FILES: u64 = 131_072 / OF_OWNER;
    let sm = StateManager::new();
    let [cid, other] = [1, 2].map(|n| client(&sm, [n; 8], vec![n]));
    let mut ids = Vec::new();
    for ino in 0..FILES {
        // Three bytes each, and one free.
        let mut id = lock_at(&sm, cid, b"l", key(ino), 2, 0, 3).unwrap();
        for i in 1..OF_OWNER {
            let more = range(Locker::Existing(&id), key(ino), 2, 4 * i, 3);
            id = sm.lock(None, more).unwrap();
        }
        ids.push(id);
        if ino > 0 {
            continue;
        }
        // This owner has no room here; others do, and it has elsewhere.
        let more = |n, id: &StateId| {
            let args = range(Locker::Existing(id), key(0), 2, 4 * OF_OWNER, 3);
            sm.lock_step(n, args)
        };
        assert_eq!(more(1, &ids[0]), status(NFS4ERR_RESOURCE));
        let split = sm.unlock_step(1, &ids[0], 1, 1);
        assert_eq!(split, status(NFS4ERR_RESOURCE));
        // Two become one, and there is room again for one.
        let join = range(Locker::Existing(&ids[0]), key(0), 2, 3, 1);
        ids[0] = sm.lock_step(1, join).unwrap();
        ids[0] = sm.unlock_step(2, &ids[0], 3, 1).unwrap();
        assert_eq!(more(3, &ids[0]), status(NFS4ERR_RESOURCE));
        ids[0] = sm.unlock_step(3, &ids[0], 0, 3).unwrap();
        ids[0] = more(4, &ids[0]).unwrap();
    }
    let next = || lock_at(&sm, cid, b"m", key(FILES), 2, 0, 3);
    assert_eq!(next(), status(NFS4ERR_RESOURCE));
    agrees_with_itself(&sm);
    lock_at(&sm, other, b"l", key(FILES), 1, 0, 3).unwrap();
    lock_at(&sm, other, b"l", key(0), 2, 0, 3).unwrap();
    let id = sm.unlock(None, &ids[1], 0, u64::MAX).unwrap();
    assert!(matches!(next(), Err(NfsError::LockDenied(_))));
    lock_at(&sm, cid, b"m", key(FILES), 1, 0, 3).unwrap();
    sm.lock(None, range(Locker::Existing(&id), key(1), 2, 0, 3))
        .unwrap();
    for ino in 0..=FILES {
        sm.close(&open_of(&sm, cid, key(ino)).unwrap(), 2).unwrap();
    }
    assert!(!sm.client_has_state(cid));
    agrees_with_itself(&sm);
}

/// Of the locks without a range a client keeps the newest. One that is in use
/// stays.
#[test]
fn idle_locks_are_limited() {
    const KEPT: u64 = 1_024;
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let mut ids = Vec::new();
    let mut begun = None;
    for i in 0..KEPT + 12 {
        let id = lock_at(&sm, cid, &i.to_be_bytes(), key(i), 2, 0, 9).unwrap();
        ids.push(sm.unlock(None, &id, 0, 9).unwrap());
        match i {
            // A step of the first one is under way.
            0 => {
                let id = ids[0].clone();
                let who = StepOwner::OfLock(&id);
                let step = sm.begin_step(who, 1, Asked::Lock(1)).step();
                begun = step.ok().flatten();
            }
            // The second one is locked again.
            20 => {
                let again = range(Locker::Existing(&ids[1]), key(1), 2, 0, 9);
                ids[1] = sm.lock(None, again).unwrap();
            }
            _ => {}
        }
    }
    assert!(begun.is_some());
    agrees_with_itself(&sm);
    agrees_with_itself(&replayed(&sm));
    for sm in [&sm, &replayed(&sm)] {
        assert_eq!(sm.locks.count().0 as u64, KEPT + 1);
    }
    drop(begun);
    for (i, id) in ids.iter().enumerate() {
        let got = sm.unlock(None, id, 0, 9);
        let gone = (2..=12).contains(&i);
        assert_eq!(
            got.err(),
            gone.then_some(NfsError::Status(NFS4ERR_EXPIRED)),
            "{i}"
        );
    }
}

/// The ID of every lock, and whether it has a range.
fn lock_ids(sm: &StateManager) -> Vec<([u8; 12], bool)> {
    let all = sm.locks_of(&VOL).into_iter();
    let mut all: Vec<_> = all.map(|l| (l.stateid.other, l.length > 0)).collect();
    all.sort();
    all
}

/// A client that releases its owners keeps an older lock without a range, and so
/// does whoever follows the log: there the released ones take no place either.
#[test]
fn a_release_is_in_the_log() {
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let id = lock_at(&sm, cid, b"old", key(1), 2, 0, 9).unwrap();
    let old = sm.unlock(None, &id, 0, 9).unwrap();
    for i in 0..1_100u32 {
        let name = i.to_be_bytes();
        let id = lock_at(&sm, cid, &name, key(2), 2, 0, 9).unwrap();
        assert_eq!(sm.release_owner(cid, &name), status(NFS4ERR_LOCKS_HELD));
        sm.unlock(None, &id, 0, 9).unwrap();
        sm.release_owner(cid, &name).unwrap();
        // It is unknown now: nothing to release, and its ID is no lock.
        let next = sm.log_next_seq();
        sm.release_owner(cid, &name).unwrap();
        assert_eq!(sm.log_next_seq(), next);
        assert_eq!(sm.unlock(None, &id, 0, 9), status(NFS4ERR_EXPIRED));
    }
    for sm in [&sm, &replayed(&sm)] {
        assert_eq!(lock_ids(sm), [(old.other, false)]);
        agrees_with_itself(sm);
        let again = range(Locker::Existing(&old), key(1), 2, 0, 9);
        sm.lock(None, again).unwrap();
    }
    let gone = sm.release_owner(cid + 1, b"old");
    assert_eq!(gone, status(NFS4ERR_STALE_CLIENTID));
}

/// An owner is not released while a step of it runs, which ends as if nobody had
/// asked.
#[test]
fn a_step_under_way_keeps_its_owner() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = open_of(&sm, cid, key(1)).unwrap();
    let new = range(new_owner(&open, b"l", 1), key(1), 2, 0, 9);
    let id = sm.lock_step(2, new).unwrap();
    let begin = |n, id: &StateId| {
        let begun = sm.begin_step(StepOwner::OfLock(id), n, Asked::Lock(n as u64));
        begun.step().ok().flatten().expect("it runs")
    };
    let step = begin(2, &id);
    assert_eq!(sm.release_owner(cid, b"l"), status(NFS4ERR_DELAY));
    let id = sm.unlock(Some(step), &id, 0, 9).unwrap();
    // The lock has no range, so the step is all that keeps the owner.
    let step = begin(3, &id);
    assert_eq!(sm.release_owner(cid, b"l"), status(NFS4ERR_DELAY));
    let again = range(Locker::Existing(&id), key(1), 2, 0, 9);
    let id = sm.lock(Some(step), again).unwrap();
    assert_eq!(sm.release_owner(cid, b"l"), status(NFS4ERR_LOCKS_HELD));
    sm.unlock_step(4, &id, 0, 9).unwrap();
    sm.release_owner(cid, b"l").unwrap();
    assert_eq!(sm.locks.count(), (0, 0));
    agrees_with_itself(&sm);
}

/// One thread locks and unlocks while another releases the same owner. Nobody
/// loses a range, and who reads the log ends with the same locks, also where the
/// places for locks without a range are full.
#[test]
fn a_release_beside_locks_of_its_owner() {
    const ROUNDS: u32 = 5_000;
    for full in [false, true] {
        let sm = StateManager::new();
        sm.keep_log();
        let cid = client(&sm, [1; 8], b"x".to_vec());
        for i in 0..if full { 1_024 } else { 0 } {
            let name = format!("old {i}");
            let id = lock_at(&sm, cid, name.as_bytes(), key(1), 2, 0, 9).unwrap();
            sm.unlock(None, &id, 0, 9).unwrap();
        }
        let open = open_of(&sm, cid, key(2)).unwrap();
        std::thread::scope(|s| {
            let locks = s.spawn(|| {
                for i in 0..ROUNDS {
                    let args = range(new_owner(&open, b"l", i), key(2), 2, 0, 9);
                    let id = sm.lock(None, args).unwrap();
                    let other = sm.test_lock(cid, b"m", key(2), 2, 0, 9);
                    assert!(matches!(other, Err(NfsError::LockDenied(_))), "{i}");
                    sm.unlock(None, &id, 0, 9).unwrap();
                }
            });
            while !locks.is_finished() {
                let got = sm.release_owner(cid, b"l");
                assert!(got.is_ok() || got == status(NFS4ERR_LOCKS_HELD), "{got:?}");
            }
        });
        agrees_with_itself(&sm);
        let other = replayed(&sm);
        agrees_with_itself(&other);
        assert_eq!(lock_ids(&other), lock_ids(&sm), "full: {full}");
    }
}

/// A release can come while the LOCKU before it waits for the disk, and has not
/// yet made room among the locks without a range.
#[cfg(unix)]
#[test]
fn a_release_comes_before_the_end_of_a_locku() {
    use std::io::Read;
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    for i in 0..1_024 {
        let id = lock_at(&sm, cid, format!("{i}").as_bytes(), key(1), 2, 0, 9).unwrap();
        sm.unlock(None, &id, 0, 9).unwrap();
    }
    let id = lock_at(&sm, cid, b"l", key(2), 2, 0, 9).unwrap();
    let mut stuck = StuckFile::new("release");
    sm.set_wal(crate::state_wal::StateWal::open(&stuck.path).unwrap().0);
    let next = sm.log_next_seq();
    let until = |seq| {
        let begin = Instant::now();
        while sm.log_next_seq() < seq && begin.elapsed() < Duration::from_secs(60) {
            std::thread::yield_now();
        }
    };
    std::thread::scope(|s| {
        s.spawn(|| sm.unlock(None, &id, 0, 9).unwrap());
        until(next + 1);
        s.spawn(|| sm.release_owner(cid, b"l").unwrap());
        until(next + 2);
        // Lets the file go on.
        std::thread::spawn(move || {
            let mut buf = [0; 4096];
            while stuck.out.read(&mut buf).is_ok() {}
        });
    });
    assert_eq!(lock_ids(&sm), lock_ids(&replayed(&sm)));
    assert_eq!(lock_ids(&sm).len(), 1_023);
    agrees_with_itself(&sm);
}

/// A lock for reading needs an open for reading, one for writing an open for
/// writing (RFC 7530 §16.10.4), in each form and also to reclaim it.
#[test]
fn a_lock_needs_the_open_mode() {
    for access in 1..4u32 {
        for (kind, reclaim) in [(1, false), (2, false), (1, true), (2, true)] {
            let sm = StateManager::new();
            let cid = client(&sm, [1; 8], b"x".to_vec());
            if reclaim {
                begin_grace(&sm, LEASE_DURATION);
            }
            let open = sm.open(1, cid, b"o".to_vec(), key(1), access, 0, reclaim);
            let open = open.unwrap().stateid;
            let lock = |n, locker, kind| {
                let args = range(locker, key(1), kind, 0, 9);
                sm.lock_step(n, LockArgs { reclaim, ..args })
            };
            let fits = access & kind != 0;
            let want = |got: &Result<StateId, NfsError>| match fits {
                true => assert!(got.is_ok(), "{got:?}"),
                false => assert_eq!(*got, status(NFS4ERR_OPENMODE)),
            };
            want(&lock(2, new_owner(&open, b"l", 1), kind));
            let other = if access & 1 != 0 { 1 } else { 2 };
            let id = lock(3, new_owner(&open, b"m", 1), other);
            if let Ok(id) = id {
                want(&lock(2, Locker::Existing(&id), kind));
            }
            agrees_with_itself(&sm);
        }
    }

    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = |n, access| {
        let open = sm.open(n, cid, b"o".to_vec(), key(1), access, 0, false);
        open.unwrap().stateid
    };
    open(1, 1);
    let both = open(2, 3);
    let lock = |n, id: &StateId, at| {
        let args = range(Locker::Existing(id), key(1), 2, at, 9);
        sm.lock_step(n, args)
    };
    let new = range(new_owner(&both, b"l", 1), key(1), 2, 0, 9);
    let id = sm.lock_step(3, new).unwrap();
    // The open goes back to reading: what is locked stays.
    sm.open_downgrade(&both, 4, 1, 0).unwrap();
    assert_eq!(lock(2, &id, 20), status(NFS4ERR_OPENMODE));
    assert_eq!(sm.locks_of(&key(1).volume)[0].locktype, 2);
    // An OPEN for writing counts once the client is told of it.
    let args = OpenArgs {
        client: cid,
        owner: b"o",
        file: key(1),
        access: 2,
        deny: 0,
        claim: Claim::Name,
    };
    let reserved = sm.reserve(None, args).unwrap();
    assert_eq!(lock(2, &id, 20), status(NFS4ERR_OPENMODE));
    reserved.confirm(None, OpenAnswer::default()).unwrap();
    let id = lock(2, &id, 20).unwrap();
    sm.unlock_step(3, &id, 0, u64::MAX).unwrap();
}

/// A LOCK that names an open or a lock of another file, or one that is gone.
/// Nothing is left of an owner that got no lock.
#[test]
fn a_lock_names_its_open() {
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let other = client(&sm, [1; 8], b"y".to_vec());
    let open = open_of(&sm, cid, key(1)).unwrap();
    let lock = |n, client, file, open, reclaim| {
        let locker = Locker::New {
            open,
            client: Some(client),
            owner: b"l",
            seqid: 1,
        };
        let args = range(locker, file, 1, 0, 9);
        sm.lock_step(n, LockArgs { reclaim, ..args })
    };
    let id = lock(2, cid, key(1), &open, false).unwrap();
    let named = |sm: &StateManager| sm.locks_of(&key(1).volume)[0].open;
    for sm in [&sm, &replayed(&sm)] {
        assert_eq!(named(sm), open.other);
    }
    let bad = status(NFS4ERR_BAD_STATEID);
    assert_eq!(lock(3, cid, key(2), &open, false), bad);
    assert_eq!(lock(3, other, key(1), &open, false), bad);
    let stale = status(NFS4ERR_STALE_CLIENTID);
    assert_eq!(lock(3, 77, key(1), &open, false), stale);
    let elsewhere = range(Locker::Existing(&id), key(2), 1, 0, 9);
    assert_eq!(sm.lock_step(2, elsewhere), bad);
    let later = StateId {
        seqid: open.seqid + 1,
        ..open.clone()
    };
    assert_eq!(lock(3, cid, key(1), &later, false), bad);
    sm.close(&open, 4).unwrap();
    assert!(sm.locks_of(&key(1).volume).is_empty());
    let gone = status(NFS4ERR_EXPIRED);
    assert_eq!(lock(5, cid, key(1), &open, false), gone);
    begin_grace(&sm, LEASE_DURATION);
    assert_eq!(lock(5, cid, key(1), &open, true), gone);
    agrees_with_itself(&sm);
}

/// The records of locks do not say what was asked for. So after a log or a move
/// a repeated LOCK or LOCKU runs again: the same range, and the next state ID.
/// It names the ID from before the first one.
#[test]
fn a_repeated_lock_runs_again_elsewhere() {
    let sm = StateManager::new();
    sm.keep_log();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let open = open_one(&sm, cid, 1).unwrap();
    let new = |sm: &StateManager| {
        let args = range(new_owner(&open, b"l", 1), key(5), 1, 0, 9);
        sm.lock_step(2, args)
    };
    let more = |sm: &StateManager, n, id: &StateId| {
        sm.lock_step(n, range(Locker::Existing(id), key(5), 1, 20, 9))
    };
    let unlock = |sm: &StateManager, n, id: &StateId| sm.unlock_step(n, id, 2, 2);
    // Each step by itself, and how many ranges there are after it.
    type Step<'a> = &'a dyn Fn(&StateManager) -> Result<StateId, NfsError>;
    let check = |step: Step, ranges| {
        let first = step(&sm).unwrap();
        assert_eq!(step(&sm), Ok(first.clone()));
        let moved = StateManager::new();
        moved.import_records(&sm.export_records());
        for next in [replayed(&sm), moved] {
            let before = next.locks_of(&key(5).volume);
            let want = StateId {
                seqid: first.seqid + 1,
                other: first.other,
            };
            assert_eq!(step(&next), Ok(want.clone()));
            assert_eq!(step(&next), Ok(want));
            let after = next.locks_of(&key(5).volume);
            let bytes = |all: &[LockRecord]| -> Vec<_> {
                all.iter().map(|l| (l.offset, l.length)).collect()
            };
            assert_eq!(bytes(&before), bytes(&after));
            assert_eq!(after.len(), ranges);
            agrees_with_itself(&next);
        }
        first
    };
    let a = check(&|sm| new(sm), 1);
    let b = check(&|sm| more(sm, 2, &a), 2);
    let c = check(&|sm| unlock(sm, 3, &b), 3);

    // Another number is another step: its state ID must be the last one.
    for (n, id, want) in [(4, &b, NFS4ERR_OLD_STATEID), (3, &a, NFS4ERR_OLD_STATEID)] {
        let next = replayed(&sm);
        assert_eq!(more(&next, n, id), status(want));
        assert_eq!(unlock(&next, n, id), status(want));
    }
    // After a start with a log comes a grace period, and a client may count what
    // it was refused in it.
    for n in [3, 4] {
        let next = replayed(&sm);
        begin_grace(&next, LEASE_DURATION);
        for _ in 0..3 {
            let refused = more(&next, 3, &b);
            assert_eq!(refused, status(NFS4ERR_GRACE));
        }
        assert!(next.end_grace(&VOL));
        assert_eq!(more(&next, n, &b).unwrap().seqid, c.seqid + 1);
        assert_eq!(more(&next, n + 1, &b), status(NFS4ERR_OLD_STATEID));
    }
}

/// A client is removed and comes back with the same IDs before its old locks
/// are out of the tables: those are in nobody's way, and the new ones stay.
#[test]
fn a_client_comes_back_while_its_locks_are_removed() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let other = client(&sm, [1; 8], b"y".to_vec());
    let lock = |c, ino| lock_at(&sm, c, b"l", key(ino), 2, 0, 9);
    let kept = lock(cid, 1).unwrap();
    let all = sm.export_records();
    let lost = lock(cid, 2).unwrap();
    let held = {
        let mut names = sm.names.lock().unwrap();
        StateManager::take_out(&mut names, &mut sm.bucket(cid), cid)
    };
    sm.import_records(&all);
    assert_eq!(sm.unlock_step(1, &lost, 0, 9), status(NFS4ERR_EXPIRED));
    lock(other, 2).unwrap();
    assert!(lock(other, 1).is_err());
    sm.sweep(cid, held);
    agrees_with_itself(&sm);
    sm.unlock_step(1, &kept, 0, 9).unwrap();
    lock(other, 1).unwrap();
    agrees_with_itself(&sm);
}
