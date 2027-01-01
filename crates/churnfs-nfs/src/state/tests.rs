use super::*;

fn key(ino: u64) -> FileKey {
    FileKey {
        volume: [9; 16],
        ino,
    }
}
use std::time::Duration;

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

/// Lets the lease of a client end now.
fn expire(sm: &StateManager, cid: u64) {
    let mut b = sm.buckets[StateManager::bucket_idx(cid)].lock().unwrap();
    b.clients.get_mut(&cid).unwrap().lease_expiry = Instant::now() - Duration::from_secs(1);
}

/// A late RENEW, OPEN or LOCK keeps the state, until it is reaped.
#[test]
fn a_late_renew_counts_until_the_state_is_reaped() {
    let sm = StateManager::new();
    let cid = client(&sm, [1u8; 8], b"test".to_vec());
    let open = |n| sm.open(n, cid, b"owner".to_vec(), key(1), 3, 0, false);
    open(1).unwrap();
    let lock = || sm.lock(cid, b"l".to_vec(), key(1), 2, 0, 9, None, false);
    lock().unwrap();
    for late in 0..3 {
        expire(&sm, cid);
        match late {
            0 => assert!(sm.renew(cid).is_ok()),
            1 => drop(open(2).unwrap()),
            _ => drop(lock().unwrap()),
        }
        sm.reap_expired();
        assert!(sm.client_has_state(cid));
    }
    expire(&sm, cid);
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
    expire(&sm, imported);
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
    let lock = |c: u64, kind| sm.lock(c, b"l".to_vec(), key(1), kind, 0, 9, None, false);
    let open = |c: u64, deny| sm.open(1, c, b"o".to_vec(), key(1), 1, deny, false);
    // Three readers share a lock, the fourth client wants to write.
    for &c in &clients[..3] {
        lock(c, 1).unwrap();
        open(c, 0).unwrap();
    }
    expire(&sm, clients[0]);
    expire(&sm, clients[1]);
    assert!(lock(clients[3], 2).is_err(), "the third is alive");
    expire(&sm, clients[2]);
    assert!(open(clients[3], 3).is_ok());
    assert!(lock(clients[3], 2).is_ok());
    for &c in &clients[..3] {
        assert!(sm.renew(c).is_err() && lock(c, 1).is_err() && open(c, 0).is_err());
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
    let o1 = sm
        .open(1, cid1, b"o1".to_vec(), key(1), 3, 0, false)
        .unwrap();
    let o2 = sm
        .open(1, cid2, b"o2".to_vec(), key(1), 3, 0, false)
        .unwrap();
    // c1 locks [0,1000) WRITE.
    sm.lock(
        cid1,
        b"l1".to_vec(),
        key(1),
        2,
        0,
        1000,
        Some(&o1.stateid),
        false,
    )
    .unwrap();
    // c2 tries overlapping [500,1500) — should fail.
    let res = sm.lock(
        cid2,
        b"l2".to_vec(),
        key(1),
        2,
        500,
        1000,
        Some(&o2.stateid),
        false,
    );
    assert!(res.is_err());
    // c2 locks non-overlapping [2000,3000) — should succeed.
    sm.lock(
        cid2,
        b"l2".to_vec(),
        key(1),
        2,
        2000,
        1000,
        Some(&o2.stateid),
        false,
    )
    .unwrap();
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
    sm.apply_record(&StateLogRecord::Lock {
        clientid: holder,
        owner: b"l1".to_vec(),
        file: key(1),
        offset: 0,
        length: 1000,
        locktype: 4,
        stateid: sm.new_stateid(),
        seqid: 0,
    });
    let err = sm
        .lock(cid, b"l2".to_vec(), key(1), 1, 500, 1000, None, false)
        .unwrap_err();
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

fn open_one(sm: &StateManager, cid: u64) -> Result<StateId, NfsError> {
    sm.open(1, cid, b"o".to_vec(), key(5), 3, 0, false)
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
    let deny = |cid| sm.open(1, cid, b"o".to_vec(), key(5), 3, 3, false);
    let sid = open_one(&sm, cid).unwrap();
    assert!(deny(other).is_err());
    assert!(sm.forget_open(&sid));
    assert!(sm.find_open(&sid).is_none());
    assert!(!sm.forget_open(&sid));
    let held = deny(other).unwrap().stateid;
    sm.close(&held, 2).unwrap();

    let sid = open_one(&sm, cid).unwrap();
    open_one(&sm, cid).unwrap();
    assert!(!sm.forget_open(&sid));
    assert!(deny(other).is_err());
}

/// The same start of a client registers again, for another callback
/// address or after a lost reply: same ID, another verifier, and nothing
/// it holds is touched.
#[test]
fn a_second_setclientid_of_one_start_keeps_everything() {
    let sm = StateManager::new();
    let cid = client(&sm, [1; 8], b"x".to_vec());
    let sid = open_one(&sm, cid).unwrap();
    let (again, c1) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
    assert_eq!(again, cid);
    // Not confirmed yet: the client goes on as before.
    sm.renew(cid).unwrap();
    open_one(&sm, cid).unwrap();
    // A third one replaces the second.
    let (again, c2) = sm.setclientid([1; 8], b"x".to_vec(), 0).unwrap();
    assert!(again == cid && c1 != c2);
    assert_eq!(sm.confirm(cid, c1, 0), Err(NFS4ERR_STALE_CLIENTID));
    sm.confirm(cid, c2, 0).unwrap();
    // The state ID changed with the second OPEN of the same owner.
    let bumped = StateId { seqid: 1, ..sid };
    sm.close(&bumped, 2).unwrap();
    assert_eq!(sm.client_count(), 1);
}

/// A client that started again gets a new ID. What its earlier start
/// held goes with the CONFIRM and not before.
#[test]
fn a_new_start_of_a_client_takes_effect_with_the_confirm() {
    let sm = StateManager::new();
    sm.keep_log();
    let old = client(&sm, [1; 8], b"x".to_vec());
    let sid = open_one(&sm, old).unwrap();
    let (new, confirm) = sm.setclientid([2; 8], b"x".to_vec(), 0).unwrap();
    assert_ne!(old, new);
    assert_eq!(sm.renew(new), Err(NFS4ERR_STALE_CLIENTID));
    assert!(open_one(&sm, new).is_err());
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
    open_one(&sm, new).unwrap();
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
    open_one(&sm, cid).unwrap();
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
    open_one(&sm, cid).unwrap();
    for v in [1, 2] {
        let r = sm.setclientid([v; 8], name(), 8);
        assert_eq!(r, Err(NFS4ERR_CLID_INUSE));
    }
    sm.setclientid([1; 8], name(), 7).unwrap();
    // Nothing open: allowed, unless that changes before the CONFIRM.
    let sid = open_one(&sm, cid).unwrap();
    sm.close(&sid, 2).unwrap();
    let (other, confirm) = sm.setclientid([1; 8], name(), 8).unwrap();
    assert_ne!(other, cid);
    open_one(&sm, cid).unwrap();
    assert_eq!(sm.confirm(other, confirm, 8), Err(NFS4ERR_CLID_INUSE));
    assert!(sm.client_has_state(cid));
    let sid = open_one(&sm, cid).unwrap();
    sm.close(&sid, 2).unwrap();
    let (other, confirm) = sm.setclientid([1; 8], name(), 8).unwrap();
    sm.confirm(other, confirm, 8).unwrap();
    assert_eq!(sm.renew(cid), Err(NFS4ERR_EXPIRED));
    assert_eq!(sm.client_count(), 1);

    // Logs and moves do not hold the user: anybody may come back.
    let moved = StateManager::new();
    open_one(&sm, other).unwrap();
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
    expire(&sm, b);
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
    let sid = open_one(&a, x).unwrap();
    let close = |sm: &StateManager, sid: &StateId| match sm.close(sid, 2) {
        Err(NfsError::Status(status)) => status,
        r => panic!("{r:?}"),
    };
    assert_eq!(b.renew(x), Err(NFS4ERR_STALE_CLIENTID));
    assert_eq!(close(&b, &sid), NFS4ERR_STALE_STATEID);
    b.import_records(&a.export_records());
    b.renew(x).unwrap();
    expire(&b, x);
    b.reap_expired();
    for gone in [x, y + 1] {
        assert_eq!(b.renew(gone), Err(NFS4ERR_EXPIRED), "{gone:x}");
    }
    assert_eq!(close(&b, &sid), NFS4ERR_EXPIRED);

    expire(&a, x);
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
/// different threads. Logs of earlier versions give a client that started
/// again its old ID; what it held was gone.
#[test]
fn a_replay_leaves_no_state_of_an_earlier_start() {
    let from = StateManager::new();
    let cid = client(&from, [1; 8], b"x".to_vec());
    open_one(&from, cid).unwrap();
    from.lock(cid, b"l".to_vec(), key(5), 2, 0, 9, None, false)
        .unwrap();
    let records = from.export_records();
    assert_eq!(records.len(), 3);

    let sm = StateManager::new();
    sm.import_records(&records[1..]);
    assert!(sm.export_records().is_empty());
    agrees_with_itself(&sm);
    sm.import_records(&records);
    sm.import_records(&records[..1]);
    assert!(sm.client_has_state(cid));
    sm.apply_record(&StateLogRecord::ClientConfirmed {
        clientid: cid,
        verifier: [2; 8],
        name: b"x".to_vec(),
    });
    assert!(!sm.client_has_state(cid));
    assert_eq!(sm.setclientid([2; 8], b"x".to_vec(), 0).unwrap().0, cid);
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

/// No state without a confirmed client, no name without a record, and
/// both directions of the index agree.
fn agrees_with_itself(sm: &StateManager) {
    let names = sm.names.lock().unwrap();
    let mut clients = 0;
    for (idx, bucket) in sm.buckets.iter().enumerate() {
        let b = bucket.lock().unwrap();
        for (id, c) in &b.clients {
            assert_eq!(StateManager::bucket_idx(*id), idx);
            assert!(names.by_name[&c.name].clients.contains(id));
        }
        clients += b.clients.len();
        for (id, _) in b.opens.keys().chain(b.locks.keys()) {
            assert!(b.clients.contains_key(id), "state of nobody");
        }
    }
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
                        sm.lock(id, owner, key(step), 2, 0, 9, None, false)
                            .map(drop)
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
                        expire(&sm, id);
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
    sm.enter_grace_period();
    assert!(sm.in_grace());
    let cid = confirmed_client(&sm, b"c1");
    // Reclaim during grace: granted.
    let rec = sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, true).unwrap();
    assert_eq!(rec.file, key(7));
    assert!(sm.client_has_state(cid));
}

#[test]
fn grace_new_open_rejected() {
    let sm = StateManager::new();
    sm.enter_grace_period();
    let cid = confirmed_client(&sm, b"c1");
    let err = sm
        .open(1, cid, b"o".to_vec(), key(7), 3, 0, false)
        .unwrap_err();
    assert_eq!(err, NfsError::Status(NFS4ERR_GRACE));
}

#[test]
fn no_grace_reclaim_open_rejected() {
    let sm = StateManager::new();
    assert!(!sm.in_grace());
    let cid = confirmed_client(&sm, b"c1");
    let err = sm
        .open(1, cid, b"o".to_vec(), key(7), 3, 0, true)
        .unwrap_err();
    assert_eq!(err, NfsError::Status(NFS4ERR_NO_GRACE));
}

#[test]
fn grace_expiry_resumes_normal_opens() {
    let sm = StateManager::new();
    sm.enter_grace_period_for(Duration::from_millis(50));
    let cid = confirmed_client(&sm, b"c1");
    assert!(sm.open(1, cid, b"o".to_vec(), key(7), 3, 0, false).is_err());
    std::thread::sleep(Duration::from_millis(80));
    assert!(!sm.in_grace());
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
    sm.enter_grace_period();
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
    sm.enter_grace_period();
    let cid = confirmed_client(&sm, b"c1");
    // Reclaim lock during grace: granted without open_stateid validation
    // (pre-restart stateids are unresolvable).
    sm.lock(cid, b"l".to_vec(), key(7), 2, 0, 100, None, true)
        .unwrap();
    // New lock during grace: rejected.
    let err = sm
        .lock(cid, b"l2".to_vec(), key(7), 2, 200, 100, None, false)
        .unwrap_err();
    assert_eq!(err, NfsError::Status(NFS4ERR_GRACE));
    sm.exit_grace_period();
    // Reclaim after grace: rejected.
    let err = sm
        .lock(cid, b"l3".to_vec(), key(7), 2, 300, 100, None, true)
        .unwrap_err();
    assert_eq!(err, NfsError::Status(NFS4ERR_NO_GRACE));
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
    let (x, y) = (
        key(7),
        FileKey {
            volume: [8; 16],
            ino: 7,
        },
    );
    // c1 has X/7 open and denies everybody else everything.
    sm.open(1, c1, b"o".to_vec(), x, 3, 3, false).unwrap();
    assert!(sm.open(1, c2, b"o".to_vec(), x, 1, 0, false).is_err());
    sm.open(1, c2, b"o".to_vec(), y, 3, 3, false).unwrap();
    sm.lock(c1, b"l".to_vec(), x, WRITE_LT, 0, 100, None, false)
        .unwrap();
    let denied = sm.lock(c2, b"l".to_vec(), x, WRITE_LT, 0, 100, None, false);
    assert!(matches!(denied, Err(NfsError::LockDenied(_))));
    sm.lock(c2, b"l".to_vec(), y, WRITE_LT, 0, 100, None, false)
        .unwrap();
}

/// The WAL, the tail stream and the state a move hands over hold these
/// bytes, written down before records had a [`FileKey`].
#[test]
fn record_bytes_do_not_name_the_volume() {
    let sid = StateId {
        seqid: 0x01020304,
        other: *b"abcdefghijkl",
    };
    let volume = [9; 16];
    let open = StateLogRecord::Open {
        clientid: 0x1122334455667788,
        owner: b"own".to_vec(),
        file: key(0x99aabbccddeeff00),
        share_access: 3,
        share_deny: 2,
        stateid: sid.clone(),
        seqid: 5,
    };
    let lock = StateLogRecord::Lock {
        clientid: 0x1122334455667788,
        owner: b"own".to_vec(),
        file: key(0x99aabbccddeeff00),
        offset: 16,
        length: u64::MAX,
        locktype: 2,
        stateid: sid,
        seqid: 5,
    };
    let open_bytes: &[u8] = b"\x03\x11\x22\x33\x44\x55\x66\x77\x88\
        \0\0\0\x03own\x99\xaa\xbb\xcc\xdd\xee\xff\0\
        \0\0\0\x03\0\0\0\x02\x01\x02\x03\x04abcdefghijkl\0\0\0\x05";
    let lock_bytes: &[u8] = b"\x06\x11\x22\x33\x44\x55\x66\x77\x88\
        \0\0\0\x03own\x99\xaa\xbb\xcc\xdd\xee\xff\0\
        \0\0\0\0\0\0\0\x10\xff\xff\xff\xff\xff\xff\xff\xff\0\0\0\x02\
        \x01\x02\x03\x04abcdefghijkl\0\0\0\x05";
    for (rec, bytes) in [(open, open_bytes), (lock, lock_bytes)] {
        assert_eq!(rec.encode(), bytes);
        // Decoding adds the volume the reader names.
        let (back, used) = StateLogRecord::decode(bytes, volume).unwrap();
        assert_eq!(used, bytes.len());
        assert_eq!(format!("{back:?}"), format!("{rec:?}"));
    }
}
