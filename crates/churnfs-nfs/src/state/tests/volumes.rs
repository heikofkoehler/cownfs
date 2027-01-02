//! What belongs to one volume: its grace period, and the state that it takes
//! along in a move.

use super::*;
use std::sync::atomic::AtomicUsize;

const OTHER: [u8; 16] = [8; 16];
const LONG: Duration = Duration::from_secs(3600);

fn sid(other: [u8; 12]) -> StateId {
    StateId { seqid: 0, other }
}

/// A new open of an owner of this name, with its first step.
fn open(sm: &StateManager, cid: u64, owner: &[u8], file: FileKey) -> Result<StateId, NfsError> {
    let o = sm.open(1, cid, owner.to_vec(), file, 3, 0, false);
    o.map(|o| o.stateid)
}

fn reclaim(sm: &StateManager, cid: u64, owner: &[u8], file: FileKey) -> Result<StateId, NfsError> {
    let o = sm.open(1, cid, owner.to_vec(), file, 3, 0, true);
    o.map(|o| o.stateid)
}

/// A LOCK of a new owner without a step.
fn lock(sm: &StateManager, open: &StateId, file: FileKey, reclaim: bool) -> Result<(), NfsError> {
    let args = range(new_owner(open, b"l", 0), file, WRITE_LT, 0, 9);
    sm.lock(None, LockArgs { reclaim, ..args }).map(drop)
}

/// The volume takes its state to another server.
fn hand_over(from: &StateManager, to: &StateManager, volume: &[u8; 16]) {
    let state = from.export_volume(volume, false);
    to.import_volume(volume, &state);
    from.drop_volume(volume);
}

#[test]
fn a_grace_period_is_of_one_volume() {
    let sm = StateManager::new();
    let (c, file) = (client(&sm, [1; 8], b"c".to_vec()), FileKey::live(OTHER, 7));
    let in_it = open(&sm, c, b"a", key(7)).unwrap();
    begin_grace(&sm, LONG);
    assert!(sm.in_grace(&VOL) && !sm.in_grace(&OTHER));
    assert!(!sm.at_rest(&VOL) && sm.at_rest(&OTHER));
    let elsewhere = open(&sm, c, b"b", file).unwrap();
    lock(&sm, &elsewhere, file, false).unwrap();
    assert!(!sm.at_rest(&OTHER));
    assert_eq!(open(&sm, c, b"c", key(8)), status(NFS4ERR_GRACE));
    assert_eq!(lock(&sm, &in_it, key(7), false), status(NFS4ERR_GRACE));
    assert_eq!(reclaim(&sm, c, b"d", file), status(NFS4ERR_NO_GRACE));
    assert_eq!(lock(&sm, &elsewhere, file, true), status(NFS4ERR_NO_GRACE));
    reclaim(&sm, c, b"e", key(8)).unwrap();
    lock(&sm, &in_it, key(7), true).unwrap();
}

/// LOCKT answers like a LOCK of the same owner, also while others reclaim: what it
/// calls free may be given back to one of them yet. A release needs no volume.
#[test]
fn lockt_in_a_grace_period() {
    let sm = StateManager::new();
    let [a, b] = [1, 2].map(|n| client(&sm, [n; 8], vec![n]));
    let elsewhere = FileKey::live(OTHER, 1);
    let of_a = open(&sm, a, b"o", key(1)).unwrap();
    let far = sm
        .open(2, a, b"o".to_vec(), elsewhere, 3, 0, false)
        .unwrap();
    lock(&sm, &far.stateid, elsewhere, false).unwrap();
    begin_grace(&sm, LONG);
    lock(&sm, &of_a, key(1), true).unwrap();
    let ask = |c, file, at| sm.test_lock(c, b"l", file, READ_LT, at, 9);
    let in_snapshot = FileKey { snap: 1, ..key(1) };
    for (c, file, at) in [
        (a, key(1), 0),
        (b, key(1), 0),
        (b, key(1), 50),
        (b, in_snapshot, 0),
    ] {
        assert_eq!(ask(c, file, at), status(NFS4ERR_GRACE));
    }
    assert!(matches!(ask(b, elsewhere, 0), Err(NfsError::LockDenied(_))));
    assert_eq!(
        (ask(a, elsewhere, 0), ask(b, elsewhere, 50)),
        (Ok(()), Ok(()))
    );
    assert_eq!(sm.release_owner(a, b"l"), status(NFS4ERR_LOCKS_HELD));
    for lock in sm.locks_of(&VOL).iter().chain(&sm.locks_of(&OTHER)) {
        sm.unlock(None, &lock.stateid, 0, 9).unwrap();
    }
    sm.release_owner(a, b"l").unwrap();
    assert!(!sm.has_locks(&VOL) && !sm.has_locks(&OTHER) && sm.in_grace(&VOL));
    lock(&sm, &of_a, key(1), true).unwrap();
    sm.end_grace(&VOL);
    assert!(matches!(ask(b, key(1), 0), Err(NfsError::LockDenied(_))));
    assert_eq!((ask(a, key(1), 0), ask(b, key(1), 50)), (Ok(()), Ok(())));
    assert_eq!(ask(b, in_snapshot, 0), Ok(()));
    // Neither a client of another start nor one that is gone.
    let unknown = ask(b ^ 1 << 40, key(1), 50);
    assert_eq!(unknown, status(NFS4ERR_STALE_CLIENTID));
    sm.end_lease(a);
    assert_eq!(ask(b, key(1), 0), Ok(()));
    assert_eq!(ask(a, key(1), 0), status(NFS4ERR_EXPIRED));
    assert_eq!(sm.release_owner(a, b"l"), status(NFS4ERR_EXPIRED));
    agrees_with_itself(&sm);
}

/// A volume that comes later does not hold up one that came before.
#[test]
fn each_grace_period_has_its_own_end() {
    let sm = StateManager::new();
    let c = client(&sm, [1; 8], b"c".to_vec());
    let volumes: Vec<[u8; 16]> = (1..=5).map(|n| [n; 16]).collect();
    for (n, v) in volumes.iter().enumerate() {
        sm.begin_grace(v, LONG * (n as u32 + 1), false, None);
    }
    assert!(sm.next_grace_end().unwrap() <= Instant::now() + LONG);
    for (n, v) in volumes.iter().enumerate() {
        sm.set_grace_end(v, Instant::now());
        let over: Vec<bool> = volumes.iter().map(|v| !sm.in_grace(v)).collect();
        let want: Vec<bool> = (0..5).map(|other| other <= n).collect();
        assert_eq!(over, want);
        open(&sm, c, &[n as u8], FileKey::live(*v, 1)).unwrap();
    }
    assert!(sm.next_grace_end().is_none());
    // One that begins again counts from there.
    begin_grace(&sm, LONG);
    sm.set_grace_end(&VOL, Instant::now());
    begin_grace(&sm, LONG);
    assert!(sm.in_grace(&VOL));
    begin_grace(&sm, Duration::ZERO);
    assert!(!sm.in_grace(&VOL) && sm.at_rest(&VOL));
}

/// A reclaim has found that the volume is in its grace period, which then ends,
/// and another client gets the lock. Two would have it.
#[test]
fn no_reclaim_comes_after_a_new_lock() {
    let sm = Arc::new(StateManager::new());
    begin_grace(&sm, LONG);
    let c1 = client(&sm, [1; 8], b"1".to_vec());
    let c2 = client(&sm, [2; 8], b"2".to_vec());
    let (o1, o2) = (
        reclaim(&sm, c1, b"o", key(1)).unwrap(),
        reclaim(&sm, c2, b"o", key(1)).unwrap(),
    );
    let between = |f: Box<dyn FnOnce() + Send>| *sm.graces.between.lock().unwrap() = Some(f);
    let other = Arc::clone(&sm);
    between(Box::new(move || {
        other.set_grace_end(&VOL, Instant::now());
        lock(&other, &o2, key(1), false).unwrap();
    }));
    assert_eq!(lock(&sm, &o1, key(1), true), status(NFS4ERR_NO_GRACE));
    let locks = sm.locks_of(&VOL);
    assert!(locks.len() == 1 && locks[0].clientid == c2);

    // The same with an open that denies.
    begin_grace(&sm, LONG);
    let other = Arc::clone(&sm);
    between(Box::new(move || {
        other.set_grace_end(&VOL, Instant::now());
        let all = other.open(2, c2, b"o".to_vec(), key(2), 3, 3, false);
        all.unwrap();
    }));
    let late = reclaim(&sm, c1, b"p", key(2));
    assert_eq!(late, status(NFS4ERR_NO_GRACE));
    let opens = sm.opens_of(&VOL);
    let of_2: Vec<u64> = opens
        .iter()
        .filter(|o| o.file == key(2))
        .map(|o| o.clientid)
        .collect();
    assert_eq!(of_2, [c2]);
    agrees_with_itself(&sm);
}

/// What is asked for, in the grace period after a takeover that may have lost
/// changes, in another one, and without one.
#[test]
fn locks_are_not_given_back_after_a_loss() {
    for (grace, new, of_open, of_lock) in [
        (None, NFS4_OK, NFS4ERR_NO_GRACE, NFS4ERR_NO_GRACE),
        (Some(false), NFS4ERR_GRACE, NFS4_OK, NFS4_OK),
        (Some(true), NFS4ERR_GRACE, NFS4_OK, NFS4ERR_RECLAIM_BAD),
    ] {
        let sm = StateManager::new();
        let c = client(&sm, [1; 8], b"c".to_vec());
        let first = open(&sm, c, b"o", key(1)).unwrap();
        let step = |n, locker, at, reclaim| {
            let args = range(locker, key(1), WRITE_LT, at, 9);
            sm.lock_step(n, LockArgs { reclaim, ..args })
        };
        let locked = step(2, new_owner(&first, b"l", 1), 0, false).unwrap();
        if let Some(loss) = grace {
            sm.begin_grace(&VOL, LONG, loss, None);
        }
        let got = |r: Result<(), NfsError>| match r {
            Ok(()) => NFS4_OK,
            Err(NfsError::Status(s)) => s,
            Err(e) => panic!("{e:?}"),
        };
        assert_eq!(got(open(&sm, c, b"p", key(2)).map(drop)), new);
        assert_eq!(got(reclaim(&sm, c, b"q", key(3)).map(drop)), of_open);
        // An owner that is refused can send the next number, whatever it got.
        let old = Locker::Existing(&locked);
        assert_eq!(got(step(2, old, 20, false).map(drop)), new);
        let n = 3;
        assert_eq!(got(step(n, old, 40, true).map(drop)), {
            // Its ID has another number if the LOCK before it worked.
            match new {
                NFS4_OK => NFS4ERR_NO_GRACE,
                _ => of_lock,
            }
        });
        assert_eq!(
            got(step(3, new_owner(&first, b"m", 7), 60, true).map(drop)),
            of_lock
        );
        sm.end_grace(&VOL);
        let next = sm.locks_of(&VOL);
        let next = next.iter().find(|l| l.owner == b"l").unwrap();
        step(next.seqid + 1, Locker::Existing(&next.stateid), 80, false).unwrap();
        agrees_with_itself(&sm);
    }
}

/// While the store does not answer, nobody can reclaim.
#[test]
fn a_grace_period_is_longer_after_an_outage() {
    let sm = StateManager::new();
    begin_grace(&sm, LONG);
    let hold = sm.health().hold();
    sm.set_grace_end(&VOL, Instant::now());
    sm.end_grace_periods();
    assert!(sm.in_grace(&VOL));
    drop(hold);
    let over = Instant::now() + LONG;
    for _ in 0..2 {
        sm.set_grace_end(&VOL, Instant::now());
        sm.end_grace_periods();
        assert!(sm.in_grace(&VOL));
        let end = sm.next_grace_end().unwrap();
        assert!(end > over - Duration::from_secs(60) && end <= over, "once");
    }
}

/// Clients that ask for a volume whose gate is closed keep their leases. Only
/// the grace period of that volume gets longer: with one move after the other,
/// those of the others would never end.
#[test]
fn a_closed_gate_holds_up_no_other_volume() {
    let sm = StateManager::new();
    let soon = Duration::from_secs(600);
    let begin = |volume| {
        sm.begin_grace(volume, LONG, false, None);
        sm.set_grace_end(volume, Instant::now() + soon);
    };
    begin(&VOL);
    begin(&OTHER);
    let whole = Instant::now() + LONG;
    sm.keep_out(&VOL);
    // That of OTHER comes first and is the earlier one still.
    assert!(sm.next_grace_end().unwrap() < whole);
    sm.set_grace_end(&OTHER, Instant::now());
    sm.end_grace_periods();
    assert!(!sm.in_grace(&OTHER) && sm.in_grace(&VOL));
    assert!(sm.next_grace_end().unwrap() >= whole);
    let now = Instant::now();
    assert!(sm.health().lease_end(now, now, LONG) >= whole);
    // In a move it has no end, and gets one when it goes on.
    begin(&VOL);
    assert!(sm.freeze_grace(&VOL));
    sm.keep_out(&VOL);
    assert!(sm.next_grace_end().is_none());
    sm.thaw_grace(&VOL);
    assert!(sm.next_grace_end().unwrap() < whole);
    // One that is over stays over.
    sm.set_grace_end(&VOL, Instant::now());
    sm.keep_out(&VOL);
    assert!(!sm.in_grace(&VOL));
}

#[test]
fn what_follows_a_grace_period_runs_once() {
    let sm = StateManager::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let begin = |length| {
        calls.store(0, Ordering::SeqCst);
        let calls = Arc::clone(&calls);
        let ended: Ended = Box::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
        });
        sm.begin_grace(&VOL, length, false, Some(ended));
    };
    let called = || calls.load(Ordering::SeqCst);
    let over = || sm.set_grace_end(&VOL, Instant::now());
    begin(Duration::ZERO);
    assert_eq!(called(), 1);
    let ends: [&dyn Fn(); 3] = [
        &|| {
            over();
            sm.end_grace_periods()
        },
        &|| {
            over();
            assert!(!sm.in_grace(&VOL))
        },
        &|| assert!(sm.end_grace(&VOL)),
    ];
    for end in ends {
        begin(LONG);
        sm.end_grace_periods();
        assert!(sm.in_grace(&VOL) && called() == 0);
        end();
        sm.end_grace_periods();
        assert!(!sm.in_grace(&VOL) && !sm.end_grace(&VOL));
        assert_eq!(called(), 1);
    }
    // Not complete: the volume is gone, or its period begins again.
    begin(LONG);
    sm.drop_volume(&VOL);
    assert!(!sm.in_grace(&VOL) && called() == 0);
    begin(LONG);
    begin_grace(&sm, LONG);
    assert!(sm.end_grace(&VOL));
    assert_eq!(called(), 0);
    // In a move that is given up.
    begin(LONG);
    assert!(sm.freeze_grace(&VOL) && sm.freeze_grace(&VOL));
    over();
    sm.end_grace_periods();
    assert!(sm.in_grace(&VOL) && !sm.end_grace(&VOL) && called() == 0);
    assert!(sm.next_grace_end().is_none());
    sm.thaw_grace(&VOL);
    over();
    assert!(!sm.freeze_grace(&VOL));
    assert_eq!(called(), 1);
    sm.thaw_grace(&VOL);
    assert!(!sm.in_grace(&VOL));
}

/// Only the periods of volumes that were here before count, however they end.
#[test]
fn a_period_of_a_volume_that_was_here_is_known() {
    let sm = StateManager::new();
    let begin = |vol| sm.begin_grace(vol, LONG, false, None);
    sm.grace_is_own(&VOL);
    assert!(!sm.any_own_grace(), "it is in none");
    begin(&VOL);
    begin(&OTHER);
    assert!(!sm.any_own_grace());
    sm.grace_is_own(&VOL);
    sm.grace_is_own(&VOL);
    assert!(sm.end_grace(&OTHER) && sm.any_own_grace());
    assert!(sm.end_grace(&VOL) && !sm.any_own_grace());
    for end in [0, 1, 2] {
        begin(&VOL);
        sm.grace_is_own(&VOL);
        assert!(sm.any_own_grace());
        match end {
            0 => drop(sm.drop_volume(&VOL)),
            // Another one in its place, which is not.
            1 => begin(&VOL),
            _ => {
                sm.set_grace_end(&VOL, Instant::now());
                sm.end_grace_periods();
            }
        }
        assert!(!sm.any_own_grace(), "{end}");
    }
}

#[test]
fn the_end_of_grace_periods_costs_what_ends() {
    let sm = StateManager::new();
    let volume = |n: u32| {
        let mut id = [0; 16];
        id[12..].copy_from_slice(&n.to_be_bytes());
        id
    };
    for n in 0..250_000 {
        sm.begin_grace(&volume(n), LONG, false, None);
    }
    let looked = || {
        sm.graces.looked.store(0, Ordering::SeqCst);
        sm.end_grace_periods();
        sm.graces.looked.load(Ordering::SeqCst)
    };
    assert_eq!(looked(), 1);
    (0..7).for_each(|n| sm.set_grace_end(&volume(n), Instant::now()));
    assert_eq!(looked(), 8);
    assert!(!sm.in_grace(&volume(6)) && sm.in_grace(&volume(7)));
    (7..250_000).for_each(|n| sm.set_grace_end(&volume(n), Instant::now()));
    assert_eq!(looked(), 250_000 - 7);
    assert_eq!(looked(), 0);
    assert!(sm.next_grace_end().is_none());
    assert_eq!(sm.graces.room(), 0);
}

/// Clients without anything in the volume do not move, nor an open that its
/// client was not told of.
#[test]
fn a_volume_takes_along_what_is_in_it() {
    let sm = StateManager::with_server_id(5);
    let [c, other, asks] = [1, 2, 3].map(|n| client(&sm, [n; 8], vec![n]));
    let o = open(&sm, c, b"o", key(1)).unwrap();
    let step = |n, locker, at| sm.lock_step(n, range(locker, key(1), WRITE_LT, at, 9));
    let l = step(2, new_owner(&o, b"l", 1), 0).unwrap();
    let idle = sm.unlock_step(2, &l, 0, 9).unwrap();
    let elsewhere = sm.open(3, c, b"o".to_vec(), FileKey::live(OTHER, 1), 3, 0, false);
    let elsewhere = elsewhere.unwrap().stateid;
    let down = sm.open_downgrade(&o, 4, 3, 0).unwrap();
    open(&sm, other, b"o", FileKey::live(OTHER, 2)).unwrap();
    let args = OpenArgs {
        client: asks,
        owner: b"o",
        file: key(2),
        access: 3,
        deny: 0,
        claim: Claim::Name,
    };
    let reserved = sm.reserve(None, args).unwrap();

    let state = sm.export_volume(&VOL, true);
    drop(reserved);
    assert!(state.grace_due);
    let own = 5 << 32 | sm.boot_gen() as u64;
    assert_eq!(state.generations, [own]);
    let named: Vec<u64> = (state.records.iter())
        .filter_map(|r| match r {
            StateLogRecord::ClientConfirmed { clientid, .. } => Some(*clientid),
            _ => None,
        })
        .collect();
    assert_eq!(named, [c]);
    assert!(state.records.iter().all(|r| match r {
        StateLogRecord::Open { file, .. } => *file == key(1),
        StateLogRecord::Lock(l) => l.file == key(1) && l.length == 0,
        _ => true,
    }));

    let next = StateManager::new();
    assert_eq!(next.import_volume(&VOL, &state), state.records.len());
    agrees_with_itself(&next);
    assert!(next.find_open(&elsewhere).is_none() && next.client_count() == 1);
    // The answers were lost in the move.
    assert_eq!(next.open_downgrade(&o, 4, 3, 0).unwrap(), down);
    let more = range(Locker::Existing(&idle), key(1), WRITE_LT, 3, 9);
    next.lock_step(3, more).unwrap();
    next.close(&down, 5).unwrap();
    agrees_with_itself(&next);
}

/// The state IDs of another process are known in the volume that came from it
/// and in no other. Its client IDs are known as long as they stand here.
#[test]
fn ids_are_known_where_their_volume_is() {
    let (a, b, c) = (
        StateManager::with_server_id(1),
        StateManager::with_server_id(2),
        StateManager::with_server_id(3),
    );
    let (x, y) = (
        client(&a, [1; 8], b"x".to_vec()),
        client(&a, [2; 8], b"y".to_vec()),
    );
    let moves = open(&a, x, b"o", key(1)).unwrap();
    let closed = open(&a, x, b"p", key(2)).unwrap();
    a.close(&closed, 2).unwrap();
    let stays = open(&a, y, b"o", FileKey::live(OTHER, 1)).unwrap();
    hand_over(&a, &b, &VOL);
    let ask = |sm: &StateManager, volume, id| sm.missing_state(Some(volume), id);
    assert!(b.find_open(&moves).is_some());
    let [stranger, zero, ones] = [7, 0, 0xff].map(|byte| sid([byte; 12]));
    for (volume, id, want) in [
        (&VOL, &closed, NFS4ERR_EXPIRED),
        (&VOL, &stays, NFS4ERR_EXPIRED),
        (&OTHER, &stays, NFS4ERR_STALE_STATEID),
        (&VOL, &stranger, NFS4ERR_STALE_STATEID),
        (&VOL, &zero, NFS4ERR_BAD_STATEID),
        (&VOL, &ones, NFS4ERR_BAD_STATEID),
    ] {
        assert_eq!(ask(&b, volume, id), want, "{id:?}");
    }
    assert_eq!(b.missing_state(None, &stays), NFS4ERR_STALE_STATEID);
    assert_eq!(b.renew(y), Err(NFS4ERR_STALE_CLIENTID));
    b.renew(x).unwrap();
    let of_b = open(&b, client(&b, [3; 8], b"z".to_vec()), b"o", key(3)).unwrap();

    hand_over(&b, &c, &VOL);
    for id in [&closed, &of_b] {
        assert_eq!(ask(&c, &VOL, id), NFS4ERR_EXPIRED);
        assert_eq!(ask(&c, &OTHER, id), NFS4ERR_STALE_STATEID);
    }
    assert_eq!(ask(&b, &VOL, &closed), NFS4ERR_STALE_STATEID);
    // Back again: each process once, and no more than some.
    hand_over(&c, &b, &VOL);
    let generations = b.export_volume(&VOL, false).generations;
    assert_eq!(generations.len(), 3);
    let mut sm = b;
    for _ in 0..20 {
        let next = StateManager::new();
        hand_over(&sm, &next, &VOL);
        sm = next;
    }
    let of = |sm: &StateManager| sm.export_volume(&VOL, false).generations;
    assert_eq!(of(&sm).len(), MAX_MOVED);
    assert_eq!(*of(&sm).last().unwrap() as u32, sm.boot_gen());
    assert_eq!(ask(&sm, &VOL, &closed), NFS4ERR_STALE_STATEID);
}

#[test]
fn a_volume_goes_with_its_state_and_nothing_else() {
    let sm = StateManager::new();
    sm.keep_log();
    let c = client(&sm, [1; 8], b"c".to_vec());
    let far = FileKey::live(OTHER, 1);
    let snapshot = FileKey { snap: 3, ..key(1) };
    let a = open(&sm, c, b"o", key(1)).unwrap();
    let next = |n, file| sm.open(n, c, b"o".to_vec(), file, 3, 0, false).unwrap();
    let (far_open, in_snapshot) = (next(2, far).stateid, next(3, snapshot).stateid);
    for (open, file) in [(&a, key(1)), (&far_open, far), (&in_snapshot, snapshot)] {
        lock(&sm, open, file, false).unwrap();
    }
    let logged = || sm.log_since(1).unwrap().0;
    let before = logged().len();
    begin_grace(&sm, LONG);
    assert_eq!(sm.drop_volume(&VOL), 2);
    agrees_with_itself(&sm);
    assert!(!sm.has_opens(&VOL) && !sm.has_locks(&VOL) && sm.at_rest(&VOL));
    assert_eq!(sm.drop_volume(&VOL), 0);
    agrees_with_itself(&sm);
    sm.renew(c).unwrap();
    assert!(sm.find_open(&far_open).is_some() && sm.locks_of(&OTHER).len() == 1);
    let logged = logged().split_off(before);
    let closed = |(_, r): &(u64, StateLogRecord)| matches!(r, StateLogRecord::Close { .. });
    assert!(logged.len() == 2 && logged.iter().all(closed));
    // It made steps for the volume elsewhere.
    next(9, FileKey::live(OTHER, 2));
    sm.close(&far_open, 10).unwrap();
    agrees_with_itself(&sm);
}

/// A lock whose open is not known, and an open whose client is just being
/// removed.
#[test]
fn a_volume_goes_with_what_has_no_owner_left() {
    let sm = StateManager::new();
    let c = client(&sm, [1; 8], b"c".to_vec());
    sm.apply_record(&StateLogRecord::Lock(LockRecord {
        clientid: c,
        owner: b"l".to_vec(),
        file: key(1),
        offset: 0,
        length: 9,
        locktype: WRITE_LT,
        stateid: sid([3; 12]),
        seqid: 1,
        open: [4; 12],
    }));
    let gone = client(&sm, [2; 8], b"gone".to_vec());
    let o = open(&sm, gone, b"o", key(2)).unwrap();
    lock(&sm, &o, key(2), false).unwrap();
    let held = {
        let mut names = sm.names.lock().unwrap();
        StateManager::take_out(&mut names, &mut sm.bucket(gone), gone)
    };
    sm.drop_volume(&VOL);
    agrees_with_itself(&sm);
    sm.sweep(gone, held);
    agrees_with_itself(&sm);
}

/// An OPEN is under way while its volume goes.
#[test]
fn an_open_does_not_outlive_its_volume() {
    let sm = StateManager::new();
    let c = client(&sm, [1; 8], b"c".to_vec());
    let who = StepOwner::Name {
        client: c,
        owner: b"o",
    };
    let Begun::Run(step) = sm.begin_step(who, 1, Asked::Open(1)) else {
        panic!("it does not run");
    };
    let args = OpenArgs {
        client: c,
        owner: b"o",
        file: key(1),
        access: 3,
        deny: 0,
        claim: Claim::Name,
    };
    let reserved = sm.reserve(Some(&step), args).unwrap();
    sm.drop_volume(&VOL);
    let answer = OpenAnswer::default();
    let late = reserved.confirm(Some(step), answer).map(drop);
    assert_eq!(late, status(NFS4ERR_EXPIRED));
    assert!(sm.at_rest(&VOL));
    agrees_with_itself(&sm);
}

/// A host has registered at the node to which its volume moves, under another
/// name, and renews only its ID of that node.
#[test]
fn two_ids_of_a_client_live_together() {
    const MINE: [u8; 8] = [1; 8];
    for (here, linked) in [
        (MINE, true),
        ([2; 8], false),
        ([0; 8], false),
        ([0xff; 8], false),
    ] {
        for moved_first in [false, true] {
            let from = StateManager::new();
            let there = match here {
                [0, ..] | [0xff, ..] => here,
                _ => MINE,
            };
            let old = client(&from, there, b"at the first".to_vec());
            let o = open(&from, old, b"o", key(1)).unwrap();
            lock(&from, &o, key(1), false).unwrap();
            let sm = StateManager::new();
            let register = || client(&sm, here, b"at the second".to_vec());
            let new = if moved_first {
                hand_over(&from, &sm, &VOL);
                register()
            } else {
                let new = register();
                hand_over(&from, &sm, &VOL);
                new
            };
            agrees_with_itself(&sm);
            let locker = Locker::New {
                open: &o,
                client: Some(new),
                owner: b"m",
                seqid: 1,
            };
            let more = sm.lock_step(2, range(locker, key(1), WRITE_LT, 20, 9));
            match linked {
                true => drop(more.unwrap()),
                false => assert_eq!(more, status(NFS4ERR_BAD_STATEID)),
            }
            // It asks with the ID of this server for the lock that came along.
            let free = |owner: &[u8]| match sm.test_lock(new, owner, key(1), WRITE_LT, 0, 9) {
                Ok(()) => true,
                Err(NfsError::LockDenied(d)) => {
                    assert_eq!((d.clientid, &d.owner[..]), (old, &b"l"[..]));
                    false
                }
                Err(e) => panic!("{e:?}"),
            };
            assert_eq!((free(b"l"), free(b"x")), (linked, false));
            // It has used the same owner with its ID of this server too.
            let here_too = open(&sm, new, b"p", key(2)).unwrap();
            lock(&sm, &here_too, key(2), false).unwrap();
            let of_l = |cid| {
                let mut all = sm.locks_of(&VOL).into_iter();
                all.find(|l| (l.clientid, &l.owner[..]) == (cid, b"l"))
            };
            let id = of_l(new).unwrap().stateid;
            sm.unlock(None, &id, 0, 9).unwrap();
            let release = || sm.release_owner(new, b"l");
            let held = match linked {
                true => status(NFS4ERR_LOCKS_HELD),
                false => Ok(()),
            };
            assert_eq!(release(), held);
            assert_eq!(of_l(new).is_some(), linked, "one of two went");
            let id = of_l(old).unwrap().stateid;
            sm.unlock(None, &id, 0, 9).unwrap();
            assert_eq!(release(), Ok(()));
            assert_eq!((of_l(new), of_l(old).is_none()), (None, linked));
            agrees_with_itself(&sm);
            sm.end_lease(old);
            sm.renew(new).unwrap();
            sm.reap_expired();
            assert_eq!(sm.client_has_state(old), linked, "{here:?}, {moved_first}");
            assert_eq!(sm.has_locks(&VOL), linked);
            agrees_with_itself(&sm);
        }
    }
}

/// A host that only reads or writes, in the volume that moved or in another
/// one, keeps what it has under both of its IDs.
#[test]
fn a_use_of_either_id_keeps_both() {
    for moved_first in [false, true] {
        let from = StateManager::new();
        let old = client(&from, [1; 8], b"at the first".to_vec());
        let moved = open(&from, old, b"o", key(1)).unwrap();
        lock(&from, &moved, key(1), false).unwrap();
        let sm = StateManager::new();
        if moved_first {
            hand_over(&from, &sm, &VOL);
        }
        let new = client(&sm, [1; 8], b"at the second".to_vec());
        let there = FileKey::live(OTHER, 2);
        let own_lock = lock_at(&sm, new, b"l", there, WRITE_LT, 0, 9).unwrap();
        let own = open_of(&sm, new, there).unwrap();
        if !moved_first {
            hand_over(&from, &sm, &VOL);
        }
        let both = |live: bool| {
            sm.reap_expired();
            let have = [old, new].map(|cid| sm.client_has_state(cid));
            assert_eq!(have, [live; 2], "{moved_first}");
        };
        for id in [&moved, &own, &own_lock] {
            sm.end_lease(old);
            let runs = sm.use_state(id).unwrap();
            sm.end_lease(new);
            both(true);
            drop(runs);
            both(true);
        }
        sm.end_lease(new);
        both(false);
        assert!(!sm.has_locks(&VOL));
    }
}

/// Two clients that registered at one server are two, whatever they call
/// themselves, also after its log was read.
#[test]
fn clients_of_one_server_are_not_put_together() {
    let sm = StateManager::new();
    sm.keep_log();
    let (a, b) = (
        client(&sm, [1; 8], b"a".to_vec()),
        client(&sm, [1; 8], b"b".to_vec()),
    );
    let of_a = open(&sm, a, b"o", key(1)).unwrap();
    open(&sm, b, b"o", key(1)).unwrap();
    lock(&sm, &of_a, key(1), false).unwrap();
    for sm in [&replayed(&sm), &sm] {
        let ask = |c| sm.test_lock(c, b"l", key(1), WRITE_LT, 0, 9);
        assert!(ask(a).is_ok() && matches!(ask(b), Err(NfsError::LockDenied(_))));
        assert_eq!(sm.release_owner(a, b"l"), status(NFS4ERR_LOCKS_HELD));
        assert_eq!(sm.release_owner(b, b"l"), Ok(()));
    }
    for sm in [replayed(&sm), sm] {
        sm.end_lease(a);
        sm.renew(b).unwrap();
        sm.reap_expired();
        assert!(!sm.client_has_state(a) && sm.client_has_state(b));
        agrees_with_itself(&sm);
    }
}

/// One owner has files in two volumes, which move one after the other.
#[test]
fn an_owner_comes_with_each_of_its_volumes() {
    let (a, b) = (StateManager::new(), StateManager::new());
    let c = client(&a, [1; 8], b"c".to_vec());
    let far = FileKey::live(OTHER, 1);
    let one = open(&a, c, b"o", key(1)).unwrap();
    let two = a.open(2, c, b"o".to_vec(), far, 3, 0, false).unwrap();
    hand_over(&a, &b, &VOL);
    let one = b.open_downgrade(&one, 3, 3, 0).unwrap();
    let two = a.open_downgrade(&two.stateid, 7, 3, 0).unwrap();
    agrees_with_itself(&a);
    hand_over(&a, &b, &OTHER);
    agrees_with_itself(&b);
    assert!(a.at_rest(&VOL) && a.at_rest(&OTHER) && a.knows(c));
    let one = b.open_downgrade(&one, 8, 3, 0).unwrap();
    b.close(&two, 9).unwrap();
    b.close(&one, 10).unwrap();
    agrees_with_itself(&b);
}
