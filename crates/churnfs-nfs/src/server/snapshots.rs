//! Snapshots by a call on the admin port: made, deleted and listed by the node
//! that serves the volume. Any node takes the call and passes it on. See
//! "Snapshots by a call" in `docs/architecture.md`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use churnfs_core::engine::{
    check_snapshot_name, Fs, FsError, Made, MadeBy, SnapEntry, SnapOrigin, TxgCoord,
};
use churnfs_core::txg::Synced;
use churnfs_object::VolumeRef;

use super::{change_in, look_in, Shared, CHANGES, LOOKS};
use crate::admin_client::{self, NOT_HERE};
use crate::metrics::Metrics;
use crate::slot::VolumeSlot;
use crate::snapshot_sched::is_scheduled;

/// Calls at a time. Each may wait out an outage of the store, and the port has
/// to answer others meanwhile.
const MAX_CALLS: usize = 32;

/// So long the node that serves the volume tries, and the one that passes the
/// call on waits. The inner limit is the shorter one: the caller shall get an
/// answer, and not a connection that ends.
const OWNER_LIMIT: Duration = Duration::from_secs(10);
const FORWARD_LIMIT: Duration = Duration::from_secs(25);

/// Before the owner is looked up again, and how old that answer may be.
const PAUSE: Duration = Duration::from_secs(1);

/// Snapshots in one answer.
const MAX_PAGE: usize = 1000;

/// Why a call did nothing, or may have done something.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refused {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    /// Only for a call that another node passed on.
    NotHere,
    /// It did nothing, or nobody knows. The same call may be sent again.
    Again(String),
    NoSpace,
    Failed(String),
}

impl Refused {
    fn answer(self) -> (u16, String) {
        match self {
            Refused::BadRequest(why) => (400, why),
            Refused::NotFound(why) => (404, why),
            Refused::Conflict(why) => (409, why),
            Refused::NotHere => (NOT_HERE, "the volume is not served here".into()),
            Refused::Again(why) => (503, format!("{why}; send the same call again")),
            Refused::NoSpace => (507, "the volume is full".into()),
            Refused::Failed(why) => (500, why),
        }
    }
}

// -- what the node does that serves the volume -------------------------------

/// Make a snapshot, or find the one that the same call made before. It is in the
/// bucket when this returns, whatever the level of durability, with everything
/// that was confirmed to a client before it was made.
pub(crate) fn make(
    slot: &VolumeSlot,
    m: &Metrics,
    name: &[u8],
    origin: &SnapOrigin,
    until: Instant,
) -> Result<Made, Refused> {
    change(slot, m, until, |fs| fs.snapshot_make(name, origin))
}

/// Delete snapshot `id`. False: it is gone already.
pub(crate) fn delete(
    slot: &VolumeSlot,
    m: &Metrics,
    id: u64,
    until: Instant,
) -> Result<bool, Refused> {
    change(slot, m, until, |fs| fs.snapshot_drop(id))
}

/// See [`Fs::snapshot_page`].
pub(crate) fn list(
    slot: &VolumeSlot,
    m: &Metrics,
    after: u64,
    limit: usize,
    until: Instant,
) -> Result<Vec<SnapEntry>, Refused> {
    owned(slot)?;
    let page = look_in(
        slot,
        m,
        LOOKS,
        |e| e,
        |fs| match slot.serving() {
            true => fs.snapshot_page(after, limit),
            false => Err(FsError::Fenced),
        },
    );
    answer(slot, page, until)
}

/// Is it an object volume that this server may change?
fn owned(slot: &VolumeSlot) -> Result<(), Refused> {
    let why = "this server serves an image, or is read-only";
    match slot.volume() {
        Some(_) => Ok(()),
        None => Err(Refused::Conflict(why.into())),
    }
}

fn change<T>(
    slot: &VolumeSlot,
    m: &Metrics,
    until: Instant,
    f: impl Fn(&mut Fs) -> Result<T, FsError>,
) -> Result<T, Refused> {
    owned(slot)?;
    loop {
        let done = change_in(
            slot,
            m,
            CHANGES,
            |e| e,
            |fs| {
                // Under the lock: a move closes the gate while it holds that.
                match slot.serving() {
                    true => f(fs),
                    false => Err(FsError::Fenced),
                }
            },
        );
        let Err(FsError::Later(what)) = done else {
            return answer(slot, done, until);
        };
        // A commit makes room for the next numbers.
        if Instant::now() >= until {
            return Err(Refused::Again(format!("no more {what} until a commit")));
        }
        let (coord, id) = {
            let fs = slot.fs.read().unwrap();
            (fs.txg(), fs.mark_txg_dirty())
        };
        wait_for(slot, &coord, id, until)?;
    }
}

/// What to say once `found` may be told.
fn answer<T>(slot: &VolumeSlot, found: Result<T, FsError>, until: Instant) -> Result<T, Refused> {
    let e = match found {
        Ok(found) => return stored(slot, until).map(|()| found),
        Err(e) => e,
    };
    let why = match e {
        e if e.is_outage() => return Err(Refused::Again("the store does not answer".into())),
        FsError::Fenced | FsError::Later(_) => return Err(not_owned()),
        // These say something about the snapshots, or that nothing was done.
        FsError::AlreadyExists => {
            Refused::Conflict("there is another snapshot with this name".into())
        }
        FsError::NotEmpty => Refused::Conflict("the snapshot has forks".into()),
        FsError::NotFound => Refused::NotFound("there was never such a snapshot".into()),
        FsError::NoSpace => Refused::NoSpace,
        FsError::BadName => return Err(bad_name()),
        FsError::ReadOnly => return Err(Refused::Conflict("the volume is read-only".into())),
        e => return Err(Refused::Failed(e.to_string())),
    };
    stored(slot, until)?;
    Err(why)
}

fn not_owned() -> Refused {
    Refused::Again("this node cannot answer for the volume now".into())
}

/// Wait until the snapshots as the volume shows them are in the bucket. An answer
/// must not come from a change that a crash takes back, nor from a node that has
/// lost the volume without knowing it. A commit proves both; where none is
/// needed, the node must still be the owner now.
///
/// Not for what clients write meanwhile: while they go on, and a commit takes
/// longer than a call may, no answer would ever come.
fn stored(slot: &VolumeSlot, until: Instant) -> Result<(), Refused> {
    let (coord, ticket) = {
        let fs = slot.fs.read().unwrap();
        (fs.txg(), fs.ticket_for_snapshots())
    };
    match ticket {
        Some(id) => wait_for(slot, &coord, id, until),
        None if slot.serving() => Ok(()),
        None => Err(not_owned()),
    }
}

fn wait_for(slot: &VolumeSlot, coord: &TxgCoord, id: u64, until: Instant) -> Result<(), Refused> {
    loop {
        let left = until.saturating_duration_since(Instant::now());
        let why = match coord.wait_for(id, left.min(Duration::from_secs(1))) {
            Synced::Yes => return Ok(()),
            Synced::Failed(e) | Synced::Closed(e) => format!("the commit failed: {e}"),
            Synced::NotYet if slot.stopping() || slot.gone() => "the volume closes".into(),
            Synced::NotYet if left.is_zero() => "no commit in time, one may still come".into(),
            Synced::NotYet => continue,
        };
        return Err(Refused::Again(why));
    }
}

// -- the call ----------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
enum Call {
    Make { name: Vec<u8>, id: [u8; 16] },
    Delete(u64),
    List { after: u64, limit: usize },
}

fn bad_name() -> Refused {
    Refused::BadRequest(
        "a name has 1 to 64 bytes of UTF-8 without a slash and a zero, and is not . or ..".into(),
    )
}

/// What comes after `/snapshot/`, and the volume, if one is named.
fn parse(target: &str) -> Result<(Option<VolumeRef>, Call), Refused> {
    let bad = |what: String| Refused::BadRequest(what);
    if !target.is_ascii() {
        return Err(bad("write other characters than ASCII as %xx".into()));
    }
    let (what, query) = target.split_once('?').unwrap_or((target, ""));
    let known: &[&str] = match what {
        "create" => &["volume", "name", "id"],
        "delete" => &["volume", "snapshot"],
        "list" => &["volume", "after", "limit"],
        _ => return Err(Refused::NotFound("create, delete or list".into())),
    };
    let mut given: Vec<(&str, Vec<u8>)> = Vec::new();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if !known.contains(&key) {
            return Err(bad(format!("unknown parameter {key}")));
        }
        if given.iter().any(|(k, _)| *k == key) {
            return Err(bad(format!("{key} is given twice")));
        }
        let value = admin_client::decode(value);
        given.push((key, value.ok_or_else(|| bad(format!("{key}: bad %xx")))?));
    }
    let take = |key: &str| given.iter().find(|(k, _)| *k == key).map(|(_, v)| &v[..]);
    let must = |key: &str| take(key).ok_or_else(|| bad(format!("{key} is missing")));
    let text = |v: &[u8]| String::from_utf8_lossy(v).into_owned();
    let number = |key: &str, v: &[u8]| {
        let n = text(v).parse::<u64>();
        n.map_err(|_| bad(format!("{key} is not a number")))
    };
    let volume = take("volume").map(|v| VolumeRef::parse(&text(v)));
    let volume = volume.transpose().map_err(|e| bad(e.to_string()))?;
    let call = match what {
        "create" => {
            let name = must("name")?;
            check_snapshot_name(name).map_err(|_| bad_name())?;
            if is_scheduled(name) {
                let why = "a name that begins like this belongs to the schedule, which deletes it";
                return Err(bad(why.into()));
            }
            let id = parse_id(&text(must("id")?));
            let why = "id: 32 hex digits that are not all zero, drawn anew for each snapshot";
            Call::Make {
                name: name.to_vec(),
                id: id.ok_or_else(|| bad(why.into()))?,
            }
        }
        "delete" => Call::Delete(number("snapshot", must("snapshot")?)?),
        _ => {
            let limit = take("limit").map_or(Ok(MAX_PAGE as u64), |v| number("limit", v))?;
            if !(1..=MAX_PAGE as u64).contains(&limit) {
                return Err(bad(format!("limit: 1 to {MAX_PAGE}")));
            }
            Call::List {
                after: take("after").map_or(Ok(0), |v| number("after", v))?,
                limit: limit as usize,
            }
        }
    };
    Ok((volume, call))
}

fn parse_id(text: &str) -> Option<[u8; 16]> {
    if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let id = u128::from_str_radix(text, 16).ok()?.to_be_bytes();
    (id != [0; 16]).then_some(id)
}

/// Answer `POST /snapshot/<target>`: status and text. The caller has checked the
/// token. `forwarded`: another node passed it on.
pub(super) fn handle(target: &str, forwarded: bool, shared: &Shared) -> (u16, String) {
    let (status, mut text) = match run(target, forwarded, shared) {
        Ok(done) => done,
        Err(refused) => refused.answer(),
    };
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    (status, text)
}

/// One of the [`MAX_CALLS`].
struct Running(Arc<AtomicUsize>);

impl Running {
    fn begin(calls: &Arc<AtomicUsize>) -> Option<Self> {
        let running = Running(Arc::clone(calls));
        let before = calls.fetch_add(1, Ordering::SeqCst);
        (before < MAX_CALLS).then_some(running)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn run(target: &str, forwarded: bool, shared: &Shared) -> Result<(u16, String), Refused> {
    let (volume, call) = parse(target)?;
    let busy = || Refused::Again(format!("{MAX_CALLS} such calls are running"));
    let _running = Running::begin(&shared.snapshot_calls).ok_or_else(busy)?;
    let uuid = resolve(volume, shared)?;
    if let Some(slot) = shared.slots.get(&uuid) {
        let until = Instant::now() + OWNER_LIMIT;
        return here(&slot, &shared.metrics, call, until).map(|text| (200, text));
    }
    if forwarded {
        return Err(Refused::NotHere);
    }
    forward(target, &uuid, shared)
}

/// The uuid of the volume that is meant.
fn resolve(volume: Option<VolumeRef>, shared: &Shared) -> Result<[u8; 16], Refused> {
    let Some(cluster) = &shared.cluster else {
        let only = shared.slots.only().map(|s| s.uuid());
        let only = only.ok_or_else(|| Refused::Again("no volume is served".into()))?;
        return match volume {
            None => Ok(only),
            Some(VolumeRef::Id(id)) if id.0 == only => Ok(only),
            Some(other) => Err(Refused::NotFound(format!(
                "this server has one volume, and it is not known as {other}: leave out the \
                 volume, or give its uuid"
            ))),
        };
    };
    let unknown = |v: &VolumeRef| Refused::NotFound(format!("no volume {v}"));
    let volume = volume.ok_or_else(|| Refused::BadRequest("volume is missing".into()))?;
    match &volume {
        VolumeRef::Name(name) => match cluster.table().by_name(name.as_bytes()) {
            Some(j) => Ok(j.uuid.0),
            None if cluster.is_known() => Err(unknown(&volume)),
            None => Err(Refused::Again("this node has just started".into())),
        },
        VolumeRef::Id(id) if shared.slots.get(&id.0).is_some() => Ok(id.0),
        VolumeRef::Id(id) => match cluster.exists(&id.0) {
            Some(true) => Ok(id.0),
            Some(false) => Err(unknown(&volume)),
            None => Err(Refused::Again("the store does not answer".into())),
        },
    }
}

fn here(slot: &VolumeSlot, m: &Metrics, call: Call, until: Instant) -> Result<String, Refused> {
    match call {
        Call::Make { name, id } => {
            let now = SystemTime::now().duration_since(UNIX_EPOCH);
            let origin = SnapOrigin {
                by: MadeBy::Admin,
                call: id,
                made: now.map_or(0, |d| d.as_secs()),
                ..Default::default()
            };
            let made = make(slot, m, &name, &origin, until)?;
            Ok(format!("snapshot {}\nnew {}\n", made.id, made.new as u8))
        }
        Call::Delete(id) => {
            let deleted = delete(slot, m, id, until)?;
            Ok(format!("deleted {}\n", deleted as u8))
        }
        Call::List { after, limit } => {
            let page = list(slot, m, after, limit, until)?;
            let mut text = String::new();
            for e in &page {
                let (o, name) = (&e.origin, admin_client::encode(&e.name));
                text += &format!(
                    "{}\t{name}\t{}\t{}\t{}\t{}\t{}\n",
                    e.id,
                    o.by.name(),
                    o.uid,
                    o.made,
                    o.expiry,
                    e.forks
                );
            }
            if let Some(last) = page.last().filter(|_| page.len() == limit) {
                text += &format!("more {}\n", last.id);
            }
            Ok(text)
        }
    }
}

/// Send the call to the node that serves the volume. The node that is known may
/// be an old one: then ask the store again. What the owner says goes back as it
/// is.
fn forward(target: &str, uuid: &[u8; 16], shared: &Shared) -> Result<(u16, String), Refused> {
    let until = Instant::now() + FORWARD_LIMIT;
    let nobody =
        || Refused::Again("no node serves the volume now, or the store does not say which".into());
    let (Some(cluster), Some(admin_at)) = (&shared.cluster, &shared.admin_at) else {
        return Err(nobody());
    };
    let (path, token) = (format!("/snapshot/{target}"), shared.admin_token.as_deref());
    let mut max_age = None;
    loop {
        let node = cluster.served_at(uuid, max_age).ok_or_else(nobody)?;
        let addr = admin_at(&node);
        // The owner answers within its limit, or something is wrong with it.
        let wait = until.min(Instant::now() + OWNER_LIMIT + OWNER_LIMIT / 2);
        let why = match admin_client::post(&addr, &path, token, true, wait) {
            Ok((NOT_HERE, _)) => format!("the node at {addr} does not serve the volume any more"),
            Ok((401 | 403, _)) => {
                return Err(Refused::Again(format!(
                    "the node at {addr} refused the token of this node: all nodes need the same \
                     --admin-token-file"
                )))
            }
            Ok(answer) => return Ok(answer),
            Err(e) => format!(
                "the node at {addr} serves the volume and did not answer the call: {e} (either it \
                 waits for the store, or its admin port is not open to this node, see --admin-addr \
                 and --admin-token-file)"
            ),
        };
        if Instant::now() + PAUSE >= until || shared.state.health().stopping() {
            return Err(Refused::Again(why));
        }
        std::thread::sleep(PAUSE);
        max_age = Some(PAUSE);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_says_what_it_means_or_nothing_is_done() {
        let id = "000102030405060708090a0b0c0d0e0F";
        let make = |rest: &str| parse(&format!("create?{rest}"));
        let (volume, call) = make(&format!("volume=a&name=x%20%26+%C3%A4&id={id}")).unwrap();
        assert_eq!(volume, Some(VolumeRef::Name("a".into())));
        let want = Call::Make {
            name: "x &+\u{e4}".as_bytes().to_vec(),
            id: std::array::from_fn(|i| i as u8),
        };
        assert_eq!(call, want);
        let list = |after, limit| (None, Call::List { after, limit });
        assert_eq!(parse("list").unwrap(), list(0, 1000));
        assert_eq!(parse("list?limit=1&after=7").unwrap(), list(7, 1));
        assert_eq!(parse("delete?snapshot=9").unwrap(), (None, Call::Delete(9)));
        let zeros = "0".repeat(32);
        for bad in [
            format!("create?name=x&id={}", &id[1..]),
            format!("create?name=x&id={id}0"),
            format!("create?name=x&id=+{}", &id[1..]),
            format!("create?name=x&id={zeros}"),
            "create?name=x".into(),
            format!("create?id={id}"),
            format!("create?name=&id={id}"),
            format!("create?name=a%2Fb&id={id}"),
            format!("create?name=%2e%2e&id={id}"),
            format!("create?name=a%00&id={id}"),
            format!("create?name=%ff&id={id}"),
            format!("create?name=%f&id={id}"),
            format!("create?name=\u{fffd}&id={id}"),
            format!("create?name=daily-x&id={id}"),
            format!("create?name=d%61ily-&id={id}"),
            format!("create?name=x&id={id}&expiry=1"),
            format!("create?name=x&name=x&id={id}"),
            format!("create?name=x&id={id}&volume=a/b"),
            "delete".into(),
            "delete?snapshot=".into(),
            "delete?snapshot=-1".into(),
            "delete?snapshot=x".into(),
            "delete?name=x".into(),
            "list?limit=0".into(),
            "list?limit=1001".into(),
            "list?after=x".into(),
            "list?Limit=1".into(),
        ] {
            let r = parse(&bad);
            assert!(matches!(r, Err(Refused::BadRequest(_))), "{bad}: {r:?}");
        }
        for unknown in ["", "rename?name=x", "create/?name=x"] {
            let r = parse(unknown);
            assert!(matches!(r, Err(Refused::NotFound(_))), "{unknown}: {r:?}");
        }
    }

    #[test]
    fn a_call_that_ends_makes_room() {
        let calls = Arc::default();
        let mut running: Vec<_> = (0..MAX_CALLS)
            .map(|_| Running::begin(&calls).expect("room"))
            .collect();
        for _ in 0..3 {
            assert!(Running::begin(&calls).is_none());
        }
        running.pop();
        assert!(Running::begin(&calls).is_some());
        drop(running);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
