//! A [`Bucket`] wrapper for tests: delays, failures of a chosen call,
//! truncated reads and outages, over any store. Its errors are those of a
//! store that does not answer (see [`churnfs_core::health`]), but for
//! [`Fault::Broken`].
//!
//! It lives in `src` like [`crate::MemObjectStore`] so that tests of
//! other crates can use it; no production path constructs one. Faults
//! fire exactly where a test arms them; nothing here is random.

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use churnfs_core::health::unavailable;

use crate::bucket::{copy_error, Bucket, CreateError, ETag, Fetched, ObjectMeta, ReplaceError};

/// The operations of a [`Bucket`]. The calls that also return an ETag
/// count as the plain ones: `put_create_etag` is a `PutCreate`,
/// `put_etag` a `Put`, `get_if_changed` a `Get` and `list_meta` a `List`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketOp {
    PutCreate,
    Put,
    Get,
    GetRange,
    List,
    Delete,
    Head,
    PutIfMatch,
    DeleteMany,
    /// Not an operation but every read of segment data, whatever object has
    /// the segment: a `Get` or `GetRange` of a segment or a pack.
    /// Such a call counts under its own name too.
    SegmentRead,
    /// The same for the upload of a commit: a `PutCreate` of a segment or a
    /// pack. What the compaction writes is background work and does not count.
    SegmentCreate,
}

const OPS: usize = BucketOp::SegmentCreate as usize + 1;

/// `SegmentRead` or `SegmentCreate`, if the call is one.
fn segment_op(op: BucketOp, key: &str) -> Option<BucketOp> {
    let of = |dirs: &[&str]| dirs.iter().any(|d| key.contains(d));
    match op {
        BucketOp::Get | BucketOp::GetRange if of(&["/seg/", "/pack/", "/cpack/"]) => {
            Some(BucketOp::SegmentRead)
        }
        BucketOp::PutCreate if of(&["/seg/", "/pack/"]) => Some(BucketOp::SegmentCreate),
        _ => None,
    }
}

/// What goes wrong with a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// It fails and the store never saw it.
    Before,
    /// The same, but the error is no outage: waiting does not help.
    Broken,
    /// It takes effect, then the reply is lost. After a `DeleteMany`
    /// every key is reported as failed.
    After,
    /// Reads only: it succeeds but returns only the first `n` bytes.
    Short(usize),
    /// Reads only: the store says that there is no such object.
    Missing,
}

/// One armed [`FaultBucket::fail_nth`].
struct Rule {
    op: BucketOp,
    key_part: String,
    /// Matching calls left, the failing one included.
    left: usize,
    fault: Fault,
}

#[derive(Default)]
struct State {
    down: bool,
    calls: [u64; OPS],
    delays: [Duration; OPS],
    /// In the order they were armed.
    rules: Vec<Rule>,
}

/// A [`Bucket`] that passes calls on to `inner`, with injected faults.
pub struct FaultBucket {
    inner: Arc<dyn Bucket>,
    state: Mutex<State>,
}

impl FaultBucket {
    pub fn new(inner: Arc<dyn Bucket>) -> Self {
        Self {
            inner,
            state: Mutex::default(),
        }
    }

    /// Delay every call of `op` before it reaches the store.
    /// `Duration::ZERO` removes the delay.
    pub fn set_delay(&self, op: BucketOp, delay: Duration) {
        self.state.lock().unwrap().delays[op as usize] = delay;
    }

    /// Inject `fault` once, into the `n`th call (1 is the next one) of
    /// `op` whose key contains `key_part` (for `List`, the directory; for
    /// `DeleteMany`, any of the keys).
    ///
    /// Several rules may be armed. Each counts every call that matches
    /// it, whatever happens to that call. If two are due on one call,
    /// the one armed first is injected and the other is dropped.
    ///
    /// Calls from a volume's background threads count too: wait for
    /// them ([`crate::ObjectVolume::wait_gc`]) before arming a fault
    /// meant for a call of the test's own.
    pub fn fail_nth(&self, op: BucketOp, key_part: &str, n: usize, fault: Fault) {
        assert!(n > 0, "calls are counted from 1");
        assert!(
            !matches!(fault, Fault::Short(_) | Fault::Missing)
                || matches!(
                    op,
                    BucketOp::Get | BucketOp::GetRange | BucketOp::SegmentRead
                ),
            "{op:?} returns no bytes to cut short or leave out"
        );
        self.state.lock().unwrap().rules.push(Rule {
            op,
            key_part: key_part.to_string(),
            left: n,
            fault,
        });
    }

    /// While down, every call fails without reaching the store.
    pub fn set_down(&self, down: bool) {
        self.state.lock().unwrap().down = down;
    }

    /// End the outage and remove every armed fault and delay.
    pub fn heal(&self) {
        let mut st = self.state.lock().unwrap();
        st.down = false;
        st.delays = Default::default();
        st.rules.clear();
    }

    /// Calls of `op` so far, failed ones included.
    pub fn calls(&self, op: BucketOp) -> u64 {
        self.state.lock().unwrap().calls[op as usize]
    }

    /// Count a call, delay it, and fail it if it must not reach the
    /// store. Returns the fault left to apply to its reply.
    fn begin(&self, op: BucketOp, key: &str) -> io::Result<Option<Fault>> {
        let segment = segment_op(op, key);
        // The lock is released before sleeping, so that parallel calls
        // stay parallel.
        let (down, delay, fault) = {
            let mut st = self.state.lock().unwrap();
            let mut delay = st.delays[op as usize];
            st.calls[op as usize] += 1;
            if let Some(s) = segment {
                st.calls[s as usize] += 1;
                delay = delay.max(st.delays[s as usize]);
            }
            let mut due = None;
            st.rules.retain_mut(|r| {
                if (r.op != op && Some(r.op) != segment) || !key.contains(&r.key_part) {
                    return true;
                }
                r.left -= 1;
                if r.left == 0 {
                    due.get_or_insert(r.fault);
                }
                r.left > 0
            });
            (st.down, delay, due)
        };
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        if down {
            return Err(injected("outage"));
        }
        if fault == Some(Fault::Before) {
            return Err(injected(&format!("{op:?} failure")));
        }
        if fault == Some(Fault::Broken) {
            return Err(io::Error::other("injected damage"));
        }
        Ok(fault)
    }
}

fn injected(what: &str) -> io::Error {
    unavailable(io::ErrorKind::Other, format!("injected {what}"))
}

/// The error of a call that took effect, if its reply is to be lost.
fn lose_reply(fault: Option<Fault>) -> io::Result<()> {
    match fault {
        Some(Fault::After) => Err(injected("lost reply")),
        _ => Ok(()),
    }
}

/// What a read returns under `fault`.
fn cut(fault: Option<Fault>, mut data: Option<Vec<u8>>) -> io::Result<Option<Vec<u8>>> {
    lose_reply(fault)?;
    match (fault, data.as_mut()) {
        (Some(Fault::Short(n)), Some(d)) => d.truncate(n),
        (Some(Fault::Missing), _) => data = None,
        _ => {}
    }
    Ok(data)
}

impl Bucket for FaultBucket {
    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        let fault = self.begin(BucketOp::PutCreate, key)?;
        self.inner.put_create(key, data)?;
        Ok(lose_reply(fault)?)
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let fault = self.begin(BucketOp::Get, key)?;
        cut(fault, self.inner.get(key)?)
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        let fault = self.begin(BucketOp::GetRange, key)?;
        cut(fault, self.inner.get_range(key, start, len)?)
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        let fault = self.begin(BucketOp::List, dir)?;
        let keys = self.inner.list_after(dir, after)?;
        lose_reply(fault)?;
        Ok(keys)
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        let fault = self.begin(BucketOp::Delete, key)?;
        self.inner.delete(key)?;
        lose_reply(fault)
    }

    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        let fault = self.begin(BucketOp::Put, key)?;
        self.inner.put(key, data)?;
        lose_reply(fault)
    }

    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        let fault = self.begin(BucketOp::Head, key)?;
        let meta = self.inner.head(key)?;
        lose_reply(fault)?;
        Ok(meta)
    }

    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        let fault = self.begin(BucketOp::List, dir)?;
        let list = self.inner.list_meta(dir, after)?;
        lose_reply(fault)?;
        Ok(list)
    }

    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        let fault = self.begin(BucketOp::Get, key)?;
        let mut got = self.inner.get_if_changed(key, known)?;
        lose_reply(fault)?;
        match (fault, &mut got) {
            (Some(Fault::Short(n)), Fetched::Object { data, .. }) => data.truncate(n),
            (Some(Fault::Missing), _) => got = Fetched::Missing,
            _ => {}
        }
        Ok(got)
    }

    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        let fault = self.begin(BucketOp::PutCreate, key)?;
        let etag = self.inner.put_create_etag(key, data)?;
        lose_reply(fault)?;
        Ok(etag)
    }

    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        let fault = self.begin(BucketOp::Put, key)?;
        let etag = self.inner.put_etag(key, data)?;
        lose_reply(fault)?;
        Ok(etag)
    }

    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        let fault = self.begin(BucketOp::PutIfMatch, key)?;
        let etag = self.inner.put_if_match(key, data, expected)?;
        lose_reply(fault)?;
        Ok(etag)
    }

    fn delete_many(&self, keys: &[String]) -> Vec<io::Result<()>> {
        // No key contains a line break, so a rule matches within one key.
        let failed = match self.begin(BucketOp::DeleteMany, &keys.join("\n")) {
            Ok(fault) => {
                let results = self.inner.delete_many(keys);
                match lose_reply(fault) {
                    Ok(()) => return results,
                    Err(e) => e,
                }
            }
            Err(e) => e,
        };
        keys.iter().map(|_| Err(copy_error(&failed))).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::MemObjectStore;

    fn setup() -> (Arc<MemObjectStore>, FaultBucket) {
        let store = Arc::new(MemObjectStore::new());
        (store.clone(), FaultBucket::new(store))
    }

    #[test]
    fn before_fails_only_the_nth_call_and_stores_nothing() {
        let (store, b) = setup();
        b.fail_nth(BucketOp::PutCreate, "", 2, Fault::Before);
        b.put_create("a", vec![1]).unwrap();
        let e = b.put_create("b", vec![2]).unwrap_err();
        assert!(matches!(&e, CreateError::Io(_)));
        assert!(e.to_string().starts_with("injected"));
        b.put_create("c", vec![3]).unwrap();
        assert_eq!(store.object_keys(), ["a", "c"]);
        b.put_create("b", vec![2]).unwrap();
    }

    #[test]
    fn after_takes_effect_then_errors() {
        let (store, b) = setup();
        for op in [BucketOp::PutCreate, BucketOp::Put, BucketOp::Delete] {
            b.fail_nth(op, "", 1, Fault::After);
        }
        assert!(matches!(
            b.put_create("a", vec![1]),
            Err(CreateError::Io(_))
        ));
        assert_eq!(store.get("a").unwrap(), Some(vec![1]));
        assert!(b.put("a", vec![2]).is_err());
        assert_eq!(store.get("a").unwrap(), Some(vec![2]));
        assert!(b.delete("a").is_err());
        assert_eq!(store.get("a").unwrap(), None);

        // The reads lose their reply too.
        store.put("a", vec![3]).unwrap();
        for op in [BucketOp::Get, BucketOp::GetRange, BucketOp::List] {
            b.fail_nth(op, "", 1, Fault::After);
        }
        assert!(b.get("a").is_err());
        assert!(b.get_range("a", 0, 1).is_err());
        assert!(b.list_after("", None).is_err());
        b.fail_nth(BucketOp::List, "", 1, Fault::After);
        assert!(b.list_meta("", None).is_err());

        // The store's own error wins over the injected one.
        b.fail_nth(BucketOp::PutCreate, "", 1, Fault::After);
        assert!(matches!(
            b.put_create("a", vec![4]),
            Err(CreateError::Exists)
        ));
    }

    #[test]
    fn rules_count_their_own_op_and_keys() {
        let (store, b) = setup();
        b.fail_nth(BucketOp::Put, "", 1, Fault::Before);
        b.fail_nth(BucketOp::PutCreate, "/manifest/", 2, Fault::Before);
        b.get("v/seg/1").unwrap();
        b.put_create("v/seg/1", vec![1]).unwrap();
        b.put_create("v/seg/2", vec![1]).unwrap();
        b.put_create("v/manifest/1", vec![1]).unwrap();
        b.put_create("v/seg/3", vec![1]).unwrap();
        assert!(b.put_create("v/manifest/2", vec![1]).is_err());
        assert!(b.put("v/pin", vec![1]).is_err());
        assert_eq!(store.object_count(), 4);

        // For a listing the key is the directory.
        b.fail_nth(BucketOp::List, "manifest", 1, Fault::Before);
        assert_eq!(b.list_after("v/seg", None).unwrap().len(), 3);
        assert!(b.list_after("v/manifest", None).is_err());
    }

    #[test]
    fn two_rules_due_on_one_call() {
        let (store, b) = setup();
        // Both count the first call; the one armed first wins the second.
        b.fail_nth(BucketOp::PutCreate, "", 2, Fault::After);
        b.fail_nth(BucketOp::PutCreate, "", 2, Fault::Before);
        b.fail_nth(BucketOp::PutCreate, "", 3, Fault::Before);
        b.put_create("a", vec![]).unwrap();
        assert!(b.put_create("b", vec![]).is_err());
        assert!(b.put_create("c", vec![]).is_err());
        b.put_create("d", vec![]).unwrap();
        assert_eq!(store.object_keys(), ["a", "b", "d"]);
    }

    #[test]
    fn short_reads_return_a_prefix_once() {
        let (store, b) = setup();
        store.put("a", vec![1, 2, 3, 4, 5]).unwrap();
        b.fail_nth(BucketOp::Get, "", 1, Fault::Short(2));
        assert_eq!(b.get("a").unwrap(), Some(vec![1, 2]));
        assert_eq!(b.get("a").unwrap(), Some(vec![1, 2, 3, 4, 5]));
        b.fail_nth(BucketOp::GetRange, "", 1, Fault::Short(2));
        assert_eq!(b.get_range("a", 1, 3).unwrap(), Some(vec![2, 3]));
        assert_eq!(b.get_range("a", 1, 3).unwrap(), Some(vec![2, 3, 4]));
        b.fail_nth(BucketOp::Get, "", 1, Fault::Short(2));
        assert_eq!(b.get("missing").unwrap(), None);
    }

    #[test]
    fn segment_data_is_one_kind_of_call() {
        use BucketOp::{Get, GetRange, PutCreate, SegmentCreate, SegmentRead};
        let (_, b) = setup();
        for key in ["v/seg/1", "v/pack/1", "v/cpack/1", "v/page/1"] {
            b.put_create(key, vec![1, 2]).unwrap();
        }
        assert_eq!((b.calls(PutCreate), b.calls(SegmentCreate)), (4, 2));
        b.fail_nth(SegmentCreate, "", 2, Fault::Before);
        b.put_create("v/cpack/2", vec![]).unwrap();
        b.put_create("v/seg/2", vec![]).unwrap();
        assert!(b.put_create("v/pack/2", vec![]).is_err());

        for (n, short) in [(1, 0), (2, 1), (3, 2)] {
            b.fail_nth(SegmentRead, "", n, Fault::Short(1));
            let found = [
                b.get("v/page/1").unwrap(),
                b.get("v/seg/1").unwrap(),
                b.get_range("v/pack/1", 0, 2).unwrap(),
                b.get("v/cpack/1").unwrap(),
            ];
            for (i, data) in found.into_iter().enumerate() {
                let len = if i == short + 1 { 1 } else { 2 };
                assert_eq!(data.unwrap().len(), len, "{n}: {i}");
            }
        }
        assert_eq!((b.calls(Get), b.calls(GetRange)), (9, 3));
        assert_eq!(b.calls(SegmentRead), 9);

        let delay = Duration::from_millis(30);
        b.set_delay(SegmentRead, delay);
        let start = Instant::now();
        b.get_range("v/pack/1", 0, 2).unwrap();
        assert!(start.elapsed() >= delay);
        b.set_delay(SegmentRead, Duration::from_secs(3600));
        b.get("v/page/1").unwrap();
    }

    #[test]
    fn a_replace_that_lost_its_reply_is_found_by_reading_back() {
        let (store, b) = setup();
        let v1 = b.put_create_etag("a", vec![1]).unwrap();

        b.fail_nth(BucketOp::PutIfMatch, "", 1, Fault::Before);
        let r = b.put_if_match("a", vec![2], &v1);
        assert!(matches!(r, Err(ReplaceError::Io(_))), "{r:?}");
        assert_eq!(store.get("a").unwrap(), Some(vec![1]));

        b.fail_nth(BucketOp::PutIfMatch, "", 1, Fault::After);
        let r = b.put_if_match("a", vec![2], &v1);
        assert!(matches!(r, Err(ReplaceError::Io(_))), "{r:?}");
        let Fetched::Object { data, etag } = b.get_if_changed("a", Some(&v1)).unwrap() else {
            panic!("the replace took effect");
        };
        assert_eq!(data, [2]);
        // The next replace starts from the version that was read back.
        assert!(matches!(
            b.put_if_match("a", vec![3], &v1),
            Err(ReplaceError::Stale)
        ));
        b.put_if_match("a", vec![3], &etag).unwrap();
        assert_eq!(b.calls(BucketOp::PutIfMatch), 4);
        assert_eq!(b.calls(BucketOp::PutCreate), 1);
        assert_eq!(b.calls(BucketOp::Get), 1);
    }

    #[test]
    fn delete_many_faults_report_every_key_as_failed() {
        let (store, b) = setup();
        let keys = ["a", "b"].map(String::from);
        for key in &keys {
            b.put_etag(key, vec![1]).unwrap();
        }
        b.fail_nth(BucketOp::DeleteMany, "b", 1, Fault::Before);
        assert!(b.delete_many(&keys).iter().all(|r| r.is_err()));
        assert_eq!(store.object_keys(), keys);
        b.fail_nth(BucketOp::DeleteMany, "b", 1, Fault::After);
        let results = b.delete_many(&keys);
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.is_err()));
        assert_eq!(store.object_count(), 0);
        assert!(b.delete_many(&keys).iter().all(|r| r.is_ok()));
        assert_eq!(b.calls(BucketOp::DeleteMany), 3);
        assert_eq!(b.calls(BucketOp::Delete), 0);
    }

    #[test]
    fn get_if_changed_can_be_cut_short() {
        let (store, b) = setup();
        store.put("a", vec![1, 2, 3]).unwrap();
        b.fail_nth(BucketOp::Get, "", 1, Fault::Short(2));
        let Fetched::Object { data, etag } = b.get_if_changed("a", None).unwrap() else {
            panic!("no object");
        };
        assert_eq!(data, [1, 2]);
        assert_eq!(etag, store.head("a").unwrap().unwrap().etag);
    }

    #[test]
    fn a_read_can_say_that_there_is_no_object() {
        let (store, b) = setup();
        store.put("a", vec![1, 2, 3]).unwrap();
        for op in [BucketOp::Get, BucketOp::Get, BucketOp::GetRange] {
            b.fail_nth(op, "", 1, Fault::Missing);
        }
        assert_eq!(b.get("a").unwrap(), None);
        assert_eq!(b.get_range("a", 0, 1).unwrap(), None);
        assert_eq!(b.get("a").unwrap(), Some(vec![1, 2, 3]));
        b.fail_nth(BucketOp::Get, "", 1, Fault::Missing);
        assert_eq!(b.get_if_changed("a", None).unwrap(), Fetched::Missing);
    }

    #[test]
    #[should_panic(expected = "no bytes to cut short")]
    fn short_is_refused_for_other_ops() {
        setup().1.fail_nth(BucketOp::List, "", 1, Fault::Short(1));
    }

    #[test]
    fn delay_applies_to_its_op_until_removed() {
        let (_, b) = setup();
        let delay = Duration::from_millis(30);
        b.set_delay(BucketOp::Get, delay);
        let start = Instant::now();
        b.get("a").unwrap();
        assert!(start.elapsed() >= delay);

        // A delay no test would survive: only a List would wait for it.
        b.set_delay(BucketOp::Get, Duration::ZERO);
        b.set_delay(BucketOp::List, Duration::from_secs(3600));
        b.get("a").unwrap();
        b.put("a", vec![]).unwrap();
    }

    #[test]
    fn heal_removes_every_fault() {
        let (_, b) = setup();
        b.set_down(true);
        b.set_delay(BucketOp::Put, Duration::from_secs(3600));
        b.fail_nth(BucketOp::Put, "", 1, Fault::Before);
        b.heal();
        b.put("a", vec![1]).unwrap();
    }

    #[test]
    fn down_fails_every_op_until_healed() {
        use BucketOp::*;
        let (store, b) = setup();
        let etag = store.put_etag("a", vec![1]).unwrap();
        let ok = || {
            [
                b.head("a").is_ok(),
                b.get_if_changed("a", None).is_ok(),
                b.put_if_match("a", vec![1], &etag).is_ok(),
                b.put_create_etag("c", vec![1]).is_ok(),
                b.put_etag("c", vec![1]).is_ok(),
                b.delete_many(&["c".to_string()])[0].is_ok(),
                b.put_create("b", vec![1]).is_ok(),
                b.put("b", vec![2]).is_ok(),
                b.get("a").is_ok(),
                b.get_range("a", 0, 1).is_ok(),
                b.list_after("", None).is_ok(),
                b.list_meta("", None).is_ok(),
                b.delete("a").is_ok(),
            ]
        };
        b.set_down(true);
        assert_eq!(ok(), [false; 13]);
        assert_eq!(store.object_keys(), ["a"]);
        b.set_down(false);
        assert_eq!(ok(), [true; 13]);
        assert_eq!(store.object_keys(), ["b"]);
        for op in [GetRange, Delete, Head, PutIfMatch, DeleteMany] {
            assert_eq!(b.calls(op), 2, "{op:?}: failed calls count");
        }
        for op in [PutCreate, Put, Get, List] {
            assert_eq!(b.calls(op), 4, "{op:?}: with and without ETag");
        }
    }
}
