//! The check of the store at the start of a process.
//!
//! A commit rests on `If-None-Match`, a session on `If-Match`. A store that
//! takes these headers and ignores them looks healthy until two nodes write the
//! same volume. So each process that is going to write asks first, with a small
//! object of its own below `cluster/check/`:
//!
//! 1. Create it: done.
//! 2. Create it again: refused.
//! 3. Replace it, if it still has the ETag of step 1: done, with a new ETag.
//! 4. The same once more: refused.
//! 5. Delete it. If that fails, it stays for a later process.
//!
//! A request that was repeated can find what the lost one did, and somebody
//! else may have deleted the object. So a wrong answer counts only if the next
//! try, with a new object, gets the same one. No answer says nothing about the
//! store.

use std::io;
use std::time::{Duration, Instant};

use churnfs_core::health::{is_outage, Pauses};

use crate::bucket::{Bucket, CreateError, ReplaceError};
use crate::gc::now_secs;
use crate::keys::ClusterKeys;
use crate::volume::random_uuid;

/// What an earlier process left behind is deleted after this time.
const LEFT_BEHIND_SECS: u64 = 24 * 3600;

const IGNORES_CREATE: &str = "the store ignores If-None-Match: two writers could both commit, \
                              so it cannot be used";
const REFUSES_CREATE: &str = "the store answers If-None-Match wrongly: it says that a new object \
                              exists already, so it cannot be used";
const IGNORES_MATCH: &str = "the store ignores If-Match: two nodes could both own a volume, \
                             so it cannot be used";
const REFUSES_MATCH: &str = "the store answers If-Match wrongly: it refuses the ETag that it gave \
                             before, so it cannot be used";
const SAME_ETAG: &str = "the store gives other content the same ETag, so If-Match protects \
                         nothing and it cannot be used";

enum Failed {
    /// The answer is not the one of a store that can be used.
    Wrong(&'static str),
    Io(io::Error),
}

impl From<io::Error> for Failed {
    fn from(e: io::Error) -> Self {
        Failed::Io(e)
    }
}

/// Does the store honour `If-None-Match` and `If-Match`? Every commit and every
/// heartbeat rests on that. Call it once for each process, before its first
/// write. While the store does not answer it tries again, for as long as
/// `patience`.
///
/// Best with a handle that does not repeat requests itself, as
/// [`crate::LivenessPolicy::limits`] makes one.
pub fn check_conditional_writes(
    bucket: &dyn Bucket,
    root: &str,
    patience: Duration,
) -> io::Result<()> {
    check_at(bucket, root, patience, now_secs())
}

fn check_at(bucket: &dyn Bucket, root: &str, patience: Duration, now: u64) -> io::Result<()> {
    let keys = ClusterKeys::new(root)?;
    let begin = Instant::now();
    let is_over = || begin.elapsed() >= patience;
    let mut pauses = Pauses::default();
    let mut cleaned = false;
    let mut seen = Vec::new();
    loop {
        let mut run = || {
            if !cleaned {
                delete_old(bucket, &keys, now)?;
                cleaned = true;
            }
            try_once(bucket, &keys, now)
        };
        match run() {
            Ok(()) => return Ok(()),
            Err(Failed::Wrong(what)) if seen.contains(&what) => return Err(io::Error::other(what)),
            Err(Failed::Wrong(what)) => seen.push(what),
            Err(Failed::Io(e)) if is_refusal(&e) => return Err(e),
            Err(Failed::Io(e)) if is_over() => {
                let why =
                    "the store gives no usable answer, so conditional writes could not be checked";
                return Err(io::Error::new(e.kind(), format!("{why}: {e}")));
            }
            Err(Failed::Io(_)) => pauses.sleep(is_over),
        }
    }
}

/// Waiting does not help: the store does not know the request or does not
/// allow it, or sends no ETag. For a running server these are outages
/// ([`churnfs_core::health`]), and the client passes them on as text only.
fn is_refusal(e: &io::Error) -> bool {
    let text = e.to_string();
    // S3 says 400 for this one too, and the next try may be quicker.
    let passes = text.contains("<Code>RequestTimeout</Code>");
    let refusals = [
        "non-2xx status code: 400",
        "non-2xx status code: 401",
        "non-2xx status code: 403",
        "non-2xx status code: 501",
        "lacked the necessary privileges",
        "lacked valid authentication credentials",
        "ETag Header missing",
    ];
    !is_outage(e) || !passes && refusals.iter().any(|r| text.contains(r))
}

fn delete_old(bucket: &dyn Bucket, keys: &ClusterKeys, now: u64) -> io::Result<()> {
    let mut old = bucket.list_after(&keys.checks_dir(), None)?;
    old.retain(|key| {
        keys.parse_check(key)
            .is_some_and(|secs| secs.saturating_add(LEFT_BEHIND_SECS) < now)
    });
    if !old.is_empty() {
        // What stays is there for the next process.
        let _ = bucket.delete_many(&old);
    }
    Ok(())
}

fn try_once(bucket: &dyn Bucket, keys: &ClusterKeys, now: u64) -> Result<(), Failed> {
    let random = u64::from_le_bytes(random_uuid()?[..8].try_into().expect("8 bytes"));
    let key = keys.check(now, random);
    let result = steps(bucket, &key, random);
    let _ = bucket.delete(&key);
    result
}

fn steps(bucket: &dyn Bucket, key: &str, random: u64) -> Result<(), Failed> {
    let data = |step: u32| format!("{random:016x} {step}").into_bytes();
    let first = match bucket.put_create_etag(key, data(1)) {
        Ok(etag) => etag,
        Err(CreateError::Exists) => return Err(Failed::Wrong(REFUSES_CREATE)),
        Err(CreateError::Io(e)) => return Err(Failed::Io(e)),
    };
    match bucket.put_create_etag(key, data(2)) {
        Ok(_) => return Err(Failed::Wrong(IGNORES_CREATE)),
        Err(CreateError::Exists) => {}
        Err(CreateError::Io(e)) => return Err(Failed::Io(e)),
    }
    match bucket.put_if_match(key, data(3), &first) {
        Ok(second) if second == first => return Err(Failed::Wrong(SAME_ETAG)),
        Ok(_) => {}
        Err(ReplaceError::Stale) => return Err(Failed::Wrong(REFUSES_MATCH)),
        Err(ReplaceError::Io(e)) => return Err(Failed::Io(e)),
    }
    match bucket.put_if_match(key, data(4), &first) {
        Ok(_) => Err(Failed::Wrong(IGNORES_MATCH)),
        Err(ReplaceError::Stale) => Ok(()),
        Err(ReplaceError::Io(e)) => Err(Failed::Io(e)),
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::{Arc, Mutex};

    use churnfs_core::health::unavailable;

    use super::*;
    use crate::bucket::ETag;
    use crate::{FaultBucket, MemObjectStore};

    const LONG: Duration = Duration::from_secs(60);
    const DAY: u64 = LEFT_BEHIND_SECS;
    /// The requests of a check that finds nothing wrong, as `Double` names them.
    const STEPS: [&str; 6] = ["list", "1", "2", "3", "4", "delete"];

    /// What the store does with a request.
    #[derive(Clone, Copy, PartialEq)]
    enum Act {
        Right,
        /// Takes the write, whatever its header says.
        IgnoreHeader,
        /// Refuses the write, although the header allows it.
        Refuse,
        /// Fails, and the store did nothing.
        Before,
        /// Does it, and the answer is lost.
        After,
        /// Another error than an outage.
        Error,
        /// The process ends right after the request.
        Die,
        /// Somebody deletes the object right after the request.
        Delete,
    }

    /// A store in memory whose mistakes a test chooses: `act` gets the step
    /// and how often it came before.
    struct Double {
        mem: MemObjectStore,
        one_etag: bool,
        asked: Mutex<Vec<String>>,
        act: Box<dyn Fn(&str, usize) -> Act + Send + Sync>,
    }

    impl Double {
        fn new(act: impl Fn(&str, usize) -> Act + Send + Sync + 'static) -> Self {
            Self {
                mem: MemObjectStore::new(),
                one_etag: false,
                asked: Mutex::default(),
                act: Box::new(act),
            }
        }

        fn asked(&self) -> Vec<String> {
            self.asked.lock().unwrap().clone()
        }

        /// The request `step`, which `run` carries out.
        fn call<T, E: From<io::Error>>(
            &self,
            step: &str,
            key: &str,
            run: impl FnOnce(Act) -> Result<T, E>,
        ) -> Result<T, E> {
            let before = {
                let mut asked = self.asked.lock().unwrap();
                asked.push(step.to_string());
                asked.iter().filter(|s| *s == step).count() - 1
            };
            let act = (self.act)(step, before);
            let lost = || unavailable(io::ErrorKind::TimedOut, "injected").into();
            match act {
                Act::Before => return Err(lost()),
                Act::Error => return Err(io::Error::other("501 from the store").into()),
                _ => {}
            }
            let result = run(act);
            match act {
                Act::After => Err(lost()),
                Act::Die => panic!("the process ends after {step}"),
                Act::Delete => {
                    self.mem.delete(key).unwrap();
                    result
                }
                _ => result,
            }
        }

        fn tag(&self, tag: ETag) -> ETag {
            match self.one_etag {
                true => ETag::new("same".into()),
                false => tag,
            }
        }
    }

    fn step_of(data: &[u8]) -> String {
        let text = std::str::from_utf8(data).unwrap();
        text.split_once(' ').unwrap().1.to_string()
    }

    impl Bucket for Double {
        fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
            self.call("list", dir, |_| self.mem.list_after(dir, after))
        }
        fn delete(&self, key: &str) -> io::Result<()> {
            self.call("delete", key, |_| self.mem.delete(key))
        }
        fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
            self.call(&step_of(&data), key, |act| {
                let tag = match act {
                    Act::IgnoreHeader => self.mem.put_etag(key, data)?,
                    Act::Refuse => return Err(CreateError::Exists),
                    _ => self.mem.put_create_etag(key, data)?,
                };
                Ok(self.tag(tag))
            })
        }
        fn put_if_match(
            &self,
            key: &str,
            data: Vec<u8>,
            expected: &ETag,
        ) -> Result<ETag, ReplaceError> {
            self.call(&step_of(&data), key, |act| {
                let tag = match act {
                    Act::IgnoreHeader => self.mem.put_etag(key, data)?,
                    Act::Refuse => return Err(ReplaceError::Stale),
                    _ if self.one_etag => self.mem.put_etag(key, data)?,
                    _ => self.mem.put_if_match(key, data, expected)?,
                };
                Ok(self.tag(tag))
            })
        }
        crate::pass_on!(mem: get get_range head list_meta get_if_changed put_etag);
    }

    fn check(store: &Double, patience: Duration) -> Result<(), String> {
        check_at(store, "r", patience, 5 * DAY).map_err(|e| e.to_string())
    }

    /// Objects left below the directory of the checks.
    fn left(store: &dyn Bucket) -> Vec<String> {
        store.list_after("r/cluster/check", None).unwrap()
    }

    #[test]
    fn a_store_that_ignores_a_header_is_refused() {
        type Wrong = fn(&str) -> bool;
        let cases: [(Act, Wrong, &str); 6] = [
            (Act::IgnoreHeader, |s| s == "2", IGNORES_CREATE),
            (Act::IgnoreHeader, |s| s == "4", IGNORES_MATCH),
            (Act::Refuse, |s| s == "1", REFUSES_CREATE),
            (Act::Refuse, |s| s == "3", REFUSES_MATCH),
            // As the two kinds of stores are: everything is taken.
            (Act::IgnoreHeader, |s| s == "1" || s == "2", IGNORES_CREATE),
            (Act::IgnoreHeader, |s| s == "3" || s == "4", IGNORES_MATCH),
        ];
        for (act, wrong, want) in cases {
            let store = Double::new(move |step, _| if wrong(step) { act } else { Act::Right });
            assert_eq!(check(&store, LONG).unwrap_err(), want);
            assert!(left(&store.mem).is_empty());
            // It says so after the second try, not when it runs out of time.
            let tries = store.asked().iter().filter(|s| *s == "1").count();
            assert_eq!(tries, 2, "{want}");
        }
        let store = Double {
            one_etag: true,
            ..Double::new(|_, _| Act::Right)
        };
        assert_eq!(check(&store, LONG).unwrap_err(), SAME_ETAG);
        for (text, header) in [
            (IGNORES_CREATE, "If-None-Match"),
            (REFUSES_CREATE, "If-None-Match"),
            (IGNORES_MATCH, "If-Match"),
            (REFUSES_MATCH, "If-Match"),
            (SAME_ETAG, "If-Match"),
        ] {
            assert!(text.contains(header), "{text}");
        }
    }

    #[test]
    fn good_stores_pass() {
        let mem: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let stores: [Arc<dyn Bucket>; 3] = [
            mem.clone(),
            Arc::new(crate::sparse_mem::SparseMemStore::new()),
            Arc::new(FaultBucket::new(mem)),
        ];
        for store in stores {
            check_conditional_writes(store.as_ref(), "r", LONG).unwrap();
            assert!(left(store.as_ref()).is_empty());
            // A root may be empty.
            check_conditional_writes(store.as_ref(), "", LONG).unwrap();
        }
    }

    #[test]
    fn six_requests() {
        let store = Double::new(|_, _| Act::Right);
        check(&store, LONG).unwrap();
        assert_eq!(store.asked(), STEPS);
        assert!(left(&store.mem).is_empty());
    }

    /// An outage says nothing about the store. One of the delete does not
    /// matter at all.
    #[test]
    fn an_outage_is_no_verdict() {
        for act in [Act::Before, Act::After] {
            for step in STEPS {
                let hit = move |s: &str| s == step;
                let once = Double::new(move |s, n| match hit(s) && n == 0 {
                    true => act,
                    false => Act::Right,
                });
                assert_eq!(check(&once, LONG), Ok(()), "{step}");
                let tries = once.asked().iter().filter(|s| *s == "4").count();
                let sent_twice = step == "4";
                assert_eq!(tries, 1 + sent_twice as usize, "{step}");

                let always = Double::new(move |s, _| match hit(s) {
                    true => act,
                    false => Act::Right,
                });
                let result = check(&always, Duration::from_millis(250));
                if step == "delete" {
                    assert_eq!(result, Ok(()));
                    continue;
                }
                let e = result.unwrap_err();
                let want =
                    "the store gives no usable answer, so conditional writes could not be checked";
                assert!(e.starts_with(want), "{step}: {e}");
                assert!(!e.contains("If-"), "{step}: {e}");
            }
        }
    }

    /// Waiting would not help, so it does not wait.
    #[test]
    fn another_error_refuses_at_once() {
        for step in &STEPS[..5] {
            let store = Double::new(move |s, _| match s == *step {
                true => Act::Error,
                false => Act::Right,
            });
            assert_eq!(check(&store, LONG).unwrap_err(), "501 from the store");
            assert_eq!(store.asked().iter().filter(|s| s == step).count(), 1);
        }
    }

    /// Somebody takes the object for an old one. Once is not held against the
    /// store.
    #[test]
    fn a_deleted_object_is_no_verdict() {
        for (step, tries) in [("1", 2), ("2", 2), ("3", 1)] {
            let store = Double::new(move |s, n| match s == step && n == 0 {
                true => Act::Delete,
                false => Act::Right,
            });
            assert_eq!(check(&store, LONG), Ok(()), "{step}");
            let first = store.asked().iter().filter(|s| *s == "1").count();
            assert_eq!(first, tries, "{step}");
            assert!(left(&store.mem).is_empty());
        }
    }

    /// The client repeats a request whose answer was lost, and finds its own.
    #[test]
    fn a_repeated_request_is_no_verdict() {
        for step in ["1", "3"] {
            let store = Double::new(move |s, n| match s == step && n == 0 {
                true => Act::Refuse,
                false => Act::Right,
            });
            assert_eq!(check(&store, LONG), Ok(()), "{step}");
        }
        // Wrong answers of different kinds do not add up to one.
        let store = Double::new(|s, n| match (s, n) {
            ("1", 0) | ("3", 0) => Act::Refuse,
            ("2", 0) | ("4", 0) => Act::IgnoreHeader,
            _ => Act::Right,
        });
        assert_eq!(check(&store, LONG), Ok(()));
    }

    #[test]
    fn checks_at_once() {
        let store = Double::new(|_, _| Act::Right);
        std::thread::scope(|s| {
            for _ in 0..50 {
                s.spawn(|| check(&store, LONG).unwrap());
            }
        });
        assert_eq!(store.asked().len(), 300);
        assert!(left(&store.mem).is_empty());
    }

    /// A process that ends during its check leaves an object. Who starts a day
    /// later deletes it, and nobody sooner: its check may still go on.
    #[test]
    fn what_was_left_behind_is_deleted() {
        for step in &STEPS[1..5] {
            let store = Double::new(move |s, n| match s == *step && n == 0 {
                true => Act::Die,
                false => Act::Right,
            });
            catch_unwind(AssertUnwindSafe(|| check(&store, LONG))).unwrap_err();
            let there = left(&store.mem);
            assert_eq!(there.len(), 1, "{step}");
            for (now, want) in [(5 * DAY, &there[..]), (6 * DAY, &there), (6 * DAY + 1, &[])] {
                check_at(&store, "r", LONG, now).unwrap();
                assert_eq!(left(&store.mem), want, "{step}");
            }
        }
        // Nothing else is deleted, whatever its name looks like.
        let store = MemObjectStore::new();
        let keys = [
            "0-0",
            "x",
            "0000000000000000",
            "0000000000000000-0000000000000000x",
        ];
        let keys = keys.map(|k| format!("r/cluster/check/{k}"));
        for key in &keys {
            store.put_create(key, Vec::new()).unwrap();
        }
        check_at(&store, "r", LONG, 9 * DAY).unwrap();
        assert_eq!(left(&store).len(), keys.len());
    }
}
