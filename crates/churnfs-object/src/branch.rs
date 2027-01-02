//! The first use of a branch: how a name in the tree of snapshots of a volume
//! becomes a volume of its own. `docs/volume-scale-design.md`, "How a branch is
//! made", says why the steps are safe in this order.
//!
//! A fork is an entry first ([`Fs::fork_add`]), and that is all there is of it.
//! Whoever needs its files calls [`first_use`]. That decides with a write-once
//! object below the keys of the parent that the fork comes into being, and then
//! makes its manifest 1. Nothing is deleted here, also if the fork turns out to be
//! gone: what is left is a manifest, and maybe such an object.

use std::io;
use std::sync::Arc;

use churnfs_core::engine::{ForkEntry, ForkExpiry, ForkLevel, Fs, FsError, SnapStart};
use churnfs_core::health::missing_object;
use churnfs_core::wanted::Wanted;
use churnfs_core::BLOCK_SIZE;

use crate::bucket::CreateError;
use crate::keys::{VolumeId, VolumeKeys};
use crate::lineage::{origin, Origin, Parent};
use crate::liveness::NodeLease;
use crate::manifest::{CommitError, Manifest, ManifestLog};
use crate::volume::{commit_err, io_err, serve, state_from_manifest, wrong_format, Stamp};
use crate::{Bucket, ObjectVolume};

/// Where a fork is entered: all that a path or a file handle has to say.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ForkPath {
    /// The volume that it is, or will be.
    pub fork: VolumeId,
    pub parent: VolumeId,
    /// The key of its entry in the tree of snapshots of the parent.
    pub entry: u64,
}

/// Whether a fork comes into being. The object that says it is written once: by
/// the first use, or by the owner of the parent when the name is removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// It may exist from now on.
    Used,
    /// It never does.
    Dropped,
}

impl Decision {
    fn text(self) -> &'static str {
        match self {
            Decision::Used => "used",
            Decision::Dropped => "dropped",
        }
    }
}

/// Decide about the fork `f` of the volume of `parent`, unless somebody has
/// already. Returns what counts. None: the object was there and is gone, which
/// the owner of the parent does once the entry is.
pub(crate) fn decide(
    bucket: &dyn Bucket,
    parent: &VolumeKeys,
    f: &ForkPath,
    want: Decision,
) -> io::Result<Option<Decision>> {
    let key = parent.fork_decision(f.entry, f.fork);
    let failed = match bucket.put_create(&key, want.text().into()) {
        Ok(()) => return Ok(Some(want)),
        Err(CreateError::Exists) => None,
        // It may be there, and may be ours.
        Err(CreateError::Io(e)) => Some(e),
    };
    let Some(raw) = bucket.get(&key)? else {
        return failed.map_or(Ok(None), Err);
    };
    let all = [Decision::Used, Decision::Dropped];
    match all.into_iter().find(|d| d.text().as_bytes() == raw) {
        Some(found) => Ok(Some(found)),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{key} does not say whether the fork is used or dropped"),
        )),
    }
}

/// What came of [`first_use`].
#[allow(clippy::large_enum_variant)]
pub enum FirstUse {
    Opened(Fs, Arc<ObjectVolume>),
    /// The volume has a manifest, so this is not its first use. Open it like any
    /// other.
    Exists,
    NoSuchFork,
    /// The same. Its name is being removed, and the owner of the parent should
    /// finish that.
    Dropped,
    /// The parent has no such entry in the bucket, and its owner could not say
    /// whether there will be one. Try again.
    Later,
}

/// The answer of the owner of the parent, which is asked to commit what it has of
/// an entry that is not in the bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    /// It did that.
    Committed,
    /// Nobody has the parent, or its owner has nothing newer.
    LastWord,
    /// No answer yet.
    Later,
}

/// How often a read of the parent starts over that found an object missing.
const READS: usize = 8;

/// Make the volume of the fork `f` and open it, for the process of `lease`. `ask`
/// is the call to the owner of the parent. An error, and a crash, leave what the
/// next call goes on from.
///
/// This holds the lock of the volume in this process until `lease` has it, also
/// during `ask`. Two threads would otherwise store the same manifest 1, and both
/// take it for theirs.
pub fn first_use(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    f: &ForkPath,
    lease: &NodeLease,
    ask: &mut dyn FnMut(&ForkPath) -> Result<Asked, FsError>,
) -> Result<FirstUse, FsError> {
    let _lock = lease.log().lock_volume(f.fork.0);
    let mut maker = Maker::new(bucket, root, f, (lease.node(), lease.session()))?;
    maker.lease = Some(lease);
    let done = maker.make(ask);
    match (&done, maker.told) {
        (Ok(FirstUse::Opened(_, volume)), _) => {
            lease.add_volume(volume);
            // The session has ended meanwhile, and another node may have the fork.
            if volume.is_fenced() {
                return Err(io_err(lease.is_over()));
            }
        }
        (_, Told::Sent) => lease.leaves(f.fork),
        (_, Told::Intended) => lease.intends_no_more(f.fork),
        (_, Told::Nothing) => {}
    }
    done
}

/// [`first_use`] without a lease, for tests. Only one thread may use a session.
#[doc(hidden)]
pub fn first_use_as(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    f: &ForkPath,
    owner: (&str, u64),
    ask: &mut dyn FnMut(&ForkPath) -> Result<Asked, FsError>,
) -> Result<FirstUse, FsError> {
    Maker::new(bucket, root, f, owner)?.make(ask)
}

/// What the session object and the bucket may have heard of a first use.
#[derive(Clone, Copy)]
enum Told {
    Nothing,
    /// The volume is on the list of the session.
    Intended,
    /// Manifest 1 was sent.
    Sent,
}

/// One first use.
struct Maker<'a> {
    bucket: &'a Arc<dyn Bucket>,
    root: &'a str,
    f: &'a ForkPath,
    owner: (&'a str, u64),
    lease: Option<&'a NodeLease>,
    parent: Arc<Origin>,
    told: Told,
}

impl<'a> Maker<'a> {
    fn new(
        bucket: &'a Arc<dyn Bucket>,
        root: &'a str,
        f: &'a ForkPath,
        owner: (&'a str, u64),
    ) -> Result<Self, FsError> {
        // The manifests of two makers must differ, and only the session does that.
        if owner.1 == 0 {
            return Err(FsError::Invalid("a first use needs a session".into()));
        }
        let keys = VolumeKeys::new(root, f.parent).map_err(io_err)?;
        Ok(Self {
            bucket,
            root,
            f,
            owner,
            lease: None,
            parent: origin(bucket, keys),
            told: Told::Nothing,
        })
    }

    fn make(
        &mut self,
        ask: &mut dyn FnMut(&ForkPath) -> Result<Asked, FsError>,
    ) -> Result<FirstUse, FsError> {
        let keys = VolumeKeys::new(self.root, self.f.fork).map_err(io_err)?;
        let log = ManifestLog::in_bucket(Arc::clone(self.bucket), &keys);
        // Any manifest: number 1 may be trimmed.
        if !log.generations(0).map_err(io_err)?.is_empty() {
            return Ok(FirstUse::Exists);
        }
        let mut remembered = self.parent.remembered();
        let m = loop {
            let found = match self.find(remembered.take(), ask)? {
                Ok(found) => found,
                Err(none) => return Ok(none),
            };
            // All that can be refused is refused here: the next step writes.
            let m = self.first_manifest(&found)?;
            match self.decide()? {
                Some(Decision::Used) => break m,
                Some(Decision::Dropped) => return Ok(FirstUse::Dropped),
                // The entry is gone. A new read of the parent shows that.
                None => {}
            }
        };
        self.told = Told::Sent;
        let etag = match log.create_tagged(&m) {
            Ok(etag) => etag,
            Err(CommitError::Fenced) => {
                self.told = Told::Intended;
                return Ok(FirstUse::Exists);
            }
            // It may be stored. The next call finds it, or sends the same.
            Err(e) => return Err(commit_err(e)),
        };
        // From now on whoever removes the name finds that the volume exists. So
        // what counts is what the parent says after this moment, in a read that has
        // not begun yet.
        let (since, ticket) = (Stamp::now(), self.parent.begun());
        let (listed, named) = std::thread::scope(|s| {
            let listed = s.spawn(|| log.generations(0));
            let named = self.parent_has_it(ticket);
            (listed.join().expect("a listing panicked"), named)
        });
        // Somebody else made the volume long ago and trimmed number 1, or has taken
        // it over.
        if listed.map_err(io_err)? != [1] {
            return Ok(FirstUse::Exists);
        }
        if !named? {
            return Ok(FirstUse::NoSuchFork);
        }
        let bucket = Arc::clone(self.bucket);
        let (fs, volume) = serve(bucket, self.root, log, m, etag, since)?;
        Ok(FirstUse::Opened(fs, volume))
    }

    /// The entry and the snapshot, from what is remembered of the parent, from its
    /// newest manifest, or after its owner was asked. The inner error: there is no
    /// such fork, or not yet.
    fn find(
        &self,
        remembered: Option<Arc<Parent>>,
        ask: &mut dyn FnMut(&ForkPath) -> Result<Asked, FsError>,
    ) -> Result<Result<Found, FirstUse>, FsError> {
        let start = |fs: &Fs| fs.fork_start(self.f.entry, &self.f.fork.0);
        let found = |parent: Arc<Parent>, (entry, start)| Found {
            parent,
            entry,
            start,
        };
        if let Some(parent) = remembered {
            match read(&self.parent, &parent, start) {
                Ok(Some(has)) => return Ok(Ok(found(parent, has))),
                // It may be newer than that, or have replaced what this names.
                Ok(None) => {}
                Err(e) if e.missing_object().is_some() => {}
                Err(e) => return Err(e),
            }
        }
        let newest = || {
            let ticket = self.parent.begun();
            read_newest(&self.parent, ticket, start)
        };
        if let Some((parent, Some(has))) = newest()? {
            return Ok(Ok(found(parent, has)));
        }
        if ask(self.f)? == Asked::Later {
            return Ok(Err(FirstUse::Later));
        }
        // Also after its last word: it may have committed the entry after the read
        // above, and have nothing newer than that.
        Ok(match newest()? {
            Some((parent, Some(has))) => Ok(found(parent, has)),
            _ => Err(FirstUse::NoSuchFork),
        })
    }

    /// Manifest 1, or why there can be none.
    fn first_manifest(&self, found: &Found) -> Result<Manifest, FsError> {
        let (entry, of) = (&found.entry, &found.parent.manifest);
        if !of.writable {
            return Err(wrong_format());
        }
        let refused = |what: &str, item| {
            let what = format!("volume {}: {what} (item {item} of the plan)", self.f.fork);
            Err(FsError::IncompatibleFeature(what))
        };
        if entry.expiry != ForkExpiry::Never {
            return refused("no build removes an expired fork yet", "V4.12");
        }
        if entry.level != ForkLevel::NotSaid || entry.allowance != Default::default() {
            return refused("its settings cannot be stored yet", "5.20");
        }
        let blocks = entry.size_mib as u64 * ((1 << 20) / BLOCK_SIZE as u64);
        let blocks = (blocks != 0).then_some(blocks);
        let (key, id) = (self.f.entry, self.f.fork);
        let (owner, session) = self.owner;
        Manifest::branch_of(of, key, &found.start, id, owner, session, blocks)
            .map_err(FsError::Invalid)
    }

    /// Say in the bucket that the fork is used, and in the session object that it is
    /// about to be ours.
    fn decide(&mut self) -> Result<Option<Decision>, FsError> {
        let used = || {
            let keys = &self.parent.keys;
            decide(self.bucket.as_ref(), keys, self.f, Decision::Used).map_err(io_err)
        };
        let Some(lease) = self.lease else {
            return used();
        };
        self.told = Told::Intended;
        let (decided, intended) = std::thread::scope(|s| {
            let intended = s.spawn(|| lease.intend(self.f.fork));
            (used(), intended.join().expect("a beat panicked"))
        });
        intended.map_err(io_err)?;
        // Directly before manifest 1 is sent, which names the session.
        if lease.is_replaced() {
            return Err(io_err(lease.is_over()));
        }
        if lease.is_stopped() {
            return Err(io_err(lease.has_stopped()));
        }
        decided
    }

    /// Is the entry in the newest manifest of the parent, by a read that began after
    /// the one with number `ticket`?
    fn parent_has_it(&self, ticket: u64) -> Result<bool, FsError> {
        has_entry(&self.parent, ticket, self.f.entry, self.f.fork)
    }
}

/// What a fork starts from.
struct Found {
    parent: Arc<Parent>,
    entry: ForkEntry,
    start: SnapStart,
}

fn has_entry(parent: &Origin, ticket: u64, entry: u64, fork: VolumeId) -> Result<bool, FsError> {
    let found = read_newest(parent, ticket, |fs| fs.fork_entry(entry))?;
    let entry = found.and_then(|(_, entry)| entry);
    Ok(entry.is_some_and(|e| e.uuid == fork.0))
}

/// Does the volume of `m`, which is the first manifest of a branch, still have its
/// entry in the parent? The parent is read after this is called.
pub(crate) fn entry_is_there(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    m: &Manifest,
) -> Result<bool, FsError> {
    let (Some(l), Some(of)) = (&m.lineage, m.ancestors().last()) else {
        return Ok(false);
    };
    let keys = VolumeKeys::new(root, VolumeId(of.volume)).map_err(io_err)?;
    let parent = origin(bucket, keys);
    let ticket = parent.begun();
    has_entry(&parent, ticket, l.entry, m.volume())
}

/// Run `f` on the newest manifest of `of`, by a read that began after the one with
/// number `ticket`. Begins again if the volume goes on meanwhile and deletes what
/// this manifest names. None: there is no such volume.
fn read_newest<T>(
    of: &Origin,
    mut ticket: u64,
    f: impl Fn(&Fs) -> Result<T, FsError>,
) -> Result<Option<(Arc<Parent>, T)>, FsError> {
    for left in (0..READS).rev() {
        let parent = match of.newest_after(ticket) {
            Ok(parent) => parent,
            Err(e) if missing_object(&e).is_some() => return Ok(None),
            Err(e) => return Err(io_err(e)),
        };
        match read(of, &parent, &f) {
            Err(e) if e.missing_object().is_some() && left > 0 => ticket = of.begun(),
            done => return done.map(|found| Some((parent, found))),
        }
    }
    unreachable!("the last try returns")
}

/// Run `f` on the trees that `parent` names. What it misses is fetched side by
/// side.
fn read<T>(
    of: &Origin,
    parent: &Parent,
    f: impl Fn(&Fs) -> Result<T, FsError>,
) -> Result<T, FsError> {
    let dev = parent.device(of).map_err(io_err)?;
    let state = state_from_manifest(&parent.manifest).map_err(io_err)?;
    let fs = Fs::open_volume(dev, None, &state)?;
    let mut wanted = Wanted::default();
    loop {
        let found = wanted.without_store(|| f(&fs));
        if wanted.is_empty() {
            return found;
        }
        wanted.fetch().map_err(io_err)?;
    }
}
