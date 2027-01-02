//! Forks the way they come into being: a name that the owner of the parent
//! commits, and then the first use.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;

use churnfs_core::engine::{Fs, MadeBy, NewFork};
use churnfs_object::branch::first_use_as;
use churnfs_object::segtable::{
    Change, Entry, Live, Location, Page, PageRef, PageSource, Stamp, TableError, TableRoot,
};
use churnfs_object::{Bucket, FirstUse, ForkPath, ManifestLog, ObjectVolume, VolumeId, VolumeKeys};

/// What an admin asks for, for the volume `fork`.
pub fn new_fork(name: &[u8], fork: VolumeId) -> NewFork<'_> {
    NewFork {
        name,
        uuid: fork.0,
        by: MadeBy::Admin,
        made: 1_000,
        ..Default::default()
    }
}

/// Name `fork` as a fork of snapshot `snap` of the volume `parent`, which `fs` is,
/// and commit that. Its name is its uuid.
pub fn enter(fs: &mut Fs, parent: VolumeId, snap: u64, fork: VolumeId) -> ForkPath {
    let name = fork.to_string();
    let made = fs.fork_add(snap, &new_fork(name.as_bytes(), fork)).unwrap();
    fs.commit().unwrap();
    let entry = made.key;
    ForkPath {
        fork,
        parent,
        entry,
    }
}

/// A session that no other call has.
pub fn session() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    LAST.fetch_add(1, SeqCst) + 1
}

/// The first use of a fork whose name is in the bucket.
pub fn first(bucket: &Arc<dyn Bucket>, root: &str, f: &ForkPath) -> (Fs, Arc<ObjectVolume>) {
    let owner = ("n1", session());
    let ask = &mut |f: &ForkPath| panic!("{f:?} is not in the bucket");
    match first_use_as(bucket, root, f, owner, ask).unwrap() {
        FirstUse::Opened(fs, volume) => (fs, volume),
        other => panic!("{}", said(&other)),
    }
}

/// For messages.
pub fn said(u: &FirstUse) -> &'static str {
    match u {
        FirstUse::Opened(..) => "opened",
        FirstUse::Exists => "exists",
        FirstUse::NoSuchFork => "no such fork",
        FirstUse::Dropped => "dropped",
        FirstUse::Later => "later",
    }
}

/// The table pages of a volume in the store.
pub struct Pages<'a>(pub &'a Arc<dyn Bucket>, pub &'a VolumeKeys);

impl PageSource for Pages<'_> {
    fn page(&self, r: &PageRef) -> Result<Arc<Page>, TableError> {
        let raw = self.0.get(&self.1.page(&r.name))?.expect("a page");
        Ok(Arc::new(Page::decode(&raw, r)?))
    }
}

/// Give the volume `vol` `segments` full segments that only its table knows.
pub fn enlarge(store: &Arc<dyn Bucket>, root: &str, vol: VolumeId, segments: u64) {
    let keys = VolumeKeys::new(root, vol).unwrap();
    let log = ManifestLog::in_bucket(store.clone(), &keys);
    let last = log.head(0).unwrap().unwrap();
    let mut m = last.next();
    let mut table = TableRoot::clone(&m.table);
    let first = m.next_block.div_ceil(512);
    let (end, mut n) = (first + segments, 0);
    for segno in first..end {
        let entry = Entry {
            held: 512,
            live: Live::first(512),
            at: Location::Own { epoch: 1 },
            dead: None,
        };
        table.record(Change::Add { segno, entry }).unwrap();
        if table.load() > 30_000 || segno + 1 == end {
            let at = Stamp {
                epoch: 1,
                gen: m.generation,
                secs: 0,
                n,
            };
            let merged = table.merge_to(&Pages(store, &keys), at, 0, usize::MAX);
            let merged = merged.unwrap();
            n += merged.pages.len() as u32;
            for (name, raw) in merged.pages {
                store.put_create(&keys.page(&name), raw).unwrap();
            }
            table = merged.root;
            table.drop_retired(table.retired_len()).unwrap();
        }
    }
    m.next_block = end * 512;
    m.blocks_in_use += segments * 512;
    m.table = Arc::new(table);
    log.commit(&last, &m).unwrap();
}
