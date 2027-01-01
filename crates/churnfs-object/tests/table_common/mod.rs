//! What the segment table of a manifest says, read page by page from the
//! bucket. It uses the decoder of the crate, but none of the searches that
//! decide what is live and what may be deleted.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use churnfs_core::block::BlockDevice;
use churnfs_object::segtable::{Entry, Kind, Location, Object, Page, Retired};
use churnfs_object::{Bucket, Manifest, SegmentDevice, VolumeKeys};

pub struct Table {
    keys: VolumeKeys,
    /// As the pages have them, at the places that waiting changes give them,
    /// and those that wait to be added.
    pub segments: BTreeMap<u64, Entry>,
    /// Keys of all pages.
    pub pages: Vec<String>,
    /// The records of the retired list that are not dropped, by number.
    pub retired: BTreeMap<u64, Retired>,
}

impl Table {
    pub fn read(bucket: &dyn Bucket, keys: &VolumeKeys, m: &Manifest) -> Self {
        let mut t = Table {
            keys: keys.clone(),
            segments: BTreeMap::new(),
            pages: Vec::new(),
            retired: BTreeMap::new(),
        };
        for kind in [Kind::Segments, Kind::Packs, Kind::Retired] {
            let mut todo: Vec<_> = m.table.tree(kind).root.into_iter().collect();
            while let Some(r) = todo.pop() {
                let key = keys.page(&r.name);
                let raw = bucket.get(&key).unwrap();
                let raw = raw.unwrap_or_else(|| panic!("{key} of {} is missing", m.generation));
                let page = Page::decode(&raw, &r).unwrap();
                t.pages.push(key);
                todo.extend(page.children().map(|(_, r)| *r));
                t.segments.extend(page.segments().map(|(no, e)| (no, *e)));
                t.retired.extend(page.retired().map(|(no, r)| (no, *r)));
                assert_eq!(page.packs().count(), 0, "nothing makes packs yet");
            }
        }
        t.retired
            .extend(m.table.tail_records().map(|(no, r)| (no, *r)));
        t.retired.retain(|no, _| *no >= m.table.retired_from());
        for (segno, at) in m.table.waiting_places() {
            match t.segments.get_mut(&segno) {
                Some(e) => e.at = at,
                None => {
                    // Its blocks are of no interest here.
                    let e = Entry {
                        held: 1,
                        live: churnfs_object::segtable::Live::first(1),
                        at,
                        dead: None,
                    };
                    t.segments.insert(segno, e);
                }
            }
        }
        t
    }

    pub fn dead(&self) -> Vec<u64> {
        let dead = self.segments.iter().filter(|(_, e)| e.dead.is_some());
        dead.map(|(segno, _)| *segno).collect()
    }

    /// The segments that are stored in a compacted copy, with its key.
    pub fn copies(&self) -> Vec<(u64, String)> {
        let of = |e: &Entry| e.dead.is_none() && matches!(e.at, Location::Copy(_));
        let copies = self.segments.iter().filter(|(_, e)| of(e));
        copies
            .map(|(segno, e)| (*segno, self.keys.location(*segno, &e.at)))
            .collect()
    }

    /// Keys of what a reader of this generation may ask for.
    pub fn needed(&self) -> HashSet<String> {
        let live = self.segments.iter().filter(|(_, e)| e.dead.is_none());
        let places = live.map(|(segno, e)| self.keys.location(*segno, &e.at));
        places.chain(self.pages.iter().cloned()).collect()
    }

    /// Keys of what waits to be deleted.
    pub fn garbage(&self) -> Vec<String> {
        let dead = self.segments.iter().filter(|(_, e)| e.dead.is_some());
        let places = dead.map(|(segno, e)| self.keys.location(*segno, &e.at));
        let retired = self.retired.values().map(|r| self.keys.object(&r.what));
        places.chain(retired).collect()
    }

    /// Those of them that are in the bucket. The others are deleted, and
    /// their records wait for a commit.
    pub fn undeleted(&self, bucket: &dyn Bucket) -> Vec<String> {
        let there = |k: &String| bucket.get(k).unwrap().is_some();
        self.garbage().into_iter().filter(there).collect()
    }

    /// Keys of the retired segments and copies, without the pages.
    pub fn old_places(&self) -> Vec<String> {
        let retired = self.retired.values().map(|r| r.what);
        let places = retired.filter(|what| !matches!(what, Object::Page(_)));
        places.map(|what| self.keys.object(&what)).collect()
    }
}

/// The live blocks as `Fs::check` gets them.
pub fn live_blocks(bucket: Arc<dyn Bucket>, keys: &VolumeKeys, m: &Manifest) -> BTreeSet<u64> {
    let dev = SegmentDevice::read_only(bucket, keys.clone(), m).unwrap();
    let mut blocks = BTreeSet::new();
    let gen = dev.committed_live(&mut |segno, live| {
        for i in (0..512).filter(|i| live[i / 64] >> (i % 64) & 1 == 1) {
            assert!(blocks.insert(segno * m.segment_blocks as u64 + i as u64));
        }
    });
    assert_eq!(gen.unwrap(), Some(m.generation));
    blocks
}
