//! What the segment table of a manifest says, read page by page from the
//! bucket. It uses the decoder of the crate, but none of the searches that
//! decide what is live and what may be deleted.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use churnfs_core::block::BlockDevice;
use churnfs_object::segtable::{Entry, Kind, Location, Object, PackEntry, Page, Retired};
use churnfs_object::{Bucket, Manifest, SegmentDevice, VolumeKeys};

pub struct Table {
    keys: VolumeKeys,
    /// As the pages have them, at the places that waiting changes give them,
    /// and those that wait to be added.
    pub segments: BTreeMap<u64, Entry>,
    /// As the pages have them.
    pub packs: BTreeMap<u64, PackEntry>,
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
            packs: BTreeMap::new(),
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
                t.packs.extend(page.packs().map(|(no, p)| (no, *p)));
            }
        }
        t.retired
            .extend(m.table.tail_records().map(|(no, r)| (no, *r)));
        t.retired.retain(|no, _| *no >= m.table.retired_from());
        t.count_packs(m);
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

    /// Every pack knows its segments: those that the pages have in it, and
    /// those that waiting changes of `m` put there.
    fn count_packs(&self, m: &Manifest) {
        let mut counts = BTreeMap::<u64, (u32, u64)>::new();
        let places = self.segments.values().filter(|e| e.dead.is_none());
        let waiting = m.table.waiting_places().map(|(_, at)| at);
        for at in places.map(|e| e.at).chain(waiting) {
            if let Location::Pack { no, name, len, .. } = at {
                let c = counts.entry(no).or_default();
                *c = (c.0 + 1, c.1 + len as u64);
                if let Some(p) = self.packs.get(&no) {
                    assert_eq!(p.name, name, "pack {no}");
                }
            }
        }
        for (no, p) in &self.packs {
            let count = counts.get(no).copied().unwrap_or_default();
            assert_eq!((p.segments, p.live_bytes), count, "pack {no}");
            assert_eq!(p.dead.is_some(), count.0 == 0, "pack {no}");
        }
    }

    pub fn dead(&self) -> Vec<u64> {
        let dead = self.segments.iter().filter(|(_, e)| e.dead.is_some());
        dead.map(|(segno, _)| *segno).collect()
    }

    /// The segments that the compaction moved, with the key of their pack and
    /// their bytes in it.
    pub fn moved(&self) -> Vec<(u64, String, u32)> {
        let live = self.segments.iter().filter(|(_, e)| e.dead.is_none());
        live.filter_map(|(segno, e)| match e.at {
            Location::Pack { name, len, .. } if name.of_compaction() => {
                Some((*segno, self.keys.pack(&name), len))
            }
            _ => None,
        })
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
        // A dead segment in a pack has no object of its own.
        let own = |e: &Entry| e.dead.is_some() && !matches!(e.at, Location::Pack { .. });
        let dead = self.segments.iter().filter(|(_, e)| own(e));
        let places = dead.map(|(segno, e)| self.keys.location(*segno, &e.at));
        let packs = self.packs.values().filter(|p| p.dead.is_some());
        let packs = packs.map(|p| self.keys.pack(&p.name));
        let retired = self.retired.values().map(|r| self.keys.object(&r.what));
        places.chain(packs).chain(retired).collect()
    }

    /// Those of them that are in the bucket. The others are deleted, and
    /// their records wait for a commit.
    pub fn undeleted(&self, bucket: &dyn Bucket) -> Vec<String> {
        let there = |k: &String| bucket.get(k).unwrap().is_some();
        self.garbage().into_iter().filter(there).collect()
    }

    /// Keys of the retired segments and packs, without the pages.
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
    assert_eq!(gen.unwrap().map(|c| c.generation), Some(m.generation));
    blocks
}
