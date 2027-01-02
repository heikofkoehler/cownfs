//! pNFS file layout state (RFC 5661 §12).
//!
//! v1 scope: single data server, used as a staging area. LAYOUTGET
//! allocates a run of DS block IDs for a file range; the client writes
//! blocks to the DS directly; LAYOUTCOMMIT verifies checksums from the
//! DS and swings the CoW B-tree pointers. No multi-DS striping yet.

use crate::slot::FileKey;

/// An outstanding layout: a file range mapped to DS block IDs.
#[derive(Debug, Clone)]
pub struct Layout {
    pub session_id: [u8; 16],
    pub file: FileKey,
    pub offset: u64,
    pub length: u64,
    pub first_block_id: u64,
    pub nblocks: u64,
    /// Set when the MDS recalls this layout (e.g., file deleted).
    /// A commit against a recalled layout is rejected.
    pub recalled: bool,
}

pub struct LayoutTable {
    next_block_id: u64,
    layouts: Vec<Layout>,
}

impl LayoutTable {
    pub fn new() -> Self {
        LayoutTable {
            // DS block IDs start at 1<<20 to avoid colliding with any
            // small IDs a test might use directly. The DS stores block id
            // N at byte offset N*4096 of a sparse file, so the base must
            // stay well under filesystem file-size limits: 1<<32 put the
            // first block at 16 TiB, past ext4's maximum (EFBIG on Linux).
            next_block_id: 1 << 20,
            layouts: Vec::new(),
        }
    }

    /// Allocate DS block IDs for [offset, offset+length) on `file`.
    pub fn layout_get(
        &mut self,
        session_id: [u8; 16],
        file: FileKey,
        offset: u64,
        length: u64,
    ) -> Layout {
        let nblocks = length.div_ceil(4096);
        let first = self.next_block_id;
        self.next_block_id += nblocks;
        let l = Layout {
            session_id,
            file,
            offset,
            length,
            first_block_id: first,
            nblocks,
            recalled: false,
        };
        self.layouts.push(l.clone());
        l
    }

    /// Find the layout covering a commit range. Does not remove it;
    /// LAYOUTRETURN releases.
    pub fn find(
        &self,
        session_id: &[u8; 16],
        file: FileKey,
        offset: u64,
        length: u64,
    ) -> Option<&Layout> {
        self.layouts.iter().find(|l| {
            l.session_id == *session_id
                && l.file == file
                && l.offset <= offset
                && offset.saturating_add(length) <= l.offset.saturating_add(l.length)
        })
    }

    /// Release layouts overlapping [offset, offset+length). A length of
    /// 2^64-1 means up to the end of the file.
    /// Returns the number released.
    pub fn layout_return(
        &mut self,
        session_id: &[u8; 16],
        file: FileKey,
        offset: u64,
        length: u64,
    ) -> usize {
        let before = self.layouts.len();
        self.layouts.retain(|l| {
            !(l.session_id == *session_id
                && l.file == file
                && l.offset < offset.saturating_add(length)
                && offset < l.offset.saturating_add(l.length))
        });
        before - self.layouts.len()
    }

    /// The volume is not served here any more: its layouts go. Returns how many
    /// there were.
    pub fn drop_volume(&mut self, volume: &[u8; 16]) -> usize {
        let before = self.layouts.len();
        self.layouts.retain(|l| l.file.volume != *volume);
        before - self.layouts.len()
    }

    /// Recall all layouts for a file (e.g., before deletion/truncation).
    /// Returns the number recalled. The backchannel CB_LAYOUTRECALL
    /// delivery is future work; recalled layouts reject commits.
    pub fn recall(&mut self, file: FileKey) -> usize {
        let mut n = 0;
        for l in &mut self.layouts {
            if l.file == file && !l.recalled {
                l.recalled = true;
                n += 1;
            }
        }
        n
    }

    pub fn outstanding(&self) -> usize {
        self.layouts.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(ino: u64) -> FileKey {
        FileKey::live([9; 16], ino)
    }

    #[test]
    fn alloc_find_return() {
        let mut t = LayoutTable::new();
        let sid = [7u8; 16];
        let l = t.layout_get(sid, key(100), 0, 8192);
        assert_eq!(l.nblocks, 2);
        assert!(t.find(&sid, key(100), 0, 8192).is_some());
        assert!(t.find(&sid, key(100), 0, 8193).is_none());
        assert_eq!(t.layout_return(&sid, key(100), 0, 8192), 1);
        assert_eq!(t.outstanding(), 0);
    }

    #[test]
    fn ids_are_unique_across_layouts() {
        let mut t = LayoutTable::new();
        let sid = [7u8; 16];
        let a = t.layout_get(sid, key(100), 0, 4096);
        let b = t.layout_get(sid, key(101), 0, 4096);
        assert_ne!(a.first_block_id, b.first_block_id);
    }

    #[test]
    fn recall_marks_layouts() {
        let mut t = LayoutTable::new();
        let sid = [7u8; 16];
        t.layout_get(sid, key(100), 0, 4096);
        t.layout_get(sid, key(101), 0, 4096);
        assert_eq!(t.recall(key(100)), 1);
        let l = t.find(&sid, key(100), 0, 4096).unwrap();
        assert!(l.recalled);
        let l2 = t.find(&sid, key(101), 0, 4096).unwrap();
        assert!(!l2.recalled);
    }

    #[test]
    fn volumes_are_apart() {
        let mut t = LayoutTable::new();
        let sid = [7u8; 16];
        let (x, y) = (key(100), FileKey::live([8; 16], 100));
        t.layout_get(sid, x, 0, 4096);
        assert!(t.find(&sid, y, 0, 4096).is_none());
        t.layout_get(sid, y, 0, 4096);
        assert_eq!(t.recall(x), 1);
        assert!(t.find(&sid, x, 0, 4096).unwrap().recalled);
        assert!(!t.find(&sid, y, 0, 4096).unwrap().recalled);
        assert_eq!(t.layout_return(&sid, y, 0, 4096), 1);
        assert!(t.find(&sid, x, 0, 4096).is_some());
    }
}
