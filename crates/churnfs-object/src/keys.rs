//! Object key layout of the shared design
//! (`docs/shared-object-design.md`, "Object layout"):
//!
//! ```text
//! <root>/vol/<vol-id>/manifest/<gen:020>             write-once; the commit point
//! <root>/vol/<vol-id>/seg/<epoch:08x>/<segno:016x>   write-once; segment of 4 KiB blocks
//! <root>/vol/<vol-id>/copy/<epoch:08x>/<gen:016x>-<segno:016x>-<n:08x>
//!                                                    write-once; compacted copy of a segment
//! <root>/vol/<vol-id>/page/<epoch:08x>/<gen:016x>-<n:08x>
//!                                                    write-once; page of the segment table
//! <root>/vol/<vol-id>/pack/<epoch:08x>/<gen:016x>-<n:08x>
//!                                                    write-once; several segments of one commit
//! <root>/vol/<vol-id>/pins/<node-id>                 reader pin
//! <root>/vol/<vol-id>/state/<gen:020>                NFS state for a planned move
//! <root>/cluster/ns/<gen:020>                        write-once; namespace map
//! <root>/cluster/ctl/<gen:020>                       write-once; controller log
//! <root>/cluster/session/<node-id>/<session:016x>    lease of a process
//! <root>/cluster/nodes/<node-id>                     claim of a node id
//! <root>/cluster/members                             table of nodes, by the controller
//! ```
//!
//! Numbers are zero-padded so lexicographic order (the order S3 lists
//! in) equals numeric order.
//!
//! Every kind of data object has its own directory per epoch and sorts by
//! what a commit moves forward: segments by number, the others by `gen`,
//! the generation they were made from. So what an owner uploaded and never
//! committed is at the end of each directory. `n` counts up while a volume
//! is open, and every open has its own epoch: no name is used twice, and a
//! late delete cannot hit a newer object.

use std::io;

use crate::segtable::{Location, Object, ObjectName};

/// Check an identifier used as one key component (volume id, node id):
/// 1–64 bytes of `[A-Za-z0-9._-]`, not `.` or `..`.
pub fn validate_id(kind: &str, id: &str) -> io::Result<()> {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid {kind} {id:?}: use 1-64 characters of [A-Za-z0-9._-]"),
        ))
    }
}

/// Check a key root: empty, or `/`-separated non-empty components.
pub fn validate_root(root: &str) -> io::Result<()> {
    if root.is_empty()
        || root
            .split('/')
            .all(|c| !c.is_empty() && c != "." && c != "..")
    {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid key root {root:?}"),
        ))
    }
}

fn join(root: &str, rest: &str) -> String {
    if root.is_empty() {
        rest.to_string()
    } else {
        format!("{root}/{rest}")
    }
}

/// Generation-numbered entry name inside a log directory.
pub fn gen_name(gen: u64) -> String {
    format!("{gen:020}")
}

/// Parse a log entry name written by [`gen_name`]. Anything else
/// (foreign objects, temporary names) is `None`.
pub fn parse_gen_name(name: &str) -> Option<u64> {
    if name.len() == 20 && name.bytes().all(|b| b.is_ascii_digit()) {
        name.parse().ok()
    } else {
        None
    }
}

/// Directories of the data objects of a volume.
pub const SEG_DIR: &str = "seg";
pub const COPY_DIR: &str = "copy";
pub const PAGE_DIR: &str = "page";
pub const PACK_DIR: &str = "pack";

/// What the key of a compacted copy says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyKey {
    pub epoch: u64,
    /// The generation the compaction walked.
    pub gen: u64,
    pub segno: u64,
    pub n: u32,
}

/// A number written with exactly `len` hex digits.
fn parse_hex(s: &str, len: usize) -> Option<u64> {
    let digits = s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit());
    digits.then(|| u64::from_str_radix(s, 16).ok()).flatten()
}

/// Keys of one volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeKeys {
    base: String,
}

impl VolumeKeys {
    pub fn new(root: &str, vol_id: &str) -> io::Result<Self> {
        validate_root(root)?;
        validate_id("volume id", vol_id)?;
        Ok(Self {
            base: join(root, &format!("vol/{vol_id}")),
        })
    }

    /// `<root>/vol/<vol-id>`.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Directory of the manifest log.
    pub fn manifest_dir(&self) -> String {
        format!("{}/manifest", self.base)
    }

    pub fn manifest(&self, gen: u64) -> String {
        format!("{}/manifest/{}", self.base, gen_name(gen))
    }

    /// Directory of all segments.
    pub fn seg_root(&self) -> String {
        format!("{}/{SEG_DIR}", self.base)
    }

    /// Directory of the segments written under one ownership epoch.
    pub fn seg_dir(&self, epoch: u64) -> String {
        format!("{}/{SEG_DIR}/{epoch:08x}", self.base)
    }

    pub fn segment(&self, epoch: u64, segno: u64) -> String {
        format!("{}/{SEG_DIR}/{epoch:08x}/{segno:016x}", self.base)
    }

    /// Directory of all compacted copies.
    pub fn copy_root(&self) -> String {
        format!("{}/{COPY_DIR}", self.base)
    }

    /// Directory of the compacted copies written under one epoch.
    pub fn copy_dir(&self, epoch: u64) -> String {
        format!("{}/{COPY_DIR}/{epoch:08x}", self.base)
    }

    /// The `n`th compacted copy that the owner of `epoch` writes, of
    /// segment `segno`, from generation `gen`.
    pub fn copy(&self, epoch: u64, gen: u64, segno: u64, n: u32) -> String {
        format!(
            "{}/{COPY_DIR}/{epoch:08x}/{gen:016x}-{segno:016x}-{n:08x}",
            self.base
        )
    }

    /// The parts of a compacted copy's key, or `None` for anything else.
    pub fn parse_copy(&self, key: &str) -> Option<CopyKey> {
        let rest = key.strip_prefix(&self.copy_root())?.strip_prefix('/')?;
        let (epoch, name) = rest.split_once('/')?;
        let mut parts = name.split('-');
        let mut next = |len| parse_hex(parts.next()?, len);
        let (gen, segno, n) = (next(16)?, next(16)?, next(8)?);
        parts.next().is_none().then_some(CopyKey {
            epoch: parse_hex(epoch, 8)?,
            gen,
            segno,
            n: n as u32,
        })
    }

    /// Directory of all pages of the segment table.
    pub fn page_root(&self) -> String {
        format!("{}/{PAGE_DIR}", self.base)
    }

    /// Directory of the pages written under one epoch.
    pub fn page_dir(&self, epoch: u64) -> String {
        format!("{}/{PAGE_DIR}/{epoch:08x}", self.base)
    }

    pub fn page(&self, name: &ObjectName) -> String {
        self.named(PAGE_DIR, name)
    }

    /// Directory of all packs.
    pub fn pack_root(&self) -> String {
        format!("{}/{PACK_DIR}", self.base)
    }

    /// Directory of the packs written under one epoch.
    pub fn pack_dir(&self, epoch: u64) -> String {
        format!("{}/{PACK_DIR}/{epoch:08x}", self.base)
    }

    pub fn pack(&self, name: &ObjectName) -> String {
        self.named(PACK_DIR, name)
    }

    fn named(&self, dir: &str, name: &ObjectName) -> String {
        let ObjectName { epoch, gen, n } = name;
        format!("{}/{dir}/{epoch:08x}/{gen:016x}-{n:08x}", self.base)
    }

    /// The name of a table page, or `None` for anything else.
    pub fn parse_page(&self, key: &str) -> Option<ObjectName> {
        Self::parse_named(&self.page_root(), key)
    }

    /// The name of a pack, or `None` for anything else.
    pub fn parse_pack(&self, key: &str) -> Option<ObjectName> {
        Self::parse_named(&self.pack_root(), key)
    }

    fn parse_named(root: &str, key: &str) -> Option<ObjectName> {
        let rest = key.strip_prefix(root)?.strip_prefix('/')?;
        let (epoch, name) = rest.split_once('/')?;
        let (gen, n) = name.split_once('-')?;
        Some(ObjectName {
            epoch: parse_hex(epoch, 8)? as u32,
            gen: parse_hex(gen, 16)?,
            n: parse_hex(n, 8)? as u32,
        })
    }

    /// The object that holds segment `segno`, which is stored `at`.
    pub fn location(&self, segno: u64, at: &Location) -> String {
        match at {
            Location::Own { epoch } => self.segment(*epoch as u64, segno),
            Location::Copy(name) => self.copy_of(segno, name),
            Location::Pack { name, .. } => self.pack(name),
        }
    }

    /// The key of an object in the list of retired ones.
    pub fn object(&self, what: &Object) -> String {
        match what {
            Object::Page(name) => self.page(name),
            Object::Segment { segno, epoch } => self.segment(*epoch as u64, *segno),
            Object::Copy { segno, name } => self.copy_of(*segno, name),
        }
    }

    fn copy_of(&self, segno: u64, name: &ObjectName) -> String {
        self.copy(name.epoch as u64, name.gen, segno, name.n)
    }

    /// `(epoch, segno)` of a segment key of this volume, or `None` for
    /// anything else (compacted copies, junk).
    pub fn parse_segment(&self, key: &str) -> Option<(u64, u64)> {
        let rest = key.strip_prefix(&self.seg_root())?.strip_prefix('/')?;
        let (epoch, segno) = rest.split_once('/')?;
        Some((parse_hex(epoch, 8)?, parse_hex(segno, 16)?))
    }

    pub fn pins_dir(&self) -> String {
        format!("{}/pins", self.base)
    }

    /// NFS state a planned move hands over (plan 5b), keyed by the
    /// generation of the manifest that names the successor.
    pub fn handoff_state(&self, gen: u64) -> String {
        format!("{}/state/{}", self.base, gen_name(gen))
    }

    pub fn pin(&self, node_id: &str) -> io::Result<String> {
        validate_id("node id", node_id)?;
        Ok(format!("{}/pins/{node_id}", self.base))
    }
}

/// Keys of the cluster metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterKeys {
    base: String,
}

impl ClusterKeys {
    pub fn new(root: &str) -> io::Result<Self> {
        validate_root(root)?;
        Ok(Self {
            base: join(root, "cluster"),
        })
    }

    pub fn ns_dir(&self) -> String {
        format!("{}/ns", self.base)
    }

    pub fn ctl_dir(&self) -> String {
        format!("{}/ctl", self.base)
    }

    /// The sessions of all nodes.
    pub fn sessions_dir(&self) -> String {
        format!("{}/session", self.base)
    }

    pub fn session(&self, node_id: &str, session: u64) -> io::Result<String> {
        validate_id("node id", node_id)?;
        Ok(format!("{}/session/{node_id}/{session:016x}", self.base))
    }

    /// The node and session that a key below [`Self::sessions_dir`] names.
    pub fn parse_session(&self, key: &str) -> Option<(String, u64)> {
        let rest = key.strip_prefix(&self.sessions_dir())?.strip_prefix('/')?;
        let (node, session) = rest.split_once('/')?;
        validate_id("node id", node).ok()?;
        Some((node.to_string(), parse_hex(session, 16)?))
    }

    pub fn node(&self, node_id: &str) -> io::Result<String> {
        validate_id("node id", node_id)?;
        Ok(format!("{}/nodes/{node_id}", self.base))
    }

    /// The table of live nodes.
    pub fn members(&self) -> String {
        format!("{}/members", self.base)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn volume_layout() {
        let k = VolumeKeys::new("churnfs/prod", "vol-1").unwrap();
        assert_eq!(
            k.manifest(7),
            "churnfs/prod/vol/vol-1/manifest/00000000000000000007"
        );
        assert_eq!(k.manifest_dir(), "churnfs/prod/vol/vol-1/manifest");
        assert_eq!(
            k.segment(0x2a, 0x1234),
            "churnfs/prod/vol/vol-1/seg/0000002a/0000000000001234"
        );
        assert_eq!(
            k.pin("node-a").unwrap(),
            "churnfs/prod/vol/vol-1/pins/node-a"
        );
        let bare = VolumeKeys::new("", "v").unwrap();
        assert_eq!(bare.manifest(0), "vol/v/manifest/00000000000000000000");
    }

    #[test]
    fn copies_sort_by_generation() {
        let k = VolumeKeys::new("r", "v").unwrap();
        let key = k.copy(2, 0x1f, 7, 3);
        assert_eq!(
            key,
            "r/vol/v/copy/00000002/000000000000001f-0000000000000007-00000003"
        );
        let parts = CopyKey {
            epoch: 2,
            gen: 0x1f,
            segno: 7,
            n: 3,
        };
        assert_eq!(k.parse_copy(&key), Some(parts));
        assert!(key < k.copy(2, 0x20, 0, 0));
        // The start of a listing from a generation on.
        assert!(format!("{}/{:016x}", k.copy_dir(2), 0x1f) < k.copy(2, 0x1f, 0, 0));
        assert!(format!("{}/{:016x}", k.copy_dir(2), 0x1f) > k.copy(2, 0x1e, u64::MAX, u32::MAX));

        let name = ObjectName {
            epoch: 2,
            gen: 0x1f,
            n: 3,
        };
        assert_eq!(k.location(7, &Location::Copy(name)), key);
        assert_eq!(k.object(&Object::Copy { segno: 7, name }), key);
        assert_eq!(k.location(7, &Location::Own { epoch: 2 }), k.segment(2, 7));

        assert_eq!(k.parse_segment(&k.segment(2, 7)), Some((2, 7)));
        assert_eq!(k.parse_segment(&key), None);
        assert_eq!(k.parse_copy(&k.segment(2, 7)), None);
        let other = VolumeKeys::new("r", "w").unwrap();
        assert_eq!(k.parse_copy(&other.copy(2, 0x1f, 7, 3)), None);
        for bad in [
            format!("{key}-00000001"),
            format!("{key}0"),
            key.replace("-00000003", ""),
            key.replace("00000003", "+0000003"),
            key.replace("copy/00000002", "copy/2"),
        ] {
            assert_eq!(k.parse_copy(&bad), None, "{bad}");
        }
    }

    #[test]
    fn packs_are_named_like_pages() {
        let k = VolumeKeys::new("r", "v").unwrap();
        let name = |epoch, gen, n| ObjectName { epoch, gen, n };
        for one in [name(2, 0x1f, 3), name(u32::MAX, u64::MAX, u32::MAX)] {
            let key = k.pack(&one);
            assert_eq!(key, k.page(&one).replace("/page/", "/pack/"));
            assert_eq!(k.parse_pack(&key), Some(one));
            assert!(key.starts_with(&format!("{}/", k.pack_dir(one.epoch as u64))));
            for bad in [
                k.page(&one),
                k.segment(2, 7),
                format!("{key}0"),
                format!("{key}-00000001"),
                format!("{key}/0"),
                key.replace("vol/v/", "vol/w/"),
                key[..key.len() - 9].to_string(),
            ] {
                assert_eq!(k.parse_pack(&bad), None, "{bad}");
            }
        }
        assert!(format!("{}/{:016x}", k.pack_dir(2), 0x1f) < k.pack(&name(2, 0x1f, 0)));
    }

    #[test]
    fn pages_sort_by_generation() {
        let k = VolumeKeys::new("r", "v").unwrap();
        let name = |epoch, gen, n| ObjectName { epoch, gen, n };
        let one = name(2, 0x1f, 3);
        let key = k.page(&one);
        assert_eq!(key, "r/vol/v/page/00000002/000000000000001f-00000003");
        assert_eq!(k.object(&Object::Page(one)), key);
        assert_eq!(k.parse_page(&key), Some(one));
        let end = name(u32::MAX, u64::MAX, u32::MAX);
        assert_eq!(k.parse_page(&k.page(&end)), Some(end));
        // The start of a listing from a generation on.
        assert!(format!("{}/{:016x}", k.page_dir(2), 0x1f) < k.page(&name(2, 0x1f, 0)));
        let before = k.page(&name(2, 0x1e, u32::MAX));
        assert!(format!("{}/{:016x}", k.page_dir(2), 0x1f) > before);
        for bad in [
            k.pack(&one),
            k.copy(2, 0x1f, 7, 3),
            format!("{key}0"),
            format!("{key}-00000001"),
            key.replace("-00000003", ""),
            key.replace("00000003", "+0000003"),
            key.replace("page/00000002", "page/2"),
        ] {
            assert_eq!(k.parse_page(&bad), None, "{bad}");
        }
    }

    #[test]
    fn cluster_layout() {
        let k = ClusterKeys::new("r").unwrap();
        assert_eq!(k.ns_dir(), "r/cluster/ns");
        assert_eq!(k.ctl_dir(), "r/cluster/ctl");
        assert_eq!(k.node("n1").unwrap(), "r/cluster/nodes/n1");
        let session = k.session("n1", 0xab).unwrap();
        assert_eq!(session, "r/cluster/session/n1/00000000000000ab");
        assert_eq!(k.parse_session(&session), Some(("n1".into(), 0xab)));
        for other in ["r/cluster/session/n1", "r/cluster/session/n1/ab"] {
            assert_eq!(k.parse_session(other), None);
        }
        assert_eq!(k.sessions_dir(), "r/cluster/session");
        assert_eq!(k.members(), "r/cluster/members");
    }

    #[test]
    fn padded_names_sort_numerically() {
        let mut names: Vec<String> = [10u64, 9, u64::MAX, 0, 100]
            .iter()
            .map(|&g| gen_name(g))
            .collect();
        names.sort();
        let gens: Vec<u64> = names.iter().map(|n| parse_gen_name(n).unwrap()).collect();
        assert_eq!(gens, vec![0, 9, 10, 100, u64::MAX]);
        let k = VolumeKeys::new("", "v").unwrap();
        assert!(k.segment(1, 0xf) < k.segment(1, 0x10));
    }

    #[test]
    fn rejects_bad_ids_and_roots() {
        for bad in ["", ".", "..", "a/b", "a b", &"x".repeat(65)] {
            assert!(VolumeKeys::new("", bad).is_err(), "{bad:?}");
        }
        for bad in ["/a", "a/", "a//b", "a/../b"] {
            assert!(VolumeKeys::new(bad, "v").is_err(), "{bad:?}");
        }
        assert!(parse_gen_name("123").is_none());
        assert!(parse_gen_name("0000000000000000000x").is_none());
    }
}
