//! Object key layout of the shared design
//! (`docs/shared-object-design.md`, "Object layout"):
//!
//! ```text
//! <root>/vol/<vol-id>/manifest/<gen:020>             write-once; the commit point
//! <root>/vol/<vol-id>/seg/<epoch:08x>/<segno:016x>   write-once; segment of 4 KiB blocks
//! <root>/vol/<vol-id>/pins/<node-id>                 reader pin
//! <root>/cluster/ns/<gen:020>                        write-once; namespace map
//! <root>/cluster/ctl/<gen:020>                       write-once; controller log
//! <root>/cluster/nodes/<node-id>                     heartbeat
//! <root>/cluster/members                             table of nodes, by the controller
//! ```
//!
//! Numbers are zero-padded so lexicographic order (the order S3 lists
//! in) equals numeric order.

use std::io;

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
        format!("{}/seg", self.base)
    }

    /// Directory of the segments written under one ownership epoch.
    pub fn seg_dir(&self, epoch: u64) -> String {
        format!("{}/seg/{epoch:08x}", self.base)
    }

    pub fn segment(&self, epoch: u64, segno: u64) -> String {
        format!("{}/seg/{epoch:08x}/{segno:016x}", self.base)
    }

    /// A compacted copy of segment `segno`, written by the owner of
    /// `epoch` from generation `gen`.
    pub fn compacted(&self, epoch: u64, segno: u64, gen: u64) -> String {
        format!("{}/seg/{epoch:08x}/{segno:016x}.c{gen:016x}", self.base)
    }

    /// `(epoch, segno, gen)` of a compacted-segment key of this volume.
    pub fn parse_compacted(&self, key: &str) -> Option<(u64, u64, u64)> {
        let (seg, gen) = key.rsplit_once(".c")?;
        let (epoch, segno) = self.parse_segment(seg)?;
        if gen.len() != 16 {
            return None;
        }
        Some((epoch, segno, u64::from_str_radix(gen, 16).ok()?))
    }

    /// `(epoch, segno)` of a segment key of this volume, or `None` for
    /// anything else (compacted copies, junk).
    pub fn parse_segment(&self, key: &str) -> Option<(u64, u64)> {
        let rest = key.strip_prefix(&self.seg_root())?.strip_prefix('/')?;
        let (epoch, segno) = rest.split_once('/')?;
        if epoch.len() != 8 || segno.len() != 16 {
            return None;
        }
        Some((
            u64::from_str_radix(epoch, 16).ok()?,
            u64::from_str_radix(segno, 16).ok()?,
        ))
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

    pub fn nodes_dir(&self) -> String {
        format!("{}/nodes", self.base)
    }

    pub fn node(&self, node_id: &str) -> io::Result<String> {
        validate_id("node id", node_id)?;
        Ok(format!("{}/nodes/{node_id}", self.base))
    }

    /// The table of live nodes and their addresses. Not below `nodes/`, so a
    /// listing of the heartbeats does not return it.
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
    fn cluster_layout() {
        let k = ClusterKeys::new("r").unwrap();
        assert_eq!(k.ns_dir(), "r/cluster/ns");
        assert_eq!(k.ctl_dir(), "r/cluster/ctl");
        assert_eq!(k.node("n1").unwrap(), "r/cluster/nodes/n1");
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
