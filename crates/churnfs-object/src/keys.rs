//! Object key layout of the shared design
//! (`docs/shared-object-design.md`, "Object layout"):
//!
//! ```text
//! <root>/vol/<uuid>/manifest/<gen:020>               write-once; the commit point
//! <root>/vol/<uuid>/seg/<epoch:08x>/<segno:016x>     write-once; segment of 4 KiB blocks
//! <root>/vol/<uuid>/page/<epoch:08x>/<gen:016x>-<n:08x>
//!                                                    write-once; page of the segment table
//! <root>/vol/<uuid>/pack/<epoch:08x>/<gen:016x>-<n:08x>
//!                                                    write-once; several segments of one commit
//! <root>/vol/<uuid>/cpack/<epoch:08x>/<gen:016x>-<n:08x>
//!                                                    write-once; segments moved by the compaction
//! <root>/vol/<uuid>/pins/<node-id>                   reader pin
//! <root>/vol/<uuid>/state/<gen:020>                  NFS state for a planned move
//! <root>/vol/<uuid>/forks/<entry:016x>-<uuid of the fork>
//!                                                    write-once; whether a fork comes into being
//! <root>/names/<name>                                the uuid of a volume outside a cluster
//! <root>/cluster/ns/<gen:020>                        write-once; namespace map
//! <root>/cluster/ctl/<gen:020>                       write-once; controller log
//! <root>/cluster/session/<node-id>/<session:016x>    lease of a process
//! <root>/cluster/nodes/<node-id>                     claim of a node id
//! <root>/cluster/members                             table of nodes, by the controller
//! <root>/cluster/check/<secs:016x>-<random:016x>     test of the store at a start
//! ```
//!
//! Numbers are zero-padded so lexicographic order (the order S3 lists
//! in) equals numeric order.
//!
//! A volume is named by its uuid, 32 lowercase hex digits, and no key of it
//! holds a name. So a filehandle, which has the uuid, leads to its volume, and
//! the load spreads over the keys of the bucket from the first digit on.
//!
//! Every kind of data object has its own directory per epoch and sorts by
//! what a commit moves forward: segments by number, the others by `gen`,
//! a generation. For a page or a pack that is the one that commits it. For a
//! pack of the compaction it is the one whose table said what to move: which
//! commit takes it is not known when it is stored. So what an owner uploaded
//! and never committed is at the end of each directory, but how the search for
//! it decides differs, and the two kinds of packs have a directory each.
//! Bit 31 of `n` says which kind it is ([`ObjectName::of_compaction`]), so the
//! table needs no other mark.
//!
//! `n` counts up while a volume is open, and every open has its own epoch: no
//! name is used twice, and a late delete cannot hit a newer object.

use std::fmt;
use std::io;

use crate::segtable::{Location, Object, ObjectName};

/// Which volume: its uuid. In keys and texts it is 32 lowercase hex digits.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VolumeId(pub [u8; 16]);

impl VolumeId {
    /// The ID of a new volume.
    pub fn random() -> io::Result<Self> {
        use std::io::Read;
        let mut from = std::fs::File::open("/dev/urandom")?;
        loop {
            let mut uuid = [0u8; 16];
            from.read_exact(&mut uuid)?;
            if uuid != [0; 16] {
                return Ok(Self(uuid));
            }
        }
    }

    /// Exactly as it is printed, so that a volume has one directory.
    pub fn parse(s: &str) -> io::Result<Self> {
        let digit = |b: u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
        let number = match s.len() == 32 && s.bytes().all(digit) {
            true => u128::from_str_radix(s, 16).unwrap_or(0),
            false => 0,
        };
        if number == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{s:?} is not the uuid of a volume (32 hex digits). An earlier version of \
                     ChurnFS used names here; its volumes have to be made anew"
                ),
            ));
        }
        Ok(Self(number.to_be_bytes()))
    }
}

impl fmt::Display for VolumeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", u128::from_be_bytes(self.0))
    }
}

impl fmt::Debug for VolumeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// For tests: the ID that stands for a short label. They sort alike.
#[doc(hidden)]
pub fn test_id(label: &str) -> VolumeId {
    assert!(!label.is_empty() && label.len() <= 16, "{label:?}");
    let mut uuid = [0; 16];
    uuid[..label.len()].copy_from_slice(label.as_bytes());
    VolumeId(uuid)
}

/// Does a name look like the uuid of a volume, also in capitals or with
/// hyphens? Then it is none: whoever reads it must know which of the two it is.
pub fn looks_like_id(s: &str) -> bool {
    let digits = s.bytes().filter(|b| *b != b'-');
    digits.clone().count() == 32 && digits.clone().all(|b| b.is_ascii_hexdigit())
}

/// Check the name of a volume or a junction.
pub fn validate_name(name: &str) -> io::Result<()> {
    validate_id("name", name)?;
    if looks_like_id(name) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid name {name:?}: it looks like the uuid of a volume"),
        ));
    }
    Ok(())
}

/// The object that holds the uuid of a volume with this name, outside a
/// cluster ([`crate::names`]).
pub fn name_key(root: &str, name: &str) -> io::Result<String> {
    validate_root(root)?;
    validate_name(name)?;
    Ok(join(root, &format!("names/{name}")))
}

/// Check an identifier used as one key component (name, node id):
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
pub const PAGE_DIR: &str = "page";
pub const PACK_DIR: &str = "pack";
/// Packs that the compaction made.
pub const CPACK_DIR: &str = "cpack";

/// A number written with exactly `len` hex digits.
fn parse_hex(s: &str, len: usize) -> Option<u64> {
    let digits = s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit());
    digits.then(|| u64::from_str_radix(s, 16).ok()).flatten()
}

/// Keys of one volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeKeys {
    base: String,
    id: VolumeId,
}

impl VolumeKeys {
    pub fn new(root: &str, id: VolumeId) -> io::Result<Self> {
        validate_root(root)?;
        Ok(Self {
            base: join(root, &format!("vol/{id}")),
            id,
        })
    }

    /// The keys of another volume below the same root.
    pub(crate) fn of_volume(&self, id: VolumeId) -> Self {
        let vol = &self.base[..self.base.len() - self.id.to_string().len()];
        Self {
            base: format!("{vol}{id}"),
            id,
        }
    }

    /// `<root>/vol/<uuid>`.
    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn id(&self) -> VolumeId {
        self.id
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

    /// Directory of all packs that commits made.
    pub fn pack_root(&self) -> String {
        format!("{}/{PACK_DIR}", self.base)
    }

    /// Directory of those written under one epoch.
    pub fn pack_dir(&self, epoch: u64) -> String {
        format!("{}/{PACK_DIR}/{epoch:08x}", self.base)
    }

    /// Directory of all packs that the compaction made.
    pub fn cpack_root(&self) -> String {
        format!("{}/{CPACK_DIR}", self.base)
    }

    /// Directory of those written under one epoch.
    pub fn cpack_dir(&self, epoch: u64) -> String {
        format!("{}/{CPACK_DIR}/{epoch:08x}", self.base)
    }

    /// The key of a pack of either kind.
    pub fn pack(&self, name: &ObjectName) -> String {
        let dir = match name.of_compaction() {
            true => CPACK_DIR,
            false => PACK_DIR,
        };
        self.named(dir, name)
    }

    fn named(&self, dir: &str, name: &ObjectName) -> String {
        let ObjectName { epoch, gen, n } = name;
        format!("{}/{dir}/{epoch:08x}/{gen:016x}-{n:08x}", self.base)
    }

    /// Everything that the segment table can name is in these.
    pub fn data_dirs(&self) -> [String; 4] {
        [SEG_DIR, PAGE_DIR, PACK_DIR, CPACK_DIR].map(|dir| format!("{}/{dir}", self.base))
    }

    /// The name of a table page, or `None` for anything else.
    pub fn parse_page(&self, key: &str) -> Option<ObjectName> {
        Self::parse_named(&self.page_root(), key)
    }

    /// The name of a pack of either kind, or `None` for anything else, also
    /// for a name in the directory of the other kind.
    pub fn parse_pack(&self, key: &str) -> Option<ObjectName> {
        let of = |root: String, compaction| {
            Self::parse_named(&root, key).filter(|n| n.of_compaction() == compaction)
        };
        of(self.pack_root(), false).or_else(|| of(self.cpack_root(), true))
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
            Location::Pack { name, .. } => self.pack(name),
        }
    }

    /// The key of an object in the list of retired ones.
    pub fn object(&self, what: &Object) -> String {
        match what {
            Object::Page(name) => self.page(name),
            Object::Segment { segno, epoch } => self.segment(*epoch as u64, *segno),
            Object::Pack(name) => self.pack(name),
        }
    }

    /// `(epoch, segno)` of a segment key of this volume, or `None` for
    /// anything else (packs, junk).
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

    /// Directory of the objects that decide whether a fork of this volume comes
    /// into being.
    pub fn forks_dir(&self) -> String {
        format!("{}/forks", self.base)
    }

    /// The one for the volume `fork`, whose entry has the key `entry`
    /// ([`churnfs_core::engine::entry_key`]). They sort as the entries do.
    pub fn fork_decision(&self, entry: u64, fork: VolumeId) -> String {
        format!("{}/{entry:016x}-{fork}", self.forks_dir())
    }

    /// The entry and the fork that a key of [`Self::fork_decision`] names, or
    /// `None` for anything else.
    pub fn parse_fork_decision(&self, key: &str) -> Option<(u64, VolumeId)> {
        let rest = key.strip_prefix(&self.forks_dir())?.strip_prefix('/')?;
        let (entry, fork) = rest.split_once('-')?;
        let (entry, fork) = (parse_hex(entry, 16)?, VolumeId::parse(fork).ok()?);
        (self.fork_decision(entry, fork) == key).then_some((entry, fork))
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

    /// The objects with which processes test the store when they start
    /// ([`crate::store_check`]).
    pub fn checks_dir(&self) -> String {
        format!("{}/check", self.base)
    }

    /// The one of a process that started at `secs` (Unix time).
    pub fn check(&self, secs: u64, random: u64) -> String {
        format!("{}/{secs:016x}-{random:016x}", self.checks_dir())
    }

    /// The time in a key of [`Self::check`], or `None` for anything else.
    pub fn parse_check(&self, key: &str) -> Option<u64> {
        let rest = key.strip_prefix(&self.checks_dir())?.strip_prefix('/')?;
        let (secs, random) = rest.split_once('-')?;
        parse_hex(random, 16)?;
        parse_hex(secs, 16)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn volume_layout() {
        const ID: &str = "0123456789abcdef00000000000000ff";
        let id = VolumeId::parse(ID).unwrap();
        let k = VolumeKeys::new("churnfs/prod", id).unwrap();
        assert_eq!((k.id(), k.base()), (id, &*format!("churnfs/prod/vol/{ID}")));
        assert_eq!(
            k.manifest(7),
            format!("churnfs/prod/vol/{ID}/manifest/00000000000000000007")
        );
        assert_eq!(k.manifest_dir(), format!("{}/manifest", k.base()));
        assert_eq!(
            k.segment(0x2a, 0x1234),
            format!("churnfs/prod/vol/{ID}/seg/0000002a/0000000000001234")
        );
        assert_eq!(
            k.pin("node-a").unwrap(),
            format!("churnfs/prod/vol/{ID}/pins/node-a")
        );
        let bare = VolumeKeys::new("", id).unwrap();
        let first = format!("vol/{ID}/manifest/00000000000000000000");
        assert_eq!(bare.manifest(0), first);
    }

    /// What decides about a fork has the key of its entry first, so a listing has
    /// the order of the names, and a name is not enough to take one for another.
    #[test]
    fn decisions_about_forks() {
        let (p, a, b) = (test_id("p"), test_id("a"), test_id("b"));
        let k = VolumeKeys::new("r", p).unwrap();
        let key = k.fork_decision(0x4000_0000_0280_0003, a);
        assert_eq!(key, format!("r/vol/{p}/forks/4000000002800003-{a}"));
        assert_eq!(
            k.parse_fork_decision(&key),
            Some((0x4000_0000_0280_0003, a))
        );
        let entry = churnfs_core::engine::entry_key;
        let entries = [
            entry(5, 3),
            entry(5, 4),
            entry(5, 1000),
            entry(6, 0),
            entry(1 << 30, 1),
        ];
        let names = entries.map(|e| [a.min(b), a.max(b)].map(|f| k.fork_decision(e, f)));
        assert!(names.concat().is_sorted());

        let other = VolumeKeys::new("r", a).unwrap();
        assert_eq!(other.parse_fork_decision(&key), None);
        for wrong in [
            key.replace("028", "0000000028"),
            key[..key.len() - 1].to_string(),
            format!("{key}0"),
            format!("{key}/x"),
            key.replace(&format!("-{a}"), ""),
            k.fork_decision(0xab, a).replace("ab-", "AB-"),
            k.forks_dir(),
            k.manifest(7),
        ] {
            assert_eq!(k.parse_fork_decision(&wrong), None, "{wrong}");
        }
        // No garbage collector of data looks at them.
        let dirs = k.data_dirs();
        assert!(
            !dirs.iter().any(|d| key.starts_with(d.as_str())),
            "{dirs:?}"
        );
    }

    /// One volume has one form, and a name is never taken for one.
    #[test]
    fn a_volume_is_its_uuid() {
        let id = VolumeId([
            0, 1, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0, 0, 0, 0, 0, 0, 0xff,
        ]);
        let text = "000123456789abcdef000000000000ff";
        assert_eq!(
            (id.to_string(), format!("{id:?}")),
            (text.into(), text.into())
        );
        assert_eq!(VolumeId::parse(text).unwrap(), id);
        assert_ne!(VolumeId::random().unwrap(), VolumeId::random().unwrap());
        let hyphens = "00012345-6789-abcd-ef00-0000000000ff";
        for bad in [
            "vol1",
            "",
            &text[1..],
            &format!("{text}0"),
            &text.to_uppercase(),
            hyphens,
            &"0".repeat(32),
            &format!("+{}", &text[1..]),
        ] {
            let e = VolumeId::parse(bad).unwrap_err().to_string();
            assert!(e.contains("earlier version of ChurnFS used names"), "{e}");
        }
        for like in [text, &text.to_uppercase(), hyphens, &"0".repeat(32)] {
            assert!(
                looks_like_id(like) && validate_name(like).is_err(),
                "{like}"
            );
            assert!(name_key("r", like).is_err());
        }
        for name in [
            "vol1",
            "a",
            "-",
            &text[1..],
            &format!("{text}0"),
            "z".repeat(32).as_str(),
        ] {
            assert!(
                !looks_like_id(name) && validate_name(name).is_ok(),
                "{name}"
            );
        }
        assert_eq!(name_key("r/s", "vol1").unwrap(), "r/s/names/vol1");
        assert_eq!(name_key("", "vol1").unwrap(), "names/vol1");
        assert!(test_id("va") < test_id("vb") && test_id("v1") < test_id("v10"));
    }

    #[test]
    fn segments_have_a_directory_per_epoch() {
        let k = VolumeKeys::new("r", test_id("v")).unwrap();
        let key = k.segment(2, 7);
        assert_eq!(k.location(7, &Location::Own { epoch: 2 }), key);
        assert_eq!(k.object(&Object::Segment { segno: 7, epoch: 2 }), key);
        assert_eq!(k.parse_segment(&key), Some((2, 7)));
        let name = ObjectName {
            epoch: 2,
            gen: 0x1f,
            n: 3,
        };
        assert_eq!(k.parse_segment(&k.pack(&name)), None);
    }

    /// Each kind of pack has its directory, and a name counts only in its own.
    #[test]
    fn packs_are_named_like_pages() {
        let k = VolumeKeys::new("r", test_id("v")).unwrap();
        let name = |epoch, gen, n| ObjectName { epoch, gen, n };
        for (one, dir) in [
            (name(2, 0x1f, 3), "pack"),
            (name(u32::MAX, u64::MAX, (1 << 31) - 1), "pack"),
            (name(2, 0x1f, 1 << 31), "cpack"),
            (name(u32::MAX, u64::MAX, u32::MAX), "cpack"),
        ] {
            let key = k.pack(&one);
            assert_eq!(key, k.page(&one).replace("/page/", &format!("/{dir}/")));
            assert_eq!(k.parse_pack(&key), Some(one));
            assert_eq!(one.of_compaction(), dir == "cpack");
            let at = Location::Pack {
                no: 9,
                name: one,
                offset: 5,
                len: 6,
            };
            assert_eq!(
                (k.location(7, &at), k.object(&Object::Pack(one))),
                (key.clone(), key.clone())
            );
            let dirs = [k.pack_dir(one.epoch as u64), k.cpack_dir(one.epoch as u64)];
            let inside = dirs.map(|d| key.starts_with(&format!("{d}/")));
            assert_eq!(inside, [dir == "pack", dir == "cpack"]);
            let other = ["cpack", "pack"][(dir == "cpack") as usize];
            for bad in [
                k.page(&one),
                k.segment(2, 7),
                key.replace(&format!("/{dir}/"), &format!("/{other}/")),
                format!("{key}0"),
                format!("{key}-00000001"),
                format!("{key}/0"),
                key.replace("vol/76", "vol/77"),
                key[..key.len() - 9].to_string(),
            ] {
                assert_eq!(k.parse_pack(&bad), None, "{bad}");
            }
        }
        // The start of a listing from a generation on.
        let start = format!("{}/{:016x}", k.pack_dir(2), 0x1f);
        assert!(start < k.pack(&name(2, 0x1f, 0)));
        let start = format!("{}/{:016x}", k.cpack_dir(2), 0x1f);
        assert!(start < k.pack(&name(2, 0x1f, 1 << 31)));
        assert!(start > k.pack(&name(2, 0x1e, u32::MAX)));
    }

    #[test]
    fn pages_sort_by_generation() {
        let k = VolumeKeys::new("r", test_id("v")).unwrap();
        let name = |epoch, gen, n| ObjectName { epoch, gen, n };
        let one = name(2, 0x1f, 3);
        let key = k.page(&one);
        let tail = "page/00000002/000000000000001f-00000003";
        assert_eq!(key, format!("{}/{tail}", k.base()));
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
        let check = k.check(0x1f, 0xab);
        assert_eq!(check, "r/cluster/check/000000000000001f-00000000000000ab");
        assert_eq!(k.parse_check(&check), Some(0x1f));
        for other in ["r/cluster/check/1f-ab", "r/cluster/check", &session] {
            assert_eq!(k.parse_check(other), None);
        }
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
        let k = VolumeKeys::new("", test_id("v")).unwrap();
        assert!(k.segment(1, 0xf) < k.segment(1, 0x10));
    }

    #[test]
    fn rejects_bad_ids_and_roots() {
        for bad in ["", ".", "..", "a/b", "a b", &"x".repeat(65)] {
            assert!(validate_name(bad).is_err(), "{bad:?}");
        }
        for bad in ["/a", "a/", "a//b", "a/../b"] {
            assert!(VolumeKeys::new(bad, test_id("v")).is_err(), "{bad:?}");
        }
        assert!(parse_gen_name("123").is_none());
        assert!(parse_gen_name("0000000000000000000x").is_none());
    }
}
