//! Names of volumes that belong to no cluster, and how a command says which
//! volume it means.
//!
//! The keys of a volume have its uuid ([`crate::keys`]). In a cluster its name
//! is its junction ([`crate::namespace`]). Outside one the name is a small
//! object, `names/<name>`, which holds the uuid:
//!
//! ```text
//! cowname1 <uuid>
//! cowname1 free was=<uuid>
//! ```
//!
//! - **The volume comes first, then the name.** A create that dies leaves at
//!   most a volume without a name, and never a name without a volume.
//! - **A name object is never deleted**, only marked free. A create that
//!   arrives late finds an object there and fails, whatever happened to the
//!   name meanwhile.
//! - Every version has another content, since a uuid never comes back, and so
//!   another ETag. A write with `If-Match` of an old version fails for ever.
//!
//! No command looks in both places: the caller says which one it means.

use std::io;
use std::sync::Arc;

use crate::bucket::{object_name, CreateError, ETag, Fetched, ReplaceError};
use crate::keys::{looks_like_id, name_key, validate_name, VolumeId};
use crate::namespace::NamespaceLog;
use crate::Bucket;

const MAGIC: &str = "cowname1";

/// How often a change of a name is sent. The first try finds out whether the
/// name was used before.
const TRIES: usize = 4;

/// How a command says which volume it means.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeRef {
    Id(VolumeId),
    Name(String),
}

impl VolumeRef {
    pub fn parse(s: &str) -> io::Result<Self> {
        if let Ok(id) = VolumeId::parse(s) {
            return Ok(Self::Id(id));
        }
        if looks_like_id(s) {
            let text = format!("{s:?}: write the uuid as 32 lowercase hex digits without hyphens");
            return Err(io::Error::new(io::ErrorKind::InvalidInput, text));
        }
        validate_name(s)?;
        Ok(Self::Name(s.to_string()))
    }
}

impl std::fmt::Display for VolumeRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Id(id) => write!(f, "{id}"),
            Self::Name(name) => write!(f, "{name}"),
        }
    }
}

/// What a name object says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Said {
    Is(VolumeId),
    /// The name is free. It was that of this volume.
    Was(VolumeId),
}

impl Said {
    fn encode(self) -> Vec<u8> {
        match self {
            Self::Is(id) => format!("{MAGIC} {id}\n"),
            Self::Was(id) => format!("{MAGIC} free was={id}\n"),
        }
        .into_bytes()
    }

    /// Fields `key=value` that this version does not know are skipped. What it
    /// does not understand is an error and not a free name.
    fn decode(raw: &[u8]) -> Option<Self> {
        let words: Vec<&str> = std::str::from_utf8(raw).ok()?.split_whitespace().collect();
        let [MAGIC, what, more @ ..] = words.as_slice() else {
            return None;
        };
        if more.iter().any(|f| !f.contains('=')) {
            return None;
        }
        if *what != "free" {
            return VolumeId::parse(what).ok().map(Self::Is);
        }
        let was = more.iter().find_map(|f| f.strip_prefix("was="))?;
        VolumeId::parse(was).ok().map(Self::Was)
    }
}

/// The object of a name, with its version. None: the name was never used.
fn read(bucket: &dyn Bucket, key: &str) -> io::Result<Option<(Said, ETag)>> {
    match bucket.get_if_changed(key, None)? {
        Fetched::Missing => Ok(None),
        Fetched::Unchanged => Err(io::Error::other("no answer to an unconditional GET")),
        Fetched::Object { data, etag } => {
            let said = Said::decode(&data).ok_or_else(|| {
                let text = format!("{} is no name of a volume", object_name(bucket, key));
                io::Error::new(io::ErrorKind::InvalidData, text)
            })?;
            Ok(Some((said, etag)))
        }
    }
}

/// The volume of a name outside a cluster. One GET.
pub fn look_up(bucket: &dyn Bucket, root: &str, name: &str) -> io::Result<Option<VolumeId>> {
    Ok(match read(bucket, &name_key(root, name)?)? {
        Some((Said::Is(id), _)) => Some(id),
        _ => None,
    })
}

fn not_found(text: String) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, text)
}

/// Where the volumes of `root` are, for messages.
fn place(bucket: &dyn Bucket, root: &str) -> String {
    object_name(bucket, root).trim_end_matches('/').to_string()
}

/// The volume that a command means, outside a cluster. A uuid costs no request,
/// a name one GET.
pub fn resolve(bucket: &dyn Bucket, root: &str, r: &VolumeRef) -> io::Result<VolumeId> {
    let name = match r {
        VolumeRef::Id(id) => return Ok(*id),
        VolumeRef::Name(name) => name,
    };
    match read(bucket, &name_key(root, name)?)? {
        Some((Said::Is(id), _)) => Ok(id),
        Some((Said::Was(id), _)) => Err(not_found(format!(
            "no volume {name:?} in {}: it was removed ({id})",
            place(bucket, root)
        ))),
        None => {
            refuse_old_volume(bucket, root, name)?;
            Err(not_found(format!(
                "no volume {name:?} in {}. If it belongs to a cluster, give --cluster or its uuid",
                place(bucket, root)
            )))
        }
    }
}

/// The volume that a command means in the cluster at `root`: a name is that of
/// a junction. One LIST and one GET, for a uuid none.
pub fn resolve_junction(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    r: &VolumeRef,
) -> io::Result<VolumeId> {
    let name = match r {
        VolumeRef::Id(id) => return Ok(*id),
        VolumeRef::Name(name) => name,
    };
    let table = NamespaceLog::new(Arc::clone(bucket), root)?.table()?;
    let found = table.by_name(name.as_bytes()).map(|j| j.uuid);
    found.ok_or_else(|| {
        let place = place(bucket.as_ref(), root);
        not_found(format!("no junction /{name} in the cluster at {place}"))
    })
}

/// What came of [`claim`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Claim {
    /// The name leads to our volume.
    Ours,
    /// It leads to this one.
    Taken(VolumeId),
}

/// Give `name` to volume `id`, which has to exist already and be new: a volume
/// has one name at most. After an error the name may lead to it or not.
pub fn claim(bucket: &dyn Bucket, root: &str, name: &str, id: VolumeId) -> io::Result<Claim> {
    let key = name_key(root, name)?;
    let ours = || Said::Is(id).encode();
    // The version that we replace. None: there is none.
    let mut free: Option<ETag> = None;
    let mut failed = None;
    for _ in 0..TRIES {
        let sent = match &free {
            None => match bucket.put_create(&key, ours()) {
                Ok(()) => return Ok(Claim::Ours),
                Err(CreateError::Exists) => None,
                Err(CreateError::Io(e)) => Some(e),
            },
            Some(tag) => match bucket.put_if_match(&key, ours(), tag) {
                Ok(_) => return Ok(Claim::Ours),
                Err(ReplaceError::Stale) => None,
                Err(ReplaceError::Io(e)) => Some(e),
            },
        };
        failed = sent.or(failed);
        // Ours may have been stored all the same, also if it was refused.
        free = match read(bucket, &key)? {
            Some((Said::Is(now), _)) if now == id => return Ok(Claim::Ours),
            Some((Said::Is(now), _)) => return Ok(Claim::Taken(now)),
            Some((Said::Was(_), tag)) => Some(tag),
            None => None,
        };
    }
    Err(failed.unwrap_or_else(|| io::Error::other(format!("the name {name:?} kept changing"))))
}

/// Afterwards `name` does not lead to `id`. If another volume has the name, it
/// keeps it. Who removes a volume takes its name away first.
pub fn release(bucket: &dyn Bucket, root: &str, name: &str, id: VolumeId) -> io::Result<()> {
    let key = name_key(root, name)?;
    let mut failed = None;
    for _ in 0..TRIES {
        let tag = match read(bucket, &key)? {
            Some((Said::Is(now), tag)) if now == id => tag,
            _ => return Ok(()),
        };
        match bucket.put_if_match(&key, Said::Was(id).encode(), &tag) {
            Ok(_) => return Ok(()),
            Err(ReplaceError::Stale) => {}
            Err(ReplaceError::Io(e)) => failed = Some(e),
        }
    }
    Err(failed.unwrap_or_else(|| io::Error::other(format!("the name {name:?} kept changing"))))
}

/// An error if an earlier version, which had names in the keys, has a volume of
/// this name: a new one must not take its place unnoticed. One LIST.
pub fn refuse_old_volume(bucket: &dyn Bucket, root: &str, name: &str) -> io::Result<()> {
    validate_name(name)?;
    let dir = match root {
        "" => format!("vol/{name}"),
        _ => format!("{root}/vol/{name}"),
    };
    if bucket
        .list_after(&format!("{dir}/manifest"), None)?
        .is_empty()
    {
        return Ok(());
    }
    let (volume, old) = (format!("{}/{name}", place(bucket, root)), format!("{dir}/"));
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{volume} was made by an earlier version of ChurnFS, which this one cannot read: make \
             the volume anew, under another name or root, or remove the objects under {old} first"
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::test_id;

    #[test]
    fn a_command_means_a_uuid_or_a_name() {
        let id = VolumeId([0xab; 16]);
        let digits = "ab".repeat(16);
        assert_eq!(VolumeRef::parse(&digits).unwrap(), VolumeRef::Id(id));
        for name in ["vol1", "a", "free", "ab", &"ab".repeat(17)] {
            let r = VolumeRef::parse(name).unwrap();
            assert_eq!(r, VolumeRef::Name(name.into()));
            assert_eq!(r.to_string(), name);
        }
        let hyphens = "abababab-abab-abab-abab-abababababab";
        for s in [&digits.to_uppercase(), hyphens, &"0".repeat(32)] {
            let e = VolumeRef::parse(s).unwrap_err().to_string();
            assert!(e.contains("32 lowercase hex digits without hyphens"), "{e}");
        }
        for bad in ["", "..", "a b", "a/b"] {
            assert!(VolumeRef::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn what_a_name_object_says() {
        let id = test_id("v");
        assert_eq!(
            Said::Is(id).encode(),
            b"cowname1 76000000000000000000000000000000\n"
        );
        for said in [Said::Is(id), Said::Was(id)] {
            assert_eq!(Said::decode(&said.encode()), Some(said));
        }
        let decode = |s: String| Said::decode(s.as_bytes());
        let more = format!("cowname1 {id} x=1 y=\n");
        assert_eq!(decode(more), Some(Said::Is(id)));
        let more = format!("cowname1 free x=1 was={id}\n");
        assert_eq!(decode(more), Some(Said::Was(id)));
        // Not for a free name, which would be given away.
        for bad in [
            String::new(),
            "cowname1\n".into(),
            "cowname1 gone\n".into(),
            "cowname1 free\n".into(),
            "cowname1 free was=v\n".into(),
            format!("cowname1 {id} moved\n"),
            format!("cowname2 {id}\n"),
        ] {
            assert_eq!(decode(bad.clone()), None, "{bad:?}");
            let store = crate::MemObjectStore::new();
            store.put("r/names/a", bad.into_bytes()).unwrap();
            let e = claim(&store, "r", "a", test_id("w")).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData);
            assert!(look_up(&store, "r", "a").is_err());
        }
    }
}
