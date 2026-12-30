//! Who a caller is, and who owns what it creates.

use cownfs_core::engine::Inode;

use crate::nfs4::{NFS4ERR_BADOWNER, NFS4ERR_PERM};

/// User and group of a caller without credentials (AUTH_NONE).
pub const NOBODY: u32 = 65534;

/// Setgid bit: on a directory, new entries take the directory's group.
pub const S_ISGID: u32 = 0o2000;

/// Who sent a call.
#[derive(Debug, Clone)]
pub struct Cred {
    pub uid: u32,
    pub gid: u32,
    /// Supplementary groups.
    pub groups: Vec<u32>,
}

impl Cred {
    pub fn nobody() -> Self {
        Cred {
            uid: NOBODY,
            gid: NOBODY,
            groups: Vec::new(),
        }
    }

    pub fn in_group(&self, gid: u32) -> bool {
        self.gid == gid || self.groups.contains(&gid)
    }
}

/// Decode an owner or group string. Only decimal ids are supported; names
/// are NFS4ERR_BADOWNER, never a guess. So is 4294967295, which means
/// "no id" on clients.
pub fn parse_id(s: Option<&str>) -> Result<u32, u32> {
    s.filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse().ok())
        .filter(|&id| id != u32::MAX)
        .ok_or(NFS4ERR_BADOWNER)
}

/// Owner and group of a new object in `parent`. `owner` and `group` are
/// what the client asked for, if anything. Only root may create for
/// someone else.
pub fn new_owner(
    cred: &Cred,
    parent: &Inode,
    owner: Option<u32>,
    group: Option<u32>,
) -> Result<(u32, u32), u32> {
    let uid = owner.unwrap_or(cred.uid);
    let gid = match group {
        Some(gid) => gid,
        None if parent.mode & S_ISGID != 0 => parent.gid,
        None => cred.gid,
    };
    if cred.uid != 0 && (uid != cred.uid || !(cred.in_group(gid) || gid == parent.gid)) {
        return Err(NFS4ERR_PERM);
    }
    Ok((uid, gid))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PARENT: Inode = Inode {
        mode: 0,
        uid: 0,
        gid: 0,
        nlink: 2,
        size: 0,
        atime: 0,
        mtime: 0,
        ctime: 0,
        gen: 1,
        ftype: 2,
        parent: 1,
    };

    #[test]
    fn parse_id_takes_decimal_ids_only() {
        for (s, id) in [("0", 0), ("1000", 1000), ("4294967294", 4294967294)] {
            assert_eq!(parse_id(Some(s)), Ok(id), "{s}");
        }
        for s in [
            "",
            "+5",
            "-2",
            " 5",
            "5 ",
            "0x5",
            "root",
            "alice",
            "alice@example.com",
            "1000@example.com",
            "4294967295",
            "4294967296",
        ] {
            assert_eq!(parse_id(Some(s)), Err(10039), "{s:?}");
        }
        assert_eq!(parse_id(None), Err(10039));
    }

    #[test]
    fn new_owner_rules() {
        let cred = |uid, gid, groups: &[u32]| Cred {
            uid,
            gid,
            groups: groups.to_vec(),
        };
        let user = cred(1000, 1000, &[2000]);
        let root = cred(0, 0, &[]);
        const PLAIN: u32 = 0o755;
        const SETGID: u32 = 0o2755;
        // Caller, parent mode (its group is 3000), owner, group, result.
        for (who, mode, owner, group, want) in [
            (&user, PLAIN, None, None, Ok((1000, 1000))),
            (&user, SETGID, None, None, Ok((1000, 3000))),
            (&user, PLAIN, Some(1000), None, Ok((1000, 1000))),
            (&user, PLAIN, Some(2000), None, Err(1)),
            (&user, PLAIN, Some(0), None, Err(1)),
            (&user, PLAIN, None, Some(1000), Ok((1000, 1000))),
            (&user, PLAIN, None, Some(2000), Ok((1000, 2000))),
            (&user, SETGID, None, Some(2000), Ok((1000, 2000))),
            (&user, PLAIN, None, Some(3000), Ok((1000, 3000))),
            (&user, PLAIN, None, Some(4000), Err(1)),
            (&user, PLAIN, None, Some(0), Err(1)),
            (&root, PLAIN, None, None, Ok((0, 0))),
            (&root, SETGID, None, None, Ok((0, 3000))),
            (&root, PLAIN, Some(1000), Some(4000), Ok((1000, 4000))),
        ] {
            let parent = Inode {
                mode,
                gid: 3000,
                ..PARENT
            };
            assert_eq!(
                new_owner(who, &parent, owner, group),
                want,
                "{who:?} {mode:o} {owner:?} {group:?}"
            );
        }
    }
}
