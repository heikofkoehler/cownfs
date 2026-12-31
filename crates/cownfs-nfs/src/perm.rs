//! Who a caller is, who owns what it creates, and what it may read. The
//! rules are those of Linux with ext4 behind knfsd.

use cownfs_core::engine::{Inode, FTYPE_DIR, FTYPE_FILE, FTYPE_SYMLINK};

use crate::nfs4::{
    ACCESS4_DELETE, ACCESS4_EXECUTE, ACCESS4_EXTEND, ACCESS4_LOOKUP, ACCESS4_MODIFY, ACCESS4_READ,
    NFS4ERR_BADOWNER, NFS4ERR_PERM,
};
use crate::state::{OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_ACCESS_WRITE, OPEN4_SHARE_DENY_READ};

/// User and group of a caller without credentials (AUTH_NONE).
pub const NOBODY: u32 = 65534;

/// Setgid bit: on a directory, new entries take the directory's group.
pub const S_ISGID: u32 = 0o2000;

/// Rights, as one octal digit of a mode has them.
pub const R: u32 = 4;
pub const W: u32 = 2;
pub const X: u32 = 1;

/// Who sent a call.
#[derive(Debug, Clone, PartialEq, Eq)]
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

/// Whether the mode bits give the caller every right in `want` (R, W, X).
/// Only one class counts, the first that matches: an owner without a right
/// does not get it from the group or from others. Root may do everything
/// except execute a file that nobody may execute.
pub fn may(cred: &Cred, inode: &Inode, want: u32) -> bool {
    if cred.uid == 0 {
        return want & X == 0 || inode.ftype != FTYPE_FILE || inode.mode & 0o111 != 0;
    }
    let shift = if cred.uid == inode.uid {
        6
    } else if cred.in_group(inode.gid) {
        3
    } else {
        0
    };
    (inode.mode >> shift) & want == want
}

/// READ. The owner always may: the mode was checked at OPEN, and it may be
/// 0000 by now. Executing a program reads it, so X will do. READ of a
/// symlink is this server's READLINK, which needs no right.
pub fn may_read(cred: &Cred, inode: &Inode) -> bool {
    inode.ftype == FTYPE_SYMLINK
        || cred.uid == inode.uid
        || may(cred, inode, R)
        || (inode.ftype == FTYPE_FILE && may(cred, inode, X))
}

/// OPEN of an existing file. X will do to open a program for reading;
/// the client learns from ACCESS that it may only execute it. Keeping
/// others from reading needs W. With `owner_override` the owner always may.
pub fn may_open(
    cred: &Cred,
    inode: &Inode,
    share_access: u32,
    share_deny: u32,
    owner_override: bool,
) -> bool {
    let mut want = 0;
    if share_access & OPEN4_SHARE_ACCESS_READ != 0 {
        want |= R;
    }
    if share_access & OPEN4_SHARE_ACCESS_WRITE != 0 || share_deny & OPEN4_SHARE_DENY_READ != 0 {
        want |= W;
    }
    (owner_override && cred.uid == inode.uid)
        || may(cred, inode, want)
        || (want == R && inode.ftype == FTYPE_FILE && may(cred, inode, X))
}

/// ACCESS: the bits that mean something for this object, and those the
/// caller has. These are the true rights, without the exceptions above.
pub fn access_bits(cred: &Cred, inode: &Inode, writable: bool) -> (u32, u32) {
    let is_dir = inode.ftype == FTYPE_DIR;
    let (exec, change) = if is_dir {
        (
            ACCESS4_LOOKUP | ACCESS4_EXECUTE,
            ACCESS4_MODIFY | ACCESS4_EXTEND | ACCESS4_DELETE,
        )
    } else {
        (ACCESS4_EXECUTE, ACCESS4_MODIFY | ACCESS4_EXTEND)
    };
    let mut granted = 0;
    if may(cred, inode, R) {
        granted |= ACCESS4_READ;
    }
    if may(cred, inode, X) {
        granted |= exec;
    }
    if writable && may(cred, inode, if is_dir { W | X } else { W }) {
        granted |= change;
    }
    (ACCESS4_READ | exec | change, granted)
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

    fn cred(uid: u32, gid: u32, groups: &[u32]) -> Cred {
        Cred {
            uid,
            gid,
            groups: groups.to_vec(),
        }
    }

    /// An object of 1000:3000.
    fn inode(ftype: u8, mode: u32) -> Inode {
        Inode {
            ftype,
            mode,
            uid: 1000,
            gid: 3000,
            ..PARENT
        }
    }

    #[test]
    fn may_looks_at_one_class() {
        let owner = cred(1000, 1000, &[]);
        let owner_in_group = cred(1000, 3000, &[]);
        let primary = cred(1001, 3000, &[]);
        let member = cred(1001, 1001, &[7, 3000]);
        let other = cred(1002, 1002, &[7]);
        for have in 0..8 {
            for want in 0..8 {
                let ok = want & !have == 0;
                for (who, shift) in [
                    (&owner, 6),
                    (&owner_in_group, 6),
                    (&primary, 3),
                    (&member, 3),
                    (&other, 0),
                ] {
                    // The caller's class has `have`, the others nothing, then
                    // the other way round.
                    let only = have << shift;
                    let rest = 0o777 & !(7 << shift) | only;
                    for mode in [only, rest] {
                        for ftype in [FTYPE_FILE, FTYPE_DIR] {
                            assert_eq!(
                                may(who, &inode(ftype, mode), want),
                                ok,
                                "{who:?} {mode:o} {want}"
                            );
                        }
                    }
                }
            }
        }
        assert!(!may(&owner, &inode(FTYPE_FILE, 0o077), R));
        assert!(!may(&member, &inode(FTYPE_FILE, 0o707), R));
    }

    #[test]
    fn may_root() {
        let root = cred(0, 0, &[]);
        assert!(may(&root, &inode(FTYPE_FILE, 0), R | W));
        assert!(!may(&root, &inode(FTYPE_FILE, 0o644), X));
        assert!(!may(&root, &inode(FTYPE_FILE, 0o644), R | X));
        assert!(may(&root, &inode(FTYPE_FILE, 0o100), X));
        assert!(may(&root, &inode(FTYPE_FILE, 0o001), R | W | X));
        assert!(may(&root, &inode(FTYPE_DIR, 0), R | W | X));
    }

    #[test]
    fn may_read_and_open_rules() {
        let owner = cred(1000, 1000, &[]);
        let other = cred(1002, 1002, &[]);
        let root = cred(0, 0, &[]);
        // Caller, mode, READ, then OPEN for reading, writing, both, and
        // reading while keeping readers out.
        for (who, mode, read, open) in [
            (&owner, 0o444, true, [true, false, false, false]),
            (&owner, 0o111, true, [true, false, false, false]),
            (&owner, 0o000, true, [false; 4]),
            (&owner, 0o600, true, [true; 4]),
            (&owner, 0o200, true, [false, true, false, false]),
            (&other, 0o444, true, [true, false, false, false]),
            (&other, 0o111, true, [true, false, false, false]),
            (&other, 0o000, false, [false; 4]),
            (&other, 0o600, false, [false; 4]),
            (&other, 0o002, false, [false, true, false, false]),
            (&other, 0o006, true, [true; 4]),
            (&root, 0o000, true, [true; 4]),
        ] {
            let i = inode(FTYPE_FILE, mode);
            let got =
                |over| [(1, 0), (2, 0), (3, 0), (1, 1)].map(|(a, d)| may_open(who, &i, a, d, over));
            assert_eq!(may_read(who, &i), read, "{who:?} {mode:o}");
            assert_eq!(got(false), open, "{who:?} {mode:o}");
            // Only the owner gains by the override.
            let open = if who.uid == 1000 { [true; 4] } else { open };
            assert_eq!(got(true), open, "{who:?} {mode:o} override");
        }
        // X stands in for R on programs only; a link can always be read.
        assert!(!may_read(&other, &inode(FTYPE_DIR, 0o711)));
        assert!(!may_open(&other, &inode(FTYPE_DIR, 0o711), 1, 0, false));
        assert!(may_read(&other, &inode(FTYPE_SYMLINK, 0)));
    }

    #[test]
    fn access_bits_are_the_true_rights() {
        let owner = cred(1000, 1000, &[]);
        let other = cred(1002, 1002, &[]);
        let root = cred(0, 0, &[]);
        // READ 1, LOOKUP 2, MODIFY 4, EXTEND 8, DELETE 0x10, EXECUTE 0x20.
        for (who, ftype, mode, rw, ro) in [
            (&owner, FTYPE_FILE, 0o600, 0x0d, 0x01),
            (&owner, FTYPE_FILE, 0o000, 0x00, 0x00),
            (&other, FTYPE_FILE, 0o111, 0x20, 0x20),
            (&other, FTYPE_FILE, 0o007, 0x2d, 0x21),
            (&root, FTYPE_FILE, 0o000, 0x0d, 0x01),
            (&root, FTYPE_FILE, 0o100, 0x2d, 0x21),
            (&other, FTYPE_SYMLINK, 0o777, 0x2d, 0x21),
            (&other, FTYPE_DIR, 0o007, 0x3f, 0x23),
            (&other, FTYPE_DIR, 0o004, 0x01, 0x01),
            (&other, FTYPE_DIR, 0o001, 0x22, 0x22),
            (&other, FTYPE_DIR, 0o006, 0x01, 0x01), // w is no use without x
            (&other, FTYPE_DIR, 0o003, 0x3e, 0x22),
            (&root, FTYPE_DIR, 0o000, 0x3f, 0x23),
        ] {
            let i = inode(ftype, mode);
            let supported = if ftype == FTYPE_DIR { 0x3f } else { 0x2d };
            let what = format!("{who:?} {ftype} {mode:o}");
            assert_eq!(access_bits(who, &i, true), (supported, rw), "{what}");
            assert_eq!(access_bits(who, &i, false), (supported, ro), "{what}");
        }
    }
}
