//! Who a caller is, who owns what it creates, and what it may read and
//! change. The rules are those of Linux with ext4 behind knfsd.

use churnfs_core::engine::{Inode, SetAttrs, FTYPE_DIR, FTYPE_FILE, FTYPE_SYMLINK};

use crate::nfs4::{
    ACCESS4_DELETE, ACCESS4_EXECUTE, ACCESS4_EXTEND, ACCESS4_LOOKUP, ACCESS4_MODIFY, ACCESS4_READ,
    NFS4ERR_ACCESS, NFS4ERR_BADOWNER, NFS4ERR_PERM,
};
use crate::state::{OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_ACCESS_WRITE, OPEN4_SHARE_DENY_READ};

/// User and group of a caller without credentials (AUTH_NONE).
pub const NOBODY: u32 = 65534;

/// Setgid bit: on a directory, new entries take the directory's group.
pub const S_ISGID: u32 = 0o2000;

/// Setuid bit: a program runs as its owner.
pub const S_ISUID: u32 = 0o4000;

/// Sticky bit: only owners may remove entries from the directory.
pub const S_ISVTX: u32 = 0o1000;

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
/// symlink gives its target, as READLINK does, and needs no right.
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

/// WRITE and SETATTR of the size. The owner always may, as in `may_read`.
pub fn may_write(cred: &Cred, inode: &Inode) -> bool {
    cred.uid == inode.uid || may(cred, inode, W)
}

/// The sticky bit: whether the caller may remove or rename `entry` in `dir`,
/// or rename over it. The rights on `dir` itself are checked elsewhere.
pub fn may_delete(cred: &Cred, dir: &Inode, entry: &Inode) -> bool {
    dir.mode & S_ISVTX == 0 || cred.uid == 0 || cred.uid == entry.uid || cred.uid == dir.uid
}

/// `mode` without the bits that must not survive a write or a change of
/// owner. Setgid without x for the group does not make a program setgid; it
/// stays if the caller could set it.
pub fn strip_setid(mode: u32, cred: &Cred, gid: u32) -> u32 {
    let mut mode = mode & !S_ISUID;
    if mode & 0o010 != 0 || !(cred.uid == 0 || cred.in_group(gid)) {
        mode &= !S_ISGID;
    }
    mode
}

/// SETATTR: whether the caller may set all of `sa`. Adjusts the mode in `sa`
/// where the change takes away setuid or setgid. The flags tell where the
/// times come from: anyone who may write may set them to the server's clock.
pub fn check_setattr(
    cred: &Cred,
    inode: &Inode,
    sa: &mut SetAttrs,
    client_time: bool,
    server_time: bool,
) -> Result<(), u32> {
    let root = cred.uid == 0;
    let owner = cred.uid == inode.uid;
    if (sa.size.is_some() || (server_time && !client_time)) && !may_write(cred, inode) {
        return Err(NFS4ERR_ACCESS);
    }
    // Clients send the owner along when only the group changes.
    let uid_ok = |uid| root || (owner && uid == inode.uid);
    let gid_ok = |gid| root || (owner && (gid == inode.gid || cred.in_group(gid)));
    if !sa.uid.is_none_or(uid_ok)
        || !sa.gid.is_none_or(gid_ok)
        || ((sa.mode.is_some() || client_time) && !(root || owner))
    {
        return Err(NFS4ERR_PERM);
    }
    let gid = sa.gid.unwrap_or(inode.gid);
    if let Some(mode) = &mut sa.mode {
        if !root && !cred.in_group(gid) {
            *mode &= !S_ISGID;
        }
    }
    // A change of owner or group clears the bits for root too, even if the
    // value stays the same.
    if (sa.uid.is_some() || sa.gid.is_some()) && inode.ftype != FTYPE_DIR {
        sa.mode = Some(strip_setid(sa.mode.unwrap_or(inode.mode), cred, gid));
    }
    if sa.size.is_some() && sa.mode.is_none() && !root && inode.ftype == FTYPE_FILE {
        sa.mode = Some(strip_setid(inode.mode, cred, inode.gid));
    }
    Ok(())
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
        change: 0,
        flags: 0,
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

    #[test]
    fn sticky_directories_protect_entries() {
        let dir = |mode| Inode {
            uid: 1001,
            ..inode(FTYPE_DIR, mode)
        };
        let entry = inode(FTYPE_FILE, 0o666);
        for (uid, sticky, plain) in [
            (1000, true, true), // owns the entry
            (1001, true, true), // owns the directory
            (1002, false, true),
            (0, true, true),
        ] {
            let who = cred(uid, 3000, &[]);
            assert_eq!(may_delete(&who, &dir(0o1777), &entry), sticky, "{uid}");
            assert_eq!(may_delete(&who, &dir(0o777), &entry), plain, "{uid}");
        }
    }

    #[test]
    fn strip_setid_rules() {
        let member = cred(1001, 1001, &[3000]);
        let other = cred(1002, 1002, &[]);
        let root = cred(0, 0, &[]);
        for (who, mode, want) in [
            (&member, 0o4755, 0o755),
            (&member, 0o2755, 0o755),
            (&member, 0o6777, 0o777),
            (&member, 0o2745, 0o2745),
            (&member, 0o1644, 0o1644),
            (&other, 0o2745, 0o745),
            (&other, 0o4755, 0o755),
            (&root, 0o6755, 0o755),
            (&root, 0o2745, 0o2745),
        ] {
            assert_eq!(strip_setid(mode, who, 3000), want, "{who:?} {mode:o}");
        }
    }

    #[test]
    fn setattr_rules() {
        let owner = cred(1000, 1000, &[2000]);
        let member = cred(1001, 1001, &[3000]);
        let other = cred(1002, 1002, &[]);
        let root = cred(0, 0, &[]);
        let none = SetAttrs::default;
        let mode = |m| SetAttrs {
            mode: Some(m),
            ..none()
        };
        let own = |uid, gid| SetAttrs { uid, gid, ..none() };
        let size = || SetAttrs {
            size: Some(0),
            ..none()
        };
        let time = || SetAttrs {
            mtime: Some(1),
            ..none()
        };
        // Attributes and the clock ("c" client, "s" server), then the result
        // for owner, member, other and root on a 0664 file of 1000:3000.
        const A: u32 = 13;
        const P: u32 = 1;
        #[rustfmt::skip]
        let table: [(&str, &dyn Fn() -> SetAttrs, &str, [u32; 4]); 14] = [
            ("nothing", &none, "", [0, 0, 0, 0]),
            ("mode", &|| mode(0o600), "", [0, P, P, 0]),
            ("size", &size, "", [0, 0, A, 0]),
            ("size and mode", &|| SetAttrs { size: Some(0), ..mode(0o600) }, "", [0, P, A, 0]),
            ("server time", &time, "s", [0, 0, A, 0]),
            ("client time", &time, "c", [0, P, P, 0]),
            ("one time of each", &time, "cs", [0, P, P, 0]),
            ("same uid", &|| own(Some(1000), None), "", [0, P, P, 0]),
            ("other uid", &|| own(Some(1002), None), "", [P, P, P, 0]),
            ("same gid", &|| own(None, Some(3000)), "", [0, P, P, 0]),
            ("own group", &|| own(None, Some(2000)), "", [0, P, P, 0]),
            ("same uid, own group", &|| own(Some(1000), Some(2000)), "", [0, P, P, 0]),
            ("foreign group", &|| own(None, Some(4000)), "", [P, P, P, 0]),
            ("same uid, foreign group", &|| own(Some(1000), Some(4000)), "", [P, P, P, 0]),
        ];
        for (what, sa, clock, want) in table {
            let got = [&owner, &member, &other, &root].map(|who| {
                let i = inode(FTYPE_FILE, 0o664);
                let (c, s) = (clock.contains('c'), clock.contains('s'));
                check_setattr(who, &i, &mut sa(), c, s).err().unwrap_or(0)
            });
            assert_eq!(got, want, "{what}");
        }

        // The mode that is set in the end; the file is 06775.
        for (who, ftype, mut sa, want) in [
            (&owner, FTYPE_FILE, mode(0o2755), Some(0o755)), // not in 3000
            (&owner, FTYPE_DIR, mode(0o2755), Some(0o755)),
            (&owner, FTYPE_FILE, mode(0o4755), Some(0o4755)),
            (&root, FTYPE_FILE, mode(0o6755), Some(0o6755)),
            (&owner, FTYPE_FILE, own(None, Some(2000)), Some(0o775)),
            (&root, FTYPE_FILE, own(Some(1000), None), Some(0o775)),
            (&root, FTYPE_DIR, own(Some(1), Some(1)), None),
            (&member, FTYPE_FILE, size(), Some(0o775)),
            (&owner, FTYPE_FILE, size(), Some(0o775)),
            (&root, FTYPE_FILE, size(), None),
            (&member, FTYPE_FILE, time(), None),
        ] {
            check_setattr(who, &inode(ftype, 0o6775), &mut sa, false, false).unwrap();
            assert_eq!(sa.mode, want, "{who:?} {ftype}");
        }
        // Setgid goes with the new group, not the old one.
        let mut sa = SetAttrs {
            gid: Some(2000),
            ..mode(0o2744)
        };
        check_setattr(&owner, &inode(FTYPE_FILE, 0o644), &mut sa, false, false).unwrap();
        assert_eq!(sa.mode, Some(0o2744));
    }
}
