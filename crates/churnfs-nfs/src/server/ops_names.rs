//! Names: LOOKUP, LOOKUPP, CREATE, REMOVE, RENAME, LINK and SECINFO.

use std::sync::Arc;

use churnfs_core::engine::{Fs, FTYPE_DIR, ROOT_INO};

use super::{fattr_str, fs_to_nfs, ChangeInfo, CreateAttrs, Fh, Session};
use crate::nfs4::{
    AttrMask, OpResult, FATTR4_MODE, FATTR4_OWNER, FATTR4_OWNER_GROUP, FATTR4_SIZE, NF4DIR, NF4LNK,
    NF4REG, NFS4ERR_ACCESS, NFS4ERR_BADTYPE, NFS4ERR_EXIST, NFS4ERR_INVAL, NFS4ERR_MOVED,
    NFS4ERR_NOENT, NFS4ERR_NOFILEHANDLE, NFS4ERR_NOTDIR, NFS4ERR_NOTSUPP, NFS4ERR_ROFS,
    NFS4ERR_XDEV, OP_CREATE, OP_LINK, OP_LOOKUPP, OP_REMOVE, OP_RENAME, OP_SECINFO,
};
use crate::perm::{self, S_ISGID};
use crate::xdr::Writer;

impl Session {
    pub(super) fn op_lookup(&mut self, name: &[u8], opnum: u32) -> OpResult {
        if let Err(e) = Self::check_name(name, opnum) {
            return e;
        }
        let cfh = match self.cfh {
            Some(fh) => fh,
            None => return OpResult::err(opnum, NFS4ERR_NOFILEHANDLE),
        };
        // Admission-control overflow (§4.1 step 5): at the client cap, a
        // LOOKUP issued against the filesystem root is a fresh mount
        // attempt — redirect it to the overflow server via NFS4ERR_MOVED.
        // Existing clients hold filehandles and rarely re-lookup root.
        if let Fh::Live(ino) = cfh {
            if ino == ROOT_INO
                && self.shared.overflow_addr.is_some()
                && self.shared.state.at_client_cap()
            {
                self.move_fh(Fh::Live(ROOT_INO));
                return OpResult::err(opnum, NFS4ERR_MOVED);
            }
        }
        if name == b".." {
            return self.op_lookupp_inner(opnum);
        }
        if Self::is_hidden(cfh, name) {
            return OpResult::err(opnum, NFS4ERR_NOENT);
        }
        let found = self.look(|fs| self.lookup_in(fs, cfh, name));
        match found {
            Ok(Some(child_fh)) => {
                self.move_fh(child_fh);
                // Referral: only for live files.
                if let Fh::Live(child_ino) = child_fh {
                    if self.shared.referrals.lookup(child_ino).is_some() {
                        return OpResult::err(opnum, NFS4ERR_MOVED);
                    }
                }
                OpResult::ok(opnum, Vec::new())
            }
            Ok(None) => OpResult::err(opnum, NFS4ERR_NOENT),
            Err(st) => OpResult::err(opnum, st),
        }
    }

    /// Look up `name` (not "..") in `dir`, if the caller may search it.
    fn lookup_in(&self, fs: &Fs, dir: Fh, name: &[u8]) -> Result<Option<Fh>, u32> {
        let inode = self.check_search(fs, dir)?;
        if name == b"." {
            return Ok(Some(dir));
        }
        match dir {
            // ".snapshots" in any directory is the virtual directory.
            Fh::Live(_) if name == b".snapshots" => {
                if inode.ftype != FTYPE_DIR {
                    return Err(NFS4ERR_NOTDIR);
                }
                Ok(Some(Fh::SnapshotsDir))
            }
            Fh::Live(ino) => {
                let found = fs.lookup(ino, name).map_err(fs_to_nfs)?;
                Ok(found.map(|(child, _)| Fh::Live(child)))
            }
            Fh::SnapshotsDir => {
                let snaps = fs.snapshot_list().map_err(fs_to_nfs)?;
                Ok(snaps
                    .into_iter()
                    .find(|(_, snap_name)| snap_name == name)
                    .map(|(id, _)| Fh::Snapshot {
                        snap_id: id as u32,
                        ino: ROOT_INO,
                    }))
            }
            Fh::Snapshot { snap_id, ino } => {
                let found = fs
                    .snapshot_lookup(snap_id as u64, ino, name)
                    .map_err(fs_to_nfs)?;
                Ok(found.map(|(ino, _)| Fh::Snapshot { snap_id, ino }))
            }
        }
    }

    pub(super) fn op_lookupp(&mut self) -> OpResult {
        self.op_lookupp_inner(OP_LOOKUPP)
    }

    fn op_lookupp_inner(&mut self, opnum: u32) -> OpResult {
        let fh = match self.cfh {
            Some(fh) => fh,
            None => return OpResult::err(opnum, NFS4ERR_NOFILEHANDLE),
        };
        let parent = self.look(|fs| self.parent_of(fs, fh));
        match parent {
            Ok(parent) => {
                self.move_fh(parent);
                OpResult::ok(opnum, Vec::new())
            }
            Err(st) => OpResult::err(opnum, st),
        }
    }

    /// The parent of `fh`, if the caller may search `fh`.
    fn parent_of(&self, fs: &Fs, fh: Fh) -> Result<Fh, u32> {
        self.check_search(fs, fh)?;
        match fh {
            // Root's parent is itself.
            Fh::Live(ROOT_INO) => Ok(fh),
            Fh::Live(ino) => match fs.lookup(ino, b"..").map_err(fs_to_nfs)? {
                Some((parent, _)) => Ok(Fh::Live(parent)),
                None => Err(NFS4ERR_NOENT),
            },
            // Parent of .snapshots is the live root (simplification).
            Fh::SnapshotsDir => Ok(Fh::Live(ROOT_INO)),
            // Snapshot root's parent is .snapshots dir.
            Fh::Snapshot { ino: ROOT_INO, .. } => Ok(Fh::SnapshotsDir),
            // TODO: proper parent lookup within snapshot.
            // For now, go to snapshot root.
            Fh::Snapshot { snap_id, .. } => Ok(Fh::Snapshot {
                snap_id,
                ino: ROOT_INO,
            }),
        }
    }

    /// Extract mode/owner/group (and, for OPEN, size) from createattrs
    /// (fattr4). OWNER/OWNER_GROUP stay raw XDR strings; `new_object`
    /// parses them.
    ///
    /// `allow_size`: OPEN(UNCHECKED4/GUARDED4) may carry SIZE — Linux sends
    /// size=0 for `O_CREAT|O_TRUNC` (RFC 7530 §16.16.5). CREATE has no use
    /// for it, so there it stays INVAL like every other unsupported attr.
    pub(super) fn parse_createattrs(
        attrs: &[(u32, Vec<u8>)],
        allow_size: bool,
    ) -> Result<CreateAttrs, u32> {
        let mut ca = CreateAttrs {
            mode: 0o644,
            owner: None,
            group: None,
            size: None,
            attrset: AttrMask { words: vec![0, 0] },
        };
        for (attr, val) in attrs {
            match *attr {
                FATTR4_MODE => {
                    if val.len() >= 4 {
                        ca.mode = u32::from_be_bytes(val[..4].try_into().unwrap());
                    }
                }
                FATTR4_SIZE if allow_size => {
                    if val.len() >= 8 {
                        ca.size = Some(u64::from_be_bytes(val[..8].try_into().unwrap()));
                    }
                }
                FATTR4_OWNER => ca.owner = Some(val.clone()),
                FATTR4_OWNER_GROUP => ca.group = Some(val.clone()),
                // Read-only or unsupported attrs in CREATE -> INVAL (pynfs CR11).
                _ => return Err(NFS4ERR_INVAL),
            }
            ca.attrset.words[(*attr / 32) as usize] |= 1 << (*attr % 32);
        }
        Ok(ca)
    }

    /// Owner, group and mode of a new object in `dir`. The caller holds the
    /// lock and creates the object under the same guard.
    pub(super) fn new_object(
        &self,
        fs: &Fs,
        dir: u64,
        ca: &CreateAttrs,
        is_dir: bool,
    ) -> Result<(u32, u32, u32), u32> {
        let parent = fs.getattr(dir).map_err(fs_to_nfs)?;
        let id = |val: &Option<Vec<u8>>| {
            val.as_deref()
                .map(|v| perm::parse_id(fattr_str(v)))
                .transpose()
        };
        let (uid, gid) = perm::new_owner(&self.cred, &parent, id(&ca.owner)?, id(&ca.group)?)?;
        // Only members of a group (and root) may make a setgid file for it.
        let mut mode = ca.mode;
        if self.cred.uid != 0 && !self.cred.in_group(gid) {
            mode &= !S_ISGID;
        }
        // A directory in a setgid directory is setgid too.
        let inherit = if is_dir { parent.mode & S_ISGID } else { 0 };
        Ok((uid, gid, mode | inherit))
    }

    pub(super) fn op_create(
        &mut self,
        ftype: u32,
        linkdata: &[u8],
        name: &[u8],
        attrs: &[(u32, Vec<u8>)],
    ) -> OpResult {
        if let Err(e) = Self::check_name(name, OP_CREATE) {
            return e;
        }
        if let Err(e) = Self::check_dots(name, OP_CREATE) {
            return e;
        }
        let dir_ino = match self.current_live(OP_CREATE) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let ca = match Self::parse_createattrs(attrs, false) {
            Ok(v) => v,
            Err(s) => return OpResult::err(OP_CREATE, s),
        };
        match ftype {
            NF4DIR => {}
            // Empty symlink target is invalid (pynfs CR9a).
            NF4LNK if linkdata.is_empty() => return OpResult::err(OP_CREATE, NFS4ERR_INVAL),
            NF4LNK => {}
            // RFC 7530 16.7: CREATE is for non-regular files; regular files
            // use OPEN. NF4REG via CREATE is NFS4ERR_BADTYPE.
            NF4REG => return OpResult::err(OP_CREATE, NFS4ERR_BADTYPE),
            _ => return OpResult::err(OP_CREATE, NFS4ERR_NOTSUPP),
        }
        let is_dir = ftype == NF4DIR;
        let dir = Fh::Live(dir_ino);
        if Self::is_hidden(dir, name) {
            return OpResult::err(OP_CREATE, NFS4ERR_ACCESS);
        }
        let created = self.change(|fs| {
            let before = self.check_dir(fs, dir, perm::X)?.change;
            // An existing name is EXIST even where the caller may not
            // create: `mkdir -p` counts on it.
            if Self::is_taken_name(dir, name)
                || fs.lookup(dir_ino, name).map_err(fs_to_nfs)?.is_some()
            {
                return Err(NFS4ERR_EXIST);
            }
            self.check_dir(fs, dir, perm::W)?;
            let (uid, gid, mode) = self.new_object(fs, dir_ino, &ca, is_dir)?;
            let ino = if is_dir {
                fs.mkdir(dir_ino, name, mode, uid, gid)
            } else {
                fs.symlink(dir_ino, name, linkdata, uid, gid)
            }
            .map_err(fs_to_nfs)?;
            Ok((ino, ChangeInfo::since(before, fs, dir_ino)?))
        });
        match created {
            Ok((new_ino, cinfo)) => {
                // RFC 7530 §16.4.4: on success the current filehandle is
                // the new object. Clients follow CREATE with GETFH/GETATTR
                // and would otherwise alias the new entry to its parent
                // (Linux: mkdir fails with ELOOP).
                self.move_fh(Fh::Live(new_ino));
                if let Err(s) = self.sync_names() {
                    return OpResult::err(OP_CREATE, s);
                }
                let mut w = Writer::new();
                cinfo.encode(&mut w);
                ca.attrset.encode(&mut w);
                OpResult::ok(OP_CREATE, w.into_bytes())
            }
            Err(s) => OpResult::err(OP_CREATE, s),
        }
    }

    pub(super) fn op_remove(&mut self, name: &[u8]) -> OpResult {
        if let Err(e) = Self::check_name(name, OP_REMOVE) {
            return e;
        }
        if let Err(e) = Self::check_dots(name, OP_REMOVE) {
            return e;
        }
        let dir_ino = match self.current_live(OP_REMOVE) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let dir = Fh::Live(dir_ino);
        if Self::is_hidden(dir, name) {
            return OpResult::err(OP_REMOVE, NFS4ERR_NOENT);
        }
        let result = self.change(|fs| {
            let parent = self.check_dir(fs, dir, perm::W | perm::X)?;
            let (ino, ftype) = self
                .check_delete(fs, dir_ino, &parent, name)?
                .ok_or(NFS4ERR_NOENT)?;
            if ftype == FTYPE_DIR {
                fs.rmdir(dir_ino, name)
            } else {
                fs.unlink(dir_ino, name)
            }
            .map_err(fs_to_nfs)?;
            let cinfo = ChangeInfo::since(parent.change, fs, dir_ino)?;
            // Recall any outstanding pNFS layouts: nobody can commit to the
            // file before the lock is free, and then it is gone.
            // (Backchannel CB_LAYOUTRECALL delivery is future work; the recall
            // marks the layouts so commits are rejected with RECALLCONFLICT.)
            // Lock order: Fs, then layouts.
            let recalled = self.shared.layouts.lock().unwrap().recall(self.key(ino));
            if recalled > 0 {
                eprintln!("recalled {recalled} layouts for ino {ino} (REMOVE)");
            }
            Ok(cinfo)
        });
        match result {
            Ok(cinfo) => {
                if let Err(s) = self.sync_names() {
                    return OpResult::err(OP_REMOVE, s);
                }
                let mut w = Writer::new();
                cinfo.encode(&mut w);
                OpResult::ok(OP_REMOVE, w.into_bytes())
            }
            Err(s) => OpResult::err(OP_REMOVE, s),
        }
    }

    /// Names that nobody may give to a file: LOOKUP of `.snapshots` leads to the
    /// snapshots in every directory, and `.branches` is kept for the forks of a
    /// volume. What has such a name already can be renamed and removed.
    pub(super) fn is_taken_name(dir: Fh, name: &[u8]) -> bool {
        match dir {
            Fh::Live(ROOT_INO) if name == b".branches" => true,
            Fh::Live(_) => name == b".snapshots",
            _ => false,
        }
    }

    pub(super) fn op_secinfo(&mut self, name: &[u8]) -> OpResult {
        // RFC 7530 §16.33: return the security flavors available for `name`.
        // secinfo4 is a discriminated union: for AUTH_SYS (and AUTH_NONE) the
        // arm is `void` — no flavor_info follows (RFC 7530 §16.31.3). We only
        // speak AUTH_SYS, so advertise a single secinfo4 entry. Deliberately
        // do not require the name to exist: macOS sends SECINFO in the create
        // path, and a NOENT here makes it abort the operation instead of
        // proceeding to OPEN(CREATE). (pynfs st_secinfo expects NOENT for
        // missing names; we side with macOS interop — documented deviation.)
        if let Err(e) = Self::check_name(name, OP_SECINFO) {
            return e;
        }
        let mut w = Writer::new();
        w.u32(1); // one secinfo4 entry
        w.u32(1); // rpcsec_flavor = AUTH_SYS (default arm: void)
        OpResult::ok(OP_SECINFO, w.into_bytes())
    }

    /// RENAME and LINK work within one volume, and no op locks two.
    fn crosses_volumes(&self) -> bool {
        match (&self.saved_slot, &self.slot) {
            (Some(saved), Some(current)) => !Arc::ptr_eq(saved, current),
            _ => true,
        }
    }

    pub(super) fn op_rename(&mut self, old: &[u8], new: &[u8]) -> OpResult {
        if let Err(e) = Self::check_name(old, OP_RENAME) {
            return e;
        }
        if let Err(e) = Self::check_name(new, OP_RENAME) {
            return e;
        }
        if let Err(e) = Self::check_dots(old, OP_RENAME) {
            return e;
        }
        if let Err(e) = Self::check_dots(new, OP_RENAME) {
            return e;
        }
        // RFC 7530 §16.26: saved FH (SAVEFH) = source dir, current FH =
        // target dir.
        let dst_dir = match self.current_live(OP_RENAME) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let src_dir = match self.saved_fh {
            Some(Fh::Live(ino)) => ino,
            Some(_) => return OpResult::err(OP_RENAME, NFS4ERR_ROFS),
            None => return OpResult::err(OP_RENAME, NFS4ERR_NOFILEHANDLE),
        };
        if self.crosses_volumes() {
            return OpResult::err(OP_RENAME, NFS4ERR_XDEV);
        }
        let (src, dst) = (Fh::Live(src_dir), Fh::Live(dst_dir));
        if Self::is_hidden(src, old) {
            return OpResult::err(OP_RENAME, NFS4ERR_NOENT);
        }
        if Self::is_hidden(dst, new) {
            return OpResult::err(OP_RENAME, NFS4ERR_ACCESS);
        }
        let result = self.change(|fs| {
            let from = self.check_dir(fs, src, perm::W | perm::X)?;
            let to = self.check_dir(fs, dst, perm::W | perm::X)?;
            if Self::is_taken_name(dst, new) {
                return Err(NFS4ERR_EXIST);
            }
            // Renaming something to itself does nothing, so it needs no
            // right on the entry.
            if src_dir != dst_dir || old != new {
                let (ino, ftype) = self
                    .check_delete(fs, src_dir, &from, old)?
                    .ok_or(NFS4ERR_NOENT)?;
                self.check_delete(fs, dst_dir, &to, new)?;
                // Moving a directory rewrites its "..".
                if ftype == FTYPE_DIR && src_dir != dst_dir {
                    self.check_dir(fs, Fh::Live(ino), perm::W)?;
                }
            }
            fs.rename(src_dir, old, dst_dir, new).map_err(fs_to_nfs)?;
            Ok((
                ChangeInfo::since(from.change, fs, src_dir)?,
                ChangeInfo::since(to.change, fs, dst_dir)?,
            ))
        });
        match result {
            Ok((source, target)) => {
                if let Err(s) = self.sync_names() {
                    return OpResult::err(OP_RENAME, s);
                }
                let mut w = Writer::new();
                source.encode(&mut w);
                target.encode(&mut w);
                OpResult::ok(OP_RENAME, w.into_bytes())
            }
            Err(s) => OpResult::err(OP_RENAME, s),
        }
    }

    pub(super) fn op_link(&mut self, name: &[u8]) -> OpResult {
        if let Err(e) = Self::check_name(name, OP_LINK) {
            return e;
        }
        if let Err(e) = Self::check_dots(name, OP_LINK) {
            return e;
        }
        // RFC 7530 §16.9: saved FH (SAVEFH) = existing object, current FH
        // = target directory.
        let dir_ino = match self.current_live(OP_LINK) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let file_ino = match self.saved_fh {
            Some(Fh::Live(ino)) => ino,
            Some(_) => return OpResult::err(OP_LINK, NFS4ERR_ROFS),
            None => return OpResult::err(OP_LINK, NFS4ERR_NOFILEHANDLE),
        };
        if self.crosses_volumes() {
            return OpResult::err(OP_LINK, NFS4ERR_XDEV);
        }
        let dir = Fh::Live(dir_ino);
        if Self::is_hidden(dir, name) {
            return OpResult::err(OP_LINK, NFS4ERR_ACCESS);
        }
        // The linked file itself needs no right: Linux leaves that rule
        // (protected_hardlinks) to the client.
        let result = self.change(|fs| {
            let before = self.check_dir(fs, dir, perm::W | perm::X)?.change;
            if Self::is_taken_name(dir, name) {
                return Err(NFS4ERR_EXIST);
            }
            fs.link(file_ino, dir_ino, name).map_err(fs_to_nfs)?;
            ChangeInfo::since(before, fs, dir_ino)
        });
        match result {
            Ok(cinfo) => {
                if let Err(s) = self.sync_names() {
                    return OpResult::err(OP_LINK, s);
                }
                let mut w = Writer::new();
                cinfo.encode(&mut w);
                OpResult::ok(OP_LINK, w.into_bytes())
            }
            Err(s) => OpResult::err(OP_LINK, s),
        }
    }
}
