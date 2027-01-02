//! Names: lookup, create, link, unlink, rename and readdir.

use super::{
    check_new_size, Ahead, Change, DirEnt, DirKey, DirTree, ExtentKey, Fs, FsError, Inode, Op,
    SetAttrs, FTYPE_DIR, FTYPE_SYMLINK, ROOT_INO, XATTR_FILE,
};
use crate::btree::Step;
use crate::BLOCK_SIZE;

impl Fs {
    /// Create the root directory (inode, `.` and `..`) of a fresh
    /// filesystem.
    pub(super) fn insert_root_dir(&mut self) -> Result<(), FsError> {
        let now = self.now();
        let mut root = Inode {
            mode: 0o777,
            uid: 0,
            gid: 0,
            nlink: 2,
            size: 0,
            atime: now,
            mtime: now,
            ctime: now,
            gen: ROOT_INO,
            ftype: FTYPE_DIR,
            parent: ROOT_INO,
            change: 0,
            flags: 0,
        };
        self.stamp(&mut root, now);
        self.inodes.insert(ROOT_INO, root)?;
        self.dirs.insert(
            DirKey::new(ROOT_INO, b".")?,
            DirEnt {
                ino: ROOT_INO,
                typ: FTYPE_DIR,
            },
        )?;
        self.dirs.insert(
            DirKey::new(ROOT_INO, b"..")?,
            DirEnt {
                ino: ROOT_INO,
                typ: FTYPE_DIR,
            },
        )?;

        Ok(())
    }

    pub fn lookup(&self, parent: u64, name: &[u8]) -> Result<Option<(u64, u8)>, FsError> {
        let p = self.getattr(parent)?;
        if p.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        Ok(self
            .dirs
            .get(&DirKey::new(parent, name)?)?
            .map(|e| (e.ino, e.typ)))
    }

    /// Of `attrs` the size and the times count.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn mknode(
        &mut self,
        parent: u64,
        name: &[u8],
        ftype: u8,
        mode: u32,
        uid: u32,
        gid: u32,
        attrs: &SetAttrs,
    ) -> Result<u64, FsError> {
        let mut p = self.getattr_mut(parent)?;
        if p.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        let key = DirKey::new(parent, name)?;
        if self.dirs.get(&key)?.is_some() {
            return Err(FsError::AlreadyExists);
        }
        let size = attrs.size.unwrap_or(0);
        check_new_size(0, size)?;
        // Quota: a new inode charges 1 block, and its size like any other.
        let blocks = Self::blocks_for_size(size);
        self.check_quota(uid, blocks)?;
        self.check_space(Change::Names)?;
        let ino = self.next_inode_number()?;
        let mut dirs = vec![Step::Put(key.clone())];
        if ftype == FTYPE_DIR {
            dirs.push(Step::Put(DirKey::new(ino, b".")?));
            dirs.push(Step::Put(DirKey::new(ino, b"..")?));
        }
        self.foresee(Ahead {
            inodes: vec![Step::Put(parent), Step::Put(ino)],
            dirs,
            ..Default::default()
        })?;
        self.next_inode += 1;
        let now = self.now();
        self.touch_dir(parent, &mut p, now)?;
        let mut inode = Inode {
            mode: mode & 0o7777,
            uid,
            gid,
            nlink: if ftype == FTYPE_DIR { 2 } else { 1 },
            size,
            atime: attrs.atime.unwrap_or(now),
            mtime: attrs.mtime.unwrap_or(now),
            ctime: now,
            gen: ino,
            ftype,
            parent,
            change: 0,
            flags: 0,
        };
        self.stamp(&mut inode, now);
        self.inodes.insert(ino, inode)?;
        self.dirs.insert(key, DirEnt { ino, typ: ftype })?;
        if ftype == FTYPE_DIR {
            self.dirs.insert(
                DirKey::new(ino, b".")?,
                DirEnt {
                    ino,
                    typ: FTYPE_DIR,
                },
            )?;
            self.dirs.insert(
                DirKey::new(ino, b"..")?,
                DirEnt {
                    ino: parent,
                    typ: FTYPE_DIR,
                },
            )?;
        }
        self.add_usage(uid, blocks);
        Ok(ino)
    }

    /// Store `inode` with a new change value. Do this for every inode that
    /// an operation changes, before its first change: if the space runs out
    /// later, a client must not take what it knows for current. Storing the
    /// same inode again in this operation needs no space.
    fn touch(&mut self, ino: u64, inode: &mut Inode, now: u64) -> Result<(), FsError> {
        self.stamp(inode, now);
        self.inodes.replace(&ino, inode.clone())?;
        Ok(())
    }

    /// The same for a directory whose entries are about to change.
    fn touch_dir(&mut self, ino: u64, dir: &mut Inode, now: u64) -> Result<(), FsError> {
        dir.mtime = now;
        self.touch(ino, dir, now)
    }

    pub fn create(
        &mut self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<u64, FsError> {
        self.create_with(parent, name, mode, uid, gid, &SetAttrs::default())
    }

    /// Create a file with the size and the times in `attrs`, or nothing. The
    /// mode and the owner in there do not count.
    pub fn create_with(
        &mut self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
        attrs: &SetAttrs,
    ) -> Result<u64, FsError> {
        self.change_op(Op::Create {
            parent,
            name,
            mode,
            uid,
            gid,
            attrs: attrs.clone(),
        })
    }

    pub fn mkdir(
        &mut self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<u64, FsError> {
        self.change_op(Op::Mkdir {
            parent,
            name,
            mode,
            uid,
            gid,
        })
    }

    pub fn symlink(
        &mut self,
        parent: u64,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> Result<u64, FsError> {
        self.change_op(Op::Symlink {
            parent,
            name,
            target,
            uid,
            gid,
        })
    }

    pub(super) fn do_symlink(
        &mut self,
        parent: u64,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> Result<u64, FsError> {
        // T2: validate in mknode's order (parent, name, existence) first
        // to preserve error precedence, then pre-check the total quota
        // charge (mknode's 1 block plus the target write's growth) so a
        // QuotaExceeded on the target write cannot leave a vestigial empty
        // symlink behind.
        let p = self.getattr(parent)?;
        if p.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        let key = DirKey::new(parent, name)?;
        if self.dirs.get(&key)?.is_some() {
            return Err(FsError::AlreadyExists);
        }
        self.check_quota(uid, Self::blocks_for_size(target.len() as u64))?;
        // The same goes for the space.
        let blocks = target.len().div_ceil(BLOCK_SIZE) as u64;
        self.check_space(Change::Symlink(blocks))?;
        let ino = self.next_inode_number()?;
        let block = |off| ExtentKey { ino, off };
        self.ensure_pinned()?;
        self.foresee(Ahead {
            inodes: vec![Step::Put(parent), Step::Put(ino)],
            dirs: vec![Step::Put(key)],
            extents: vec![Step::PutRange(block(0), block(blocks))],
            ..Default::default()
        })?;
        let attrs = SetAttrs::default();
        let ino = self.mknode(parent, name, FTYPE_SYMLINK, 0o777, uid, gid, &attrs)?;
        self.write_raw(ino, 0, target, None)?;
        Ok(ino)
    }

    pub fn readlink(&self, ino: u64) -> Result<Vec<u8>, FsError> {
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_SYMLINK {
            return Err(FsError::Invalid("not a symlink".into()));
        }
        self.read(ino, 0, inode.size as usize)
    }

    /// Remove a name. Frees the inode (and its blocks) at the last link.
    pub fn unlink(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        self.change_op(Op::Unlink { parent, name }).map(drop)
    }

    pub(super) fn do_unlink(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        let key = DirKey::new(parent, name)?;
        let ent = self.dirs.get(&key)?.ok_or(FsError::NotFound)?;
        if ent.typ == FTYPE_DIR {
            // rmdir() is the way to remove directories.
            return Err(FsError::Invalid("is a directory".into()));
        }
        // Read what the steps below need before the first change.
        let mut p = self.getattr_mut(parent)?;
        let mut inode = self.getattr_mut(ent.ino)?;
        self.ensure_pinned()?;
        self.check_space(Change::Unlink)?;
        let mut ahead = Ahead {
            inodes: vec![Step::Put(ent.ino), Step::Put(parent)],
            dirs: vec![Step::Remove(key.clone())],
            ..Default::default()
        };
        ahead.drop_link(ent.ino, &inode);
        self.foresee(ahead)?;
        let now = self.now();
        self.touch(ent.ino, &mut inode, now)?;
        self.touch_dir(parent, &mut p, now)?;
        self.dirs.remove(&key)?;
        self.drop_link(ent.ino, inode)
    }

    /// Create a hard link to `target` named `name` in `parent`.
    pub fn link(&mut self, target: u64, parent: u64, name: &[u8]) -> Result<(), FsError> {
        self.change_op(Op::Link {
            target,
            parent,
            name,
        })
        .map(drop)
    }

    pub(super) fn do_link(&mut self, target: u64, parent: u64, name: &[u8]) -> Result<(), FsError> {
        let mut inode = self.getattr_mut(target)?;
        if inode.ftype == FTYPE_DIR {
            return Err(FsError::Invalid("cannot hard-link a directory".into()));
        }
        let key = DirKey::new(parent, name)?;
        if self.dirs.get(&key)?.is_some() {
            return Err(FsError::AlreadyExists);
        }
        let mut p = self.getattr_mut(parent)?;
        self.check_space(Change::Names)?;
        self.foresee(Ahead {
            inodes: vec![Step::Put(target), Step::Put(parent)],
            dirs: vec![Step::Put(key.clone())],
            ..Default::default()
        })?;
        let now = self.now();
        self.touch(target, &mut inode, now)?;
        self.touch_dir(parent, &mut p, now)?;
        self.dirs.insert(
            key,
            DirEnt {
                ino: target,
                typ: inode.ftype,
            },
        )?;
        inode.nlink += 1;
        self.inodes.replace(&target, inode)?;
        Ok(())
    }

    pub fn rmdir(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        self.change_op(Op::Rmdir { parent, name }).map(drop)
    }

    pub(super) fn do_rmdir(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        let key = DirKey::new(parent, name)?;
        let ent = self.dirs.get(&key)?.ok_or(FsError::NotFound)?;
        if ent.typ != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        if ent.ino == ROOT_INO {
            return Err(FsError::Invalid("cannot remove root".into()));
        }
        let (lo, hi) = DirKey::range_for(ent.ino);
        // Only "." and ".." may remain. A third entry is enough to know.
        if self.dirs.range_limit(&lo, &hi, 3)?.len() != 2 {
            return Err(FsError::NotEmpty);
        }
        let mut p = self.getattr_mut(parent)?;
        let mut victim = self.getattr_mut(ent.ino)?;
        self.check_space(Change::Rmdir)?;
        let mut ahead = Ahead {
            inodes: vec![Step::Put(ent.ino), Step::Put(parent)],
            ..Default::default()
        };
        ahead.drop_dir(ent.ino)?;
        ahead.dirs.push(Step::Remove(key.clone()));
        self.foresee(ahead)?;
        let now = self.now();
        self.touch(ent.ino, &mut victim, now)?;
        self.touch_dir(parent, &mut p, now)?;
        self.dirs.remove(&DirKey::new(ent.ino, b".")?)?;
        self.dirs.remove(&DirKey::new(ent.ino, b"..")?)?;
        self.dirs.remove(&key)?;
        // Directory nlink drops by 2 (".." of the child pointed here, plus
        // the named link); v1 keeps it simple: remove the inode directly.
        // Release quota for the directory inode.
        self.sub_usage(victim.uid, Self::blocks_for_size(victim.size));
        self.inodes.remove(&ent.ino)?;
        Ok(())
    }

    /// Decrement `nlink` of `inode`, which the caller gave its new change
    /// value with `touch`; at zero, free extents and the inode.
    fn drop_link(&mut self, ino: u64, mut inode: Inode) -> Result<(), FsError> {
        inode.nlink -= 1;
        if inode.nlink > 0 {
            self.inodes.replace(&ino, inode)?;
            return Ok(());
        }
        let uid = inode.uid;
        let blocks = Self::blocks_for_size(inode.size);
        self.remove_extents_from(ino, 0)?;
        self.inodes.remove(&ino)?;
        self.readahead.lock().unwrap().remove(ino);
        self.sub_usage(uid, blocks);
        // Their file still has its extended attributes. Loading skips them,
        // and the next change of an attribute writes it without them.
        self.xattrs.retain(|(i, _), _| *i != ino);
        Ok(())
    }

    pub fn rename(&mut self, sp: u64, sn: &[u8], dp: u64, dn: &[u8]) -> Result<(), FsError> {
        self.change_op(Op::Rename {
            from: sp,
            old: sn,
            to: dp,
            new: dn,
        })
        .map(drop)
    }

    pub(super) fn do_rename(
        &mut self,
        sp: u64,
        sn: &[u8],
        dp: u64,
        dn: &[u8],
    ) -> Result<(), FsError> {
        let skey = DirKey::new(sp, sn)?;
        let ent = self.dirs.get(&skey)?.ok_or(FsError::NotFound)?;
        let d = self.getattr(dp)?;
        if d.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        let dkey = DirKey::new(dp, dn)?;
        if skey == dkey {
            return Ok(()); // no-op
        }
        // Refuse to move a directory into its own subtree.
        if ent.typ == FTYPE_DIR {
            let mut cur = dp;
            loop {
                if cur == ent.ino {
                    return Err(FsError::Invalid("cannot move dir into itself".into()));
                }
                if cur == ROOT_INO {
                    break;
                }
                cur = self.getattr(cur)?.parent;
            }
        }
        let existing = self.dirs.get(&dkey)?;
        if let Some(e) = &existing {
            // Two names of one file: RFC 7530 (16.26) wants both to stay.
            if e.ino == ent.ino {
                return Ok(());
            }
            // A directory and something else never replace each other.
            if (e.typ == FTYPE_DIR) != (ent.typ == FTYPE_DIR) {
                return Err(FsError::AlreadyExists);
            }
        }
        // Look at every inode that changes before the first change.
        let mut from = self.getattr_mut(sp)?;
        let mut to = self.getattr_mut(dp)?;
        let mut moved = self.getattr_mut(ent.ino)?;
        let mut victim = None;
        if let Some(existing) = existing {
            victim = Some((existing.ino, self.getattr_mut(existing.ino)?));
            if existing.typ == FTYPE_DIR {
                let (lo, hi) = DirKey::range_for(existing.ino);
                if self.dirs.range_limit(&lo, &hi, 3)?.len() != 2 {
                    return Err(FsError::NotEmpty);
                }
            } else {
                self.ensure_pinned()?;
            }
        }
        self.check_space(match victim {
            Some(_) => Change::RenameOver,
            None => Change::Names,
        })?;
        // In the order of the steps below.
        let mut ahead = Ahead {
            inodes: vec![Step::Put(ent.ino), Step::Put(sp), Step::Put(dp)],
            ..Default::default()
        };
        if let Some((ino, inode)) = &victim {
            ahead.inodes.push(Step::Put(*ino));
            match inode.ftype {
                FTYPE_DIR => ahead.drop_dir(*ino)?,
                _ => ahead.drop_link(*ino, inode),
            }
        }
        ahead.inodes.push(Step::Put(ent.ino));
        ahead.dirs.push(Step::Remove(skey.clone()));
        ahead.dirs.push(Step::Put(dkey.clone()));
        if ent.typ == FTYPE_DIR {
            ahead.dirs.push(Step::Put(DirKey::new(ent.ino, b"..")?));
        }
        self.foresee(ahead)?;
        let now = self.now();
        if let Some((ino, inode)) = &mut victim {
            self.touch(*ino, inode, now)?;
        }
        self.touch(ent.ino, &mut moved, now)?;
        if sp != dp {
            self.touch_dir(sp, &mut from, now)?;
        }
        self.touch_dir(dp, &mut to, now)?;
        if let Some((ino, inode)) = victim {
            if inode.ftype == FTYPE_DIR {
                self.dirs.remove(&DirKey::new(ino, b".")?)?;
                self.dirs.remove(&DirKey::new(ino, b"..")?)?;
                // T2: release the victim dir's quota (rmdir does this;
                // rename-overwrite was leaking the block).
                self.sub_usage(inode.uid, Self::blocks_for_size(inode.size));
                self.inodes.remove(&ino)?;
            } else {
                self.drop_link(ino, inode)?;
            }
        }
        self.dirs.remove(&skey)?;
        self.dirs.insert(
            dkey,
            DirEnt {
                ino: ent.ino,
                typ: ent.typ,
            },
        )?;
        // The moved inode's parent always changes (single-parent model).
        moved.parent = dp;
        self.inodes.replace(&ent.ino, moved)?;
        if ent.typ == FTYPE_DIR {
            // Re-point ".." at the new parent.
            self.dirs.replace(
                &DirKey::new(ent.ino, b"..")?,
                DirEnt {
                    ino: dp,
                    typ: FTYPE_DIR,
                },
            )?;
        }
        Ok(())
    }

    /// `(name, inode, type)` sorted by name. Excludes "." and "..".
    pub fn readdir(&self, ino: u64) -> Result<Vec<(Vec<u8>, u64, u8)>, FsError> {
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        let (lo, hi) = DirKey::range_for(ino);
        let mut out = Vec::new();
        for (k, e) in self.dirs.range(&lo, &hi)? {
            let name = k.name_bytes();
            if name == b"." || name == b".." {
                continue;
            }
            // Hide the xattr backing file.
            if ino == ROOT_INO && name == XATTR_FILE {
                continue;
            }
            out.push((name.to_vec(), e.ino, e.typ));
        }
        Ok(out)
    }

    /// Paged readdir for C2: returns up to `limit` entries after `start_after`
    /// (exclusive). If `start_after` is None, starts from the beginning.
    /// Returns (entries, has_more).
    pub fn readdir_paged(
        &self,
        ino: u64,
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<(Vec<u8>, u64, u8)>, bool), FsError> {
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        page_of(&self.dirs, ino, start_after, limit)
    }
}

/// A page of the directory `ino` in `dirs`, see [`Fs::readdir_paged`].
pub(super) fn page_of(
    dirs: &DirTree,
    ino: u64,
    start_after: Option<&[u8]>,
    limit: usize,
) -> Result<(Vec<(Vec<u8>, u64, u8)>, bool), FsError> {
    let (mut lo, hi) = DirKey::range_for(ino);
    if let Some(name) = start_after {
        lo = DirKey::new(ino, name)?;
    }
    // Four of them may not count: `start_after`, which may also be gone by
    // now, ".", ".." and the xattr backing file.
    let raw = dirs.range_limit(&lo, &hi, limit + 4)?;
    let mut out = Vec::new();
    for (k, e) in raw {
        let name = k.name_bytes();
        if Some(name) == start_after || name == b"." || name == b".." {
            continue;
        }
        if ino == ROOT_INO && name == XATTR_FILE {
            continue;
        }
        out.push((name.to_vec(), e.ino, e.typ));
        if out.len() >= limit {
            break;
        }
    }
    // has_more: if we hit the limit, there might be more.
    // This is approximate; the caller uses cookies to page.
    let has_more = out.len() >= limit;
    Ok((out, has_more))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::{fill, give_back, test_fs, test_volume, MemDevice};
    use crate::engine::{T_DIR, T_INODE};

    #[test]
    fn dirs_and_rename() {
        let (mut fs, path) = test_fs(512);
        let d = fs.mkdir(ROOT_INO, b"sub", 0o755, 0, 0).unwrap();
        let f = fs.create(d, b"f", 0o644, 0, 0).unwrap();
        fs.write(f, 0, b"data").unwrap();
        // non-empty rmdir fails while f is still inside
        assert!(matches!(fs.rmdir(ROOT_INO, b"sub"), Err(FsError::NotEmpty)));
        fs.rename(d, b"f", ROOT_INO, b"g").unwrap();
        assert!(fs.lookup(d, b"f").unwrap().is_none());
        let (ino, _) = fs.lookup(ROOT_INO, b"g").unwrap().unwrap();
        assert_eq!(ino, f);
        assert_eq!(fs.read(f, 0, 10).unwrap(), b"data");
        // moved file's parent updated
        assert_eq!(fs.getattr(f).unwrap().parent, ROOT_INO);
        fs.unlink(ROOT_INO, b"g").unwrap();
        fs.rmdir(ROOT_INO, b"sub").unwrap();
        assert!(fs.lookup(ROOT_INO, b"sub").unwrap().is_none());
        fs.commit().unwrap();
        drop(fs);
        let fs2 = Fs::open(&path).unwrap();
        assert!(fs2.lookup(ROOT_INO, b"g").unwrap().is_none());
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn symlink_roundtrip() {
        let (mut fs, path) = test_fs(512);
        let ino = fs
            .symlink(ROOT_INO, b"link", b"/some/target", 0, 0)
            .unwrap();
        assert_eq!(fs.readlink(ino).unwrap(), b"/some/target");
        let (_, typ) = fs.lookup(ROOT_INO, b"link").unwrap().unwrap();
        assert_eq!(typ, FTYPE_SYMLINK);
        fs.commit().unwrap();
        drop(fs);
        let fs2 = Fs::open(&path).unwrap();
        assert_eq!(fs2.readlink(ino).unwrap(), b"/some/target");
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn readdir_lists_names() {
        let (mut fs, path) = test_fs(512);
        for n in [b"zz".as_slice(), b"aa", b"mm"] {
            fs.create(ROOT_INO, n, 0o644, 0, 0).unwrap();
        }
        let names: Vec<Vec<u8>> = fs
            .readdir(ROOT_INO)
            .unwrap()
            .into_iter()
            .map(|(n, _, _)| n)
            .collect();
        assert_eq!(names, vec![b"aa".to_vec(), b"mm".to_vec(), b"zz".to_vec()]);
        std::fs::remove_file(&path).unwrap();
    }

    /// A rename that RFC 7530 refuses, or that has nothing to do, changes
    /// nothing at all, before and after a commit, and on a full disk.
    #[test]
    fn a_rename_keeps_what_it_may_not_replace() {
        for volume in [false, true] {
            for committed in [false, true] {
                let mut fs = in_memory(volume, 2000);
                let a = fs.mkdir(ROOT_INO, b"a", 0o755, 0, 0).unwrap();
                let b = fs.mkdir(ROOT_INO, b"b", 0o755, 0, 0).unwrap();
                let mut n = names(&mut fs, a, b);
                for dir in [a, b] {
                    n.inos
                        .push(fs.symlink(dir, b"sym", b"target", 0, 0).unwrap());
                }
                fs.link(n.inos[3], a, b"two again").unwrap();
                if committed {
                    fs.commit().unwrap();
                }
                let free = fs.free_block_count();
                let usage = fs.quota_usage(1000);
                let before: Vec<_> = n.inos.iter().map(|&i| seen(&fs, i)).collect();
                let refused = [
                    // A directory over a file and over a symlink.
                    (a, "d", b, "over"),
                    (a, "empty", a, "f"),
                    (a, "d", b, "sym"),
                    // A file and a symlink over a directory, empty or not.
                    (a, "f", b, "empty"),
                    (a, "f", a, "empty"),
                    (b, "over", a, "d"),
                    (a, "sym", b, "empty"),
                ];
                let nothing = [(a, "two", b, "two"), (a, "two", a, "two again")];
                for full in [false, true] {
                    let taken = if full { fill(&fs, 0) } else { Vec::new() };
                    for (sp, sn, dp, dn) in refused {
                        let r = fs.rename(sp, sn.as_bytes(), dp, dn.as_bytes());
                        let eexist = matches!(r, Err(FsError::AlreadyExists));
                        assert!(eexist, "{sn} over {dn}: {r:?}");
                    }
                    for (sp, sn, dp, dn) in nothing {
                        fs.rename(sp, sn.as_bytes(), dp, dn.as_bytes()).unwrap();
                    }
                    give_back(&fs, taken);
                }
                let after: Vec<_> = n.inos.iter().map(|&i| seen(&fs, i)).collect();
                assert_eq!(after, before, "volume {volume}, committed {committed}");
                assert_eq!(fs.getattr(n.inos[3]).unwrap().nlink, 3);
                assert_eq!(fs.free_block_count(), free);
                assert_eq!(fs.quota_usage(1000), usage);
                fs.check_writable().unwrap();
                fs.check().unwrap();

                // The directory can still be used, and what may be replaced
                // still is.
                let e2 = fs.lookup(b, b"empty").unwrap().unwrap().0;
                fs.create(e2, b"in", 0o644, 0, 0).unwrap();
                fs.unlink(e2, b"in").unwrap();
                fs.rename(a, b"d", b, b"empty").unwrap();
                fs.rename(a, b"sym", b, b"over").unwrap();
                fs.commit().unwrap();
                fs.check().unwrap();
            }
        }
    }

    /// The same after the filesystem was opened again.
    #[test]
    fn a_refused_rename_leaves_nothing_behind() {
        let (mut fs, path) = test_fs(512);
        let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        fs.write(f, 0, b"data").unwrap();
        fs.link(f, ROOT_INO, b"g").unwrap();
        let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
        for reopen in [false, true] {
            if reopen {
                fs.commit().unwrap();
                drop(fs);
                fs = Fs::open(&path).unwrap();
            }
            for (from, to) in [(b"f", b"d"), (b"d", b"f")] {
                let r = fs.rename(ROOT_INO, from, ROOT_INO, to);
                assert!(matches!(r, Err(FsError::AlreadyExists)), "{r:?}");
            }
            fs.rename(ROOT_INO, b"f", ROOT_INO, b"g").unwrap();
        }
        fs.commit().unwrap();
        drop(fs);
        let fs = Fs::open(&path).unwrap();
        for (name, ino) in [(b"f", f), (b"g", f), (b"d", d)] {
            assert_eq!(fs.lookup(ROOT_INO, name).unwrap().unwrap().0, ino);
        }
        assert_eq!(fs.getattr(f).unwrap().nlink, 2);
        assert_eq!(fs.read(f, 0, 10).unwrap(), b"data");
        fs.check().unwrap();
        std::fs::remove_file(&path).unwrap();
    }

    fn in_memory(volume: bool, blocks: u64) -> Fs {
        match volume {
            true => test_volume(blocks),
            false => Fs::format_on(std::sync::Arc::new(MemDevice::default()), blocks).unwrap(),
        }
    }

    /// Two directories and what is in them:
    /// a/{f, two, empty, d/x} and b/{over, two, empty}. `two` is one file.
    struct Names {
        a: u64,
        b: u64,
        inos: Vec<u64>,
    }

    fn names(fs: &mut Fs, a: u64, b: u64) -> Names {
        let f = fs.create(a, b"f", 0o644, 1000, 0).unwrap();
        let two = fs.create(a, b"two", 0o644, 1000, 0).unwrap();
        fs.link(two, b, b"two").unwrap();
        let over = fs.create(b, b"over", 0o644, 1000, 0).unwrap();
        for ino in [f, two, over] {
            fs.write(ino, 0, &[1; 9000]).unwrap();
        }
        let d = fs.mkdir(a, b"d", 0o755, 1000, 0).unwrap();
        let x = fs.create(d, b"x", 0o644, 1000, 0).unwrap();
        let e1 = fs.mkdir(a, b"empty", 0o755, 1000, 0).unwrap();
        let e2 = fs.mkdir(b, b"empty", 0o755, 1000, 0).unwrap();
        let inos = vec![a, b, f, two, over, d, x, e1, e2];
        Names { a, b, inos }
    }

    /// The change value of an inode, and all else a client can see of it.
    fn seen(fs: &Fs, ino: u64) -> Option<(u64, String)> {
        let inode = match fs.getattr(ino) {
            Err(FsError::NotFound) => return None,
            r => r.unwrap(),
        };
        let content = match inode.ftype {
            FTYPE_DIR => {
                let (lo, hi) = DirKey::range_for(ino);
                format!("{:?}", fs.dirs.range(&lo, &hi).unwrap())
            }
            _ => format!("{:?}", fs.read(ino, 0, 1 << 20).unwrap()),
        };
        let change = inode.change;
        Some((
            change,
            format!("{:?} {content}", Inode { change: 0, ..inode }),
        ))
    }

    /// The tree below `dir` without inode numbers.
    fn shape(fs: &Fs, dir: u64) -> String {
        let up = fs.lookup(dir, b"..").unwrap().unwrap().0;
        assert_eq!(up, fs.getattr(dir).unwrap().parent);
        let mut out = String::new();
        for (name, ino, typ) in fs.readdir(dir).unwrap() {
            let i = fs.getattr(ino).unwrap();
            assert_eq!(i.ftype, typ);
            let name = String::from_utf8(name).unwrap();
            out += &format!("{name}:{}:{} ", i.nlink, i.size);
            if typ == FTYPE_DIR {
                assert_eq!(i.parent, dir);
                out += &format!("({}) ", shape(fs, ino));
            }
        }
        out
    }

    fn clear(fs: &mut Fs, dir: u64) {
        for (name, ino, typ) in fs.readdir(dir).unwrap() {
            if typ == FTYPE_DIR {
                clear(fs, ino);
                fs.rmdir(dir, &name).unwrap();
            } else {
                fs.unlink(dir, &name).unwrap();
            }
        }
    }

    type Op = fn(&mut Fs, &Names) -> Result<(), FsError>;

    /// Changes of names.
    #[rustfmt::skip]
    const OPS: [(&str, Op); 13] = [
        ("create", |fs, n| fs.create(n.a, b"new", 0o644, 0, 0).map(drop)),
        ("mkdir", |fs, n| fs.mkdir(n.a, b"new", 0o755, 0, 0).map(drop)),
        ("symlink", |fs, n| fs.symlink(n.a, b"new", b"target", 0, 0).map(drop)),
        ("link", |fs, n| fs.link(n.inos[2], n.b, b"new")),
        ("unlink", |fs, n| fs.unlink(n.a, b"f")),
        ("unlink one of two", |fs, n| fs.unlink(n.a, b"two")),
        ("rmdir", |fs, n| fs.rmdir(n.a, b"empty")),
        ("rename", |fs, n| fs.rename(n.a, b"f", n.a, b"new")),
        ("move", |fs, n| fs.rename(n.a, b"f", n.b, b"new")),
        ("move a directory", |fs, n| fs.rename(n.a, b"d", n.b, b"new")),
        ("rename over a file", |fs, n| fs.rename(n.a, b"f", n.b, b"over")),
        ("rename over one of two", |fs, n| fs.rename(n.a, b"f", n.b, b"two")),
        ("rename over a directory", |fs, n| fs.rename(n.a, b"d", n.b, b"empty")),
    ];

    /// Each operation with 0 to `most` free blocks, in trees with `files`
    /// more files.
    fn sweep_free_blocks(volume: bool, snapshot: bool, committed: bool, files: usize, most: u64) {
        let blocks = 2000 + files as u64;
        let mut fs = in_memory(volume, blocks);
        let a = fs.mkdir(ROOT_INO, b"a", 0o755, 0, 0).unwrap();
        let b = fs.mkdir(ROOT_INO, b"b", 0o755, 0, 0).unwrap();
        // The new inodes are in other tree nodes than the directories.
        for i in 0..files {
            let name = format!("file{i}");
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        }
        let mut round = 0;
        for (name, op) in OPS {
            let mut want = None;
            let mut refused = 0;
            // The first try has all the space.
            for free in std::iter::once(None).chain((0..=most).map(Some)) {
                let ctx = format!(
                    "{name}, {free:?} free, volume {volume}, snapshot {snapshot}, \
                     committed {committed}, {files} files"
                );
                round += 1;
                let n = names(&mut fs, a, b);
                let snap = snapshot.then(|| fs.snapshot_create(b"s").unwrap());
                if committed {
                    fs.commit().unwrap();
                }
                let before: Vec<_> = n.inos.iter().map(|&i| seen(&fs, i)).collect();
                let taken = free.map(|free| fill(&fs, free));
                let r = op(&mut fs, &n);
                give_back(&fs, taken.unwrap_or_default());
                fs.check_writable().unwrap();
                fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));

                for (&ino, old) in n.inos.iter().zip(&before) {
                    let (Some(old), Some(new)) = (old, seen(&fs, ino)) else {
                        continue;
                    };
                    assert!(new.0 >= old.0, "{ctx}: inode {ino}");
                    assert!(
                        new.0 != old.0 || new.1 == old.1,
                        "{ctx}: {r:?}, inode {ino} changed and nothing says so:\n{}\n{}",
                        old.1,
                        new.1
                    );
                }
                match r {
                    Ok(()) => {
                        let got = (shape(&fs, n.a), shape(&fs, n.b));
                        assert_eq!(&got, want.get_or_insert(got.clone()), "{ctx}");
                    }
                    Err(FsError::NoSpace) => {
                        refused += 1;
                        let after: Vec<_> = n.inos.iter().map(|&i| seen(&fs, i)).collect();
                        assert_eq!(after, before, "{ctx}: half done");
                    }
                    Err(e) => panic!("{ctx}: {e}"),
                }
                if let Some(s) = snap {
                    fs.snapshot_delete(s).unwrap();
                }
                clear(&mut fs, a);
                clear(&mut fs, b);
                if round % 20 == 0 {
                    while fs.snapshot_work().unwrap() {
                        fs.commit().unwrap();
                    }
                    fs.commit().unwrap();
                    fs.check().unwrap_or_else(|e| panic!("{ctx}: {e}"));
                }
            }
            assert!(want.is_some());
            // The nodes of the open txg may change in place.
            assert!(refused > 0 || !committed, "{name}: never refused");
            assert!(refused <= most, "{name}: always refused");
        }
    }

    /// When the disk is full, what a client may still have in its cache
    /// must be right: whatever changed has a new change value. And every
    /// operation changes all or nothing.
    #[test]
    fn without_space_no_change_goes_unseen() {
        for case in 0..8 {
            let (volume, snapshot, committed) = (case & 1 != 0, case & 2 != 0, case & 4 != 0);
            sweep_free_blocks(volume, snapshot, committed, 3 * T_INODE, 100);
        }
    }

    #[test]
    fn without_space_no_change_goes_unseen_in_large_trees() {
        for volume in [false, true] {
            sweep_free_blocks(volume, false, true, 40 * T_DIR * T_DIR, 120);
        }
    }

    /// Data stops early enough that names can still change, without waiting
    /// for a commit.
    #[test]
    fn a_disk_full_of_data_still_takes_names() {
        // An operation that replaces something may need more.
        let ops: Vec<_> = OPS.iter().filter(|(n, _)| !n.contains("over")).collect();
        for (volume, files) in [(false, 9), (true, 9), (false, 1960), (true, 1960)] {
            for (name, op) in &ops {
                let mut fs = in_memory(volume, 3000);
                let a = fs.mkdir(ROOT_INO, b"a", 0o755, 0, 0).unwrap();
                let b = fs.mkdir(ROOT_INO, b"b", 0o755, 0, 0).unwrap();
                for i in 0..files {
                    let name = format!("file{i}");
                    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
                }
                let n = names(&mut fs, a, b);
                let big = fs.create(ROOT_INO, b"big", 0o644, 0, 0).unwrap();
                let mut end = 0;
                for _ in 0..4 {
                    // Also what the commit gives back.
                    fs.commit().unwrap();
                    while fs.write(big, end, &[1; 4096]).is_ok() {
                        end += 4096;
                    }
                }
                op(&mut fs, &n)
                    .unwrap_or_else(|e| panic!("{name}, volume {volume}, {files} files: {e}"));
                fs.check().unwrap();
            }
        }
    }

    /// Do `op` for 0, 1, 2, ... until there is no space for it, also not
    /// after commits: what is freed comes back with the second one.
    fn until_full(fs: &mut Fs, mut op: impl FnMut(&mut Fs, u64) -> Result<(), FsError>) {
        let (mut n, mut refused) = (0, 0);
        while refused < 3 {
            match op(fs, n) {
                Ok(()) => (n, refused) = (n + 1, 0),
                Err(FsError::NoSpace) => {
                    refused += 1;
                    fs.commit().unwrap();
                }
                Err(e) => panic!("{e}"),
            }
        }
    }

    /// Remove all names in the root, or all but directories, with as many
    /// commits as it takes. Returns how many directories are left.
    fn empty_root(fs: &mut Fs, dirs_too: bool) -> u64 {
        until_full(fs, |fs, _| {
            let mut done = Err(FsError::NoSpace);
            for (name, _, typ) in fs.readdir(ROOT_INO).unwrap() {
                let r = match typ {
                    FTYPE_DIR if dirs_too => fs.rmdir(ROOT_INO, &name),
                    FTYPE_DIR => continue,
                    _ => fs.unlink(ROOT_INO, &name),
                };
                match r {
                    Err(FsError::NoSpace) => {}
                    r => done = Ok(r.unwrap()),
                }
            }
            done
        });
        fs.readdir(ROOT_INO).unwrap().len() as u64
    }

    /// Fill a disk with names in several ways, then remove them all. Returns
    /// how many directories cannot be removed.
    fn fill_with_names_and_empty(volume: bool, blocks: u64) -> u64 {
        // The names of each round have another order.
        let name = |round: u64, n: u64| {
            let order = n * [7919, 6007, 1, 4001, 3, 777][round as usize % 6] % 9973;
            format!("{order:04}-{round}").into_bytes()
        };
        let mut fs = in_memory(volume, blocks);
        let f = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
        until_full(&mut fs, |fs, n| {
            fs.mkdir(ROOT_INO, &name(0, n), 0o755, 0, 0).map(drop)
        });
        until_full(&mut fs, |fs, n| fs.link(f, ROOT_INO, &name(99, n)));
        // This leaves tree nodes that are half empty.
        let dirs = empty_root(&mut fs, false);
        until_full(&mut fs, |fs, n| {
            let (round, n) = (n / dirs, n % dirs);
            if round == 24 {
                return Err(FsError::NoSpace);
            }
            fs.rename(ROOT_INO, &name(round, n), ROOT_INO, &name(round + 1, n))
        });
        let left = empty_root(&mut fs, true);
        fs.check().unwrap();
        left
    }

    /// Whatever adds a name to a full disk leaves enough space to remove a
    /// directory. Otherwise a disk with nothing but empty directories could
    /// stay full for good.
    #[test]
    fn a_disk_full_of_names_can_be_emptied() {
        // It depends on the last few blocks, so try sizes in a row.
        for blocks in 165..185 {
            let volume = blocks % 2 != 0;
            let left = fill_with_names_and_empty(volume, blocks);
            assert_eq!(left, 0, "volume {volume}, {blocks} blocks");
        }
    }
}
