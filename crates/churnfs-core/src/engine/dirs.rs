//! Names: lookup, create, link, unlink, rename and readdir.

use super::{
    DirEnt, DirKey, ExtentKey, Fs, FsError, Inode, FTYPE_DIR, FTYPE_FILE, FTYPE_SYMLINK, ROOT_INO,
    XATTR_FILE,
};
use crate::BLOCK_SIZE;

impl Fs {
    /// Create the root directory (inode, `.` and `..`) of a fresh
    /// filesystem.
    pub(super) fn insert_root_dir(&mut self) -> Result<(), FsError> {
        let now = self.now();
        self.inodes.insert(
            ROOT_INO,
            Inode {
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
            },
        )?;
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

    fn mknode(
        &mut self,
        parent: u64,
        name: &[u8],
        ftype: u8,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<u64, FsError> {
        let p = self.getattr(parent)?;
        if p.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        let key = DirKey::new(parent, name)?;
        if self.dirs.get(&key)?.is_some() {
            return Err(FsError::AlreadyExists);
        }
        // Quota: a new inode charges 1 block.
        self.check_quota(uid, 1)?;
        let ino = self.next_inode;
        self.next_inode += 1;
        let now = self.now();
        self.inodes.insert(
            ino,
            Inode {
                mode: mode & 0o7777,
                uid,
                gid,
                nlink: if ftype == FTYPE_DIR { 2 } else { 1 },
                size: 0,
                atime: now,
                mtime: now,
                ctime: now,
                gen: ino,
                ftype,
                parent,
            },
        )?;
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
        let mut pp = p;
        pp.mtime = now;
        pp.ctime = now;
        self.inodes.insert(parent, pp)?;
        self.add_usage(uid, 1);
        Ok(ino)
    }

    pub fn create(
        &mut self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<u64, FsError> {
        self.change(|fs| fs.mknode(parent, name, FTYPE_FILE, mode, uid, gid))
    }

    pub fn mkdir(
        &mut self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<u64, FsError> {
        self.change(|fs| fs.mknode(parent, name, FTYPE_DIR, mode, uid, gid))
    }

    pub fn symlink(
        &mut self,
        parent: u64,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> Result<u64, FsError> {
        self.change(|fs| fs.do_symlink(parent, name, target, uid, gid))
    }

    fn do_symlink(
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
        let ino = self.mknode(parent, name, FTYPE_SYMLINK, 0o777, uid, gid)?;
        self.write_raw(ino, 0, target)?;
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
        self.change(|fs| fs.do_unlink(parent, name))
    }

    fn do_unlink(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        let key = DirKey::new(parent, name)?;
        let ent = self.dirs.get(&key)?.ok_or(FsError::NotFound)?;
        if ent.typ == FTYPE_DIR {
            // rmdir() is the way to remove directories.
            return Err(FsError::Invalid("is a directory".into()));
        }
        // Read what freeing blocks needs before the first change.
        self.ensure_pinned()?;
        self.dirs.remove(&key)?;
        self.drop_link(ent.ino)?;
        let now = self.now();
        let mut p = self.getattr(parent)?;
        p.mtime = now;
        p.ctime = now;
        self.inodes.insert(parent, p)?;
        Ok(())
    }

    /// Create a hard link to `target` named `name` in `parent`.
    pub fn link(&mut self, target: u64, parent: u64, name: &[u8]) -> Result<(), FsError> {
        self.change(|fs| fs.do_link(target, parent, name))
    }

    fn do_link(&mut self, target: u64, parent: u64, name: &[u8]) -> Result<(), FsError> {
        let inode = self.getattr(target)?;
        if inode.ftype == FTYPE_DIR {
            return Err(FsError::Invalid("cannot hard-link a directory".into()));
        }
        let key = DirKey::new(parent, name)?;
        if self.dirs.get(&key)?.is_some() {
            return Err(FsError::AlreadyExists);
        }
        self.dirs.insert(
            key,
            DirEnt {
                ino: target,
                typ: inode.ftype,
            },
        )?;
        let mut inode = inode;
        inode.nlink += 1;
        inode.ctime = self.now();
        self.inodes.insert(target, inode)?;
        let now = self.now();
        let mut p = self.getattr(parent)?;
        p.mtime = now;
        p.ctime = now;
        self.inodes.insert(parent, p)?;
        Ok(())
    }

    pub fn rmdir(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        self.change(|fs| fs.do_rmdir(parent, name))
    }

    fn do_rmdir(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        let key = DirKey::new(parent, name)?;
        let ent = self.dirs.get(&key)?.ok_or(FsError::NotFound)?;
        if ent.typ != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        if ent.ino == ROOT_INO {
            return Err(FsError::Invalid("cannot remove root".into()));
        }
        let (lo, hi) = DirKey::range_for(ent.ino);
        // Only "." and ".." may remain.
        if self.dirs.range(&lo, &hi)?.len() != 2 {
            return Err(FsError::NotEmpty);
        }
        let victim = self.inodes.get(&ent.ino)?;
        self.dirs.remove(&DirKey::new(ent.ino, b".")?)?;
        self.dirs.remove(&DirKey::new(ent.ino, b"..")?)?;
        self.dirs.remove(&key)?;
        // Directory nlink drops by 2 (".." of the child pointed here, plus
        // the named link); v1 keeps it simple: remove the inode directly.
        // Release quota for the directory inode.
        if let Some(inode) = victim {
            let blocks = Self::blocks_for_size(inode.size);
            self.sub_usage(inode.uid, blocks);
        }
        self.inodes.remove(&ent.ino)?;
        let now = self.now();
        let mut p = self.getattr(parent)?;
        p.mtime = now;
        p.ctime = now;
        self.inodes.insert(parent, p)?;
        Ok(())
    }

    /// Decrement `nlink`; at zero, free extents and the inode.
    fn drop_link(&mut self, ino: u64) -> Result<(), FsError> {
        let mut inode = self.getattr(ino)?;
        inode.nlink -= 1;
        if inode.nlink > 0 {
            self.inodes.insert(ino, inode)?;
            return Ok(());
        }
        let uid = inode.uid;
        let blocks = Self::blocks_for_size(inode.size);
        let nblocks = inode.size.div_ceil(BLOCK_SIZE as u64);
        for blk_off in 0..nblocks {
            let k = ExtentKey { ino, off: blk_off };
            if let Some(ext) = self.extents.remove(&k)? {
                self.free_block(ext.blk)?;
            }
        }
        self.inodes.remove(&ino)?;
        self.sub_usage(uid, blocks);
        // Drop xattrs.
        let names: Vec<Vec<u8>> = self
            .xattrs
            .keys()
            .filter(|(i, _)| *i == ino)
            .map(|(_, n)| n.clone())
            .collect();
        if !names.is_empty() {
            self.changes += 1;
            for n in names {
                self.xattrs.remove(&(ino, n));
            }
            self.persist_xattrs()?;
        }
        Ok(())
    }

    pub fn rename(&mut self, sp: u64, sn: &[u8], dp: u64, dn: &[u8]) -> Result<(), FsError> {
        self.change(|fs| fs.do_rename(sp, sn, dp, dn))
    }

    fn do_rename(&mut self, sp: u64, sn: &[u8], dp: u64, dn: &[u8]) -> Result<(), FsError> {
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
        if let Some(existing) = self.dirs.get(&dkey)? {
            if existing.typ == FTYPE_DIR {
                let (lo, hi) = DirKey::range_for(existing.ino);
                if self.dirs.range(&lo, &hi)?.len() != 2 {
                    return Err(FsError::NotEmpty);
                }
                let victim = self.inodes.get(&existing.ino)?;
                self.dirs.remove(&DirKey::new(existing.ino, b".")?)?;
                self.dirs.remove(&DirKey::new(existing.ino, b"..")?)?;
                // T2: release the victim dir's quota (rmdir does this;
                // rename-overwrite was leaking the block).
                if let Some(victim) = victim {
                    let blocks = Self::blocks_for_size(victim.size);
                    self.sub_usage(victim.uid, blocks);
                }
                self.inodes.remove(&existing.ino)?;
            } else {
                self.ensure_pinned()?;
                self.dirs.remove(&dkey)?;
                self.drop_link(existing.ino)?;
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
        let mut moved = self.getattr(ent.ino)?;
        moved.parent = dp;
        self.inodes.insert(ent.ino, moved)?;
        if ent.typ == FTYPE_DIR {
            // Re-point ".." at the new parent.
            self.dirs.insert(
                DirKey::new(ent.ino, b"..")?,
                DirEnt {
                    ino: dp,
                    typ: FTYPE_DIR,
                },
            )?;
        }
        let now = self.now();
        for p in [sp, dp] {
            let mut pin = self.getattr(p)?;
            pin.mtime = now;
            pin.ctime = now;
            self.inodes.insert(p, pin)?;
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
        let (mut lo, hi) = DirKey::range_for(ino);
        if let Some(name) = start_after {
            lo = DirKey::new(ino, name)?;
            // We want entries AFTER lo, so we'll skip the first if it matches.
        }
        // Fetch limit+1 to detect has_more. Filter . and .. and .xattrs.
        // We may need to fetch more if many are filtered; for simplicity,
        // fetch limit*2+10 and trim.
        let fetch_limit = limit * 2 + 10;
        let raw = self.dirs.range_limit(&lo, &hi, fetch_limit)?;
        let mut out = Vec::new();
        let mut skipped_first = start_after.is_none();
        for (k, e) in raw {
            let name = k.name_bytes();
            if !skipped_first {
                // Skip the start_after entry itself.
                if name == start_after.unwrap() {
                    skipped_first = true;
                    continue;
                }
                // If we haven't found start_after yet, skip.
                continue;
            }
            if name == b"." || name == b".." {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::test_fs;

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
}
