//! Names: lookup, create, link, unlink, rename and readdir.
//!
//! A directory is sorted by the hash of its names, not by the names. Where a
//! name is follows from the key of the volume, the inode of the directory,
//! the name, and which other names with this hash were there when it came:
//! nothing else, and no counter. So a replay of the same changes finds the
//! same place for each name. An entry never moves while it is there.
//!
//! `.` and `..` are not stored: [`Inode::parent`] says what they are.

use super::{
    check_new_size, Ahead, Change, DirEnt, DirKey, DirRecord, DirTree, ExtentKey, Fs, FsError,
    Inode, Op, SetAttrs, FTYPE_DIR, FTYPE_SYMLINK, ROOT_INO, T_DIR, XATTR_FILE,
};
use crate::btree::Step;
use crate::siphash::name_hash;
use crate::store::BlockCodec;
use crate::BLOCK_SIZE;

/// Bytes of a name in its first record, and where they begin.
const FIRST: usize = DirRecord::SIZE - NAME_AT;
const NAME_AT: usize = 10;

/// The most records of a name.
const MAX_PARTS: usize = parts_of(255) as usize;

// What is left of a node that was split takes the other records of a name
// without another split. `Change::Names` counts on it.
const _: () = assert!(MAX_PARTS < T_DIR - 1);

/// How many records a name of `len` bytes needs.
const fn parts_of(len: usize) -> u8 {
    1 + len.saturating_sub(FIRST).div_ceil(DirRecord::SIZE) as u8
}

/// An entry as a listing gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    /// The listing goes on behind this. Above 2 and below 2^63, and the same
    /// as long as the entry is there ([`DirKey::slot`]).
    pub cookie: u64,
    pub name: Vec<u8>,
    pub ino: u64,
    pub typ: u8,
}

/// Where a name is in the tree, or where it would go.
pub(super) struct Place {
    dir: u64,
    /// None: it is not there, and 256 others with its hash are.
    slot: Option<u64>,
    parts: u8,
    ent: Option<DirEnt>,
}

impl Place {
    pub(super) fn key(&self, part: u8) -> DirKey {
        DirKey {
            dir: self.dir,
            slot: self.slot.expect("a change looks for room first"),
            part,
        }
    }

    /// There is room for the name. As with any other lack of space, nothing
    /// was changed if not.
    fn check_room(&self) -> Result<(), FsError> {
        self.slot.map(drop).ok_or(FsError::NoSpace)
    }

    fn put_step(&self) -> Step<DirKey, DirRecord> {
        Step::PutRange(self.key(0), self.key(self.parts - 1))
    }

    fn drop_step(&self) -> Step<DirKey, DirRecord> {
        match self.parts {
            1 => Step::Remove(self.key(0)),
            n => Step::RemoveRange(self.key(0), self.key(n - 1)),
        }
    }
}

/// Look for `name` in `dir`. `.` and `..` are no names here.
pub(super) fn place(
    dirs: &DirTree,
    key: &[u8; 16],
    dir: u64,
    name: &[u8],
) -> Result<Place, FsError> {
    let wrong = name.is_empty() || name.len() > 255 || name.contains(&b'/') || name.contains(&0);
    if wrong || matches!(name, b"." | b"..") {
        return Err(FsError::BadName);
    }
    let first = name_hash(key, dir, name) << 8;
    let at = |slot, part| DirKey { dir, slot, part };
    let group = dirs.range(&at(first, 0), &at(first | 255, u8::MAX))?;
    let group = whole_names(&group)?;
    let place = |slot, ent| Place {
        dir,
        slot,
        parts: parts_of(name.len()),
        ent,
    };
    if let Some(e) = group.iter().find(|e| e.name == name) {
        let (ino, typ) = (e.ino, e.typ);
        return Ok(place(Some(e.cookie), Some(DirEnt { ino, typ })));
    }
    // The lowest number that no other has. They are sorted.
    let taken = group
        .iter()
        .zip(first..)
        .take_while(|(e, n)| e.cookie == *n);
    let n = taken.count() as u64;
    Ok(place((n < 256).then_some(first | n), None))
}

/// What `name` is in the directory `ino` with this `inode`.
pub(super) fn look_in(
    dirs: &DirTree,
    key: &[u8; 16],
    ino: u64,
    inode: &Inode,
    name: &[u8],
) -> Result<Option<(u64, u8)>, FsError> {
    if inode.ftype != FTYPE_DIR {
        return Err(FsError::NotDir);
    }
    match name {
        b"." => Ok(Some((ino, FTYPE_DIR))),
        b".." => Ok(Some((inode.parent, FTYPE_DIR))),
        _ => Ok(place(dirs, key, ino, name)?.ent.map(|e| (e.ino, e.typ))),
    }
}

/// The records of a name.
fn records_of(name: &[u8], ent: DirEnt) -> impl Iterator<Item = DirRecord> + '_ {
    let (head, rest) = name.split_at(name.len().min(FIRST));
    let mut first = [0; DirRecord::SIZE];
    first[..8].copy_from_slice(&ent.ino.to_le_bytes());
    first[8] = ent.typ;
    first[9] = name.len() as u8;
    first[NAME_AT..NAME_AT + head.len()].copy_from_slice(head);
    let rest = rest.chunks(DirRecord::SIZE).map(|part| {
        let mut r = [0; DirRecord::SIZE];
        r[..part.len()].copy_from_slice(part);
        DirRecord(r)
    });
    std::iter::once(DirRecord(first)).chain(rest)
}

/// The entry with these records, which are all that the tree has of it.
pub(super) fn whole_name(records: &[(DirKey, DirRecord)]) -> Result<Listed, FsError> {
    let (key, first) = &records[0];
    let len = first.0[9] as usize;
    let parts = records.iter().map(|(k, _)| k.part);
    if len == 0 || !parts.eq(0..parts_of(len)) {
        let (dir, slot) = (key.dir, key.slot);
        return Err(FsError::Corrupt(format!(
            "directory {dir}: the name at {slot:#x} is not whole"
        )));
    }
    let rest = records[1..].iter().flat_map(|(_, r)| r.0);
    let name = first.0[NAME_AT..].iter().copied().chain(rest);
    Ok(Listed {
        cookie: key.slot,
        name: name.take(len).collect(),
        ino: u64::from_le_bytes(first.0[..8].try_into().expect("8 bytes")),
        typ: first.0[8],
    })
}

/// The entries with these records of one directory.
fn whole_names(records: &[(DirKey, DirRecord)]) -> Result<Vec<Listed>, FsError> {
    let names = records.chunk_by(|(a, _), (b, _)| a.slot == b.slot);
    names.map(whole_name).collect()
}

/// Is it the file behind the extended attributes, which nobody sees?
fn is_hidden(dir: u64, e: &Listed) -> bool {
    dir == ROOT_INO && e.name == XATTR_FILE
}

/// All entries of `dir`, see [`Fs::readdir`].
pub(super) fn names_of(dirs: &DirTree, dir: u64) -> Result<Vec<(Vec<u8>, u64, u8)>, FsError> {
    let (lo, hi) = behind(dir, 0);
    let names = whole_names(&dirs.range(&lo, &hi)?)?.into_iter();
    let names = names.filter(|e| !is_hidden(dir, e));
    let mut names: Vec<_> = names.map(|e| (e.name, e.ino, e.typ)).collect();
    names.sort_unstable();
    Ok(names)
}

/// The keys of all entries of `dir` with a cookie above `after`.
fn behind(dir: u64, after: u64) -> (DirKey, DirKey) {
    // No record has this part.
    let part = u8::MAX;
    let at = |slot| DirKey { dir, slot, part };
    (at(after), at(u64::MAX))
}

/// A page of the directory `dir` in `dirs`, see [`Fs::readdir_paged`].
pub(super) fn page_of(
    dirs: &DirTree,
    dir: u64,
    after: u64,
    limit: usize,
) -> Result<(Vec<Listed>, bool), FsError> {
    let (lo, hi) = behind(dir, after);
    // Enough for one name that is hidden, one that is seen however long it
    // is, and the beginning of the next one.
    let want = limit.saturating_add(MAX_PARTS + 1);
    let mut records = dirs.range_limit(&lo, &hi, want)?;
    let mut more = records.len() == want;
    if more {
        // Of the last name there may be more than this.
        let last = records[want - 1].0.slot;
        records.truncate(records.partition_point(|(k, _)| k.slot < last));
    }
    let mut page = whole_names(&records)?;
    page.retain(|e| !is_hidden(dir, e));
    more |= page.len() > limit;
    page.truncate(limit);
    Ok((page, more))
}

impl Fs {
    /// Create the root directory of a fresh filesystem.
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
        Ok(())
    }

    pub(super) fn place(&self, dir: u64, name: &[u8]) -> Result<Place, FsError> {
        place(&self.dirs, &self.sb.name_key, dir, name)
    }

    /// Add a name that is not there.
    pub(super) fn put_name(&mut self, p: &Place, name: &[u8], ent: DirEnt) -> Result<(), FsError> {
        for (part, record) in (0..).zip(records_of(name, ent)) {
            self.dirs.insert(p.key(part), record)?;
        }
        Ok(())
    }

    pub(super) fn drop_name(&mut self, p: &Place) -> Result<(), FsError> {
        match p.parts {
            1 => drop(self.dirs.remove(&p.key(0))?),
            n => drop(self.dirs.remove_range(&p.key(0), &p.key(n - 1), |_| ())?),
        }
        Ok(())
    }

    /// Has the directory no entry, not even the hidden one?
    fn is_empty_dir(&self, ino: u64) -> Result<bool, FsError> {
        let (lo, hi) = behind(ino, 0);
        Ok(self.dirs.range_limit(&lo, &hi, 1)?.is_empty())
    }

    /// The inode and the type of `name`; also of `.` and `..`.
    pub fn lookup(&self, parent: u64, name: &[u8]) -> Result<Option<(u64, u8)>, FsError> {
        let p = self.getattr(parent)?;
        look_in(&self.dirs, &self.sb.name_key, parent, &p, name)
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
        let place = self.place(parent, name)?;
        if place.ent.is_some() {
            return Err(FsError::AlreadyExists);
        }
        place.check_room()?;
        let size = attrs.size.unwrap_or(0);
        check_new_size(0, size)?;
        // Quota: a new inode charges 1 block, and its size like any other.
        let blocks = Self::blocks_for_size(size);
        self.check_quota(uid, blocks)?;
        self.check_space(Change::Names)?;
        let ino = self.next_inode_number()?;
        self.foresee(Ahead {
            inodes: vec![Step::Put(parent), Step::Put(ino)],
            dirs: vec![place.put_step()],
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
        self.put_name(&place, name, DirEnt { ino, typ: ftype })?;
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
        let place = self.place(parent, name)?;
        if place.ent.is_some() {
            return Err(FsError::AlreadyExists);
        }
        place.check_room()?;
        self.check_quota(uid, Self::blocks_for_size(target.len() as u64))?;
        // The same goes for the space.
        let blocks = target.len().div_ceil(BLOCK_SIZE) as u64;
        self.check_space(Change::Symlink(blocks))?;
        let ino = self.next_inode_number()?;
        let block = |off| ExtentKey { ino, off };
        self.ensure_pinned()?;
        self.foresee(Ahead {
            inodes: vec![Step::Put(parent), Step::Put(ino)],
            dirs: vec![place.put_step()],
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
        let place = self.place(parent, name)?;
        let ent = place.ent.ok_or(FsError::NotFound)?;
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
            dirs: vec![place.drop_step()],
            ..Default::default()
        };
        ahead.drop_link(ent.ino, &inode);
        self.foresee(ahead)?;
        let now = self.now();
        self.touch(ent.ino, &mut inode, now)?;
        self.touch_dir(parent, &mut p, now)?;
        self.drop_name(&place)?;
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
        let place = self.place(parent, name)?;
        if place.ent.is_some() {
            return Err(FsError::AlreadyExists);
        }
        place.check_room()?;
        let mut p = self.getattr_mut(parent)?;
        self.check_space(Change::Names)?;
        self.foresee(Ahead {
            inodes: vec![Step::Put(target), Step::Put(parent)],
            dirs: vec![place.put_step()],
            ..Default::default()
        })?;
        let now = self.now();
        self.touch(target, &mut inode, now)?;
        self.touch_dir(parent, &mut p, now)?;
        let (ino, typ) = (target, inode.ftype);
        self.put_name(&place, name, DirEnt { ino, typ })?;
        inode.nlink += 1;
        self.inodes.replace(&target, inode)?;
        Ok(())
    }

    pub fn rmdir(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        self.change_op(Op::Rmdir { parent, name }).map(drop)
    }

    pub(super) fn do_rmdir(&mut self, parent: u64, name: &[u8]) -> Result<(), FsError> {
        let place = self.place(parent, name)?;
        let ent = place.ent.ok_or(FsError::NotFound)?;
        if ent.typ != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        if ent.ino == ROOT_INO {
            return Err(FsError::Invalid("cannot remove root".into()));
        }
        if !self.is_empty_dir(ent.ino)? {
            return Err(FsError::NotEmpty);
        }
        let mut p = self.getattr_mut(parent)?;
        let mut victim = self.getattr_mut(ent.ino)?;
        self.check_space(Change::Rmdir)?;
        let mut ahead = Ahead {
            inodes: vec![Step::Put(ent.ino), Step::Put(parent)],
            dirs: vec![place.drop_step()],
            ..Default::default()
        };
        ahead.drop_dir(ent.ino);
        self.foresee(ahead)?;
        let now = self.now();
        self.touch(ent.ino, &mut victim, now)?;
        self.touch_dir(parent, &mut p, now)?;
        self.drop_name(&place)?;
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
        let source = self.place(sp, sn)?;
        let ent = source.ent.ok_or(FsError::NotFound)?;
        let d = self.getattr(dp)?;
        if d.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        // While the source is still there: its number is not free yet.
        let target = self.place(dp, dn)?;
        if (sp, sn) == (dp, dn) {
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
        let existing = target.ent;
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
        target.check_room()?;
        // Look at every inode that changes before the first change.
        let mut from = self.getattr_mut(sp)?;
        let mut to = self.getattr_mut(dp)?;
        let mut moved = self.getattr_mut(ent.ino)?;
        let mut victim = None;
        if let Some(existing) = existing {
            victim = Some((existing.ino, self.getattr_mut(existing.ino)?));
            if existing.typ == FTYPE_DIR {
                if !self.is_empty_dir(existing.ino)? {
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
                FTYPE_DIR => ahead.drop_dir(*ino),
                _ => ahead.drop_link(*ino, inode),
            }
        }
        ahead.inodes.push(Step::Put(ent.ino));
        ahead.dirs.push(source.drop_step());
        ahead.dirs.push(match existing {
            Some(_) => Step::Put(target.key(0)),
            None => target.put_step(),
        });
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
                // T2: release the victim dir's quota (rmdir does this;
                // rename-overwrite was leaking the block).
                self.sub_usage(inode.uid, Self::blocks_for_size(inode.size));
                self.inodes.remove(&ino)?;
            } else {
                self.drop_link(ino, inode)?;
            }
        }
        self.drop_name(&source)?;
        if existing.is_some() {
            // The name stays where it is and leads to another inode.
            let first = records_of(dn, ent).next().expect("a name has records");
            self.dirs.replace(&target.key(0), first)?;
        } else {
            self.put_name(&target, dn, ent)?;
        }
        // The moved inode's parent always changes (single-parent model).
        moved.parent = dp;
        self.inodes.replace(&ent.ino, moved)?;
        Ok(())
    }

    /// `(name, inode, type)` sorted by name. Excludes "." and "..".
    pub fn readdir(&self, ino: u64) -> Result<Vec<(Vec<u8>, u64, u8)>, FsError> {
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        names_of(&self.dirs, ino)
    }

    /// Up to `limit` (not 0) entries with a cookie above `after`, by cookie;
    /// 0 starts at the beginning. An entry that is there from the first page to
    /// the last comes exactly once, whatever happens to others meanwhile. Also
    /// whether there may be more: then there is at least one here.
    pub fn readdir_paged(
        &self,
        ino: u64,
        after: u64,
        limit: usize,
    ) -> Result<(Vec<Listed>, bool), FsError> {
        let inode = self.getattr(ino)?;
        if inode.ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        page_of(&self.dirs, ino, after, limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::{fill, give_back, test_fs, test_volume, with_key, MemDevice};
    use crate::engine::{FTYPE_FILE, T_INODE};
    use crate::siphash::Hashes;
    use std::sync::Arc;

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

    /// The name number `n` with `len` bytes, of any value but `/` and 0.
    fn long_name(n: u64, len: usize) -> Vec<u8> {
        let mut name = n.to_string().into_bytes();
        while name.len() < len {
            let b = (name.len() as u64 * 37 + n) as u8;
            name.push(if b == 0 || b == b'/' { 1 } else { b });
        }
        name
    }

    #[test]
    fn names_of_every_length() {
        // Around the ends of the records, and bytes that are no UTF-8.
        let lens = [1, 2, 44, 45, 46, 99, 100, 101, 155, 156, 210, 211, 254, 255];
        for (len, parts) in lens.iter().zip([1, 1, 1, 1, 2, 2, 2, 3, 3, 4, 4, 5, 5, 5]) {
            assert_eq!(parts_of(*len), parts, "{len} bytes");
        }
        let (mut fs, path) = test_fs(4096);
        let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
        let find = |fs: &Fs, name: &[u8]| fs.lookup(d, name).unwrap().map(|e| e.0);
        let mut inos = Vec::new();
        for (i, &len) in lens.iter().enumerate() {
            let name = long_name(i as u64 % 10, len);
            let mut other = name.clone();
            *other.last_mut().unwrap() = 0xff;
            let ino = fs.create(d, &name, 0o644, 0, 0).unwrap();
            let next = fs.create(d, &other, 0o644, 0, 0);
            let again = fs.create(d, &name, 0o644, 0, 0);
            assert!(matches!(again, Err(FsError::AlreadyExists)));
            assert_eq!(find(&fs, &name), Some(ino));
            // Names of one length differ in the last byte only.
            fs.unlink(d, &other).unwrap();
            next.unwrap();
            assert_eq!((find(&fs, &name), find(&fs, &other)), (Some(ino), None));
            inos.push((name, ino));
        }
        for (i, j) in (0..lens.len()).flat_map(|i| (0..lens.len()).map(move |j| (i, j))) {
            let (from, ino) = inos[i].clone();
            let to = [&b"to"[..], &long_name(3, lens[j])].concat();
            let to = &to[..lens[j].max(3).min(255)];
            fs.rename(d, &from, d, to).unwrap();
            assert_eq!((find(&fs, &from), find(&fs, to)), (None, Some(ino)));
            fs.rename(d, to, d, &from).unwrap();
            // Over one that is there: it stays where it is.
            let old = fs.create(d, to, 0o644, 0, 0).unwrap();
            let at = |fs: &Fs| fs.place(d, to).unwrap().slot;
            let before = at(&fs);
            fs.rename(d, &from, d, to).unwrap();
            assert_eq!((at(&fs), find(&fs, to)), (before, Some(ino)));
            assert!(matches!(fs.getattr(old), Err(FsError::NotFound)));
            fs.rename(d, to, d, &from).unwrap();
        }
        fs.check().unwrap();
        fs.commit().unwrap();
        drop(fs);
        let mut fs = Fs::open(&path).unwrap();
        fs.check().unwrap();
        let mut all: Vec<_> = inos
            .iter()
            .map(|(n, i)| (n.clone(), *i, FTYPE_FILE))
            .collect();
        all.sort();
        assert_eq!(fs.readdir(d).unwrap(), all);
        let records: usize = lens.iter().map(|&len| parts_of(len) as usize).sum();
        assert_eq!(fs.dirs.len(), records + 1);
        for (name, ino) in &inos {
            assert_eq!(find(&fs, name), Some(*ino));
            fs.unlink(d, name).unwrap();
        }
        fs.rmdir(ROOT_INO, b"d").unwrap();
        assert!(fs.dirs.is_empty());
        for bad in [&b""[..], b"a/b", b"a\0b", &[b'x'; 256]] {
            assert!(matches!(fs.lookup(ROOT_INO, bad), Err(FsError::BadName)));
            let made = fs.create(ROOT_INO, bad, 0o644, 0, 0);
            assert!(matches!(made, Err(FsError::BadName)));
        }
        fs.check().unwrap();
        std::fs::remove_file(&path).unwrap();
    }

    fn slots(fs: &Fs, dir: u64) -> std::collections::BTreeMap<Vec<u8>, u64> {
        let (all, _) = fs.readdir_paged(dir, 0, usize::MAX).unwrap();
        all.into_iter().map(|e| (e.name, e.cookie)).collect()
    }

    #[test]
    fn names_with_one_hash() {
        let _one = Hashes::only(Some(1));
        let (mut fs, path) = test_fs(4096);
        let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
        let name = |n: u64| long_name(n, n as usize * 7 % 255);
        let mut inos = std::collections::HashMap::new();
        for n in 0..40 {
            inos.insert(n, fs.create(d, &name(n), 0o644, 0, 0).unwrap());
            assert_eq!(slots(&fs, d)[&name(n)], 256 + n);
        }
        let before = slots(&fs, d);
        for n in [3, 17, 4, 39] {
            fs.unlink(d, &name(n)).unwrap();
            inos.remove(&n);
        }
        // The lowest number that is free, whatever was removed first.
        for (n, slot) in [(50, 3), (51, 4), (52, 17), (53, 39), (54, 40)] {
            inos.insert(n, fs.create(d, &name(n), 0o644, 0, 0).unwrap());
            assert_eq!(slots(&fs, d)[&name(n)], 256 + slot);
        }
        // Its own number is not free before it is gone.
        fs.rename(d, &name(0), d, &name(60)).unwrap();
        let ino = inos.remove(&0).unwrap();
        inos.insert(60, ino);
        assert_eq!(slots(&fs, d)[&name(60)], 256 + 41);
        fs.check().unwrap();
        fs.commit().unwrap();
        drop(fs);
        let fs = Fs::open(&path).unwrap();
        fs.check().unwrap();
        let after = slots(&fs, d);
        assert_eq!(after.len(), inos.len());
        for (n, ino) in inos {
            assert_eq!(fs.lookup(d, &name(n)).unwrap().unwrap().0, ino);
            if (1..40).contains(&n) {
                assert_eq!(after[&name(n)], before[&name(n)], "it has moved");
            }
        }
        assert!(fs.lookup(d, &name(3)).unwrap().is_none());
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn a_full_group_refuses_one_more() {
        let _one = Hashes::only(Some(1));
        let mut fs = test_volume(1 << 20);
        let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
        let name = |n: u64| long_name(n, 255);
        for n in 0..256 {
            fs.create(d, &name(n), 0o644, 0, 0).unwrap();
        }
        let other = fs.create(ROOT_INO, b"other", 0o644, 0, 0).unwrap();
        let before = (fs.change_count(), fs.roots(), fs.change_counter());
        let new = name(999);
        for refused in [
            fs.create(d, &new, 0o644, 0, 0).map(drop),
            fs.mkdir(d, &new, 0o755, 0, 0).map(drop),
            fs.symlink(d, &new, b"to", 0, 0).map(drop),
            fs.link(other, d, &new),
            fs.rename(ROOT_INO, b"other", d, &new),
            fs.rename(d, &name(7), d, &new),
        ] {
            assert!(matches!(refused, Err(FsError::NoSpace)), "{refused:?}");
        }
        let after = (fs.change_count(), fs.roots(), fs.change_counter());
        assert!(after == before, "something was changed");
        fs.check_writable().unwrap();
        // A name that is there can still be replaced, and room is room.
        fs.rename(ROOT_INO, b"other", d, &name(8)).unwrap();
        fs.unlink(d, &name(200)).unwrap();
        fs.create(d, &new, 0o644, 0, 0).unwrap();
        assert_eq!(slots(&fs, d)[&new], 256 + 200);
        fs.check().unwrap();
        for (name, ..) in fs.readdir(d).unwrap() {
            fs.unlink(d, &name).unwrap();
        }
        fs.rmdir(ROOT_INO, b"d").unwrap();
        fs.check().unwrap();
    }

    /// An entry that is there from the first page to the last comes once, also
    /// with an owner that opens the filesystem in between. Nobody else has to.
    #[test]
    fn a_listing_sees_what_stays() {
        for seed in 0..60u64 {
            let _few = Hashes::only([None, Some(1), Some(3)][seed as usize % 3]);
            let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let mut rnd = move |n: u64| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x >> 8) % n
            };
            let dev = Arc::new(MemDevice::default());
            let mut fs = with_key(Fs::format_on(dev.clone(), 1 << 14).unwrap(), seed as u8 + 1);
            // The root, where one file is hidden, and another directory.
            let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
            fs.setxattr(d, b"user.a", b"v").unwrap();
            let dir = [ROOT_INO, d][seed as usize / 3 % 2];
            let name = |n: u64| long_name(n, [3, 45, 46, 120, 255][n as usize % 5]);
            for n in 0..60 {
                fs.create(dir, &name(n), 0o644, 0, 0).unwrap();
            }
            let snap = fs.snapshot_create(b"s").unwrap();
            let frozen = slots(&fs, dir);
            let mut stays = slots(&fs, dir);
            let (mut seen, mut old) = (Vec::<Listed>::new(), Vec::<Listed>::new());
            let (mut more, mut more_old) = (true, true);
            while more || more_old {
                let limit = 1 + rnd(9) as usize;
                let behind = |list: &[Listed]| list.last().map_or(0, |e| e.cookie);
                if more {
                    let page = fs.readdir_paged(dir, behind(&seen), limit).unwrap();
                    assert!(page.0.len() <= limit && (!page.1 || !page.0.is_empty()));
                    more = page.1;
                    seen.extend(page.0);
                }
                if more_old {
                    let page = fs.snapshot_readdir_paged(snap, dir, behind(&old), limit);
                    let page = page.unwrap();
                    more_old = page.1;
                    old.extend(page.0);
                }
                for _ in 0..rnd(6) {
                    let (a, b) = (name(rnd(90)), name(rnd(90)));
                    match rnd(3) {
                        0 => drop(fs.create(dir, &a, 0o644, 0, 0)),
                        1 if fs.unlink(dir, &a).is_ok() => drop(stays.remove(&a)),
                        2 if a != b && fs.rename(dir, &a, dir, &b).is_ok() => {
                            stays.remove(&a);
                            if let Some(slot) = stays.get(&b) {
                                assert_eq!(slots(&fs, dir)[&b], *slot);
                            }
                        }
                        _ => {}
                    }
                }
                if rnd(3) == 0 {
                    fs.commit().unwrap();
                    fs = Fs::open_on(dev.clone()).unwrap();
                }
            }
            for list in [&seen, &old] {
                assert!(list.windows(2).all(|w| w[0].cookie < w[1].cookie));
                let allowed = 3..i64::MAX as u64;
                assert!(list.iter().all(|e| allowed.contains(&e.cookie)));
                assert!(list.iter().all(|e| e.name != XATTR_FILE));
            }
            let seen: std::collections::BTreeMap<_, _> =
                seen.into_iter().map(|e| (e.name, e.cookie)).collect();
            assert!(stays.len() > 3 && stays.len() < frozen.len());
            for (name, slot) in &stays {
                assert_eq!(seen.get(name), Some(slot), "seed {seed}");
            }
            let old: std::collections::BTreeMap<_, _> =
                old.into_iter().map(|e| (e.name, e.cookie)).collect();
            assert_eq!(old, frozen, "the snapshot, seed {seed}");
            fs.check().unwrap();
        }
    }

    /// Whichever superblock counts after a crash, names are found.
    #[test]
    fn both_slots_have_the_key() {
        let (mut fs, path) = test_fs(1024);
        let (other, path_2) = test_fs(1024);
        let key = fs.sb.name_key;
        assert!(key != [0; 16] && key != other.sb.name_key);
        for slot in [0, 1, 0, 1] {
            let name = fs.generation().to_string();
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
            fs.commit().unwrap();
            let sb = crate::superblock::read_slot(&*fs.dev, slot).unwrap();
            assert!(sb.name_key == key);
        }
        drop((fs, other));
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_file(&path_2).unwrap();
    }

    #[test]
    fn dots_are_not_stored() {
        let (mut fs, path) = test_fs(1024);
        let a = fs.mkdir(ROOT_INO, b"a", 0o755, 0, 0).unwrap();
        let b = fs.mkdir(ROOT_INO, b"b", 0o755, 0, 0).unwrap();
        let d = fs.mkdir(a, b"d", 0o755, 0, 0).unwrap();
        let f = fs.create(a, b"f", 0o644, 0, 0).unwrap();
        assert_eq!(fs.dirs.len(), 4);
        let snap = fs.snapshot_create(b"s").unwrap();
        fs.rename(a, b"d", b, b"e").unwrap();
        for reopen in [false, true] {
            if reopen {
                fs.commit().unwrap();
                drop(fs);
                fs = Fs::open(&path).unwrap();
            }
            for (dir, up, before) in [(ROOT_INO, ROOT_INO, ROOT_INO), (d, b, a)] {
                let is = |ino| Some((ino, FTYPE_DIR));
                assert_eq!(fs.lookup(dir, b".").unwrap(), is(dir));
                assert_eq!(fs.lookup(dir, b"..").unwrap(), is(up));
                let old = |name| fs.snapshot_lookup(snap, dir, name).unwrap();
                assert_eq!((old(b"."), old(b"..")), (is(dir), is(before)));
            }
            assert!(matches!(fs.lookup(f, b".."), Err(FsError::NotDir)));
            assert!(matches!(
                fs.snapshot_lookup(snap, f, b"x"),
                Err(FsError::NotDir)
            ));
            for dot in [&b"."[..], b".."] {
                for refused in [
                    fs.create(a, dot, 0o644, 0, 0).map(drop),
                    fs.mkdir(a, dot, 0o755, 0, 0).map(drop),
                    fs.symlink(a, dot, b"to", 0, 0).map(drop),
                    fs.link(f, a, dot),
                    fs.unlink(a, dot),
                    fs.rmdir(a, dot),
                    fs.rename(a, dot, a, b"x"),
                    fs.rename(a, b"f", a, dot),
                ] {
                    assert!(matches!(refused, Err(FsError::BadName)), "{refused:?}");
                }
            }
        }
        fs.check().unwrap();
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
            false => {
                let dev = Arc::new(MemDevice::default());
                with_key(Fs::format_on(dev, blocks).unwrap(), 1)
            }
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
                format!("{:?}", fs.readdir_paged(ino, 0, usize::MAX).unwrap())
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
        let large = files > T_INODE * 10;
        let mut fs = in_memory(volume, blocks);
        let a = fs.mkdir(ROOT_INO, b"a", 0o755, 0, 0).unwrap();
        let b = fs.mkdir(ROOT_INO, b"b", 0o755, 0, 0).unwrap();
        // The new inodes are in other tree nodes than the directories.
        for i in 0..files {
            let name = format!("file{i}");
            fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
        }
        assert!(!large || fs.dirs.height().unwrap() == 3);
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
        // The last four with names that collide.
        for case in 0..12 {
            let (volume, snapshot, committed) = (case & 1 != 0, case & 2 != 0, case & 4 != 0);
            let _few = Hashes::only((case & 8 != 0).then_some(2));
            sweep_free_blocks(volume, snapshot, committed, 3 * T_INODE, 100);
        }
    }

    #[test]
    fn without_space_no_change_goes_unseen_in_large_trees() {
        for volume in [false, true] {
            sweep_free_blocks(volume, false, true, 4 * T_DIR * T_DIR, 120);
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
