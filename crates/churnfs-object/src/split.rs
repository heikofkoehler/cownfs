//! Volume split (plan phase 5c): a new volume made from a directory of
//! an existing one, so a hot subtree can be served by another node.
//!
//! The split copies: it reads the source at its newest committed
//! generation (a consistent point in time, while the owner keeps
//! serving) and writes the tree into a fresh volume, which then gets a
//! name of its own. Volumes never share segments, so GC stays per
//! volume (`docs/shared-object-design.md`, "Limits and risks"). The
//! source directory is left as it was: moving clients over and removing
//! it is the operator's step.

use std::collections::HashMap;
use std::sync::Arc;

use churnfs_core::engine::{Fs, FsError, SetAttrs, FTYPE_DIR, FTYPE_FILE, FTYPE_SYMLINK, ROOT_INO};

use crate::bucket::Bucket;
use crate::keys::VolumeId;
use crate::volume::{create_volume, open_volume_read_only, ObjectVolume};

/// Bytes read and written per call.
const CHUNK: usize = 1 << 20;
/// Commit the new volume after about this much data, so a large copy
/// does not hold all of it in memory.
const COMMIT_EVERY: u64 = 256 << 20;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CopyStats {
    pub dirs: u64,
    pub files: u64,
    pub symlinks: u64,
    pub hardlinks: u64,
    pub bytes: u64,
    /// Generation of the source the copy was read from.
    pub source_generation: u64,
}

/// Resolve `path` (`/a/b`, relative to the volume root) to a directory.
pub fn resolve_dir(fs: &Fs, path: &str) -> Result<u64, FsError> {
    let mut ino = ROOT_INO;
    for part in path.split('/').filter(|p| !p.is_empty()) {
        let (next, ftype) = fs.lookup(ino, part.as_bytes())?.ok_or(FsError::NotFound)?;
        if ftype != FTYPE_DIR {
            return Err(FsError::NotDir);
        }
        ino = next;
    }
    Ok(ino)
}

/// Copy the tree under `src_dir` of `src` into `dst_dir` of `dst`:
/// directories, files, symlinks and hard links, with modes, owners and
/// times. Commits `dst` along the way and at the end.
pub fn copy_tree(src: &Fs, src_dir: u64, dst: &mut Fs, dst_dir: u64) -> Result<CopyStats, FsError> {
    let mut stats = CopyStats::default();
    let mut since_commit = 0u64;
    // Source inode -> copy, for files with more than one link.
    let mut linked: HashMap<u64, u64> = HashMap::new();
    let mut stack = vec![(src_dir, dst_dir)];
    copy_attrs(src, src_dir, dst, dst_dir)?;
    while let Some((s, d)) = stack.pop() {
        for (name, ino, ftype) in src.readdir(s)? {
            if name == b"." || name == b".." {
                continue;
            }
            let a = src.getattr(ino)?;
            match ftype {
                FTYPE_DIR => {
                    let nd = dst.mkdir(d, &name, a.mode, a.uid, a.gid)?;
                    stats.dirs += 1;
                    stack.push((ino, nd));
                    continue; // times after the children are in
                }
                FTYPE_SYMLINK => {
                    let target = src.readlink(ino)?;
                    dst.symlink(d, &name, &target, a.uid, a.gid)?;
                    stats.symlinks += 1;
                }
                FTYPE_FILE => {
                    if a.nlink > 1 {
                        if let Some(&copy) = linked.get(&ino) {
                            dst.link(copy, d, &name)?;
                            stats.hardlinks += 1;
                            continue;
                        }
                    }
                    let nf = dst.create(d, &name, a.mode, a.uid, a.gid)?;
                    let mut off = 0u64;
                    while off < a.size {
                        let n = CHUNK.min((a.size - off) as usize);
                        let data = src.read(ino, off, n)?;
                        if data.is_empty() {
                            break;
                        }
                        dst.write(nf, off, &data)?;
                        off += data.len() as u64;
                        since_commit += data.len() as u64;
                    }
                    if off < a.size {
                        // Sparse tail.
                        dst.setattr(
                            nf,
                            &SetAttrs {
                                size: Some(a.size),
                                ..Default::default()
                            },
                        )?;
                    }
                    copy_attrs(src, ino, dst, nf)?;
                    stats.files += 1;
                    stats.bytes += a.size;
                    if a.nlink > 1 {
                        linked.insert(ino, nf);
                    }
                    if since_commit >= COMMIT_EVERY {
                        dst.commit()?;
                        since_commit = 0;
                    }
                }
                _ => {}
            }
        }
        copy_attrs(src, s, dst, d)?;
    }
    dst.commit()?;
    Ok(stats)
}

fn copy_attrs(src: &Fs, s: u64, dst: &mut Fs, d: u64) -> Result<(), FsError> {
    let a = src.getattr(s)?;
    if a.ftype == FTYPE_SYMLINK {
        return Ok(());
    }
    dst.setattr(
        d,
        &SetAttrs {
            mode: Some(a.mode),
            uid: Some(a.uid),
            gid: Some(a.gid),
            atime: Some(a.atime),
            mtime: Some(a.mtime),
            ..Default::default()
        },
    )
}

/// Create volume `new_vol` (of `blocks` logical blocks) holding a copy
/// of directory `path` of volume `src_vol`, both under `root`. The new
/// volume's root is the copied directory. It gets a name only after that, so
/// nobody serves a copy that is not complete.
pub fn split_volume(
    bucket: Arc<dyn Bucket>,
    root: &str,
    src_vol: VolumeId,
    path: &str,
    new_vol: VolumeId,
    node: &str,
    blocks: u64,
) -> Result<(Fs, Arc<ObjectVolume>, CopyStats), FsError> {
    let (src, m) = open_volume_read_only(Arc::clone(&bucket), root, src_vol, None)?;
    let dir = resolve_dir(&src, path)?;
    let (mut dst, sink) = create_volume(bucket, root, new_vol, node, blocks)?;
    let mut stats = copy_tree(&src, dir, &mut dst, ROOT_INO)?;
    stats.source_generation = m.generation;
    Ok((dst, sink, stats))
}
