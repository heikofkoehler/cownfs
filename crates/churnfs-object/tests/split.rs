//! Plan phase 5c: split a directory of a volume into a new volume.
//! The copy has the tree, data, links, modes and owners of the source
//! at its newest committed generation; later writes to the source are
//! not in it, and the source is unchanged.

use std::sync::Arc;

use churnfs_core::engine::{FsError, FTYPE_DIR, FTYPE_SYMLINK, ROOT_INO};
use churnfs_object::keys::test_id;
use churnfs_object::split::{resolve_dir, split_volume};
use churnfs_object::{create_volume, open_volume, Bucket, MemObjectStore};

const SIZE: u64 = 1 << 16;

fn pattern(len: usize, salt: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 253) as u8 ^ salt).collect()
}

#[test]
fn split_copies_a_subtree_into_a_new_volume() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _sink) =
        create_volume(Arc::clone(&bucket), "r", test_id("src"), "n1", SIZE).unwrap();
    let data = fs.mkdir(ROOT_INO, b"data", 0o750, 10, 20).unwrap();
    let other = fs.create(ROOT_INO, b"stays", 0o644, 0, 0).unwrap();
    fs.write(other, 0, b"not split").unwrap();
    let sub = fs.mkdir(data, b"sub", 0o700, 11, 21).unwrap();
    let big = fs.create(sub, b"big.bin", 0o600, 12, 22).unwrap();
    let big_data = pattern(3 * (1 << 20) + 777, 5);
    fs.write(big, 0, &big_data).unwrap();
    let small = fs.create(data, b"small.txt", 0o644, 13, 23).unwrap();
    fs.write(small, 0, b"hello split").unwrap();
    fs.symlink(data, b"link", b"sub/big.bin", 14, 24).unwrap();
    fs.link(small, sub, b"small-again").unwrap();
    fs.commit().unwrap();
    // Written after the last commit: not in the split.
    fs.write(small, 0, b"HELLO").unwrap();

    let (new, sink, stats) = split_volume(
        Arc::clone(&bucket),
        "r",
        test_id("src"),
        "/data",
        test_id("dst"),
        "splitter",
        SIZE,
    )
    .unwrap();
    assert_eq!(stats.files, 2);
    assert_eq!(stats.dirs, 1);
    assert_eq!(stats.symlinks, 1);
    assert_eq!(stats.hardlinks, 1);
    assert_eq!(sink.last_manifest().owner, "splitter");
    drop(new);

    // Read it back as another node would serve it.
    let (dst, _) = open_volume(Arc::clone(&bucket), "r", test_id("dst"), "n2").unwrap();
    assert_ne!(dst.uuid(), fs.uuid(), "a volume of its own");
    let names: Vec<Vec<u8>> = dst
        .readdir(ROOT_INO)
        .unwrap()
        .into_iter()
        .map(|e| e.0)
        .filter(|n| n != b"." && n != b"..")
        .collect();
    assert!(names.contains(&b"sub".to_vec()) && names.contains(&b"small.txt".to_vec()));
    assert!(
        !names.contains(&b"data".to_vec()),
        "the root is the split directory"
    );
    let root = dst.getattr(ROOT_INO).unwrap();
    assert_eq!((root.mode & 0o7777, root.uid, root.gid), (0o750, 10, 20));

    let sub2 = resolve_dir(&dst, "/sub").unwrap();
    let a = dst.getattr(sub2).unwrap();
    assert_eq!((a.ftype, a.mode & 0o7777, a.uid), (FTYPE_DIR, 0o700, 11));
    let (big2, _) = dst.lookup(sub2, b"big.bin").unwrap().unwrap();
    assert_eq!(dst.read(big2, 0, big_data.len() + 10).unwrap(), big_data);
    let (small2, _) = dst.lookup(ROOT_INO, b"small.txt").unwrap().unwrap();
    assert_eq!(dst.read(small2, 0, 64).unwrap(), b"hello split");
    let s = dst.getattr(small2).unwrap();
    assert_eq!((s.mode & 0o7777, s.uid, s.gid), (0o644, 13, 23));
    let (link2, ft) = dst.lookup(ROOT_INO, b"link").unwrap().unwrap();
    assert_eq!(ft, FTYPE_SYMLINK);
    assert_eq!(dst.readlink(link2).unwrap(), b"sub/big.bin");
    let (again, _) = dst.lookup(sub2, b"small-again").unwrap().unwrap();
    assert_eq!(again, small2, "the hard link stays one file");
    assert!(matches!(
        resolve_dir(&dst, "/stays"),
        Err(FsError::NotFound)
    ));

    // The source is untouched (its owner still has the volume).
    assert_eq!(fs.read(other, 0, 64).unwrap(), b"not split");
    assert!(resolve_dir(&fs, "/data/sub").is_ok());
}

#[test]
fn split_refuses_missing_paths_and_existing_volumes() {
    let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
    let (mut fs, _) = create_volume(Arc::clone(&bucket), "r", test_id("src"), "n1", SIZE).unwrap();
    let f = fs.create(ROOT_INO, b"file", 0o644, 0, 0).unwrap();
    fs.write(f, 0, b"x").unwrap();
    fs.commit().unwrap();
    let split = |path: &str, to: &str| {
        split_volume(
            Arc::clone(&bucket),
            "r",
            test_id("src"),
            path,
            test_id(to),
            "s",
            SIZE,
        )
        .map(|_| ())
    };
    assert!(matches!(split("/nope", "d1"), Err(FsError::NotFound)));
    assert!(matches!(split("/file", "d2"), Err(FsError::NotDir)));
    assert!(matches!(split("/", "src"), Err(FsError::AlreadyExists)));
}
