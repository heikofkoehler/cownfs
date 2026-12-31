//! Sparse files up to the maximum size, and full directories, on an image:
//! see the shared module. The last test only measures; run it by hand.

#[path = "sparse_common/mod.rs"]
mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use churnfs_core::block::BlockDevice;
use churnfs_core::engine::{Fs, FsError, ROOT_INO};
use churnfs_core::{Block, BLOCK_SIZE};
use common::{in_time, Reopen};

/// A disk in memory that counts reads.
struct Disk {
    size: u64,
    blocks: Mutex<HashMap<u64, Block>>,
    reads: AtomicUsize,
}

impl BlockDevice for Disk {
    fn block_count(&self) -> u64 {
        self.size
    }
    fn read_block(&self, n: u64, buf: &mut Block) -> std::io::Result<()> {
        self.reads.fetch_add(1, SeqCst);
        let blocks = self.blocks.lock().unwrap();
        *buf = blocks.get(&n).copied().unwrap_or([0; BLOCK_SIZE]);
        Ok(())
    }
    fn write_block(&self, n: u64, buf: &Block) -> std::io::Result<()> {
        self.blocks.lock().unwrap().insert(n, *buf);
        Ok(())
    }
    fn sync(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn image(size: u64) -> (Arc<Disk>, Fs, Reopen) {
    let disk = Arc::new(Disk {
        size,
        blocks: Default::default(),
        reads: AtomicUsize::new(0),
    });
    let fs = Fs::format_on(disk.clone(), size).unwrap();
    let d = disk.clone();
    let reopen = move |fs| {
        drop(fs);
        Fs::open_on(d.clone()).unwrap()
    };
    (disk, fs, Box::new(reopen))
}

#[test]
fn huge_file_goes_quickly() {
    let (_, fs, reopen) = image(4096);
    in_time(|| common::huge_file_goes_quickly(fs, reopen));
}

#[test]
fn steps_leave_nothing_behind() {
    let (_, fs, reopen) = image(16384);
    common::steps_leave_nothing_behind(fs, reopen);
}

#[test]
fn snapshot_keeps_the_blocks() {
    let (_, fs, reopen) = image(16384);
    in_time(|| common::snapshot_keeps_the_blocks(fs, reopen));
}

#[test]
fn random_steps_match_a_model() {
    let (_, fs, reopen) = image(32768);
    in_time(|| common::random_steps_match_a_model(fs, reopen, 5000));
}

#[test]
fn limit() {
    common::limit(image(4096).1);
}

/// A write that runs out of space leaves blocks beyond the end of the file:
/// the size is set last. They must go with the file.
#[test]
fn blocks_beyond_the_size_are_freed_too() {
    let (_, mut fs, mut reopen) = image(1024);
    fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    fs = reopen(fs);
    let free = fs.free_block_count();
    let (ino, _) = fs.lookup(ROOT_INO, b"f").unwrap().unwrap();
    // Copies the tree nodes that the unlink changes while there is space.
    fs.create(ROOT_INO, b"other", 0o644, 0, 0).unwrap();
    let e = fs.write(ino, 0, &vec![1; 1024 * BLOCK_SIZE]).unwrap_err();
    assert!(matches!(e, FsError::NoSpace), "{e:?}");
    assert_eq!(fs.getattr(ino).unwrap().size, 0);
    fs.unlink(ROOT_INO, b"other").unwrap();
    fs.unlink(ROOT_INO, b"f").unwrap();
    fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    fs.commit().unwrap();
    fs = reopen(fs);
    assert_eq!(fs.check().unwrap().data_blocks, 0);
    assert_eq!(fs.free_block_count(), free);
}

/// To know that a directory is not empty takes a few reads, however many
/// entries it has.
#[test]
fn a_full_directory_is_refused_after_a_few_reads() {
    let (disk, mut fs, mut reopen) = image(65536);
    let full = fs.mkdir(ROOT_INO, b"full", 0o755, 0, 0).unwrap();
    fs.mkdir(ROOT_INO, b"other", 0o755, 0, 0).unwrap();
    for i in 0..20_000 {
        let name = format!("file-{i:05}");
        fs.create(full, name.as_bytes(), 0o644, 0, 0).unwrap();
    }
    fs.commit().unwrap();
    let tries: [(&str, fn(&mut Fs) -> Result<(), FsError>); 2] = [
        ("rmdir", |fs| fs.rmdir(ROOT_INO, b"full")),
        ("rename over", |fs| {
            fs.rename(ROOT_INO, b"other", ROOT_INO, b"full")
        }),
    ];
    for (name, op) in tries {
        fs = reopen(fs);
        fs.set_node_cache_cap(8);
        let roots = fs.roots();
        disk.reads.store(0, SeqCst);
        assert!(matches!(op(&mut fs), Err(FsError::NotEmpty)), "{name}");
        let reads = disk.reads.load(SeqCst);
        assert!(reads <= 12, "{name}: {reads} reads");
        eprintln!("{name}: {reads} reads");
        assert_eq!(fs.roots(), roots);
        fs.check_writable().unwrap();
    }
    assert_eq!(fs.readdir(full).unwrap().len(), 20_000);
}

/// `cargo test --release -p churnfs-core --test sparse_files -- --ignored
/// --nocapture`
#[test]
#[ignore = "a measurement"]
fn time_to_delete_a_dense_gib() {
    let (_, mut fs, mut reopen) = image(400_000);
    let ino = fs.create(ROOT_INO, b"f", 0o644, 0, 0).unwrap();
    for i in 0..1024 {
        fs.write(ino, i << 20, &vec![1; 1 << 20]).unwrap();
    }
    fs.commit().unwrap();
    fs = reopen(fs);
    let t = std::time::Instant::now();
    fs.unlink(ROOT_INO, b"f").unwrap();
    println!("unlink of a dense 1 GiB file: {:?}", t.elapsed());
    fs.commit().unwrap();
    println!("with its commit: {:?}", t.elapsed());
    fs.check().unwrap();
}
