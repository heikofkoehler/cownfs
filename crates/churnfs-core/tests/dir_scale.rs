//! What a directory costs: nodes and bytes per name, blocks that are read and
//! written, and the time of each operation. The results are in
//! docs/benchmark.md. By hand:
//! `cargo test --release -p churnfs-core --test dir_scale -- --ignored --nocapture`.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use churnfs_core::block::BlockDevice;
use churnfs_core::engine::{Fs, ROOT_INO};
use churnfs_core::superblock::read_slot;
use churnfs_core::volume::{tree, SinkError, VolumeCommit, VolumeSink};
use churnfs_core::{Block, BLOCK_SIZE};

/// 8 GiB.
const BLOCKS: u64 = 1 << 21;

/// Counts the blocks that are written, and has the last commit of a volume.
#[derive(Default)]
struct Mem {
    blocks: Mutex<HashMap<u64, Box<Block>>>,
    written: AtomicU64,
    read: AtomicU64,
    dir_nodes: AtomicU64,
}

impl BlockDevice for Mem {
    fn block_count(&self) -> u64 {
        1 << 40
    }
    fn read_block(&self, n: u64, buf: &mut Block) -> io::Result<()> {
        self.read.fetch_add(1, Relaxed);
        match self.blocks.lock().unwrap().get(&n) {
            Some(b) => buf.copy_from_slice(&b[..]),
            None => buf.fill(0),
        }
        Ok(())
    }
    fn write_block(&self, n: u64, buf: &Block) -> io::Result<()> {
        self.written.fetch_add(1, Relaxed);
        self.blocks.lock().unwrap().insert(n, Box::new(*buf));
        Ok(())
    }
    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

impl VolumeSink for Mem {
    fn seal_below(&self, _: u64) -> io::Result<()> {
        Ok(())
    }
    fn commit(&self, c: &VolumeCommit) -> Result<(), SinkError> {
        let nodes = c.meta.root(tree::DIRS).unwrap().live_nodes;
        self.dir_nodes.store(nodes, Relaxed);
        Ok(())
    }
}

struct Case {
    volume: bool,
    /// Directories with as many files each.
    dirs: u64,
    files: u64,
    random: bool,
    len: usize,
}

/// The number `i` of `n`, in an order without a pattern.
fn mixed(i: u64, n: u64) -> u64 {
    i * 7_368_787 % n
}

fn run(c: &Case) -> f64 {
    let dev = Arc::new(Mem::default());
    let mut fs = match c.volume {
        true => Fs::format_volume(dev.clone(), dev.clone(), [1; 16], 512, BLOCKS).unwrap(),
        false => Fs::format_on(dev.clone(), BLOCKS).unwrap(),
    };
    let dirs: Vec<u64> = (0..c.dirs)
        .map(|d| fs.mkdir(ROOT_INO, format!("d{d:07}").as_bytes(), 0o755, 0, 0))
        .collect::<Result<_, _>>()
        .unwrap();
    fs.commit().unwrap();
    let names = c.dirs * c.files;
    let name = |i: u64| {
        let i = if c.random { mixed(i, names) } else { i };
        let text = format!("file-{:0>1$}", i / c.dirs, c.len - 5);
        (dirs[(i % c.dirs) as usize], text.into_bytes())
    };
    let micros = |from: Instant, n: u64| from.elapsed().as_secs_f64() * 1e6 / n as f64;

    let t = Instant::now();
    let mut last = (0, 0);
    for i in 0..names {
        let (d, name) = name(i);
        fs.create(d, &name, 0o644, 0, 0).unwrap();
        if (i + 1) % 1000 == 0 {
            let before = dev.written.load(Relaxed);
            fs.commit().unwrap();
            // The mean of the last tenth.
            if i > names / 10 * 9 {
                last = (last.0 + dev.written.load(Relaxed) - before, last.1 + 1);
            }
        }
    }
    fs.commit().unwrap();
    let create = micros(t, names);
    let nodes = match c.volume {
        true => dev.dir_nodes.load(Relaxed),
        false => {
            let slots = [0, 1].map(|slot| read_slot(&*dev, slot).unwrap());
            slots
                .into_iter()
                .max_by_key(|s| s.generation)
                .unwrap()
                .live_dirs
        }
    };
    let bytes = nodes as f64 * BLOCK_SIZE as f64 / (names + c.dirs) as f64;

    let few = names.min(20_000);
    let t = Instant::now();
    for i in 0..few {
        let (d, name) = name(mixed(i, names));
        assert!(fs.lookup(d, &name).unwrap().is_some());
    }
    let lookup = micros(t, few);
    let t = Instant::now();
    let listed: usize = dirs.iter().map(|d| fs.readdir(*d).unwrap().len()).sum();
    assert!(listed as u64 >= names);
    let list = micros(t, names);
    let t = Instant::now();
    for i in 0..few {
        let (d, name) = name(mixed(i, names));
        let new = [b"n", &name[1..]].concat();
        fs.rename(d, &name, d, &new).unwrap();
        if (i + 1) % 1000 == 0 {
            fs.commit().unwrap();
        }
    }
    let rename = micros(t, few);
    let t = Instant::now();
    let rest: Vec<_> = (few..names)
        .take(few as usize)
        .map(|i| name(mixed(i, names)))
        .collect();
    for (i, (d, name)) in rest.iter().enumerate() {
        fs.unlink(*d, name).unwrap();
        if (i + 1) % 1000 == 0 {
            fs.commit().unwrap();
        }
    }
    let unlink = micros(t, rest.len().max(1) as u64);
    println!(
        "| {} | {} x {} | {} | {} | {nodes} | {bytes:.0} | {} | {create:.1} | {lookup:.1} | \
         {list:.2} | {rename:.1} | {unlink:.1} |",
        if c.volume { "volume" } else { "image" },
        c.dirs,
        c.files,
        c.len,
        if c.random { "random" } else { "ascending" },
        last.0 / last.1.max(1),
    );
    bytes
}

#[test]
#[ignore = "minutes, for the table in docs/benchmark.md"]
fn what_a_directory_costs() {
    println!(
        "| Store | Directories x files | Name | Order | Nodes | Bytes per name | \
         Blocks per commit | Create | Lookup | List | Rename | Unlink |"
    );
    let case = |volume, dirs, files, random, len| Case {
        volume,
        dirs,
        files,
        random,
        len,
    };
    const M: u64 = 1_000_000;
    // A volume keeps its old blocks here, so it is smaller.
    for (volume, dirs, files, random) in [
        (false, 1, M, false),
        (false, 1, M, true),
        (false, M / 10, 10, false),
        (false, M / 10, 10, true),
        (true, 1, M / 10, true),
    ] {
        let bytes = run(&case(volume, dirs, files, random, 15));
        assert!(bytes < 150.0, "{bytes} bytes per name");
    }
    for len in [60, 250] {
        run(&case(false, 1, M / 10, true, len));
    }
}

/// One directory with a million files that were made in the order of their
/// names, and then used in the order of a listing. The image has more pages
/// of its bitmap (128) than stay in memory. What a volume in a bucket pays:
/// `listing_cost` of churnfs-object.
#[test]
#[ignore = "minutes, for the table in docs/benchmark.md"]
fn a_large_directory_in_the_order_of_its_listing() {
    const FILES: u64 = 1_000_000;
    const REMOVED: usize = 50_000;
    let dev = Arc::new(Mem::default());
    let mut fs = Fs::format_on(dev.clone(), 1 << 22).unwrap();
    let bitmap = fs.last_bitmap_write_bytes() / BLOCK_SIZE as u64;
    let show = |what: &str, files: u64, commits: u64| {
        let per_file = |n: u64| n as f64 / files as f64;
        let read = dev.read.swap(0, Relaxed);
        let written = dev.written.swap(0, Relaxed) - commits * bitmap;
        println!(
            "| {what} | {:.2} | {:.2} |",
            per_file(read),
            per_file(written)
        );
    };
    println!("| | Blocks read per file | Written, without the bitmap |");
    show("Nothing", 1, 0);
    for i in 0..FILES {
        fs.create(ROOT_INO, format!("file-{i:010}").as_bytes(), 0o644, 0, 0)
            .unwrap();
        if (i + 1) % 1000 == 0 {
            fs.commit().unwrap();
        }
    }
    show("Create", FILES, FILES / 1000);
    // `readdir` would sort them by name.
    let (names, _) = fs.readdir_paged(ROOT_INO, 0, 2 * FILES as usize).unwrap();
    assert_eq!(names.len() as u64, FILES);
    show("List the names", FILES, 0);
    for e in &names[..REMOVED] {
        fs.getattr(e.ino).unwrap();
    }
    show("Attributes, as listed", REMOVED as u64, 0);
    for (i, e) in names[..REMOVED].iter().enumerate() {
        fs.unlink(ROOT_INO, &e.name).unwrap();
        if (i + 1) % 1000 == 0 {
            fs.commit().unwrap();
        }
    }
    show("Remove, as listed", REMOVED as u64, REMOVED as u64 / 1000);
    fs.check().unwrap();
}
