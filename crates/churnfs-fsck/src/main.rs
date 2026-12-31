//! churnfs-fsck: validate superblock slots, walk all four trees
//! (checksums, key order, link resolvability), and reconcile every
//! reachable block against the active bitmap area (exit 1 on any error).
//!
//! Given `s3://bucket/[root/]volume`, checks an object volume instead:
//! the newest manifest (or `--generation N`), its trees, and its
//! per-segment live counts. It takes no ownership and writes nothing.
//! `--orphans` prints the objects that this manifest does not name.
//! `--delete-orphans` deletes those that no commit can ever name (see
//! `churnfs_object::gc::delete_orphans`); the volume may be in use.

use std::path::PathBuf;
use std::time::Duration;

use churnfs_core::block::FileDevice;
use churnfs_core::superblock;

fn hex_uuid(uuid: &[u8; 16]) -> String {
    uuid.iter().map(|b| format!("{b:02x}")).collect()
}

const USAGE: &str = "usage: churnfs-fsck [--reclaim] IMAGE | churnfs-fsck [--generation N] [--orphans | --delete-orphans [--delay-secs 60]] s3://BUCKET/[ROOT/]VOLUME";

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args[1..].iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return;
    }
    let mut reclaim = false;
    let mut image = None;
    let mut generation = None;
    let mut orphans = Orphans::Count;
    let mut delay_secs = None;
    let mut it = args[1..].iter();
    while let Some(a) = it.next() {
        if a == "--reclaim" {
            reclaim = true;
        } else if a == "--generation" {
            generation = it.next().and_then(|g| g.parse::<u64>().ok());
            if generation.is_none() {
                eprintln!("--generation needs a number");
                std::process::exit(2);
            }
        } else if a == "--orphans" {
            orphans = orphans.max(Orphans::Print);
        } else if a == "--delete-orphans" {
            orphans = Orphans::Delete;
        } else if a == "--delay-secs" {
            delay_secs = it.next().and_then(|d| d.parse::<u64>().ok());
            if delay_secs.is_none() {
                eprintln!("--delay-secs needs a number");
                std::process::exit(2);
            }
        } else if a.starts_with('-') {
            eprintln!("unknown argument: {a}\n{USAGE}");
            std::process::exit(2);
        } else if image.is_none() {
            image = Some(a.clone());
        } else {
            eprintln!("unexpected argument: {a}");
            std::process::exit(2);
        }
    }
    let image = image.unwrap_or_else(|| {
        eprintln!("{USAGE}");
        std::process::exit(2);
    });
    if delay_secs.is_some() && orphans != Orphans::Delete {
        eprintln!("--delay-secs belongs to --delete-orphans");
        std::process::exit(2);
    }
    if generation.is_some() && orphans == Orphans::Delete {
        eprintln!("--delete-orphans works on the newest generation only");
        std::process::exit(2);
    }
    if churnfs_object::VolumeUri::is_volume_uri(&image) {
        if reclaim {
            eprintln!("--reclaim is not supported for object volumes");
            std::process::exit(2);
        }
        let delay = Duration::from_secs(delay_secs.unwrap_or(60));
        std::process::exit(check_volume(&image, generation, orphans, delay));
    }
    if orphans != Orphans::Count {
        eprintln!("--orphans and --delete-orphans are for object volumes; see --reclaim");
        std::process::exit(2);
    }
    let path = PathBuf::from(&image);
    let dev = FileDevice::open(&path).unwrap_or_else(|e| {
        eprintln!("open {image}: {e}");
        std::process::exit(1);
    });

    let mut healthy = true;
    for slot in 0..2 {
        match superblock::read_slot(&dev, slot) {
            Some(sb) => println!(
                "slot {slot}: OK generation={} bitmap_area={} blocks={} uuid={}",
                sb.generation,
                sb.bitmap_area,
                sb.block_count,
                hex_uuid(&sb.uuid),
            ),
            None => {
                println!("slot {slot}: CORRUPT or invalid");
                healthy = false;
            }
        }
    }

    let (sb, slot) = match superblock::open(&dev) {
        Ok(v) => v,
        Err(e) => {
            println!("NO VALID SUPERBLOCK: {e}");
            std::process::exit(1);
        }
    };
    println!("active slot: {slot}, generation {}", sb.generation);

    drop(dev);
    match churnfs_core::engine::Fs::open(&path) {
        Ok(mut fs) => {
            if reclaim {
                match fs.reclaim_unreachable() {
                    Ok(n) => {
                        println!("reclaimed {n} unreachable blocks");
                        if n > 0 {
                            if let Err(e) = fs.commit() {
                                println!("COMMIT FAILED: {e}");
                                healthy = false;
                            } else {
                                println!("reclaim committed");
                            }
                        }
                    }
                    Err(e) => {
                        println!("RECLAIM FAILED: {e}");
                        healthy = false;
                    }
                }
            }
            match fs.check() {
                Ok(rep) => print_trees(&rep),
                Err(e) => {
                    println!("CHECK FAILED: {e}");
                    healthy = false;
                }
            }
        }
        Err(e) => {
            println!("OPEN FAILED: {e}");
            healthy = false;
        }
    }

    std::process::exit(if healthy { 0 } else { 1 });
}

fn print_trees(rep: &churnfs_core::engine::CheckReport) {
    println!(
        "trees OK: meta_blocks={} data_blocks={} allocated_blocks={}",
        rep.meta_blocks, rep.data_blocks, rep.allocated_blocks,
    );
    if let Some(ino) = rep.foreign_inodes.first() {
        println!(
            "WARNING: {} inodes (the first is {ino}) have flags this version does not know; \
             a newer version made them, and this one cannot write here",
            rep.foreign_inodes.len()
        );
    }
}

/// What to do with objects that the manifest does not name.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Orphans {
    Count,
    Print,
    Delete,
}

/// Check an object volume; returns the exit code.
fn check_volume(uri: &str, generation: Option<u64>, orphans: Orphans, delay: Duration) -> i32 {
    let parsed = match churnfs_object::VolumeUri::parse(uri) {
        Ok(u) => u,
        Err(e) => {
            eprintln!("{e}");
            return 2;
        }
    };
    let bucket = match churnfs_object::uri::connect(&parsed) {
        Ok(b) => b,
        Err(e) => {
            println!("CONNECT FAILED: {e}");
            return 1;
        }
    };
    let (fs, m) = match churnfs_object::open_volume_read_only(
        bucket.clone(),
        &parsed.root,
        &parsed.volume,
        generation,
    ) {
        Ok(v) => v,
        Err(e) => {
            println!("OPEN FAILED: {e}");
            return 1;
        }
    };
    println!(
        "manifest: generation={} epoch={} owner={} uuid={} next_block={} blocks_in_use={} logical_size={} segments_live={}",
        m.generation,
        m.epoch,
        m.owner,
        hex_uuid(&m.uuid),
        m.next_block,
        m.blocks_in_use,
        m.logical_size_blocks,
        m.seg_live.len(),
    );
    println!(
        "gc: dead_segments={} deletion_list={}",
        m.dead_segments.len(),
        m.gc_intent.keys.len(),
    );
    let keys = churnfs_object::VolumeKeys::new(&parsed.root, &parsed.volume).expect("parsed");
    let mut healthy = true;
    // The log: retained generations are contiguous, each names its own
    // generation, epochs never decrease (one manifest per generation is
    // what conditional create guarantees; this checks what it left).
    match check_log(&bucket, &keys) {
        Ok(line) => println!("{line}"),
        Err(e) => {
            println!("MANIFEST LOG BROKEN: {e}");
            healthy = false;
        }
    }
    match churnfs_object::gc::audit_segments(bucket.as_ref(), &keys, &m) {
        Ok(a) => {
            println!(
                "segments: objects={} live={} pending_gc={} unreferenced={}",
                a.objects,
                a.live,
                a.pending,
                a.unreferenced.len(),
            );
            if orphans == Orphans::Print {
                for key in &a.unreferenced {
                    println!("unreferenced: {key}");
                }
            }
            if !a.missing.is_empty() {
                println!("MISSING SEGMENTS: {:?}", a.missing);
                healthy = false;
            }
        }
        Err(e) => {
            println!("SEGMENT LISTING FAILED: {e}");
            healthy = false;
        }
    }
    match fs.check() {
        Ok(rep) => print_trees(&rep),
        Err(e) => {
            println!("CHECK FAILED: {e}");
            healthy = false;
        }
    }
    if orphans == Orphans::Delete {
        // Whatever is wrong with a damaged volume, its objects may still
        // help to repair it.
        if !healthy {
            println!("NOTHING DELETED: the volume is damaged");
            return 1;
        }
        let log = churnfs_object::ManifestLog::in_bucket(bucket.clone(), &keys);
        let report = |key: &str| println!("deleting {key}");
        match churnfs_object::gc::delete_orphans(bucket.as_ref(), &log, &keys, delay, report) {
            Ok(n) => println!("deleted {n} orphans"),
            Err(e) => {
                println!("DELETING ORPHANS FAILED: {e}");
                healthy = false;
            }
        }
    }
    i32::from(!healthy)
}

/// Walk the retained manifests of a volume.
fn check_log(
    bucket: &std::sync::Arc<dyn churnfs_object::Bucket>,
    keys: &churnfs_object::VolumeKeys,
) -> Result<String, String> {
    let log = churnfs_object::ManifestLog::in_bucket(bucket.clone(), keys);
    let gens = log.generations(0).map_err(|e| e.to_string())?;
    let (Some(&first), Some(&last)) = (gens.first(), gens.last()) else {
        return Err("no manifests".into());
    };
    if gens.len() as u64 != last - first + 1 {
        return Err(format!("generations {first}..{last} have gaps"));
    }
    let mut epoch = 0;
    let mut takeovers = 0;
    for g in gens {
        let m = log
            .get(g)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("generation {g} vanished"))?;
        if m.generation != g {
            return Err(format!("manifest {g} names generation {}", m.generation));
        }
        if m.epoch < epoch {
            return Err(format!("epoch went back at generation {g}"));
        }
        if m.epoch > epoch && epoch != 0 {
            takeovers += 1;
        }
        epoch = m.epoch;
    }
    Ok(format!(
        "log: generations={first}..{last} epochs_up_to={epoch} takeovers_retained={takeovers} OK"
    ))
}
