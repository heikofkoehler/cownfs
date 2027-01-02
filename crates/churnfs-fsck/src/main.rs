//! churnfs-fsck: validate superblock slots, walk all four trees
//! (checksums, key order, link resolvability), and reconcile every
//! reachable block against the active bitmap area (exit 1 on any error, 2 on
//! a wrong argument).
//!
//! Given `s3://bucket/[root/]volume`, checks an object volume instead (by its
//! name or its uuid; with `--cluster` the name is that of a junction):
//! the newest manifest (or `--generation N`), its trees, and its table of
//! live blocks. It takes no ownership and writes nothing. Exit 3 means that
//! the volume changed too fast to be checked.
//! `--orphans` prints the objects that this manifest does not name.
//! `--delete-orphans` deletes those that no commit can ever name (see
//! `churnfs_object::gc::delete_orphans`); the volume may be in use.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use churnfs_core::block::FileDevice;
use churnfs_core::superblock;
use churnfs_object::{names, Bucket, VolumeId, VolumeKeys, VolumeUri};

fn hex_uuid(uuid: &[u8; 16]) -> String {
    uuid.iter().map(|b| format!("{b:02x}")).collect()
}

const USAGE: &str = "usage: churnfs-fsck [--reclaim] IMAGE | churnfs-fsck [--generation N] [--orphans | --delete-orphans [--delay-secs 60]] [--cluster] s3://BUCKET/[ROOT/]VOLUME";

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args[1..].iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return;
    }
    let mut reclaim = false;
    let mut cluster = false;
    let mut image = None;
    let mut generation = None;
    let mut orphans = Orphans::Count;
    let mut delay_secs = None;
    let mut it = args[1..].iter();
    while let Some(a) = it.next() {
        if a == "--reclaim" {
            reclaim = true;
        } else if a == "--cluster" {
            cluster = true;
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
    if VolumeUri::is_volume_uri(&image) {
        if reclaim {
            eprintln!("--reclaim is not supported for object volumes");
            std::process::exit(2);
        }
        let delay = Duration::from_secs(delay_secs.unwrap_or(60));
        std::process::exit(check_volume(&image, cluster, generation, orphans, delay));
    }
    if orphans != Orphans::Count {
        eprintln!("--orphans and --delete-orphans are for object volumes; see --reclaim");
        std::process::exit(2);
    }
    if cluster {
        eprintln!("--cluster needs an s3:// volume");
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
    trees(rep).iter().for_each(|line| println!("{line}"));
}

fn trees(rep: &churnfs_core::engine::CheckReport) -> Vec<String> {
    let mut out = vec![format!(
        "trees OK: meta_blocks={} data_blocks={} allocated_blocks={}",
        rep.meta_blocks, rep.data_blocks, rep.allocated_blocks,
    )];
    if let Some(ino) = rep.foreign_inodes.first() {
        out.push(format!(
            "WARNING: {} inodes (the first is {ino}) have flags this version does not know; \
             a newer version made them, and this one cannot write here",
            rep.foreign_inodes.len()
        ));
    }
    out
}

/// What to do with objects that the manifest does not name.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Orphans {
    Count,
    Print,
    Delete,
}

/// How often a check starts over with a newer generation. It sets no pin, so
/// GC may delete what the one it reads needs.
const STARTS_OVER: usize = 3;

/// The exit code if the volume changed during every attempt.
const OVERTAKEN: i32 = 3;

/// Check an object volume; returns the exit code.
fn check_volume(
    uri: &str,
    cluster: bool,
    generation: Option<u64>,
    orphans: Orphans,
    delay: Duration,
) -> i32 {
    let parsed = match VolumeUri::parse(uri) {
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
    let volume = match find(&bucket, &parsed, cluster) {
        Ok(id) => id,
        Err(e) => {
            println!("OPEN FAILED: {e}");
            return 1;
        }
    };
    println!("volume: {parsed} is {volume}");
    let keys = VolumeKeys::new(&parsed.root, volume).expect("parsed");
    check_in_bucket(bucket, &parsed.root, &keys, generation, orphans, delay)
}

/// The volume that the caller means.
fn find(bucket: &Arc<dyn Bucket>, uri: &VolumeUri, cluster: bool) -> std::io::Result<VolumeId> {
    match cluster {
        true => names::resolve_junction(bucket, &uri.root, &uri.volume),
        false => names::resolve(bucket.as_ref(), &uri.root, &uri.volume),
    }
}

fn check_in_bucket(
    bucket: Arc<dyn Bucket>,
    root: &str,
    keys: &VolumeKeys,
    generation: Option<u64>,
    orphans: Orphans,
    delay: Duration,
) -> i32 {
    let log = churnfs_object::ManifestLog::in_bucket(bucket.clone(), keys);
    let mut healthy = false;
    for turn in 0..=STARTS_OVER {
        let mut out = Vec::new();
        let checked = check_generation(&bucket, root, keys, generation, orphans, &mut out);
        healthy = checked.is_ok();
        let overtaken = || match checked {
            Ok(()) | Err(None) => false,
            Err(Some(gen)) => log
                .head(gen)
                .is_ok_and(|h| h.is_some_and(|h| h.generation > gen)),
        };
        let overtaken = generation.is_none() && overtaken();
        if overtaken && turn < STARTS_OVER {
            eprintln!("the volume has a newer generation: starting over");
            continue;
        }
        out.iter().for_each(|line| println!("{line}"));
        if overtaken {
            println!(
                "NOT CHECKED: the volume changed during every attempt, so this says nothing \
                 about damage; try again when it is less busy"
            );
            if orphans == Orphans::Delete {
                println!("NOTHING DELETED");
            }
            return OVERTAKEN;
        }
        break;
    }
    if orphans == Orphans::Delete {
        // Whatever is wrong with a damaged volume, its objects may still
        // help to repair it.
        if !healthy {
            println!("NOTHING DELETED: the volume is damaged");
            return 1;
        }
        let report = |key: &str| println!("deleting {key}");
        match churnfs_object::gc::delete_orphans(&bucket, &log, keys, delay, report) {
            Ok(n) => println!("deleted {n} orphans"),
            Err(e) => {
                println!("DELETING ORPHANS FAILED: {e}");
                healthy = false;
            }
        }
    }
    i32::from(!healthy)
}

/// Check one generation of a volume. `out` gets the report. An error names
/// the generation, if it could be read.
fn check_generation(
    bucket: &Arc<dyn Bucket>,
    root: &str,
    keys: &VolumeKeys,
    generation: Option<u64>,
    orphans: Orphans,
    out: &mut Vec<String>,
) -> Result<(), Option<u64>> {
    let (fs, m) =
        match churnfs_object::open_volume_read_only(bucket.clone(), root, keys.id(), generation) {
            Ok(v) => v,
            Err(e) => {
                out.push(format!("OPEN FAILED: {e}"));
                return Err(None);
            }
        };
    let sums = m.table.segment_sums();
    out.push(format!(
        "manifest: generation={} epoch={} owner={} uuid={} next_block={} blocks_in_use={} logical_size={} segments_live={}",
        m.generation,
        m.epoch,
        m.owner,
        hex_uuid(&m.uuid),
        m.next_block,
        m.blocks_in_use,
        m.logical_size_blocks,
        m.table.segments(),
    ));
    if let Some(l) = &m.lineage {
        let ancestors = l.ancestors.iter();
        let ancestors: Vec<_> = ancestors
            .map(|a| format!("{}:{}", hex_uuid(&a.volume), a.end))
            .collect();
        out.push(format!(
            "lineage: inherited={} entry={} ancestors={}",
            l.inherited,
            l.entry,
            ancestors.join(","),
        ));
        if !ancestors.is_empty() {
            let only = "of the objects of ancestors, only those that the trees need are read";
            out.push(format!("lineage: {only}"));
        }
    }
    out.push(format!(
        "gc: dead_segments={} dead_packs={} deletion_list={}",
        sums.dead,
        m.table.pack_sums().dead,
        m.table.retired_len(),
    ));
    out.extend(m.about_the_log());
    let mut healthy = true;
    // The log: retained generations are contiguous, each names its own
    // generation, and each may follow the one before (one manifest per
    // generation is what conditional create guarantees; this checks what it
    // left).
    match check_log(bucket, keys) {
        Ok(line) => out.push(line),
        Err(e) => {
            out.push(format!("MANIFEST LOG BROKEN: {e}"));
            healthy = false;
        }
    }
    match churnfs_object::gc::audit_segments(bucket, keys, &m) {
        Ok(a) => {
            out.push(format!(
                "segments: objects={} live={} pending_gc={} unreferenced={}",
                a.objects,
                a.live,
                a.pending,
                a.unreferenced.len(),
            ));
            out.push(format!(
                "table: pages={} packs={} waiting={} retired={}",
                a.pages,
                a.packs,
                m.table.load(),
                m.table.retired_len(),
            ));
            if orphans == Orphans::Print {
                let named = a.unreferenced.iter();
                out.extend(named.map(|key| format!("unreferenced: {key}")));
            }
            if !a.missing.is_empty() {
                out.push(format!("MISSING SEGMENTS: {:?}", a.missing));
                let named = a.missing_objects.iter();
                out.extend(named.map(|object| format!("missing: {object}")));
                healthy = false;
            }
            for wrong in &a.wrong_packs {
                out.push(format!("WRONG PACK: {wrong}"));
                healthy = false;
            }
        }
        Err(e) => {
            out.push(format!("SEGMENT CHECK FAILED: {e}"));
            healthy = false;
        }
    }
    match fs.check() {
        Ok(rep) => out.extend(trees(&rep)),
        Err(e) => {
            out.push(format!("CHECK FAILED: {e}"));
            healthy = false;
        }
    }
    if healthy {
        Ok(())
    } else {
        Err(Some(m.generation))
    }
}

/// Walk the retained manifests of a volume.
fn check_log(bucket: &Arc<dyn Bucket>, keys: &VolumeKeys) -> Result<String, String> {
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
    let mut before: Option<churnfs_object::Manifest> = None;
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
        let follows = before.map_or(Ok(()), |b| m.check_follows(&b));
        m.validate()
            .and(follows)
            .map_err(|e| format!("generation {g}: {e}"))?;
        if m.epoch > epoch && epoch != 0 {
            takeovers += 1;
        }
        epoch = m.epoch;
        before = Some(m);
    }
    Ok(format!(
        "log: generations={first}..{last} epochs_up_to={epoch} takeovers_retained={takeovers} OK"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use churnfs_object::keys::test_id;
    use std::io;
    use std::sync::Mutex;

    use churnfs_core::engine::{Fs, NewFork, ROOT_INO};
    use churnfs_object::branch::{first_use_as, FirstUse, ForkPath};
    use churnfs_object::manifest::{LogMark, Loss, Manifest};
    use churnfs_object::segtable::{Change, Entry, Live, Location, TableRoot};
    use churnfs_object::{create_volume, ManifestLog, MemObjectStore};

    /// The store of a volume whose owner commits whenever somebody lists the
    /// segments. The first `failures` of these listings fail.
    struct Busy {
        store: Arc<MemObjectStore>,
        owner: Mutex<Option<Fs>>,
        failures: Mutex<usize>,
    }

    impl Bucket for Busy {
        fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
            if dir.contains("/seg") {
                if let Some(fs) = &mut *self.owner.lock().unwrap() {
                    let name = self.store.object_keys().len().to_string();
                    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
                    fs.commit().unwrap();
                }
                let mut left = self.failures.lock().unwrap();
                if *left > 0 {
                    *left -= 1;
                    return Err(io::Error::other("injected"));
                }
            }
            self.store.list_after(dir, after)
        }
        churnfs_object::pass_on!(
            store: get get_range delete head list_meta get_if_changed put_create_etag put_etag
            put_if_match
        );
    }

    fn check(busy: bool, failures: usize, orphans: Orphans) -> i32 {
        let store = Arc::new(MemObjectStore::new());
        let (fs, _sink) = create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
        let bucket = Arc::new(Busy {
            store,
            owner: Mutex::new(busy.then_some(fs)),
            failures: Mutex::new(failures),
        });
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        check_in_bucket(bucket, "r", &keys, None, orphans, Duration::ZERO)
    }

    #[test]
    fn a_busy_volume_is_not_called_damaged() {
        assert_eq!(check(false, 0, Orphans::Count), 0);
        assert_eq!(check(false, 1, Orphans::Count), 1, "nobody overtook it");
        assert_eq!(check(true, STARTS_OVER, Orphans::Count), 0);
        assert_eq!(check(true, STARTS_OVER + 1, Orphans::Count), OVERTAKEN);
        assert_eq!(check(true, STARTS_OVER + 1, Orphans::Delete), OVERTAKEN);
    }

    /// What a log may still have, and what was lost, is said and is no damage. A mark
    /// that goes back is some.
    #[test]
    fn the_log_and_a_loss_are_shown() {
        let store = Arc::new(MemObjectStore::new());
        drop(create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap());
        let bucket: Arc<dyn Bucket> = store.clone();
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let report = || {
            let mut out = Vec::new();
            let r = check_generation(&bucket, "r", &keys, None, Orphans::Count, &mut out);
            (r, out.join("\n"))
        };
        let log = ManifestLog::in_bucket(bucket.clone(), &keys);
        let commit = |change: &dyn Fn(&mut Manifest)| {
            let head = log.head(0).unwrap().unwrap();
            let mut next = head.next();
            change(&mut next);
            log.commit(&head, &next).unwrap();
        };
        let marked = |m: &mut Manifest, seq| {
            m.log = Some(LogMark {
                log: [0x6f; 16],
                epoch: m.epoch,
                seq,
                change: m.change_counter,
                time: 1_798_804_803,
            })
        };
        commit(&|m| marked(m, 812));
        let (r, out) = report();
        assert_eq!(r, Ok(()), "{out}");
        let want = format!(
            "\nlog: the log {} of node n may hold changes after seq 812 of epoch 1 (commit of \
             2027-01-01 12:00:03 UTC)\n",
            "6f".repeat(16)
        );
        assert!(out.contains(&want), "{out}");

        let lost = |m: &mut Manifest, open| {
            m.log = None;
            m.loss = Some(Loss {
                open,
                at: 1_798_804_821,
                kept: 1_798_804_803,
                log: [0x6f; 16],
                epoch: 1,
                seq: 812,
                node: "n1".into(),
            })
        };
        for (open, end) in [(true, "no"), (false, "a")] {
            commit(&|m| {
                m.epoch += u64::from(open);
                lost(m, open)
            });
            let (r, out) = report();
            assert_eq!(r, Ok(()), "{out}");
            let want = format!(
                "\nloss: taken over at 2027-01-01 12:00:21 UTC; changes confirmed by n1 after \
                 2027-01-01 12:00:03 UTC may be lost; {end} grace period has ended since\n"
            );
            assert!(out.contains(&want), "{out}");
        }

        // No build writes these.
        commit(&|m| marked(m, 9));
        let head = log.head(0).unwrap().unwrap();
        let mut back = head.next();
        marked(&mut back, 8);
        let key = keys.manifest(back.generation);
        store.put_create(&key, back.encode()).unwrap();
        let (r, out) = report();
        assert!(r.is_err());
        let want = format!(
            "MANIFEST LOG BROKEN: generation {}: the mark of the log went back from 9 to 8",
            back.generation
        );
        assert!(out.contains(&want), "{out}");
    }

    /// A volume with a pack is fine, and one whose table says that two packs
    /// are the same object is not.
    #[test]
    fn packs_are_checked() {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, sink) = create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
        for name in [b"a", b"b"] {
            let f = fs.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
            fs.write(f, 0, &[1; 4096]).unwrap();
            fs.debug_close_segment();
        }
        fs.commit().unwrap();
        let bucket: Arc<dyn Bucket> = store.clone();
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let report = || {
            let mut out = Vec::new();
            let r = check_generation(&bucket, "r", &keys, None, Orphans::Count, &mut out);
            (r, out.join("\n"))
        };
        let (r, out) = report();
        assert_eq!(r, Ok(()), "{out}");
        assert!(out.contains(" packs=1 "), "{out}");

        let last = sink.last_manifest();
        let (_, at) = (last.table.waiting_places().into_iter())
            .find(|(_, at)| matches!(at, Location::Pack { offset: 0, .. }))
            .unwrap();
        let Location::Pack { name, len, .. } = at else {
            unreachable!()
        };
        let mut table = TableRoot::clone(&last.table);
        let no = table.next_pack();
        let pack = Change::Pack {
            no,
            name,
            len: len as u64,
        };
        table.record(pack).unwrap();
        let segno = last.next_block / 512;
        let entry = Entry {
            held: 512,
            live: Live::first(1),
            at: Location::Pack {
                no,
                name,
                offset: 0,
                len,
            },
            dead: None,
        };
        table.record(Change::Add { segno, entry }).unwrap();
        let mut next = last.next();
        next.next_block = (segno + 1) * 512;
        next.blocks_in_use += 1;
        next.table = Arc::new(table);
        let log = ManifestLog::in_bucket(bucket.clone(), &keys);
        log.commit(&last, &next).unwrap();
        let (r, out) = report();
        assert_eq!(r, Err(Some(next.generation)), "{out}");
        let wrong = "WRONG PACK: packs 0 and 1 are the same object";
        assert!(out.contains(wrong), "{out}");
    }

    /// One commit that makes files and deletes them leaves segments in the table
    /// that were never stored.
    #[test]
    fn files_that_one_commit_made_and_deleted_are_no_damage() {
        let store = Arc::new(MemObjectStore::new());
        let (mut fs, _sink) =
            create_volume(store.clone(), "r", test_id("v"), "n", 1 << 20).unwrap();
        let name = |i| format!("f{i}");
        for i in 0..5000 {
            let f = fs.create(ROOT_INO, name(i).as_bytes(), 0o644, 0, 0);
            fs.write(f.unwrap(), 0, &[1; 4096]).unwrap();
        }
        (0..5000).for_each(|i| fs.unlink(ROOT_INO, name(i).as_bytes()).unwrap());
        fs.commit().unwrap();
        drop(fs);
        let keys = VolumeKeys::new("r", test_id("v")).unwrap();
        let status = check_in_bucket(store, "r", &keys, None, Orphans::Count, Duration::ZERO);
        assert_eq!(status, 0);
    }

    /// Its own objects are all there, but one of its parent is not.
    #[test]
    fn a_branch_that_lost_an_object_of_its_parent() {
        let store = Arc::new(MemObjectStore::new());
        let bucket: Arc<dyn Bucket> = store.clone();
        let (p, b) = (test_id("p"), test_id("b"));
        let (mut fs, _sink) = create_volume(store.clone(), "r", p, "n", 1 << 20).unwrap();
        for i in 0..2000 {
            let f = fs.create(ROOT_INO, format!("f{i}").as_bytes(), 0o644, 0, 0);
            fs.write(f.unwrap(), 0, &[1; 5000]).unwrap();
        }
        let snap = fs.snapshot_create(b"s").unwrap();
        let new = NewFork {
            name: b"b",
            uuid: b.0,
            ..Default::default()
        };
        let entry = fs.fork_add(snap, &new).unwrap().key;
        fs.commit().unwrap();
        let of_p = VolumeKeys::new("r", p).unwrap();
        let next = ManifestLog::in_bucket(bucket.clone(), &of_p)
            .head(0)
            .unwrap()
            .unwrap()
            .next_block
            / 512;
        drop(fs);
        let f = ForkPath {
            fork: b,
            parent: p,
            entry,
        };
        let used = first_use_as(&bucket, "r", &f, ("n", 1), &mut |_| panic!("it is there"));
        let Ok(FirstUse::Opened(used, volume)) = used else {
            panic!("not opened");
        };
        let m = volume.last_manifest();
        drop((used, volume));
        let keys = VolumeKeys::new("r", b).unwrap();
        let check = || {
            let mut out = Vec::new();
            let r = check_generation(&bucket, "r", &keys, None, Orphans::Count, &mut out);
            (r.is_ok(), out.join("\n"))
        };
        let (healthy, out) = check();
        assert!(healthy, "{out}");
        let lineage = m.lineage.as_ref().unwrap();
        let end = lineage.ancestors[0].end;
        assert!(end <= next && lineage.entry == entry);
        let line = format!(
            "lineage: inherited={} entry={} ancestors={p}:{end}\n",
            m.blocks_in_use, lineage.entry
        );
        assert!(out.contains(&line), "{out}");

        let segments: Vec<String> = (store.object_keys().into_iter())
            .filter(|k| k.contains("/seg/") || k.contains("/pack/"))
            .collect();
        // One with a tree: fsck does not read file data.
        let lost = segments.iter().filter(|key| {
            let object = store.get(key).unwrap().unwrap();
            store.delete(key).unwrap();
            let (healthy, out) = check();
            store.put(key, object).unwrap();
            assert!(
                healthy || out.contains(&format!("{key} is missing")),
                "{out}"
            );
            !healthy
        });
        assert!(lost.count() > 0);
        assert!(check().0);
    }

    /// A name, a junction and the uuid lead to the same volume, and none of
    /// them is looked for in the place of another.
    #[test]
    fn a_volume_is_found_by_all_that_lead_to_it() {
        let bucket: Arc<dyn Bucket> = Arc::new(MemObjectStore::new());
        let (a, b) = (test_id("va"), test_id("vb"));
        for id in [a, b] {
            create_volume(bucket.clone(), "r", id, "n", 1 << 20).unwrap();
        }
        names::claim(bucket.as_ref(), "r", "one", a).unwrap();
        let ns = churnfs_object::namespace::NamespaceLog::new(bucket.clone(), "r").unwrap();
        ns.add(&bucket, "r", "two", b).unwrap();
        let find = |volume: &str, cluster| {
            let uri = VolumeUri::parse(&format!("s3://b/r/{volume}")).unwrap();
            super::find(&bucket, &uri, cluster).map_err(|e| e.to_string())
        };
        assert_eq!(find("one", false), Ok(a));
        assert_eq!(find("two", true), Ok(b));
        for cluster in [false, true] {
            assert_eq!(find(&a.to_string(), cluster), Ok(a));
        }
        let e = find("two", false).unwrap_err();
        assert!(e.contains("give --cluster or its uuid"), "{e}");
        let e = find("one", true).unwrap_err();
        assert!(e.contains("no junction /one"), "{e}");
    }

    /// The newest manifest is fine, an older one is a copy of that of another
    /// volume.
    #[test]
    fn a_manifest_of_another_volume_is_damage() {
        let store = Arc::new(MemObjectStore::new());
        let bucket: Arc<dyn Bucket> = store.clone();
        let logs = ["v", "w"].map(|v| {
            let (mut fs, sink) =
                create_volume(store.clone(), "r", test_id(v), "n", 1 << 20).unwrap();
            fs.create(ROOT_INO, b"a", 0o644, 0, 0).unwrap();
            fs.commit().unwrap();
            let newest = sink.last_manifest().generation;
            let keys = VolumeKeys::new("r", test_id(v)).unwrap();
            (keys, newest - 1)
        });
        let (keys, gen) = &logs[0];
        let check = || {
            let mut out = Vec::new();
            let r = check_generation(&bucket, "r", keys, None, Orphans::Count, &mut out);
            (r.is_ok(), out.join("\n"))
        };
        assert!(check().0);
        let other = store.get(&logs[1].0.manifest(logs[1].1)).unwrap().unwrap();
        store.put(&keys.manifest(*gen), other).unwrap();
        let (healthy, out) = check();
        assert!(!healthy && out.contains("MANIFEST LOG BROKEN"), "{out}");
        assert!(
            out.contains(&format!("is of volume {}", test_id("w"))),
            "{out}"
        );
    }
}
