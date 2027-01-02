//! churnfs-mkfs: format a churnfs image (root directory only), or create
//! an object volume when given `s3://bucket/[root/]volume` (`--size` is
//! then the volume's logical size; credentials come from the AWS_*
//! environment variables). The volume gets a random uuid, which its keys
//! have, and then the name VOLUME. With `--cluster` the name is its junction
//! `/VOLUME` in the cluster whose root the URI has; without, it is the object
//! `names/VOLUME` (see `churnfs_object::names`).
//! `--split-from VOLUME --path DIR` fills the new volume with a copy of
//! directory DIR of volume VOLUME, a name of the same kind or a uuid.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use churnfs_core::engine::{Fs, FsError};
use churnfs_object::names::{self, Claim};
use churnfs_object::namespace::NamespaceLog;
use churnfs_object::{Bucket, VolumeId, VolumeRef, VolumeUri};

fn parse_size(s: &str) -> Result<u64, String> {
    let (num, mult) = match s.chars().last() {
        Some('K') | Some('k') => (&s[..s.len() - 1], 1024u64),
        Some('M') | Some('m') => (&s[..s.len() - 1], 1024u64.pow(2)),
        Some('G') | Some('g') => (&s[..s.len() - 1], 1024u64.pow(3)),
        Some('T') | Some('t') => (&s[..s.len() - 1], 1024u64.pow(4)),
        _ => (s, 1),
    };
    let n = num.parse::<u64>().map_err(|_| format!("bad size: {s}"))?;
    n.checked_mul(mult)
        .ok_or_else(|| format!("size too large: {s}"))
}

fn hex_uuid(uuid: &[u8; 16]) -> String {
    uuid.iter().map(|b| format!("{b:02x}")).collect()
}

const USAGE: &str = "usage: churnfs-mkfs [--size 1G] IMAGE | churnfs-mkfs [--size 1G] [--cluster] \
     [--split-from VOLUME --path DIR] s3://BUCKET/[ROOT/]VOLUME";

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args[1..].iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return;
    }
    let mut size = 1024u64.pow(3); // default 1 GiB
    let mut image: Option<String> = None;
    let mut cluster = false;
    let mut split_from: Option<String> = None;
    let mut split_path: Option<String> = None;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--size" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("--size needs a value");
                    std::process::exit(2);
                }
                size = parse_size(&args[i]).unwrap_or_else(|e| {
                    eprintln!("{e}");
                    std::process::exit(2);
                });
            }
            a if a.starts_with("--size=") => {
                size = parse_size(&a["--size=".len()..]).unwrap_or_else(|e| {
                    eprintln!("{e}");
                    std::process::exit(2);
                });
            }
            "--cluster" => cluster = true,
            a if a == "--junction" || a.starts_with("--junction=") => {
                eprintln!(
                    "--junction is gone: churnfs-mkfs --cluster s3://b/ns/NAME makes the volume \
                     and its junction /NAME"
                );
                std::process::exit(2);
            }
            "--split-from" | "--path" => {
                let flag = args[i].clone();
                i += 1;
                let v = args.get(i).cloned().unwrap_or_else(|| {
                    eprintln!("{flag} needs a value");
                    std::process::exit(2);
                });
                if flag == "--path" {
                    split_path = Some(v);
                } else {
                    split_from = Some(v);
                }
            }
            other if other.starts_with('-') => {
                eprintln!("unknown argument: {other}\n{USAGE}");
                std::process::exit(2);
            }
            other => image = Some(other.to_string()),
        }
        i += 1;
    }
    let image = image.unwrap_or_else(|| {
        eprintln!("{USAGE}");
        std::process::exit(2);
    });

    // Less would hold a few small files at most: a part of the space is kept
    // for deletes.
    if size % 4096 != 0 || size < 1024 * 1024 {
        eprintln!("size must be a multiple of 4K and at least 1M");
        std::process::exit(2);
    }
    let blocks = size / 4096;
    let split = match (split_from, split_path) {
        (Some(v), Some(p)) => Some((v, p)),
        (None, None) => None,
        _ => {
            eprintln!("--split-from and --path go together");
            std::process::exit(2);
        }
    };
    if VolumeUri::is_volume_uri(&image) {
        std::process::exit(make_volume(&image, blocks, cluster, split));
    }
    if split.is_some() {
        eprintln!("--split-from needs an s3:// volume");
        std::process::exit(2);
    }
    if cluster {
        eprintln!("--cluster needs an s3:// volume");
        std::process::exit(2);
    }
    if PathBuf::from(&image).exists() {
        eprintln!("{image}: already exists");
        std::process::exit(1);
    }

    match Fs::format(&PathBuf::from(&image), blocks) {
        Ok(fs) => println!(
            "formatted {image}: {} blocks ({} MiB), uuid={}, generation={}",
            fs.block_count(),
            fs.block_count() * 4096 / 1024 / 1024,
            hex_uuid(&fs.uuid()),
            fs.generation(),
        ),
        Err(e) => {
            eprintln!("format {image}: {e}");
            // Neither was there before, unless another program makes the
            // same image right now.
            if !matches!(e, FsError::Locked(_)) {
                let _ = std::fs::remove_file(&image);
                let _ = std::fs::remove_file(format!("{image}.lock"));
            }
            std::process::exit(1);
        }
    }
}

/// For how long a store may not answer before mkfs gives up.
const CHECK_PATIENCE: std::time::Duration = std::time::Duration::from_secs(15);

/// Create the object volume `uri`; returns the exit code.
fn make_volume(uri: &str, blocks: u64, cluster: bool, split: Option<(String, String)>) -> i32 {
    let wrong = |e: io::Error| {
        eprintln!("{e}");
        2
    };
    let parsed = match VolumeUri::parse(uri) {
        Ok(u) => u,
        Err(e) => return wrong(e),
    };
    let VolumeRef::Name(name) = &parsed.volume else {
        eprintln!("{uri}: a new volume gets its uuid by itself: give a name");
        return 2;
    };
    let split = match split.map(|(src, path)| Ok((VolumeRef::parse(&src)?, path))) {
        None => None,
        Some(Ok(s)) => Some(s),
        Some(Err(e)) => return wrong(e),
    };
    let bucket = match churnfs_object::uri::connect(&parsed) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("connect {uri}: {e}");
            return 1;
        }
    };
    let failed = |e: io::Error| {
        eprintln!("{uri}: {e}");
        1
    };
    // With a handle that does not repeat requests, so that it ends in time.
    let limits = churnfs_object::LivenessPolicy::default().limits();
    let checked = churnfs_object::uri::connect_with(&parsed, &limits).and_then(|b| {
        churnfs_object::check_conditional_writes(b.as_ref(), &parsed.root, CHECK_PATIENCE)
    });
    if let Err(e) = checked {
        return failed(e);
    }
    make_in_bucket(&bucket, &parsed, name, blocks, cluster, split)
}

/// The volume is made first, whole, and then gets its name: a name never leads
/// to nothing.
fn make_in_bucket(
    bucket: &Arc<dyn Bucket>,
    uri: &VolumeUri,
    name: &str,
    blocks: u64,
    cluster: bool,
    split: Option<(VolumeRef, String)>,
) -> i32 {
    let failed = |e: io::Error| {
        eprintln!("{uri}: {e}");
        1
    };
    let root = &uri.root;
    let table = match cluster.then(|| NamespaceLog::new(bucket.clone(), root)) {
        None => None,
        Some(Ok(t)) => Some(t),
        Some(Err(e)) => return failed(e),
    };
    let taken = match &table {
        Some(t) => t.table().map(|t| t.by_name(name.as_bytes()).is_some()),
        None => match names::look_up(bucket.as_ref(), root, name) {
            Ok(None) => names::refuse_old_volume(bucket.as_ref(), root, name).map(|()| false),
            found => found.map(|_| true),
        },
    };
    match taken {
        Ok(false) => {}
        Ok(true) => return report_taken(uri),
        Err(e) => return failed(e),
    }
    let id = match VolumeId::random() {
        Ok(id) => id,
        Err(e) => return failed(e),
    };
    let created = match &split {
        None => churnfs_object::create_volume(bucket.clone(), root, id, "mkfs", blocks),
        Some((src, path)) => {
            let from = match cluster {
                true => names::resolve_junction(bucket, root, src),
                false => names::resolve(bucket.as_ref(), root, src),
            };
            let from = match from {
                Ok(from) => from,
                Err(e) => return failed(e),
            };
            churnfs_object::split::split_volume(
                bucket.clone(), root, from, path, id, "mkfs", blocks,
            )
            .map(|(fs, sink, st)| {
                println!(
                    "split {src}:{path} (generation {}): {} dirs, {} files, {} symlinks, {} hard links, {} bytes",
                    st.source_generation, st.dirs, st.files, st.symlinks, st.hardlinks, st.bytes
                );
                (fs, sink)
            })
        }
    };
    let (_fs, sink) = match created {
        Ok(v) => v,
        Err(e) => {
            eprintln!("create {uri}: {e}");
            return 1;
        }
    };
    // The namespace generation with the junction, if there is one.
    let named = match &table {
        None => names::claim(bucket.as_ref(), root, name, id).map(|c| (c == Claim::Ours, None)),
        Some(t) => match t.add(bucket, root, name, id) {
            Ok(ns) => Ok((true, Some(ns.generation))),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok((false, None)),
            Err(e) => Err(e),
        },
    };
    let junction = match named {
        Ok((true, junction)) => junction,
        Ok((false, _)) => {
            eprintln!("volume {id} was made, but another one got the name first: it stays unused");
            return report_taken(uri);
        }
        Err(e) => {
            let option = if cluster { "--cluster " } else { "" };
            eprintln!(
                "volume {id} was made, but it is not known whether it has the name {name}: run \
                 churnfs-fsck {option}{uri} to see ({e})"
            );
            return 1;
        }
    };
    let m = sink.last_manifest();
    println!(
        "created volume {uri}: logical size {} blocks ({} MiB), uuid={id}, generation={}, epoch={}",
        blocks,
        blocks * 4096 / 1024 / 1024,
        m.generation,
        m.epoch,
    );
    if let Some(generation) = junction {
        println!("junction /{name} -> {id} (namespace generation {generation})");
    }
    0
}

fn report_taken(uri: &VolumeUri) -> i32 {
    eprintln!("{uri}: volume already exists");
    1
}

#[cfg(test)]
mod tests {
    use super::*;
    use churnfs_core::engine::ROOT_INO;
    use churnfs_object::{open_volume, BucketOp, Fault, FaultBucket, MemObjectStore};

    type Split<'a> = Option<(&'a str, &'a str)>;

    fn make(store: Arc<dyn Bucket>, name: &str, cluster: bool, split: Split) -> i32 {
        let uri = VolumeUri::parse(&format!("s3://b/r/{name}")).unwrap();
        let split = split.map(|(v, p)| (VolumeRef::parse(v).unwrap(), p.to_string()));
        make_in_bucket(&store, &uri, name, 1 << 16, cluster, split)
    }

    fn find(store: &Arc<MemObjectStore>, name: &str, cluster: bool) -> Option<VolumeId> {
        let bucket: Arc<dyn Bucket> = store.clone();
        if !cluster {
            return names::look_up(store.as_ref(), "r", name).unwrap();
        }
        let table = NamespaceLog::new(bucket, "r").unwrap().table().unwrap();
        table.by_name(name.as_bytes()).map(|j| j.uuid)
    }

    fn volumes(store: &MemObjectStore) -> usize {
        let keys = store.object_keys();
        let ids = keys.iter().filter_map(|k| k.strip_prefix("r/vol/"));
        let ids = ids.filter_map(|k| k.split('/').next());
        ids.collect::<std::collections::BTreeSet<_>>().len()
    }

    /// mkfs ends with an error at each of its requests in turn: before or after
    /// the store has seen it. Whatever is there, the name leads to a whole
    /// volume or to none, and the next mkfs can go on.
    #[test]
    fn a_create_that_dies() {
        let writes = [BucketOp::PutCreate, BucketOp::Put, BucketOp::PutIfMatch];
        let reads = [BucketOp::Get, BucketOp::List, BucketOp::Head];
        let mut named = [0, 0];
        for split in [None, Some(("src", "/d"))] {
            for cluster in [false, true] {
                for op in writes.into_iter().chain(reads) {
                    for fault in [Fault::Before, Fault::After] {
                        for nth in 1.. {
                            let store = Arc::new(MemObjectStore::new());
                            assert_eq!(make(store.clone(), "src", cluster, None), 0);
                            let src = find(&store, "src", cluster).unwrap();
                            let (mut fs, _) = open_volume(store.clone(), "r", src, "n").unwrap();
                            let d = fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
                            fs.create(d, b"f", 0o644, 0, 0).unwrap();
                            fs.commit().unwrap();
                            drop(fs);

                            let net = Arc::new(FaultBucket::new(store.clone()));
                            net.fail_nth(op, "", nth, fault);
                            // The same one is not tried again.
                            net.fail_nth(op, "", nth + 1, fault);
                            let code = make(net.clone(), "vol", cluster, split);
                            let what = format!("{split:?} {cluster} {op:?} {fault:?} {nth}");
                            let found = find(&store, "vol", cluster);
                            assert!(code != 0 || found.is_some(), "{what}");
                            if let Some(id) = found {
                                let (fs, _) = open_volume(store.clone(), "r", id, "n").unwrap();
                                fs.check().unwrap();
                                let whole =
                                    split.is_none() || fs.lookup(ROOT_INO, b"f").unwrap().is_some();
                                assert!(whole, "{what}");
                            }
                            let last = net.calls(op) < nth as u64;
                            named[usize::from(found.is_some())] += 1;
                            let again = make(store.clone(), "vol", cluster, split);
                            assert_eq!(again, i32::from(found.is_some()), "{what}");
                            let now = find(&store, "vol", cluster);
                            assert!(now.is_some() && (found.is_none() || now == found));
                            if last {
                                assert_eq!(code, 0, "{what}");
                                break;
                            }
                        }
                    }
                }
            }
        }
        assert!(named[0] > 10 && named[1] > 10, "{named:?}");
    }

    /// Nothing is written if the name is taken, by a volume of this version or
    /// an earlier one.
    #[test]
    fn a_name_in_use_is_refused() {
        for cluster in [false, true] {
            let store = Arc::new(MemObjectStore::new());
            assert_eq!(make(store.clone(), "vol", cluster, None), 0);
            // The same name in the other place is another one.
            assert_eq!(make(store.clone(), "vol", !cluster, None), 0);
            assert_eq!(volumes(&store), 2);
            let before = store.object_keys();
            assert_eq!(make(store.clone(), "vol", cluster, None), 1);
            assert_eq!(make(store.clone(), "new", cluster, Some(("no", "/"))), 1);
            assert_eq!(store.object_keys(), before);
        }
        let old = [
            "r/vol/vol/manifest/00000000000000000009",
            "r/cluster/ns/00000000000000000001",
        ];
        for (cluster, key) in [(false, old[0]), (true, old[1])] {
            let store = Arc::new(MemObjectStore::new());
            store.put(key, b"cowns1 1\n".to_vec()).unwrap();
            assert_eq!(make(store.clone(), "vol", cluster, None), 1);
            assert_eq!(store.object_keys(), [key]);
        }
    }

    /// A name that was given back is free for a volume with another uuid.
    #[test]
    fn a_free_name_is_taken() {
        let store = Arc::new(MemObjectStore::new());
        assert_eq!(make(store.clone(), "vol", false, None), 0);
        let first = find(&store, "vol", false).unwrap();
        names::release(store.as_ref(), "r", "vol", first).unwrap();
        assert_eq!(make(store.clone(), "vol", false, None), 0);
        assert_ne!(find(&store, "vol", false).unwrap(), first);
        assert_eq!(volumes(&store), 2, "the first volume is left alone");
    }

    /// The source of a split is a name of the same kind, or a uuid.
    #[test]
    fn a_split_finds_its_source() {
        let store = Arc::new(MemObjectStore::new());
        assert_eq!(make(store.clone(), "src", false, None), 0);
        let src = find(&store, "src", false).unwrap();
        let (mut fs, _) = open_volume(store.clone(), "r", src, "n").unwrap();
        fs.mkdir(ROOT_INO, b"d", 0o755, 0, 0).unwrap();
        fs.commit().unwrap();
        let id = src.to_string();
        assert_eq!(make(store.clone(), "one", false, Some(("src", "/d"))), 0);
        assert_eq!(make(store.clone(), "two", true, Some((&id, "/d"))), 0);
        assert_eq!(make(store.clone(), "three", true, Some(("src", "/d"))), 1);
    }

    #[test]
    fn parse_size_suffixes() {
        assert_eq!(parse_size("4096"), Ok(4096));
        assert_eq!(parse_size("64K"), Ok(64 << 10));
        assert_eq!(parse_size("256m"), Ok(256 << 20));
        assert_eq!(parse_size("1G"), Ok(1 << 30));
        assert_eq!(parse_size("1T"), Ok(1 << 40));
        assert_eq!(parse_size("1t"), Ok(1 << 40));
    }

    #[test]
    fn parse_size_overflow_is_an_error() {
        // 2^24 T and 2^34 G are both 2^64.
        for s in ["16777216T", "17179869184G"] {
            let e = parse_size(s).unwrap_err();
            assert!(e.contains("too large"), "{s}: {e}");
        }
    }

    #[test]
    fn parse_size_rejects_garbage() {
        for s in ["", "T", "1X", "-1G"] {
            assert_eq!(parse_size(s), Err(format!("bad size: {s}")));
        }
    }
}
