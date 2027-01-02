//! churnfs-mkfs: format a churnfs image (root directory only), or create
//! an object volume when given `s3://bucket/[root/]volume` (`--size` is
//! then the volume's logical size; credentials come from the AWS_*
//! environment variables). `--junction NAME` also adds the volume to the
//! cluster namespace under the URI's root, at `/NAME` (plan phase 4).
//! `--split-from VOLUME --path DIR` fills the new volume with a copy of
//! directory DIR of volume VOLUME under the same root (plan phase 5c).

use std::path::PathBuf;

use churnfs_core::engine::{Fs, FsError};
use churnfs_object::VolumeUri;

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

const USAGE: &str =
    "usage: churnfs-mkfs [--size 1G] IMAGE|s3://BUCKET/[ROOT/]VOLUME [--junction NAME] \
     [--split-from VOLUME --path DIR]";

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args[1..].iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return;
    }
    let mut size = 1024u64.pow(3); // default 1 GiB
    let mut image: Option<String> = None;
    let mut junction: Option<String> = None;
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
            "--junction" => {
                i += 1;
                junction = Some(args.get(i).cloned().unwrap_or_else(|| {
                    eprintln!("--junction needs a name");
                    std::process::exit(2);
                }));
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
        std::process::exit(make_volume(&image, blocks, junction.as_deref(), split));
    }
    if split.is_some() {
        eprintln!("--split-from needs an s3:// volume");
        std::process::exit(2);
    }
    if junction.is_some() {
        eprintln!("--junction needs an s3:// volume");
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
fn make_volume(
    uri: &str,
    blocks: u64,
    junction: Option<&str>,
    split: Option<(String, String)>,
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
            eprintln!("connect {uri}: {e}");
            return 1;
        }
    };
    // With a handle that does not repeat requests, so that it ends in time.
    let limits = churnfs_object::LivenessPolicy::default().limits();
    let checked = churnfs_object::uri::connect_with(&parsed, &limits).and_then(|b| {
        churnfs_object::check_conditional_writes(b.as_ref(), &parsed.root, CHECK_PATIENCE)
    });
    if let Err(e) = checked {
        eprintln!("{uri}: {e}");
        return 1;
    }
    let created = match &split {
        None => churnfs_object::create_volume(
            bucket.clone(),
            &parsed.root,
            &parsed.volume,
            "mkfs",
            blocks,
        ),
        Some((src, path)) => churnfs_object::split::split_volume(
            bucket.clone(),
            &parsed.root,
            src,
            path,
            &parsed.volume,
            "mkfs",
            blocks,
        )
        .map(|(fs, sink, st)| {
            println!(
                "split {src}:{path} (generation {}): {} dirs, {} files, {} symlinks, {} hard links, {} bytes",
                st.source_generation, st.dirs, st.files, st.symlinks, st.hardlinks, st.bytes
            );
            (fs, sink)
        }),
    };
    let code = report_created(&parsed, blocks, created);
    if code != 0 {
        return code;
    }
    if let Some(name) = junction {
        let added = churnfs_object::namespace::NamespaceLog::new(bucket.clone(), &parsed.root)
            .and_then(|ns| ns.add(&bucket, &parsed.root, name, &parsed.volume));
        match added {
            Ok(ns) => println!(
                "junction /{name} -> {} (namespace generation {})",
                parsed.volume, ns.generation
            ),
            Err(e) => {
                eprintln!("add junction /{name}: {e}");
                return 1;
            }
        }
    }
    0
}

fn report_created(
    parsed: &VolumeUri,
    blocks: u64,
    created: Result<
        (Fs, std::sync::Arc<churnfs_object::ObjectVolume>),
        churnfs_core::engine::FsError,
    >,
) -> i32 {
    match created {
        Ok((fs, sink)) => {
            let m = sink.last_manifest();
            println!(
                "created volume {parsed}: logical size {} blocks ({} MiB), uuid={}, generation={}, epoch={}",
                blocks,
                blocks * 4096 / 1024 / 1024,
                hex_uuid(&fs.uuid()),
                m.generation,
                m.epoch,
            );
            0
        }
        Err(churnfs_core::engine::FsError::AlreadyExists) => {
            eprintln!("{parsed}: volume already exists");
            1
        }
        Err(e) => {
            eprintln!("create {parsed}: {e}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::parse_size;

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
