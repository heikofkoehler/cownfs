//! C2: paged readdir.

use churnfs_core::engine::{Fs, Listed, ROOT_INO};
use std::sync::atomic::{AtomicU64, Ordering};

static CTR: AtomicU64 = AtomicU64::new(0);

fn test_image() -> std::path::PathBuf {
    let n = CTR.fetch_add(1, Ordering::SeqCst);
    let img = std::env::temp_dir().join(format!("churnfs-paged-{n}.img"));
    let _ = std::fs::remove_file(&img);
    let mut fs = Fs::format(&img, 8192).unwrap();
    fs.commit().unwrap();
    drop(fs);
    img
}

#[test]
fn readdir_paged_iterates_all() {
    let img = test_image();
    let mut fs = Fs::open(&img).unwrap();
    // Create 100 files.
    for i in 0..100 {
        fs.create(ROOT_INO, format!("f{i:03}").as_bytes(), 0o644, 0, 0)
            .unwrap();
    }
    fs.commit().unwrap();

    // Page through with limit 10.
    let mut all: Vec<Listed> = Vec::new();
    loop {
        let after = all.last().map_or(0, |e| e.cookie);
        let (entries, has_more) = fs.readdir_paged(ROOT_INO, after, 10).unwrap();
        assert!(entries.iter().all(|e| e.cookie > after.max(2)));
        all.extend(entries);
        if !has_more {
            break;
        }
        // Safety: prevent infinite loop.
        if all.len() > 1000 {
            panic!("too many entries");
        }
    }
    assert_eq!(all.len(), 100, "should get all 100 files via paging");
    assert!(all.windows(2).all(|w| w[0].cookie < w[1].cookie));
    let mut names: Vec<_> = all.into_iter().map(|e| e.name).collect();
    names.sort();
    for (i, name) in names.iter().enumerate() {
        assert_eq!(name, &format!("f{i:03}").as_bytes().to_vec());
    }
    let _ = std::fs::remove_file(&img);
}

/// The entry that a page ended with is gone when the next one is read: the
/// listing goes on behind it.
#[test]
fn a_page_after_a_removed_entry() {
    let img = test_image();
    let mut fs = Fs::open(&img).unwrap();
    for i in 0..40 {
        fs.create(ROOT_INO, format!("f{i:03}").as_bytes(), 0o644, 0, 0)
            .unwrap();
    }
    let snap = fs.snapshot_create(b"s").unwrap();
    let (all, more) = fs.readdir_paged(ROOT_INO, 0, 100).unwrap();
    assert!(all.len() == 40 && !more);
    let (page, more) = fs.readdir_paged(ROOT_INO, 0, 10).unwrap();
    assert!(page == all[..10] && more);
    fs.unlink(ROOT_INO, &all[9].name).unwrap();
    let (page, more) = fs.readdir_paged(ROOT_INO, all[9].cookie, 10).unwrap();
    assert!(page == all[10..20] && more);
    // The snapshot still has it.
    let mut found: Vec<Listed> = Vec::new();
    loop {
        let after = found.last().map_or(0, |e| e.cookie);
        let (page, more) = fs.snapshot_readdir_paged(snap, ROOT_INO, after, 7).unwrap();
        found.extend(page);
        if !more {
            break;
        }
    }
    assert_eq!(found, all);
    drop(fs);
    let _ = std::fs::remove_file(&img);
}
