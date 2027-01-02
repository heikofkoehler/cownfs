//! A full object volume: see the shared module of churnfs-core.

#[path = "../../churnfs-core/tests/full_disk_common/mod.rs"]
mod full;

use std::sync::Arc;

use churnfs_core::engine::Fs;
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, open_volume, MemObjectStore};
use full::Reopen;

fn volume(blocks: u64) -> (Fs, Reopen) {
    let bucket = Arc::new(MemObjectStore::new());
    let (fs, _) = create_volume(bucket.clone(), "r", test_id("v"), "n1", blocks).unwrap();
    let reopen = move |fs| {
        drop(fs);
        open_volume(bucket.clone(), "r", test_id("v"), "n1")
            .unwrap()
            .0
    };
    (fs, Box::new(reopen))
}

#[test]
fn a_deleted_file_gives_all_its_blocks_back() {
    let (fs, reopen) = volume(64 << 8);
    full::a_deleted_file_gives_all_its_blocks_back(fs, reopen);
}

#[test]
fn a_rename_replaces_a_large_file_or_leaves_both() {
    let (fs, reopen) = volume(64 << 8);
    full::a_rename_replaces_a_large_file_or_leaves_both(fs, reopen);
}

#[test]
fn a_symlink_fits_or_does_not_exist() {
    let (fs, reopen) = volume(1024);
    full::a_symlink_fits_or_does_not_exist(fs, reopen);
}

#[test]
fn a_refused_attribute_costs_no_other() {
    let (fs, reopen) = volume(1024);
    full::a_refused_attribute_costs_no_other(fs, reopen);
}

#[test]
fn attributes_of_a_deleted_file_stay_away() {
    let (fs, reopen) = volume(1024);
    full::attributes_of_a_deleted_file_stay_away(fs, reopen);
}

/// Another size than on an image, so that other counts are met.
#[test]
fn it_can_be_emptied() {
    for kind in full::KINDS {
        full::a_full_disk_can_be_emptied(kind, &mut volume, &[270]);
    }
}
