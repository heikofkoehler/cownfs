//! A full image: see the shared module. That every change needs no more
//! space than it asks for is tested in `src/engine/full_disk.rs`.

#[path = "full_disk_common/mod.rs"]
mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use churnfs_core::block::BlockDevice;
use churnfs_core::engine::Fs;
use churnfs_core::{Block, BLOCK_SIZE};
use common::{Full, Reopen};

struct Disk(u64, Mutex<HashMap<u64, Block>>);

impl BlockDevice for Disk {
    fn block_count(&self) -> u64 {
        self.0
    }
    fn read_block(&self, n: u64, buf: &mut Block) -> std::io::Result<()> {
        let blocks = self.1.lock().unwrap();
        *buf = blocks.get(&n).copied().unwrap_or([0; BLOCK_SIZE]);
        Ok(())
    }
    fn write_block(&self, n: u64, buf: &Block) -> std::io::Result<()> {
        self.1.lock().unwrap().insert(n, *buf);
        Ok(())
    }
    fn sync(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn image(blocks: u64) -> (Fs, Reopen) {
    let disk = Arc::new(Disk(blocks, Default::default()));
    let fs = Fs::format_on(disk.clone(), blocks).unwrap();
    let reopen = move |fs| {
        drop(fs);
        Fs::open_on(disk.clone()).unwrap()
    };
    (fs, Box::new(reopen))
}

#[test]
fn a_deleted_file_gives_all_its_blocks_back() {
    let (fs, reopen) = image(64 << 8);
    common::a_deleted_file_gives_all_its_blocks_back(fs, reopen);
}

#[test]
fn a_rename_replaces_a_large_file_or_leaves_both() {
    let (fs, reopen) = image(64 << 8);
    common::a_rename_replaces_a_large_file_or_leaves_both(fs, reopen);
}

#[test]
fn a_symlink_fits_or_does_not_exist() {
    let (fs, reopen) = image(1024);
    common::a_symlink_fits_or_does_not_exist(fs, reopen);
}

#[test]
fn a_refused_attribute_costs_no_other() {
    let (fs, reopen) = image(1024);
    common::a_refused_attribute_costs_no_other(fs, reopen);
}

#[test]
fn attributes_of_a_deleted_file_stay_away() {
    let (fs, reopen) = image(1024);
    common::attributes_of_a_deleted_file_stay_away(fs, reopen);
}

/// From the smallest size of churnfs-mkfs on.
const SIZES: [u64; 3] = [256, 300, 1000];

#[test]
fn full_of_data_it_can_be_emptied() {
    common::a_full_disk_can_be_emptied(Full::Data, &mut image, &SIZES);
}

#[test]
fn full_of_names_it_can_be_emptied() {
    common::a_full_disk_can_be_emptied(Full::Names, &mut image, &SIZES);
}

#[test]
fn full_of_snapshots_it_can_be_emptied() {
    common::a_full_disk_can_be_emptied(Full::Snapshots, &mut image, &SIZES);
}

#[test]
fn full_of_attributes_it_can_be_emptied() {
    common::a_full_disk_can_be_emptied(Full::Attributes, &mut image, &SIZES);
}

#[test]
fn full_of_everything_it_can_be_emptied() {
    common::a_full_disk_can_be_emptied(Full::All, &mut image, &SIZES);
}
