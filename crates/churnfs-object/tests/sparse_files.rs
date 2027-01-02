//! Sparse files up to the maximum size on an object volume: see the shared
//! module of churnfs-core.

#[path = "../../churnfs-core/tests/sparse_common/mod.rs"]
mod sparse;

mod common;

use churnfs_core::engine::Fs;
use churnfs_object::keys::test_id;
use churnfs_object::{create_volume, open_volume, Bucket};
use sparse::Reopen;
use std::sync::Arc;

fn volume(bucket: Arc<dyn Bucket>, root: &str) -> (Fs, Reopen) {
    let (fs, _) = create_volume(bucket.clone(), root, test_id("v"), "n1", 1 << 20).unwrap();
    let root = root.to_string();
    let reopen = move |fs| {
        drop(fs);
        open_volume(bucket.clone(), &root, test_id("v"), "n1")
            .unwrap()
            .0
    };
    (fs, Box::new(reopen))
}

#[test]
fn huge_file_goes_quickly() {
    common::on_each_store("sparse-huge", |bucket, root| {
        let (fs, reopen) = volume(bucket(), root);
        sparse::in_time(|| sparse::huge_file_goes_quickly(fs, reopen));
    });
}

#[test]
fn deletes_leave_nothing_behind() {
    common::on_each_store("sparse-deletes", |bucket, root| {
        let (fs, reopen) = volume(bucket(), root);
        sparse::deletes_leave_nothing_behind(fs, reopen);
    });
}

#[test]
fn snapshot_keeps_the_blocks() {
    common::on_each_store("sparse-snapshot", |bucket, root| {
        let (fs, reopen) = volume(bucket(), root);
        sparse::in_time(|| sparse::snapshot_keeps_the_blocks(fs, reopen));
    });
}

#[test]
fn random_steps_match_a_model() {
    common::on_each_store("sparse-model", |bucket, root| {
        let (fs, reopen) = volume(bucket(), root);
        sparse::in_time(|| sparse::random_steps_match_a_model(fs, reopen, 1500));
    });
}

#[test]
fn limit() {
    common::on_each_store("sparse-limit", |bucket, root| {
        sparse::limit(volume(bucket(), root).0);
    });
}
