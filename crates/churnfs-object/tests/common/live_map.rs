//! The comparison of the segment table with all trees of a volume. The
//! compaction keeps what the table has as live and does not look further, so
//! this is what finds a table that is wrong: the tests of everything that
//! compacts call it, before and after.

use std::sync::Arc;

use churnfs_core::engine::{CheckReport, FsError};
use churnfs_object::keys::test_id;
use churnfs_object::{open_volume_read_only, Bucket};

/// Compare the newest generation block by block: what the table has as live
/// must be exactly what some tree reaches or what waits to be released.
pub fn check_live_map(
    bucket: Arc<dyn Bucket>,
    root: &str,
    vol: &str,
) -> Result<CheckReport, FsError> {
    let (fs, _) = open_volume_read_only(bucket, root, test_id(vol), None)?;
    fs.check()
}

pub fn assert_live_map(bucket: Arc<dyn Bucket>, root: &str, vol: &str) {
    if let Err(e) = check_live_map(bucket, root, vol) {
        panic!("the segment table of {vol} is wrong: {e}");
    }
}
