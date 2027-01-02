//! `Fs::ticket_for_state` names the commit that has all that the `Fs` shows,
//! and none if that is durable. `Fs::ticket_for_snapshots` does the same for the
//! snapshots alone.

use churnfs_core::engine::{FaultPoint, Fs, ROOT_INO};
use churnfs_core::txg::Synced;
use std::time::Duration;

struct Image(std::path::PathBuf);

impl Image {
    fn new(name: &str) -> (Image, Fs) {
        let file = format!("churnfs-ticket-{name}-{}.img", std::process::id());
        let img = Image(std::env::temp_dir().join(file));
        let _ = std::fs::remove_file(&img.0);
        let fs = Fs::format(&img.0, 4096).unwrap();
        (img, fs)
    }
}

impl Drop for Image {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_file(format!("{}.lock", self.0.display()));
    }
}

fn make(fs: &mut Fs, name: &str) -> u64 {
    fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap()
}

fn durable(fs: &Fs, id: u64) -> bool {
    fs.txg().wait_for(id, Duration::ZERO) == Synced::Yes
}

#[test]
fn a_ticket_stands_for_all_that_is_shown() {
    let (img, mut fs) = Image::new("all");
    assert_eq!(fs.ticket_for_state(), None, "a new image");
    let a = make(&mut fs, "a");
    let id = fs.ticket_for_state().unwrap();
    assert!(!durable(&fs, id));
    fs.commit().unwrap();
    assert!(durable(&fs, id));
    assert_eq!(fs.ticket_for_state(), None, "committed");
    // Reads, and a change that fails, leave nothing to wait for.
    fs.getattr(a).unwrap();
    fs.readdir(ROOT_INO).unwrap();
    assert!(fs.mkdir(ROOT_INO, b"a", 0o755, 0, 0).is_err());
    assert_eq!(fs.ticket_for_state(), None, "nothing new");

    // Not in a tree, but in the data: counts as well.
    fs.write(a, 0, b"data").unwrap();
    let id = fs.ticket_for_state().unwrap();
    fs.commit().unwrap();
    assert!(durable(&fs, id));
    drop(fs);

    let mut fs = Fs::open(&img.0).unwrap();
    assert_eq!(fs.ticket_for_state(), None, "opened");
    make(&mut fs, "b");
    assert!(fs.ticket_for_state().is_some());
    fs.commit().unwrap();
    drop(fs);
    let fs = Fs::open_read_only(&img.0).unwrap();
    assert_eq!(fs.ticket_for_state(), None, "read-only");
}

/// While a commit is written, its changes need no other one. A change made
/// meanwhile does.
#[test]
fn a_ticket_during_a_commit() {
    let (_img, mut fs) = Image::new("during");
    make(&mut fs, "a");
    let first = fs.ticket_for_state().unwrap();
    let flying = fs.prepare_sync().unwrap().unwrap();
    assert_eq!(fs.ticket_for_state(), Some(first));
    assert!(!fs.txg().is_dirty(), "this asked for another commit");
    make(&mut fs, "b");
    let second = fs.ticket_for_state().unwrap();
    assert!(second > first);
    fs.write_sync(&flying).unwrap();
    fs.finish_sync(flying).unwrap();
    assert!(durable(&fs, first) && !durable(&fs, second));
    let third = fs.ticket_for_state().unwrap();
    fs.commit().unwrap();
    assert!(durable(&fs, second) && durable(&fs, third));
    assert_eq!(fs.ticket_for_state(), None);
}

/// A failed commit leaves its changes to a later one, whether it failed
/// before or after it was staged.
#[test]
fn a_ticket_after_a_failed_commit() {
    for point in [FaultPoint::AfterFlush, FaultPoint::AfterSlotWrite] {
        let (_img, mut fs) = Image::new(&format!("failed-{point:?}"));
        make(&mut fs, "a");
        let id = fs.ticket_for_state().unwrap();
        fs.set_fault_point(point);
        let e = fs.commit().unwrap_err();
        // As the background thread does.
        fs.txg().set_error(e.to_string());
        let again = fs.ticket_for_state().expect("nothing is durable");
        assert!(!durable(&fs, id) && !durable(&fs, again), "{point:?}");
        // The ticket asks for the next try, also if that one is staged.
        assert!(fs.txg().is_dirty(), "{point:?}");
        fs.commit().unwrap();
        assert!(durable(&fs, id) && durable(&fs, again), "{point:?}");
        assert_eq!(fs.ticket_for_state(), None, "{point:?}");
    }
}

/// What others write before, during and after the commit with a snapshot is not
/// waited for.
#[test]
fn a_ticket_for_the_snapshots_alone() {
    let (_img, mut fs) = Image::new("snapshots");
    make(&mut fs, "a");
    assert_eq!(fs.ticket_for_snapshots(), None, "a file is no snapshot");
    assert!(!fs.txg().is_dirty(), "this asked for a commit");
    let earlier = fs.prepare_sync().unwrap().unwrap();

    // The commit under way does not have it.
    let snap = fs.snapshot_create(b"s").unwrap();
    let id = fs.ticket_for_snapshots().unwrap();
    assert!(fs.txg().is_dirty(), "nobody asked for the commit");
    fs.write_sync(&earlier).unwrap();
    fs.finish_sync(earlier).unwrap();
    assert!(!durable(&fs, id));
    assert!(fs.ticket_for_snapshots().is_some());

    let flying = fs.prepare_sync().unwrap().unwrap();
    make(&mut fs, "b");
    let again = fs.ticket_for_snapshots().unwrap();
    assert!(!fs.txg().is_dirty(), "this asked for another commit");
    assert!(!durable(&fs, id) && !durable(&fs, again));
    fs.write_sync(&flying).unwrap();
    fs.finish_sync(flying).unwrap();
    assert!(durable(&fs, id) && durable(&fs, again));
    assert_eq!(fs.ticket_for_snapshots(), None, "stored");
    assert!(!fs.txg().is_dirty(), "this asked for another commit");
    assert!(fs.ticket_for_state().is_some(), "b is not stored");

    fs.snapshot_delete(snap).unwrap();
    let id = fs.ticket_for_snapshots().unwrap();
    assert!(!durable(&fs, id));
    fs.commit().unwrap();
    assert!(durable(&fs, id));
    assert_eq!(fs.ticket_for_snapshots(), None, "deleted");
}

/// A commit that failed is not stored until a later try is, also if the change
/// is long staged.
#[test]
fn a_ticket_for_the_snapshots_after_a_failed_commit() {
    for point in [FaultPoint::AfterFlush, FaultPoint::AfterSlotWrite] {
        let (_img, mut fs) = Image::new(&format!("snapshots-failed-{point:?}"));
        fs.snapshot_create(b"s").unwrap();
        let id = fs.ticket_for_snapshots().unwrap();
        for _ in 0..2 {
            fs.set_fault_point(point);
            let e = fs.commit().unwrap_err();
            // As the background thread does.
            fs.txg().set_error(e.to_string());
            let again = fs.ticket_for_snapshots().expect("nothing is durable");
            assert!(!durable(&fs, id) && !durable(&fs, again), "{point:?}");
            assert!(fs.txg().is_dirty(), "{point:?}: nobody tries again");
        }
        fs.commit().unwrap();
        assert!(durable(&fs, id), "{point:?}");
        assert_eq!(fs.ticket_for_snapshots(), None, "{point:?}");
    }
}
