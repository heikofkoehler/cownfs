//! Closing an image file that another process, or this one, opens next.

use std::path::Path;

use churnfs_core::engine::Fs;

/// Close an image so that it can be opened at once. Returns its uuid.
///
/// Dropping `fs` is not enough where other tests of the program start
/// processes. Such a process holds a copy of every open file until its exec,
/// so also of the lock file, and keeps the image locked for a moment longer.
pub fn close_image(fs: Fs, img: &Path) -> [u8; 16] {
    let uuid = fs.uuid();
    drop(fs);
    forget_lock(img);
    uuid
}

/// Remove the lock file of an image that nobody has open. Whoever opens the
/// image next makes a new one, and locks out others as always; a copy of the
/// old one does no harm.
pub fn forget_lock(img: &Path) {
    let mut lock = img.as_os_str().to_owned();
    lock.push(".lock");
    let _ = std::fs::remove_file(lock);
}
