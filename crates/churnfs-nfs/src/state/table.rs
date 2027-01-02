//! Tables of opens and of locks by file and by state ID, in parts with a lock
//! each. Nothing is kept for a volume or a file without an entry.

use super::*;
use std::collections::BTreeMap;

/// The part of a state ID that stays the same when the open or lock changes.
pub(super) type Other = [u8; 12];

/// Number of parts of each table. Must be a power of two.
const SHARDS: usize = 64;

/// Sorted by volume, then by file. Not a [`FileKey`] with the ID, which takes 8
/// bytes more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
    volume: [u8; 16],
    snap: u32,
    ino: u64,
    pub(super) other: Other,
}

impl Key {
    pub(super) fn new(file: FileKey, other: Other) -> Self {
        Key {
            volume: file.volume,
            snap: file.snap,
            ino: file.ino,
            other,
        }
    }

    pub(super) fn file(&self) -> FileKey {
        FileKey {
            volume: self.volume,
            snap: self.snap,
            ino: self.ino,
        }
    }
}

/// By volume: all entries of a file are in one part.
pub(super) struct ByFile<T>([Mutex<BTreeMap<Key, T>>; SHARDS]);

impl<T> ByFile<T> {
    pub(super) fn new() -> Self {
        ByFile(std::array::from_fn(|_| Mutex::default()))
    }

    pub(super) fn part(&self, volume: &[u8; 16]) -> MutexGuard<'_, BTreeMap<Key, T>> {
        let n = u128::from_ne_bytes(*volume);
        let n = (n as u64 ^ (n >> 64) as u64).wrapping_mul(0x9e3779b97f4a7c15);
        self.0[(n >> 32) as usize % SHARDS].lock().unwrap()
    }
}

/// By the last byte of the ID, which is counted up.
pub(super) struct ById<T>([Mutex<HashMap<Other, T>>; SHARDS]);

impl<T> ById<T> {
    pub(super) fn new() -> Self {
        ById(std::array::from_fn(|_| Mutex::default()))
    }

    pub(super) fn part(&self, other: &Other) -> MutexGuard<'_, HashMap<Other, T>> {
        self.0[other[11] as usize % SHARDS].lock().unwrap()
    }
}

/// How many entries two tables have.
#[cfg(test)]
pub(super) fn count<T, N>(files: &ByFile<T>, ids: &ById<N>) -> (usize, usize) {
    let files = files.0.iter().map(|part| part.lock().unwrap().len());
    let ids = ids.0.iter().map(|part| part.lock().unwrap().len());
    (files.sum(), ids.sum())
}

/// The entries of a file.
pub(super) fn of_file<T>(
    files: &BTreeMap<Key, T>,
    file: FileKey,
) -> impl Iterator<Item = (&Key, &T)> {
    files.range(Key::new(file, [0; 12])..=Key::new(file, [0xff; 12]))
}

/// The entries of a volume, also those of files in its snapshots.
pub(super) fn of_volume<'a, T>(
    files: &'a BTreeMap<Key, T>,
    volume: &[u8; 16],
) -> impl Iterator<Item = (&'a Key, &'a T)> {
    let at = |snap, ino, byte| {
        let volume = *volume;
        Key::new(FileKey { volume, snap, ino }, [byte; 12])
    };
    files.range(at(0, 0, 0)..=at(u32::MAX, u64::MAX, 0xff))
}

/// The number of a state ID after the next change. 0 is that of a new one.
pub(super) fn next_seqid(seqid: u32) -> u32 {
    seqid.wrapping_add(1).max(1)
}
