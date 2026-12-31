//! An in-memory [`Bucket`] for tests of very large volumes.
//!
//! [`crate::MemObjectStore`] keeps every byte, so a volume of 100 GiB does
//! not fit. This store keeps test data by its seed: a test fills its files
//! with [`fill_block`], the store recognises those blocks by generating them
//! again, and keeps only the seed. It is lossless: a block that differs from
//! the generated one in a single bit is kept as it is, and every object reads
//! back exactly, whatever it holds.
//!
//! An object is cut into blocks of 4 KiB from its start, which is how segments
//! hold file data and tree nodes. The store knows nothing else about keys or
//! formats. Zeros cost nothing, other blocks lose their trailing zeros, and
//! equal ones share one copy.
//!
//! Only for tests: the module exists with the feature `sparse-mem`, which only
//! dev-dependencies turn on, so release programs do not contain it.

use std::collections::hash_map::{DefaultHasher, Entry};
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::io;
use std::ops::Bound;
use std::sync::{Arc, RwLock};

use churnfs_core::{Block, BLOCK_SIZE};

use crate::bucket::{Bucket, CreateError, ETag, Fetched, ObjectMeta, ReplaceError};
use crate::mem::etag_of;

/// Word `k` of the test block for `seed`: the seed itself, then splitmix64
/// started from it.
fn word(seed: u64, k: usize) -> u64 {
    if k == 0 {
        return seed;
    }
    let mut z = seed.wrapping_add((k as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15));
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Test data: the block for `seed`. It starts with the seed (little endian);
/// the rest looks random and follows from it.
pub fn fill_block(seed: u64, out: &mut Block) {
    for (k, w) in out.chunks_exact_mut(8).enumerate() {
        w.copy_from_slice(&word(seed, k).to_le_bytes());
    }
}

/// The blocks for the `n` seeds from `first` on, as a file's content.
pub fn generated(first: u64, n: usize) -> Vec<u8> {
    let mut out = vec![0; n * BLOCK_SIZE];
    for (i, block) in out.chunks_exact_mut(BLOCK_SIZE).enumerate() {
        fill_block(first.wrapping_add(i as u64), block.try_into().unwrap());
    }
    out
}

/// The seed of `block`, if all of it is what [`fill_block`] makes. Most
/// other blocks are told apart by their second word.
fn seed_of(block: &[u8]) -> Option<u64> {
    let block: &Block = block.try_into().ok()?;
    let seed = u64::from_le_bytes(block[..8].try_into().unwrap());
    if block[8..16] != word(seed, 1).to_le_bytes() {
        return None;
    }
    let mut same = [0; BLOCK_SIZE];
    fill_block(seed, &mut same);
    (*block == same).then_some(seed)
}

/// The content of a block without its trailing zeros. Hashed once, before
/// the store's lock is taken; equality compares the bytes too.
#[derive(Clone, PartialEq, Eq)]
struct Kept {
    hash: u64,
    bytes: Arc<[u8]>,
}

impl Kept {
    fn new(bytes: &[u8]) -> Self {
        let mut h = DefaultHasher::new();
        h.write(bytes);
        Self {
            hash: h.finish(),
            bytes: bytes.into(),
        }
    }
}

impl Hash for Kept {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

/// Part of an object: one or more blocks. The last block may be short.
enum Piece {
    Zeros,
    /// Block `i` is `fill_block(seed + i * step)`.
    Generated {
        seed: u64,
        step: u64,
    },
    /// One block: these bytes, then zeros.
    Kept(Kept),
}

impl Piece {
    fn of(block: &[u8]) -> Self {
        match block.iter().rposition(|&b| b != 0) {
            None => Piece::Zeros,
            Some(last) => match seed_of(block) {
                Some(seed) => Piece::Generated { seed, step: 0 },
                None => Piece::Kept(Kept::new(&block[..=last])),
            },
        }
    }

    /// Add the block `next` to this piece of `blocks` blocks, if it continues
    /// it.
    fn join(&mut self, blocks: u64, next: &Piece) -> bool {
        match (self, next) {
            (Piece::Zeros, Piece::Zeros) => true,
            (Piece::Generated { seed, step }, Piece::Generated { seed: next, .. }) => {
                if blocks == 1 {
                    *step = next.wrapping_sub(*seed);
                }
                *next == seed.wrapping_add(blocks.wrapping_mul(*step))
            }
            _ => false,
        }
    }
}

struct Object {
    len: usize,
    etag: ETag,
    /// Each piece with the offset of its first byte, ascending, without gaps.
    pieces: Vec<(usize, Piece)>,
}

impl Object {
    fn new(data: &[u8]) -> Self {
        let mut pieces: Vec<(usize, Piece)> = Vec::new();
        for (i, block) in data.chunks(BLOCK_SIZE).enumerate() {
            let at = i * BLOCK_SIZE;
            let piece = Piece::of(block);
            let joined = pieces.last_mut().is_some_and(|(start, last)| {
                last.join(((at - *start) / BLOCK_SIZE) as u64, &piece)
            });
            if !joined {
                pieces.push((at, piece));
            }
        }
        pieces.shrink_to_fit();
        Self {
            len: data.len(),
            etag: etag_of(data),
            pieces,
        }
    }

    fn meta(&self) -> ObjectMeta {
        ObjectMeta {
            etag: self.etag.clone(),
            size: self.len as u64,
        }
    }

    /// The bytes `start..end`, which must lie within the object.
    fn read(&self, start: usize, end: usize) -> Vec<u8> {
        let mut out = vec![0; end - start];
        // Copy what the block at `at` has in common with the range.
        let mut copy = |at: usize, bytes: &[u8]| {
            let (lo, hi) = (at.max(start), (at + bytes.len()).min(end));
            if lo < hi {
                out[lo - start..hi - start].copy_from_slice(&bytes[lo - at..hi - at]);
            }
        };
        let first = self.pieces.partition_point(|(at, _)| *at <= start);
        for i in first.saturating_sub(1)..self.pieces.len() {
            let (at, piece) = &self.pieces[i];
            if *at >= end {
                break;
            }
            match piece {
                Piece::Zeros => {}
                Piece::Kept(k) => copy(*at, &k.bytes),
                Piece::Generated { seed, step } => {
                    let piece_end = self.pieces.get(i + 1).map_or(self.len, |(next, _)| *next);
                    let skip = start.saturating_sub(*at) / BLOCK_SIZE;
                    let mut block = [0; BLOCK_SIZE];
                    for n in skip..(piece_end.min(end) - at).div_ceil(BLOCK_SIZE) {
                        fill_block(
                            seed.wrapping_add((n as u64).wrapping_mul(*step)),
                            &mut block,
                        );
                        copy(at + n * BLOCK_SIZE, &block);
                    }
                }
            }
        }
        out
    }
}

#[derive(Default)]
struct Inner {
    objects: BTreeMap<String, Arc<Object>>,
    /// Every kept block once, and how many pieces use it.
    kept: HashMap<Kept, u64>,
}

impl Inner {
    fn insert(&mut self, key: &str, mut object: Object) {
        for (_, piece) in &mut object.pieces {
            let Piece::Kept(k) = piece else { continue };
            match self.kept.entry(k.clone()) {
                Entry::Occupied(mut e) => {
                    *k = e.key().clone();
                    *e.get_mut() += 1;
                }
                Entry::Vacant(e) => {
                    e.insert(1);
                }
            }
        }
        let old = self.objects.insert(key.to_string(), Arc::new(object));
        self.release(old);
    }

    fn release(&mut self, object: Option<Arc<Object>>) {
        for (_, piece) in object.iter().flat_map(|o| &o.pieces) {
            let Piece::Kept(k) = piece else { continue };
            if let Entry::Occupied(mut e) = self.kept.entry(k.clone()) {
                *e.get_mut() -= 1;
                if *e.get() == 0 {
                    e.remove();
                }
            }
        }
    }
}

/// In-memory object storage that keeps test data by its seed. See the module
/// documentation.
#[derive(Default)]
pub struct SparseMemStore {
    inner: RwLock<Inner>,
}

impl SparseMemStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bytes in all objects, as their readers see them.
    pub fn logical_bytes(&self) -> u64 {
        let inner = self.inner.read().unwrap();
        inner.objects.values().map(|o| o.len as u64).sum()
    }

    /// Bytes this store needs for them: the kept blocks, shared ones once,
    /// and the lists of pieces. Keys and the maps themselves are not counted.
    pub fn stored_bytes(&self) -> u64 {
        let inner = self.inner.read().unwrap();
        let kept: usize = inner.kept.keys().map(|k| k.bytes.len()).sum();
        let pieces: usize = inner.objects.values().map(|o| o.pieces.len()).sum();
        (kept + pieces * std::mem::size_of::<(usize, Piece)>()) as u64
    }

    /// Number of objects currently stored.
    pub fn object_count(&self) -> usize {
        self.inner.read().unwrap().objects.len()
    }

    /// All stored keys, sorted.
    pub fn object_keys(&self) -> Vec<String> {
        self.inner.read().unwrap().objects.keys().cloned().collect()
    }

    /// The object, to be read without holding the lock.
    fn object(&self, key: &str) -> Option<Arc<Object>> {
        self.inner.read().unwrap().objects.get(key).cloned()
    }

    /// `f` of every object under `dir` after `after`, in key order.
    fn list_with<T>(
        &self,
        dir: &str,
        after: Option<&str>,
        f: impl Fn(&String, &Object) -> T,
    ) -> Vec<T> {
        let prefix = match dir {
            "" => String::new(),
            dir => format!("{dir}/"),
        };
        let lower = match after {
            Some(a) if a >= prefix.as_str() => Bound::Excluded(a),
            _ => Bound::Included(prefix.as_str()),
        };
        let inner = self.inner.read().unwrap();
        inner
            .objects
            .range::<str, _>((lower, Bound::Unbounded))
            .take_while(|(k, _)| k.starts_with(&prefix))
            .map(|(k, o)| f(k, o))
            .collect()
    }
}

impl Bucket for SparseMemStore {
    fn put_create(&self, key: &str, data: Vec<u8>) -> Result<(), CreateError> {
        self.put_create_etag(key, data).map(|_| ())
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        Ok(self.object(key).map(|o| o.read(0, o.len)))
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        let Some(o) = self.object(key) else {
            return Ok(None);
        };
        match start.checked_add(len).filter(|&e| e <= o.len as u64) {
            Some(end) => Ok(Some(o.read(start as usize, end as usize))),
            None => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("range {start}+{len} past end of {key} ({} bytes)", o.len),
            )),
        }
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        Ok(self.list_with(dir, after, |k, _| k.clone()))
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        let mut inner = self.inner.write().unwrap();
        let old = inner.objects.remove(key);
        inner.release(old);
        Ok(())
    }

    fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.put_etag(key, data).map(|_| ())
    }

    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        Ok(self.object(key).map(|o| o.meta()))
    }

    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        Ok(self.list_with(dir, after, |k, o| (k.clone(), o.meta())))
    }

    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        Ok(match self.object(key) {
            None => Fetched::Missing,
            Some(o) if known == Some(&o.etag) => Fetched::Unchanged,
            Some(o) => Fetched::Object {
                data: o.read(0, o.len),
                etag: o.etag.clone(),
            },
        })
    }

    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        let object = Object::new(&data);
        let etag = object.etag.clone();
        // Look and insert under one lock.
        let mut inner = self.inner.write().unwrap();
        if inner.objects.contains_key(key) {
            return Err(CreateError::Exists);
        }
        inner.insert(key, object);
        Ok(etag)
    }

    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        let object = Object::new(&data);
        let etag = object.etag.clone();
        self.inner.write().unwrap().insert(key, object);
        Ok(etag)
    }

    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        let object = Object::new(&data);
        let etag = object.etag.clone();
        // Compare and replace under one lock.
        let mut inner = self.inner.write().unwrap();
        if inner.objects.get(key).map(|o| &o.etag) != Some(expected) {
            return Err(ReplaceError::Stale);
        }
        inner.insert(key, object);
        Ok(etag)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemObjectStore;

    /// Small deterministic random numbers.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_add(1);
            (word(self.0, 1) % n as u64) as usize
        }

        fn bytes(&mut self, n: usize) -> Vec<u8> {
            (0..n).map(|_| self.below(256) as u8).collect()
        }
    }

    /// A mix of everything the store treats differently.
    fn random_object(rng: &mut Rng) -> Vec<u8> {
        let mut data = Vec::new();
        for _ in 0..rng.below(8) {
            let n = rng.below(4) + 1;
            match rng.below(7) {
                0 => data.resize(data.len() + n * BLOCK_SIZE, 0),
                1 => data.extend(generated(rng.below(100) as u64, n)),
                // A run with gaps, and one that wraps around.
                2 | 3 => {
                    let first = (rng.below(3) as u64).wrapping_sub(1);
                    let step = rng.below(9) as u64;
                    for i in 0..n as u64 {
                        data.extend(generated(first.wrapping_add(i * step), 1));
                    }
                }
                // Generated but for one bit.
                4 => {
                    let at = data.len() + rng.below(n * BLOCK_SIZE);
                    data.extend(generated(7, n));
                    data[at] ^= 1 << rng.below(8);
                }
                // Equal blocks that end in zeros.
                5 => {
                    let mut block = rng.bytes(BLOCK_SIZE);
                    block[rng.below(BLOCK_SIZE)..].fill(0);
                    data.extend(block.repeat(n));
                }
                // The blocks after this one are not on a block boundary.
                _ => {
                    let len = rng.below(BLOCK_SIZE);
                    data.extend(rng.bytes(len));
                }
            }
        }
        // Often a short end, which may cut a generated block or zeros.
        let cut = rng.below(BLOCK_SIZE).min(data.len());
        if rng.below(2) == 0 {
            data.truncate(data.len() - cut);
        }
        data
    }

    #[test]
    fn random_objects_read_back_exactly() {
        let mut rng = Rng(1);
        let (sparse, plain) = (SparseMemStore::new(), MemObjectStore::new());
        for case in 0..2000 {
            let data = random_object(&mut rng);
            let len = data.len();
            // Few keys, so that most cases replace an object.
            let key = format!("k{}", rng.below(20));
            sparse.put(&key, data.clone()).unwrap();
            plain.put(&key, data.clone()).unwrap();
            assert!(sparse.get(&key).unwrap().unwrap() == data, "case {case}");
            assert_eq!(sparse.head(&key).unwrap(), plain.head(&key).unwrap());
            for _ in 0..20 {
                let start = rng.below(len + 1);
                let n = rng.below(len - start + 1);
                let got = sparse.get_range(&key, start as u64, n as u64).unwrap();
                assert!(
                    got.unwrap() == data[start..start + n],
                    "case {case}: {start}+{n} of {len}"
                );
            }
            for (start, n) in [(len as u64, 1), (len as u64 + 1, 0), (u64::MAX, 1)] {
                let a = sparse.get_range(&key, start, n).unwrap_err();
                let b = plain.get_range(&key, start, n).unwrap_err();
                assert_eq!((a.kind(), a.to_string()), (b.kind(), b.to_string()));
            }
        }
        // What replaced objects left behind would show here.
        for key in plain.object_keys() {
            assert_eq!(sparse.get(&key).unwrap(), plain.get(&key).unwrap());
            sparse.delete(&key).unwrap();
        }
        assert_eq!((sparse.object_count(), sparse.stored_bytes()), (0, 0));
        assert!(sparse.inner.read().unwrap().kept.is_empty());
    }

    #[test]
    fn listings_equal_the_plain_store() {
        let (sparse, plain) = (SparseMemStore::new(), MemObjectStore::new());
        // `-` and `.` sort before `/`, `0` after it.
        let keys = [
            "a", "a-b", "a/b", "a/b/c", "a/b/d", "a/b.x", "a/b0", "a0", "b/a",
        ];
        for key in keys {
            sparse.put(key, key.into()).unwrap();
            plain.put(key, key.into()).unwrap();
        }
        for dir in ["", "a", "a/b", "b", "c"] {
            for after in keys
                .iter()
                .map(|k| Some(*k))
                .chain([None, Some("a/b/"), Some("z")])
            {
                let got = sparse.list_meta(dir, after).unwrap();
                assert_eq!(got, plain.list_meta(dir, after).unwrap(), "{dir} {after:?}");
                let got = sparse.list_after(dir, after).unwrap();
                assert_eq!(got, plain.list_after(dir, after).unwrap());
            }
        }
    }

    #[test]
    fn generated_segments_cost_almost_nothing() {
        const SEGMENTS: u64 = 128; // 256 MiB
        let store = SparseMemStore::new();
        for s in 0..SEGMENTS {
            // Like a segment: the blocks, then a short trailer. The real one
            // needs a CRC of all of it, which is slow in a debug build.
            let mut object = generated(s * 512, 512);
            object.extend_from_slice(&[s as u8 + 1; 32]);
            store.put_create(&format!("seg/{s}"), object).unwrap();
        }
        assert!(store.logical_bytes() > 256 << 20);
        assert!(store.stored_bytes() < 64 << 10, "{}", store.stored_bytes());
        for s in 0..SEGMENTS {
            store.delete(&format!("seg/{s}")).unwrap();
        }
        assert_eq!((store.logical_bytes(), store.stored_bytes()), (0, 0));
    }

    #[test]
    fn equal_blocks_are_kept_once() {
        let store = SparseMemStore::new();
        let block = Rng(9).bytes(BLOCK_SIZE);
        for i in 0..10 {
            store.put(&format!("{i}"), block.repeat(100)).unwrap();
        }
        let pieces = 1000 * std::mem::size_of::<(usize, Piece)>() as u64;
        assert_eq!(store.stored_bytes(), BLOCK_SIZE as u64 + pieces);
        // The copy stays until its last user is gone.
        for i in 0..9 {
            store.delete(&format!("{i}")).unwrap();
        }
        assert_eq!(store.stored_bytes(), BLOCK_SIZE as u64 + pieces / 10);
        assert_eq!(store.get("9").unwrap().unwrap(), block.repeat(100));
        store.delete("9").unwrap();
        assert_eq!(store.stored_bytes(), 0);
    }

    /// Two different blocks with the same hash stay two blocks.
    #[test]
    fn a_hash_collision_does_not_mix_blocks() {
        let mut inner = Inner::default();
        for key in ["a", "b"] {
            let mut object = Object::new(key.as_bytes());
            let Piece::Kept(k) = &mut object.pieces[0].1 else {
                panic!("not kept");
            };
            k.hash = 1;
            inner.insert(key, object);
        }
        assert_eq!(inner.kept.len(), 2);
        assert_eq!(inner.objects["a"].read(0, 1), b"a");
        assert_eq!(inner.objects["b"].read(0, 1), b"b");
    }
}
