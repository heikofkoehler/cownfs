//! Block-backed node storage for the CoW B-tree.
//!
//! [`BlockArena`] implements [`NodeStore`] on top of 4 KiB disk blocks:
//! nodes serialize to individual blocks with a self-checksummed header
//! carrying the refcount and a generation counter, child links are
//! `(block, generation)` [`NodeId`]s, and a write-back cache batches dirty
//! nodes for the transaction commit.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, RwLockWriteGuard};

use crate::bitmap::Bitmap;
use crate::block::BlockDevice;
use crate::btree::{Node, NodeId, NodeStore};
use crate::checksum::checksum;
use crate::engine::{wrong, Fate, Newest, Wrong};
use crate::space::BlockUse;
use crate::BLOCK_SIZE;

/// Errors from the storage layer.
#[derive(Debug)]
pub enum StoreError {
    Io(io::Error),
    /// The device/bitmap has no free block.
    NoSpace,
    /// Checksum or format validation failed on `block`.
    Corrupt {
        block: u64,
        what: &'static str,
    },
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Io(e) => write!(f, "I/O error: {e}"),
            StoreError::NoSpace => write!(f, "no space left on device"),
            StoreError::Corrupt { block, what } => {
                write!(f, "corrupt block {block}: {what}")
            }
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for StoreError {
    fn from(e: io::Error) -> Self {
        StoreError::Io(e)
    }
}

/// Fixed-size value codec for B-tree keys and values stored in node blocks.
pub trait BlockCodec: Sized {
    const SIZE: usize;
    fn encode(&self, out: &mut [u8]);
    fn decode(raw: &[u8]) -> Self;
}

impl BlockCodec for u64 {
    const SIZE: usize = 8;
    fn encode(&self, out: &mut [u8]) {
        out.copy_from_slice(&self.to_le_bytes());
    }
    fn decode(raw: &[u8]) -> Self {
        u64::from_le_bytes(raw[..8].try_into().unwrap())
    }
}

impl BlockCodec for u32 {
    const SIZE: usize = 4;
    fn encode(&self, out: &mut [u8]) {
        out.copy_from_slice(&self.to_le_bytes());
    }
    fn decode(raw: &[u8]) -> Self {
        u32::from_le_bytes(raw[..4].try_into().unwrap())
    }
}

impl BlockCodec for u8 {
    const SIZE: usize = 1;
    fn encode(&self, out: &mut [u8]) {
        out[0] = *self;
    }
    fn decode(raw: &[u8]) -> Self {
        raw[0]
    }
}

impl<const N: usize> BlockCodec for [u8; N] {
    const SIZE: usize = N;
    fn encode(&self, out: &mut [u8]) {
        out.copy_from_slice(self);
    }
    fn decode(raw: &[u8]) -> Self {
        raw[..N].try_into().unwrap()
    }
}

/// Device + free-space bitmap shared by every tree of a filesystem.
/// Each tree owns a [`BlockArena`] over the same `Shared`.
pub struct Shared {
    /// P4: the device behind an Arc so readers can do I/O without taking
    /// the Shared mutex (positional pread/pwrite need no file-level lock).
    /// Writers still take the Shared lock for bitmap/device atomicity.
    /// A trait object: the same engine runs over a file, a fake object
    /// store, or a real object store.
    pub dev: Arc<dyn BlockDevice>,
    /// Allocator: the paged bitmap for file images, or the bump allocator
    /// of an object volume. Bitmap pages load on demand from the active
    /// bitmap area; a commit writes all of them to the other area.
    pub space: crate::space::SpaceMap,
    /// Blocks freed in the current (uncommitted) transaction ([0]) and the
    /// previous transaction ([1]). R3 fix: two-generation deferred free.
    ///
    /// A block freed in generation N may still be referenced by generation
    /// N-1 (the fallback after N commits). It is only marked free in the
    /// bitmap when committing generation N+1, at which point N-1 is no longer
    /// reachable as a fallback. This prevents premature reuse corrupting the
    /// fallback generation.
    ///
    /// `Fs::finish_sync` (for gen N+1): mark [1] (freed in N-1) as free,
    /// move [0] (freed in N) to [1], clear [0]. A volume frees only a part of
    /// a long [1]; what is left stays at its end, in front of which [0] goes.
    pub pending_free: [Vec<u64>; 2],
    /// Object volume: the newest snapshot that is not being deleted. It
    /// decides what becomes of a block that the live tree lets go, and
    /// whether a tree node may still change in place.
    pub(crate) newest: Newest,
    /// Object volume: blocks that left the live tree and that a snapshot
    /// still has, as (snapshot, block). The next stage puts them on the list
    /// of that snapshot, see [`crate::engine::Fs::snapshot_delete`].
    pub(crate) left: Vec<(u64, u64)>,
    /// Armed deterministic crash point (P7). Checked at commit boundaries.
    pub fault_point: Option<crate::engine::FaultPoint>,
}

impl Shared {
    pub fn new(dev: Arc<dyn BlockDevice>, space: crate::space::SpaceMap) -> Self {
        Shared {
            dev,
            space,
            pending_free: Default::default(),
            newest: Newest::default(),
            left: Vec::new(),
            fault_point: None,
        }
    }

    /// The live tree of an object volume has `block` no more.
    pub(crate) fn let_go(&mut self, block: u64) {
        match self.newest.fate(block) {
            Fate::Free => self.pending_free[0].push(block),
            Fate::List(snapshot) => self.left.push((snapshot, block)),
        }
    }

    /// The free-space bitmap. Only file images have one; the callers
    /// are the bitmap persistence, open and check paths, which object
    /// volumes do not take.
    pub fn bitmap(&mut self) -> &mut crate::bitmap::PagedBitmap {
        self.space
            .bitmap_mut()
            .expect("bitmap path taken on a volume without a bitmap")
    }
}

/// Number of blocks needed to persist a bitmap of `nbits` bits starting at
/// `start` — i.e. the bitmap occupies `[start, start + blocks)`.
pub fn bitmap_blocks_for(nbits: u64) -> u64 {
    crate::bitmap::blocks_needed(nbits)
}

/// Persist the bitmap to `[start, start + blocks)`.
pub fn write_bitmap(
    dev: &dyn BlockDevice,
    bitmap: &Bitmap,
    start: u64,
    blocks: u64,
) -> io::Result<()> {
    let bytes = bitmap.to_bytes();
    let mut blk = [0u8; BLOCK_SIZE];
    for i in 0..blocks {
        blk.fill(0);
        let off = i as usize * BLOCK_SIZE;
        let end = ((i + 1) as usize * BLOCK_SIZE).min(bytes.len());
        if off < bytes.len() {
            blk[..end - off].copy_from_slice(&bytes[off..end]);
        }
        dev.write_block(start + i, &blk)?;
    }
    Ok(())
}

/// Load the bitmap from `[start, start + blocks)`.
pub fn read_bitmap(
    dev: &dyn BlockDevice,
    nbits: u64,
    start: u64,
    blocks: u64,
) -> io::Result<Bitmap> {
    let mut bytes = Vec::with_capacity(blocks as usize * BLOCK_SIZE);
    let mut blk = [0u8; BLOCK_SIZE];
    for i in 0..blocks {
        dev.read_block(start + i, &mut blk)?;
        bytes.extend_from_slice(&blk);
    }
    Ok(Bitmap::from_bytes(nbits, &bytes))
}

// ---------------------------------------------------------------------------
// Node block format (4096 bytes):
//   [0..2]   magic u16 = 0xB72E
//   [2]      flags: bit 0 = leaf
//   [3]      reserved
//   [4..8]   refcount u32
//   [8..12]  generation u32 (bumped every time the block is reused)
//   [12..16] key count u32
//   [16..24] checksum u64 (CRC32C over the block with this field zeroed)
//   [24..32] reserved
//   [32..]   entries:
//     leaf:     [key][val] * count
//     internal: ([child blk u64][child gen u32][key][val]) * count
//               + [child blk u64][child gen u32]
// ---------------------------------------------------------------------------

const NODE_MAGIC: u16 = 0xB72E;
const NODE_HDR: usize = 32;
const CHILD_SIZE: usize = 12; // blk u64 + gen u32

/// Maximum keys per node for the given key/value sizes.
pub fn max_keys_per_node(ksize: usize, vsize: usize) -> usize {
    (BLOCK_SIZE - NODE_HDR - CHILD_SIZE) / (ksize + vsize + CHILD_SIZE)
}

fn encode_node<K: BlockCodec, V: BlockCodec>(node: &Node<K, V>, gen: u32) -> [u8; BLOCK_SIZE] {
    let mut buf = [0u8; BLOCK_SIZE];
    buf[0..2].copy_from_slice(&NODE_MAGIC.to_le_bytes());
    buf[2] = if node.is_leaf() { 1 } else { 0 };
    buf[4..8].copy_from_slice(&node.refcount.to_le_bytes());
    buf[8..12].copy_from_slice(&gen.to_le_bytes());
    buf[12..16].copy_from_slice(&(node.keys.len() as u32).to_le_bytes());
    let mut pos = NODE_HDR;
    let put_child = |buf: &mut [u8; BLOCK_SIZE], pos: &mut usize, c: NodeId| {
        buf[*pos..*pos + 8].copy_from_slice(&c.idx.to_le_bytes());
        buf[*pos + 8..*pos + 12].copy_from_slice(&c.gen.to_le_bytes());
        *pos += CHILD_SIZE;
    };
    if node.is_leaf() {
        for (k, v) in node.keys.iter().zip(node.vals.iter()) {
            k.encode(&mut buf[pos..pos + K::SIZE]);
            pos += K::SIZE;
            v.encode(&mut buf[pos..pos + V::SIZE]);
            pos += V::SIZE;
        }
    } else {
        for (i, (k, v)) in node.keys.iter().zip(node.vals.iter()).enumerate() {
            put_child(&mut buf, &mut pos, node.children[i]);
            k.encode(&mut buf[pos..pos + K::SIZE]);
            pos += K::SIZE;
            v.encode(&mut buf[pos..pos + V::SIZE]);
            pos += V::SIZE;
        }
        put_child(&mut buf, &mut pos, *node.children.last().unwrap());
    }
    debug_assert!(pos <= BLOCK_SIZE, "node overflows block");
    let sum = checksum(&buf);
    buf[16..24].copy_from_slice(&sum.to_le_bytes());
    buf
}

fn decode_node<K: BlockCodec, V: BlockCodec>(
    block: u64,
    buf: &[u8; BLOCK_SIZE],
) -> Result<(Node<K, V>, u32), StoreError> {
    let corrupt = |what: &'static str| StoreError::Corrupt { block, what };
    if u16::from_le_bytes([buf[0], buf[1]]) != NODE_MAGIC {
        return Err(corrupt("bad node magic"));
    }
    let stored = u64::from_le_bytes(buf[16..24].try_into().unwrap());
    let mut tmp = *buf;
    tmp[16..24].fill(0);
    if checksum(&tmp) != stored {
        return Err(corrupt("node checksum mismatch"));
    }
    let leaf = buf[2] == 1;
    let refcount = u32::from_le_bytes(buf[4..8].try_into().unwrap());
    let gen = u32::from_le_bytes(buf[8..12].try_into().unwrap());
    let count = u32::from_le_bytes(buf[12..16].try_into().unwrap()) as usize;
    let mut pos = NODE_HDR;
    let mut keys = Vec::with_capacity(count);
    let mut vals = Vec::with_capacity(count);
    let mut children = Vec::new();
    let get_child = |buf: &[u8; BLOCK_SIZE], pos: &mut usize| {
        let blk = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().unwrap());
        let gen = u32::from_le_bytes(buf[*pos + 8..*pos + 12].try_into().unwrap());
        *pos += CHILD_SIZE;
        NodeId { idx: blk, gen }
    };
    // Bound the entry region to detect truncated garbage.
    let end_limit = BLOCK_SIZE;
    for _ in 0..count {
        if !leaf {
            if pos + CHILD_SIZE > end_limit {
                return Err(corrupt("child pointer past end of block"));
            }
            children.push(get_child(buf, &mut pos));
        }
        if pos + K::SIZE + V::SIZE > end_limit {
            return Err(corrupt("entry past end of block"));
        }
        keys.push(K::decode(&buf[pos..pos + K::SIZE]));
        pos += K::SIZE;
        vals.push(V::decode(&buf[pos..pos + V::SIZE]));
        pos += V::SIZE;
    }
    if !leaf {
        if pos + CHILD_SIZE > end_limit {
            return Err(corrupt("final child past end of block"));
        }
        children.push(get_child(buf, &mut pos));
    }
    Ok((
        Node {
            keys,
            vals,
            children,
            refcount,
        },
        gen,
    ))
}

struct CacheEntry<K, V> {
    node: Arc<Node<K, V>>,
    gen: u32,
    dirty: bool,
    /// True once the entry's block belongs to the last committed
    /// generation. Frozen blocks are never rewritten in place (their
    /// keys/children are still reachable from the committed roots);
    /// mutation goes through copy-on-write. Set on disk load and by
    /// `flush` (which runs at commit).
    frozen: bool,
    /// Time of the last use ([`BlockArena::tick`]).
    used: AtomicU64,
}

/// Cached nodes by block index.
type Cache<K, V> = HashMap<u64, CacheEntry<K, V>>;

/// Block-backed [`NodeStore`]: nodes live in 4 KiB blocks, cached in memory
/// and written back on [`flush`](NodeStore::flush).
pub struct BlockArena<K, V> {
    shared: Arc<Mutex<Shared>>,
    /// P4: direct device handle for cache-miss reads, bypassing the
    /// Shared mutex. Cloned from `shared` at construction.
    dev: Arc<dyn BlockDevice>,
    /// Node cache with interior mutability: `get(&self)` takes a read lock
    /// (parallel readers), `with_mut` takes a write lock. Cache-miss I/O
    /// is done without holding the lock.
    cache: RwLock<Cache<K, V>>,
    /// Counts uses of cached nodes; the node with the lowest stamp is the
    /// least recently used one.
    clock: AtomicU64,
    /// None in an object volume. References are not counted there, and every
    /// count stays 1: the block number of a node says whether a snapshot has
    /// it ([`Newest`]). How many nodes a tree has, [`BTree::nodes`] says.
    ///
    /// [`BTree::nodes`]: crate::btree::BTree::nodes
    counts: Option<Counts>,
    /// Of an object volume: no snapshot ever has nodes of this tree, and it
    /// must be able to change when the volume is full. See
    /// [`Self::apart_from_snapshots`].
    apart: bool,
    /// Counts changes to the nodes and their refcounts, so that the
    /// engine can tell whether a failed operation changed anything.
    /// Loading, evicting and flushing nodes are not changes.
    changes: AtomicU64,
    /// Cached nodes to aim for ([`MAX_CACHE_NODES`]; tests lower it).
    cache_cap: AtomicUsize,
    /// See [`Self::keep_nodes`].
    keep: AtomicBool,
    /// How many cached nodes are dirty. They stay in memory until a flush.
    dirty: AtomicU64,
}

/// What an image counts of the nodes of one arena.
#[derive(Default)]
struct Counts {
    /// Blocks currently allocated to this arena's nodes (leak-check aid).
    live: AtomicU64,
    /// Authoritative refcounts other than 1, keyed by block index; a node
    /// without an entry has refcount 1. The value encoded in a node's block is
    /// only the count at flush time and is not used on load. Committed (frozen)
    /// nodes are never rewritten, so a refcount change on one (a snapshot
    /// pin, or a CoW copy sharing it) exists only in memory. Keeping it here
    /// rather than only in the cache entry means eviction cannot lose it;
    /// `lock_loaded` re-applies it on every load. Rebuilt on open by
    /// [`BlockArena::rebuild_refcounts`] (on-disk values are stale).
    refs: Mutex<HashMap<u64, u32>>,
}

impl Counts {
    /// Record `rc` as the authoritative refcount of `block` (0 = freed).
    fn set_refs(&self, block: u64, rc: u32) {
        let mut refs = self.refs.lock().unwrap();
        if rc <= 1 {
            refs.remove(&block);
        } else {
            refs.insert(block, rc);
        }
    }

    /// `block` is no node any more.
    fn freed(&self, block: u64) {
        self.set_refs(block, 0);
        self.live.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Maximum cached nodes per arena (A5: bounds memory; ~40 MiB for 10k nodes).
const MAX_CACHE_NODES: usize = 10_000;

impl<K, V> BlockArena<K, V> {
    /// Create an arena over `shared`. `t` is the tree's minimum degree;
    /// panics in debug builds when `2t-1` keys cannot fit in a block.
    pub fn new(shared: Arc<Mutex<Shared>>, t: usize) -> Self
    where
        K: BlockCodec,
        V: BlockCodec,
    {
        debug_assert!(
            2 * t - 1 <= max_keys_per_node(K::SIZE, V::SIZE),
            "degree {t} does not fit: max {}",
            max_keys_per_node(K::SIZE, V::SIZE)
        );
        let (dev, volume) = {
            let sh = shared.lock().unwrap();
            (sh.dev.clone(), sh.space.bump().is_some())
        };
        BlockArena {
            shared,
            dev,
            cache: RwLock::new(HashMap::new()),
            clock: AtomicU64::new(0),
            counts: (!volume).then(Counts::default),
            apart: false,
            changes: AtomicU64::new(0),
            cache_cap: AtomicUsize::new(MAX_CACHE_NODES),
            keep: AtomicBool::new(false),
            dirty: AtomicU64::new(0),
        }
    }

    /// The arena of a tree that keeps the books on snapshots. In an image
    /// that changes nothing.
    pub(crate) fn apart_from_snapshots(mut self) -> Self {
        self.apart = true;
        self
    }

    /// See the field.
    pub(crate) fn changes(&self) -> u64 {
        self.changes.load(Ordering::Relaxed)
    }

    /// See the field.
    pub(crate) fn dirty_nodes(&self) -> u64 {
        self.dirty.load(Ordering::Relaxed)
    }

    /// `e` was dirty or not and is not any more (flushed, or removed from
    /// the cache).
    fn not_dirty(&self, e: &mut CacheEntry<K, V>) {
        if std::mem::take(&mut e.dirty) {
            self.dirty.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn changed(&self) {
        self.changes.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn set_cache_cap(&self, n: usize) {
        self.cache_cap.store(n, Ordering::Relaxed);
        self.evict_to_cap(&mut self.cache.write().unwrap());
    }

    /// Evict nothing until this is called with false: the steps of a change
    /// must still find what was read for them before the first one.
    pub(crate) fn keep_nodes(&self, keep: bool) {
        if self.keep.swap(keep, Ordering::Relaxed) && !keep {
            let mut cache = self.cache.write().unwrap();
            if cache.len() > self.cache_cap.load(Ordering::Relaxed) {
                self.evict_to_cap(&mut cache);
            }
        }
    }

    /// Make room for one more node by evicting the least recently used clean
    /// ones. If all nodes are dirty the cache grows; the next flush cleans
    /// them.
    fn evict_to_cap(&self, cache: &mut Cache<K, V>) {
        let cap = self.cache_cap.load(Ordering::Relaxed);
        if cache.len() < cap || self.keep.load(Ordering::Relaxed) {
            return;
        }
        // Evict a few more than needed, so that not every miss has to scan
        // the cache.
        let want = cache.len() - cap + 1 + cap / 16;
        let mut clean: Vec<(u64, u64)> = cache
            .iter()
            .filter(|(_, e)| !e.dirty)
            .map(|(idx, e)| (e.used.load(Ordering::Relaxed), *idx))
            .collect();
        if want < clean.len() {
            clean.select_nth_unstable(want - 1);
            clean.truncate(want);
        }
        for (_, idx) in clean {
            cache.remove(&idx);
        }
    }

    /// The stamp for a use of a cached node.
    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    /// The refcount of a block that is not cached.
    fn stored_count(&self, block: u64) -> u32 {
        let refs = self.counts.as_ref().map(|c| c.refs.lock().unwrap());
        refs.and_then(|refs| refs.get(&block).copied()).unwrap_or(1)
    }

    /// What only an image has.
    fn counts(&self) -> &Counts {
        (self.counts.as_ref()).expect("an object volume counts no references")
    }

    /// Allocate a fresh empty root and return the arena in an `Arc`.
    pub fn new_tree(shared: Arc<Mutex<Shared>>, t: usize) -> Result<(Arc<Self>, NodeId), StoreError>
    where
        K: BlockCodec + Ord + Clone,
        V: BlockCodec + Clone,
    {
        Self::new(shared, t).with_root()
    }

    /// The same for an arena that has no nodes yet.
    pub(crate) fn with_root(self) -> Result<(Arc<Self>, NodeId), StoreError>
    where
        K: BlockCodec + Ord + Clone,
        V: BlockCodec + Clone,
    {
        let root = self.alloc(Node::leaf())?;
        Ok((Arc::new(self), root))
    }

    /// Check that the cached node `e` is the one `id` names, and record a use.
    /// The generation matters on cache hits too: the block may have been
    /// freed and reallocated since `id` was issued, in which case the cached
    /// entry belongs to a different node generation.
    fn use_entry(&self, id: NodeId, e: &CacheEntry<K, V>) -> Result<(), StoreError> {
        if e.gen != id.gen {
            return Err(StoreError::Corrupt {
                block: id.idx,
                what: "stale NodeId generation",
            });
        }
        e.used.store(self.tick(), Ordering::Relaxed);
        Ok(())
    }

    /// Read a node from disk (verifying magic/checksum/generation).
    fn read_node(&self, id: NodeId) -> Result<Node<K, V>, StoreError>
    where
        K: BlockCodec,
        V: BlockCodec,
    {
        // P4: cache-miss I/O goes straight to the device, bypassing the
        // Shared mutex.
        let mut buf = [0u8; BLOCK_SIZE];
        self.dev.read_block(id.idx, &mut buf)?;
        let (node, gen) = decode_node::<K, V>(id.idx, &buf)?;
        // A stale id (wrong generation) means a use-after-free bug: the
        // block was recycled for another node. R4: return Corrupt instead
        // of panicking (like a checksum failure).
        if gen != id.gen {
            return Err(StoreError::Corrupt {
                block: id.idx,
                what: "stale NodeId generation",
            });
        }
        Ok(node)
    }

    /// The write-locked cache with node `id` in it, loaded from disk on a
    /// miss. The caller must use the node under this same guard: once the
    /// lock is released, another reader's miss may evict it.
    /// Cache-miss I/O is done without holding the cache lock, so parallel
    /// readers are not blocked by a miss.
    fn lock_loaded(&self, id: NodeId) -> Result<RwLockWriteGuard<'_, Cache<K, V>>, StoreError>
    where
        K: BlockCodec,
        V: BlockCodec,
    {
        let mut cache = self.cache.write().unwrap();
        if !cache.contains_key(&id.idx) {
            drop(cache);
            let mut node = self.read_node(id)?;
            cache = self.cache.write().unwrap();
            // Re-check for a racing loader.
            if !cache.contains_key(&id.idx) {
                // Ignore the on-disk refcount: it is whatever the count was
                // when the block was flushed. In particular a node flushed
                // while shared with a snapshot says 2 even after the snapshot
                // is gone, and trusting that after a reopen leaks the node on
                // its next CoW. Every shared node has an entry in
                // `Counts::refs`; the rest have exactly one owner.
                // Lock order: cache, then `refs` (as in dec_ref).
                node.refcount = self.stored_count(id.idx);
                // A5: LRU eviction if cache is full. Before the insert, so
                // the new node is not evicted itself.
                self.evict_to_cap(&mut cache);
                cache.insert(
                    id.idx,
                    CacheEntry {
                        node: Arc::new(node),
                        gen: id.gen,
                        dirty: false,
                        frozen: true,
                        used: AtomicU64::new(0), // set below
                    },
                );
            }
        }
        self.use_entry(id, &cache[&id.idx])?;
        Ok(cache)
    }

    /// The node `id` and whether it is frozen. A hit takes only the cache
    /// read lock. The node is cloned out before the lock is released, so
    /// the reader keeps it even if it is evicted right after.
    fn load(&self, id: NodeId) -> Result<(Arc<Node<K, V>>, bool), StoreError>
    where
        K: BlockCodec,
        V: BlockCodec,
    {
        {
            let cache = self.cache.read().unwrap();
            if let Some(e) = cache.get(&id.idx) {
                self.use_entry(id, e)?;
                return Ok((Arc::clone(&e.node), e.frozen));
            }
        }
        let cache = self.lock_loaded(id)?;
        let e = &cache[&id.idx];
        Ok((Arc::clone(&e.node), e.frozen))
    }

    fn free_block(&self, block: u64) {
        if let Some(mut e) = self.cache.write().unwrap().remove(&block) {
            self.not_dirty(&mut e);
        }
        // Deferred: the bit is cleared at commit, after the new bitmap
        // area is written. See `Shared::pending_free`.
        self.shared.lock().unwrap().pending_free[0].push(block);
        self.counts().freed(block);
    }

    /// Seed the live-node count after opening an existing image. The arena
    /// starts empty; the nodes already on disk must be counted (via a
    /// reachability walk) or the first `take`/`free_block` after reopen
    /// underflows the counter and panics.
    pub fn set_live(&self, n: usize) {
        self.counts().live.store(n as u64, Ordering::Relaxed);
    }

    /// Recompute every refcount from the graph reachable from `roots` and
    /// return the number of distinct nodes (as [`Self::reachable_multi`]).
    ///
    /// Each entry of `roots` is one owning reference (the live tree's root,
    /// each snapshot record's pinned root; list a node once per holder).
    /// A node's refcount is the number of such holders plus the number of
    /// reachable parent nodes linking to it. Values encoded on disk can be
    /// stale for committed nodes (see `Counts::refs`), so this must run on
    /// open whenever nodes may be shared, i.e. whenever snapshots exist.
    pub fn rebuild_refcounts(&self, roots: &[NodeId]) -> Result<usize, StoreError>
    where
        K: BlockCodec + Clone,
        V: BlockCodec + Clone,
    {
        let mut counts: HashMap<u64, u32> = HashMap::new();
        let mut seen = std::collections::HashSet::new();
        let mut stack = Vec::new();
        for r in roots {
            *counts.entry(r.idx).or_insert(0) += 1;
            stack.push(*r);
        }
        while let Some(id) = stack.pop() {
            if !seen.insert((id.idx, id.gen)) {
                continue;
            }
            let children = self.get(id)?.children.clone();
            for c in children {
                *counts.entry(c.idx).or_insert(0) += 1;
                stack.push(c);
            }
        }
        // Keep only counts other than 1, and fix up cached copies so `get`
        // reports the corrected value.
        // Lock order: cache, then `refs` (as in dec_ref).
        let mut cache = self.cache.write().unwrap();
        let mut refs = self.counts().refs.lock().unwrap();
        refs.clear();
        for (idx, rc) in counts {
            if let Some(e) = cache.get_mut(&idx).filter(|e| e.node.refcount != rc) {
                Arc::make_mut(&mut e.node).refcount = rc;
            }
            // Also for a node that was evicted during the walk.
            if rc != 1 {
                refs.insert(idx, rc);
            }
        }
        Ok(seen.len())
    }

    /// Refcount overrides currently held (tests / diagnostics).
    pub fn rc_override_len(&self) -> usize {
        self.counts().refs.lock().unwrap().len()
    }

    /// Nodes reachable from any of `roots`, counted once (union).
    /// Snapshot records pin tree roots that are no longer reachable from
    /// the live trees (e.g. a root the live tree CoW-cloned away from
    /// after the snapshot was taken); those blocks are allocated and must
    /// be seeded, or releasing the snapshot later underflows the counter.
    pub fn reachable_multi(&self, roots: &[NodeId]) -> Result<usize, StoreError>
    where
        K: BlockCodec + Clone,
        V: BlockCodec + Clone,
    {
        let mut seen = std::collections::HashSet::new();
        let mut stack: Vec<NodeId> = roots.to_vec();
        while let Some(id) = stack.pop() {
            if !seen.insert((id.idx, id.gen)) {
                continue;
            }
            // Clone child ids (Arc derefs to Node).
            let children = self.get(id)?.children.clone();
            stack.extend(children);
        }
        Ok(seen.len())
    }

    /// T1/deadlock fix: Two-phase flush to avoid AB-BA deadlock.
    ///
    /// Phase 1 (prepare): Encodes dirty nodes and returns (block, data)
    /// pairs. Does NOT do I/O. Takes a read lock on the cache.
    pub fn prepare_flush(&self) -> Vec<(u64, crate::Block)>
    where
        K: BlockCodec,
        V: BlockCodec,
    {
        let cache = self.cache.read().unwrap();
        let dirty: Vec<u64> = cache
            .iter()
            .filter(|(_, e)| e.dirty)
            .map(|(b, _)| *b)
            .collect();
        let mut out = Vec::with_capacity(dirty.len());
        for block in dirty {
            if let Some(e) = cache.get(&block) {
                let buf = encode_node(&e.node, e.gen);
                out.push((block, buf));
            }
        }
        out
    }

    /// Phase 2 (I/O): Write prepared blocks to device.
    /// Called WITHOUT the arena lock held (to avoid deadlock).
    /// Takes &self (shared is interior-mutable via Mutex).
    pub fn flush_io(&self, blocks: &[(u64, crate::Block)]) -> Result<(), StoreError>
    where
        K: BlockCodec,
        V: BlockCodec,
    {
        // Batch through write_many so devices that can parallelize
        // (object stores) do; FileDevice's default loops write_block.
        self.shared
            .lock()
            .unwrap()
            .dev
            .write_many(blocks)
            .map_err(StoreError::Io)?;
        Ok(())
    }

    /// Phase 3 (finish): Mark blocks clean and freeze cache.
    /// Takes a write lock on the cache.
    pub fn finish_flush(&self, blocks: &[u64]) {
        let mut cache = self.cache.write().unwrap();
        for block in blocks {
            if let Some(e) = cache.get_mut(block) {
                self.not_dirty(e);
            }
        }
        for e in cache.values_mut() {
            e.frozen = true;
        }
    }

    /// Clone the shared Arc (for two-phase flush without holding arena lock).
    pub fn shared_clone(&self) -> std::sync::Arc<std::sync::Mutex<Shared>> {
        self.shared.clone()
    }
}

impl<K: BlockCodec + Clone, V: BlockCodec + Clone> NodeStore<K, V> for BlockArena<K, V> {
    fn get(&self, id: NodeId) -> Result<Arc<Node<K, V>>, StoreError> {
        Ok(self.load(id)?.0)
    }

    fn with_mut<R>(
        &self,
        id: NodeId,
        f: impl FnOnce(&mut Node<K, V>) -> R,
    ) -> Result<R, StoreError> {
        let mut cache = self.lock_loaded(id)?;
        let e = cache.get_mut(&id.idx).expect("loaded above");
        if e.frozen {
            // Committed nodes must never be rewritten in place: the caller
            // (ensure_unique) must copy-on-write instead. This is a
            // programmer error, like a stale id.
            return Err(StoreError::Corrupt {
                block: id.idx,
                what: "mutation of frozen (committed) node",
            });
        }
        // Arc::make_mut clones if the node is shared (e.g. a reader holds
        // an Arc from get); the clone goes into the slot, the reader's
        // Arc is unaffected. ensure_unique guarantees the common case
        // (unshared) mutates in place.
        let node = Arc::make_mut(&mut e.node);
        self.changed();
        let result = f(node);
        if !std::mem::replace(&mut e.dirty, true) {
            self.dirty.fetch_add(1, Ordering::Relaxed);
        }
        Ok(result)
    }

    fn is_committed(&self, id: NodeId) -> Result<bool, StoreError> {
        // A snapshot has the nodes below its boundary, also one that no commit
        // has yet.
        let snapshot = self.counts.is_none() && !self.apart && {
            let newest = self.shared.lock().unwrap().newest;
            newest.fate(id.idx) != Fate::Free && !wrong(Wrong::InPlace)
        };
        Ok(snapshot || self.load(id)?.1)
    }

    fn alloc(&self, node: Node<K, V>) -> Result<NodeId, StoreError> {
        debug_assert_eq!(node.refcount, 1);
        let (block, gen) = {
            let mut shared = self.shared.lock().unwrap();
            let block = match shared.space.bump_mut().filter(|_| self.apart) {
                Some(bump) => bump.alloc_beyond(BlockUse::Node),
                None => shared
                    .space
                    .alloc(BlockUse::Node)
                    .map_err(StoreError::Io)?
                    .ok_or(StoreError::NoSpace)?,
            };
            // Generation: bump from the in-memory last_gen (authoritative for
            // unflushed blocks) or from disk (for blocks not in memory).
            // This prevents stale NodeId aliasing when a block is freed and
            // reallocated before the free is flushed to disk.
            // Object volumes never reuse a block number, so there is no
            // older node to outrun (and reading would cost a GET).
            let gen = if self.counts.is_none() {
                1
            } else {
                let mut buf = [0u8; BLOCK_SIZE];
                if let Err(e) = self.dev.read_block(block, &mut buf) {
                    // Without the old generation the new one could be the
                    // same, and an outdated NodeId would pass for a valid
                    // one. Nothing is changed if the block goes back.
                    if let Err(e) = shared.space.release(block) {
                        self.changed();
                        return Err(StoreError::Io(e));
                    }
                    return Err(StoreError::Io(e));
                }
                let disk_gen = if u16::from_le_bytes([buf[0], buf[1]]) == NODE_MAGIC {
                    u32::from_le_bytes(buf[8..12].try_into().unwrap())
                } else {
                    0
                };
                let last_gen = &mut shared.bitmap().last_gen;
                let mem_gen = last_gen.get(&block).copied().unwrap_or(0);
                let gen = disk_gen.max(mem_gen).wrapping_add(1);
                last_gen.insert(block, gen);
                gen
            };
            self.changed();
            (block, gen)
        };
        if let Some(counts) = &self.counts {
            // A reused block starts with the new node's refcount (1).
            counts.set_refs(block, 0);
            counts.live.fetch_add(1, Ordering::Relaxed);
        }
        {
            let mut cache = self.cache.write().unwrap();
            // Evict if full (same policy as lock_loaded).
            self.evict_to_cap(&mut cache);
            cache.insert(
                block,
                CacheEntry {
                    node: Arc::new(node),
                    gen,
                    dirty: true, // so eviction skips it until flushed
                    frozen: false,
                    used: AtomicU64::new(self.tick()),
                },
            );
            self.dirty.fetch_add(1, Ordering::Relaxed);
        }
        Ok(NodeId { idx: block, gen })
    }

    fn take(&self, id: NodeId) -> Result<Node<K, V>, StoreError> {
        let mut cache = self.lock_loaded(id)?;
        debug_assert_eq!(cache[&id.idx].node.refcount, 1, "take of shared node");
        let mut entry = cache.remove(&id.idx).expect("loaded above");
        self.not_dirty(&mut entry);
        self.changed();
        drop(cache);
        self.shared.lock().unwrap().pending_free[0].push(id.idx);
        if let Some(counts) = &self.counts {
            counts.freed(id.idx);
        }
        // Caller owns the only reference (debug_asserted above).
        Ok(Arc::try_unwrap(entry.node).unwrap_or_else(|a| (*a).clone()))
    }

    fn inc_ref(&self, id: NodeId) -> Result<(), StoreError> {
        let Some(counts) = &self.counts else {
            return Ok(());
        };
        let mut cache = self.lock_loaded(id)?;
        let e = cache.get_mut(&id.idx).expect("loaded above");
        // Frozen nodes can have their refcount adjusted without a rewrite
        // (CoW forbids rewriting committed blocks); `refs` keeps the
        // new value authoritative across cache eviction.
        let node = Arc::make_mut(&mut e.node);
        node.refcount += 1;
        self.changed();
        // Before the cache is unlocked: a reload must see the new value.
        counts.set_refs(id.idx, node.refcount);
        Ok(())
    }

    fn dec_ref(&self, id: NodeId) -> Result<(), StoreError> {
        let Some(counts) = &self.counts else {
            return Ok(());
        };
        // Iterative post-order release.
        let mut stack = vec![id];
        while let Some(nid) = stack.pop() {
            // Decrement; if it hits zero, extract children (without holding
            // the lock across the recursive frees below).
            let children = {
                let mut cache = self.lock_loaded(nid)?;
                let e = cache.get_mut(&nid.idx).expect("loaded above");
                let node = Arc::make_mut(&mut e.node);
                node.refcount -= 1;
                self.changed();
                if node.refcount == 0 {
                    Some(node.children.clone())
                } else {
                    // Freed nodes drop their entry in free_block.
                    counts.set_refs(nid.idx, node.refcount);
                    None
                }
            };
            if let Some(children) = children {
                // Queue children before freeing (their blocks are untouched).
                stack.extend(children.iter().copied());
                self.free_block(nid.idx);
            }
        }
        Ok(())
    }

    fn counts_references(&self) -> bool {
        self.counts.is_some()
    }

    fn let_go(&self, id: NodeId) -> Result<(), StoreError> {
        if self.counts.is_some() {
            return self.dec_ref(id);
        }
        let listed = {
            let mut shared = self.shared.lock().unwrap();
            let listed = !self.apart && shared.newest.fate(id.idx) != Fate::Free;
            match listed {
                true => shared.let_go(id.idx),
                false => shared.pending_free[0].push(id.idx),
            }
            listed
        };
        // One that a snapshot has may not be written yet: the next flush
        // does that, as for the nodes that stay.
        if !listed || wrong(Wrong::ForgetsDirty) {
            if let Some(mut e) = self.cache.write().unwrap().remove(&id.idx) {
                self.not_dirty(&mut e);
            }
        }
        self.changed();
        Ok(())
    }

    fn flush(&self) -> Result<bool, StoreError> {
        // T1/deadlock fix: Do NOT hold the cache lock while doing I/O.
        // Collect dirty data first, then do I/O without the lock,
        // then re-acquire to mark clean.
        let prepared = self.prepare_flush();
        if prepared.is_empty() {
            return Ok(false);
        }
        // Do the I/O without holding the cache lock. The device handle
        // (self.dev) does not require the cache lock.
        for (block, buf) in &prepared {
            self.dev.write_block(*block, buf)?;
        }
        self.finish_flush(&prepared.iter().map(|(b, _)| *b).collect::<Vec<_>>());
        Ok(true)
    }

    /// Prepare flush: encode dirty nodes, return (block, data) pairs.
    /// Caller must NOT hold the cache lock during the subsequent I/O.
    fn prepare_flush(&self) -> Vec<(u64, [u8; BLOCK_SIZE])> {
        let cache = self.cache.read().unwrap();
        let dirty: Vec<u64> = cache
            .iter()
            .filter(|(_, e)| e.dirty)
            .map(|(b, _)| *b)
            .collect();
        let mut out = Vec::with_capacity(dirty.len());
        for block in dirty {
            let e = &cache[&block];
            let buf = encode_node(&e.node, e.gen);
            out.push((block, buf));
        }
        out
    }

    /// Finish flush: mark blocks clean and freeze the cache.
    fn finish_flush(&self, blocks: &[u64]) {
        let mut cache = self.cache.write().unwrap();
        for block in blocks {
            if let Some(e) = cache.get_mut(block) {
                self.not_dirty(e);
            }
        }
        for e in cache.values_mut() {
            e.frozen = true;
        }
    }

    fn shared_arc(&self) -> Option<std::sync::Arc<std::sync::Mutex<Shared>>> {
        Some(self.shared.clone())
    }

    fn live(&self) -> usize {
        self.counts().live.load(Ordering::Relaxed) as usize
    }

    fn reachable(&self, root: NodeId) -> Result<usize, StoreError> {
        let mut seen = std::collections::HashSet::new();
        let mut stack = vec![root];
        while let Some(id) = stack.pop() {
            if !seen.insert((id.idx, id.gen)) {
                continue;
            }
            // Clone child ids (Arc derefs to Node).
            let children = self.get(id)?.children.clone();
            stack.extend(children);
        }
        Ok(seen.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::FileDevice;
    use crate::btree::BTree;
    use crate::engine::{Extent, ExtentKey};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    /// Throwaway device + bitmap for store tests. File is removed on drop.
    pub struct TestDevice {
        pub shared: Arc<Mutex<Shared>>,
        path: std::path::PathBuf,
    }

    impl TestDevice {
        pub fn new(blocks: u64) -> Self {
            let n = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!(
                "churnfs-store-test-{}-{}.img",
                std::process::id(),
                n
            ));
            let dev = FileDevice::create(&path, blocks).unwrap();
            let dev: Arc<dyn BlockDevice> = Arc::new(dev);
            let bblocks = bitmap_blocks_for(blocks);
            let mut bitmap =
                crate::bitmap::PagedBitmap::new(blocks, bblocks).with_device(Arc::clone(&dev), 1);
            bitmap.set(0).unwrap(); // reserved
                                    // Reserve the bitmap blocks themselves.
            for b in 1..1 + bblocks {
                bitmap.set(b).unwrap();
            }
            bitmap.flush_dirty().unwrap();
            bitmap.mark_all_clean();
            TestDevice {
                shared: Arc::new(Mutex::new(Shared::new(
                    Arc::clone(&dev),
                    crate::space::SpaceMap::Bitmap(bitmap),
                ))),
                path,
            }
        }

        pub fn arena<K: BlockCodec + Ord + Clone, V: BlockCodec + Clone>(
            &self,
            t: usize,
        ) -> Arc<BlockArena<K, V>> {
            Arc::new(BlockArena::new(Arc::clone(&self.shared), t))
        }
    }

    impl Drop for TestDevice {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    #[test]
    fn node_roundtrip() {
        let node = Node {
            keys: vec![7u64, 42u64],
            vals: vec![70u64, 420u64],
            children: vec![
                NodeId { idx: 11, gen: 3 },
                NodeId { idx: 12, gen: 1 },
                NodeId { idx: 13, gen: 9 },
            ],
            refcount: 2,
        };
        let buf = encode_node(&node, 5);
        let (back, gen) = decode_node::<u64, u64>(99, &buf).unwrap();
        assert_eq!(gen, 5);
        assert_eq!(back.keys, node.keys);
        assert_eq!(back.vals, node.vals);
        assert_eq!(back.children, node.children);
        assert_eq!(back.refcount, 2);

        // Corruption is detected.
        let mut bad = buf;
        bad[100] ^= 0xff;
        assert!(matches!(
            decode_node::<u64, u64>(99, &bad),
            Err(StoreError::Corrupt { .. })
        ));
    }

    #[test]
    fn arena_alloc_get_persists() {
        let td = TestDevice::new(256);
        let arena = td.arena::<u64, u64>(4);
        let a = Arc::clone(&arena);
        let id = a.alloc(Node::leaf()).unwrap();
        a.with_mut(id, |n| n.keys.push(1)).unwrap();
        a.with_mut(id, |n| n.vals.push(2)).unwrap();
        a.flush().unwrap();
        drop(a);

        // Re-read through a fresh arena over the same device: the node must
        // come back from disk with its refcount.
        let arena2 = td.arena::<u64, u64>(4);
        let b = Arc::clone(&arena2);
        let n = b.get(id).unwrap();
        assert_eq!(n.keys, vec![1u64]);
        assert_eq!(n.refcount, 1);
    }

    /// A node split that finds no space must not lose the entries it was
    /// about to move.
    #[test]
    fn no_space_in_a_split_loses_nothing() {
        for blocks in 4..24 {
            let td = TestDevice::new(blocks);
            let arena = td.arena::<u64, u64>(2);
            let root = arena.alloc(Node::leaf()).unwrap();
            let mut t = crate::btree::BTree::<u64, u64, _, 2>::open(arena, root, 0).counted(1);
            let mut n = 0u64;
            let e = loop {
                match t.insert(n, n * 10) {
                    Ok(_) => n += 1,
                    Err(e) => break e,
                }
            };
            assert!(matches!(e, StoreError::NoSpace), "{e:?}");
            t.verify().unwrap();
            let want: Vec<_> = (0..n).map(|k| (k, k * 10)).collect();
            assert_eq!(t.to_sorted_vec().unwrap(), want, "{blocks} blocks");
            assert_eq!(t.nodes(), Some(t.reachable_node_count() as u64));
        }
    }

    /// Changes that stop anywhere for lack of space: the tree still knows how
    /// many nodes it has.
    #[test]
    fn no_space_leaves_the_right_node_count() {
        let mut stopped = 0;
        for seed in 0..40u64 {
            let td = TestDevice::new(2000);
            let arena = td.arena::<u64, u64>(2);
            let root = arena.alloc(Node::leaf()).unwrap();
            let mut t = BTree::<u64, u64, _, 2>::open(arena.clone(), root, 0).counted(1);
            for k in 0..60 {
                t.insert(k * (seed + 7) % 61, k).unwrap();
            }
            for k in 0..61 {
                // All nodes are committed and shared now.
                let _snapshot = t.snapshot();
                arena.flush().unwrap();
                for free in 0..40 {
                    let taken: Vec<u64> = {
                        let mut sh = td.shared.lock().unwrap();
                        let n = sh.space.free_count().saturating_sub(free);
                        (0..n)
                            .map(|_| sh.space.alloc(BlockUse::Node).unwrap().unwrap())
                            .collect()
                    };
                    let k = (k * 17 + seed) % 61;
                    let r = match seed % 2 {
                        0 => t.remove(&k),
                        _ => t.insert(k + 100, k),
                    };
                    let mut sh = td.shared.lock().unwrap();
                    let freed = std::mem::take(&mut sh.pending_free[0]);
                    for b in taken.into_iter().chain(freed) {
                        sh.space.release(b).unwrap();
                    }
                    drop(sh);
                    assert_eq!(t.nodes(), Some(t.reachable_node_count() as u64));
                    match r {
                        Ok(_) => break,
                        Err(StoreError::NoSpace) => stopped += 1,
                        Err(e) => panic!("{e}"),
                    }
                }
            }
        }
        assert!(stopped > 1000, "{stopped}");
    }

    /// A tree and what is in it.
    type Version<const T: usize> = (BTree<u64, u64, BlockArena<u64, u64>, T>, BTreeMap<u64, u64>);

    /// The versions of a tree: sizes, order and refcounts of all nodes are
    /// right, and nothing else is allocated. Returns the height of the last.
    fn check_versions<const T: usize>(
        a: &BlockArena<u64, u64>,
        snaps: &[Version<T>],
        root: NodeId,
        model: &BTreeMap<u64, u64>,
    ) -> u64 {
        let snaps = snaps.iter().map(|(t, model)| (t.root_id(), model));
        let mut parents: HashMap<NodeId, u32> = HashMap::new();
        let mut height = 0;
        for (root, want) in snaps.chain([(root, model)]) {
            *parents.entry(root).or_default() += 1;
            let mut got = Vec::new();
            let mut leaves = std::collections::HashSet::new();
            let mut stack = vec![(root, 1)];
            while let Some((id, level)) = stack.pop() {
                let n = a.get(id).unwrap();
                assert!(n.keys.len() < 2 * T, "a node with {} keys", n.keys.len());
                assert!(id == root || n.keys.len() >= T - 1);
                assert!(id != root || n.is_leaf() || !n.keys.is_empty());
                assert_eq!(n.vals.len(), n.keys.len());
                got.extend(n.keys.iter().copied().zip(n.vals.iter().copied()));
                if n.is_leaf() {
                    leaves.insert(level);
                } else {
                    assert_eq!(n.children.len(), n.keys.len() + 1);
                }
                stack.extend(n.children.iter().map(|&c| (c, level + 1)));
            }
            assert_eq!(leaves.len(), 1, "leaves at several levels");
            height = leaves.into_iter().next().unwrap();
            got.sort();
            assert!(got.iter().map(|(k, v)| (k, v)).eq(want.iter()));
        }
        let mut stack: Vec<NodeId> = parents.keys().copied().collect();
        let mut seen: std::collections::HashSet<NodeId> = stack.iter().copied().collect();
        while let Some(id) = stack.pop() {
            for &c in &a.get(id).unwrap().children {
                *parents.entry(c).or_default() += 1;
                if seen.insert(c) {
                    stack.push(c);
                }
            }
        }
        for (id, count) in &parents {
            assert_eq!(a.get(*id).unwrap().refcount, *count, "refcount of {id:?}");
        }
        assert_eq!(a.live(), parents.len(), "nodes nobody uses");
        height
    }

    /// Removes ranges, or with `put` replaces them by up to three entries.
    fn remove_ranges<const T: usize>(seed: u64, put: bool) {
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 8) % n
        };
        let td = TestDevice::new(4000);
        let a = td.arena::<u64, u64>(T);
        let root = a.alloc(Node::leaf()).unwrap();
        let mut t = BTree::<u64, u64, _, T>::open(Arc::clone(&a), root, 0).counted(1);
        let mut model = BTreeMap::new();
        // Changes, commits and snapshots in turns. What a commit frees is not
        // given back: this counts what is allocated.
        let mut snaps: Vec<Version<T>> = Vec::new();
        let n = [0, 1, 5, 30, 200, 600][rnd(6) as usize];
        for _ in 0..rnd(4) {
            for _ in 0..n {
                let k = rnd(n * 2);
                if rnd(3) == 0 {
                    assert_eq!(t.remove(&k).unwrap(), model.remove(&k));
                } else {
                    let v = rnd(1 << 40);
                    assert_eq!(t.insert(k, v).unwrap(), model.insert(k, v));
                }
            }
            match rnd(3) {
                0 => drop(a.flush().unwrap()),
                1 if snaps.len() < 3 => snaps.push((t.snapshot(), model.clone())),
                _ => {}
            }
        }
        for _ in 0..4 {
            let from = rnd(n * 2 + 1);
            let (lo, hi) = match rnd(6) {
                0 => (0, u64::MAX),
                1 => (from, from),
                2 => (from, u64::MAX),
                3 => (0, from),
                4 => (from, from + rnd(8)),
                _ => (from, from + rnd(n + 1)),
            };
            let mut new: Vec<(u64, u64)> = Vec::new();
            if put && lo <= hi {
                for _ in 0..rnd(4) {
                    let k = lo + rnd((hi - lo).min(1000) + 1);
                    if new.iter().all(|(have, _)| *have != k) {
                        new.push((k, rnd(1 << 40)));
                    }
                }
                new.sort();
            }
            let height = check_versions::<T>(&a, &snaps, t.root_id(), &model);
            let before = (t.root_id(), t.len(), t.nodes());
            // With 0, 1, 2, ... free blocks, until it works.
            for free in 0.. {
                let (taken, changes) = {
                    let mut sh = td.shared.lock().unwrap();
                    let n = sh.space.free_count() - free;
                    let taken: Vec<u64> = (0..n)
                        .map(|_| sh.space.alloc(BlockUse::Node).unwrap().unwrap())
                        .collect();
                    (taken, sh.pending_free[0].len())
                };
                let mut got = Vec::new();
                let r = t.replace_range(&lo, &hi, new.clone(), |v| got.push(*v));
                let mut sh = td.shared.lock().unwrap();
                for b in taken {
                    sh.space.release(b).unwrap();
                }
                if let Err(e) = r {
                    assert!(matches!(e, StoreError::NoSpace), "{e:?}");
                    assert!(got.is_empty());
                    // What it took is on the way back.
                    assert_eq!(sh.pending_free[0].len() as u64, changes as u64 + free);
                    for b in sh.pending_free[0].split_off(changes) {
                        sh.space.release(b).unwrap();
                    }
                    drop(sh);
                    assert_eq!((t.root_id(), t.len(), t.nodes()), before);
                    check_versions::<T>(&a, &snaps, t.root_id(), &model);
                    continue;
                }
                drop(sh);
                let most = match new.len() {
                    0 => 2 * height - 1,
                    _ => 3 * height,
                };
                assert!(free <= most, "{free} blocks, height {height}");
                let mut want: Vec<u64> = model.range(lo..=hi).map(|(_, v)| *v).collect();
                model.retain(|k, _| !(lo..=hi).contains(k));
                model.extend(new.iter().copied());
                assert_eq!(r.unwrap(), want.len());
                got.sort();
                want.sort();
                assert_eq!(got, want);
                assert_eq!(t.len(), model.len());
                assert_eq!(t.nodes(), Some(t.reachable_node_count() as u64));
                break;
            }
            check_versions::<T>(&a, &snaps, t.root_id(), &model);
        }
    }

    /// Against a model, in trees that are new, committed or shared with
    /// snapshots, and with every allocation failing.
    #[test]
    fn a_range_is_removed_in_a_few_nodes_or_not_at_all() {
        for seed in 0..60 {
            remove_ranges::<2>(seed, false);
            remove_ranges::<3>(seed, false);
            remove_ranges::<7>(seed, false);
        }
    }

    #[test]
    fn a_range_is_replaced_in_a_few_nodes_or_not_at_all() {
        for seed in 100..160 {
            remove_ranges::<2>(seed, true);
            remove_ranges::<3>(seed, true);
            remove_ranges::<7>(seed, true);
        }
    }

    /// The only key that goes is in the root, between two full leaves, and
    /// three come: no two nodes can hold that. The root is full too.
    #[test]
    fn two_full_leaves_and_three_entries_become_three_leaves() {
        fn replace<const T: usize>() {
            let td = TestDevice::new(100);
            let a = td.arena::<u64, u64>(T);
            let n = 2 * T as u64;
            // Leaf i has the keys i * n to i * n + n - 2, the root those between.
            let node = |keys: Vec<u64>, children| {
                let keys: Vec<u64> = keys.iter().map(|k| k * 10).collect();
                let (vals, refcount) = (keys.clone(), 1);
                a.alloc(Node {
                    keys,
                    vals,
                    children,
                    refcount,
                })
                .unwrap()
            };
            let leaf = |i| node((i * n..i * n + n - 1).collect(), vec![]);
            let leaves = (0..n).map(leaf).collect();
            let root = node((1..n).map(|i| i * n - 1).collect(), leaves);
            let mut model: BTreeMap<u64, u64> = (0..n * n - 1).map(|k| (k * 10, k * 10)).collect();
            let t = BTree::<u64, u64, _, T>::open(Arc::clone(&a), root, model.len());
            let mut t = t.counted(n + 1);
            a.flush().unwrap(); // or the nodes may change in place
            assert_eq!(check_versions::<T>(&a, &[], root, &model), 2);

            let free = || td.shared.lock().unwrap().space.free_count();
            let (had, k) = (free(), (n - 1) * 10);
            let new = [(k, 1), (k + 1, 2), (k + 2, 3)];
            let gone = t.replace_range(&k, &(k + 2), new.into(), |_| ()).unwrap();
            model.extend(new);
            assert_eq!((gone, t.len()), (1, model.len()));
            assert_eq!(had - free(), 6, "three for each of the two levels");
            assert_eq!(check_versions::<T>(&a, &[], t.root_id(), &model), 3);
        }
        replace::<2>();
        replace::<3>();
    }

    /// A tree of an object volume, whose nodes have no counts: each one that
    /// the live tree has no more is free, or is on the list of the newest
    /// snapshot that has it, once.
    fn nodes_get_on_the_right_list<const T: usize>(seed: u64) {
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 8) % n
        };
        let td = TestDevice::new(20_000);
        let space = crate::space::BumpSpace::new(16, 20_000);
        let shared = Shared::new(
            Arc::clone(&td.shared.lock().unwrap().dev),
            crate::space::SpaceMap::Bump(space),
        );
        let shared = Arc::new(Mutex::new(shared));
        let (a, root) = BlockArena::<u64, u64>::new_tree(Arc::clone(&shared), T).unwrap();
        a.set_cache_cap(1);
        let mut t = BTree::<u64, u64, _, T>::open(Arc::clone(&a), root, 0).counted(1);
        let mut model = BTreeMap::new();
        let mut snaps: Vec<(Newest, NodeId, BTreeMap<u64, u64>)> = Vec::new();
        for step in 0..400 {
            let k = rnd(300);
            match rnd(20) {
                0..=10 => assert_eq!(t.insert(k, step).unwrap(), model.insert(k, step)),
                11..=14 => assert_eq!(t.remove(&k).unwrap(), model.remove(&k)),
                15 => {
                    t.remove_range(&k, &(k + 20), |_| ()).unwrap();
                    model.retain(|m, _| !(k..=k + 20).contains(m));
                }
                16 => {
                    let new: Vec<_> = (k..k + step % 4).map(|k| (k, step)).collect();
                    t.replace_range(&k, &(k + 3), new.clone(), |_| ()).unwrap();
                    model.retain(|m, _| !(k..=k + 3).contains(m));
                    model.extend(new);
                }
                17 => {
                    let mut sh = shared.lock().unwrap();
                    let boundary = sh.space.bump_mut().unwrap().seal();
                    let id = snaps.len() as u64 + 1;
                    sh.newest = Newest { id, boundary };
                    snaps.push((sh.newest, t.root_id(), model.clone()));
                }
                _ => drop(a.flush().unwrap()),
            }
            if step % 20 != 0 {
                continue;
            }
            t.verify().unwrap();
            assert!(t.to_sorted_vec().unwrap().iter().copied().eq(model.clone()));
            let mut has = HashMap::new();
            for (snap, root, model) in &snaps {
                let old = BTree::<u64, u64, _, T>::open(Arc::clone(&a), *root, 0);
                let ids = old.verify().unwrap();
                has.extend(ids.iter().map(|id| (id.idx, snap.id)));
                let old = old.to_sorted_vec().unwrap();
                assert!(old.iter().copied().eq(model.clone()), "snapshot {snap:?}");
            }
            let live = t.verify().unwrap();
            assert_eq!(t.nodes(), Some(live.len() as u64));
            has.retain(|b, _| live.iter().all(|id| id.idx != *b));
            let sh = shared.lock().unwrap();
            let mut left: Vec<(u64, u64)> = has.into_iter().map(|(b, id)| (id, b)).collect();
            let mut listed = sh.left.clone();
            left.sort();
            listed.sort();
            assert_eq!(listed, left, "seed {seed}, step {step}");
            let mut all: Vec<u64> = sh.pending_free[0].clone();
            all.extend(listed.iter().map(|(_, b)| *b));
            all.extend(live.iter().map(|id| id.idx));
            let n = all.len() as u64;
            all.sort();
            all.dedup();
            assert_eq!(all.len() as u64, n, "a block is at two places");
            assert_eq!(n, sh.space.bump().unwrap().in_use());
        }
    }

    #[test]
    fn a_tree_without_counts_says_which_nodes_it_lets_go() {
        for seed in 0..30 {
            nodes_get_on_the_right_list::<2>(seed);
            nodes_get_on_the_right_list::<3>(seed);
        }
    }

    /// A refcount bump on a committed node (a snapshot pin) is never
    /// written to its block; it must survive cache eviction.
    #[test]
    fn rc_on_frozen_node_survives_eviction() {
        let td = TestDevice::new(256);
        let a = td.arena::<u64, u64>(4);
        let id = a.alloc(Node::leaf()).unwrap();
        a.flush().unwrap(); // commit: node is frozen, rc 1 on disk
        a.inc_ref(id).unwrap();
        assert_eq!(a.get(id).unwrap().refcount, 2);
        a.cache.write().unwrap().clear(); // as LRU eviction would
        assert_eq!(a.get(id).unwrap().refcount, 2, "override lost on reload");
        // Back to one owner, then free: the override is dropped with it.
        a.dec_ref(id).unwrap();
        assert_eq!(a.get(id).unwrap().refcount, 1);
        a.dec_ref(id).unwrap();
        assert_eq!(a.rc_override_len(), 0);
    }

    /// After reopen, `rebuild_refcounts` restores counts the disk lost:
    /// a child shared by two committed parents, one root pinned twice.
    #[test]
    fn rebuild_refcounts_restores_sharing() {
        let td = TestDevice::new(256);
        let (child, p1, p2) = {
            let a = td.arena::<u64, u64>(4);
            let child = a.alloc(Node::leaf()).unwrap();
            let parent = |a: &BlockArena<u64, u64>| {
                a.alloc(Node {
                    keys: vec![],
                    vals: vec![],
                    children: vec![child],
                    refcount: 1,
                })
                .unwrap()
            };
            let p1 = parent(&a);
            a.flush().unwrap();
            // Share child with a second parent after it was committed: its
            // on-disk refcount stays 1.
            a.inc_ref(child).unwrap();
            let p2 = parent(&a);
            a.flush().unwrap();
            (child, p1, p2)
        };
        // Fresh arena = reopen. The disk says rc 1 everywhere.
        let b = td.arena::<u64, u64>(4);
        assert_eq!(b.get(child).unwrap().refcount, 1);
        // p1 is held twice (live root + snapshot pin), p2 once.
        let n = b.rebuild_refcounts(&[p1, p1, p2]).unwrap();
        assert_eq!(n, 3);
        assert_eq!(b.get(child).unwrap().refcount, 2);
        assert_eq!(b.get(p1).unwrap().refcount, 2);
        assert_eq!(b.get(p2).unwrap().refcount, 1);
        // Dropping p2 must not free the child p1 still references.
        b.dec_ref(p2).unwrap();
        assert_eq!(b.get(child).unwrap().refcount, 1);
    }

    /// Nodes that a change has read stay until it is done.
    #[test]
    fn kept_nodes_are_not_evicted() {
        let td = TestDevice::new(256);
        let (a, ids) = leaves(&td, 10);
        a.set_cache_cap(2);
        a.keep_nodes(true);
        for id in &ids {
            a.get(*id).unwrap();
        }
        assert_eq!(a.cache.read().unwrap().len(), 10);
        a.keep_nodes(false);
        assert!(a.cache.read().unwrap().len() <= 2);
    }

    /// `n` committed leaves in the cache of a new arena; leaf i holds key i.
    fn leaves(td: &TestDevice, n: u64) -> (Arc<BlockArena<u64, u64>>, Vec<NodeId>) {
        let a = td.arena::<u64, u64>(4);
        let ids = (0..n)
            .map(|k| {
                a.alloc(Node {
                    keys: vec![k],
                    vals: vec![k * 10],
                    children: vec![],
                    refcount: 1,
                })
                .unwrap()
            })
            .collect();
        a.flush().unwrap();
        (a, ids)
    }

    /// Between loading a node and using it, a reader must not lose it to
    /// the eviction done for another reader's miss.
    #[test]
    fn eviction_never_takes_a_node_from_its_reader() {
        let td = TestDevice::new(256);
        let (a, ids) = leaves(&td, 64);
        a.set_cache_cap(2);
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|s| {
            for t in 0..8u64 {
                let (a, ids, start) = (&a, &ids, &start);
                s.spawn(move || {
                    let mut x = t + 1;
                    start.wait();
                    for _ in 0..3000 {
                        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let k = (x >> 33) % 64;
                        assert_eq!(a.get(ids[k as usize]).unwrap().keys, [k]);
                    }
                });
            }
        });
        assert!(a.cache.read().unwrap().len() <= 2);
    }

    #[test]
    fn evicts_the_least_recently_used() {
        let td = TestDevice::new(256);
        let (a, ids) = leaves(&td, 5);
        a.cache.write().unwrap().clear();
        a.set_cache_cap(4);
        // The use of 0 makes 1 the oldest when 4 needs room.
        for i in [0, 1, 2, 0, 3, 4] {
            a.get(ids[i]).unwrap();
        }
        let cache = a.cache.read().unwrap();
        let cached: Vec<usize> = (0..5)
            .filter(|&i| cache.contains_key(&ids[i].idx))
            .collect();
        assert_eq!(cached, [0, 2, 3, 4]);
    }

    /// A dirty node may exist nowhere but in the cache.
    #[test]
    fn dirty_nodes_are_never_evicted() {
        let td = TestDevice::new(256);
        let (a, clean) = leaves(&td, 10);
        a.set_cache_cap(2);
        let dirty: Vec<NodeId> = (0..10u64)
            .map(|k| {
                let id = a.alloc(Node::leaf()).unwrap();
                a.get(clean[k as usize]).unwrap();
                a.with_mut(id, |n| {
                    n.keys.push(100 + k);
                    n.vals.push(k);
                })
                .unwrap();
                id
            })
            .collect();
        for id in &clean {
            a.get(*id).unwrap();
        }
        {
            let cache = a.cache.read().unwrap();
            for (k, id) in dirty.iter().enumerate() {
                assert!(cache[&id.idx].dirty);
                assert_eq!(cache[&id.idx].node.keys, [100 + k as u64]);
            }
        }
        a.flush().unwrap();
        // The next load brings the cache back to its limit.
        a.get(clean[0]).unwrap();
        assert!(a.cache.read().unwrap().len() <= 2);
        a.cache.write().unwrap().clear();
        for (k, id) in dirty.iter().enumerate() {
            assert_eq!(a.get(*id).unwrap().keys, [100 + k as u64]);
        }
    }

    #[test]
    fn max_keys_sanity() {
        // (key size, value size, min-degree) for each engine tree.
        assert!(2 * 13 - 1 <= max_keys_per_node(8, 128)); // inodes
        assert!(2 * 23 - 1 <= max_keys_per_node(17, 55)); // dirs
        assert!(2 * 42 - 1 <= max_keys_per_node(13, 23)); // extents
        assert!(2 * 14 - 1 <= max_keys_per_node(8, 124)); // snapshots
        assert_eq!(max_keys_per_node(13, 23), 84);
    }

    /// What is stored, byte for byte, for nodes of the extent tree.
    #[test]
    fn the_bytes_of_nodes() {
        let key = |ino, off| ExtentKey { ino, off };
        let entry = |ino: u8, off: u8, place: [u8; 7], sums: &[u8]| {
            let mut raw = vec![ino, 0, 0, 0, 0, 0, 0, 0, off, 0, 0, 0, 0];
            raw.extend(place);
            raw.extend(sums.iter().flat_map(|s| [*s, 0, 0, 0]));
            raw.resize(36, 0);
            raw
        };
        let (two, one) = (Extent::run(9, &[1, 2]), Extent::one(0x0201, 3));
        let mut node = Node {
            keys: vec![key(5, 2), key(6, 0)],
            vals: vec![two, one],
            children: vec![],
            refcount: 1,
        };
        let entries = [
            entry(5, 2, [9, 0, 0, 0, 0, 0, 0x40], &[1, 2]),
            entry(6, 0, [1, 2, 0, 0, 0, 0, 0], &[3]),
        ];
        let leaf = encode_node(&node, 7);
        let head = [0x2e, 0xb7, 1, 0, 1, 0, 0, 0, 7, 0, 0, 0, 2, 0, 0, 0];
        assert_eq!(leaf[..16], head);
        assert_eq!(leaf[32..104], entries.concat());
        assert!(leaf[104..].iter().all(|b| *b == 0));
        let (again, gen) = decode_node::<ExtentKey, Extent>(0, &leaf).unwrap();
        assert_eq!(
            (again.keys, again.vals, gen),
            (node.keys.clone(), node.vals.clone(), 7)
        );

        node.children = (1..=3)
            .map(|n| NodeId {
                idx: n,
                gen: n as u32 + 16,
            })
            .collect();
        let inner = encode_node(&node, 7);
        let child = |n: u8| vec![n, 0, 0, 0, 0, 0, 0, 0, n + 16, 0, 0, 0];
        let want = [
            child(1),
            entries[0].clone(),
            child(2),
            entries[1].clone(),
            child(3),
        ];
        assert_eq!(inner[2], 0);
        assert_eq!(inner[32..140], want.concat());
        assert!(inner[140..].iter().all(|b| *b == 0));
        let (again, _) = decode_node::<ExtentKey, Extent>(0, &inner).unwrap();
        assert_eq!(again.children, node.children);
    }

    #[test]
    fn a_node_of_any_bytes_does_not_panic() {
        let mut x = 1u64;
        for count in (0..100u32).chain([4096, u32::MAX >> 8]) {
            for leaf in [0, 1] {
                let mut buf = [0u8; BLOCK_SIZE];
                for b in &mut buf[32..] {
                    x = x
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    *b = (x >> 56) as u8;
                }
                buf[0..2].copy_from_slice(&NODE_MAGIC.to_le_bytes());
                buf[2] = leaf;
                buf[12..16].copy_from_slice(&count.to_le_bytes());
                let sum = checksum(&buf);
                buf[16..24].copy_from_slice(&sum.to_le_bytes());
                fuzz::decode_node_bytes(&buf);
                let fits = NODE_HDR + count as usize * 36 <= BLOCK_SIZE;
                let good = decode_node::<ExtentKey, Extent>(0, &buf).is_ok();
                assert!(leaf == 0 || good == fits, "{count} entries");
            }
        }
    }

    #[test]
    fn r4_stale_nodeid_returns_corrupt() {
        // R4: a stale NodeId (wrong generation) must return
        // StoreError::Corrupt, not panic. This simulates use-after-free:
        // allocate a node, free it, reallocate the same block (bumping
        // the generation), then try to load via the old NodeId.
        let td = TestDevice::new(64);
        let arena = td.arena::<u64, u64>(4);
        let a = Arc::clone(&arena);

        // Allocate a node.
        let node = Node {
            keys: vec![1u64],
            vals: vec![10u64],
            children: vec![],
            refcount: 1,
        };
        let id1 = a.alloc(node).unwrap();
        let gen1 = id1.gen;

        // Free it (take with refcount 1).
        let _ = a.take(id1).unwrap();
        // Flush to disk so the generation is persisted.
        a.flush().unwrap();

        // Reallocate: should reuse the same block with bumped generation.
        let node2 = Node {
            keys: vec![2u64],
            vals: vec![20u64],
            children: vec![],
            refcount: 1,
        };
        let id2 = a.alloc(node2).unwrap();
        // The block may or may not be reused; if reused, gen must bump.
        if id2.idx == id1.idx {
            assert!(id2.gen > gen1, "reused block must bump generation");
        }
        a.flush().unwrap();
        drop(a);

        // Try to load via the stale id1 (wrong generation).
        // If the block was reused, this must return Corrupt, not panic.
        // If not reused, the block is free and load will fail differently
        // (but still not panic).
        let arena2 = td.arena::<u64, u64>(4);
        let b = Arc::clone(&arena2);
        // Evict from cache to force disk read.
        b.cache.write().unwrap().clear();
        let stale_id = NodeId {
            idx: id1.idx,
            gen: gen1,
        };
        // Only assert Corrupt if the block was actually reused with a new gen.
        if id2.idx == id1.idx {
            match b.get(stale_id) {
                Err(StoreError::Corrupt { block, .. }) => {
                    assert_eq!(block, id1.idx);
                }
                Ok(_) => panic!("stale NodeId should not load successfully"),
                Err(e) => panic!("expected Corrupt, got {e:?}"),
            }
        }
    }

    /// A device with a sector that cannot be read.
    struct BadSector {
        dev: Arc<dyn BlockDevice>,
        bad: AtomicU64,
    }

    impl BlockDevice for BadSector {
        fn block_count(&self) -> u64 {
            self.dev.block_count()
        }
        fn read_block(&self, n: u64, buf: &mut crate::Block) -> io::Result<()> {
            match n == self.bad.load(Ordering::SeqCst) {
                true => Err(io::Error::other("bad sector")),
                false => self.dev.read_block(n, buf),
            }
        }
        fn write_block(&self, n: u64, buf: &crate::Block) -> io::Result<()> {
            self.dev.write_block(n, buf)
        }
        fn sync(&self) -> io::Result<()> {
            self.dev.sync()
        }
    }

    /// The generation of a reused block comes from the old node. If that
    /// cannot be read, a new node with a guessed one could pass for the old.
    #[test]
    fn a_reused_block_that_cannot_be_read_is_an_error() {
        let td = TestDevice::new(64);
        let leaf = |k: u64| Node {
            keys: vec![k],
            vals: vec![k],
            children: vec![],
            refcount: 1,
        };
        let arena = td.arena::<u64, u64>(4);
        let old = arena.alloc(leaf(1)).unwrap();
        arena.flush().unwrap();
        drop(arena);
        // As after a restart: the block is free, and only the device knows
        // the generation.
        let inner = td.shared.lock().unwrap().dev.clone();
        let dev = Arc::new(BadSector {
            dev: inner,
            bad: AtomicU64::new(old.idx),
        });
        {
            let mut shared = td.shared.lock().unwrap();
            shared.dev = dev.clone();
            shared.bitmap().last_gen.clear();
            shared.space.release(old.idx).unwrap();
        }
        let free = || td.shared.lock().unwrap().space.free_count();
        let before = free();
        let arena = td.arena::<u64, u64>(4);
        for _ in 0..2 {
            let r = arena.alloc(leaf(2));
            assert!(matches!(r, Err(StoreError::Io(_))), "{r:?}");
            assert_eq!(free(), before);
        }
        dev.bad.store(u64::MAX, Ordering::SeqCst);
        let new = arena.alloc(leaf(2)).unwrap();
        assert_eq!((new.idx, new.gen), (old.idx, old.gen + 1));
        assert_eq!(free(), before - 1);
    }
}

/// T3: fuzz helpers (public for cargo-fuzz).
pub mod fuzz {
    use super::*;
    use crate::engine::{Extent, ExtentKey};
    use crate::BLOCK_SIZE;

    /// Fuzz `decode_node` with arbitrary bytes. Must not panic.
    pub fn decode_node_bytes(buf: &[u8]) {
        if buf.len() != BLOCK_SIZE {
            return;
        }
        let mut arr = [0u8; BLOCK_SIZE];
        arr.copy_from_slice(buf);
        // Use u64/u64 as representative K/V.
        let _ = decode_node::<u64, u64>(0, &arr);
        // The tree with the most entries, and what the engine does with them.
        if let Ok((node, _)) = decode_node::<ExtentKey, Extent>(0, &arr) {
            for ext in &node.vals {
                assert_eq!(ext.blocks().count(), ext.sums().len());
            }
        }
    }
}
