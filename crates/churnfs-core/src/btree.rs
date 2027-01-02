//! Copy-on-write B-tree generic over its node storage.
//!
//! The tree algorithm is storage-agnostic: [`NodeStore`] abstracts how nodes
//! are addressed and persisted. [`MemArena`] is the pure in-memory store used
//! for algorithm validation; the block-backed store (`store::BlockArena`)
//! lets the *same* tested algorithm run directly on 4 KiB disk blocks, with
//! child links as `(block, generation)` [`NodeId`]s.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use crate::store::StoreError;
use crate::wanted::{is_wanted, FETCHES};

/// Generational node reference.
///
/// For [`MemArena`], `idx` is a slot index; for `BlockArena`, `idx` is a
/// block number. `gen` must match the slot/block generation: a stale id
/// is an error (`StoreError::Corrupt`) in `BlockArena` and panics in
/// [`MemArena`] (debug), instead of silently corrupting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeId {
    pub idx: u64,
    pub gen: u32,
}

/// Storage backend for B-tree nodes.
///
/// Reads take `&self` and return `Arc<Node>`: a block-backed store may need
/// to fill its cache (i.e. do I/O) on a miss, so implementations use interior
/// mutability (e.g. `RwLock`) for the cache. Fallible because block I/O,
/// checksums, and space exhaustion are real errors.
///
/// The `Arc` enables parallel readers: multiple threads can hold `Arc<Node>`
/// handles without blocking each other. Mutation goes through [`with_mut`],
/// which provides exclusive access to the node's data.
pub trait NodeStore<K, V> {
    /// Fetch a node for reading. Returns a shared `Arc`; cloning it is cheap.
    /// A stale id is an error of the caller: see [`NodeId`].
    fn get(&self, id: NodeId) -> Result<Arc<Node<K, V>>, StoreError>;
    /// Mutate a node in place via a closure. Marks it dirty in block-backed
    /// stores. The caller must ensure the node is uniquely owned and not
    /// committed (see [`ensure_unique`]); implementations use `Arc::make_mut`
    /// so a shared node is cloned rather than mutating a reader's data.
    /// Block-backed stores must refuse frozen (committed) nodes.
    fn with_mut<R>(
        &self,
        id: NodeId,
        f: impl FnOnce(&mut Node<K, V>) -> R,
    ) -> Result<R, StoreError>;
    /// Whether the node's block belongs to the last committed generation.
    /// Committed nodes must never be rewritten in place: mutating them
    /// requires a copy-on-write. Always false for in-memory stores.
    fn is_committed(&self, id: NodeId) -> Result<bool, StoreError>;
    /// Store a fresh node with refcount 1 and return its id.
    /// Fails with [`StoreError::NoSpace`] when the device is full.
    fn alloc(&self, node: Node<K, V>) -> Result<NodeId, StoreError>;
    /// Remove a node and hand back ownership. The caller must own the only
    /// reference; child references transfer to the caller (used by merge).
    fn take(&self, id: NodeId) -> Result<Node<K, V>, StoreError>;
    /// Increment a node's reference count.
    fn inc_ref(&self, id: NodeId) -> Result<(), StoreError>;
    /// Decrement a node's reference count, freeing it (and, recursively,
    /// unreachable children) when it reaches zero.
    fn dec_ref(&self, id: NodeId) -> Result<(), StoreError>;
    /// Do references count? If not, [`Self::inc_ref`] and [`Self::dec_ref`]
    /// do nothing, a node is never found with more than one, and the tree
    /// calls [`Self::let_go`] for each node that it has no more.
    fn counts_references(&self) -> bool {
        true
    }
    /// The tree has this node no more. Of its children nothing is said.
    fn let_go(&self, id: NodeId) -> Result<(), StoreError> {
        self.dec_ref(id)
    }
    /// Persist dirty state. No-op for in-memory stores.
    /// Returns true if any dirty state was actually written.
    ///
    /// DEADLOCK WARNING: Implementations must NOT hold the store lock
    /// while acquiring the shared device lock. Use prepare_flush() and
    /// finish_flush() for two-phase operation.
    fn flush(&self) -> Result<bool, StoreError> {
        Ok(false)
    }
    /// Prepare flush: return (block, encoded_data) for dirty nodes.
    /// Called with the store lock held; must NOT do I/O.
    fn prepare_flush(&self) -> Vec<(u64, crate::Block)> {
        Vec::new()
    }
    /// Finish flush: mark blocks clean. Called with store lock held, after I/O.
    fn finish_flush(&self, _blocks: &[u64]) {}
    /// Get the shared device Arc for I/O (without holding the store lock).
    /// Returns None for in-memory stores.
    fn shared_arc(&self) -> Option<std::sync::Arc<std::sync::Mutex<crate::store::Shared>>> {
        None
    }
    /// Nodes currently allocated (for leak checks). Only of a store that
    /// counts references; else see [`BTree::nodes`].
    fn live(&self) -> usize;
    /// Nodes reachable from `root` (for leak checks).
    fn reachable(&self, root: NodeId) -> Result<usize, StoreError>;
}

/// A B-tree node. Internal nodes interleave `children` around `keys`
/// (`children.len() == keys.len() + 1`); leaf nodes have no children.
/// Child links are [`NodeId`]s resolved by the store.
#[derive(Debug, Clone)]
pub struct Node<K, V> {
    pub keys: Vec<K>,
    pub vals: Vec<V>,
    pub children: Vec<NodeId>,
    pub refcount: u32,
}

impl<K, V> Node<K, V> {
    pub fn leaf() -> Self {
        Self {
            keys: Vec::new(),
            vals: Vec::new(),
            children: Vec::new(),
            refcount: 1,
        }
    }

    pub fn is_leaf(&self) -> bool {
        self.children.is_empty()
    }
}

/// In-memory node store with generational ids and refcounted nodes.
///
/// Uses interior mutability (`RwLock`) so reads take `&self` and can proceed
/// in parallel. Nodes are stored as `Arc<Node>`; `get` clones the Arc (cheap),
/// and `with_mut` uses `Arc::make_mut` for copy-on-write when shared.
pub struct MemArena<K, V> {
    slots: std::sync::RwLock<Vec<Slot<K, V>>>,
    free: std::sync::Mutex<Vec<u64>>,
}

struct Slot<K, V> {
    gen: u32,
    node: Option<Arc<Node<K, V>>>,
}

impl<K, V> MemArena<K, V> {
    pub fn new() -> Self {
        Self {
            slots: std::sync::RwLock::new(Vec::new()),
            free: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn check_gen(slots: &[Slot<K, V>], id: NodeId) {
        let slot = &slots[id.idx as usize];
        debug_assert_eq!(slot.gen, id.gen, "stale NodeId");
    }
}

impl<K, V> Default for MemArena<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Clone, V: Clone> NodeStore<K, V> for MemArena<K, V> {
    fn get(&self, id: NodeId) -> Result<Arc<Node<K, V>>, StoreError> {
        let slots = self.slots.read().unwrap();
        Self::check_gen(&slots, id);
        Ok(Arc::clone(
            slots[id.idx as usize]
                .node
                .as_ref()
                .expect("dangling NodeId"),
        ))
    }

    fn with_mut<R>(
        &self,
        id: NodeId,
        f: impl FnOnce(&mut Node<K, V>) -> R,
    ) -> Result<R, StoreError> {
        let mut slots = self.slots.write().unwrap();
        Self::check_gen(&slots, id);
        let arc = slots[id.idx as usize]
            .node
            .as_mut()
            .expect("dangling NodeId");
        let node = Arc::make_mut(arc);
        Ok(f(node))
    }

    fn is_committed(&self, _id: NodeId) -> Result<bool, StoreError> {
        // In-memory trees have no generations; everything is mutable.
        Ok(false)
    }

    fn alloc(&self, node: Node<K, V>) -> Result<NodeId, StoreError> {
        debug_assert_eq!(node.refcount, 1);
        let mut free = self.free.lock().unwrap();
        let mut slots = self.slots.write().unwrap();
        if let Some(idx) = free.pop() {
            let slot = &mut slots[idx as usize];
            debug_assert!(slot.node.is_none());
            slot.node = Some(Arc::new(node));
            Ok(NodeId { idx, gen: slot.gen })
        } else {
            let idx = slots.len() as u64;
            slots.push(Slot {
                gen: 0,
                node: Some(Arc::new(node)),
            });
            Ok(NodeId { idx, gen: 0 })
        }
    }

    fn take(&self, id: NodeId) -> Result<Node<K, V>, StoreError> {
        debug_assert_eq!(self.get(id)?.refcount, 1, "take of shared node");
        let mut slots = self.slots.write().unwrap();
        Self::check_gen(&slots, id);
        let slot = &mut slots[id.idx as usize];
        slot.gen += 1;
        self.free.lock().unwrap().push(id.idx);
        let arc = slot.node.take().expect("dangling NodeId");
        // Caller owns the only reference (debug_asserted above); unwrap the Arc.
        Ok(Arc::try_unwrap(arc).unwrap_or_else(|a| (*a).clone()))
    }

    fn inc_ref(&self, id: NodeId) -> Result<(), StoreError> {
        self.with_mut(id, |n| n.refcount += 1)
    }

    fn dec_ref(&self, id: NodeId) -> Result<(), StoreError> {
        // Decrement; if it hits zero, extract children, remove the node,
        // then recursively release children (without holding the lock).
        let children = self.with_mut(id, |n| {
            n.refcount -= 1;
            if n.refcount == 0 {
                Some(n.children.clone())
            } else {
                None
            }
        })?;
        if let Some(children) = children {
            {
                let mut slots = self.slots.write().unwrap();
                Self::check_gen(&slots, id);
                let slot = &mut slots[id.idx as usize];
                slot.gen += 1;
                self.free.lock().unwrap().push(id.idx);
                slot.node.take();
            }
            for c in children {
                self.dec_ref(c)?;
            }
        }
        Ok(())
    }

    fn live(&self) -> usize {
        self.slots
            .read()
            .unwrap()
            .iter()
            .filter(|s| s.node.is_some())
            .count()
    }

    fn reachable(&self, root: NodeId) -> Result<usize, StoreError> {
        let mut count = 0;
        let mut stack = vec![root];
        while let Some(id) = stack.pop() {
            let n = self.get(id)?;
            count += 1;
            stack.extend(n.children.iter().copied());
        }
        Ok(count)
    }
}

/// Returns an id for a node the caller may mutate: the node itself if its
/// refcount is 1, otherwise a fresh copy sharing children (their refcounts
/// bumped), and the tree lets go of the old node.
fn ensure_unique<K: Clone, V: Clone, S: NodeStore<K, V>>(
    a: &S,
    id: NodeId,
) -> Result<NodeId, StoreError> {
    // A node is mutated in place only when it is uniquely owned *and* was
    // allocated in the current (uncommitted) transaction. Committed nodes
    // are immutable: rewriting one would corrupt the fallback generation.
    //
    // Uniquely owned means: logical refcount 1 (no other B-tree parent
    // references it) AND the store's Arc is unshared (strong_count 2 =
    // the slot plus our temporary handle from `get`).
    let node = a.get(id)?;
    if !a.is_committed(id)? && node.refcount == 1 && Arc::strong_count(&node) == 2 {
        return Ok(id);
    }
    let new_node = Node {
        keys: node.keys.clone(),
        vals: node.vals.clone(),
        children: node.children.clone(),
        refcount: 1,
    };
    drop(node);
    let new_id = a.alloc(new_node)?;
    if a.counts_references() {
        let children = a.get(new_id)?.children.clone();
        for c in children {
            a.inc_ref(c)?;
        }
    }
    a.let_go(id)?;
    Ok(new_id)
}

/// A step of a change, see [`BTree::foresee`].
pub(crate) enum Step<K, V> {
    /// Insert the key, or replace its value.
    Put(K),
    /// Insert the key if it is not there, and then remove others near it.
    Insert(K, V),
    /// The same with any keys from the first to the last one.
    PutRange(K, K),
    Remove(K),
    RemoveRange(K, K),
    /// [`BTree::replace_range`], with one entry or more in the place of these
    /// keys.
    Join(K, K, V),
}

/// What changes would do to the tree in `base`, which itself stays as it is:
/// new nodes are only here.
struct Trial<'a, S, K, V> {
    base: &'a S,
    new: Mutex<HashMap<u64, Arc<Node<K, V>>>>,
    /// Numbers that the base does not use, from the largest down.
    next: AtomicU64,
}

impl<S: NodeStore<K, V>, K: Clone, V: Clone> NodeStore<K, V> for Trial<'_, S, K, V> {
    fn get(&self, id: NodeId) -> Result<Arc<Node<K, V>>, StoreError> {
        let new = self.new.lock().unwrap().get(&id.idx).cloned();
        new.map_or_else(|| self.base.get(id), Ok)
    }

    fn with_mut<R>(
        &self,
        id: NodeId,
        f: impl FnOnce(&mut Node<K, V>) -> R,
    ) -> Result<R, StoreError> {
        let mut new = self.new.lock().unwrap();
        let node = new.get_mut(&id.idx).expect("only new nodes change");
        Ok(f(Arc::make_mut(node)))
    }

    fn is_committed(&self, id: NodeId) -> Result<bool, StoreError> {
        Ok(!self.new.lock().unwrap().contains_key(&id.idx))
    }

    fn alloc(&self, node: Node<K, V>) -> Result<NodeId, StoreError> {
        let idx = self.next.fetch_sub(1, Relaxed);
        self.new.lock().unwrap().insert(idx, Arc::new(node));
        Ok(NodeId { idx, gen: 0 })
    }

    fn take(&self, id: NodeId) -> Result<Node<K, V>, StoreError> {
        let node = self.new.lock().unwrap().remove(&id.idx);
        let node = node.expect("only new nodes are taken");
        Ok(Arc::try_unwrap(node).unwrap_or_else(|n| (*n).clone()))
    }

    fn inc_ref(&self, id: NodeId) -> Result<(), StoreError> {
        if let Some(node) = self.new.lock().unwrap().get_mut(&id.idx) {
            Arc::make_mut(node).refcount += 1;
        }
        Ok(())
    }

    /// The base loads a node that it frees. That one was read before in this
    /// operation: it was copied, or its entries were counted.
    fn dec_ref(&self, id: NodeId) -> Result<(), StoreError> {
        let mut new = self.new.lock().unwrap();
        let mut stack = vec![id.idx];
        while let Some(idx) = stack.pop() {
            let Some(node) = new.get_mut(&idx) else {
                continue;
            };
            let node = Arc::make_mut(node);
            node.refcount -= 1;
            if node.refcount == 0 {
                stack.extend(node.children.iter().map(|c| c.idx));
                new.remove(&idx);
            }
        }
        Ok(())
    }

    fn live(&self) -> usize {
        self.new.lock().unwrap().len()
    }

    fn reachable(&self, _root: NodeId) -> Result<usize, StoreError> {
        unreachable!("nobody counts the nodes of a trial")
    }
}

/// A copy-on-write B-tree. Clone-on-write snapshots share structure with the
/// original; dropping a tree releases its references.
///
/// `T` is the minimum degree (nodes hold up to `2T-1` keys); `S` is the node
/// storage backend.
pub struct BTree<K, V, S: NodeStore<K, V>, const T: usize> {
    store: Arc<S>,
    root: NodeId,
    /// Entries. Of an opened tree of extents it starts at the number of data
    /// blocks, which is not less, and only [`Self::to_sorted_vec`] uses it.
    len: usize,
    /// Nodes reachable from `root`, if that is known (see [`Self::counted`]).
    nodes: Option<u64>,
    /// Whether this handle owns a reference on `root` (i.e. it allocated
    /// the root or incremented its refcount). `open` handles borrow the
    /// root from elsewhere (e.g. the superblock) and must not release it.
    owned: bool,
    _types: std::marker::PhantomData<(K, V)>,
}

/// In-memory B-tree (the P1-tested configuration).
pub type MemBTree<K, V, const T: usize = 4> = BTree<K, V, MemArena<K, V>, T>;

impl<K, V, S: NodeStore<K, V>, const T: usize> BTree<K, V, S, T> {
    /// Create a tree from an existing store handle, root id and length
    /// (used when opening block-backed trees from disk).
    pub fn open(store: Arc<S>, root: NodeId, len: usize) -> Self {
        assert!(T >= 2, "minimum degree T must be >= 2");
        BTree {
            store,
            root,
            len,
            nodes: None,
            owned: false,
            _types: std::marker::PhantomData,
        }
    }

    /// Say how many nodes the tree has, to keep count of them from here on.
    pub fn counted(mut self, nodes: u64) -> Self {
        self.nodes = Some(nodes);
        self
    }

    /// Nodes reachable from the root, without a walk: of a new tree, and of
    /// one opened with [`Self::counted`]. Unlike `live` of the store it leaves
    /// out nodes that only snapshots hold.
    pub fn nodes(&self) -> Option<u64> {
        self.nodes
    }

    /// Current root id (changes across CoW mutations; recorded at commit).
    pub fn root_id(&self) -> NodeId {
        self.root
    }

    /// Share an arbitrary node (used to pin snapshot roots).
    pub fn share(&self, id: NodeId) -> Result<(), StoreError> {
        self.store.inc_ref(id)
    }

    /// Release an arbitrary node, reclaiming unreachable blocks
    /// (used to drop snapshot roots).
    pub fn release(&self, id: NodeId) -> Result<(), StoreError> {
        self.store.dec_ref(id)
    }

    /// Share the store handle (used to open snapshot views).
    pub fn store_handle(&self) -> Arc<S> {
        Arc::clone(&self.store)
    }

    /// Nodes reachable from the current root (for seeding a reopened
    /// store's live-node count, and for leak checks).
    pub fn count_reachable(&self) -> Result<usize, StoreError> {
        self.store.reachable(self.root)
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Levels of nodes; 1 if the root is a leaf.
    pub fn height(&self) -> Result<u64, StoreError> {
        let mut levels = 1;
        let mut node = self.store.get(self.root)?;
        while let Some(&child) = node.children.first() {
            node = self.store.get(child)?;
            levels += 1;
        }
        Ok(levels)
    }

    /// `(allocated nodes, nodes reachable from root)` — leak-check aid.
    pub fn store_stats(&self) -> Result<(usize, usize), StoreError> {
        let live = self.store.live();
        Ok((live, self.reachable_node_count()))
    }

    /// Nodes reachable from this tree's root — for per-store leak checks
    /// when several trees share one store (tests).
    pub fn reachable_node_count(&self) -> usize {
        let s = &*self.store;
        let mut seen = std::collections::HashSet::new();
        let mut stack = vec![self.root];
        while let Some(id) = stack.pop() {
            if !seen.insert((id.idx, id.gen)) {
                continue;
            }
            let n = s.get(id).expect("reachable walk on a consistent tree");
            let kids = n.children.clone();
            stack.extend(kids);
        }
        seen.len()
    }

    /// Verify the tree: every node must load (the store checks checksums
    /// and generations on load), keys must be strictly increasing in
    /// traversal order, and every child link must resolve. Shared
    /// subtrees (snapshots) are verified once. Returns all reachable
    /// node ids; for block-backed stores `id.idx` is the block number.
    pub fn verify(&self) -> Result<Vec<NodeId>, StoreError>
    where
        K: Ord + Clone,
    {
        fn walk<K: Ord + Clone, V, S: NodeStore<K, V>>(
            st: &S,
            id: NodeId,
            ids: &mut Vec<NodeId>,
            seen: &mut std::collections::HashSet<(u64, u32)>,
            last: &mut Option<K>,
        ) -> Result<(), StoreError> {
            if !seen.insert((id.idx, id.gen)) {
                return Ok(()); // shared subtree; already verified
            }
            ids.push(id);
            // Clone to release the store borrow before recursing.
            let (keys, children, is_leaf) = {
                let n = st.get(id)?;
                (n.keys.clone(), n.children.clone(), n.is_leaf())
            };
            for (i, key) in keys.iter().enumerate() {
                if !is_leaf {
                    walk(st, children[i], ids, seen, last)?;
                }
                if let Some(prev) = last {
                    if *prev >= *key {
                        return Err(StoreError::Corrupt {
                            block: id.idx,
                            what: "key order violated",
                        });
                    }
                }
                *last = Some(key.clone());
            }
            if !is_leaf {
                walk(st, children[keys.len()], ids, seen, last)?;
            }
            Ok(())
        }

        let s = &*self.store;
        let mut ids = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut last = None;
        walk(&*s, self.root, &mut ids, &mut seen, &mut last)?;
        Ok(ids)
    }

    /// Flush dirty state in block-backed stores.
    /// Returns true if any dirty nodes were written.
    ///
    /// DEADLOCK FIX: Uses two-phase flush to avoid AB-BA deadlock.
    /// Phase 1: lock store, prepare data, clone shared Arc, drop lock.
    /// Phase 2: lock shared (via cloned Arc), do I/O (no store lock held).
    /// Phase 3: lock store, mark clean.
    pub fn flush(&self) -> Result<bool, StoreError> {
        // Phase 1: prepare (with store lock).
        let (prepared, shared_opt) = {
            let store = &*self.store;
            let prepared = store.prepare_flush();
            let shared_opt = store.shared_arc();
            (prepared, shared_opt)
        };
        if prepared.is_empty() {
            return Ok(false);
        }
        // Phase 2: I/O (with shared lock, WITHOUT store lock).
        if let Some(shared) = shared_opt {
            for (block, buf) in &prepared {
                shared
                    .lock()
                    .unwrap()
                    .dev
                    .write_block(*block, buf)
                    .map_err(StoreError::Io)?;
            }
        } else {
            // In-memory store: no I/O needed, just mark clean.
        }
        // Phase 3: finish (with store lock).
        {
            let store = &*self.store;
            let blocks: Vec<u64> = prepared.iter().map(|(b, _)| *b).collect();
            store.finish_flush(&blocks);
        }
        Ok(true)
    }
}

impl<K, V, S: NodeStore<K, V> + Default, const T: usize> BTree<K, V, S, T> {
    pub fn new() -> Self {
        debug_assert!(T >= 2, "minimum degree must be >= 2");
        let store = S::default();
        let root = store.alloc(Node::leaf()).expect("alloc cannot fail here");
        Self {
            store: Arc::new(store),
            root,
            len: 0,
            nodes: Some(1),
            owned: true,
            _types: std::marker::PhantomData,
        }
    }
    /// Create an empty tree on an *existing* shared store (tests that run
    /// many trees against one store for cross-tree leak checks).
    pub fn new_on(store: Arc<S>) -> Result<Self, StoreError> {
        let root = store.alloc(Node::leaf())?;
        Ok(BTree {
            store,
            root,
            len: 0,
            nodes: Some(1),
            owned: true,
            _types: std::marker::PhantomData,
        })
    }
}

impl<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize> BTree<K, V, S, T> {
    /// Shares the root with a new tree handle (refcount + 1).
    pub fn snapshot(&self) -> Self {
        let a = &*self.store;
        a.inc_ref(self.root).expect("inc_ref cannot fail here");
        Self {
            store: Arc::clone(&self.store),
            root: self.root,
            len: self.len,
            nodes: self.nodes,
            owned: true,
            _types: std::marker::PhantomData,
        }
    }

    /// Fetch a node by id (for diff/walk utilities).
    pub fn get_node(&self, id: NodeId) -> Result<Node<K, V>, StoreError>
    where
        K: Clone,
        V: Clone,
    {
        let store = &*self.store;
        let node = store.get(id)?;
        Ok((*node).clone())
    }

    /// Node ids changed between two roots of the same tree.
    ///
    /// Walks both trees in lockstep. CoW guarantees that unchanged
    /// subtrees share NodeIds (same idx AND generation) and are skipped
    /// without descent, so this is O(changed nodes), not O(tree size).
    /// When a node's child structure differs (split/merge), the entire
    /// new subtree is collected.
    ///
    /// Both roots must belong to this tree's store.
    pub fn diff_roots(&self, old_root: NodeId, new_root: NodeId) -> Result<Vec<NodeId>, StoreError>
    where
        K: Clone,
        V: Clone,
    {
        let mut changed = Vec::new();
        // (old, new); old == None means "collect entire new subtree".
        let mut stack: Vec<(Option<NodeId>, NodeId)> = vec![(Some(old_root), new_root)];
        let store = &*self.store;
        while let Some((old_opt, new_id)) = stack.pop() {
            if old_opt == Some(new_id) {
                continue; // Shared subtree — unchanged.
            }
            changed.push(new_id);
            let new_node = (*store.get(new_id)?).clone();
            match old_opt {
                None => {
                    // Collect entire subtree.
                    for c in new_node.children {
                        stack.push((None, c));
                    }
                }
                Some(old_id) => {
                    let old_node = (*store.get(old_id)?).clone();
                    if old_node.children.len() == new_node.children.len() {
                        for (o, n) in old_node.children.iter().zip(new_node.children.iter()) {
                            stack.push((Some(*o), *n));
                        }
                    } else {
                        // Structure changed — collect the whole new subtree.
                        for c in new_node.children {
                            stack.push((None, c));
                        }
                    }
                }
            }
        }
        Ok(changed)
    }

    /// Collect all node ids reachable from `root` (deduped).
    ///
    /// Unlike [`BTree::verify`], this does no ordering checks — it is a
    /// pure reachability walk used by incremental backup/restore to
    /// enumerate the blocks belonging to a tree at an arbitrary root.
    /// The root may differ from `self.root`; the caller opens a view
    /// with [`BTree::open`] for the desired root.
    pub fn collect_blocks(&self, root: NodeId) -> Result<Vec<NodeId>, StoreError> {
        let mut ids = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut stack = vec![root];
        let store = &*self.store;
        while let Some(id) = stack.pop() {
            if !seen.insert((id.idx, id.gen)) {
                continue;
            }
            ids.push(id);
            // Clone children to end the borrow before continuing.
            let children = store.get(id)?.children.clone();
            stack.extend(children);
        }
        Ok(ids)
    }

    pub fn get(&self, k: &K) -> Result<Option<V>, StoreError> {
        let a = &*self.store;
        let mut id = self.root;
        loop {
            let n = a.get(id)?;
            match n.keys.binary_search(k) {
                Ok(pos) => return Ok(Some(n.vals[pos].clone())),
                Err(pos) => {
                    if n.is_leaf() {
                        return Ok(None);
                    }
                    id = n.children[pos];
                }
            }
        }
    }

    /// Inserts `k -> v`, returning the old value if `k` was present.
    pub fn insert(&mut self, k: K, v: V) -> Result<Option<V>, StoreError> {
        let mut grown = 0;
        let old = self.do_insert(k, v, &mut grown);
        self.grow(grown);
        old
    }

    /// The tree has so many nodes more, also if the change then failed.
    fn grow(&mut self, by: i64) {
        self.nodes = self.nodes.map(|n| n.wrapping_add_signed(by));
    }

    fn do_insert(&mut self, k: K, v: V, grown: &mut i64) -> Result<Option<V>, StoreError> {
        let a = &*self.store;
        let root = ensure_unique(&*a, self.root)?;
        self.root = root;
        let old;
        if a.get(root)?.keys.len() == 2 * T - 1 {
            // Root is full: grow the tree. The old root's single reference
            // moves from this handle into the new root's child slot.
            let new_root = a.alloc(Node {
                keys: Vec::new(),
                vals: Vec::new(),
                children: vec![root],
                refcount: 1,
            })?;
            self.root = new_root;
            *grown += 1;
            split_child::<K, V, S, T>(&*a, new_root, 0, grown)?;
            old = insert_nonfull::<K, V, S, T>(&*a, new_root, k, v, grown)?;
        } else {
            old = insert_nonfull::<K, V, S, T>(&*a, root, k, v, grown)?;
        }
        if old.is_none() {
            self.len += 1;
        }
        Ok(old)
    }

    /// Replaces the value of `k` and returns the old one, or does nothing if
    /// `k` is missing. Splits no node, so a second call for the same key
    /// needs no space unless a commit or a snapshot came between.
    pub fn replace(&mut self, k: &K, v: V) -> Result<Option<V>, StoreError> {
        let a = &*self.store;
        if self.get(k)?.is_none() {
            return Ok(None);
        }
        self.root = ensure_unique(a, self.root)?;
        let mut node = self.root;
        loop {
            let (pos, child) = {
                let n = a.get(node)?;
                match n.keys.binary_search(k) {
                    Ok(pos) => (pos, None),
                    Err(pos) => (pos, Some(n.children[pos])),
                }
            };
            let Some(child) = child else {
                return a.with_mut(node, |n| Some(std::mem::replace(&mut n.vals[pos], v)));
            };
            let child = ensure_unique(a, child)?;
            a.with_mut(node, |n| n.children[pos] = child)?;
            node = child;
        }
    }

    /// Removes `k`, returning its value if present.
    pub fn remove(&mut self, k: &K) -> Result<Option<V>, StoreError> {
        let mut grown = 0;
        let old = self.do_remove(k, &mut grown);
        self.grow(grown);
        old
    }

    fn do_remove(&mut self, k: &K, grown: &mut i64) -> Result<Option<V>, StoreError> {
        let a = &*self.store;
        let root = ensure_unique(&*a, self.root)?;
        self.root = root;
        let out = remove_from::<K, V, S, T>(&*a, self.root, k, grown)?;
        // Shrink: an empty internal root is replaced by its only child.
        let shrink = {
            let r = a.get(self.root)?;
            !r.is_leaf() && r.keys.is_empty()
        };
        if shrink {
            let new_root = a.get(self.root)?.children[0];
            a.inc_ref(new_root)?;
            a.let_go(self.root)?; // frees old root, balancing the inc above
            self.root = new_root;
            *grown -= 1;
        }
        if out.is_some() {
            self.len -= 1;
        }
        Ok(out)
    }

    /// Removes all keys in `lo..=hi`, calls `each` with every removed value,
    /// and returns how many there were. However large the range is, this
    /// allocates at most two nodes per level less one, like [`BTree::remove`],
    /// and all of them before the first change: after `NoSpace` the tree is
    /// what it was.
    ///
    /// Only the nodes on the paths to both ends of the range are taken apart,
    /// and here and there a neighbour. What they keep goes into new nodes.
    /// All between the paths is dropped as whole subtrees.
    pub fn remove_range(
        &mut self,
        lo: &K,
        hi: &K,
        each: impl FnMut(&V),
    ) -> Result<usize, StoreError> {
        self.replace_range(lo, hi, Vec::new(), each)
    }

    /// [`Self::remove_range`], and put `new` there: at most three entries, in
    /// order. No key that stays may be between two of them, or between them
    /// and the range. This allocates at most three nodes per level, and here
    /// too all of them before the first change.
    pub fn replace_range(
        &mut self,
        lo: &K,
        hi: &K,
        new: Vec<(K, V)>,
        mut each: impl FnMut(&V),
    ) -> Result<usize, StoreError> {
        if lo > hi {
            return Ok(0);
        }
        assert!(new.len() <= 3);
        let a = &*self.store;
        // Nodes taken apart: is a node ours alone, and is its parent? Ours
        // alone is one that no snapshot and no commit can reach, so that it
        // may change in place. A node is listed with its parent's answer.
        let mut apart: Vec<(NodeId, bool, bool)> = Vec::new();
        let mut open = |(id, parent): (NodeId, bool)| {
            let n = a.get(id)?;
            let ours = parent && n.refcount == 1 && !a.is_committed(id)?;
            apart.push((id, ours, parent));
            Ok::<_, StoreError>((n, ours))
        };

        // What stays of each level, left and right of the child where both
        // paths go on. The paths are one until the first key to remove.
        let mut levels: Vec<[Side<K, V>; 2]> = Vec::new();
        let mut gone: Vec<V> = Vec::new();
        let mut dropped: Vec<(NodeId, bool)> = Vec::new();
        let (mut left, mut right) = ((self.root, true), (self.root, true));
        loop {
            let one = left.0 == right.0;
            let (l, l_ours) = open(left)?;
            let (r, r_ours) = if one {
                (Arc::clone(&l), l_ours)
            } else {
                open(right)?
            };
            let from = l.keys.partition_point(|k| k < lo);
            let to = r.keys.partition_point(|k| k <= hi);
            let mut drop_children = |children: Option<&[NodeId]>, ours| {
                dropped.extend(children.unwrap_or_default().iter().map(|&c| (c, ours)))
            };
            if one {
                gone.extend_from_slice(&l.vals[from..to]);
                drop_children(l.children.get(from + 1..to), l_ours);
            } else {
                gone.extend_from_slice(&l.vals[from..]);
                gone.extend_from_slice(&r.vals[..to]);
                drop_children(l.children.get(from + 1..), l_ours);
                drop_children(r.children.get(..to), r_ours);
            }
            levels.push([
                Side::new(&l, 0..from, 0..from, l_ours),
                Side::new(&r, to..r.keys.len(), to + 1..r.children.len(), r_ours),
            ]);
            if l.is_leaf() {
                break;
            }
            (left, right) = ((l.children[from], l_ours), (r.children[to], r_ours));
        }
        if gone.is_empty() && new.is_empty() {
            return Ok(0);
        }
        let added = new.len();
        let leaf = &mut levels.last_mut().expect("a tree has a leaf")[0];
        // All that stays left of them is smaller, and all right of them larger.
        for (k, v) in new {
            leaf.keys.push(k);
            leaf.vals.push(v);
        }

        // A root without keys goes, and the level below becomes the root.
        let size = |level: &[Side<K, V>; 2]| level[0].keys.len() + level[1].keys.len();
        let root = levels.iter().position(|l| size(l) > 0);
        levels.drain(..root.unwrap_or(levels.len() - 1));
        // Any other level that is left with too few keys takes a neighbour of
        // its node, and the key between them, from the level above. That one
        // must have enough without them.
        let mut short = vec![false; levels.len() + 1];
        for i in (1..levels.len()).rev() {
            short[i] = size(&levels[i]) < T - 1 + short[i + 1] as usize;
        }
        for i in (1..levels.len()).filter(|&i| short[i]) {
            let (above, below) = levels.split_at_mut(i);
            let ([l, r], [below_l, below_r]) = (&mut above[i - 1], &mut below[0]);
            if let Some(id) = l.children.pop() {
                let (n, ours) = open(id)?;
                let mut side = Side::new(&n, 0..n.keys.len(), 0..n.children.len(), ours);
                side.keys.extend(l.keys.pop());
                side.vals.extend(l.vals.pop());
                side.append(std::mem::take(below_l));
                *below_l = side;
            } else {
                let (n, ours) = open(r.children.remove(0))?;
                below_r.keys.push(r.keys.remove(0));
                below_r.vals.push(r.vals.remove(0));
                below_r.append(Side::new(&n, 0..n.keys.len(), 0..n.children.len(), ours));
            }
        }
        // Children that stay, of parents that are not ours: those keep them,
        // so they get one more parent.
        let shared: Vec<NodeId> = levels
            .iter()
            .flatten()
            .flat_map(|side| &side.children)
            .filter(|(_, ours)| !ours)
            .map(|&(id, _)| id)
            .collect();

        // Form the new nodes, from the leaves up. Two hold all that a removal
        // leaves of a level, with a key between them for the level above. With
        // new entries it may take three: two full leaves, if the only key that
        // goes was between them.
        let mut free: Vec<NodeId> = apart
            .iter()
            .filter(|(_, ours, _)| *ours)
            .map(|&(id, ..)| id)
            .collect();
        let mut fresh: Vec<NodeId> = Vec::new();
        let mut formed: Vec<(NodeId, Node<K, V>)> = Vec::new();
        let mut form = |keys, vals, children| {
            let id = match free.pop() {
                Some(id) => id,
                None => {
                    let id = a.alloc(Node::leaf())?;
                    fresh.push(id);
                    id
                }
            };
            let refcount = 1;
            let node = Node {
                keys,
                vals,
                children,
                refcount,
            };
            formed.push((id, node));
            Ok::<_, StoreError>(id)
        };
        let form_all = || {
            // What the level below became: one node, and up to two more, each
            // with the key before it.
            let mut first: Option<NodeId> = None;
            let mut more: Vec<(K, V, NodeId)> = Vec::new();
            for [l, r] in levels.into_iter().rev() {
                let ids = |side: Vec<(NodeId, bool)>| side.into_iter().map(|(id, _)| id);
                let (mut keys, mut vals) = (l.keys, l.vals);
                let mut children: Vec<NodeId> = ids(l.children).chain(first).collect();
                for (k, v, id) in more.drain(..) {
                    keys.push(k);
                    vals.push(v);
                    children.push(id);
                }
                keys.extend(r.keys);
                vals.extend(r.vals);
                children.extend(ids(r.children));
                if keys.is_empty() && !children.is_empty() {
                    break; // a root that gave its last key away
                }
                debug_assert!(keys.len() < 6 * T);
                // Equal parts, the last one first.
                for left in (1..=keys.len() / (2 * T)).rev() {
                    let last = (keys.len() - left).div_ceil(left + 1);
                    let mid = keys.len() - last - 1;
                    let (ks, vs) = (keys.split_off(mid + 1), vals.split_off(mid + 1));
                    let cs = children.split_off(children.len().min(mid + 1));
                    let (k, v) = (keys.pop().expect("mid"), vals.pop().expect("mid"));
                    more.insert(0, (k, v, form(ks, vs, cs)?));
                }
                first = Some(form(keys, vals, children)?);
            }
            let first = first.expect("a tree has a leaf");
            if more.is_empty() {
                return Ok(first);
            }
            let (mut keys, mut vals, mut children) = (Vec::new(), Vec::new(), vec![first]);
            for (k, v, id) in more {
                keys.push(k);
                vals.push(v);
                children.push(id);
            }
            form(keys, vals, children)
        };
        let new_root = match form_all() {
            Ok(id) => id,
            Err(e) => {
                for id in fresh {
                    a.take(id)?;
                }
                return Err(e);
            }
        };

        // From here on the tree changes, and needs no more space.
        let mut removed = gone.len();
        let mut grown = formed.len() as i64 - apart.len() as i64;
        gone.iter().for_each(&mut each);
        let counted = a.counts_references();
        let mut lost: Vec<NodeId> = Vec::new();
        let mut subtrees: Vec<NodeId> = dropped.iter().map(|&(id, _)| id).collect();
        while let Some(id) = subtrees.pop() {
            let n = a.get(id)?;
            lost.extend((!counted).then_some(id));
            removed += n.vals.len();
            grown -= 1;
            n.vals.iter().for_each(&mut each);
            subtrees.extend_from_slice(&n.children);
        }
        // First the nodes that get a parent, then those that lose one: a node
        // that stays must not be without one in between.
        for id in shared {
            a.inc_ref(id)?;
        }
        for id in lost {
            a.let_go(id)?;
        }
        for (id, _) in dropped.into_iter().filter(|(_, ours)| *ours) {
            a.dec_ref(id)?;
        }
        // Below a node that is not ours the parent keeps its reference.
        for (id, ours, parent) in apart {
            if !ours && (parent || !counted) {
                a.let_go(id)?;
            }
        }
        for (id, node) in formed {
            a.with_mut(id, |n| *n = node)?;
        }
        for id in free {
            a.take(id)?;
        }
        self.root = new_root;
        self.len = self.len + added - removed;
        self.grow(grown);
        Ok(removed)
    }

    /// Read every node that the change of a few `steps`, in this order, is
    /// going to read, and change nothing. A node that only has to be fetched
    /// ([`crate::wanted`]) is no error here: it was noted, and so are as many
    /// others as can be known at the same time.
    pub(crate) fn foresee(&self, steps: &[Step<K, V>]) -> Result<(), StoreError> {
        // Each step by itself first, so that one that misses something does
        // not hide what the next one misses.
        let mut missing = false;
        for step in steps {
            let seen = match step {
                Step::Put(k) | Step::Insert(k, _) | Step::Remove(k) => self.get(k).map(drop),
                Step::PutRange(lo, hi) | Step::RemoveRange(lo, hi) | Step::Join(lo, hi, _) => {
                    self.touch_range(lo, hi)
                }
            };
            missing |= only_missing(seen)?;
        }
        // An insert reads no more than the way to its key, also after other
        // inserts. A removal also reads neighbours and moves keys to other
        // nodes. The same code on a copy finds out which.
        let removes =
            |s: &Step<K, V>| matches!(s, Step::Remove(_) | Step::RemoveRange(..) | Step::Join(..));
        if missing || !steps.iter().any(removes) {
            return Ok(());
        }
        let trial = Trial {
            base: &*self.store,
            new: Mutex::default(),
            next: AtomicU64::new(u64::MAX),
        };
        let mut trial = BTree::<K, V, _, T>::open(Arc::new(trial), self.root, self.len);
        for step in steps {
            let done = match step {
                Step::Put(k) => trial.get(k).map(drop),
                Step::Insert(k, v) => match trial.get(k) {
                    Ok(None) => trial.insert(k.clone(), v.clone()).map(drop),
                    found => found.map(drop),
                },
                Step::PutRange(lo, hi) => trial.touch_range(lo, hi),
                Step::Remove(k) => trial.remove(k).map(drop),
                Step::RemoveRange(lo, hi) => trial.remove_range(lo, hi, |_| ()).map(drop),
                Step::Join(lo, hi, v) => trial
                    .replace_range(lo, hi, vec![(lo.clone(), v.clone())], |_| ())
                    .map(drop),
            };
            if only_missing(done)? {
                break; // the copy is half changed
            }
        }
        Ok(())
    }

    /// Read the nodes of [`Self::range`].
    fn touch_range(&self, lo: &K, hi: &K) -> Result<(), StoreError> {
        let scan = Scan {
            keep: false,
            ..Scan::all(Some(lo), Some(hi))
        };
        scan.run(&*self.store, self.root).map(drop)
    }

    /// Sorted contents, for tests and scans.
    pub fn to_sorted_vec(&self) -> Result<Vec<(K, V)>, StoreError> {
        let mut scan = Scan::all(None, None);
        scan.out.reserve(self.len);
        scan.run(&*self.store, self.root)
    }

    /// Sorted contents within `[lo, hi]`, for scans (e.g. readdir).
    pub fn range(&self, lo: &K, hi: &K) -> Result<Vec<(K, V)>, StoreError> {
        Scan::all(Some(lo), Some(hi)).run(&*self.store, self.root)
    }

    /// Range with a limit on the number of entries returned.
    /// For C2: cursor-based readdir without materializing huge dirs.
    pub fn range_limit(&self, lo: &K, hi: &K, limit: usize) -> Result<Vec<(K, V)>, StoreError> {
        let scan = Scan {
            left: limit,
            // It cannot know how many of them it needs.
            misses: FETCHES,
            ..Scan::all(Some(lo), Some(hi))
        };
        scan.run(&*self.store, self.root)
    }

    /// The first `limit` entries within `[lo, hi]`, for a caller that wants
    /// them all: names every node that the walk misses at once.
    pub fn first_in(&self, lo: &K, hi: &K, limit: usize) -> Result<Vec<(K, V)>, StoreError> {
        let scan = Scan {
            left: limit,
            misses: limit.div_ceil(T - 1) + 1,
            ..Scan::all(Some(lo), Some(hi))
        };
        scan.run(&*self.store, self.root)
    }

    /// The entry with the largest key up to `k`, if any. It reads the nodes
    /// that [`Self::get`] reads to find that there is no `k`, and no others.
    pub fn floor(&self, k: &K) -> Result<Option<(K, V)>, StoreError> {
        let mut best = None;
        let mut id = self.root;
        loop {
            let n = self.store.get(id)?;
            let pos = n.keys.partition_point(|have| have <= k);
            if pos > 0 {
                best = Some((n.keys[pos - 1].clone(), n.vals[pos - 1].clone()));
            }
            if n.is_leaf() || best.as_ref().is_some_and(|(found, _)| found == k) {
                return Ok(best);
            }
            id = n.children[pos];
        }
    }

    /// Largest key below `k`, if any.
    pub fn last_before(&self, k: &K) -> Result<Option<K>, StoreError> {
        let mut best = None;
        let mut id = self.root;
        loop {
            let n = self.store.get(id)?;
            let pos = n.keys.partition_point(|have| have < k);
            if pos > 0 {
                best = Some(n.keys[pos - 1].clone());
            }
            if n.is_leaf() {
                return Ok(best);
            }
            id = n.children[pos];
        }
    }

    /// Largest key, if any.
    pub fn max_key(&self) -> Result<Option<K>, StoreError> {
        let a = &*self.store;
        let mut id = self.root;
        loop {
            let n = a.get(id)?;
            if n.is_leaf() {
                return Ok(n.keys.last().cloned());
            }
            id = *n.children.last().expect("internal node has children");
        }
    }
}

impl<K, V, S: NodeStore<K, V>, const T: usize> Drop for BTree<K, V, S, T> {
    fn drop(&mut self) {
        // Only handles that own a reference on the root release it. `open`
        // handles borrow their root (e.g. from the superblock); the
        // store's refcounts describe on-disk generations, not handle
        // lifetimes. (A previous strong_count heuristic misfired during
        // unwinding and on borrowed roots — hence the explicit flag.)
        if self.owned {
            let _ = self.store.dec_ref(self.root);
        }
    }
}

/// Entries of a node that stay when a range is removed: those on one side of
/// the child where the path goes on. As many children as keys, or none in a
/// leaf. Each child says whether its parent was ours alone.
struct Side<K, V> {
    keys: Vec<K>,
    vals: Vec<V>,
    children: Vec<(NodeId, bool)>,
}

impl<K, V> Default for Side<K, V> {
    fn default() -> Self {
        Side {
            keys: Vec::new(),
            vals: Vec::new(),
            children: Vec::new(),
        }
    }
}

impl<K: Clone, V: Clone> Side<K, V> {
    fn new(n: &Node<K, V>, keys: Range<usize>, children: Range<usize>, ours: bool) -> Self {
        let children = n.children.get(children).unwrap_or_default();
        Side {
            keys: n.keys[keys.clone()].to_vec(),
            vals: n.vals[keys].to_vec(),
            children: children.iter().map(|&c| (c, ours)).collect(),
        }
    }

    fn append(&mut self, other: Self) {
        self.keys.extend(other.keys);
        self.vals.extend(other.vals);
        self.children.extend(other.children);
    }
}

/// Is it only that a block must be fetched first?
fn only_missing(r: Result<(), StoreError>) -> Result<bool, StoreError> {
    match r {
        Err(StoreError::Io(e)) if is_wanted(&e) => Ok(true),
        r => r.map(|()| false),
    }
}

/// A walk over the entries in `lo..=hi` in order.
struct Scan<'a, K, V> {
    lo: Option<&'a K>,
    hi: Option<&'a K>,
    /// Entries it may still return.
    left: usize,
    /// Nodes it may still find missing.
    misses: usize,
    /// What the last of these said. The result is not complete then, and the
    /// walk goes on only to name more of them: otherwise each would cost its
    /// caller a round trip ([`crate::wanted`]).
    missing: Option<StoreError>,
    /// Collect the entries in `out`.
    keep: bool,
    out: Vec<(K, V)>,
}

impl<'a, K: Ord + Clone, V: Clone> Scan<'a, K, V> {
    fn all(lo: Option<&'a K>, hi: Option<&'a K>) -> Self {
        Scan {
            lo,
            hi,
            left: usize::MAX,
            misses: usize::MAX,
            missing: None,
            keep: true,
            out: Vec::new(),
        }
    }

    fn run<S: NodeStore<K, V>>(mut self, a: &S, root: NodeId) -> Result<Vec<(K, V)>, StoreError> {
        self.visit(a, root)?;
        self.missing.map_or(Ok(self.out), Err)
    }

    fn visit<S: NodeStore<K, V>>(&mut self, a: &S, id: NodeId) -> Result<(), StoreError> {
        if self.left == 0 || self.misses == 0 {
            return Ok(());
        }
        let n = match a.get(id) {
            Err(StoreError::Io(e)) if is_wanted(&e) => {
                self.misses -= 1;
                self.missing = Some(StoreError::Io(e));
                return Ok(());
            }
            n => n?,
        };
        let start = self.lo.map_or(0, |lo| n.keys.partition_point(|k| k < lo));
        let end = match self.hi {
            Some(hi) => n.keys.partition_point(|k| k <= hi),
            None => n.keys.len(),
        };
        if !n.is_leaf() {
            self.visit(a, n.children[start])?;
        }
        for i in start..end {
            if self.left == 0 {
                break;
            }
            self.left -= 1;
            if self.keep {
                self.out.push((n.keys[i].clone(), n.vals[i].clone()));
            }
            if !n.is_leaf() {
                self.visit(a, n.children[i + 1])?;
            }
        }
        Ok(())
    }
}

/// Splits the full child `parent.children[i]`. Parent must be unique.
fn split_child<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    parent: NodeId,
    i: usize,
    grown: &mut i64,
) -> Result<(), StoreError> {
    let child_id = {
        let c = a.get(parent)?.children[i];
        ensure_unique(a, c)?
    };
    a.with_mut(parent, |n| n.children[i] = child_id)?;

    // Allocate the sibling from copies before the child gives anything
    // up: with no space left the child must keep all its entries.
    let sibling = {
        let child = a.get(child_id)?;
        Node {
            keys: child.keys[T..].to_vec(),
            vals: child.vals[T..].to_vec(),
            children: child.children.get(T..).unwrap_or_default().to_vec(),
            refcount: 1,
        }
    };
    let z_id = a.alloc(sibling)?;
    let (mk, mv) = a.with_mut(child_id, |child| {
        child.keys.truncate(T);
        child.vals.truncate(T);
        child.children.truncate(T);
        (
            child.keys.pop().expect("full child has median"),
            child.vals.pop().expect("full child has median"),
        )
    })?;
    a.with_mut(parent, |p| {
        p.keys.insert(i, mk);
        p.vals.insert(i, mv);
        p.children.insert(i + 1, z_id);
    })?;
    *grown += 1;
    Ok(())
}

/// Inserts into a non-full, unique node. Returns the old value on replace.
fn insert_nonfull<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    k: K,
    v: V,
    grown: &mut i64,
) -> Result<Option<V>, StoreError> {
    let pos = a.get(node)?.keys.partition_point(|ek| ek < &k);
    if a.get(node)?.is_leaf() {
        return a.with_mut(node, |n| {
            if pos < n.keys.len() && n.keys[pos] == k {
                return Ok(Some(std::mem::replace(&mut n.vals[pos], v)));
            }
            n.keys.insert(pos, k);
            n.vals.insert(pos, v);
            Ok(None)
        })?;
    }
    if pos < a.get(node)?.keys.len() && a.get(node)?.keys[pos] == k {
        return a.with_mut(node, |n| Ok(Some(std::mem::replace(&mut n.vals[pos], v))))?;
    }
    let mut child_pos = pos;
    let mut child = {
        let c = a.get(node)?.children[pos];
        ensure_unique(a, c)?
    };
    a.with_mut(node, |n| n.children[pos] = child)?;
    if a.get(child)?.keys.len() == 2 * T - 1 {
        split_child::<K, V, S, T>(a, node, pos, grown)?;
        // The median moved up to node.keys[pos]; decide where k goes.
        // (Bind first: the match scrutinee borrow must end before mutation.)
        let ord = {
            let n = a.get(node)?;
            k.cmp(&n.keys[pos])
        };
        match ord {
            Ordering::Equal => {
                return a.with_mut(node, |n| Ok(Some(std::mem::replace(&mut n.vals[pos], v))))?;
            }
            Ordering::Greater => child_pos = pos + 1,
            Ordering::Less => {}
        }
        // Both split products are unique; no ensure needed.
        child = a.get(node)?.children[child_pos];
    }
    insert_nonfull::<K, V, S, T>(a, child, k, v, grown)
}

fn max_key<K: Clone, V, S: NodeStore<K, V>>(a: &S, mut id: NodeId) -> Result<K, StoreError> {
    loop {
        let n = a.get(id)?;
        if n.is_leaf() {
            return Ok(n.keys.last().expect("non-empty subtree").clone());
        }
        id = *n.children.last().expect("internal node has children");
    }
}

fn min_key<K: Clone, V, S: NodeStore<K, V>>(a: &S, mut id: NodeId) -> Result<K, StoreError> {
    loop {
        let n = a.get(id)?;
        if n.is_leaf() {
            return Ok(n.keys.first().expect("non-empty subtree").clone());
        }
        id = n.children[0];
    }
}

/// Merges `node.children[i]`, `node.keys[i]`, `node.children[i+1]` into
/// `children[i]`'s slot. Node must be unique; children are made unique first.
fn merge_children<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    i: usize,
    grown: &mut i64,
) -> Result<(), StoreError> {
    // Each copy is linked before the next step can run out of space.
    let left_id = ensure_unique(a, a.get(node)?.children[i])?;
    a.with_mut(node, |n| n.children[i] = left_id)?;
    let right_id = ensure_unique(a, a.get(node)?.children[i + 1])?;
    a.with_mut(node, |n| n.children[i + 1] = right_id)?;
    // take() frees right's slot; its child references transfer to left.
    let right = a.take(right_id)?;
    let (mk, mv) = a.with_mut(node, |n| (n.keys.remove(i), n.vals.remove(i)))?;
    a.with_mut(node, |n| n.children.remove(i + 1))?;
    *grown -= 1;
    a.with_mut(left_id, |left| {
        left.keys.push(mk);
        left.vals.push(mv);
        left.keys.extend(right.keys);
        left.vals.extend(right.vals);
        left.children.extend(right.children);
    })?;
    Ok(())
}

/// Moves sibling's last key through the parent to the front of
/// `node.children[pos]`. All nodes involved are unique.
fn borrow_from_left<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    pos: usize,
) -> Result<(), StoreError> {
    let sib_id = a.get(node)?.children[pos - 1];
    let child_id = a.get(node)?.children[pos];
    let (sk, sv, sc) = a.with_mut(sib_id, |sib| {
        let k = sib.keys.pop().expect("sibling has key to lend");
        let v = sib.vals.pop().expect("sibling has key to lend");
        let c = if sib.is_leaf() {
            None
        } else {
            Some(sib.children.pop().expect("sibling has child to lend"))
        };
        (k, v, c)
    })?;
    let (dk, dv) = a.with_mut(node, |n| {
        (
            std::mem::replace(&mut n.keys[pos - 1], sk),
            std::mem::replace(&mut n.vals[pos - 1], sv),
        )
    })?;
    a.with_mut(child_id, |child| {
        child.keys.insert(0, dk);
        child.vals.insert(0, dv);
        if let Some(c) = sc {
            child.children.insert(0, c);
        }
    })?;
    Ok(())
}

/// Moves sibling's first key through the parent to the end of
/// `node.children[pos]`. All nodes involved are unique.
fn borrow_from_right<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    pos: usize,
) -> Result<(), StoreError> {
    let sib_id = a.get(node)?.children[pos + 1];
    let child_id = a.get(node)?.children[pos];
    let (sk, sv, sc) = a.with_mut(sib_id, |sib| {
        let k = sib.keys.remove(0);
        let v = sib.vals.remove(0);
        let c = if sib.is_leaf() {
            None
        } else {
            Some(sib.children.remove(0))
        };
        (k, v, c)
    })?;
    let (dk, dv) = a.with_mut(node, |n| {
        (
            std::mem::replace(&mut n.keys[pos], sk),
            std::mem::replace(&mut n.vals[pos], sv),
        )
    })?;
    a.with_mut(child_id, |child| {
        child.keys.push(dk);
        child.vals.push(dv);
        if let Some(c) = sc {
            child.children.push(c);
        }
    })?;
    Ok(())
}

/// Ensures `node.children[pos]` has at least T keys, borrowing from a sibling
/// or merging. Returns the child index to descend into. Node must be unique;
/// the target child must already be unique.
fn fill_child<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    pos: usize,
    grown: &mut i64,
) -> Result<usize, StoreError> {
    let nchildren = a.get(node)?.children.len();
    // Look before copying: a sibling that is not used costs no space.
    let can_lend = |i: usize| -> Result<bool, StoreError> {
        Ok(a.get(a.get(node)?.children[i])?.keys.len() >= T)
    };
    if pos > 0 && can_lend(pos - 1)? {
        let sib = ensure_unique(a, a.get(node)?.children[pos - 1])?;
        a.with_mut(node, |n| n.children[pos - 1] = sib)?;
        borrow_from_left::<K, V, S, T>(a, node, pos)?;
        return Ok(pos);
    }
    if pos + 1 < nchildren && can_lend(pos + 1)? {
        let sib = ensure_unique(a, a.get(node)?.children[pos + 1])?;
        a.with_mut(node, |n| n.children[pos + 1] = sib)?;
        borrow_from_right::<K, V, S, T>(a, node, pos)?;
        return Ok(pos);
    }
    if pos + 1 < nchildren {
        merge_children::<K, V, S, T>(a, node, pos, grown)?;
        Ok(pos)
    } else {
        merge_children::<K, V, S, T>(a, node, pos - 1, grown)?;
        Ok(pos - 1)
    }
}

/// Removes key at `node.keys[pos]` from an internal unique node.
fn remove_from_internal<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    pos: usize,
    k: &K,
    grown: &mut i64,
) -> Result<Option<V>, StoreError> {
    let left = {
        let c = a.get(node)?.children[pos];
        ensure_unique(a, c)?
    };
    a.with_mut(node, |n| n.children[pos] = left)?;
    if a.get(left)?.keys.len() >= T {
        let pk = max_key(a, left)?;
        let pv = remove_from::<K, V, S, T>(a, left, &pk, grown)?.expect("predecessor exists");
        return a.with_mut(node, |n| {
            n.keys[pos] = pk;
            Ok(Some(std::mem::replace(&mut n.vals[pos], pv)))
        })?;
    }
    let right = {
        let c = a.get(node)?.children[pos + 1];
        ensure_unique(a, c)?
    };
    a.with_mut(node, |n| n.children[pos + 1] = right)?;
    if a.get(right)?.keys.len() >= T {
        let sk = min_key(a, right)?;
        let sv = remove_from::<K, V, S, T>(a, right, &sk, grown)?.expect("successor exists");
        return a.with_mut(node, |n| {
            n.keys[pos] = sk;
            Ok(Some(std::mem::replace(&mut n.vals[pos], sv)))
        })?;
    }
    merge_children::<K, V, S, T>(a, node, pos, grown)?;
    let merged = a.get(node)?.children[pos];
    remove_from::<K, V, S, T>(a, merged, k, grown)
}

/// Removes `k` from the subtree at unique `node`. Returns the old value.
fn remove_from<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    k: &K,
    grown: &mut i64,
) -> Result<Option<V>, StoreError> {
    let pos = a.get(node)?.keys.partition_point(|ek| ek < k);
    let found = pos < a.get(node)?.keys.len() && a.get(node)?.keys[pos] == *k;
    if found {
        if a.get(node)?.is_leaf() {
            return a.with_mut(node, |n| {
                n.keys.remove(pos);
                Ok(Some(n.vals.remove(pos)))
            })?;
        }
        return remove_from_internal::<K, V, S, T>(a, node, pos, k, grown);
    }
    if a.get(node)?.is_leaf() {
        return Ok(None);
    }
    let mut child = {
        let c = a.get(node)?.children[pos];
        ensure_unique(a, c)?
    };
    a.with_mut(node, |n| n.children[pos] = child)?;
    if a.get(child)?.keys.len() == T - 1 {
        let idx = fill_child::<K, V, S, T>(a, node, pos, grown)?;
        child = a.get(node)?.children[idx];
    }
    remove_from::<K, V, S, T>(a, child, k, grown)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn insert_and_get() {
        let mut t = MemBTree::<u64, u64, 4>::new();
        for i in 0..100u64 {
            assert_eq!(t.insert(i, i * 10).unwrap(), None);
        }
        assert_eq!(t.len(), 100);
        for i in 0..100u64 {
            assert_eq!(t.get(&i).unwrap(), Some(i * 10));
        }
        assert_eq!(t.get(&1000).unwrap(), None);
        assert_eq!(t.insert(42, 999).unwrap(), Some(420));
        assert_eq!(t.get(&42).unwrap(), Some(999));
        assert_eq!(t.len(), 100);
    }

    #[test]
    fn replace_changes_only_what_is_there() {
        let mut t = MemBTree::<u64, u64, 2>::new();
        assert_eq!(t.replace(&1, 1).unwrap(), None);
        for i in 0..200u64 {
            t.insert(i * 2, i).unwrap();
        }
        let old = t.snapshot();
        for i in 0..200u64 {
            assert_eq!(t.replace(&(i * 2), i + 1).unwrap(), Some(i));
            assert_eq!(t.replace(&(i * 2 + 1), 0).unwrap(), None);
        }
        t.verify().unwrap();
        assert_eq!(t.len(), 200);
        assert!(old
            .to_sorted_vec()
            .unwrap()
            .iter()
            .all(|(k, v)| *k == v * 2));
    }

    #[test]
    fn remove_basic() {
        let mut t = MemBTree::<u64, u64, 4>::new();
        for i in 0..50u64 {
            t.insert(i, i).unwrap();
        }
        for i in (0..50u64).step_by(2) {
            assert_eq!(t.remove(&i).unwrap(), Some(i));
        }
        assert_eq!(t.len(), 25);
        for i in 0..50u64 {
            assert_eq!(t.get(&i).unwrap(), if i % 2 == 1 { Some(i) } else { None });
        }
        assert_eq!(t.remove(&999).unwrap(), None);
    }

    #[test]
    fn snapshot_isolation() {
        let mut t = MemBTree::<u64, u64, 4>::new();
        for i in 0..20u64 {
            t.insert(i, i).unwrap();
        }
        let snap = t.snapshot();
        for i in 0..20u64 {
            t.insert(i, i + 1000).unwrap();
            t.remove(&(i + 500)).unwrap();
        }
        for i in 0..20u64 {
            assert_eq!(snap.get(&i).unwrap(), Some(i));
        }
        assert_eq!(snap.len(), 20);
        assert_eq!(t.len(), 20);
    }

    #[test]
    fn range_scan() {
        let mut t = MemBTree::<u64, u64, 4>::new();
        for i in 0..100u64 {
            t.insert(i, i * 2).unwrap();
        }
        let r = t.range(&20, &29).unwrap();
        assert_eq!(r.len(), 10);
        assert_eq!(r[0], (20, 40));
        assert_eq!(r[9], (29, 58));
        assert!(t.range(&200, &300).unwrap().is_empty());
        for k in 0..110u64 {
            let want = k.min(100).checked_sub(1);
            assert_eq!(t.last_before(&k).unwrap(), want);
        }
    }

    #[test]
    fn floor_is_the_last_up_to_a_key() {
        let mut t = MemBTree::<u64, u64, 4>::new();
        assert_eq!(t.floor(&5).unwrap(), None);
        for i in 1..=100u64 {
            t.insert(i * 3, i).unwrap();
        }
        for k in 0..310u64 {
            let want = (k / 3).min(100);
            let want = (want > 0).then_some((want * 3, want));
            assert_eq!(t.floor(&k).unwrap(), want, "{k}");
        }
    }

    /// Deterministic xorshift64 PRNG (no external crates in core).
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
    }

    fn run_model<S, F, const TT: usize>(seed: u64, ops: usize, mk: &F)
    where
        S: NodeStore<u64, u64>,
        F: Fn() -> S,
    {
        let store = Arc::new(mk());
        let root = store.alloc(Node::leaf()).unwrap();
        let mut t = BTree::<u64, u64, S, TT>::open(store, root, 0).counted(1);
        let mut m = BTreeMap::<u64, u64>::new();
        let mut snaps: Vec<BTree<u64, u64, S, TT>> = Vec::new();
        let mut snap_models: Vec<BTreeMap<u64, u64>> = Vec::new();
        let mut rng = Rng(seed);

        for _ in 0..ops {
            assert_eq!(t.nodes(), Some(t.reachable_node_count() as u64));
            match rng.next() % 11 {
                10 if rng.next() % 8 == 0 => {
                    let lo = rng.next() % 200;
                    let hi = lo + rng.next() % 60;
                    let n = t.remove_range(&lo, &hi, |_| ()).unwrap();
                    let before = m.len();
                    m.retain(|k, _| !(lo..=hi).contains(k));
                    assert_eq!(n, before - m.len());
                }
                0..=4 => {
                    let k = rng.next() % 200;
                    let v = rng.next() % 1000;
                    assert_eq!(t.insert(k, v).unwrap(), m.insert(k, v));
                }
                5..=7 => {
                    let k = rng.next() % 200;
                    assert_eq!(t.remove(&k).unwrap(), m.remove(&k));
                }
                8 => {
                    snaps.push(t.snapshot());
                    snap_models.push(m.clone());
                    if snaps.len() > 4 {
                        snaps.remove(0);
                        snap_models.remove(0);
                    }
                }
                _ => {
                    let k = rng.next() % 200;
                    assert_eq!(t.get(&k).unwrap(), m.get(&k).copied());
                }
            }
            if !snaps.is_empty() && rng.next() % 25 == 0 {
                let i = (rng.next() as usize) % snaps.len();
                let got: BTreeMap<u64, u64> =
                    snaps[i].to_sorted_vec().unwrap().into_iter().collect();
                assert_eq!(got, snap_models[i]);
            }
        }
        let got: BTreeMap<u64, u64> = t.to_sorted_vec().unwrap().into_iter().collect();
        assert_eq!(got, m);
        assert_eq!(t.len(), m.len());
        for (s, sm) in snaps.iter().zip(snap_models.iter()) {
            let g: BTreeMap<u64, u64> = s.to_sorted_vec().unwrap().into_iter().collect();
            assert_eq!(&g, sm);
        }
        // Leak check: drop snapshots first; everything allocated must then
        // be reachable from the one live root.
        drop(snaps);
        let (live, reach) = t.store_stats().unwrap();
        assert_eq!(live, reach, "leak: live={live} reachable={reach}");
        drop(t);
    }

    #[test]
    fn model_mem_t4() {
        run_model::<MemArena<u64, u64>, _, 4>(0x1234_5678, 60_000, &MemArena::new);
    }

    #[test]
    fn model_mem_t2() {
        run_model::<MemArena<u64, u64>, _, 2>(0x9e37_79b9, 75_000, &MemArena::new);
    }

    /// All ranges of small trees, with and without a snapshot.
    #[test]
    fn remove_range_of_every_range() {
        for n in [0, 1, 2, 3, 7, 26, 53] {
            for (lo, hi) in (0..=n).flat_map(|lo| (0..=n).map(move |hi| (lo, hi))) {
                for shared in [false, true] {
                    let mut t = MemBTree::<u64, u64, 2>::new();
                    for k in 0..n {
                        t.insert(k * 7 % 53, k).unwrap();
                    }
                    let all = t.to_sorted_vec().unwrap();
                    let snap = shared.then(|| t.snapshot());
                    let (out, keep): (Vec<_>, Vec<_>) =
                        all.iter().partition(|(k, _)| (lo..=hi).contains(k));
                    let mut got = Vec::new();
                    let count = t.remove_range(&lo, &hi, |v| got.push(*v)).unwrap();
                    let mut want: Vec<u64> = out.iter().map(|(_, v)| *v).collect();
                    got.sort();
                    want.sort();
                    assert_eq!((count, got), (want.len(), want), "{n}: {lo}..={hi}");
                    assert_eq!(t.to_sorted_vec().unwrap(), keep);
                    assert_eq!(t.len(), keep.len());
                    assert_eq!(t.nodes(), Some(t.reachable_node_count() as u64));
                    if let Some(s) = snap {
                        assert_eq!(s.to_sorted_vec().unwrap(), all);
                    }
                    let (live, reach) = t.store_stats().unwrap();
                    assert_eq!(live, reach, "{n}: {lo}..={hi}");
                }
            }
        }
    }

    #[test]
    fn ascending_descending_stress() {
        let mut t = MemBTree::<u64, u64, 4>::new();
        for i in 0..10_000u64 {
            t.insert(i, i).unwrap();
        }
        assert_eq!(t.len(), 10_000);
        for i in (0..10_000u64).rev() {
            assert_eq!(t.remove(&i).unwrap(), Some(i));
        }
        assert_eq!(t.len(), 0);
        assert!(t.is_empty());
        assert_eq!(t.to_sorted_vec().unwrap(), vec![]);
        let (live, reach) = t.store_stats().unwrap();
        assert_eq!((live, reach), (1, 1)); // just the empty root
    }
}
