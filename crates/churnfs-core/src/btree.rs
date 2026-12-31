//! Copy-on-write B-tree generic over its node storage.
//!
//! The tree algorithm is storage-agnostic: [`NodeStore`] abstracts how nodes
//! are addressed and persisted. [`MemArena`] is the pure in-memory store used
//! for algorithm validation; the block-backed store (`store::BlockArena`)
//! lets the *same* tested algorithm run directly on 4 KiB disk blocks, with
//! child links as `(block, generation)` [`NodeId`]s.

use std::cmp::Ordering;
use std::sync::Arc;

use crate::store::StoreError;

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
    /// Nodes currently allocated (for leak checks).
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
/// bumped) with the old node dereferenced.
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
    let children = a.get(new_id)?.children.clone();
    for c in children {
        a.inc_ref(c)?;
    }
    a.dec_ref(id)?;
    Ok(new_id)
}

/// A copy-on-write B-tree. Clone-on-write snapshots share structure with the
/// original; dropping a tree releases its references.
///
/// `T` is the minimum degree (nodes hold up to `2T-1` keys); `S` is the node
/// storage backend.
pub struct BTree<K, V, S: NodeStore<K, V>, const T: usize> {
    store: Arc<S>,
    root: NodeId,
    len: usize,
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
            owned: false,
            _types: std::marker::PhantomData,
        }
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
            split_child::<K, V, S, T>(&*a, new_root, 0)?;
            old = insert_nonfull::<K, V, S, T>(&*a, new_root, k, v)?;
        } else {
            old = insert_nonfull::<K, V, S, T>(&*a, root, k, v)?;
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
        let a = &*self.store;
        let root = ensure_unique(&*a, self.root)?;
        self.root = root;
        let out = remove_from::<K, V, S, T>(&*a, self.root, k)?;
        // Shrink: an empty internal root is replaced by its only child.
        let shrink = {
            let r = a.get(self.root)?;
            !r.is_leaf() && r.keys.is_empty()
        };
        if shrink {
            let new_root = a.get(self.root)?.children[0];
            a.inc_ref(new_root)?;
            a.dec_ref(self.root)?; // frees old root, balancing the inc above
            self.root = new_root;
        }
        if out.is_some() {
            self.len -= 1;
        }
        Ok(out)
    }

    /// Sorted contents, for tests and scans.
    pub fn to_sorted_vec(&self) -> Result<Vec<(K, V)>, StoreError> {
        let a = &*self.store;
        let mut out = Vec::with_capacity(self.len);
        collect(&*a, self.root, &mut out)?;
        Ok(out)
    }

    /// Sorted contents within `[lo, hi]`, for scans (e.g. readdir).
    pub fn range(&self, lo: &K, hi: &K) -> Result<Vec<(K, V)>, StoreError> {
        let a = &*self.store;
        let mut out = Vec::new();
        collect_range(&*a, self.root, lo, hi, &mut out, usize::MAX)?;
        Ok(out)
    }

    /// Range with a limit on the number of entries returned.
    /// For C2: cursor-based readdir without materializing huge dirs.
    pub fn range_limit(&self, lo: &K, hi: &K, limit: usize) -> Result<Vec<(K, V)>, StoreError> {
        let a = &*self.store;
        let mut out = Vec::new();
        collect_range(&*a, self.root, lo, hi, &mut out, limit)?;
        Ok(out)
    }

    /// The last `limit` entries of `[lo, hi]`, in descending order.
    pub fn range_last(&self, lo: &K, hi: &K, limit: usize) -> Result<Vec<(K, V)>, StoreError> {
        let mut out = Vec::new();
        collect_last(&*self.store, self.root, lo, hi, &mut out, limit)?;
        Ok(out)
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

fn collect<K: Clone, V: Clone, S: NodeStore<K, V>>(
    a: &S,
    id: NodeId,
    out: &mut Vec<(K, V)>,
) -> Result<(), StoreError> {
    let n = a.get(id)?;
    let keys = n.keys.clone();
    let vals = n.vals.clone();
    let children = n.children.clone();
    let leaf = n.is_leaf();
    for i in 0..keys.len() {
        if !leaf {
            collect(a, children[i], out)?;
        }
        out.push((keys[i].clone(), vals[i].clone()));
    }
    if !leaf {
        collect(
            a,
            *children.last().expect("internal node has children"),
            out,
        )?;
    }
    Ok(())
}

fn collect_range<K: Ord + Clone, V: Clone, S: NodeStore<K, V>>(
    a: &S,
    id: NodeId,
    lo: &K,
    hi: &K,
    out: &mut Vec<(K, V)>,
    limit: usize,
) -> Result<(), StoreError> {
    if out.len() >= limit {
        return Ok(());
    }
    let n = a.get(id)?;
    let keys = n.keys.clone();
    let vals = n.vals.clone();
    let children = n.children.clone();
    let leaf = n.is_leaf();
    let start = keys.partition_point(|k| k < lo);
    let end = keys.partition_point(|k| k <= hi);
    if !leaf {
        collect_range(a, children[start], lo, hi, out, limit)?;
    }
    for i in start..end {
        if out.len() >= limit {
            break;
        }
        out.push((keys[i].clone(), vals[i].clone()));
        if !leaf {
            collect_range(a, children[i + 1], lo, hi, out, limit)?;
        }
    }
    Ok(())
}

/// Like `collect_range`, from the end.
fn collect_last<K: Ord + Clone, V: Clone, S: NodeStore<K, V>>(
    a: &S,
    id: NodeId,
    lo: &K,
    hi: &K,
    out: &mut Vec<(K, V)>,
    limit: usize,
) -> Result<(), StoreError> {
    if out.len() >= limit {
        return Ok(());
    }
    let n = a.get(id)?;
    let start = n.keys.partition_point(|k| k < lo);
    let end = n.keys.partition_point(|k| k <= hi);
    if !n.is_leaf() {
        collect_last(a, n.children[end], lo, hi, out, limit)?;
    }
    for i in (start..end).rev() {
        if out.len() >= limit {
            break;
        }
        out.push((n.keys[i].clone(), n.vals[i].clone()));
        if !n.is_leaf() {
            collect_last(a, n.children[i], lo, hi, out, limit)?;
        }
    }
    Ok(())
}

/// Splits the full child `parent.children[i]`. Parent must be unique.
fn split_child<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    parent: NodeId,
    i: usize,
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
    Ok(())
}

/// Inserts into a non-full, unique node. Returns the old value on replace.
fn insert_nonfull<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    k: K,
    v: V,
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
        split_child::<K, V, S, T>(a, node, pos)?;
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
    insert_nonfull::<K, V, S, T>(a, child, k, v)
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
        merge_children::<K, V, S, T>(a, node, pos)?;
        Ok(pos)
    } else {
        merge_children::<K, V, S, T>(a, node, pos - 1)?;
        Ok(pos - 1)
    }
}

/// Removes key at `node.keys[pos]` from an internal unique node.
fn remove_from_internal<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    pos: usize,
    k: &K,
) -> Result<Option<V>, StoreError> {
    let left = {
        let c = a.get(node)?.children[pos];
        ensure_unique(a, c)?
    };
    a.with_mut(node, |n| n.children[pos] = left)?;
    if a.get(left)?.keys.len() >= T {
        let pk = max_key(a, left)?;
        let pv = remove_from::<K, V, S, T>(a, left, &pk)?.expect("predecessor exists");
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
        let sv = remove_from::<K, V, S, T>(a, right, &sk)?.expect("successor exists");
        return a.with_mut(node, |n| {
            n.keys[pos] = sk;
            Ok(Some(std::mem::replace(&mut n.vals[pos], sv)))
        })?;
    }
    merge_children::<K, V, S, T>(a, node, pos)?;
    let merged = a.get(node)?.children[pos];
    remove_from::<K, V, S, T>(a, merged, k)
}

/// Removes `k` from the subtree at unique `node`. Returns the old value.
fn remove_from<K: Ord + Clone, V: Clone, S: NodeStore<K, V>, const T: usize>(
    a: &S,
    node: NodeId,
    k: &K,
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
        return remove_from_internal::<K, V, S, T>(a, node, pos, k);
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
        let idx = fill_child::<K, V, S, T>(a, node, pos)?;
        child = a.get(node)?.children[idx];
    }
    remove_from::<K, V, S, T>(a, child, k)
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
    fn replace_and_range_last() {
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
        for (lo, hi) in [(0, 398), (0, 999), (37, 201), (40, 40), (41, 41), (50, 20)] {
            let mut want = t.range(&lo, &hi).unwrap();
            want.reverse();
            for limit in [0, 1, 7, 1000] {
                let got = t.range_last(&lo, &hi, limit).unwrap();
                assert_eq!(got[..], want[..limit.min(want.len())], "{lo}..{hi}");
            }
        }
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
        let mut t = BTree::<u64, u64, S, TT>::open(store, root, 0);
        let mut m = BTreeMap::<u64, u64>::new();
        let mut snaps: Vec<BTree<u64, u64, S, TT>> = Vec::new();
        let mut snap_models: Vec<BTreeMap<u64, u64>> = Vec::new();
        let mut rng = Rng(seed);

        for _ in 0..ops {
            match rng.next() % 10 {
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
