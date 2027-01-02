# Garbage Collection and Space Reclamation in churnfs

**Status:** implemented. Sections 1 to 6 describe image files, [section 7](#7-object-volumes) object volumes.  
**Modules:** `crates/churnfs-core/src/engine/`, `crates/churnfs-core/src/store.rs`, `crates/churnfs-core/src/bitmap.rs`; for object volumes `crates/churnfs-object/src/gc.rs`  
**Where the bitmaps are on disk:** [storage-layout.md](storage-layout.md#the-image-file)

---

## 1. Overview

In an in-place filesystem (e.g., ext4, XFS), modifying an existing file overwrites blocks at fixed logical addresses. In a pure copy-on-write (CoW) filesystem like `churnfs`, committed blocks are never overwritten. A metadata update or file write goes to newly allocated 4 KiB blocks. Only a block that was itself allocated since the last commit is written again in place.

As new versions of tree nodes and file extents are written, old blocks become obsolete. Space reclamation in `churnfs` addresses three distinct challenges:

1. **Transactional Safety:** An obsolete block cannot be reallocated within the same uncommitted transaction, because a mid-transaction crash would corrupt the previously committed generation. Nor in the next one: the generation before the last must stay readable too, because opening an image falls back to it if the newest is damaged.
2. **Snapshot Retention:** Blocks shared between the live filesystem and historical snapshots must remain preserved until the last referencing snapshot is deleted.
3. **Leak Recovery:** Blocks that are marked as used although nothing refers to them, after a bug or damage, must be found and returned to the allocator. A crash alone leaves none (see [4.1](#41-where-leaks-come-from)).

To solve these challenges, `churnfs` uses a **three-tier space reclamation system**:

```
+-------------------------------------------------------------------------+
| Tier 1: Online Transactional Deferred Frees                             |
| (Queue blocks in pending_free; clear their bitmap bits two commits on)  |
+-------------------------------------------------------------------------+
                                    |
                                    v
+-------------------------------------------------------------------------+
| Tier 2: Snapshot Pinning and B-Tree Refcounting                         |
| (Retain blocks by Pinned / Node::refcount; reclaim on delete)           |
+-------------------------------------------------------------------------+
                                    |
                                    v
+-------------------------------------------------------------------------+
| Tier 3: Mark-and-Sweep Offline GC                                       |
| (churnfs-fsck --reclaim: walk all live & snapshot trees, sweep bitmap)   |
+-------------------------------------------------------------------------+
```

---

## 2. Tier 1: Online Transactional Deferred Frees

### 2.1 The Crash-Consistency Hazard

If an overwritten or truncated block were immediately marked free in the active bitmap, the allocator could hand out that exact block for a subsequent write within the *same* uncommitted transaction. 

If power fails or the process crashes before that transaction commits, the active on-disk superblock would still point to the *previous* generation. But that generation's data blocks would now contain uncommitted garbage, causing catastrophic data corruption.

```
HAZARD (If freed immediately):
1. Tx N (committed): Inode A -> Block 42
2. Tx N+1 (in progress): Overwrite Inode A -> Alloc Block 100.
3. [IMMEDIATE FREE]: Block 42 freed in bitmap.
4. Tx N+1: Write Inode B -> Alloc Block 42! (overwrites Block 42 with Inode B data)
5. CRASH before Tx N+1 commits.
6. Reboot to Tx N: Inode A reads Block 42 -> CORRUPTED DATA!
```

### 2.2 The Solution: `pending_free` Queues

A freed block stays allocated until neither of the two superblock slots can need it:

1. When an extent or metadata node is freed, its number is appended to the first of two queues, `Shared::pending_free[0]`:
   ```rust
   // crates/churnfs-core/src/engine/mod.rs
   fn free_block(&mut self, blk: u64) -> Result<(), FsError> {
       if self.is_pinned(blk)? {
           // Kept for a snapshot (Tier 2)
       } else {
           self.changes += 1;
           self.shared.lock().unwrap().pending_free[0].push(blk);
       }
       Ok(())
   }
   ```
2. The block's bit in the bitmap **remains 1 (allocated)**. The allocator will not hand it out.
3. Once a commit is on disk, the blocks of the second queue are released: their bits become 0 and they can be allocated again. Then the first queue becomes the second.

| Queue | Holds blocks freed | `/status` |
|---|---|---|
| `pending_free[0]` | since the last commit | `churnfs_deferred_q0` |
| `pending_free[1]` | one commit earlier, on an object volume also before that | `churnfs_deferred_q1` |

So a freed block can be used again after **two** commits. What is freed while a commit is being written stays in the first queue for the next one. On an object volume one commit takes only a part of a long second queue ([below](#7-object-volumes)).

### 2.3 The Commit Pipeline

```mermaid
sequenceDiagram
    autonumber
    participant App as Engine / NFS
    participant Mem as Memory (Cache & State)
    participant Disk as Physical Storage

    App->>Mem: Modify / truncate files (freed blocks go into pending_free[0])
    App->>Mem: commit() initiated
    Mem->>Disk: Write changed B-tree nodes to new blocks
    Mem->>Disk: Write the whole bitmap, the queues and the checksums<br/>to the area of the INACTIVE slot
    Mem->>Disk: fsync
    Note over Disk: All new blocks and the new bitmap are durable
    Mem->>Disk: Write the INACTIVE superblock slot and the quota usage
    Mem->>Disk: fsync
    Note over Disk: The new generation counts
    Mem->>Mem: Release pending_free[1] in the bitmap,<br/>then move pending_free[0] to pending_free[1]
```

The bitmap on disk still marks the queued blocks as allocated, and the queues are saved in the unused end of its last block. When the image is opened, the saved blocks are freed at once. Entries for which there is no room there are marked free in the bitmap on disk instead, while in memory they stay allocated until their turn.

### 2.4 Ping-Pong Bitmap Areas

To avoid corrupting the bitmap across crashes, an image has **two bitmap areas**, one for each superblock slot: slot 0 uses area 0, slot 1 uses area 1.

* A commit writes the whole bitmap to the area of the *inactive* slot, never only the changes.
* Once it is synced, the inactive superblock slot is written with the next generation and becomes the active one.
* If a crash occurs before that, the other slot and its own bitmap area are as they were.
* In memory at most 64 pages of 4 KiB of the bitmap are kept (256 KiB), whatever the size of the image; the others are read when needed.
* Each area has CRC32C checksums. If they, or the trees, turn out to be damaged when the image is opened, the older slot is used.

---

## 3. Tier 2: Snapshot Pinning and Reference Counting

Snapshots in `churnfs` share all existing tree nodes and data blocks without copying. Space reclamation must never free a block that remains reachable by any active snapshot.

### 3.1 Metadata Nodes: Tree Refcounting

Each B-tree node (`Node<K, V>`) includes a `refcount`:

```rust
pub struct Node<K, V> {
    pub keys: Vec<K>,
    pub vals: Vec<V>,
    pub children: Vec<NodeId>,
    pub refcount: u32,
}
```

The count is also written to disk, but a committed block is never written again, so the value there can be out of date. It is not relied on: if an image has snapshots, all counts are worked out again from the trees when it is opened. Without snapshots every node has one owner.

* **Snapshot Creation (`share`)**: Increments the root node's `refcount` for each tree (inodes, dirs, extents):
  ```rust
  self.inodes.share(root_id)?;
  ```
* **CoW Mutation**: When a shared node (`refcount > 1`) is modified, CoW splits it: a new node with `refcount = 1` is allocated, and the old shared node's reference count is decremented.
* **Snapshot Deletion (`release`)**: Iteratively decrements reference counts in post-order:
  ```rust
  // crates/churnfs-core/src/store.rs (shortened)
  fn dec_ref(&self, id: NodeId) -> Result<(), StoreError> {
      let mut stack = vec![id];
      while let Some(nid) = stack.pop() {
          let children = {
              let mut cache = self.lock_loaded(nid)?;
              let node = Arc::make_mut(&mut cache.get_mut(&nid.idx).unwrap().node);
              node.refcount -= 1;
              (node.refcount == 0).then(|| node.children.clone())
          };
          if let Some(children) = children {
              stack.extend(children);
              self.free_block(nid.idx); // Appended to pending_free[0]
          }
      }
      Ok(())
  }
  ```
  Only nodes with `refcount == 0` are appended to `pending_free[0]`. Nodes still shared with the live filesystem or other snapshots remain allocated.

### 3.2 File Data Blocks: `Pinned`

File data extents do not store per-block reference counts on disk. Which data blocks the snapshots need is kept in memory, as `Pinned` in `crates/churnfs-core/src/engine/snapshots.rs`. In an **object volume** it is a single number, the [boundary of the newest snapshot](architecture.md#snapshots-of-an-object-volume). In an **image** it is a sorted list of every data block that any snapshot refers to:

1. **Building the list**: opening an image does not build it. The first operation that needs it (freeing a data block, creating a snapshot) calls `ensure_pinned()`, which reads the extent trees of all snapshots.
2. **Snapshot creation**: `snapshot_create` reads the whole live extent tree and adds every data block. That is why it takes longer the more data the image holds.

With both:

- **Write protection**: when `free_block(blk)` is called during an overwrite or truncation, a pinned block is **not** queued. Its bitmap bit remains `1`.
- **Reclamation on snapshot delete**: `snapshot_delete(snap_id)`
  - first reads the extent trees: `blocks_only_in()` returns the data blocks that neither a remaining snapshot nor the live tree refers to,
  - then removes the snapshot record, releases its tree nodes,
  - and queues these blocks in `pending_free[0]`. Like all freed blocks they can be used again after two commits.

---

## 4. Tier 3: Mark-and-Sweep Offline GC (`fsck --reclaim`)

### 4.1 Where Leaks Come From

A leaked block is marked as allocated, but neither the live trees nor a snapshot refer to it. The normal allocator never uses it again, and `churnfs-fsck` reports it as an error.

A crash alone does not leak anything. Blocks that an uncommitted transaction allocated are marked only in memory and in the bitmap area of the inactive slot. The active slot and its own bitmap area know nothing of them, so after the restart they are free. The blocks that were waiting in `pending_free` are saved with the bitmap (see [2.3](#23-the-commit-pipeline)).

What is left are errors: a bug in the engine, or damage to the image. `--reclaim` repairs the bitmap in that case.

### 4.2 Mark-and-Sweep Algorithm

`churnfs-fsck --reclaim` (invoking `Fs::reclaim_unreachable()`) provides a complete mark-and-sweep garbage collection:

```mermaid
flowchart TD
    subgraph Mark["Mark Phase (Reachability Walk)"]
        Roots["Read Active Roots\n(Inodes, Dirs, Extents, Snaps)"] --> WalkLive["Traverse Live Trees\nCollect Node Block IDs"]
        WalkLive --> WalkLiveExtents["Traverse Live Extents\nCollect Data Block IDs"]
        Roots --> WalkSnaps["Read Snapshot Records\n(Snaps B-tree)"]
        WalkSnaps --> WalkSnapTrees["Traverse Snapshot Trees\nCollect Node Block IDs"]
        WalkSnapTrees --> WalkSnapExtents["Traverse Snapshot Extents\nCollect Data Block IDs"]
        WalkLiveExtents --> ReachableSet["HashSet<u64> reachable"]
        WalkSnapExtents --> ReachableSet
    end

    subgraph Sweep["Sweep Phase (Bitmap Validation)"]
        ReachableSet --> ScanBitmap["Iterate b from (reserved_blocks..total_blocks)"]
        ScanBitmap --> Condition{"bitmap.test(b) == true\nAND b NOT in reachable\nAND b NOT in pending_free?"}
        Condition -- Yes --> ClearBit["bitmap.clear(b)\nreclaimed_count += 1"]
        Condition -- No --> KeepBit["Retain Bit (Allocated or Free)"]
    end

    subgraph CommitPhase["Commit Phase"]
        ClearBit --> SyncNewBitmap["churnfs-fsck calls commit()\nif it reclaimed anything"]
    end
```

### 4.3 Code Implementation

```rust
// crates/churnfs-core/src/engine/check.rs (shortened)
pub fn reclaim_unreachable(&mut self) -> Result<u64, FsError> {
    self.not_volume("reclaim_unreachable")?; // refused on object volumes
    let mut reachable: HashSet<u64> = HashSet::new();

    // 1. Mark live metadata trees
    for ids in [
        self.inodes.verify()?,
        self.dirs.verify()?,
        self.extents.verify()?,
        self.snaps.verify()?,
    ] {
        reachable.extend(ids.iter().map(|id| id.idx));
    }

    // 2. Mark snapshot metadata trees and snapshot data blocks
    for (snap_id, _) in snap_records(&self.snaps)? {
        let (inodes, dirs, extents) = self.snap_trees(snap_id)?;
        for ids in [inodes.verify()?, dirs.verify()?, extents.verify()?] {
            reachable.extend(ids.iter().map(|id| id.idx));
        }
        for (_, ext) in extents.to_sorted_vec()? {
            for b in ext.blk..ext.blk + ext.len as u64 {
                reachable.insert(b);
            }
        }
    }

    // 3. Mark live data extents
    for (_, ext) in self.extents.to_sorted_vec()? {
        for b in ext.blk..ext.blk + ext.len as u64 {
            reachable.insert(b);
        }
    }

    // 4. Sweep bitmap. In front are superblocks, lease, bitmaps, checksums.
    let cb = superblock::bitmap_crc_blocks(self.sb.bitmap_blocks);
    let reserved = self.sb.bitmap_start + 2 * self.sb.bitmap_blocks + 2 * cb;
    let mut reclaimed = 0u64;
    {
        let mut sh = self.shared.lock().unwrap();
        // Queued blocks are unreachable on purpose.
        let deferred: HashSet<u64> = sh.pending_free.iter().flatten().copied().collect();
        for b in reserved..self.sb.block_count {
            if sh.bitmap().test(b)? && !reachable.contains(&b) && !deferred.contains(&b) {
                sh.bitmap().clear(b)?;
                reclaimed += 1;
            }
        }
    }
    Ok(reclaimed) // the caller commits
}
```

---

## 5. Invariants and Safety Guarantees

| Invariant | Enforcement Mechanism |
|---|---|
| **No Overwrite of Committed Data** | Writes go to fresh blocks. Only blocks allocated since the last commit are written again in place. |
| **No Premature Reallocation** | Freed blocks wait in `pending_free` for two commits, until no superblock slot refers to them. |
| **Atomic Bitmap Updates** | Each superblock slot has its own bitmap area, so the active generation always has its matching bitmap. |
| **Snapshot Independence** | Overwriting a file in the live filesystem keeps the data blocks that `Pinned` says a snapshot needs. |
| **Safe Snapshot Pruning** | Deleting a snapshot only frees blocks that have reference count 0 and are absent from all other snapshots and the live tree. |
| **Leak Repair** | `churnfs-fsck --reclaim` corrects the bitmap from ground truth (reachability of all live and snapshot trees). |

---

## 6. Operational Usage

### Checking and Reclaiming Blocks

Stop the server first: `churnfs-fsck` refuses an image that is open for writing.

Check filesystem health without modifying the image:
```sh
./target/release/churnfs-fsck /data/churn.img
```

Perform an offline mark-and-sweep garbage collection:
```sh
./target/release/churnfs-fsck --reclaim /data/churn.img
```
*Output for a small image with nothing to reclaim:*
```
slot 0: OK generation=1 bitmap_area=0 blocks=16384 uuid=…
slot 1: OK generation=2 bitmap_area=0 blocks=16384 uuid=…
active slot: 1, generation 2
reclaimed 0 unreachable blocks
trees OK: meta_blocks=4 data_blocks=0 allocated_blocks=11
```
If blocks were reclaimed, the line `reclaim committed` follows their number. `bitmap_area` is a field that is no longer used and always 0.

### Inspecting Free Space Online

Free block counts can be seen with `df` on a client or on the status page:
```sh
curl http://localhost:3049/status | grep _blocks
```
* `churnfs_block_count` — Total capacity of the filesystem, in 4 KiB blocks.
* `churnfs_free_blocks` — Free 4 KiB blocks. Blocks that wait in `pending_free` are not counted.

---

## 7. Object Volumes

The sections above describe image files. On an object volume block numbers are
never used again; space comes back when whole objects are deleted. The rules,
and why nothing can need what they delete, are in the module text of
`crates/churnfs-object/src/gc.rs`. In short:

- The [segment table](storage-layout.md#the-segment-table) of a committed manifest
  says which segments are dead and which objects were replaced, and since when. A
  segment is dead only once the change is in a page of the table, which takes up to
  about 30 s. The owner deletes these objects after two generations and a delay,
  unless a reader's pin holds them. The delay is 60 s, by the time
  in the table and also since this owner has the volume. The next commit with a
  change takes what is deleted out of the table. Until then a new owner finds the same
  garbage there, and deletes it once more, which does no harm.
- So space comes back after about 90 s. `--gc-delay-secs` sets both times, the one
  until the change is in a page and the delay: with it, space comes back after up to
  twice its value.
- One request deletes up to 1,000 objects, and 4 of them run at the same time. After
  at most 4,000 dead segments and 4,000 replaced objects the pins are read again, and
  it goes on until nothing is left. An object that the reply does not name as deleted
  counts as not deleted. A store that refuses such requests gets one request per
  object, 16 at a time.
- When a large and scattered file is deleted, its blocks are freed over several
  commits. What counts is pieces: runs of blocks within a segment, so up to 256 in one
  segment. A commit frees at most about 28,000, or 4,096 more than the commit before it
  added to those that wait, if that is more. So a single deletion makes no commit large,
  and a steady load does not pile up. An idle volume goes on with such commits by itself.
- A [branch](architecture.md#branches-of-a-snapshot) deletes and compacts only its own
  segments: those of other volumes are not in its table. Nothing keeps them for it
  yet but the snapshot that it was made from, and nothing keeps that
  ([V4.6](plan-items.md#v46-branches-removing-forks-snapshots-and-volumes-f-m)).
- **Compaction** puts live blocks together in new [packs](storage-layout.md#segments) of
  up to 8 MiB: those of segments and of packs of which at most 50% is in use, and small
  objects once there are 64 of them. [More below](#compaction).
- A pack is deleted by the same rule as a segment, once all its segments are dead or were
  moved to another pack.
- If a commit frees a block that is free already, the table contradicts the volume,
  and it could not say any more what may be deleted. So no commit goes through from then
  on and nothing more is deleted. Reads go on.
- **Old manifests** are deleted, lowest first: the newest 16 stay, and those younger
  than 10 minutes, and all that a pin needs.
- A **pin** is an object that a read-only server writes; it names the lowest
  generation it still reads. It counts for 5 minutes and is renewed long before. One
  that cannot be read protects everything, so that a damaged pin never costs data.
- What a crashed owner uploaded without a commit is searched for twice, one
  and 30 minutes after its ownership ended, in the part of each older epoch
  that its commits did not reach. Whoever owns the volume then does it. Segments, packs
  of commits and pages of the table are deleted then. A pack of the compaction is read to
  learn which segments are in it, and is listed as a replaced object if the table finds
  none of them there, since a reader may still need it. The manifest lists at most 64 older epochs; the rest is left
  to `churnfs-fsck`.
- A volume without work sends no requests for housekeeping or compaction, however large
  it is. It comes to rest about 4 commits after its last change. While a pin holds
  garbage back, each pass reads the pins.
- A step that fails is tried again in the next pass. `/metrics` counts it, and
  shows how many segments and objects wait to be deleted ([metrics.md](metrics.md)).
- With `CHURNFS_TRACE_DELETES=1` the server logs every object it deletes.

### Compaction

Which blocks are in use is in the [segment table](storage-layout.md#the-segment-table), so
a pass reads no tree. It reads at most 64 pages of the table for each kind of search, goes
on from there the next time, and needs about 16 MiB of memory: 8 for the new pack and 8
for what it reads. That does not grow with the volume. Two passes run at a time in a
process. The other volumes with work are in a list; they have no thread of their own.

A pass starts after a commit, once 4 MiB were freed or written, or when there are 64 small
objects. Each byte freed pays for one byte that the compaction writes, and each byte
written by a commit for two, up to 64 MiB saved up. So it never writes more than that, and
a volume without changes does nothing.

Measured in memory with `cargo test --release -p churnfs-object --test compaction_cost`:

| Load | Result |
|---|---|
| 40,000 commits with one small file each | about 730 objects at the end, 645 of them pages of the table |
| 256 MiB file, 1.9 GB of random overwrites of 4 KiB | at least 63% of the stored bytes in use at rest, 53% while writing |
| The same, per GB of garbage | 1.6 GB read with about 2,000 requests, 0.6 GB written with 120, 110 requests to delete |
| A pass with 5 million segments (10 TiB) | 64 segments moved, 69 pages read, 4 MiB of memory |
| 2,000 commits with one new file of 16 blocks each | 1,900 requests to read 216 MB |

It reads more than it writes because it reads a segment with all its garbage. The table does
not say which segments are in a pack. So a pass reads a pack whole if it is small or mostly in
use, and of any other first the [index](storage-layout.md#index-of-a-pack) at its end, and then
only the segments that are still used there. If a segment of a small pack is sparse, the pass
takes the others along, so that it reads the object of a small commit once. A pack whose index
is damaged is left alone.

How many small objects the two passes of a process put together per second (twice what one
pass did, which had the segment table in memory):

| Blocks of data per commit | 20 ms per request | 50 ms per request |
|---|---|---|
| 1, in volumes with the 64 objects that start a pass | 770 | 390 |
| 1, in volumes with 1,000 | 1,050 | 520 |
| 16, with 64 | 630 | 320 |
| 16, with 1,000 | 760 | 400 |
| 100 | 200 to 300 | 150 |

The first pass of a new owner takes up to five times as long, since it reads the table too. If
more small objects are made than that, they pile up, and
[`churnfs_compactions_waiting`](metrics.md#server) stays high.

**What finds a wrong segment table.** The compaction relies on the table, and has no other
source to compare it with. A block that the table has as in use, and no tree reaches, only
costs space. A block in use that the table does not have would be lost with the old
object; a read then gets an error from the checksum, never other data. A commit that frees
a block twice fails (above), but the comparison with all trees is what finds both:
`churnfs-fsck` does it, and so do the tests before they compact, each night with new random
orders of changes, snapshots and takeovers.

Why no reader misses a block, and why a crash leaves neither a hole nor an object for
ever, is in the module text of `gc.rs`.

### Checking a volume

For a branch it also prints the lineage. It compares the number of inherited blocks with the trees, but
not yet each of them with the table of the volume that has it
([V4.8](plan-items.md#v48-branches-check-with-lineage-and-kill-tests-m)). Of the objects of other volumes it
reads those that its trees need, and no data of files.

`churnfs-fsck s3://...` compares the live blocks in the table with all trees, block by
block, and what the table says of each pack with its segments. It counts the objects
that the newest manifest and its table do not name, `--orphans` prints them (on a volume
in use they may be new uploads), and `--delete-orphans` deletes those that an earlier
owner left. It lists all objects twice, `--delay-secs` apart (default 60), and may run on
a volume in use.
A check sets no pin. If the owner deletes what it still reads, it starts over with the
newest generation, up to three times. If that was not enough, it says `NOT CHECKED`
and exits with status 3, which says nothing about damage; status 1 means damage, or
that the store failed.
