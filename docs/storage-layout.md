# How a file is laid out in storage

What ChurnFS stores for a file, byte by byte where it matters: in an **image
file** and in an **object volume** (an S3 bucket). This document says *what* is
stored. *Why* it is so is in [shared-object-design.md](shared-object-design.md);
how space is freed is in [garbage-collection.md](garbage-collection.md). Update
this file together with the code it describes.

The formats still change. Until the
[format freeze](#what-will-change-before-the-freeze) a new build may refuse what
an old one wrote. There is no migration: create the volume or image again.

| Format | Version today | Defined in |
|---|---|---|
| Image file | tag `churnfs1`, version 6 | [superblock.rs](../crates/churnfs-core/src/superblock.rs) |
| Object volume (manifest) | tag `cowmfst1`, version 5 | [manifest.rs](../crates/churnfs-object/src/manifest.rs) |
| Backup file | tag `CHURNBKP`, version 1 (full) and 3 (incremental) | [churnfs-backup.rs](../crates/churnfs-nfs/src/bin/churnfs-backup.rs) |
| Local log | tags `CLOGIDS\0` and `CLOGFRM\0`, version 1 | [local_log/frame.rs](../crates/churnfs-object/src/local_log/frame.rs) |

A complete list of source files is [at the end](#where-each-format-is-defined).

## The picture

```text
/docs/hello.txt
   │
   ▼
directory tree   (inode of "docs", "hello.txt")  ─▶ inode number 7
   │
   ▼
inode tree       7 ─▶ owner, mode, size, times, change value
   │
   ▼
extent tree      (7, block 0 of the file) ─▶ block 27, checksum
                 (7, block 1 of the file) ─▶ block 31, checksum
   │
   ▼
4 KiB block      block 27 = the first 4096 bytes of the file
   │
   ├─ image file:     byte 27 × 4096 of the image
   └─ object volume:  segment 27 / 512, position 27 % 512 inside it
                      ─▶ object vol/<uuid>/seg/<epoch>/<segment>
```

Everything is made of blocks of **4096 bytes**: file data and tree nodes alike.
A block has a number. The engine and its trees are the same for both kinds of
storage; only the way from a block number to bytes differs.

Nothing that was committed is changed in place. A change writes new blocks, and
a commit then switches to them in one step: a new superblock, or a new manifest.
All integers are little-endian unless a table says otherwise. All checksums are
CRC32C.

## The trees

A volume has four B-trees, and an object volume with snapshots a fifth. Their roots
are in the superblock or the manifest.

| Tree | Key | Value | Entries |
|---|---|---|---|
| Inode | inode number (8 bytes) | inode record (128 bytes) | one per file, directory or symlink |
| Directory | inode of the directory (8), slot (8), part (1) | [a part of the entry](#the-directory-record) (55) | one per name of up to 45 bytes, up to five for longer ones |
| Extent | inode number (8), number of its first 4 KiB block in the file (5) | [place and checksums](#extents) (23) | one for 1 to 4 stored blocks |
| Snapshot | snapshot number (8) | [snapshot record](#snapshots) (124 bytes) | one per snapshot; in an object volume also one or more [companions](#companion-records) |
| [Dead lists](#dead-lists) | snapshot number (8), generation (8), first block (8) | end, the block after the last one (8) | one per run of blocks that a commit let go of; only in an object volume that has or had a snapshot |

### A tree node

A node is one block. Entries are kept in inner nodes as well as in leaves.

| Bytes | Content |
|---|---|
| 0–1 | tag `0xB72E` |
| 2 | bit 0: this is a leaf |
| 4–7 | reference count when written; not used when read |
| 8–11 | generation of the block: raised each time an image uses the block again, always 1 in an object volume |
| 12–15 | number of keys |
| 16–23 | checksum of the whole block, computed with these bytes as zero |
| 32– | leaf: key, value, key, value, … Inner node: child, key, value, child, key, value, …, child |

A child is a block number (8 bytes) and the generation expected there (4). A wrong
generation or checksum is reported as corruption.

| Tree | Keys in a full node |
|---|---|
| Inode | 25 |
| Directory | 45 |
| Extent | 83 |
| Snapshot | 27 |

### Extents

An extent has 1 to 4 blocks that follow each other in the file and on the disk:

| Bytes | Content |
|---|---|
| 0–6 | bits 0–53: the first block; bits 54 and 55: the number of blocks less one |
| 7, 11, 15, 19 | checksum of each block (4 each). Those of blocks that it does not have are 0 |

- It never crosses a multiple of 4 blocks in the file. So whoever looks for a block
  finds its extent at most three blocks before it.
- In an object volume all its blocks are in one segment.
- The extents of a file do not overlap, and none goes beyond its size.

A write to some committed blocks of an extent, or a truncate into it, takes it apart. The
other blocks are neither read nor moved. [Which extents a write makes](#what-a-write-and-a-commit-store)
is not part of the format. `churnfs-fsck` checks these rules.

### The directory record

Part 0 has the inode number (8), the type as in the inode (1), the length of the name
(1) and its first 45 bytes. Parts 1 to 4 have 55 bytes more each. The rest of the last
one is zero. There are as many parts as the name needs.

| Name | Records |
|---|---|
| 1–45 bytes | 1 |
| 46–100 | 2 |
| 101–155 | 3 |
| 156–210 | 4 |
| 211–255 | 5 |

- **Slot** = hash × 256 + number. The hash has 55 bits: SipHash-2-4 of the inode
  number of the directory (8) and the name, with the secret key of the volume, without
  its lowest 9 bits; 0 becomes 1, and the highest value the one below it. So a slot is
  at least 256 and below 2⁶³ − 1.
- **Number**, 0 to 255: names of one directory with the same hash have different ones.
  A new name gets the lowest that is free, and keeps it until it is removed or renamed.
  If all 256 are in use, the name is refused with "no space".
- **The key** has 16 random bytes. It is made with the volume or image and never
  changes: no name would be found with another one.

What follows from this for lookups and listings is in
[architecture.md](architecture.md#names-in-a-directory). `.` and `..` are not stored: the
parent of a directory is in its inode.

### The inode record

| Bytes | Field | Notes |
|---|---|---|
| 0 | mode (4) | permission bits only |
| 4, 8 | uid, gid (4 each) | |
| 12 | link count (4) | |
| 16 | size in bytes (8) | |
| 24, 32, 40 | atime, mtime, ctime (8 each) | seconds. Reading a file does not move atime |
| 48 | generation (8) | part of the NFS filehandle, to detect a stale one |
| 56 | type (1) | 1 file, 2 directory, 3 symlink |
| 64 | parent (8) | the directory of the last create or rename, also for a file with several names |
| 72 | change value (8) | the NFS change attribute; a new, higher one with every change |
| 80 | flags (4) | see below |
| 57–63, 84–127 | zeros | free for later fields |

**Flags.** No flag is in use. Bit 0 (*frozen*) is reserved for dividing a volume
with a branch. A build that is about to change an inode with a flag it does not
know refuses, and from then on treats the volume as read-only.

**Change value.** Every change takes the next number of one counter per volume.
An object volume stores the counter in the manifest; a new owner continues far
above it (2³⁰ higher, or at the clock in nanoseconds if that is more), because the
last owner may have handed out numbers it never committed. An image stores no counter and starts at
the clock each time it is opened.

Inode 1 is the root directory. Inode numbers count up and are never used again.

### Special cases

| Case | How it is stored |
|---|---|
| Small file | Like any other: one byte of content takes a whole 4 KiB block. Nothing is kept inside the inode |
| Empty file | An inode and a directory entry, no extent |
| Hole | No extent entry. It reads as zeros. Making a file longer with truncate only changes the size |
| Truncate to a shorter size | The extents behind the end go; the rest of the last block is filled with zeros in a new copy |
| Symlink | An inode of type 3 whose file content is the target |
| Hard links | Several directory entries with the same inode number, and the link count |
| Extended attributes | One hidden file `.xattrs` in the root directory holds those of **all** files of the volume, and is rewritten whole at each change. Those of a deleted file stay in it until then, and are skipped when it is read. Entry: inode number (8), name length (4), name, value length (4), value. Set with `churnfs-xattr`; it does not appear in listings |

### Checksums

| What | Where its checksum is | Checked |
|---|---|---|
| File data | extent entry, per block | on each read (0 means "none") |
| Tree node | inside the node | when it is loaded |
| Superblock, manifest | inside | when it is read |
| Bitmap (image) | separate checksum blocks | when the image is opened |
| Segment, also in a pack | trailer of the segment | when the object is read |
| Index of a pack | inside | when the compaction, or the search for abandoned packs, reads it |

### Snapshots

A snapshot is an entry with the block numbers, generations and sizes of
the inode, directory and extent root at that moment, and a name. It copies no
data and no nodes.

| Bytes | Field |
|---|---|
| 0, 8, 16 | root block of the inode, directory and extent tree (8 each) |
| 24, 28, 32 | generation of these three blocks (4 each) |
| 36, 44, 52 | entries in the first two trees, and data blocks in the third (8 each) |
| 60–123 | name, filled up with zeros |

Blocks a snapshot needs are kept when the live files let go of them. In an
**image file** it is not stored which blocks those are: it is worked out in memory
by walking the extent trees of the snapshots, so creating one takes longer the more
blocks the volume holds. In an **object volume** the companion records have a
boundary that [decides it](architecture.md#snapshots-of-an-object-volume), and
[dead lists](#dead-lists) have the blocks that only snapshots keep. Schedules and `.snapshots` are described in
[snapshot-schedules.md](snapshot-schedules.md).

#### Companion records

Only in object volumes: 124 bytes each, in the snapshot tree, behind the records of
all snapshots. The key has bit 63 set; then come the snapshot number (39 bits) and
the part (24 bits). Part 0, all little-endian:

| Bytes | Field |
|---|---|
| 0 | version (2), now 2 |
| 2 | flags (2). Bit 0: the snapshot is being removed. It is not listed any more, and the dead lists have a row of work for it |
| 4 | number of parts that follow (4) |
| 8 | boundary (8): all blocks of the snapshot have lower numbers, and all given out later have not. The first number of a segment |
| 16, 24, 32 | nodes of its inode, directory and extent tree (8 each) |
| 40 | data blocks (8) |
| 48, 56, 64 | next inode number, change counter, latest time stamp (8 each), as in the manifest |
| 72 | change value of the directory with its forks below `.branches` (8): the change counter when the snapshot was made, and then that of each change of its [forks](#fork-entries) |
| 80 | ID of the call that made it (16), chosen by the caller, so that a repeated call finds the snapshot. Zeros: none |
| 96 | when it was made (8), in seconds since 1970. 0: not said |
| 104 | when it expires (8), in seconds since 1970. 0: never. Nothing acts on it yet ([V4.12](plan-items.md#v412-checkpoints-forks-and-volumes-that-expire-m)) |
| 112 | number of its [forks](#fork-entries) (4), used or not. Not 0: it cannot be deleted |
| 116 | user ID of the caller (4), only if made with `mkdir` |
| 120 | who made it (1): 0 not said, 1 the schedule, 2 a call on the admin port, 3 `mkdir` (V3.7) |
| 121–123 | number of free slots in the middle of its fork entries (3) |

Each further part has the quota usage of 10 users, sorted by uid: uid (4) and
blocks (8), then 4 zero bytes. Users without blocks are left out. Places that are
not used have the uid 2³²−1 and 0 blocks. So a snapshot takes two records, and one
more for every 10 users.

A record with another version, an unknown flag or an unknown maker is refused when it is
first read: opening the volume reads none. There is no conversion from version 1, which
had zeros from byte 72 on. A snapshot without part 0 is damage.

#### Fork entries

A fork begins as a name in the snapshot tree of its parent
([why](volume-scale-design.md#recording-a-fork)). Only in object volumes: 124 bytes each,
between the records of the snapshots and the companion records. The key is
2⁶² + snapshot × 2²³ + slot. All little-endian:

| Bytes | Field |
|---|---|
| 0 | version (1), now 1 |
| 1 | flags (2). Bit 0: a free slot. Bits 1 and 2: who made it, as in byte 120 of a companion record, but not the schedule. Bits 3 and 4: level, 0 not said, 1 `local`, 2 `s3`. Bit 5: the expiry is a time without use |
| 3 | length of the name (1) |
| 4–67 | name, filled up with zeros |
| 68 | uuid of its volume (16), not 0 |
| 84 | hash of the call that made it (8), so that a repeated call finds it. 0: none |
| 92 | when it was made (5), in seconds since 1970 |
| 97 | user ID of the caller (4), only if made with `mkdir` |
| 101 | size in MiB (4). 0: that of the parent |
| 105 | expiry in minutes (4): since 1970, or with flag bit 5 without use. 0: never |
| 109, 113, 117 | [allowance](volume-scale-design.md#limits-for-a-whole-tree): MiB, names, and the number of the last "less" (4 each) |
| 121–123 | zeros |

Nothing acts on the level and the allowance ([5.20](plan-items.md#520-settings-per-volume-snapshot-policy-durability-expiry-f-m)) or the
expiry ([V4.12](plan-items.md#v412-checkpoints-forks-and-volumes-that-expire-m)) yet, and a fork with one of them cannot be used.

The slot is the lowest 23 bits of the 55-bit hash of [the directory record](#the-directory-record),
with 2⁶³ + snapshot in the place of the directory. If the slot is in use, the next one is taken, and after the last one comes the
first. A name that goes out of the middle of such a row leaves a free slot: version 1, flag bit 0,
and zeros. A record with another version, flag, maker or level is refused as a later format, and
anything else that does not fit as damage.

#### Dead lists

Only in object volumes: tree 5, made together with the first snapshot and kept after
the last one. All numbers in a row are little-endian; rows are ordered by snapshot,
then generation, then block. There are two kinds:

| Snapshot number in the key | Meaning |
|---|---|
| below 2⁶² | The blocks from the first one up to the end left the live files and trees in the commit with this generation, and this snapshot is the newest that has them. All of them lie below its boundary, and no block is in two rows |
| bit 63 set | Work that is not finished. Bits 56 to 62 are its kind, and the other bits are 0. Kind 1: the snapshot whose number is in the place of the generation is being removed; first block and end are 0 |

Kind 2 is reserved for the way back to a snapshot (V3.6): release what was given out
from the block in the place of the generation on, up to the end. A build refuses to
write to a volume with a kind it does not know, but reads it. The numbers from 2⁶² to
2⁶³ are not used. What the lists are for, and why no block is missing in them, is in
[architecture.md](architecture.md#deleting-a-snapshot).

The generation stands before the block so that a commit adds its rows side by side.
Blocks are let go of in any order: sorted by block, each would change another node.

### Quota

Usage is counted per user ID in blocks: the file size rounded up to 4 KiB, plus
one for the inode. Holes count, because the size does. The usage table is stored
(image: beside the superblock; object volume: in the manifest). The **limits**
are not stored: they are given to the server at start with `--quota`.

## The image file

An image is one file of N blocks. The start is fixed, the rest is for tree nodes
and file data, mixed.

B = number of bitmap blocks = N / 32,768, rounded up (one bit per block, so one
bitmap block covers 128 MiB). C = number of checksum blocks = (8 + 4 × B) /
4096, rounded up.

| First block | Blocks | Content | 1 GiB image |
|---|---|---|---|
| 0 | 1 | superblock, slot 0 | 0 |
| 1 | 1 | superblock, slot 1 | 1 |
| 2 | 1 | lease | 2 |
| 3 | B | bitmap of slot 0 | 3–10 |
| 3 + B | B | bitmap of slot 1 | 11–18 |
| 3 + 2B | C | bitmap checksums of slot 0 | 19 |
| 3 + 2B + C | C | bitmap checksums of slot 1 | 20 |
| 3 + 2B + 2C | the rest | tree nodes and file data | from 21 |

In a new image the first four blocks of the rest are the empty trees, with the
root directory.

An image is a regular file. Raw block devices are not supported: `churnfs-mkfs`
refuses a path that exists.

### Files beside an image

None of them holds file data.

| File | Written by | What it is for |
|---|---|---|
| `<image>.lock` | every program that opens the image for writing | Empty. The lock on it keeps a second process on the same machine from writing the image |
| `<image>.repl`, or the file given with `--state` | `churnfs-replicate send` and `drive` | What the replica has: block (8) and generation (4) of the four tree roots, generation of the commit (8), uuid (16), all big-endian. The next `send` sends only what changed since. Without it everything is sent |
| `<image>.repl.status`, or the `--state` file with the ending `.status` | `churnfs-replicate drive`, after each try | JSON: last success, how far the replica is behind, last error. `churnfs-replicate status` prints it |
| the file given with `--state-wal` | `churnfs-server` on an image file | Log of the opens and locks of NFS clients, so that a restarted server still knows them. A header of 24 bytes with the tag `CWAL`, the version (1 byte, 7 today), and the server ID and boot generation of the process that began the file (not used again). Then for each change: number (8), length (4), record, and CRC32C of these three (4). All big-endian. Records name a file by volume (16), snapshot (4, 0 for a live file) and number (8), and that of an OPEN has its answer, for a repeated request. That of a released lock owner, type 8, is the client ID (8), the length of the owner's name (4) and the name. Another version is refused and the file left alone. Not written without the option |

### Superblock slots

Commits write the two slots in turn. When the image is opened, the valid slot
with the higher generation counts. If its bitmap is damaged, or if a damaged tree
node is noticed while opening, the older slot is used. Opening does not read all
tree nodes; without a snapshot it normally reads none. Damage that is found later is
reported as an error, and the older slot is not tried.

| Bytes | Field |
|---|---|
| 0 | tag `churnfs1` (8) |
| 8 | version (4) |
| 16 | generation: number of the commit (8) |
| 24 | blocks in the image (8) |
| 32 | uuid (16) |
| 48, 56 | first bitmap block, bitmap blocks per slot (8 each) |
| 64 | checksum of the 320-byte header (8) |
| 72, 96, 120, 144 | roots of the inode, directory, extent and snapshot tree: block (8), generation (4), padding (4), entries (8; of the extent tree the data blocks) |
| 168, 176 | next inode number, next snapshot number (8 each) |
| 192 | [key for the hash of names](#the-directory-record) (16) |
| 184–191, 208–255 | left over from older layouts (a lease, delta bitmaps). Written, but they decide nothing today |
| 256, 264, 272 | feature bits: compatible, read-only compatible, incompatible (8 each) |
| 280–311 | number of nodes in each tree (8 each) |
| 312 | free blocks (8) |
| 1024 | quota usage: tag `QUOTA`, number of users, then uid (4) and blocks (8) each, checksum. With more than 200 users it says "count again" instead |

An unknown *incompatible* bit: the image is not opened. An unknown *read-only
compatible* bit: it is opened read-only. Of the compatible bits five are in use:
node counts, quota usage, free blocks, bitmap by page, and bit 4, "a server gives out
file handles". The last one is set while a server runs, and after one that did not
stop cleanly. Then files and snapshots may have had higher numbers than the
superblock says, and [the next one skips them](architecture.md#who-owns-a-volume).

### Bitmaps and freed blocks

Slot 0 and slot 1 each have a full bitmap; a set bit means the block is in use.
Freed blocks may be used again only two commits later, so that the older slot
stays usable. Until then their numbers wait in a list. The list is stored in the
unused end of the last bitmap block, as far as there is room; blocks that do not
fit are marked free in the bitmap on disk, but not in memory, also when a part of
the bitmap is read again. Checksum blocks start with the tag `cowbmcrc`, then one checksum (4 bytes) per bitmap block. If the
tag or a checksum is wrong, the image is opened from the other slot.

### Lease

Block 2 names the server that may write: tag `COWLEASE` (8), holder (32),
end in seconds since 1970 (8), epoch (8), checksum (4). Unlike the slots, it has
no second copy: it is overwritten in place. A commit reads it again and refuses
if the epoch has changed.

## The object volume

An object volume is a set of objects below one key prefix, which has the uuid of the
volume: 32 lowercase hex digits. The uuid is random, never changes and is in every
filehandle, so a filehandle leads to the objects of its volume. No key and no manifest
of a volume has its name. `<root>` is optional, as in `s3://bucket/<root>/<volume>`,
where `<volume>` is a [name](#names) or the uuid. Numbers in keys have a fixed length,
so that a listing is in order:

| In | Digits | Example |
|---|---|---|
| `manifest/`, `state/`, `ns/`, `ctl/` | `<gen>`: 20, decimal | `manifest/00000000000000000009` |
| `seg/` | `<epoch>`: 8, `<segment>`: 16, both hexadecimal | `seg/00000002/0000000000000003` |
| `page/`, `pack/`, `cpack/` | `<epoch>`: 8, `<gen>`: 16, `<n>`: 8, all hexadecimal | `page/00000002/0000000000000009-00000000` |

`<n>` counts the pages or the packs that were made since the volume was opened. In
`cpack/` it starts at `80000000`.

### Keys of a volume

| Key below `<root>/vol/<uuid>/` | Content | Written by | Written | Deleted |
|---|---|---|---|---|
| `manifest/<gen>` | one commit | `churnfs-mkfs` (the first), then the owner; a new owner starts with one of its own | once | by the owner, lowest first, once it is old and no reader pin needs it |
| `seg/<epoch>/<segment>` | up to 512 blocks | the owner | once | by the owner, some time after its last block in use went or its blocks were moved to a pack, and when no reader pin needs it |
| `pack/<epoch>/<gen>-<n>` | [segments](#segments) of one commit that are not full, that of generation `<gen>` | the owner | once | by the owner, by the same rule once none of its segments is found there any more |
| `cpack/<epoch>/<gen>-<n>` | a pack that the compaction made by the table of generation `<gen>`. A later commit takes it | the owner | once | by the owner, by the same rule |
| `page/<epoch>/<gen>-<n>` | one page of the [segment table](#the-segment-table), for the manifest of generation `<gen>` | the owner | once | by the owner, by the same rule once a newer page took its place |
| `pins/<node>` | text: the generation a read-only server uses, and until when | read-only servers | again and again | by the server when it stops. One left by a crash runs out and is then ignored |
| `state/<gen>` | opens and locks of NFS clients, for a planned move. Binary, big-endian: tag `CWST`, version (1 byte, 7 today), flags (1; bit 0: the grace period was not over, no other bit may be set), number of generations of IDs (1) and 8 bytes for each, number of records (4), then length (4) and content of each record. Another version, or a file of another volume in it: the new owner runs a grace period, and clients reclaim. [What it is for](architecture.md#when-a-volume-changes-its-owner) | the old owner | for each move. Another try has another generation, so a key of its own | by the new owner after it has read them, and by the old one if the move is given up. One stays if that fails |
| `forks/<key>-<uuid>` | `used` or `dropped`: whether a [fork](#fork-entries) of this volume, by the key of its entry (16 hex digits) and the uuid of its volume, [comes into being](volume-scale-design.md#first-use-of-a-fork) | the first who uses the fork, on any node | once | by nobody yet ([V4.6](plan-items.md#v46-branches-removing-forks-snapshots-and-volumes-f-m)) |

How long the owner waits, and how much it keeps, is in
[garbage-collection.md](garbage-collection.md#7-object-volumes).

Each time the volume is opened for writing, `<epoch>` goes up by one, also after
a restart of the same node. So two owners never write the same key.

Random uuids spread the volumes evenly over the key prefixes of the bucket, from the
first digit on: with a million volumes, about 3,900 have the same first two digits.

### Names

A volume of a cluster has its name in the [junction table](#the-junction-table). One
that belongs to no cluster has it in an object `<root>/names/<name>`, with one of these
lines:

```text
cowname1 <uuid>
cowname1 free was=<uuid>
```

`churnfs-mkfs` writes it with a conditional create, after the volume. The second line
is that of a name which was given back; `was` is the volume that had it. The object is
never deleted, so that a create which arrives late finds one and fails; a free name is
taken with `If-Match`. Further fields `key=value` are skipped. Anything else that a
program does not understand is an error, and not a free name. Nobody reads a name
except when a program starts.

### Keys of the cluster

| Key below `<root>/cluster/` | Content | Written by | Written | Deleted |
|---|---|---|---|---|
| `ns/<gen>` | text: [all junctions](#the-junction-table) | `churnfs-mkfs --cluster` | once | by the controller, once it is old ([rule](architecture.md#the-shared-logs)) |
| `ctl/<gen>` | text: the controller, one line `a <uuid> <node>` per assignment, and one line `m <uuid>` per volume that an operator [moves away](architecture.md#placement-and-failover) from its owner, until it has arrived | the controller, or a node that takes over that role; the node that gets `POST /move` | once | the same |
| `session/<node>/<session>` | text: the [session](#sessions-and-claims) of one process | that process, every [few seconds](architecture.md#timing); at the end perhaps another one | overwritten, if unchanged since the last look | by the controller, an hour after the session has ended, but 30 days after it if the session has the word `synced`, is the one that the claim of its node names, and did not stop cleanly: a node that comes back needs the word to judge its log. A server without a cluster has none: each start leaves one object, which can be deleted by hand an hour after that server has ended |
| `nodes/<node>` | text: the [claim](#sessions-and-claims), which session has the node ID | each process, when it starts | overwritten, if unchanged since the last look | never |
| `members` | text: live nodes with session and load | the controller | overwritten when it changes | never |
| `check/<secs>-<random>` | text: the random number and the number of the step. The name has the Unix time of the start and a random number, both 16 digits, hexadecimal. For the [check of the store](architecture.md#the-check-of-the-store) | each process that is going to write, when it starts | three times within the check | by that process at once. One left by a crash: by the next process that starts more than a day later |

#### The junction table

```text
cowns2 <gen> next=<number>
j <name> <uuid> n=<number>
```

Sorted by name. The number of a junction is its cookie in a listing of the root, so
it never changes and is not used again: `next`, 3 or more, is the one for the next
new junction. A listing is in the order of the numbers, which is the order in which
the junctions were made. A table without `next` never had a junction. A name never
has the form of a uuid. Programs refuse a table `cowns1`, which earlier versions wrote:
its volumes have to be made anew.

In the table, in the entries of `ctl` and in a session, further fields
`key=value` at the end of a line are skipped, so a later version can add some.
They are lost when a program that does not know them writes the next entry. Only who
breaks a session keeps its fields.

#### Sessions and claims

```text
cowses1 <node> <session> <counter> live|stopped|broken vols=<uuid>,... by=<node>:<session>
        run=<number> beat=<number> lock=<boot>:<device>:<inode>
        synced=<log>:<segment>:<position>:<checksum> unclean
conode1 <node> <session>
```

The first one is a session, in one line, the second a claim. A session number has 16 hex digits
and is never 0, which stands for tools in a manifest. What the states mean is in
[architecture.md](architecture.md#who-a-node-is). The counter goes up with every
beat, so no two versions of a session are equal. Nobody may write a session again
once it is `stopped` or `broken`. `vols` is only for the controller, which places
volumes by it. `by` is there if the session is broken, and says who did it.

The other words are about the [local log](#the-local-log) of the node. Each is left out
if there is nothing to say. Every server writes `run` and `beat`. Only one with a log writes
`lock` and a `synced` of its own. Whoever breaks a session keeps all but `beat`. What they
are for is in [local-log-design.md](local-log-design.md#4-who-may-replay).

| Word | Content |
|---|---|
| `run` | a random number for each process, not 0: 16 hex digits |
| `beat` | a random number for each beat: 16 hex digits |
| `lock` | boot ID of the machine (1 to 64 letters, digits and `-`), then device and inode of the lock file, both decimal |
| `synced` | the last synced frame of the log: log ID (32 hex digits, not 0), number of the segment and position of its end (decimal), and its CRC32C (8 hex digits) |
| `unclean` | `stopped` does not say that everything is in the bucket |

A word about the log that cannot be read counts as absent.

A reader that does not know the word for the state, or cannot read the object, must
not take the session for ended. A missing object does mean that it has ended: the
process creates it before anything names its session.

Earlier versions wrote a line `cowhb1 …` to `nodes/<node>` every few seconds and had
no sessions. Stop all processes of such a version before the first one of this
version starts; nothing checks that. A new process treats such an object as one that
it cannot read: it waits 15 s and replaces it. A volume whose manifest names a
process of the earlier version is free at once.

### Segments

Block numbers count up and are never used again. Block n is in segment n / 512,
at position n % 512. One segment object looks like this:

```text
┌─────────┬─────────┬─────┬───────────┬──────────────────────────────────────┐
│ block 0 │ block 1 │ ... │ block k-1 │ trailer, 32 bytes:                   │
│ 4 KiB   │ 4 KiB   │     │ 4 KiB     │ cowseg01, segment number (8),        │
│         │         │     │           │ epoch (8), checksum (4), k (4)       │
└─────────┴─────────┴─────┴───────────┴──────────────────────────────────────┘
```

A full segment is 2 MiB plus the trailer. Two segments are open at a time, one for tree
nodes and one for file data ([why](architecture.md#storage-backends)). Each takes the next
segment number when it gets its first block. The first 8 data blocks go beside the tree
nodes, so a small commit has one segment. Where a block goes is up to the writer: nothing
stored says what a segment is for, and no reader may rely on it. A commit closes both
segments, even if they hold only a few blocks, and so does a snapshot. The numbers that
are left in them are never used. The object ends at the last block written, so a small
commit makes a small object. The number of blocks per segment is stored in the manifest.

**Pack.** If a commit has two or more segments that are not full, they share an object,
`pack/…`, as far as they have no more blocks together than one full segment: the segment
objects as above, trailers included, one after the other, and then an
[index](#index-of-a-pack). If there is more, the commit makes several objects. So
separate segments cost no extra object. The segment table has the key, the position and
the length of each segment in a pack, so a read asks for the bytes of its segment only. A
segment that shares with nobody keeps its own object.

**Pack of the compaction.** The owner puts the blocks that are still in use, from sparse
and from small objects, into `cpack/…` objects of up to 8 MiB
([when](garbage-collection.md#compaction)). The blocks keep their numbers, and the segment
table says where each segment is found now. Each segment in such a pack holds the blocks,
a bitmap of which positions they have, and a 40-byte trailer: tag `cowsps01`, segment number
(8), epoch (8), checksum (4), number of blocks (4), length of the bitmap (4),
number of positions that the bitmap covers (4). The pack ends with an index too.

#### Index of a pack

At the end of both kinds of packs, little-endian:

| Bytes | Content |
|---|---|
| 12 for each segment, in the order of their positions | segment number (8), length of its object (4). The position is the sum of the lengths before it |
| 32 | tag `cowpidx1`, epoch (8), sum of all lengths (8), number of segments (4), CRC32C of the index up to here (4) |

A pack has at most 2,048 segments, so its last 32 KiB always have the whole index. Only
the [compaction](garbage-collection.md#compaction) and the search for abandoned packs use
it, to learn what is in a pack. Reads go by the segment table. If the two differ, the
table is right, and the compaction takes only what both say.

### The manifest

A manifest describes the volume completely, with the pages of the segment table
that it names, so only the newest is needed to open it. It starts with 32 bytes: tag `cowmfst1`, version (4), zero (4), length of the
body (8), checksum of the body (8). The body is a list of sections, each with a
number (2), a length (4) and its content.

| No. | Section | Content | If a build does not know it |
|---|---|---|---|
| 1 | core | generation, epoch, uuid, next inode, snapshot and block number, blocks per segment, latest time stamp, change counter, size of the volume, blocks in use | does not open |
| 2 | owner | node, session of the process | does not open |
| 3 | roots | the four trees: block, generation, entries (of the extent tree the data blocks), nodes (without those that only snapshots have) | does not open |
| 9 | quota | usage per user | read-only |
| 10 | successor | the next owner in a planned move | read-only |
| 14 | housekeeping | earlier epochs that may have left uploads behind | read-only |
| 15 | more roots | trees beyond the first four: version of the section (2) = 1, count (4), then for each, ascending by number, the number of the tree (2) and its root as in section 3: block (8), generation (4), entries (8), nodes (8) | read-only |
| 16 | segment table | its root pages, and the changes that are in no page yet | does not open |
| 17 | freed blocks | version of the section (2) = 1, then two lists of ranges: freed by this commit, and by earlier ones. Each list: the number of ranges, then for each the gap to the end of the range before (of the first, its start) and its length | read-only |
| 18 | snapshots | what an open must know of them: version of the section (2) = 1, number of the newest one that is not being deleted (8), its boundary (8), 1 if the tree of the [dead lists](#dead-lists) has rows of work, else 0 (1). Number and boundary are 0 if there is none | read-only |
| 19 | log | the log that may hold newer changes than this manifest: version of the section (2) = 1, log ID (16, not 0), epoch whose records count (8), number of the last change that the manifest has (8), change counter of its commit (8), when that was staged, in seconds (8) | read-only |
| 20 | loss | a takeover that may have lost confirmed changes: version of the section (2) = 1, 1 until a grace period has ended, else 0 (1), when it was (8), before when everything is kept (8), log ID, 0 if it is not known (16), epoch (8), number of the last change that was kept (8), the node that had confirmed them | read-only |
| 21 | names | [key for the hash of names](#the-directory-record) (16) | does not open |
| 22 | lineage | the volumes that a branch [reads from](#the-lineage-of-a-branch) | does not open |
| 23 | forks | version of the section (2) = 1, number of [fork entries](#fork-entries) of all snapshots (8) | read-only |

Only a server at the level `local` sets a mark (section 19), and only in a volume that was
changed in the last minute or so. Section 20 is written when a volume with a mark is taken
over.

Two bits in the number say what a build does with a section it does not know:
refuse to open, or open read-only. Without either bit it skips the section.
Sections 9, 10, 15, 19, 20 and 23 are left out while they have nothing to say, and only a
branch has section 22. Numbers 4, 5, 6, 8 and 11
to 13 were lists per segment of earlier builds, and 7 had the freed blocks one by
one. They are not used again. A manifest with one of them, or without section 16, is
refused: there is no conversion. So is one without section 18 or without section 21, which
test builds from before them made. The version is 5. Version 4 had one block in each
extent, version 3 had packs without an index, version 2 had the
name of the volume in section 2, and version 1 had neither packs nor
[companion records](#companion-records) of snapshots. All four are refused.

The numbers in section 17 have 7 bits per byte, the lowest first, and the highest bit
of a byte says that more follow. The ranges of a list are ascending and neither
overlap nor touch, a number has its shortest form, and no block is in both lists:
anything else is refused as damage.

Trees 1 to 4 are the inodes, directories, extents and snapshots, and always in
section 3. Number 5 are the [dead lists](#dead-lists); a volume that never had a
snapshot has no section 15. A volume with a tree that a build does not know, or with
another version of this section, opens read-only. So does one that has snapshots and
no dead lists: a test build from before them made it.

#### The lineage of a branch

A branch starts with the three roots of a snapshot, as [it was recorded](#companion-records),
and goes on with the block numbers at the boundary of it. What has a lower number is
*inherited*: it is in a segment of another volume, and the segment table of the branch does not
have it. Section 22 says in which:

| Field | Bytes | Content |
|---|---|---|
| version | 2 | 1 |
| inherited | 8 | blocks in use, nodes and data, that are in no segment of the own table. In manifest 1 those of the snapshot, and it never rises |
| entry | 8 | key of its [entry](#fork-entries) in the last of the volumes below |
| count | 4 | number of volumes, at most 16 |
| for each, oldest first, the parent last | 24 | its uuid (16), and the segment that is the first one of the next volume in the list (8). It has the segments from the end of the one before up to there |

So the volume of a segment is found without reading the others. The last end is the first
own segment in section 16. Two ends are the same if the volume between them had no
segment of its own yet when it was branched.

Section 22 is there from manifest 1 on, or never, and its volumes do not change. A
branch that has copied all that it inherits ([V4.9](plan-items.md#v49-detach-a-branch-m)) keeps the section,
with no volumes, entry 0 and 0 blocks. The table may have a segment below the first own one: that
is such a copy, and it wins over the other volume. This build opens a volume with half of
the copies read-only.

Manifest 1 of a branch names a tree of snapshots with 0 nodes, and no other tree and no other
volume may have that. It means an empty tree, which the first commit stores.

While manifest 1 is the newest one, the entry decides whether the branch exists: its first use may
have ended before it knew that the name was still there. Without the entry, or with another uuid in
it, there is no such volume.

### The segment table

The table says of each segment where it is stored, how many blocks its object
holds, and which of them are in use. It also lists what may be deleted. It is
three trees of pages, and each page is an object that is never changed:

| Tree | One entry for each | Entries per page |
|---|---|---|
| segments | segment with a block in use, and dead segment that is not deleted yet | 64 |
| packs | [object with several segments](#segments): how many of them are not dead, and their bytes; since when it is dead | 64 |
| retired | object that another one replaced: a page of this table, the object of a segment that was moved, or a pack that no commit took; since which generation and when | 256 |

An index page above them names up to 64 pages and says of each how much is in use
or dead below it, how many objects are small, and how much the sparsest one uses, so that
a search reads only pages that have what it looks for.
Two levels of index pages are enough for 512 GiB, three for 32 TiB.

A page has its tag `cowtbl01`, its place in the tree, its entries and a checksum. The
page above, or the manifest, has the length and the checksum too. A page that
is missing or does not match is an error that names the key. It is never read as
zeros.

A segment of its own can be in the table without an object: if all its blocks were freed
in the commit that gave them out, nobody wrote them. All blocks that the table then says
are in use wait in section 17 of the manifest for their release. Any other
segment without an object is damage. So is a segment below the first own one of a branch that
no table has.

A commit does not write a page for each change. Section 16 has up to about 4,096
changes that wait (32,768 while a deletion frees a lot), and a commit moves them
to pages when there are more, or when the last time is 30 seconds ago
(`--gc-delay-secs` [changes this too](garbage-collection.md#7-object-volumes)). The exact
encoding, the rules and measured sizes are in the module text of
[segtable.rs](../crates/churnfs-object/src/segtable.rs).

## What a write and a commit store

A write request changes blocks in memory first:

1. Look up the extents of the 4 KiB blocks that it touches. If only a part of a block
   changes, read the old block.
2. A block that was written since the last commit is changed again, unless a snapshot has
   it. All others get a **new** place, up to 4 at once: those that follow each other
   between two multiples of 4 blocks in the file take as many block numbers in a row, or
   fewer at the end of a segment or if an image has no more in a row.
3. Enter them in the extent tree as one [extent](#extents). Old extents lose the blocks that
   were replaced, and those numbers go on the list of freed blocks. If the new numbers
   follow those of the extent just before in the file, and the rules allow it, that one gets
   longer instead. So small writes in order make long extents too, but in an object volume
   only within one commit, since each commit begins new segments.

Then the inode gets its new size, times and change value. The tree nodes on the
way from each changed entry up to the root are copied too. They stay in memory
until the commit. Data blocks go to the image file at once, or into an open
segment in memory.

### Commit of an image

| Step | Written | Where |
|---|---|---|
| 1 | changed tree nodes | new blocks |
| 2 | the whole bitmap, and its checksums | area of the slot not in use |
| 3 | *fsync* | |
| 4 | superblock with the next generation, and the quota usage | the slot not in use |
| 5 | *fsync*: **now the commit is durable** | |

Example, in a new image of 1 GiB: create a file and write one byte. The file has
one block of data.

| When | Blocks changed |
|---|---|
| write | 27: the data |
| commit | 25, 26, 28: root of the inode, directory and extent tree; 11: first bitmap block of slot 1; 20: its checksums; 1: superblock slot 1 |

All 8 bitmap blocks of the slot are written, but only one has new content. The
next commit writes slot 0 with blocks 3 and 19. A crash before step 5 leaves the
other slot as it was.

### Commit of an object volume

| Step | Written | Requests |
|---|---|---|
| 1 | changed tree nodes, into their open segment in memory. Then both segments are closed | none |
| 2 | the closed segments, up to 16 objects at a time | one create per full segment, and one per pack of the others |
| 3 | new pages of the segment table, if changes are moved to pages | one create per page, mostly none |
| 4 | `manifest/<gen + 1>`, only if it does not exist: **now the commit is durable** | one create |
| 5 | later, in the background: delete what the segment table has as dead or retired, once it is old enough | one delete for up to 1,000 objects |

If step 4 finds the manifest already there, another node has taken the volume
over, and this one stops serving it. A crash between 2 and 4 leaves segments and
pages that no manifest names; the next owner looks for them and deletes them.

Example, in a new volume (sizes measured with the store used in the tests):

| Action | Segment object | Manifest object |
|---|---|---|
| `churnfs-mkfs` | 4 blocks (the four trees), 16,416 bytes | generation 1, 391 bytes |
| a server opens the volume | none | generation 2 with its name, 433 bytes |
| create a file, write one byte, commit | 4 blocks (data, inode, directory, extent), 16,416 bytes | generation 3, 462 bytes |
| write that byte again, commit | 3 blocks (data, inode, extent), 12,320 bytes | generation 4, 472 bytes |

In a larger volume the trees are deeper: a changed entry then costs one block for
each level of its tree.

## The local log

Files in a directory of the node (`--log-dir`), not in the bucket. A server writes them at
the level `local`. How the log works is in
[local-log-design.md](local-log-design.md#3-one-log-per-node). All numbers are
little-endian.

| File | What it is |
|---|---|
| `id` | The log ID and the earlier ones. Replaced through `id.new` |
| `lock` | Empty. Locked while a server uses the directory, as is the directory |
| `log-<16 hex digits>` | A segment of 64 MiB, by its number. The number is never used twice |
| `spare` | A segment of zeros, for later |

**The file `id`**

| Bytes | Field |
|---|---|
| 0–7 | `CLOGIDS\0` |
| 8–9 | Version, 1 |
| 10 | 1: no record is needed any more. 0: there may be some |
| 11 | 0 |
| 12–15 | Number of IDs, 1 to 4,096 |
| 16–23, 24–27 | With byte 10 = 1: where the log ended, segment and position. Otherwise 0 |
| 28–31 | Number of IDs in the second list, 0 to 4,096 |
| 32… | The IDs, 16 bytes each, the present one first. 16 zero bytes stand for earlier ones that are not known |
| then | The second list: IDs that this log had before, the newest first. No record of theirs is needed |
| last 4 | CRC32C of everything before |

Bytes 0 to 10 and the checksum at the end stay where they are in every later version, so that
any build can tell whether another one has left records.

**A frame.** It starts at a multiple of 4 KiB and is filled up with zeros to the next one. At
most 8 MiB.

| Bytes | Field |
|---|---|
| 0–7 | `CLOGFRM\0` |
| 8–9 | Version, 1 |
| 10–11 | 0 |
| 12–15 | CRC32C of the frame without the zeros at its end, with 0 in this field |
| 16–31 | Log ID |
| 32–39, 40–43 | Where the frame is: number of the segment, position in it |
| 44–47 | Length without the zeros at the end |
| 48–55, 56–59 | Where the frame before it ended: segment and position |
| 60–63 | Number of notes |
| 64–71 | Lowest segment that was still needed |
| 72–75 | Number of groups |
| 76–79 | 0 |
| 80… | The notes, then the groups |

A note has 32 bytes: volume (16), epoch (8), `seq` (8). It says that nothing of this epoch up
to this `seq`, and nothing of an earlier epoch, is needed any more.

A group has consecutive records of one volume: volume (16 bytes), epoch (8), `seq` of the
first record (8), number of records (4), length of the rest (4). Then, for each record, its
length (4) and its bytes.

**A record** is one change of the volume. What makes one, and how it is repeated, is in
[local-log-design.md](local-log-design.md#2-what-is-logged).

| Bytes | Field |
|---|---|
| 0 | Version, 1 |
| 1 | Kind |
| 2–7 | 0 |
| 8–15 | Time, in seconds |
| 16–23, 24–31 | The first change value of the change, and the next one after it |
| 32–39 | Number of the new inode, or 0 |
| 40… | The arguments, without gaps |

| Kind | Arguments (bytes) |
|---|---|
| 1 create | directory (8), mode (4), uid (4), gid (4), attributes, name |
| 2 mkdir | directory (8), mode (4), uid (4), gid (4), name |
| 3 symlink | directory (8), uid (4), gid (4), name, then the target up to the end |
| 4 link | inode (8), directory (8), name |
| 5 unlink, 6 rmdir | directory (8), name |
| 7 rename | old directory (8), new directory (8), old name, new name |
| 8 write | inode (8), offset (8), 1 if the mode changes too or 0 (1), that mode or 0 (4), then the data up to the end |
| 9 truncate | inode (8), size (8) |
| 10 setattr | inode (8), attributes |

A name is its length (2) and its bytes. Attributes are one byte of bits and then those whose
bit is set, in this order: mode (1; 4 bytes), uid (2; 4 bytes), gid (4; 4 bytes), size (8; 8
bytes), atime (16; 8 bytes), mtime (32; 8 bytes). A build refuses a record with another version
or kind, with other bits, or with bytes left over. The limits that a change checks, such as the
largest size of a file, belong to the version.

## Backup files

`churnfs-backup` copies **images** only, not object volumes. There is no backup
of an object volume yet (items [5.13](plan-items.md#513-backup-and-verify-m) and [5.14](plan-items.md#514-restore-m)).

| Part | Content |
|---|---|
| Header | tag (8; an integer, so its letters are in reverse order in the file), version (4), uuid (16), generation (8), time (8) |
| Only in an incremental one | name (64) and roots of the snapshot it starts from; new roots; entries per tree, as in the superblock; next inode and snapshot number |
| Blocks | their number (8), then for each: block number (8), checksum (4), 4096 bytes |
| Only in an incremental one | number of freed blocks (8), and the block numbers |

A full backup holds every block in use, also superblocks and bitmaps, so the
restored image has the same block numbers.

## Limits

| What | Limit | Note |
|---|---|---|
| File size | 1 PiB (2⁵⁰ bytes) | NFS clients get `NFS4ERR_FBIG` above it |
| File, directory or symlink name | 1 to 255 bytes | no `/` and no zero byte; over NFS also valid UTF-8 |
| Snapshot name | 1 to 64 bytes | |
| Extended attribute | name 1 to 255 bytes, value 65,536 bytes | |
| One NFS read or write | 1 MiB | announced to the client |
| Image size | at least 1 MiB, a multiple of 4 KiB | checked by `churnfs-mkfs`, also for the logical size of a volume; its default is 1 GiB |
| Block numbers of an object volume | 2⁵⁰ | they are never used again, so this limits what is written over its whole life |
| Volume, node name | 1 to 64 of `A–Z a–z 0–9 . _ -` | not `.` or `..` |
| Data not yet committed | 256 MiB per volume | writers wait above it |

These are the limits in the code. They were not all tried out. What was measured so
far is in [benchmark.md](benchmark.md). The plan lists the sizes that are still to be
tested ([scale targets](plan.md#scale-targets)). Published limits, each marked as measured or
not, come with item [7.10](plan-items.md#710-published-limits-and-architecture-update-s).

## What will change before the freeze

The formats are frozen by item [5.19](plan-items.md#519-format-freeze-upgrade-rule-and-stored-test-volumes-s). Until then only test data may be
stored. These steps change what this document describes:

| Item | What changes |
|---|---|
| [V2.1](plan-items.md#v21-released-manifest-on-a-clean-close-f-s) | A manifest that says "released" when a volume is closed |
| [5.9](plan-items.md#59-extents-of-several-blocks-1-of-2-all-readers-accept-them-m), [5.10](plan-items.md#510-extents-of-several-blocks-2-of-2-writers-create-them-m) | Done by 5.9: one [extent](#extents) has up to 4 blocks. 5.10, which writes them, changed no format |
| [5.20](plan-items.md#520-settings-per-volume-snapshot-policy-durability-expiry-f-m) | The snapshot schedule, the level (`local` or `s3`), an expiry, limits for checkpoints and for the [tree](volume-scale-design.md#limits-for-a-whole-tree), and the allowance of the volume are stored in the manifest |
| [V4.6](plan-items.md#v46-branches-removing-forks-snapshots-and-volumes-f-m) | A manifest can say "deleted" |
| [V4.13](plan-items.md#v413-fork-by-mkdir-f-m) | The log on the node's disk has a record for the name of a fork |
| [V5.2](plan-items.md#v52-junction-as-an-inode-type-home-in-the-manifest-f-s) | A junction becomes an inode type: a directory entry that leads to another volume |

The order of these steps is in the
[plan](plan.md#lanes).

## Where each format is defined

| Format | Source |
|---|---|
| Superblock, quota usage, places of bitmaps and checksums | [core/superblock.rs](../crates/churnfs-core/src/superblock.rs) |
| Bitmap | [core/bitmap.rs](../crates/churnfs-core/src/bitmap.rs), [core/engine/commit.rs](../crates/churnfs-core/src/engine/commit.rs) |
| Lease | [core/lease.rs](../crates/churnfs-core/src/lease.rs) |
| Tree node | [core/store.rs](../crates/churnfs-core/src/store.rs) |
| Inode, extent, snapshot, keys of all trees | [core/engine/mod.rs](../crates/churnfs-core/src/engine/mod.rs) |
| Fork entry | [core/engine/forks.rs](../crates/churnfs-core/src/engine/forks.rs) |
| Object that decides about a fork | [object/branch.rs](../crates/churnfs-object/src/branch.rs) |
| Directory record, hash of names | [core/engine/dirs.rs](../crates/churnfs-core/src/engine/dirs.rs), [core/siphash.rs](../crates/churnfs-core/src/siphash.rs) |
| Extended attributes, the write path | [core/engine/files.rs](../crates/churnfs-core/src/engine/files.rs) |
| Commit of an image | [core/engine/commit.rs](../crates/churnfs-core/src/engine/commit.rs) |
| Keys in the bucket | [object/keys.rs](../crates/churnfs-object/src/keys.rs) |
| Segment, pack | [object/segment.rs](../crates/churnfs-object/src/segment.rs) |
| Manifest | [object/manifest.rs](../crates/churnfs-object/src/manifest.rs) |
| Commit of an object volume | [object/volume.rs](../crates/churnfs-object/src/volume.rs) |
| When objects are deleted | [object/gc.rs](../crates/churnfs-object/src/gc.rs), [object/caslog.rs](../crates/churnfs-object/src/caslog.rs) |
| Reader pins | [object/pins.rs](../crates/churnfs-object/src/pins.rs) |
| Sessions, claims | [object/liveness.rs](../crates/churnfs-object/src/liveness.rs) |
| Check of the store | [object/store_check.rs](../crates/churnfs-object/src/store_check.rs) |
| Junctions, assignments, table of nodes | [object/namespace.rs](../crates/churnfs-object/src/namespace.rs) |
| NFS state in a planned move | [nfs/cluster.rs](../crates/churnfs-nfs/src/cluster.rs) |
| Log of `--state-wal` | [nfs/state_wal.rs](../crates/churnfs-nfs/src/state_wal.rs) |
| State and status of a replication | [nfs/bin/churnfs-replicate.rs](../crates/churnfs-nfs/src/bin/churnfs-replicate.rs) |
| Segment table | [object/segtable.rs](../crates/churnfs-object/src/segtable.rs) |
| Local log | [object/local_log/frame.rs](../crates/churnfs-object/src/local_log/frame.rs) |
| Backup file | [nfs/bin/churnfs-backup.rs](../crates/churnfs-nfs/src/bin/churnfs-backup.rs), [nfs/backup_parse.rs](../crates/churnfs-nfs/src/backup_parse.rs) |

`core`, `object` and `nfs` stand for the crates `churnfs-core`, `churnfs-object`
and `churnfs-nfs`.
