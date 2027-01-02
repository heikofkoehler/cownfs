# Architecture

How ChurnFS works today: one server, its two storage backends, and a cluster
that serves many volumes as one global namespace. Operating instructions are in
the [README](../README.md); the reasons behind the design are in the documents
listed at the end. Update this file together with the code it describes.

## Overview

```mermaid
flowchart TD
    Clients["NFS clients<br/>Linux and macOS kernel clients"]
    NFS["churnfs-nfs<br/>RPC/XDR, NFSv4.0 COMPOUND, opens, locks, leases, referrals"]
    Engine["churnfs-core<br/>transactions, CoW B-trees, snapshots, allocator, checksums"]
    File[("File backend<br/>image file<br/>superblock commit")]
    Object[("Object backend<br/>S3-compatible bucket<br/>2 MiB segments + manifest log")]

    Clients -->|"TCP :2049"| NFS
    NFS --> Engine
    Engine -->|"image path"| File
    Engine -->|"s3:// URI"| Object
```

A **volume** is one filesystem with its own trees, snapshots and commits. One
server at a time may write to it. A single server serves one volume. A cluster
serves many object volumes from one bucket.

## Layers of one server

### Engine (`churnfs-core`)

Every write allocates new 4 KiB blocks and copies the tree path up to the root.
There is no journal: a commit switches to the new roots in one step, and a
crash leaves the previous generation. Every block has a CRC32C checksum: a data
block's is stored in the extent that points to it, a tree node's in its own
header. They are verified when a block is read from storage.

A snapshot keeps the tree roots and shares all blocks with the live volume. In an
image file, creating one reads the whole extent tree and marks every data block as
pinned, so it takes longer the more data the image holds. In an object volume it
costs [the same at any size](#snapshots-of-an-object-volume).

These rules hold on both backends, and every change to the engine has to keep them:

1. A block that a commit refers to is never changed in place. (Superblock slots,
   bitmap areas and the lease of an image have fixed places; they are written in
   turn, or have a checksum of their own.)
2. An operation is committed as a whole or not at all, also if a read fails halfway.
3. A change is acknowledged as stable only when the generation that holds it is
   durable.
4. A block is used again only when neither the last two generations nor a snapshot
   refer to it; in an object volume a block number is never used again.
5. A damaged block is an error for the reader, never wrong data.
6. Lengths and counts from the network and from storage are checked against a limit
   before memory is taken for them.

#### Names in a directory

The entries of a directory are sorted by a hash of the name, not by the name
([record](storage-layout.md#the-directory-record)).

- **A lookup** reads all records with the hash of the name, and compares the whole
  names. Two names with the same hash are rare: one pair is expected in every 70,000
  directories with a million names. At worst, 256 names of 255 bytes are compared.
- **The hash has a secret key.** Without it, a user could make thousands of names with
  one hash. Clients see part of the hash, since it is in the cookie of a listing.
- **A listing** has the place of an entry as its NFS cookie. The place never changes
  while the entry is there. So a client that goes on with a cookie gets each entry that
  was there all the time, once, whatever was added, removed or renamed in between, also
  after a restart and on another node. The order looks random to users; `ls` sorts.
  Cookies are at least 3, because 0, 1 and 2 have a meaning in NFS, and below 2⁶³,
  because Linux keeps them in a signed number. In `.snapshots` the cookie is the number
  of the snapshot plus 2.
- **A replay** of the local log gives each name the same place, because that follows
  from the entries that are there and the order of the changes.
- **The price**, all of it in directories that are larger than the cache
  ([measured](benchmark.md#directories)): names that are made in ascending order do not end
  up beside each other. A commit with many new names in one huge directory writes up to
  two tree nodes for each, and reads those that are not in memory. And whoever goes
  through the files in the order of a listing (`ls -l`, `rm -r`, a copy) finds their
  inodes and data in random places. In a bucket that can be more than one request for
  each file, each for a segment of up to 2 MiB.

### Server (`churnfs-nfs`)

Hand-written ONC RPC/XDR and NFSv4.0, including client ids, open owners,
byte-range locks and leases. The server checks the owner, group and mode bits
of each file for the calling user, and `--export` rules decide which clients
may connect. A file can be up to 1 PiB; requests for more get `NFS4ERR_FBIG`.
Metrics, `/healthz` and the admin calls that move volumes and make snapshots are on a
separate port, 127.0.0.1 by default. [metrics.md](metrics.md) lists the metrics
and what to watch.

An operation that the server cannot run fails alone: those before it in the
COMPOUND have run, those behind it have not. The error is `NFS4ERR_OP_ILLEGAL`
for a number that is not defined, `NFS4ERR_NOTSUPP` for DELEGPURGE, DELEGRETURN,
NVERIFY, OPENATTR, OPEN_CONFIRM, PUTPUBFH and VERIFY, and `NFS4ERR_BADXDR` for
arguments that cannot be read. Another minor version than 0, more than 64 operations
or bytes behind the last one fail the COMPOUND as a whole, and nothing of it runs.

Limits protect the server from its clients. Those per address or file are off
unless a flag sets them, and all work with `--cluster`:

| Limit | Default | A request over it |
|---|---|---|
| COMPOUNDs per second per client address | off | `NFS4ERR_DELAY` before its first operation, so nothing of it ran; the client sends it again |
| Written MiB per second per client address | off | the same |
| Written MiB per second per file | off | `NFS4ERR_DELAY` for the WRITE |
| WRITEs at a time per file | off | `NFS4ERR_DELAY` for the WRITE. One that only waits for its commit does not count |
| [Replies that wait](#replies-that-wait), per connection | 64, or 4 MiB | The next request begins once one of them is sent |
| Replies that wait, in all | 65,536, and 64 MiB | The request keeps its connection while it waits |
| Connections | 20,000, or fewer if the process may not have that many [files or memory maps](../README.md) | The connection is closed at once |
| [Memory](#memory-of-a-connection) of requests of more than 16 KiB, and again of such replies | 256 MiB, of which an address gets 32 MiB | It waits for its turn. Who holds memory that somebody waits for, and neither sends nor reads 256 KiB in 5 s, loses the connection |
| Data of READ, READDIR and READLINK in the reply to one COMPOUND | 2 MiB | The operation returns less, and `NFS4ERR_RESOURCE` once nothing is left |
| Size of one RPC record | 8 MiB | The connection is closed |
| Size of a credential or verifier | 400 bytes (RFC 5531) | It is dropped without a reply |

All connections and mounts of a host share the limits of its address. A lone
RENEW is never delayed by them, so that a client over its limit keeps its lease.
`/metrics` counts what each limit refuses, except records that are
too large.

**Repeated requests.** A client that loses its connection sends what was not
answered again, on a new one. The server remembers its replies, so that a change
does not run twice: a repeated RENAME would fail although the first one worked.

- A request is the same if it comes from the same address (the port does not
  count) with the same xid, the same credential and the same bytes. So nobody gets
  the reply to another user.
- If the first one still runs or waits, the repeated one gets its reply once there
  is one. Its connection takes other requests meanwhile. If the first one ends
  without a reply, the connection of the repeated one is closed too, so that the
  client sends it once more.
- A change goes on if its client is gone, and its reply is remembered.
- Replies are kept for 120 s, up to 256 KiB per address (the newest one even if it
  is larger) and 64 MiB in all: 1 MiB for each of 64 groups of addresses. In a
  full group the address with the most bytes loses its oldest.
- Not remembered: requests that change nothing, such as READ, and those that only
  COMMIT, which are right to run again; a request that was refused with
  `NFS4ERR_DELAY` before it changed anything; and one that got no reply, because
  the server stopped or the volume has another owner.
- The memory is that of one process. After a restart, a takeover or a move, a
  repeated CREATE, REMOVE or RENAME can fail although the first one worked.

An `UNSTABLE` write that no COMMIT followed can be lost in a crash, as in any NFS
server. Replies to WRITE and COMMIT carry a **write verifier**, a random number that
is new for each start of the server and each time it takes a volume over, for each volume
its own. A client
that sees another number sends its uncommitted writes again.

**Clients after a restart.** The server hands out client IDs and state IDs for
opens and locks. They contain a random number that is new for each start, so no ID
comes back. What the server answers to an ID it does not know decides what a
client does:

| The ID | Answer | The client |
|---|---|---|
| comes from another start or another node | `STALE_CLIENTID`, `STALE_STATEID`. In a cluster first [`LEASE_MOVED`](#clients-of-a-volume-that-has-moved), unless the client may have something to reclaim here | registers again and reclaims its opens and locks in the grace period |
| was valid here, and its state is gone: the lease ran out, the file was closed, the client started again | `EXPIRED` | must not reclaim, since somebody else may have its locks by now |
| is a state ID that this node does not know, from a client that it does know: on this connection it registered, or named its client ID or a state ID that is known here (only in a cluster) | `EXPIRED` | gives up this file. After `STALE_STATEID` Linux would repeat the request without an end |

After a planned move, and with `--state-wal` for an image file, the new process knows the
IDs of the earlier one and they stay valid. A volume in a bucket cannot have
`--state-wal`: another node may have had the volume meanwhile, and given the locks to
others. After a move that holds for the volume that
moved: IDs of the same server in another volume are unknown.

A client registers in two steps, SETCLIENTID and SETCLIENTID_CONFIRM. The first
changes nothing for a client that is already registered: its opens and locks go only
when the second one confirms that the client has started again. While a client has
opens or locks, another user cannot register under its name (`CLID_INUSE`). Users
are told apart by the uid in the request, which AUTH_SYS does not prove. After a
restart or a move the server does not know who registered a client, until the
client does it again.

#### Replies that wait

The requests of a connection run one after the other, in the order in which they
came. But a connection does not wait with a request: if its reply has to wait, the
connection takes the next one. So replies can come in another order than the
requests, and the client matches them by xid. A RENEW is answered while writes
before it wait, and many writes of one connection share a commit.

A reply waits

- for a commit or for the [log of the node](#replies-from-the-log), if it stands for
  something [durable](#what-a-reply-stands-for);
- until the node knows that it still has the volume, if the request changed
  something (see [ownership](#when-the-store-does-not-answer)).

One function decides what becomes of it, `Unsettled::verdict` in
[waiting.rs](../crates/churnfs-nfs/src/server/waiting.rs): send it, send an error, or
close the connection. It looks only after the change was made, and again each time it
said to wait. So a reply whose change was lost in a takeover or came after the last
commit is never sent. If the commit fails for good, the operation that waited for it
has the error, and what came after it in the compound is not in the reply. An open
that this OPEN made is then [taken back](v40-state-partitioning.md#41-shard-the-statemanager-itself). Operations that change nothing run behind one
that waits. So do changes of names and attributes behind each other, and they share
one commit; if it fails, the first of them has the error. Any other change begins once
the one before it is durable.

Up to 4 threads for the whole process, the *settler*, keep these replies, each thread
those of its share of the connections. A commit or the log wakes them, and they never wait for a
client: what one does not take is sent when it reads on
([outbox.rs](../crates/churnfs-nfs/src/server/outbox.rs)). Before a reply is sent, it is
remembered for a repeated request. A waiting reply takes about 4 KiB and its results.

These still wait on the thread of their connection, which takes no other request
meanwhile: a read or a change that needs the store or the lock of its volume, a
compound that changes something after a synced WRITE, and requests in an NFSv4.1
session.

#### Memory of a connection

A connection has a thread, and holds no buffer while it waits for its client. With
10,000 connections on Linux that had each written and read 1 MiB, each took about 65 KB
of the process:

| Part | KB |
|---|---|
| Stack of the thread. 2 MiB are reserved, which takes no memory | 32 |
| Session and sending side | 2 |
| What the allocator keeps, for the thread and for all of them | about 12 |
| Stack of the thread in the kernel, and the page tables | 16 and 4 |

A READ that has to fetch from the bucket goes deeper: then the stack is 44 KB on average,
and up to 68. The kernel takes about 18 KB more for the thread and the socket. The
nightly tests require less than 100 KB of the process. macOS needs 32 KB, without what
its kernel takes. The [cache of replies](#server-churnfs-nfs) has a limit for the process
and adds nothing per connection. The buffers of the sockets are empty at rest. In use,
Linux lets one grow to 6 MB for receiving and 4 MB for sending (`tcp_rmem`, `tcp_wmem`),
and only `tcp_mem` bounds them, for the whole machine.

On Linux a connection also takes four memory maps: the stack, a small one for signals,
and a guard page for each. A process may have `vm.max_map_count` of them, and a thread
that starts when there are none left aborts it. So churnfs-server reads that limit at its
start, and serves no more connections than fit.

Large requests and replies take memory from two budgets for the whole process
([budget.rs](../crates/churnfs-nfs/src/server/budget.rs)):

- **A request** asks once 16 KiB of it are here and more can be read, and then for its
  whole length. So the head of a large request costs nothing but its bytes. The memory
  goes back when its operations have run, before the reply waits for anything.
- **A reply** asks before the request runs, for as much as its READs and READDIRs can
  return, and gives back what it does not need. When nothing is left the request waits,
  and nothing of it has run. A repeated request of an NFSv4.1 session asks for as much as
  the first one did, so the first reply fits. One that asks for less than that reply
  holds is another request, and gets `NFS4ERR_SEQ_FALSE_RETRY`. A long tag counts too,
  since it goes back to the client. No other reply is large: the owner of a lock, which
  a refused LOCK returns, has at most 1,024 bytes.
- **Turns.** Addresses that wait get memory in turns, one request each. Who does not fit
  into what is left is next, and nobody smaller passes it. An address whose own share is
  used up waits for its own requests only and stops nobody else. Small requests, such as
  a RENEW, need none of this. They only wait behind a large one on their own connection.
- **Clients that do nothing.** Somebody who waits looks once a second for connections
  that hold memory and whose client has moved less than 256 KiB in 5 s, although the
  server has nothing to read from it, or could send it nothing. A complete request can
  also wait for its client, if earlier replies take all the room of the connection: then
  the client has to read. Those are closed, and the client sends its request again. If
  nobody waits, a slow client may take its time. Under such pressure a link with less
  than about 50 KB/s can lose its connection.
- **Replies that wait** have [limits of their own](#replies-that-wait). When half of what
  all connections may have is in use, those of clients that do not read are closed in the
  same way.
- **No circle.** Who needs both kinds asks for the request first, and nobody holds a lock
  of a volume while asking. So whoever holds memory waits for its client, for the store,
  or for memory of a reply.

So the process needs at most: for each connection its 65 to 100 KB, up to 32 KB of a
request that is small or has just begun, and a small reply; 256 MiB each for large
requests and replies; 64 MiB each for replies that wait and for the cache; the heaps
of the allocator; and on object volumes what [segments](#memory-of-segments) take.
Reading a request and encoding a reply make a few more copies for a moment, while the
thread runs, which are not counted.

glibc would keep hundreds of MB of freed memory on a machine with 18 CPUs, and more with
more of them. `limit_heaps` sets its numbers at the start of churnfs-server, so that there
is one heap for each CPU, at least 4 and at most 32. Each keeps about 10 MB with image
files. With many uploads and downloads of segments, up to about 20 MB were seen.

#### What a reply stands for

| Reply without an error | What it says |
|---|---|
| CREATE, REMOVE, RENAME, LINK, SETATTR, OPEN with CREATE | The change is durable. An OPEN with CREATE that finds the file waits too, if anything in the volume is not durable yet (see below); else it costs no commit |
| COMMIT, WRITE with `FILE_SYNC` or `DATA_SYNC` | The data is durable, and every earlier change of the volume too |
| WRITE with `UNSTABLE` | The data is in memory, until a COMMIT |
| Anything else | Nothing about durability |

*Durable* depends on the **level** of the server, for a volume in a bucket:

| `--durability` | The change is | The server crashes and is back on its disk before another node has the volume | Another node takes the volume over |
|---|---|---|---|
| `local`, the default | in the [log](#replies-from-the-log) on the disk of the server, or in the bucket | Nothing is lost | What is not in the bucket yet is lost: normally the last second or less, never more than the last 10 or so. The volume goes back to one earlier state, in which nothing is missing in between |
| `s3` | in the bucket | Nothing is lost | Nothing is lost |

The level is one for the whole process. To change it, stop the server cleanly and start
it with the other value. For an image file, durable means in the image. There
`--metadata-sync off` makes the first row wait for nothing, and a crash takes back what
was answered since the last commit.

What the first row means for clients:

- **Others see a change before it is durable**, as they see unsynced data in the page
  cache of Linux. LOOKUP, READ, GETATTR and the errors `EXIST` and `NOENT` do not wait,
  and a crash can take back what they showed. Waiting there would cost every reader a
  commit next to a busy writer.
- **What a client builds on that is safe.** A commit has everything that came before
  it in its volume, and so has the log. So once a client has the reply to a change of its own, or to a
  COMMIT, all that it saw in that volume before is durable too. Between two volumes
  there is no such order.
- **Nobody is held up**: no lock of the volume, a file or an open is held while a
  reply waits.
- **No reply, or an error, leaves it open** whether the change was made. An outage only
  delays the reply. After `NFS4ERR_IO` from a broken disk the change is in memory and a
  later commit may store it. When a volume is lost or a server stops, a change that is
  not durable is not confirmed ([when](#when-the-store-does-not-answer)), and the client
  sends it again.
- **A change that is sent again after a crash or a stop may fail** although it was
  made: the next owner has the files, but not the [replies](#server-churnfs-nfs) of the
  one before. REMOVE and RENAME then get `NOENT`; CREATE, LINK and OPEN with `GUARDED`
  get `EXIST`. An exclusive create succeeds, because its verifier is stored with the
  file in one commit.

An OPEN with CREATE that finds the file cannot tell who made it or when. So it asks for
a commit, and waits for it, whenever the volume has changes that are not durable, also
those of other clients to other files. That commit has all unsynced data of the volume,
up to 256 MiB by default. So `echo >> log` can be slow next to a client that writes a lot.

The price is time. A client that makes one change after the other waits for a sync of the
log each time, or at `s3` for a commit, but all clients share them
([numbers](benchmark.md#files-made-with-durable-replies)). NFSv4.0 has each user of a
client send OPENs one after the other, so one user's parallel programs do not share.

#### Replies from the log

At the level `local` the server keeps one log for all its volumes, in `--log-dir`
([how it is written](local-log-design.md#3-one-log-per-node)). Every change goes into it.
A reply that waits for a commit waits for the log too, and whichever has the change first
confirms it. One thread writes the log, and one sync serves all clients of all volumes
that wait. A volume that nobody waits for costs nothing here.

The log confirms a change only if all of this holds
([slot.rs](../crates/churnfs-nfs/src/slot.rs), [waiting.rs](../crates/churnfs-nfs/src/server/waiting.rs)):

- The log has every change of the volume up to this one, or the bucket has what is missing.
- Every manifest that may be the newest has the [mark](local-log-design.md#4-who-may-replay)
  of this log. Without it the next start would not look into the log.
- The oldest change of the volume that is not in the bucket is younger than 10 s. That
  limits what a takeover can lose.
- The server has not begun the last commit of its stop.
- The node still has the volume. This is asked after the sync, right before the reply is
  sent, also for what the log confirmed in the middle of a compound.

Otherwise the reply waits for a commit, as at `s3`. So these wait for the bucket at
`local` too:

- the first change after a rest, because its commit has to set the mark;
- setxattr and removexattr, a snapshot, the start of its deletion, a write that ran out of
  space halfway, and everything after them until the next commit;
- a planned move and a clean stop.

**A waiting client does not start a commit if the log will answer it.** Commits then
follow the interval (`--txg-interval-ms`), many changes at a time. They also begin at most
10 s apart while there are changes, however long the interval is: a client that has its
reply may be quiet from then on, and a takeover must not lose more for that. A commit
with what a start has replayed from the log begins at once. If the log
needs longer than 1 s, or refuses, the client asks for a commit as well.

| What happens | Replies |
|---|---|
| The bucket does not answer | The log goes on until the oldest change is 10 s old, or the node cannot confirm any more that it has the volume. Then they wait, as [at `s3`](#when-the-store-does-not-answer) |
| The log is full, because the bucket does not take what is in it | They wait for commits. Each commit makes room, and then the log confirms again |
| A sync is slow, or the disk hangs | After 1 s they ask for a commit, and take what comes first. Changes that come later ask at once, until that sync ends. [`/healthz`](metrics.md#replies-and-the-local-log) says so |
| A write or sync of the log fails | The log confirms nothing more until the next start of the server: what a disk has after a failed sync is not known. The server goes on at `s3`, and says so in a line `durability:` and on [`/healthz`](metrics.md#replies-and-the-local-log) |
| There is no usable directory at the start | The same, and the line `durability:` says why |

**A volume at rest has no mark.** After a minute without a change the thread of the volume
makes one commit without it. The same happens before a planned move, at a clean stop, and
when the log fails. So the next owner knows that nothing is lost.

### Storage backends

The trees are the same on both backends. What differs is where blocks go, how
space is allocated, and what makes a commit durable.

- **File**: an image file. The commit point is a superblock written to the
  alternate of two slots.
- **Object** (`churnfs-object`): an S3-compatible bucket. Blocks are packed
  into write-once segments of up to 2 MiB. The commit point is the next entry
  of the volume's manifest log, created only if it does not exist yet.

A commit begins as soon as a client [waits for one](#what-a-reply-stands-for), but not if
the [log](#replies-from-the-log) will answer that client. It lets
others join for an eighth of the time that the last commit took, at least 1 ms and at
most 10 ms, and two commits begin at least 10 ms apart. If nobody has joined after 1 ms,
it begins at once: one client alone would only wait longer. After a commit that failed
the next one waits up to 100 ms. Changes that nobody waits for are committed
every 100 ms (`--txg-interval-ms`, which also is the limit of all these pauses). With no
changes nothing is sent.

A commit takes in every operation that ended before it was staged. On an object
volume, requests go on while it is uploaded; what they change waits in memory
for the next commit. So changes and `COMMIT`s that arrive during an upload share the
next one, and none is answered before a commit staged after it is stored. A request
that changed nothing waits only for the one under way
(`Fs::ticket_for_state`). An upload that fails is repeated with the same content, and the
changes made since stay behind it. On an image file, writes wait while a commit
is written and synced. So there one client that writes with `FILE_SYNC` all the time
slows the others down: nearly always a commit is under way.

On an object volume the engine hands over the change of the space map, not the
map: the segments that are new and the ranges of blocks that were freed. So
staging a commit costs as much as the change, at any size of the volume. The
change stays with its commit until the manifest is stored, so each freed block
counts once ([volume.rs](../crates/churnfs-core/src/volume.rs) has the reasons).
Before a manifest is sent, the change is checked against the one before it. If
they contradict each other, the volume commits nothing more, because objects are
deleted by what these changes add up to. They go into the
[segment table](storage-layout.md#the-segment-table). A commit writes only the pages
of the table that it changes, and an open reads the manifest alone. Pages are read
when a segment is looked up. So neither gets slower as the volume grows.

Tree nodes and file data have separate [segments](storage-layout.md#segments). So a walk
over the trees, as a check makes it, downloads hardly any file data: 32 MB instead of
1,090 MB in a volume of 1 GiB written with a commit every 8 MiB. Volumes that were written
with very small commits have both mixed.

Which segments that are not full share a [pack](storage-layout.md#segments) is decided
once for each commit, before its first upload, and the plan stays with the volume until
the table of the committed manifest names the pack. So a repeated upload sends the same
bytes under the same key, and a reader finds a segment that is uploaded and not committed
yet.

What waits for a commit is limited to 256 MiB for each volume: written data, and
one block of 4 KiB for each changed tree node (which takes up to twice as much
memory). Above that, a request that changes the volume gets `NFS4ERR_DELAY`
until a commit is through, so a slow or hanging store stops the writers instead
of filling the memory. If the last commit failed although the store answers, it gets
`NFS4ERR_IO`: a client repeats its request after `NFS4ERR_DELAY` without end. The
server goes on trying to commit, and takes changes again after the first success.

All object volumes of a process share one cache of segments and of pages of the
segment tables, limited by bytes (`--segment-cache-mib`). What was used longest ago goes first. An entry is keyed
by the volume's uuid, the key of the object it came from and, for a segment in a
[pack](storage-layout.md#segments), its position there. Segments and packs
are written once, so an entry is never out of date: a
segment that moves is read under its new key, and a volume that is closed and
opened again finds its segments. Reads that miss the same segment at the same time
share one download, also when it fails; the next read tries again.

The README compares the two under
[Storage backends](../README.md#storage-backends). How a file, its tree nodes and
a commit are stored in each is described in
[storage-layout.md](storage-layout.md).

#### Memory of segments

The content of segments, cached or not uploaded yet, lies in blocks of 4 KiB from one pool
for the process ([blocks.rs](../crates/churnfs-object/src/blocks.rs)), not in the heaps of
the allocator. glibc reuses freed memory only in the heap that it came from. One thread
fills the cache after a commit and others after a read, so each heap could keep as much
free memory as the whole cache has. A block that is free fits into any segment, for any
thread and any volume.

- **Free blocks.** Up to 16 MiB of them stay in memory. Above that, half of these stay and
  the others go back to the kernel at once. Address space is mapped 32 MiB at a time and
  kept. There is no thread or timer, and a volume at rest has no block.
- **What was not written** reads as zeros and takes no memory, except 8 bytes for its place
  in the list of its segment. So the first 4 KiB of a volume take one block.
- **An upload** shares the blocks with the write buffer, and then with the cache. Nobody
  writes to a sealed segment, so a repeated upload sends the same bytes.
- **Pages of the segment tables** are many small pieces, and stay in the heaps. After every
  16 MiB of them that left the cache, the free memory of all heaps goes back to the kernel
  (`malloc_trim`). The read or commit that reaches this waits for it, longer the larger the
  heaps are.
- **Locks.** Whoever has the lock of the cache or of a write buffer may take that of the
  pool, which takes no other. Memory goes back to the kernel without any of them.

So besides the budget of the cache and the unsaved data this takes at most 16 MiB of free
blocks, 16 MiB of pages, what the heaps keep, and what runs at the moment: each download
has its object in the heap, and each upload two copies of it. Running downloads and uploads
have no common limit until 4.15. `segment_memory.rs` checks the limits plus 30% without
them, for a cache of 256 MiB. With a small cache, the other parts are more than 30% of it.

#### Reads and the lock

Each volume has one lock: requests that read hold it together, a change holds it
alone. A reader that waited for the store under it would stop everybody, since a
waiting change also keeps out the readers behind it; a change that waited would
stop them too. So no request waits for the store there, neither one that reads
(`Session::look`) nor one that changes something (`Session::change`), apart from
the exceptions below:

1. Under the lock the request takes what is in memory and notes each block that is
   not. Something missing does not end a walk over a tree or a read of several
   blocks at once, so all that can be known of one level is noted together.
2. Without the lock it fetches these blocks, 8 at a time.
3. It starts again from the beginning, now with the fetched blocks at hand.

Image files read their local file under the lock on purpose.

**Why a fetched block is never an outdated one.** The result comes from the last
run alone, all of it under one hold of the lock, so it is the state of one moment.
A fetched block only stands in for a read that this run would make itself, and it
is used only if the run arrives at its number from the roots of that moment. That
is safe because the content behind a number a root reaches does not change any more:

- Only a block that is neither in the write buffer nor in the cache counts as
  missing. So its segment is uploaded, and segments are written once. Blocks that
  can still be overwritten in place are in the buffer and are read again each time.
- Block numbers of a volume are never used again. A block that was freed
  meanwhile is not reached any more, and a changed file has another number.
- Compaction moves a block but keeps its number and content. A fetch that finds the
  old object gone looks at the newer segment table. Checksums are verified as for
  every read.
- If a snapshot is deleted meanwhile, the next run does not find it.
- A replica that changes to a newer generation has another device. What was fetched
  from the old one is then dropped.
- If another node takes the volume over, the check before the reply decides, as for
  every read (below, *Ownership*).

**When an object is not there.** That a fetch does not find an object says nothing
yet: the block may have been freed meanwhile, and its object deleted. So the request
runs again. If it does not ask for the block any more, it goes on. If it does, the
object is lost, and the request gets [an error](#when-an-object-is-missing):

- A number is never used twice, so a block that the last run reaches was in use
  during the whole fetch.
- The compaction deletes the old object of such a block only after the commit that
  names the new one, and the device knows the new table before that. A fetch that
  misses the old object therefore finds a newer table, and looks again.
- So the newest table names an object that the store does not have.

A hole is something else: a segment without an entry in the table was never written,
and reads as zeros. Not so below the first own segment of a [branch](#branches-of-a-snapshot),
where it is an error.

**Why it ends.** What was fetched belongs to the request, and no cache limit evicts
it, so each run gets at least one block further. Usually that takes one
round for each level of the trees and one for the data. Only if others
change what it reads all the time can it take longer. After 64 rounds the request
waits under the lock. [Counters](metrics.md#server) show the rounds and these
requests.

**Changes** (WRITE, SETATTR, CREATE, OPEN, REMOVE, RENAME, LINK) follow the same
steps, and more:

- *All reads come before the first step.* A change first goes through the tree
  nodes that it is about to touch, including those next to them that it may merge
  with, without changing anything (`Fs::foresee`). A WRITE needs such a neighbour only if it
  makes one extent of several. Only if nothing is missing does
  it begin (`wanted::settle`). So a missing block never leaves half a change.
- *The last run decides and changes under one hold of the lock.* Permissions, share
  reservations, quotas, free space and names are looked up again in every run, so
  nothing can come between a check and the change. Of earlier runs only the content
  of blocks is left, and that is not outdated for the reasons above. A run that is
  repeated, refused or given up leaves nothing behind.
- *After the first step a missing block is waited for* under the lock, or the change
  would be half done. That happens only if the look ahead forgot a block, which
  costs time but not correctness, and is counted.
- *It ends*: after 128 rounds the change waits under the lock.
- *A WRITE reads old data* only for the blocks that it covers in part, at most two.
- *Large deletes and truncations* read all tree nodes of what they drop: one for
  every 41 to 83 pieces (extents) of a file, each of one to four blocks. A round notes at most 1,024 blocks
  (4 MiB). Of the changes of a volume that need more than that in all, only one at a
  time goes on. Beyond 32,768 blocks (128 MiB) the rest is read under the lock, until
  item 5.11 of the [plan](plan.md) deletes in batches.
- *Creating or deleting a snapshot* reads a path of the tree of snapshots and one of
  the dead lists at most. What a deletion does later, it does in
  [batches](#deleting-a-snapshot).

LAYOUTCOMMIT, which only clients with pNFS layouts send, still reads under the lock.

#### Snapshots of an object volume

Each snapshot stores a **boundary**: the next free block number when it was made,
rounded up to the start of a segment. From then on new blocks go into the next
segment. The rule for a live data block: **it belongs to a snapshot exactly if its
number is below the boundary of the newest one.** Such a block is not overwritten in
place, and not freed when the live files let go of it. So creating a snapshot needs no
list of its blocks, neither stored nor in memory, and no walk: it shares the three roots and
writes two records or a few more ([format](storage-layout.md#companion-records)).
It makes no request but for a path of its tree, and is stored by the next commit.

Why the rule is right:

- Numbers only rise and are never given out twice. Each commit stores the next one,
  so this also holds for the next owner after a crash.
- A block that the live tree has let go of never comes back to it. So a live block
  below the boundary was live when the snapshot was made, and is in it. One at or
  above the boundary is younger than all snapshots.

What follows from it:

- *Write, snapshot and overwrite in one commit:* the first block is in no commit yet,
  but below the boundary, so the overwrite takes a new one.
- *A block that was let go of before the snapshot* is below the boundary too, and may
  be freed: the rule is asked only when a live block is let go of.
- *A snapshot during an upload* is not in that commit, but in the next one. The commit
  under way stays as it was staged, also if it fails and is sent again.
- *A crash before the commit* loses the snapshot together with the boundary. A new
  owner goes on after the last stored number, which is not below a stored boundary.
- *Compaction* moves blocks to other objects, but keeps their numbers.
- *Deleting the newest snapshot* lowers the boundary to that of the one before.
  Deleting another one leaves it.

The rule covers file data and the nodes of the inode, directory and extent trees. A node
may change in place only if it is in no commit yet and not below the boundary. The trees
of snapshots and of dead lists are in no snapshot, so their nodes are free as soon as
the live volume lets go of them.

An open reads no tree, so it costs the same requests whatever the size of the volume and
however many snapshots it has. The [manifest](storage-layout.md#the-manifest) says which
snapshot is the newest, its boundary, and whether a deletion is unfinished; only then are
its rows read. `check` compares that with the trees. No references are counted: an object
volume has neither counters for its nodes nor a walk to restore them.

The scheduler holds the lock while it makes and deletes snapshots, and waits for the
commit without it, like a client.

#### Branches of a snapshot

Names of forks, their first use, and the reading and writing of a branch are built. But no
server opens one yet, and nothing that a client or an operator can call makes one. What is missing is in the plan, from
[V4.4](plan-items.md#v44-branches-follow-the-parents-compaction-m) on.

A branch is a volume of its own, with its own manifests, segments and owner. Its first
manifest has the roots of a snapshot of the parent, so making one writes one object, whatever
the size. Its own block numbers begin at the boundary of the snapshot, so no number means two
things.

*Names.* A fork begins as an [entry](storage-layout.md#fork-entries) in the tree of snapshots
of its parent, and the volume is made when somebody uses it. Adding or removing one changes two
records, in an ordinary commit. At the level `local` these two changes have no record in the log, so
replies of the volume wait for the bucket until they are stored.

- A name is found from its hash: read from that slot on, up to the first empty one. A removed
  name in the middle of a row leaves a mark, so that a search goes on behind it. A new name takes the first
  marked slot, but only after the search has found that it is not there further on.
- Names and marks may fill a quarter of the slots, so a search reads a few records. With more
  names the call is refused like one over a quota.
- The number of entries is in the companion record, and a snapshot with any is not deleted.

*First use.* `first_use` in object/branch.rs makes the volume, without the owner of the parent if
the entry is in the bucket. The steps, and why their order is safe, are in the
[design](volume-scale-design.md#first-use-of-a-fork). All first uses in a process share the reads of
the parent: each read has a number, and a first use that must know what is true after its manifest 1
takes only a read with a higher number than the last one that had begun by then.

*Reading.* A segment from the first own one on is in the table of the branch. Below that, the
[lineage](storage-layout.md#the-lineage-of-a-branch) in its manifest says which volume has
it. The table of that volume's newest manifest says where: the parent may have moved the segment, but
never changes its number. If no table has it, it is lost, and the read gets an error. So
does the read of a block that is not live in that table any more: the compaction would leave it
out, and it would read as zeros. A snapshot that is kept has all its blocks live there.

- Opening a branch asks nothing of the other volumes, unless its newest manifest is number 1: then
  the entry must still be there. Its first owner has one commit to
  make, which stores the empty tree of snapshots. The first read of a
  segment of each costs one listing and one manifest, and then the pages of its table on the
  way to the segment.
- All branches in a process share what was read of a volume, as long as one of them is
  open. If many want it at once, one asks, and if it fails, it failed for all of them.
- A branch of a later snapshot may need segments that this table does not have yet. Then the
  newest manifest is read again.
- Names of objects are only unique within a volume. So the cache has the volume in its
  keys, and each volume its own list of the last pages.

*Writing.* A branch stores and deletes only below its own prefix, but for the object of its first
use that decides. When it lets go of an
inherited block, and no snapshot of its own has it either, it only lowers the number of inherited
blocks in its manifest. The parent does not learn of it. The blocks in use are
those of the own table and the inherited ones, and a commit that does not add up is refused.
Nothing else in [the rule for snapshots](#snapshots-of-an-object-volume) or the dead lists
is different.

#### Deleting a snapshot

A block that leaves the live files or trees is free at once if no snapshot has it.
Otherwise the next commit puts it on the [dead list](storage-layout.md#dead-lists) of the
**newest** snapshot that has it. So the list of a snapshot is what it has and nobody
younger. To delete a snapshot, its list is gone through: what lies below the
boundary of the **next older** snapshot goes on that one's list, and the rest is free. Its
trees are not read, so this costs what changed, whatever the size of the volume.

Why no block is freed that somebody needs, and none is kept for ever (S1, S2, ... are
the snapshots from old to new, b1 <= b2 <= ... their boundaries, p the number of a block):

- Si has block p exactly if p was live when Si was made, and then p < bi. All
  snapshots made between the birth of p and the commit that let it go have it, so they
  are neighbours. At the moment the live volume lets go of p, the newest snapshot Sn has it
  exactly if p < bn. If not, nobody does, and p is free. If so, p goes on the list of Sn.
- Si is deleted. A block on its list is in no younger snapshot and not live. S(i-1) has
  it exactly if p < b(i-1), since S(i-1) is older than the moment p was let go of. If
  not, nobody has it, as all the others are older still. If so, S(i-1) is now the newest
  that has it. Giving it to the next *younger* one would be wrong: that one does not
  have it, and would free it when S(i-1) still needs it.
- Blocks on the lists of other snapshots stay there: their newest snapshot is still the
  same.
- So each block that is not live and that a snapshot has is on exactly one list, and
  each list ends with the deletion of its snapshot. `check` compares this.

Each commit does one **batch**: at most 4,096 rows, and at most 262,144 blocks (1 GiB) to
free. What a batch does, blocks freed, rows moved and, in the last one, the records of the
snapshot, is in one manifest. Therefore:

- *After a crash or a takeover* the rows that are left are those that are not done. A
  row of work says which snapshots are being removed, and the next writable open goes on.
- *Several deletions at once* are done one after the other. Those not finished are stepped
  over in the search for the next older one, so no row moves to a list that goes too. If the
  neighbour is deleted between two batches, the next batch uses the one before it. Rows that it
  has got already are then handled with its own list.
- *Snapshots in one commit* may have the same boundary. Then the older one gets everything.
- *What is let go of since the last commit* is not in the tree yet. A snapshot goes only
  when that is filed too.
- *Compaction* moves blocks, but not their numbers.
- *Readers of older generations* are safe as with any freed block: it waits for two
  commits, and its segment for the [delay](garbage-collection.md) of the collection.

The snapshot is gone for clients as soon as the call returns, and its number is never given
out again. The commits follow by themselves, the next one 0.1 s after the last or after as
long as that one took. Each batch reads its rows without [the lock](#reads-and-the-lock) and holds it
only to apply them. That took at most 3 ms (release build, in memory). While two full batches of freed
blocks wait for their commits, no more are freed. There is no thread or timer for
it: the one that commits does it, and a volume without a deletion does nothing.

Deleting and filing take blocks beyond the size of the volume if need be, so both work
when it is full. If a list cannot be read although the store answers (it is damaged, or the
store refuses it), the deletion stops until the volume is opened again, with a line in the
log, and commits go on. Only a commit that has to add to the damaged part itself fails.

What it costs: a snapshot of 1 TiB that nobody shares goes in about 1,024 commits if it is in
large runs. If every block was overwritten alone, at random, a commit frees only 16 MiB,
and 1 TiB takes 65,536 commits, which is hours. A row moves once for each older neighbour
that is deleted later, so deleting many snapshots at once is cheaper than one after the
other from the newest.

Image files reuse block numbers and have no lists. There, deleting a snapshot walks the trees
under the lock.

#### When the store does not answer

An outage of the bucket is a delay for clients, not an error, and costs nobody a
lock. An outage is every failed request that says nothing about the data: no
connection, a time limit, a broken reply, any refusal by the server (5xx, 429,
400, also 401 and 403) and a missing bucket.
Damaged data and [a missing object](#when-an-object-is-missing) are no outage: they
give `NFS4ERR_IO` at once, as does any error of an image file. While the store fails, a line about it is logged once a minute.
One exception: on a full disk a change can still get `NFS4ERR_NOSPC`, because
deleted blocks come back only with the commits after the outage.

| Request | During an outage |
|---|---|
| Changes nothing (READ, GETATTR, LOOKUP, READDIR, ...) | Answered if what it needs is in memory. Else `NFS4ERR_DELAY` for its first operation, and the client sends it again. After a change in the same compound it waits instead, without [the lock](#reads-and-the-lock) |
| WRITE with `FILE_SYNC` or `DATA_SYNC`, COMMIT | Waits until a commit has its data. The commit is repeated until it succeeds, with pauses of 0.1 to 5 s. The [log](#replies-from-the-log) can confirm it before that, for 10 s at most |
| Another change (CREATE, RENAME, OPEN, ...) | Its reads wait, without [the lock](#reads-and-the-lock), so others go on. It is never left half done while the node owns the volume. The reply waits like that of a COMMIT |

This holds for requests that begin in the first 10 s or so. After that the server cannot
confirm any more that it still [owns the volume](#who-owns-a-volume), in a cluster or
alone, and every new request for it gets `NFS4ERR_DELAY`, also a read from memory. A change
that has begun goes on waiting. A read-only server goes on.

A wait has no time limit of its own. It ends without the change when

- another node has taken the volume over: the client gets `NFS4ERR_DELAY`, or the
  connection is closed if the compound had changed something before. It then
  finds the new owner;
- the client closes the connection: a waiting COMMIT ends within about a second. A
  WRITE or another change goes on, since the client may [send it
  again](#server-churnfs-nfs) on another connection and then gets its reply;
- the server stops, see [below](#stopping-a-server).

A request that waits for a commit does [not keep its
connection](#replies-that-wait). One that waits for a read does, and so do those
behind it, a RENEW too.

**Leases.** While somebody waits for the store, or a client is delayed because
ownership is not confirmed, no lease of the node ends, and all last at least one
full lease after that. So the locks of a client that died are freed later: when
another client asks for them, but not before one lease after the end of the
outage. A commit that is only slow does not count, but
one that takes longer than 10 s does, before any request has failed. While
commits take longer than that one after another, the locks of dead clients are
not freed. A client whose own request waits keeps its lease in any case, also in a
slow commit, and for one lease after the reply
([which requests count](v40-state-partitioning.md#46-lease-renewals)).

**Ownership** goes first. An owner that cannot confirm that it still has the
volume stops answering in time, outage or not (see
[Who owns a volume](#who-owns-a-volume)). This is checked again before each reply:
what was read is then not sent, and the reply to a change waits until the node
knows. A change that is stored is always confirmed, except an open or a lock, which is
not part of a commit.

**In a planned move** a change is in the last commit, or it is refused with
`NFS4ERR_DELAY` and the client repeats it at the new owner. An open or a lock
that was made too late to be handed over is not confirmed: the connection is
closed.

#### When an object is missing

The store answers, but an object that the volume needs is not there. That is loss of
data, and waiting does not help. Whatever does not need that object goes on working.

| Who needs it | What happens |
|---|---|
| A request | `NFS4ERR_IO`, never zeros and never "no such file". A change fails before its first step, so nothing is half done (the exception: [item 5.11](plan-items.md#511-large-deletes-in-batches-m)), and the connection stays |
| Reading ahead for a sequential READ | Nothing: the READ gets the blocks it asked for. The one that asks for the missing blocks fails |
| READDIR, for the attributes of one entry | The name is listed, with `NFS4ERR_IO` in its attribute `rdattr_error`. If the client did not ask for that attribute, the READDIR fails. The same for a damaged inode |
| A commit | It reads old blocks only for the segment table and for the lists of blocks that only snapshots have. Without them it fails: who waits for it gets `NFS4ERR_IO`, the changes stay in memory, and the next commit tries again. Once [too much](#storage-backends) waits in memory, every change gets `NFS4ERR_IO` |
| The [deletion of a snapshot](#deleting-a-snapshot) | It stops until the volume is opened again, and commits go on |
| The [compaction](garbage-collection.md#compaction) | It names the object in the log and leaves alone what was in it |
| The next owner | It opens the volume, because that reads no tree, and requests get the errors above. Only while the deletion of a snapshot is unfinished does an open read the end of a list of blocks. If that is missing, the volume cannot be opened |
| `churnfs-fsck` | Exit status 1, and a line `missing: s3://<bucket>/<key>` for each segment or pack. Of the objects that a branch has from other volumes it finds the first one that its trees need. If a page of the segment table is missing, it names only that one and cannot check the rest: run it again once the page is back |

The server writes `volume V: s3://B/K is missing, block N needs it` to the log, each
object once a minute and at most 20 of them, and [counts](metrics.md#server) these
reads and the commits that fail for a page of the segment table. Nothing is repaired.
If the object is put back, for example from a bucket that keeps old versions, reads
and commits work again without a restart.

### Stopping a server

On SIGTERM or SIGINT, or if it cannot accept connections any more, a server

1. accepts no more connections; a cluster node takes no more part in moves and
   takeovers;
2. closes every connection that waits for a request, and each of the others after
   the reply to the request it runs and all that wait. Requests that have arrived
   but not begun are not run. This may take 30 s, but only a request that hangs
   needs that long;
3. stops confirming changes, except those that are durable already: it closes the
   connections of the replies that still wait;
4. makes the last commit, for which it has another 30 s. Its manifest says that no
   [log](#replies-from-the-log) has more, also if nothing else has changed;
5. drops what nobody needs from the log and closes it, which may take 5 s if the disk
   hangs. Nothing is lost by that: all is in the bucket;
6. ends its [session](#who-a-node-is) with `stopped`, so that the next owner need
   not wait, and exits with status 0.

So every change that a client was told of is in the last commit. If that commit
fails, the server logs that what was not committed is lost, or at the level `local` that
it is in the log and comes back with the next start, and exits with status 1,
without ending its session: a taker then waits as after a crash. A listener that
broke also gives status 1 and leaves the session, after a last commit. A
client that got no reply sends its request again to the next server, which may
answer a repeated CREATE or REMOVE with an error, because it does not know the
first one. How long a supervisor has to wait, and what each exit status means, is in
[deploy/README.md](../deploy/README.md#stopping-and-what-follows-an-exit).

## Global namespace

With `--cluster`, a set of nodes serves many object volumes as one directory
tree. A client mounts any node and sees every volume under the same root.

```mermaid
flowchart TD
    Client["NFS client<br/>mounts any node"]
    subgraph Cluster["Cluster nodes: each serves the shared root"]
        N1["node 1<br/>owns volume a"]
        N2["node 2<br/>owns volume b<br/>controller"]
        N3["node 3<br/>spare"]
    end
    subgraph Bucket["One bucket"]
        Meta[("cluster/<br/>ns: junction table<br/>ctl: assignments<br/>session: a lease per node<br/>members: table of nodes")]
        VA[("vol/uuid of a<br/>manifests + segments")]
        VB[("vol/uuid of b<br/>manifests + segments")]
    end

    Client -->|"(1) look up /b"| N1
    N1 -.->|"(2) MOVED, fs_locations = node 2"| Client
    Client -->|"(3) follows the referral"| N2
    N1 & N2 & N3 <--> Meta
    N1 --> VA
    N2 --> VB
```

### Shared root and junctions

The root is made up by the server and belongs to no volume. It has one entry,
a **junction**, per volume: the volume made as
`churnfs-mkfs --cluster s3://bucket/root/b` appears as `/b`. The junction is the only
name of the volume, and leads to its uuid. Every node builds the same root from the junction table, a log in the
bucket. Once per round (2 s) each node looks whether there is a newer
one, and reads it only then; a round without a change costs the same with any number
of junctions. A listing goes on where it was when junctions are added or removed
between its pages, also on another node.

The root holds only junctions, and there is one level of them. Rename and hard
links work within a volume, not between two.

### Names and uuids

The keys of a volume in the bucket have its random uuid
([layout](storage-layout.md#the-object-volume)), and every manifest is checked against
the key it was read from. Two things lead to the uuid: a filehandle has it, and a name.
In a cluster the name is the junction. A volume of a server alone has a
[small object](storage-layout.md#names) for it, which a program reads once, when it
starts. Programs take the uuid instead of a name everywhere, and never look for a name
in the other of the two places: `--cluster` says which one is meant.

Both can be under one root, but the servers should not be: a server without `--cluster`
writes a session like every node, and the controller cannot tell the two apart. It counts
that server as a free node and may assign a volume to it, which then nobody serves. So a
volume of a server alone belongs under another root, until
[item 4.16](plan-items.md#416-placement-by-request-home-nodes-limits-drain-l).

`churnfs-mkfs` makes the volume first, a whole copy when it splits one, and then
gives it the name. If it dies in between, a volume without a name is left, which
nobody uses and nobody deletes yet
([item 7.2](plan-items.md#72-retiring-a-node-removing-broken-volumes-slow-audit-m)). Of
two that want the same name at once, one gets it, and the other says so and prints
the uuid of the volume that it made in vain.

### Finding the owner

A node serves the volume it owns directly. For any other volume it answers
`NFS4ERR_MOVED`, and `fs_locations` names the owner's address. The Linux client
follows this by itself. Data never passes through a second node.

A node finds the owner when a client asks for the volume: it reads the volume's
newest manifest, which names the owner, and checks that the session of the owner
has not ended and that the owner is in the **table of nodes**
(`cluster/members`). It remembers the owner for 5 s. The controller writes the
table, only when it changes; every node asks once per round whether it did.

The table names nodes, not addresses. The node that refers a client looks up
the owner's name itself and never its own, because a machine's own name often
leads to an address that only it can reach, such as 127.0.1.1. So the name of
every node must resolve on every other node to an address that clients reach.
A node looks an address up again when it is asked for and older than 60 s, and
uses the old one until the answer is there. It looks it up at once when the
owner has started again.

Every filehandle carries the id of its volume, so any running node can refer a
client that still holds handles of a volume that has moved. What a node knows
about other owners is only a hint: if it is out of date, the node it names
refers the client again. The rules for ownership below never look at it. But a
client that has the volume mounted needs a
[fresh answer](#clients-of-a-volume-that-has-moved).

A node that has just started does not know the junctions yet. Until it has read
them it answers `NFS4ERR_DELAY` for the junctions, the listing of the root and
the volumes of filehandles, and not that they do not exist.

A client is told to try again (`NFS4ERR_DELAY`) if the session of the owner has
ended, if the owner is not in the table, because it never started, stopped or is
dead, if its name does not resolve, or if the store and the name service do not
answer within a second. An address once found stays in use while the name service
fails or hangs, until the owner starts again. (A node with only IPv6 addresses must listen on IPv6,
for example on `[::]:2049`.) A crashed node stays in the table until the
controller declares it dead, 15 s after its last beat; until then clients
are still sent to it. Time in which the controller could not reach the store
does not count, so an outage of the store moves no volume.

### Clients of a volume that has moved

A client that has a volume mounted follows it with its open files: it gets
`MOVED` for a filehandle, asks for `fs_locations`, and goes on at that node. Linux
6.8 does not get over anything else. If the question gets an error other than
`DELAY`, or no place, the mount gives I/O errors until it is mounted again. If two
nodes send the client to each other, or one sends it to a node that is down and the
volume comes back, the mount hangs for good. So:

- **`MOVED` only with a place to name, and by a fresh look.** For a filehandle the
  node asks the store again, after the request has come. The manifest log only
  grows. So a node that got a client because of some manifest sees that one or a
  newer one, and sends the client back only if the volume has gone back. What is
  remembered from before could be the owner that has just sent the client. While
  there is nobody to name (the node is about to take the volume itself, or the
  session of the owner has ended) the answer is `DELAY`, and the client waits.
  Clients that ask at the same time share a look-up. So do all requests on a
  connection until the client has been told the place, also if the store needs
  longer for a look-up than the second that a request waits.
- **The node that serves the volume names itself, at two addresses.** A client with
  many requests under way gets `MOVED` for some of them after it has gone to the new
  node. Linux takes that for an error of the node that it uses by then, and asks that
  one, which must name an address other than the one in use. The same happens if the
  volume comes back to a node that has just said `MOVED`. So a node with the IPv4
  address 192.0.2.1 also names `::ffff:192.0.2.1`, which leads to the same place. The
  mount then shows that address. With IPv6 there is no second one, and if clients
  reach a node through address translation both are wrong; the mount is lost then.
- **`LEASE_MOVED`, not `MOVED`, for a LOOKUP with a filehandle of the volume.** Linux
  takes `MOVED` there for a referral and not for a move, and asks for the place once
  more beside the move, which has crashed its kernel. With `LEASE_MOVED` it looks
  where its volumes are, moves the mount, and then repeats the LOOKUP.
- **The question for the place is answered with OK, also its RENEW.** Linux renews
  its lease in the same request. The old owner is a new process and does not know
  the client, but here the RENEW only says that the client has noticed the move.
- **`LEASE_MOVED` for an idle client.** If all a client sends is a RENEW, and the
  node does not know it, the client is told to look where its volumes are. With
  `STALE_CLIENTID` it would reclaim its open files at this node and lose those in a
  volume that is elsewhere. It gets `STALE_CLIENTID` at the next RENEW before which it
  has asked for no place, and from then on, since Linux asks twice before it registers
  again. And it gets that at once while the client may have something to reclaim here:
  in a volume that this node had before, as long as its grace period lasts. So a client
  with open files in such a volume and in one that went elsewhere still loses the latter.

A node that is killed counts as the owner until its session is broken, 15 s
later. A client that is sent there in that time can lose its mount, even if the node is
up again after a few seconds. If the machine refuses the connection, because the server
does not listen yet, the mount gives I/O errors for good. If nothing answers, the client
waits for that node, and hangs for good if the volume has gone back to the first node by
the time it answers again.

#### What a move can do to a Linux client

Every move, drain or restart that takes a volume to another node can **crash the
kernel of a client** that has the volume mounted and is busy with it. With two clients
of five programs each, Linux 6.8 crashed or froze once in about 15 moves, with and
without the second address. In some of these crashes it had freed what belongs to the
old node (the connection, the table of its requests) while requests still used it; the
cause of others is not known. We have found no answer of a server that prevents this,
and it also happened with the root of both nodes mounted on the client.

So move volumes while their clients are quiet, and expect that the host of a busy client
may have to start again. What its programs had synced is not lost. This ends when a
client need not move at all, because the address
[moves with the volumes](plan-items.md#65-address-per-node-that-a-survivor-takes-over-m).

If the `change` value of a directory is another one than before, Linux looks up every
volume mounted in it again. It gets a filehandle from the node that serves the volume,
and a referral without one from any other node. So if a node has begun or stopped to
serve the volume since the last look, Linux takes it for another directory and detaches
the mount. Programs in it go on, and the next access by the path mounts it again. That
is why the `change` of the root directory is the generation of the junction table: it is
the same at every node and after a restart. A volume that is added to the root or
removed there still has this effect, once for each volume that has changed its node
([what ends it](plan-items.md#65-address-per-node-that-a-survivor-takes-over-m)).

### Who a node is

A node is one process with a node ID (`--node-id`), which has to be a name that
resolves to its address. Each process draws a random number, its **session**, and
has one object in the bucket for it. Once per round it **beats**: it writes that
object again with the next number. That one request is its lease on all its
volumes. It replaces only the version that it wrote before (`If-Match`), so it
notices when somebody else has changed the object.

A session ends in one of two ways, and then for good:

- **stopped**: the process stopped cleanly.
- **broken**: another process watched the object stand still for 15 s, and
  replaced exactly that version. Either this or the next beat succeeds, never
  both. A process that finds its session broken stops serving all its volumes and
  exits with status 3.

Another small object, the **claim**, says which session has a node ID now. A
process that starts reads it. If the session it names has ended, the new process
goes on at once. If that session stays the same for 15 s, the new process breaks
it. If it keeps beating, the ID is in use, and the new process exits with status 1.
It has changed nothing until then, so it does not disturb the first one.

A server with a [log directory](local-log-design.md#4-who-may-replay) that starts again on the
same machine goes on with the session of the process before it, without waiting. The lock on
the directory proves that this process is gone. So nobody can take its volumes meanwhile.

The object of a session that has ended is deleted after an hour, so a missing one counts as
ended too. That of a node with a log that crashed is kept for 30 days. A node that is back
later than that reports a loss that may be none. Do not delete the object of a
running process by hand: its volumes are then free at once, and it may answer reads
from memory for up to 10 s beside the next owner.

### Who owns a volume

Ownership is decided by the volume's own manifest log, not by a lock service. A
node takes a volume over by creating the next manifest with its name, its session
and a new **epoch**. Only one node can create that entry. The old owner's next
commit then fails: it is **fenced**.

An old owner could still answer reads from memory before it notices. So an
owner serves only within 10 s of the start of its last successful beat, and a new
owner takes a volume only when the session that the newest manifest names has
ended, or if that manifest names the new owner as successor. Whoever finds a
session silent for 15 s breaks it, and nobody has to wait for it again. Both sides
use their own clocks for elapsed time; the clocks need not agree. Why two owners
never serve at once is written down in
[liveness.rs](../crates/churnfs-object/src/liveness.rs), and a test
([model.rs](../crates/churnfs-object/src/liveness/model.rs)) goes through every
order of the steps.

Before a node takes a volume, it checks that the manifest is that of this volume,
that this version of the program can write it, and that its root can be
read. If not, it writes nothing, and the owner goes on.

**Numbers skip ahead.** Clients see a new file before it is stored, and keep its
handle, which has the number of the file. If the owner dies before the commit, the
next one must not give that number to another file, or the old handle leads there.

- An owner gives out at most 2²⁰ file numbers beyond the newest manifest that it
  knows to be stored. At the limit a create gets `NFS4ERR_DELAY` before anything is
  changed, and a commit is asked for. After it there are more. While the store
  does not answer, the client waits.
- Each takeover writes a manifest with the file number 2²⁰ and the snapshot number
  64 higher. A restart on the same node is a takeover too, also after a clean
  stop. So whatever the owner before gave out is below, also if it never committed,
  lost the answer to its last commit, or still runs.
- After a planned move nothing is skipped. The manifest that names a successor is
  the last thing its owner did, and since then it refuses changes, so that manifest
  has every number, whoever takes the volume.
- An image takes nothing over. Before its server answers the first client it sets a
  bit in the superblock, and the last commit of a clean stop clears it. Who opens an
  image for writing and finds the bit skips as much. Programs without clients never
  set it.

The price is numbers: 4,096 takeovers bring a volume above 2³², and programs of 32
bits fail with such a file number.

With `--force-takeover` a server breaks the session of the owner without watching
it. Use it only when the owner is surely gone: else that process loses all its
volumes, and may answer reads for up to 10 s beside the new owner. If the log of the
owner may hold changes that are not in the bucket, it does not take the volume and
leaves the session alone. With `--accept-log-loss` as well it does, and those changes are
lost. So are those that the old process, if it still runs at `local`, confirms from its log
until it notices.

#### A server without its log

The manifest says if the log of a node may hold changes that clients were told of and the
bucket does not have. If that is this node, and it cannot use that log, it does not open the
volume: the disk may only be not mounted. It prints why and what can be done. A server
of one volume then ends with status 1. A node of a cluster goes on with its other volumes, and
another node may take this one.

`--accept-log-loss` gives those changes up, for this start:

| Form | What it does |
|---|---|
| `--accept-log-loss` | For every volume: opens it without what is only in the log that is gone. If there is another log directory, the node uses that from now on |
| `--accept-log-loss=<volume>` or `=<uuid>`, also several times | The same for this volume. Its name is the one in the address of the server, or in a cluster that of its junction. The directory is not changed, since other volumes may still need the old one |
| either | Opens a volume with a record in the log that cannot be repeated, with everything before that record. Without it such a volume stays closed. If the record is of a newer build, start that one instead: nothing is lost then |
| `--accept-log-loss=<uuid>` | Also drops the records of a volume that is not in the bucket any more |

Remove the option again after that start. A unit file or a container keeps it, and a server
that starts again with it gives its changes up without asking, for example when the disk is
not mounted once.

It never makes a server ignore a log that it can use, and does nothing to other volumes. What
was lost, and since when, is in the manifest: `/status` and `churnfs-fsck` print it.

Beats have their own connection to the store, on which a request may take a fifth
of the 10 s and is not repeated. A slow upload does not hold them up, and an owner
cut off from the store stops serving after 10 s. If the answer to a beat is lost,
the next one finds out whether it was stored. Time in which the one that watches
could not read does not count as silence, so an outage for all ends no session.

A node that is fenced or has handed its volume over does not keep running: the
server process exits, with status 3 when fenced and 0 after a move, so no state
of the old volume is left in memory. If it serves [other
volumes](#several-volumes-on-a-node), it does so by a [clean stop](#stopping-a-server).
Run nodes under a supervisor that restarts
them in both cases, as [deploy/](../deploy/README.md) does; the node then rejoins, without
that volume.

### Placement and failover

One node at a time is the **controller**. It watches the sessions of all nodes,
breaks those that stood still for 15 s, as a taker would, keeps the
table of nodes and assigns each volume to a live node. The other nodes watch
only the controller's session, to replace it. The role is won the same way as
a volume, by creating the next entry of a log. The controller is not on the data
path, and a wrong assignment can delay a volume but not damage it, because the
manifest log still decides who owns it.

A volume that has a live owner stays there, whatever the decision says. When all
nodes start again, the first one may assign a volume before it sees that the
owner is back; the controller then corrects itself. Only the move of an operator
takes a volume away from a live owner. The decision has a mark for each such
volume, and the owner hands it off only if it sees the mark. The mark goes when
the new owner, and nobody else, lists the volume in its session. A node that lost a
takeover does not list the volume while it waits for the winner. One that comes back
[with its log](#replies-from-the-log) gives a volume of that log away without a mark, if
it was assigned to another node meanwhile.

At rest a node makes 5 small requests per round, however many nodes there are and
however many volumes it owns. The controller also lists the sessions and reads
each that has changed, one per live node. It deletes the objects of sessions that
ended an hour ago, or [30 days](#who-a-node-is) ago. It reads a volume's manifest only to place the volume, and only
while a node has room, at most 1,024 of them in a round. If that fails, the volume waits
for 30 rounds, at most a minute, and the others go on.

A node that cannot take its volume over, for example because its
newest manifest is damaged, tries again after 2 s, then after 4 s, and so on up to a minute. It
logs an error again only if it is another one.

#### Several volumes on a node

`--max-volumes` says how many volumes a node may have, 1 by default and 1,000 at most:
every beat lists all of them. The controller gives a new volume, or one whose owner has
died, to the node that has the fewest. It takes its own limit for that of every node. Volumes for
which no node has room wait, and nobody serves them. An owner that is alive keeps its
volumes, and nothing moves them only to spread the load. A move to a node that is full is refused.
(With the default of 1 it takes the place of the volume there.)

A node takes up to 256 volumes over at a time, each in a thread that ends with the
takeover. First come those that a client has asked for, by their name in the root or by a
filehandle. One that cannot be opened, or whose owner is alive, holds up no other.

An open volume has its own filesystem, write verifier and grace period, and opens and
locks of its own. RENAME and LINK between two volumes give `XDEV`. For how much is
[unsaved](#storage-backends), each volume is asked when a request gets to it, by its
filehandle or at its name in the root. All volumes share the session of the node. Each that
is fenced is entered in a list there, so no round has to look at every volume.

If one volume is handed over or fenced, [the process ends](#who-owns-a-volume), and the
others are stored first. For some seconds nobody serves them. They come back to this node
only if it is there again before the next round of the controller, which is seldom so, or if
no other node has room. Otherwise other nodes take them: their clients reclaim opens and
locks in a grace period, a busy client [can crash](#what-a-move-can-do-to-a-linux-client),
and nothing brings the volumes back later
([4.14](plan-items.md#414-losing-or-moving-one-volume-does-not-end-the-process-m) changes that).
If the log has changes of a volume that was not open yet, the node leaves its session as it
is. That volume then waits for this node, as after a crash.

A node that comes back after a crash also keeps its volumes: it gives one away only if an
operator moves it, or if the node has no room for it.

| Event | What happens | NFS opens and locks |
|---|---|---|
| Owner crashes, at the level [`local`](#what-a-reply-stands-for) | If it restarts within 15 s, or before another node has the volume, it goes on at once with everything that it had confirmed. Otherwise as in the next row, and the changes of the last moments are lost | As in the next row |
| Owner crashes, at the level `s3` | If it restarts, it waits 15 s before it joins, and then takes its volume back at once if that is still assigned to it. The controller breaks its session after 15 s. If a node has room then, it gets the volume and continues from the last commit: about 20 s in all, calculated, not measured | Lost; clients that reach the new owner reclaim them in a grace period |
| Planned move (`POST /move`) | The old owner commits, stores its NFS state in the volume and names its successor, which takes over without waiting. Clients [follow](#clients-of-a-volume-that-has-moved) | Kept |
| Controller crashes | Volumes of other nodes are still served; another node takes the role after 15 s. A volume the controller owned itself fails over as in the first two rows | Not affected, except on a volume it owned |
| A node starts without the log that it had | The volumes that changed last stay closed on it ([why](#a-server-without-its-log)). The others are served | As after a crash |
| Whole cluster restarts | Nodes may start in any order; volumes are assigned as nodes appear, and the first node that takes one keeps it. After a crash every node first waits 15 s | Lost; clients reclaim them |

### When a volume changes its owner

Opens and locks belong to one volume, and so does its **grace period**, the time in
which clients may reclaim them and nobody gets new ones. Other volumes of the node
do not notice it. An open volume that is not in its grace period costs nothing for it.

| How the volume came | What the new owner knows | Grace period |
|---|---|---|
| Planned move, the grace period was over | Every open and lock, with its IDs | None |
| Planned move inside the grace period | What was there or reclaimed so far | A full one: others may not have reclaimed yet |
| Planned move, but the state is missing, damaged or of another version | Nothing | A full one |
| Crash, or a clean stop of the node | Nothing | A full one |

- **After a takeover that may have lost changes**, opens are given back and locks are
  refused with `NFS4ERR_RECLAIM_BAD`, until one grace period has passed completely. The
  next commit then says so in the manifest. A move or a stop before that leaves it to
  the next owner. [Why](local-log-design.md#5-failover).
- **The old owner forgets the volume**: its opens, locks and layouts, not its clients,
  which may use other volumes there.
- **A client has another ID at each node.** One that the new owner already knows keeps
  that one and the one that came with the volume. They share one lease, so either of them keeps
  the state of both alive. The node takes two IDs for one client only if both
  were registered with the same verifier, which stands for one start of the client, and
  at least one came with a move.
- If the store does not answer while it runs, the grace period gets longer, as leases do.
  So it does if clients are kept out of the volume meanwhile, because its owner is not
  sure that it still has it. Who is kept out of another volume does not matter.

### Snapshots by a call

`POST /snapshot/create`, `/snapshot/delete` and `/snapshot/list` on the admin port of any node
work on a volume in the bucket while it is served (server/snapshots.rs, [how to call them](../README.md#snapshots-of-a-served-volume)).
A server without `--cluster` answers them for its one volume.

- **Who answers.** The node that serves the volume. Another one passes the call on to the admin
  port of the owner, with its own token, and returns the answer as it is. It finds the owner as
  it does for a referral. If that node does not serve the volume any more (421), or cannot be
  reached, it asks the store again each second, for 25 s in all. A call that was passed on once
  stays where it is, so none goes in circles.
- **When it answers.** When the last change of the volume's snapshots is in the bucket, whatever
  the level of durability (`Fs::ticket_for_snapshots`). So a snapshot that was reported survives
  the loss of the node and its disk, and has everything that was confirmed to a client before the
  call that made it. This holds for each answer that says something about the snapshots, also "gone
  already", "there is another one with this name" and a list: each could come from a change that a
  crash takes back. The commit also proves that the node is still the owner. If the change is stored
  already, no commit is asked for, and the node checks its lease last. What clients write meanwhile
  is not waited for: while they go on, the same call or a list would otherwise never get an answer
  if commits are slow.
- **Repeating it is safe.** The caller chooses an ID for each snapshot, and the
  [record](storage-layout.md#companion-records) keeps it. The same name with the same ID is the
  same call, also at another node after a crash. The same name with another ID is refused. A number is
  never given out twice, so a second delete never hits another snapshot. 503 means: nothing happened, or
  nobody knows. The same call tells.

Known limits:

- A call waits 10 s for a commit and then ends with 503, in an outage or if commits take longer. The
  snapshot may still be made afterwards, without what came later. The same call finds it.
- The 10 s do not limit reads. If the records of the snapshots are not in memory and the store does
  not answer, the call ends only when the read does (`CHURNFS_S3_READ_SECS`, 30 s). A node that
  passed it on gives up after 15 s and tries once more, so one call may take two of the 32 places.
- A create that was under way for long arrives after its repetition has made the snapshot *and*
  somebody has deleted it: then it makes the snapshot once more. That needs a delete within the
  25 s that a call can take.
- At most 32 calls at a time on a node; the next gets 503.
- All nodes need the same admin port and the same token, and the port must be open to the other
  nodes. Otherwise only the owner answers, and the others say why.
- Making one looks at the records of all snapshots of the volume, to find the name. That is fine
  for hundreds of them.

### Timing

| What | Default | Flag |
|---|---|---|
| Round: the beat, and a look at the cluster logs | 2 s | `--heartbeat-ms` |
| `T`: how long an owner serves after its last successful beat | 10 s | `--stale-ms` |
| Margin that a taker waits on top of `T`, for clocks that run at different speeds and slow requests | 5 s | `--stale-margin-ms` |
| Takeover itself: a few requests to the store | about 1 s expected | |
| Grace period in which clients reclaim opens and locks | 90 s | `--grace-period-secs` |

So "15 s" in this document is `T` plus the margin. Give all nodes the same
values. They are starting values, not the result of measurements.

### The shared logs

All shared state is in the bucket, below `<root>/cluster/`; the keys are in
[storage-layout.md](storage-layout.md#keys-of-the-cluster). The junction table
(`ns`), the decisions of the controller (`ctl`) and the manifests of each volume are
logs whose entries are written once.

The three logs need a store that can create an object only if it does not
exist, and sessions one that replaces an object only if it is still the
expected version. A store that cannot is [refused](#the-check-of-the-store).

Nodes poll the `ns` and `ctl` logs. A node remembers the newest entry and asks
only for the next number; it lists the log at start, and if it could not look
for 12 hours. About once an hour it also checks that the remembered entry still
exists, and lists the log if not: this helps when the clocks stood still, as in
a paused virtual machine.

Before restoring these logs from a backup, stop all nodes, and start them
afterwards. A running node may still append after the entries it remembers, and
then its state wins over the restored one.

Once an hour the controller deletes old entries of these two logs. The newest
100 always stay, and so does every entry until the controller process has known
it for a day. A controller that restarts more often than once a day therefore
never trims; the logs then grow until one runs longer.

### The check of the store

Some stores accept a conditional write and ignore the condition. Nothing would show
that until two nodes write the same volume. So every process that is going to write,
`churnfs-mkfs` or a server, tries it before its first write, with a
[small object](storage-layout.md#keys-of-the-cluster) of its own: it creates it, creates
it again, replaces it, and replaces it once more with the old ETag. The second and the
fourth must be refused. That is 6 small requests per start, whatever the number of
volumes: a listing, four writes and a delete.

- A wrong answer counts if a second try gets the same one. The process then exits with
  status 1 and names the header that the store ignores.
- If the store does not answer, it tries again for 15 s (`churnfs-mkfs`) or `T` (a
  server), and then exits with status 1. If the store refuses the request itself (400,
  401, 403 or 501) or sends no ETag, the process exits at once.
- A process that ends during the check leaves its object. A later one deletes what is
  more than a day old.
- `--read-only` and `churnfs-fsck` do not check, as they make no conditional writes.

It does not find a store that breaks its promise only under load, only for large
objects or only after some time: it runs once, at the start.

### Limits today

- A node owns one volume by default, and [1,000 at most](#several-volumes-on-a-node). All of
  them are open all the time, and losing or moving one interrupts the others.
- A volume does not spread over several nodes: its owner is the limit for its
  throughput. `churnfs-mkfs --split-from` copies a directory into a volume of
  its own.
- Failover moves the volume, not the address. A client that was using the
  crashed node keeps retrying it and may have to remount through another node.
  Only clients that reach the new owner within its grace period can reclaim
  their opens and locks.
- A planned move hands over opens and locks, and a mounted Linux client
  [follows it](#clients-of-a-volume-that-has-moved), also if it comes back at once.
  But under load [its kernel can crash](#what-a-move-can-do-to-a-linux-client). Two volumes of
  one host that change places can hang that host ([what is left](plan-items.md#what-411a-changes)).
  The state that was handed over lives as long as the host uses the volume, or
  renews its lease at the new owner if it is registered there with the same
  verifier ([v40-state-partitioning.md](v40-state-partitioning.md#46-lease-renewals)).
  A CLOSE or LOCK that is already running when the move starts may be missing from what is handed over.
- A client that the new owner knows, but that had a file open in a volume of a node that
  crashed, cannot reclaim that file: its state ID is `EXPIRED` ([item 6.7](plan-items.md#67-hard-mounted-client-through-moves-and-crashes-m)).
- The cluster has not been tested on AWS S3 yet, nor with the macOS client.

### Planned: millions of volumes

Nothing in this section works yet, except that a commit, and making a
snapshot, cost the same on a large volume as on a small one.

The goal is millions, later billions, of volumes in one namespace, each
snapshotted or branched in under a second. The present cluster cannot reach
that: a node keeps its volumes open and lists them in every beat, every node reads the whole junction table when it
changes, and the controller assigns every volume.
The accepted design changes this:

| | Today | Planned |
|---|---|---|
| Volumes per node | One, or up to 1,000 with an option, always open | Hundreds of thousands open at once, most of them at rest. One that nobody uses closes. A closed volume is only objects in the bucket and causes no requests |
| Ownership check | Per volume | One lease per node covers all its open volumes; the manifest log still decides who owns a volume |
| Namespace | One junction table, one level | Made of ChurnFS volumes: a junction is a directory entry, at any depth |
| Placement | The controller assigns every volume | A volume opens on one of a few home nodes of the host that asks for it, so a host does not need a connection to every node. The controller watches nodes, not volumes |
| When fsync returns | When the change is in the log on the server's own disk, or for all volumes of the server when it is in the bucket | The same, as a setting of each volume |
| Snapshots | One commit, whatever the size, by [a call](#snapshots-by-a-call) on any node. Deleting one costs what changed since the one before. A cluster has no schedule yet | A schedule per volume, and `mkdir .snapshots/<name>` for programs without access to the admin port |
| Access | Every host that `--export` lets in may use every volume of the node, and is believed who its users are | One key per host, over TLS. Rights per volume, which its forks inherit, and a range of user IDs for each host |
| Branches | [Not served yet](#branches-of-a-snapshot); a split copies the data | A new volume that starts from a snapshot and shares its segments |

The reasons, targets and risks are in
[volume-scale-design.md](volume-scale-design.md), those for the log in
[local-log-design.md](local-log-design.md), those for access in
[access-design.md](access-design.md), the order of work in the [plan](plan.md).

### Static referrals

The older way to split a namespace, without a cluster, is a `--referrals` file
that maps directories to servers. Nothing moves by itself there. See
[scaleout.md](scaleout.md).

## Further reading

- [storage-layout.md](storage-layout.md): what is stored for a file, in an image
  and in a bucket
- [shared-object-design.md](shared-object-design.md): design of the object
  backend and the cluster, with its fault model
- [volume-scale-design.md](volume-scale-design.md): the accepted design for
  millions of volumes, constant-time snapshots and branches. Creating and deleting
  snapshots is built, most of the rest is not
- [local-log-design.md](local-log-design.md): the design for replies from
  a log on the server's disk, with the reasons
- [access-design.md](access-design.md): the design for a key per host and rights
  per volume, not built yet
- [garbage-collection.md](garbage-collection.md): how space is freed
- [security-decisions.md](security-decisions.md): permissions, export rules,
  admin port
- [history.md](history.md): earlier plans, what came of them, and why some things
  are not done
- [README.md](README.md): all documents

From outside: the copy-on-write B-trees with counted references follow O. Rodeh,
*B-trees, Shadowing, and Clones* (ACM Transactions on Storage, 2008) and the
[Btrfs design](https://btrfs.readthedocs.io/en/latest/dev/dev-btrfs-design.html);
the protocol is NFSv4.0 in [RFC 7530](https://www.rfc-editor.org/rfc/rfc7530) and
[RFC 7531](https://www.rfc-editor.org/rfc/rfc7531).
