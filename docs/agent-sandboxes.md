# Workspaces for agent sandboxes

Agents that run code need many small workspaces: thousands per host, most of them
idle, each saved and forked in under a second. This page says how ChurnFS is meant to
serve them.

**Status: planned.** Today a node serves one volume, there are no branches, and a
snapshot in a cluster cannot be made. The items are in the
[plan](plan.md#agent-sandboxes). No time on this page has been measured for this use.

## The model

| Sandbox | ChurnFS |
|---|---|
| Tools and large dependencies | One volume per host, read-only |
| Start of a workspace | A volume with a snapshot |
| Workspace | A branch of that snapshot: a volume of its own that shares unchanged data |
| Checkpoint | A snapshot of the workspace |
| Fork | A branch of a checkpoint |
| Go back | Roll the volume back to a checkpoint (V3.6) |
| Clean up | The volume expires (V4.12) |

Take checkpoints as snapshots, and make a branch only for a fork. A branch of a
branch of a branch finds its blocks directly, but its first accesses read the tables
of each ancestor whose data it uses. The ancestors keep their space until the last
fork is gone, even if they expired. More than 16 generations are refused.

Put into the workspace only what the sandbox changes. The Linux client caches files
per volume: the same file in 1,000 branches is loaded and kept 1,000 times. Keep tools
and large dependencies on a volume that all sandboxes of a host read, for example one
branch of the image per host, mounted read-only or as the lower layer of an overlay.

## Mounting

- **Mount on the host, not in each sandbox**, and give each sandbox only its own
  directory, for example with a bind mount. All sandboxes of a host then share its
  connections; a mount per sandbox would use one each, and a node has a
  [limit](architecture.md).
- **A sandbox must not reach the NFS port itself.** With AUTH_SYS the server believes
  the user ID that a client sends, so code in a sandbox could claim another one
  ([security-decisions.md](security-decisions.md)).
- **Sandboxes of one host share a connection to each node**, and requests on one
  connection run one after the other. A read that waits for the store delays the
  others. Mounting with `nconnect=4` helps, but it also multiplies the connections of
  each node by four, which counts towards its limit.
- **Each workspace is a mount of its own on the host.** Linux allows 100,000 mounts per
  mount namespace by default (`fs.mount-max`), and each new container first copies the
  list, so give a container only its own workspace. A virtual machine needs the
  directory handed in, for example with virtiofs.

## Checkpoint

1. Stop or pause the processes of the sandbox, if the checkpoint has to match their
   memory.
2. Run `sync -f <workspace>` on the host. The Linux client holds unsaved writes, and a
   snapshot on the server cannot contain what it has not seen.
3. Make the snapshot.

Checkpoints keep deleted data, and it counts towards the size of the volume. A full
workspace gets space again only when old checkpoints go, so give them an expiry
(V4.12).

If a later checkpoint has a fork, the volume cannot be rolled back. Fork the older
checkpoint instead; this always works.

ChurnFS saves files, not processes. Save memory with the tool that runs the sandbox,
at the same moment.

## Fork

A fork is a new volume under a new path. Files that a process has open still lead to
the old volume, so a forked process must be given the new path as its workspace
before it runs on.

## Durability

**Planned (items 3.33 to 3.39).** By default fsync returns when the change is in a log on
the disk of the server. About a second later it is in the bucket. So:

- A server that crashes and is back on its disk within about 15 seconds loses nothing.
- If another node takes over, a busy workspace goes back to where it was a second or two
  before. Files of those seconds are gone, although fsync had succeeded. Return to the
  last checkpoint, or start the sandbox again: a process that runs on does not learn that
  its files are older.
- **A checkpoint is in the bucket when the call returns**, and so is a fork. Neither is ever
  lost with a node.

A workspace that cannot accept that is set to the level `s3`. Then nothing confirmed is
lost, and one client that unpacks a project writes about 6 files per second at 20 ms per
request to the store (measured for item 3.27, in wave 9). At the default level the goal is
40,000 files in under 5 minutes. What each level promises is in the
[local log design](local-log-design.md#1-the-promise). Until the log is built, fsync waits
for the store, and from item 3.27 on so do changes of names and attributes.
