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
| Image with tools and dependencies | One volume with a snapshot |
| Workspace | A branch of that snapshot: a volume of its own that shares unchanged data |
| Checkpoint | A snapshot of the workspace |
| Fork | A branch of a checkpoint |
| Go back | Roll the volume back to a checkpoint (V3.6) |
| Clean up | The volume expires (V4.12) |

Take checkpoints as snapshots, and make a branch only for a fork. A branch of a
branch of a branch has to look up blocks in each ancestor, so its first access is
slower with every generation.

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
  others. Mount with `nconnect=4` or more.

## Checkpoint

1. Stop or pause the processes of the sandbox, if the checkpoint has to match their
   memory.
2. Run `sync -f <workspace>` on the host. The Linux client holds unsaved writes, and a
   snapshot on the server cannot contain what it has not seen.
3. Make the snapshot.

ChurnFS saves files, not processes. Save memory with the tool that runs the sandbox,
at the same moment.

## Fork

A fork is a new volume under a new path. Files that a process has open still lead to
the old volume, so a forked process must be given the new path as its workspace
before it runs on.

## Durability

A volume confirms a change only once it is stored. For one client that unpacks a
project file after file this is slow: 6 files per second at 20 ms per request to the
store (measured for item 3.27, in wave 9). Item V2.9 plans a level per volume for data
that can be made again from the last checkpoint. Full durability stays the default.
