# Workspaces for agent sandboxes

Agents that run code need many small workspaces: thousands per host, most of them
idle, each saved and forked in under a second. This page says how ChurnFS is meant to
serve them.

**Status: planned.** Today a node serves [up to 1,000 volumes](architecture.md#several-volumes-on-a-node), there are no branches, and a
snapshot in a cluster needs [a call](architecture.md#snapshots-by-a-call) on the admin port. The items are in the
[plan](plan.md#agent-sandboxes); checkpoints and forks with `mkdir` are V3.7 and V4.13. No
time on this page has been measured for this use.

## The model

| Sandbox | ChurnFS |
|---|---|
| Tools and large dependencies | One volume per host, read-only |
| Start of a workspace | A volume with a snapshot |
| Workspace | A fork of that snapshot: a volume of its own that shares unchanged data |
| Checkpoint | A snapshot of the workspace: `mkdir .snapshots/<name>` |
| Fork | A fork of a checkpoint: `mkdir .branches/<checkpoint>/<name>` |
| Go back | Fork an older checkpoint, which an agent can do itself; or the operator rolls the volume back (V3.6), with its processes stopped |
| Clean up | The volume expires (V4.12) |

Take checkpoints as snapshots, and make a fork only where two agents go on separately. A
fork of a fork of a fork finds its blocks directly, but its first accesses read the tables
of each ancestor whose data it uses. The ancestors keep their space until the last
fork is gone, even if they should have expired before. More than 16 generations are refused.

Put into the workspace only what the sandbox changes. The Linux client caches files
per volume: the same file in 1,000 forks is loaded and kept 1,000 times. Keep tools
and large dependencies on a volume that all sandboxes of a host read, for example one
fork of the image per host, mounted read-only or as the lower layer of an overlay.

If many hosts start workspaces from one image, give each host, or each group of hosts, a
fork of the image, and fork that one. Otherwise every host needs a connection to the node
that has the image.

## Mounting

- **Mount on the host, not in each sandbox**, and give each sandbox only its own
  workspace, for example with a bind mount. Give it the **root** of the volume, not a
  directory in it: only there do `mkdir` for checkpoints and forks work, and from a
  directory it could read the whole volume through `.snapshots`. All sandboxes of a host
  then share its connections; a mount per sandbox would use one each, and a node has a
  [limit](architecture.md).
- **A sandbox must not reach the NFS port itself.** With AUTH_SYS the server believes
  the user ID that a client sends, so code in a sandbox could claim another one
  ([security-decisions.md](security-decisions.md)). This stays so with the planned
  [keys](#keys-and-rights).
- **Sandboxes of one host share a connection to each node**, and requests on one
  connection run one after the other. A read that waits for the store delays the
  others. Mounting with `nconnect=4` helps, but it also multiplies the connections of
  each node by four, which counts towards its limit.
- **Each workspace is a mount of its own on the host.** Linux allows 100,000 mounts per
  mount namespace by default (`fs.mount-max`), and each new container first copies the
  list, so give a container only its own workspace. A virtual machine needs the
  directory handed in, for example with virtiofs.

## Keys and rights

**Planned (items K1 to K8, after the trial).** The host mounts with a key of its own and gets rights
on volumes, which their forks inherit ([access design](access-design.md)). Sandboxes never see the
key. They must still not reach the NFS port. That matters most with WireGuard, where
everything that comes through the tunnel of the host counts as the host.

**Workspaces of one image are one tree and have the same rights.** So hosts that may write the
image reach each other's workspaces. To keep them apart, set the image to `ro`, and give each
host, or each group of hosts that run the same sandboxes, a fork of the image with its own right.
The call of V4.11 makes such forks together with their rights.

Each host may use only the user IDs of its range. What to set depends on how containers run:

| Containers | Setting of the host | What to know |
|---|---|---|
| As root, without user namespaces | `root=yes`, with a fork of the image for this host alone | The range protects nothing then, only the tree does. With `root=no` unpacking and package managers fail |
| As a fixed user | That user and its group in `ids`, for example `ids=1000,100000-165535` | A user that is not in `ids` gets "Permission denied" everywhere |
| With user namespaces | `ids` is the range of `/etc/subuid` and `/etc/subgid` | `chown` in the container fails, since the server sees a normal user. Unpack images on the host |

## Checkpoint

1. Stop or pause the processes of the sandbox, if the checkpoint has to match their
   memory.
2. Run `sync -f <workspace>` on the host. The Linux client holds unsaved writes, and a
   snapshot on the server cannot contain what it has not seen.
3. In the root of the workspace: `mkdir .snapshots/before-test`. When the command returns,
   the checkpoint is in the bucket.

Use a new name each time. If `mkdir` was cut off by a failure, try the same name again:
"File exists" then means that it is there. After a failover the first `mkdir` may already say
so about its own checkpoint or fork. Names have at most 64 bytes, and must not begin
like those of a schedule (`daily-`). `rmdir` removes a checkpoint that was made with `mkdir`.

Checkpoints keep deleted data, and it counts towards the size of the volume. A full
workspace gets space again only when old checkpoints go, so set an expiry for them on the
volume (V4.12), or remove them with `rmdir`.

If a later checkpoint has a fork, also one that was never used, the volume cannot be rolled
back. Fork the older checkpoint instead; this always works.

ChurnFS saves files, not processes. Save memory with the tool that runs the sandbox,
at the same moment.

## Fork

```
mkdir .branches/before-test/agent-1 .branches/before-test/agent-2
```

Each name is a writable volume that starts with the files of the checkpoint. More names can
follow at any time. `.branches/<checkpoint>` is there for every checkpoint. `mkdir` only
records the name; the volume is made when a program first opens the directory, on one of the
home nodes of the host that does. Listing the names with `ls` or `ls -l` makes nothing.

What the Linux client does here was tried with version 6.8
([F3 to F7](plan-items.md#answers-of-411a)):

- **`find`, `du`, `cp -a`, `rsync` or `ls -R` on `.branches` opens every fork**, also with `-xdev`.
  `mkdir -m` and `install -d` open the one they make.
- **Names that another host adds can unmount a fork once**, at its next use by path. Open files and
  relative paths go on, and the next access by path mounts it again. A program that stays in the
  fork needs a `cd` to the path before `pwd` works. Give a sandbox a bind mount of the fork; that
  stays.
- `rsync` from a fork that was never opened fails once. Open it first with `ls`.

- **A name that was never used can be lost** if its server fails in the first seconds, at the
  level `local`. Make it again; there was nothing in it. A fork that was used keeps its name.
- Several names are not all or nothing. After an error run the command again with `mkdir -p`.
- Another host that has looked for a name before may not see it for up to a minute.
- One host makes names one after the other. At `s3` 1,000 take about 45 seconds (estimate). The
  call of V4.11 makes them at once.
- A checkpoint with forks cannot be deleted, and neither can a workspace with forks. Remove the
  forks first, or make them independent (V4.9). They never go because their parent does.
- A fork is a mount of its own. Before you give it to another sandbox with a bind mount, open it
  once on the host: `ls .branches/before-test/agent-1/`.
- **Other hosts can mount a fork too**, several at once, as they can any volume: through the
  workspace that they have mounted, or with its full path, `<workspace>/.branches/before-test/agent-1`,
  in a `mount` command. All of them see the same files. A mounted fork leads only to itself and its
  own forks, not to the workspace that it was made from.
- Names have at most 64 bytes, files up to 255.
- `rmdir` removes a fork that was never used. For one that was used the workspace must allow it,
  since that deletes a volume. On a host that has it mounted `rmdir` says "Device or resource busy".
  Otherwise let it expire (V4.12).
- Files that a process has open still lead to the old volume. Give a forked process the new path
  as its workspace before it runs on.

## What an agent can do

Who may write in the root of a workspace may make checkpoints and forks of it, and remove its own
checkpoints and unused names. It cannot remove checkpoints of a schedule or of the operator.

What it can use up is limited. Each workspace has a number of checkpoints and a size. And an
operator sets two limits for a whole **tree**, that is a volume with all its forks and their
forks (V4.15): how many forks there may be, and how many bytes they may use together. Shared data
counts once, and the bucket itself can hold up to about four times as much until it is cleaned. An
agent cannot change them. If nothing is set, a tree may have 10,000 forks and ten times the size of
its first volume, but at least 40 GiB.

- At a limit of the tree a write or `mkdir` fails with "Disk quota exceeded". At the size of the
  workspace it is "No space left on device". Reading and deleting still work.
- **All workspaces that start from one image are one tree**, and so are the forks of the image for
  each host. Count them all: 10 hosts with 1,000 workspaces each, forked four times, are 50,010
  forks. A workspace takes four names at its first fork, then twice as many as it needs, so leave
  room. The default of 10,000 is too small for that, so set a higher limit on the image, with at least
  4 MiB for each fork.
- One workspace can take what is left for the others, unless the operator sets a limit for each fork
  on the image. Groups that do not trust each other are better off with images of their own, or, once K1 to
  K8 are built and the cluster is `closed`, with a fork each that only they have rights on.
- A tree can be full although other workspaces do not use all that they hold: each one holds some
  space in advance.

An agent sees the forks of its own workspace, not those beside or above it. That holds only as long
as it cannot reach the NFS port (see [Mounting](#mounting)).

## Durability

**Planned (items 3.33 to 3.39).** By default fsync returns when the change is in a log on
the disk of the server. About a second later it is in the bucket. So:

- A server that crashes and is back on its disk within about 15 seconds loses nothing.
- If another node takes over, a busy workspace goes back to where it was a second or two
  before. Files of those seconds are gone, although fsync had succeeded. Return to the
  last checkpoint, or start the sandbox again: a process that runs on does not learn that
  its files are older.
- **A checkpoint is in the bucket when `mkdir` returns**, and so is a fork from its first use on.
  Neither is ever lost with a node.

A workspace that cannot accept that is set to the level `s3`. Then nothing confirmed is
lost, and one client that unpacks a project writes about 6 files per second at 20 ms per
request to the store (measured for item 3.27, in wave 9). At the default level the goal is
40,000 files in under 5 minutes. What each level promises is in the
[local log design](local-log-design.md#1-the-promise). Until the log is built, fsync and
changes of names and attributes wait for the store.
