# Access: a key per host, rights per tree

Date: 2027-01-01. **Nothing of this is built.** Items K1 to K8 of the [plan](plan.md) build it
in waves 24 to 30; notes for each are in
[plan-items.md](plan-items.md#k1-tls-on-the-nfs-port-m).

The owner decided ([decision 26](plan.md#owner-decisions)): TLS client certificates, with
WireGuard as the fallback; one key per host; rights per volume tree that forks inherit; limited
user IDs per host; no Kerberos; after the trial. What they agreed to also says that the host
mounts the volumes and sandboxes never see the key. **How all that works is a proposal**,
reviewed twice, not decided. A tree is a volume with all its forks and their forks.

Why this way: of its own, NFSv4 offers only Kerberos. RPC-with-TLS (RFC 9289) lies below NFS,
uses the same port and is in the Linux client. It proves the host, not the user. So the limit
of user IDs is needed beside it.

## 1. The promise

It holds once K1 to K8 are all built, for a volume with a list of rights, and for every volume
in a `closed` cluster (section 4). **Until then only hosts that the operator trusts may reach
the port**; what is missing at each step is in the notes of K3.

| Who | What they can do |
|---|---|
| A host without a right | Nothing in the volume: not read, not write, not see names or attributes, also with a forged or copied filehandle |
| A host with `ro` | Read, as the mode bits allow |
| A host with `rw` | Read and write, as the mode bits allow, with the user IDs of its range |
| A host with `rw` whose root is root | **Everything in the tree.** Its range then protects only against mistakes |
| A host that lost its right | Nothing more after normally 5 s, at most about 20 s. What it has read stays in its cache |
| Somebody on the network | Can neither read nor change the traffic that uses TLS or the tunnel |

What it does not do:

- **Inside its range a host is believed.** Root on a host can act as each user of the range.
- **A stolen key is the host** until it is withdrawn.
- **Names are not secret.** Who may read a namespace volume sees all names in it. Rights are in
  the volume a name leads to, and asking a million of them would stop a listing.
- **Who has the credentials of the bucket stands above all rights.** The bucket is not
  encrypted.
- **In an `open` cluster a volume without a list is as today.** A host can leave out its key
  there and use any user ID.

## 2. Hosts and keys

**The key.** `churnfs-key` makes a key and a self-signed certificate for a host. The operator
registers its **fingerprint**, the SHA-256 of the public key, as with SSH. So clients need no
CA. The server checks that the other side has the private key. It does not look at path, name
and dates of the certificate. RFC 9289 asks for more; this is on purpose.

**The mount** is made by the host, with `xprtsec=mtls`. Its tlshd holds the key, and has to run
in the network namespace in which the mount is made. Sandboxes get directories, never the key.
A referral or a fork that is opened takes over TLS and key of the mount.

**What a connection proves** is a fingerprint, or a tunnel address (section 7), or nothing. The
connection keeps that, not the host. The host is looked up in the table, and again when the
table has a new number. If a registered key no longer leads to the same host, the connection is
closed.

**An unknown key is let in, without a host.** A refused handshake is an error for programs on
Linux, also on a hard mount, and sometimes hangs the client for good
([T3](plan-items.md#answers-of-411a)). An answer `ACCESS` heals as soon as the
key is registered. The log names the fingerprint, so that the operator can register it.

**A new key:** register the second fingerprint, replace the files on the host, remove the
first. Its connections close and come back with the new key. Nothing is mounted again.

**The certificate of the server** comes from a small CA that the tool makes. It is valid only
for the names and addresses of the cluster, because old versions of tlshd can only use the
system's list of CAs. All nodes share one certificate. It lists every name and address that
referrals use, also of nodes yet to come. The CA is valid for 20 years, the certificate for 10.
Clients do check these dates: on the day it ends every reconnect is an error. So `/status` and
a metric show the days that are left, and the server warns from 90 days on. The key of the CA
stays off the nodes. If it is lost, everything runs on, but the next certificate needs a new CA
on every host.

## 3. The table of hosts

One line for each host, for example:

```text
build-07 id=9f31c2a07be4d518 key=sha256:... group=builders ids=1000,100000-165535 root=no
```

| Field | Meaning |
|---|---|
| `id` | Random 64-bit number, given by `host add`. Lists of rights, client records and stored state name this number; the name is for people. A host that is removed and added again is a new one, so a name used again inherits nothing |
| `key` | Up to four fingerprints |
| `tunnel` | Addresses in the tunnel (section 7) |
| `group` | Groups for rights. They are known by name |
| `ids` | The user and group IDs that the host may use. `ids=all` is possible |
| `root` | `yes` or `no` |
| `home` | Hosts with the same word here share their home nodes (decision 18). Without it each host has its own. Groups for rights have no effect on that: a group of 5,000 hosts would otherwise use three nodes |

`host add` asks for `ids` and `root`. There is no default, because either choice surprises
somebody (section 5).

**In a cluster** the table is an object `cluster/hosts/<n>`, written once for each version. The
control log only names `<n>`, since each entry of it is a full copy. Nodes read that log in
every round already, so at rest the table costs no request. Calls go to the controller. It
writes at most one version per round for all that wait, first the object, then the line, and
deletes versions that no kept entry names. 10,000 hosts are about 2 MB (estimate).

**A single server** reads the same text from a file `--hosts`, and again on a signal.

A node that has not read the table yet answers DELAY. A table that cannot be read stops the
start. Later a single server keeps the old one and says so. In a cluster the controller reads a
new table back before the control log names it, and a node that cannot read it stops serving
after 10 s, as in section 9 (from K7 on; before, it keeps the old one).

## 4. Rights

**Where.** A list is in the manifest of its volume, in a section that a build without rights
refuses. It has at most 32 entries: a host, a group, `*` for every known host, or `anyone`,
also without a key. Each has `none`, `ro` or `rw`, and may have the mark `noroot`. Lists are
changed on the admin port only, and only where there is a table of hosts.

**Which list.** The nearest volume in the lineage that has one decides. A fork made with mkdir
has none, so it inherits without a write. A list on a fork replaces what it would inherit, and
opens neither the volumes above it nor those beside it.

**Which entry.** The one of the host itself, else the most generous of its groups, else `*`.
The command refuses an entry that is less than `anyone`, because a host can always leave out
its key. A host for which no entry is left, for example since it lost its group, comes in
through `anyone` too: the result is never less than that. Who comes in through `anyone`, with
or without a host, is always nobody (UID 65534).

**Without any list** the option of the cluster decides. It is in the control log, not a flag of
a node:

| Option | Volumes without a list |
|---|---|
| `open` (default) | As today: every host that `--export` lets in, with every user ID. If there are hosts in the table, the server says at the start that their ranges protect nothing here |
| `report` | As `open`. What `closed` would refuse is counted and logged once for each host and tree |
| `closed` | Nobody. The root of the cluster, and a namespace volume without a list, can still be read by every known host, or nobody could mount anything |

A single server has no control log. It takes the option from a line `!rights open`, `!rights
report` or `!rights closed` in its file `--hosts`. An image file cannot have a list; for it only
`--export` and the option count.

`--export` stays in front of all that, and the stricter rule counts.

**To separate hosts** that start from one image: put the image at `ro`, and give each host, or
group of hosts, a fork with a list of its own. The call of V4.11 does that if it names a host
for a fork (from K8 on). The list is then in the bucket before the fork is reported as ready;
until then the fork has the rights of the image. To move a workspace, the orchestrator sets its
list to the new host. That one mounts it by its name in the namespace or below `/.volumes`,
since it has no right on the fork of the old host. With the image at `none` a host cannot pass
through its `.branches`, and the fork needs a name in the namespace (V5.4).

**Other operations:**

- mkdir for checkpoints and forks needs `rw`, as every change. rmdir of a used fork also needs
  `rw` on the fork.
- Snapshots have the present rights of their volume. A rollback does not change rights.
- Detaching a fork (V4.9) copies the list that decides and commits it while the lineage is
  still there. Then it reads the original again from the bucket, and repeats the copy if that
  has changed. Only then it goes on. A detach is announced like a changed list (section 9),
  also if there was no list to copy.
- After a restore into another cluster, entries for single hosts match nobody. Groups and `*`
  match the hosts there.

## 5. User IDs

Only a limit, no mapping: the numbers on the wire and on the disk are the same. A mapping for
each host would show foreign owners whenever a fork moves to another host.

| Case | What happens |
|---|---|
| User or first group outside the range | No right at all, not even what the mode gives to everybody: `ACCESS`. Not "nobody", since files of several users would then belong to one, and nobody would notice the mistake. Attributes of a file whose handle the client has can be read, because the client shows them to all its users anyway. CLOSE, unlock and renewing the lease work |
| Root, `root=no` or the right has `noroot` | UID 0 and GID 0 become nobody, as with `root_squash`. Refusing it would break the mount, since Linux uses root for that |
| Root, `root=yes` | Full rights in trees with `rw`, **also over files outside the range**. 0 then counts as part of the range |
| Nobody (65534) | Always allowed. All hosts share this user, so their squashed roots own each other's files |
| Further groups outside the range | Left out. If one of them is the group of the file, the caller has only what the mode gives to both the group **and** all others. Otherwise a file with mode 0707 would open by leaving a group out |
| chown or chgrp to an ID outside | `PERM`, also for root. So `tar` as root reports files with foreign owners. Setting the ID that the file has already is allowed |
| New file in a setgid directory with a foreign group | Gets that group, as the directory says |
| Several hosts with different ranges in one tree | Each sees all files, and the mode bits decide. To share, use a group that is in all ranges. This separates them only if no root is allowed |
| `ls -l` | Shows the true number. A host that knows the number shows its own name for it, perhaps of somebody else. So give ranges of different hosts only to different people |

Hosts that share a tree with `rw` and do not trust each other should mount with `nosuid,nodev`:
an allowed root could otherwise leave a program for the root of the other host.

What to set for containers is in [agent-sandboxes.md](agent-sandboxes.md#keys-and-rights).

## 6. The check

**Where.** Wherever a volume is found from a uuid, before anything of it is read, and before it
is opened. That is in PUTFH (`check_fh`), in the namespace (`ns_exec.rs`: root, junction, `..`,
RESTOREFH) and below `/.volumes`. The function that enters a volume takes only a handle with
the result of the check, so the compiler finds a place that was forgotten.

**Operations ask, not PUTFH.** Without a right the handle is **barred**. PUTFH still succeeds:
ACCESS is not among its errors in RFC 7530, and a failed PUTFH would end the request before its
CLOSE. On a barred handle only CLOSE, OPEN_DOWNGRADE, LOCKU and RELEASE_LOCKOWNER run.
Everything else is `ACCESS`, also GETATTR. A change with `ro` is `ROFS`, as today. Below
`/.volumes` it is `ACCESS` too, not "no such file", which Linux would remember after the right
is back. `WRONGSEC` does not help: Linux then tries other ways to log in, not TLS. `STALE`
would make files unusable for good.

**A volume that is not open here** is checked before this node opens it, tells another one to
open it (4.16), or asks its owner to give it up (4.22). A barred handle opens nothing. So a
stranger cannot make nodes open volumes.

**A fork is reached as `/.volumes/<U>.<P>.<key>`, and only U counts.** P and the key come from
the client, who can name any parent. If U has a log, the way up goes from volume to
volume: U's manifest names its parent, the parent's manifest names the next one. The lineage
that U stores for its data does not count for rights, since a volume above it may have been
detached meanwhile. It only says which manifests can be read side by side. If U has no log, its
rights come from P, and only if P has the entry with the uuid U. The right on P is checked
before the node asks P's owner for anything, opens P or writes an object.

**Inherited lists.** A node keeps one small **record** for each volume in the lineage of its
open volumes, at most 16 above each, also for those without a list. It has the list or "none",
and a pointer to the record of its parent. All forks share them, and an open volume costs one
pointer. So a list that is set or removed in the middle of a tree changes one record, whatever
hangs below.

The record is entered **before** the manifest is read. A change marks it as old. A read that
began before the mark does not count and is repeated, also while a volume is being opened. A
manifest that the process keeps for another reason (V4.4) does not count either. Otherwise an
open that runs beside a withdrawal would keep the old right for good. The same holds for every
copy of a volume that a node follows, a namespace volume (7.3) or a read-only replica (7.6): it
has a record for the volume itself and for its lineage, like an owner.

**Cost.** The session remembers its last results, with the numbers of the table and of the
rights they came from. A request compares them, which is a few reads of memory. No loop over
volumes, nothing per volume but the pointer, and no request at rest. The manifests of the
ancestors are read at the open already (V4.7).

**Strangers** (K8). In a `closed` cluster, connections without a host get at most a quarter of
the places for connections and client records. Each address has a limit for reads of unknown
volumes.

## 7. WireGuard, the fallback

For clients without TLS for NFS, such as macOS and Linux before 6.5. WireGuard drops a packet
whose inner address does not belong to the key that sent it. So the address proves the host,
**but only on the tunnel's interface**. On another one anybody can use it.

- `--tunnel-listen <interface>` opens a second listener that is bound to the interface. It can
  be given more than once, and waits for an interface that comes up later or is made again.
  Linux only.
- Both listeners use port 2049, because Linux always goes there after a referral. Linux refuses
  a second listener beside one on `0.0.0.0`. So the normal one needs a fixed address, or both
  set `SO_REUSEPORT`; K2 tries both.
- Each peer has one address of its own in `AllowedIPs`. The server cannot check that.
- Each node publishes its tunnel address beside the other one. Clients in the tunnel are
  referred to tunnel addresses.
- **Whatever a host sends through its tunnel is the host**, also a container behind its NAT. So
  the rule that a sandbox must not reach the NFS port matters here most of all.

**When a node dies**, the survivor that takes over its outer address (6.5) must also bring up
its tunnel, with its key, as an interface of its own. On the client the tunnel address belongs
to that key alone. So every node holds the tunnel keys of all nodes. That is part of K8.
**Until its test passes, these clients must mount again after a crash of their node.**

Each such host is set up twice: as a peer on every node, and in the table.

## 8. TLS in the server

- The client asks with a NULL call of flavor AUTH_TLS, the server answers `STARTTLS`, and TLS
  1.3 begins on the same connection. That is accepted only as the first call. Bytes between the
  answer and the handshake end the connection. AUTH_TLS inside TLS, or with another call, is
  `AUTH_BADCRED`. A handshake has 10 s. A certificate of the client is asked for, not required.
- **The server never changes the keys of a running connection**, because the Linux client
  throws that message away. rustls does it by itself after 2^24 records with AES-GCM, which is
  16 million replies. So such a connection is closed in good order before. ChaCha20-Poly1305
  has no such limit, but hosts in FIPS mode do not offer it. No session tickets, no early data.
- rustls in the process, as the S3 client uses it already. The reading thread and those that
  write replies share the state of a connection behind a lock, which nobody holds while waiting
  for the socket. TLS in the kernel only if K1 misses its numbers.
- A node that is stopping closes a connection before it answers the question, not after it.

**State belongs to a host.** A client record is found by the name that the client sends,
**and** the host (or the fingerprint while that is unknown, or the address), **and** the kind
of connection: clear, TLS or tunnel. Linux sends the same name for a clear mount and one with
TLS, and puts both on one connection if they get the same client ID. Client IDs, state IDs and
the reply cache follow the same rule. So no host can end, use or reclaim the state of another.

## 9. Changes while mounted

1. The owner commits the new list to the bucket, also at level `local`, with the mark "not
   announced".
2. The owner tells the controller, which writes one entry per round into the control log, with
   up to 1,000 changed volumes and the generation of each. Then the mark goes, with the next
   commit. If the owner dies in between, the next one announces the list. The same command
   given again does so too.
3. Each node marks the records it holds of these volumes as old. **From then on no request uses
   an old record:** requests for the volumes below it get DELAY until the manifest has been
   read again. The reads run side by side and beside the rounds, first those that a request
   waits for. The node writes the number of the change into its session object as soon as the
   marks are set.
4. A change stays in the log until every live node has reported it, but at most a minute.
   Changes are numbered, so a node sees that it has missed some. It then marks all its records
   as old, with one counter. A node that starts takes the newest number before it enters its
   first record.
5. The command returns when every live node has reported, normally after about 5 s, and
   otherwise after 20 s. By then a node that has not reported serves nothing, and the command
   names it. If the bucket was so slow that the entry is not yet 10 s old, the command says
   that the change is not certain yet.

**A node that cannot follow stops serving.** If the last round in which it read the control
log, and a new table of hosts, and set all marks began more than 10 s ago by its own clock, it
answers DELAY, as when it cannot confirm its session. Leases do not end meanwhile. The log is
read over the connection of the beats, so that slow uploads do not hold it up. In an outage of
the bucket this changes nothing: a node stops after 10 s
[today too](architecture.md#when-the-store-does-not-answer). New is only that it also stops when beats
work and the control log or the table cannot be read. A manifest that cannot be read stops only
the volumes below it. All this holds only in clusters with a table of hosts.

Requests that began before may still end. If the bucket does not take the new list, the command
says so, and nothing has changed.

**After a withdrawal:**

- Data that a program has not saved yet is lost, with an error at fsync or close.
- Opens and locks of the host count as gone when another client meets them, and are removed
  then. They do not keep a volume from closing. Nothing loops over them.
- The lease goes on, because the host may use other volumes.

**A withdrawal on a volume does not reach forks with a list of their own, or forks that were
detached.** To shut a host out everywhere, remove it from the table.

## 10. What can go wrong

| What happens | What clients see |
|---|---|
| tlshd of the host does not run | `mount` says "No such process" |
| The handshake is cut off or refused | Programs get an error, often "Permission denied", also on a hard mount. Rarely they hang until `umount -f` ([T2, T3](plan-items.md#answers-of-411a)). A node that dies during a handshake can cause this on older kernels |
| The version of ktls-utils does not send the certificate | The host is unknown. [Item 7.8](plan-items.md#78-client-kernel-matrix-s) lists the good versions |
| A name in a referral is not in the server's certificate | No connection to that node. The server compares its certificate with `cluster/members` and warns |
| A build without rights in the cluster | It refuses a volume if it, or a volume in its lineage, has a list, and everything once the cluster is `closed` |
| Bucket away for more than 10 s | DELAY on all nodes, as today. Clients wait |
| Control log cannot be read for more than 10 s | DELAY from that node |
| The manifest of one volume cannot be read | DELAY for that volume and its forks, where it was marked old or is being opened |
| Key of a host lost | Remove the fingerprint. Its connections end |
| Table of hosts damaged | A single server keeps the one it has. In a cluster nodes answer DELAY after 10 s, until the controller writes a good one. A node that starts does not serve |

## 11. Before the format freeze

**No field is stored for this before the freeze** (item 5.19). A list in a frozen format would
fix a form that nobody has tried. Two rules are enough, and they are in 4.16, 5.19, 5.20 and
V4.7:

- A line of the control log that begins with `!` must be understood. A node that does not know
  it serves nothing.
- A build that does not know a section that must be understood serves nobody the volume, **nor
  any volume that has it in its lineage**.

The first list is set only once all live nodes say in their sessions that they enforce lists.

## 12. Figures

The tests are with the items.

| What | Target |
|---|---|
| Memory of a connection with TLS, 10,000 of them | 100 KB, as without (4.20) |
| One core, large reads | at least 1 GB/s |
| 10,000 clients reconnect after a failover | measured. About 5 s of one core by published figures (estimate) |
| Price of the check for a request | not visible in the benchmark |
| Requests per node and round at rest | as without |
| Withdrawal in force on all nodes | 5 s, 20 s at most |

## 13. Rejected

- **Kerberos:** the owner: "to heavy weight and centralized".
- **A key for each mount or sandbox:** needs Linux 6.17, and the sandbox would need the key.
- **One table of rights for the cluster:** it grows with the volumes.
- **A copy of the list in each fork:** a withdrawal would have to write every fork.
- **Filtering names in a listing:** section 1.
- **Refusing an unknown key in the handshake:** section 2.

## 14. What is known, and from where

**Tried** with Linux 6.8 and ktls-utils 1.0.0 against a fake server: a 4.0 mount with `mtls`, a
referral that keeps TLS and certificate, failed handshakes, and the answer `ACCESS`
([T1 to T3](plan-items.md#answers-of-411a)).

**Read in the sources:**

- Linux 6.4, 6.5, 6.8, 6.12, 6.15 to 6.19 and the newest: `xprtsec` exists from 6.5 on.
  Which connection two mounts share (`nfs4_match_client`). Port 2049 after a
  referral.
- [ktls-utils](https://github.com/oracle/ktls-utils) 0.9, 0.11 and the newest: key and
  certificate are read anew for each handshake. 1.2.0 broke `mtls` for one user (issue 108).
- [RFC 9289](https://www.rfc-editor.org/rfc/rfc9289) for TLS,
  [RFC 7530](https://www.rfc-editor.org/rfc/rfc7530) for the errors of each operation.
- rustls 0.23: limits of a key. GnuTLS 3.8.3: how a server's name or address is compared.
- [WireGuard](https://www.wireguard.com/): which address a peer may use.
- Ubuntu 24.04 has ktls-utils 0.9, Debian 13 has 1.0.0. The client of macOS has no TLS for NFS
  (`man mount_nfs`).

**From memory, or read only in a summary:** tlshd needs CAP_NET_ADMIN. NFS mounts cannot map
user IDs (`idmap`). Red Hat supports this from 9.6 on. A version 0.11 of RHEL 9.7 is said not
to send the certificate. FIPS mode has no ChaCha20.

7.8 tries the rest, with the versions that distributions have.
