# churnfs Security Decisions

This document records the deliberate security tradeoffs in churnfs.
It is not a hardening guide — it is an honest accounting of what the
system does and does not protect against.

## 1. AUTH_SYS Only (No Kerberos)

**Decision:** churnfs implements AUTH_SYS and AUTH_NONE only. There is no
RPCSEC_GSS / Kerberos support, and none is planned. Planned instead, **not built**: a
host proves with a key who it is, gets rights on volumes, and may claim only its range of
user IDs ([access-design.md](access-design.md)).

**Why:** churnfs is designed for trusted local networks (homelab, single-team
dev infrastructure, CI). AUTH_SYS is what every NFS client speaks by default,
and it requires zero configuration. Adding Kerberos would mean KDC setup,
keytabs, and clock synchronization — a heavy operational burden for the
target use case.

**Risks (read these before deploying):**
- AUTH_SYS provides **no authentication**. The client asserts a UID/GID in
  the RPC credential, and the server trusts it. Any client on the network
  can claim to be UID 0.
- AUTH_NONE calls carry no identity. They run as nobody (UID and GID 65534).
- UID spoofing is trivial: `mount` with a crafted AUTH_SYS credential gives
  full access to any file, regardless of the server's UID-based quotas.
  Mode bits are checked against the UID the client claims (see §3), so they
  separate the users of clients you trust, not clients you do not.
- There is no integrity protection. RPCs can be tampered with in transit.

**What the planned keys do not replace:** They prove the host, not the user. Inside its
range a host is still believed. Where each user must prove who they are, or rules demand it,
Kerberos would be needed, and churnfs is the wrong choice.

**Not recommended for:** Untrusted networks, multi-tenant environments,
or any deployment where clients are not under the same administrative
control as the server.

**RFC 7530 reference:** §2.2 (RPCSEC_GSS) is intentionally not implemented.
The server advertises AUTH_SYS via SECINFO (op 33).

## 2. No Transport Encryption

**Decision:** NFS traffic between client and server is unencrypted. There
is no TLS yet. TLS for the NFS port itself (RFC 9289) is planned, as items K1 and K2 of the
[plan](plan.md).

**Threat model:**
- **Trusted local network** (the intended deployment): Switch-level
  security is assumed. An attacker with network tap access is already
  inside the trust boundary.
- **Untrusted network** (internet, shared cloud VPC, hostile LAN):
  **Do not run churnfs directly.** All file data, metadata, and AUTH_SYS
  credentials traverse the wire in cleartext.

**Recommendation for untrusted networks:** Tunnel the NFS traffic through
an encrypted transport. Options:

### stunnel (TLS tunnel)

Server side (`/etc/stunnel/churnfs.conf`):
```
[churnfs]
accept = 0.0.0.0:2050
connect = 127.0.0.1:2049
cert = /etc/stunnel/server.pem
```

Client side:
```
[churnfs]
client = yes
accept = 127.0.0.1:2049
connect = <server>:2050
CAfile = /etc/stunnel/ca.pem
verifyChain = yes
```

Then mount via the local stunnel endpoint:
```
mount -t nfs -o vers=4.0,tcp,port=2049 127.0.0.1:/ /mnt/churn
```

### Alternatives
- **WireGuard:** Point-to-point VPN; lowest overhead. Preferred for
  site-to-site or host-to-host.
- **IPsec:** If the infrastructure already provides it.
- **SSH tunnel:** Works in a pinch (`ssh -L 2049:localhost:2049`);
  not recommended for production due to TCP-over-TCP meltdown.

**What encryption does NOT fix:** AUTH_SYS UID spoofing. Even over an
encrypted tunnel, a malicious client can still claim any UID. Encryption
protects against eavesdropping and tampering, not against malicious
clients.

### Admin port

TLS for it, and between nodes, is planned (K6).

Metrics, health and the `/move`, `/handoff` and `/snapshot` endpoints are plain HTTP on
127.0.0.1, on the NFS port + 1000. `--admin-addr` changes the address.

- **GET** (`/metrics`, `/status`, `/healthz`) never needs a token.
- **POST** moves volumes, and makes, lists and deletes snapshots. Without `--admin-token-file` it is answered only if
  the port is bound to a loopback address; on any other address, 0.0.0.0
  included, it gets 403, also for a caller on the same machine. With a token
  file every POST needs `Authorization: Bearer <token>`, on loopback too.
- The token travels in clear text: use a private network or a tunnel.
- A node [passes a call for a snapshot on](architecture.md#snapshots-by-a-call) to the owner of the
  volume, and sends its token along, in clear text. It looks the name of that node up in DNS
  or /etc/hosts, so whoever controls those can get the token. All nodes have the same
  one, and it is good for every volume.
- Without a token, every local user can move volumes and delete snapshots, and so can a web page
  open in a browser on that machine. Set a token on shared machines.
- The token file is read once at the start. Its mode is not checked, because
  container secrets are often world-readable; 0600 is recommended.
- `--state-log-addr` and the `churnfs-ds` port have no authentication, and none is planned.

### Export rules

`--export <addr>/<len>[:ro|rw][,root_squash|no_root_squash]` says which
clients may use the NFS port. Repeat it for more rules; the first rule that
covers the client's address counts, so put single hosts before their network.

- **No match:** the server closes the connection.
- **No rule at all:** every host may connect and write, and its root is root.
  The server warns about that if the port is not bound to a loopback address.
- **Defaults** of a rule are `rw` and `no_root_squash`. That differs from
  exports(5) on Linux, where they are `ro` and `root_squash`. The server
  warns at the start about a `rw` rule that names neither squash option.
- **`ro`:** every change, COMMIT and OPEN for writing or with CREATE get
  `NFS4ERR_ROFS`.
- **`root_squash`:** UID 0 and GID 0 in a call, supplementary groups
  included, become 65534 (nobody). Permission checks, owners of new files,
  quotas and the audit log all see nobody. Squashed roots and AUTH_NONE
  callers are one user and own each other's files. Other UIDs pass as sent.
- A rule that cannot be read, or an address with bits set after its prefix
  (10.0.0.5/24), stops the start with exit status 2.
- An IPv4 client matches IPv4 rules only, also on an IPv6 listener;
  `0.0.0.0/0` does not cover IPv6 clients, nor `::/0` IPv4 clients.

For a trial, keep root for one admin host and squash the others:

```
churnfs-server --export 10.0.0.5/32:rw,no_root_squash \
    --export 10.0.0.0/24:rw,root_squash /data/churn.img 0.0.0.0:2049
```

- Give every node of a cluster, every replica and every standby the same
  rules: clients follow referrals from one node to another.
- An address is not proof of identity. Hosts behind NAT, a proxy or a
  container network all show its address, and through stunnel or an SSH tunnel
  every client looks like 127.0.0.1.
- The rules cover the NFS port only: not the admin port, `--state-log-addr` or
  `churnfs-ds`. Close those with a firewall.
- Rules are read at the start and hold for whole connections. To change them,
  restart the server.
- Planned: `--export` stays in front of rights by key, and the stricter of the two counts
  ([access-design.md](access-design.md#4-rights)).
- A `ro` client can still take locks and open files so that others may not
  write them (share deny).

### The local log

At the level `local` ([README](../README.md#what-fsync-promises)) a server keeps the last
changes of its volumes in `--log-dir`, also the contents of files. So data of clients is
on the disk of the server, not only in its memory and in the bucket.

- The directory has mode 0700 and its files 0600: the user of the server and root can
  read them.
- **Nothing in it is encrypted**, not even if the bucket is. Use an encrypted disk if the
  machine may be stolen or the disk is thrown away.
- What the bucket has is not wiped from the log at once: a file of 64 MiB is used again or
  deleted later. Delete the directory, after a clean stop, when a machine gets another
  purpose.
- `--log-dir none` keeps everything off the disk, at the level `s3`.

## 3. No ACLs, No Delegations

### NFSv4 ACLs (RFC 7530 §5.11)

**Not implemented.** churnfs stores and returns POSIX mode bits
(owner/group/other, rwx) and checks them (see below). The `FATTR4_ACL`
attribute is not supported; setting it fails with `NFS4ERR_NOTSUPP` in
SETATTR and with `NFS4ERR_INVAL` when creating a file.

**What this means:**
- No fine-grained access control lists.
- No inheritance, no named users/groups in ACLs.

**Ownership of new files:** a new file, directory or symlink belongs to the
caller's UID and GID. In a setgid directory it takes the directory's group,
and new subdirectories are setgid too. A caller other than UID 0 cannot
create for another UID, nor for a group that is neither its own nor the
parent directory's (`NFS4ERR_PERM`). Only UID 0 can give a file to another
user afterwards (see below).

Owners and groups must be decimal ids; there is no mapping of names. Anything
else fails with `NFS4ERR_BADOWNER`. Linux sends numbers by default. macOS
prefers names when it sends an owner, so `chown` to another user or group
from macOS fails (`root` included); run it from a Linux client. Creating
files from macOS works, because it sends no owner for the caller's own files.

**Why no ACLs:** POSIX mode bits cover the target use case.
Full NFSv4 ACL semantics (ALLOW/DENY ACEs, inheritance flags, audit alarms)
are complex and rarely used in practice outside Windows-interop scenarios.

### Permission checks

The server checks the owner and mode bits of what a call wants to look at or
change, for the UID, GID and groups in that call. The rules are those of Linux
with ext4 behind knfsd:

- One class counts, the first that matches: owner, group, other. An owner
  with mode 0077 has no access.
- UID 0 may do everything, except execute a file that has no x bit at all.
- LOOKUP, LOOKUPP and OPEN need x on the directory, READDIR needs r. With r
  but no x a listing shows names only, no attributes.
- OPEN of an existing file needs r, w or both, as asked for. Emptying it
  in OPEN needs w. A client that wants to keep others from reading (share
  deny) needs w.
- READ is checked on every call, not only at OPEN: someone who loses the
  right in between gets `NFS4ERR_ACCESS` on the next READ. The owner can
  always read, so a file created with mode 0444 or 0000 stays usable for its
  creator, also when the open is reclaimed after a server restart. One case is
  left: if the connection breaks before the client has the answer to an OPEN
  that created such a file without O_EXCL, the client repeats the OPEN on a new
  connection, and the mode of the file, which exists by then, refuses it.
- An execute-only file (mode 0111) can be opened and read, because running a
  program over NFS reads it. ACCESS reports only x, and the client refuses a
  plain read.
- ACCESS reports what the caller may do. It never grants a change in a
  snapshot or on a read-only server.
- Snapshots keep the owners and modes of the time they were taken. A later
  `chmod 0600` does not protect the copy in an older snapshot.

Not checked: GETATTR and the use of a filehandle as such. Who has a handle can
use it without x on the path, as with `no_subtree_check` in knfsd. Targets of
symlinks can always be read. LOCK and CLOSE do not check the caller.

AUTH_SYS carries at most 16 supplementary groups per call; a user in more
groups than that may be refused. Clients cache ACCESS results for a while, so a
new mode may take some seconds to show on other clients. All AUTH_NONE callers
are the same user (UID 65534) and own each other's files.

**Changes.** The check and the change are one step, so no other call can come
in between. A directory right that is missing gives `NFS4ERR_ACCESS`; what only
an owner may do gives `NFS4ERR_PERM`.

- Creating, removing, renaming and linking need w and x on each directory
  involved. CREATE of a name that exists says so (`NFS4ERR_EXIST`) if the
  caller has x, because `mkdir -p` needs that.
- In a directory with the sticky bit (mode 1777) only the owner of an entry,
  the owner of the directory and UID 0 may remove it, rename it or rename
  something over it.
- Moving a directory to another parent also needs w on the directory itself.
- WRITE, setting the size and pNFS layouts need w. The owner can always write
  to a file by its handle, so a file created with mode 0444 can be filled.
- Only the owner and UID 0 may change the mode or set times of their choice.
  Whoever may write may set the times to the server's clock.
- Only UID 0 may change the owner. The owner may change the group to one it is
  in. Setting the value that is already there is allowed for the owner.
- A SETATTR with one attribute that is refused changes nothing.
- A write or a new size clears setuid and setgid, unless UID 0 does it. A new
  owner or group clears them for UID 0 too, except on directories: run `chmod`
  after `chown`. Setgid without x for the group stays for members of the group.
  Only members of a group can make a file setgid for it.
- LINK needs no right on the file that is linked, as in knfsd. Linux clients
  refuse it for files of others (`fs.protected_hardlinks`), other clients may
  not. The link gives no access to the data.
- `/.xattrs`, the hidden file with the extended attributes, cannot be created,
  replaced or removed by name, by UID 0 either.

**Names that collide.** Directories are sorted by a hash of the names with a secret key
per volume, so that users cannot make a directory slow with names of one hash. Who can
read the bucket or the image can read the key. It protects nothing but speed.

### Setting up a new volume

The root of a new volume belongs to UID 0 and has mode 0777 without the sticky
bit: every user may create, rename and remove entries there. To change that, use
a Linux client whose root is not squashed:

```
chmod 1777 /mnt/churn                       # or tighter
chown -hR alice:staff /mnt/churn/home/alice # what root has copied there
```

- In cluster mode do this for every junction: each one is a file system of
  its own.
- `chown` moves the quota charge to the new owner and fails with
  `NFS4ERR_DQUOT` if that quota is too small.
- macOS sends names instead of numbers, so `chown` does not work from there.
- Snapshots cannot be changed. Files in them keep their old owners.

### Delegations (RFC 7530 §9)

**Not implemented.** The server never grants open delegations or file
delegations. All `OPEN` operations complete without delegation state.

**What this means:**
- Clients cannot cache file data aggressively; every read goes to the
  server (subject to normal client attribute caching).
- No `CB_RECALL` callbacks. The server never needs to recall state from
  clients.
- Slightly higher latency for repeated reads of the same file, but simpler
  and more predictable server behavior.

**Why:** Delegations add significant protocol complexity (recall races,
client crash handling) for a performance optimization that matters most
for single-client workloads. churnfs targets shared, multi-client use
where delegations provide less benefit.

### Other intentionally unimplemented RFC 7530 features

| Feature | Section | Status |
|---|---|---|
| RPCSEC_GSS / Kerberos | §2.2 | Not implemented (see §1) |
| NFSv4 ACLs | §5.11 | Not implemented (see above) |
| Delegations | §9 | Not implemented (see above) |
| pNFS layouts | RFC 5661 §12 | Experimental, not interoperable with real 4.1 clients ([nfsv41-compliance.md](nfsv41-compliance.md)) |
| NFSv4.1 sessions | RFC 5661 §2.10 | Experimental, not interoperable with real 4.1 clients ([nfsv41-compliance.md](nfsv41-compliance.md)) |

## 4. Quotas

Per-UID block quotas are enforced (`NFS4ERR_DQUOT` on exceed). Quotas
are accounting-based, not reservations. The check and the change happen
under one lock, so two writes at the same time cannot exceed a quota together.

**Caveat:** Quotas are keyed by the file owner's UID, which for AUTH_SYS
is client-asserted (see §1). New files are charged to the caller. Quotas are a
resource-management feature, not a security boundary.

## 5. Deferred: A3 Full In-Place Overwrite

**Context:** The CoW engine currently does in-place overwrites only for
blocks allocated in the current (open) transaction group. Blocks from
prior generations with refcount 1 that are not pinned by snapshots
*could* be safely overwritten in place, but the current code CoW-clones
them instead.

**Why deferred:** The full optimization requires a write-ahead log to
remain crash-safe: overwriting a block that the last committed superblock
points to would corrupt the previous generation on crash. The current-txg
subset is crash-safe without a log (uncommitted data is simply lost on
crash, which is the defined semantics).

**Impact of deferral:** Slightly higher write amplification for
overwrite-heavy workloads on files whose blocks no snapshot shares. Not a
correctness issue.

## Summary

| Threat | Protected? |
|---|---|
| UID spoofing by network client | **No** (AUTH_SYS) |
| Eavesdropping on LAN | **No** (no encryption) |
| Malicious client exceeding quota | Partial (quotas enforced, but UID is spoofable) |
| Crash consistency | **Yes** (CoW; ping-pong superblock or manifest log) |
| Bit rot (file data, tree nodes) | Detected (CRC32C on every read from storage), not repaired |
| Bit rot (bitmap of an image) | **Yes** (CRC32C sidecars, generation fallback) |
| Unauthorized file access via mode bits | Partial (checked for reads and changes, but the UID is spoofable) |
| Fine-grained ACL bypass | N/A (ACLs not implemented) |

**Bottom line:** churnfs is a correct, crash-safe filesystem for trusted
networks. It is not a hardened multi-tenant storage system: unless `--export`
limits the clients and squashes root, every client that can reach the port can
claim to be root and then has full access to every file. Every other UID is
believed in any case. Deploy accordingly. What changes with access by key, and for which
volumes, is in the [access design](access-design.md#1-the-promise); none of it is built.
