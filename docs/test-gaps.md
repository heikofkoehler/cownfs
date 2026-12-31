# Test Gap Analysis

> **Superseded** (2026-12-28). Kept for history; statements about the code may be out of date. Current plan: [federation-readiness-plan.md](federation-readiness-plan.md).

Date: 2026-10-02

## Critical gaps (would have caught the Mac mount bug)

### 1. Non-blocking socket race — FIXED, TESTED

**Bug:** `serve_concurrent` set listener to non-blocking; accepted sockets
inherited non-blocking mode; `serve_connection` failed on first read with
`WouldBlock`; Mac saw "connection reset by peer."

**Why tests missed it:** Test clients send requests immediately after
connect, so data is already available when server reads (no WouldBlock).
Race condition only manifests with timing delays.

**Fix:** Set accepted sockets back to blocking.

**Test:** `p30_slow_client` connects, waits, then sends, which forces the
server to block on read.

### 2. Throttling integration — TESTED

**Status:** `p28_throttle` tests the token buckets in isolation,
`p84_limits` what a client gets when it exceeds a limit. Not tested: how a
kernel client behaves under a limit.

### 3. Metrics/health endpoints — TESTED

**Status:** `p31_metrics` parses all of `/metrics`, checks that labels come
from fixed lists and that the numbers of a volume are there during an outage,
and reads `/healthz`. `p70_object_volume_server` reads `/metrics` of the
program over RustFS. Not tested: a real Prometheus server.

## Medium gaps

### 4. Graceful shutdown — TESTED

**Status:** `p32_shutdown` sends SIGTERM to a server process and checks that
the data is committed. Not tested: the 30 s limit for connections that do not
end.

### 5. Lease background renewal — TESTED

**Status:** `p27_lease` tests acquire/renew/release/check, `p33_lease_renewal`
that a running server keeps its lease.

### 6. Audit log format — TESTED

**Status:** `p45_audit` checks the JSON of a line. Not tested: that the server
writes it to stderr.

## Low gaps (nice to have)

### 7. Error code coverage

Some `FsError` variants may not have NFS mapping tests:
- `FsError::Corrupt` → `NFS4ERR_IO` ✓ (tested in p27_conformance)
- `FsError::NoSpace` → `NFS4ERR_NOSPC` ✓ (constant verified)
- Others: need audit

### 8. Large file edge cases

- Files > 1MB (multi-block reads with checksums)
- Sparse files with holes at block boundaries ✓ (`sparse_files`, against a model)
- Concurrent reads/writes to same file

### 9. Snapshot edge cases

- Checksum verification on snapshot reads ✓ (tested in p28_reliability)
- Snapshot of empty file
- Snapshot restore with corrupted data

## Recommendations

**P0 (fixed):**
1. ✅ Throttling integration test (NFS op → DELAY)
2. ✅ Slow-client regression test (caught the socket bug)
3. ✅ Metrics/health endpoint test

**P1 (fixed):**
4. ✅ Graceful shutdown test (subprocess + SIGTERM)
5. ✅ Lease renewal thread test

**P2:**
6. ✅ Audit log format test
7. Large file stress tests
8. Snapshot edge cases
