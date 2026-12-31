# CI Plan: Tests, Fuzz, Loom

> **Superseded** (2026-12-28). Kept for history; statements about the code may be out of date. Current plan: [federation-readiness-plan.md](federation-readiness-plan.md). What CI runs is defined in [.github/workflows/](../.github/workflows/).

## Where CI Runs

On GitHub Actions (ubuntu runners). A job there may take 6 hours at most, which
is why the fuzz targets run as separate jobs. There are no 16-core runners for
the P4 gate, so CI skips it.

## PR Checks (fast, every PR)

Already in `.github/workflows/pr.yml`:
- `cargo fmt --check`
- `cargo build --workspace --all-targets` (warning-free)
- `cargo test --workspace --exclude churnfs-bench` (skips `p4_parallel_reads_scale`, which needs 16 cores, and the `--ignored` nightly tests)
- The object store tests on RustFS and etcd

**To add**: clippy with `-D warnings` for new code.

## Nightly Jobs (slow, 1-hour runs)

Defined in `.github/workflows/nightly.yml`. Not described below: the check with
random faults that no acknowledged change is lost, and the Compose tests with
kernel NFS clients (`e2e.yml`, see [e2e](../e2e/README.md)).

### 1. Fuzz (6 targets × 1 hour each)

**Targets** (in `fuzz/fuzz_targets/`):
- `fuzz_rpc_frame` — RPC framing parser
- `fuzz_xdr_compound` — XDR/COMPOUND decoder
- `fuzz_decode_node` — B-tree node decoder
- `fuzz_superblock` — Superblock parser
- `fuzz_referral` — Referral table parser
- `fuzz_backup` — Backup stream parser

**Requirements**:
- Nightly Rust toolchain (`rustup toolchain install nightly`)
- `cargo fuzz` (`cargo install cargo-fuzz`)
- Each target: `cargo fuzz run <target> -- -max_total_time=3600`
- The corpus is in `fuzz/corpus/<target>/`, which git ignores, so each night starts without one

**Resources**: 1 CPU per target; each target is a job of its own.

### 2. Loom (concurrency model checking)

**Tests**: the models in `crates/churnfs-core/tests/t4_loom.rs`. They run on the real `TxgCoord` (`crates/churnfs-core/src/txg.rs`).

**Command**: `RUSTFLAGS="--cfg loom" cargo test --release -p churnfs-core --test t4_loom` (loom requires release mode; without the flag the file is empty)

**Resources**: Little. All models together take under a second on a laptop; most of the time is the build.

**Note**: The models cover `TxgCoord` only, not `Fs`, its lock or its I/O.

### 3. T7 Chaos (1-hour SIGKILL loop)

**Test**: `cargo test --release --test t7_chaos t7_chaos_nightly -- --ignored --nocapture`

**What it does**: Spawns real `churnfs-server`, does FILE_SYNC writes with ledger, random SIGKILL, restart, verifies ledger + fsck. Loops for 1 hour.

**Resources**: Needs to bind to 127.0.0.1 ports; uses temp files. 1 CPU.

### 4. P4 Scaling Gate (16-core only)

**Test**: `cargo test --release --test p4_parallel_reads`

**Requirement**: 16-core machine to verify 8× scaling. Fails RED by design on smaller hosts.

## Current Status

- Done: PR workflow (fmt, build, test, object store)
- Done: nightly workflow (fuzz, loom, acknowledgement check, chaos)
- Done: nightly Compose e2e workflow
- Open: clippy in the PR checks
- Open: a fuzz corpus that is kept from night to night
- Open: a 16-core runner for the P4 gate
