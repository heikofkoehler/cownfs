//! Hand-rolled ONC RPC / XDR / NFSv4.0 server, with an experimental part of
//! NFSv4.1.
//!
//! No external crates: the wire format is implemented from scratch so the
//! protocol surface stays minimal and auditable.

pub mod admin_client;
pub mod backup_parse;
pub mod cli;
pub mod cluster;
pub mod drc;
pub mod exports;
pub mod layouts;
pub mod local_log;
pub mod log;
pub mod metrics;
pub mod nfs4;
pub mod perm;
pub mod referrals;
pub mod rpc;
pub mod server;
pub mod sessions;
pub mod slot;
pub mod snapshot_sched;
pub mod state;
pub mod state_log;
pub mod state_wal;
pub mod throttle;
pub mod xdr;
