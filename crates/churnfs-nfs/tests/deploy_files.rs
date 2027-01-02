//! What the files in deploy/ repeat from the code.

use std::time::Duration;

use churnfs_nfs::server::Shared;
use churnfs_object::LivenessPolicy;

/// The value of every line `key` + seconds + `end` in a file of deploy/.
fn seconds(file: &str, key: &str, end: &str) -> Vec<Duration> {
    let path = format!("{}/../../deploy/{file}", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).expect(&path);
    text.lines()
        .filter_map(|l| l.trim().strip_prefix(key))
        .map(|v| {
            let secs = v.trim().strip_suffix(end).and_then(|n| n.parse().ok());
            Duration::from_secs(secs.unwrap_or_else(|| panic!("{file}: {key}{v}")))
        })
        .collect()
}

/// A supervisor that kills a server in its last commit makes a crash of a
/// clean stop.
#[test]
fn a_supervisor_waits_longer_than_a_stop_can_take() {
    let img = std::env::temp_dir().join(format!("deploy-files-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    let shared = Shared::new(churnfs_core::engine::Fs::format(&img, 4096).expect("format"));
    // The round that runs, and three tries of the last beat: at most two
    // calls each.
    let call = LivenessPolicy::default().limits().call_timeout.unwrap();
    let stop = shared.drain_limit + shared.last_commit_limit + 8 * call;
    drop(shared);
    let _ = std::fs::remove_file(&img);

    for (file, key, end) in [
        ("churnfs@.service", "TimeoutStopSec=", ""),
        ("compose.yaml", "stop_grace_period:", "s"),
    ] {
        let given = seconds(file, key, end);
        assert!(!given.is_empty(), "{file} has no {key}");
        for g in given {
            assert!(g >= stop, "{file}: {key} {g:?}, a stop may take {stop:?}");
        }
    }
}
