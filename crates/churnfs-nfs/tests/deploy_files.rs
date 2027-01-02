//! What the files in deploy/ repeat from the code.

use std::time::Duration;

use churnfs_nfs::server::Shared;
use churnfs_object::liveness::CLOSE_LIMIT;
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
    // The round that runs, the volume at which the last pass over the log ends, and
    // three tries of the last beat: at most two calls each.
    let policy = LivenessPolicy::default();
    let call = policy.limits().call_timeout.unwrap();
    let log = policy.last_pass() + CLOSE_LIMIT;
    let stop = shared.drain_limit + shared.last_commit_limit + log + 10 * call;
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

/// The image cannot know whether a directory in it lasts. The example gives each
/// server a volume of its own, and the unit has the default directory.
#[test]
fn a_log_is_only_where_it_lasts() {
    let read = |file: &str| {
        let path = format!("{}/../../deploy/{file}", env!("CARGO_MANIFEST_DIR"));
        std::fs::read_to_string(&path).expect(&path)
    };
    let image = read("Dockerfile");
    let start = image.lines().find(|l| l.starts_with("ENTRYPOINT"));
    let want = r#""churnfs-server", "--log-dir", "none"]"#;
    assert!(start.unwrap().ends_with(want), "{start:?}");
    let example = read("compose.yaml");
    for n in ["n1", "n2"] {
        let command = format!(r#""--node-id", "{n}", "--log-dir", "/var/lib/churnfs","#);
        let volume = format!(r#"volumes: ["{n}:/var/lib/churnfs"]"#);
        assert!(
            example.contains(&command) && example.contains(&volume),
            "{n}"
        );
    }
    let unit = read("churnfs@.service");
    assert!(unit.contains("\nStateDirectory=churnfs/%i\n") && !unit.contains("--log-dir none"));
}
