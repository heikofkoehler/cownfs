//! Flag checking in churnfs-server: --cluster refuses the flags it does not
//! use instead of ignoring them, and no mode takes an unknown flag for the
//! image path.
//!
//! No store is needed: without AWS_ACCESS_KEY_ID a cluster node that gets
//! past the flag check stops at once with exit 1, before any connection.

use std::process::Command;

const URI: &str = "s3://b/r";

/// Runs the server with `args`; returns its exit code and stderr.
fn server(args: &[&str]) -> (Option<i32>, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
        .args(args)
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY")
        .output()
        .expect("spawn churnfs-server");
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn unsupported(flag: &str) -> String {
    format!("{flag} is not supported with --cluster")
}

#[test]
fn cluster_rejects_unsupported_flags() {
    let cases: [(&str, Option<&str>); 13] = [
        ("--snapshot-policy", Some("hourly:24")),
        ("--quota", Some("1000:100")),
        ("--max-clients", Some("10")),
        ("--overflow-addr", Some("127.0.0.1:2050")),
        ("--state-wal", Some("/tmp/never-created.wal")),
        ("--state-log-addr", Some("127.0.0.1:2051")),
        ("--tail-state", Some("127.0.0.1:2051")),
        ("--promote-on-primary-loss", None),
        ("--read-only", None),
        ("--referrals", Some("/tmp/never-created.conf")),
        ("--ds-addr", Some("127.0.0.1:2052")),
        ("--lease-ttl", Some("30")),
        ("--force-takeover", None),
    ];
    for (flag, value) in cases {
        let mut args = vec!["--cluster", flag];
        args.extend(value);
        args.push(URI);
        let (code, err) = server(&args);
        assert_eq!(code, Some(2), "{flag}: {err}");
        assert!(err.contains(&unsupported(flag)), "{flag}: {err}");
    }
}

#[test]
fn cluster_reports_every_unsupported_flag() {
    let (code, err) = server(&[
        "--cluster",
        "--snapshot-policy",
        "daily:7",
        "--max-clients",
        "10",
        URI,
    ]);
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains(&unsupported("--snapshot-policy")), "{err}");
    assert!(err.contains(&unsupported("--max-clients")), "{err}");
}

#[test]
fn cluster_accepts_its_flags() {
    let token = std::env::temp_dir().join(format!("p73-{}.token", std::process::id()));
    std::fs::write(&token, "s3cret\n").unwrap();
    #[rustfmt::skip]
    let args = [
        "--cluster",
        "--node-id", "n1",
        "--server-id", "7",
        "--log-level", "debug",
        "--heartbeat-ms", "500",
        "--stale-ms", "4000",
        "--stale-margin-ms", "2000",
        "--gc-delay-secs", "2",
        "--grace-period-secs", "0",
        "--txg-interval-ms", "50",
        "--admin-addr", "127.0.0.1:0",
        "--admin-token-file", token.to_str().unwrap(),
        "--export", "10.0.0.5/32:rw,no_root_squash",
        "--export", "10.0.0.0/24:rw,root_squash",
        URI,
        "127.0.0.1:0",
    ];
    let (code, err) = server(&args);
    let _ = std::fs::remove_file(&token);
    assert_eq!(code, Some(1), "{err}");
    assert!(err.contains("AWS_ACCESS_KEY_ID"), "{err}");
}

#[test]
fn cluster_refuses_a_bad_export_rule() {
    let (code, err) = server(&["--cluster", "--export", "10.0.0.5/24", URI]);
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("error: --export: '10.0.0.5/24'"), "{err}");
}

#[test]
fn unknown_flag_is_refused() {
    let (code, err) = server(&["--snapshot-polcy", "daily:7", "/nonexistent/cow.img"]);
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("unknown flag --snapshot-polcy"), "{err}");

    let (code, err) = server(&["--cluster", "--bogus", URI]);
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("unknown flag --bogus"), "{err}");
}
