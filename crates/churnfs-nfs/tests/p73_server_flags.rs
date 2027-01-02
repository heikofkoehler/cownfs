//! Flag checking in churnfs-server: --cluster refuses the flags it does not
//! use instead of ignoring them, and no mode takes an unknown flag for the
//! image path.
//!
//! No store is needed: without AWS_ACCESS_KEY_ID a cluster node that gets
//! past the flag check stops at once with exit 1, before any connection. So
//! does one whose own name does not resolve.

#[path = "common/careless_store.rs"]
mod careless_store;
#[path = "../../churnfs-core/tests/common/image.rs"]
mod image_file;
#[path = "common/port.rs"]
mod port;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Command;
use std::time::{Duration, Instant};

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
        "--durability", "local",
        "--log-dir", "none",
        "--log-dir", "/tmp/never-created",
        "--log-size", "1G",
        "--log-dir-may-vanish",
        "--admin-addr", "127.0.0.1:0",
        "--admin-token-file", token.to_str().unwrap(),
        "--export", "10.0.0.5/32:rw,no_root_squash",
        "--export", "10.0.0.0/24:rw,root_squash",
        "--client-ops-per-sec", "500",
        "--client-mib-per-sec", "100",
        "--file-mib-per-sec", "50.5",
        "--file-max-writers", "10",
        "--max-connections", "2",
        "--segment-cache-mib", "64",
        "--max-volumes", "1000",
        URI,
        "127.0.0.1:0",
    ];
    let (code, err) = server(&args);
    let _ = std::fs::remove_file(&token);
    assert_eq!(code, Some(1), "{err}");
    assert!(err.contains("AWS_ACCESS_KEY_ID"), "{err}");
    let limits = "limits: client-ops/s 500, client-MiB/s 100, file-MiB/s 50.5, \
                  writers per file 10, connections 2\n";
    assert!(err.contains(limits), "{err}");
}

/// Each beat lists all volumes of the node, so there is a limit to the limit.
#[test]
fn a_node_serves_one_to_a_thousand_volumes() {
    for bad in ["0", "1001"] {
        let (code, err) = server(&["--cluster", "--node-id", "n1", "--max-volumes", bad, URI]);
        assert_eq!(code, Some(2), "{err}");
        let want = format!("error: --max-volumes: '{bad}' is not ");
        assert!(err.contains(&want), "{err}");
    }
    for args in [&[URI][..], &["--read-only", URI], &["/nonexistent/cow.img"]] {
        let (code, err) = server(&[&["--max-volumes", "2"], args].concat());
        assert_eq!(code, Some(2), "{args:?}: {err}");
        let want = "error: --max-volumes: only with --cluster\n";
        assert!(err.contains(want), "{args:?}: {err}");
    }
}

/// A node that takes a volume back must not go by the locks it had there before:
/// others may have got them meanwhile.
#[test]
fn locks_in_a_file_are_only_for_an_image() {
    let wal = ["--state-wal", "/tmp/never-created.wal"];
    for args in [&[URI][..], &["--force-takeover", URI]] {
        let (code, err) = server(&[&wal, args].concat());
        assert_eq!(code, Some(2), "{args:?}: {err}");
        let want = "error: --state-wal: only for an image file: another node may have had";
        assert!(err.contains(want), "{args:?}: {err}");
    }
    let (code, err) = server(&[&wal[..], &["/nonexistent/cow.img"]].concat());
    assert_eq!(code, Some(1), "{err}");
}

/// The hostname may not be a name others can find: the id is given.
#[test]
fn cluster_needs_a_node_id() {
    let (code, err) = server(&["--cluster", URI]);
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("error: --cluster needs --node-id\n"), "{err}");
}

/// Exit 2, as for every wrong call: a supervisor does not repeat it.
#[test]
fn a_start_without_a_volume_is_a_wrong_call() {
    let cases: [&[&str]; 4] = [
        &[],
        &["--node-id", "n1"],
        &["--cluster", "--node-id", "n1"],
        &["--read-only"],
    ];
    for args in cases {
        let (code, err) = server(args);
        assert_eq!(code, Some(2), "{args:?}: {err}");
        assert!(!err.contains("panicked"), "{args:?}: {err}");
        let named = err.contains("error: no image or volume given\n");
        assert_eq!(named, !args.is_empty(), "{args:?}: {err}");
    }
}

/// Exit 2 before the volume is opened. Later, each start of a supervisor would
/// take it over first. There is no image, and no key for the bucket: whoever
/// gets to the volume exits with 1.
#[test]
fn a_wrong_value_is_found_before_the_volume_is_opened() {
    let dir = std::env::temp_dir();
    let bad = dir.join(format!("p73-{}.referrals", std::process::id()));
    std::fs::write(&bad, "2 other:2049\n").unwrap();
    let at = "127.0.0.1:0";
    #[rustfmt::skip]
    let cases: [(&[&str], &str, &str); 8] = [
        (&["--snapshot-policy", "hourly=24"], at, "error: --snapshot-policy: "),
        (&["--snapshot-policy", ""], at, "error: --snapshot-policy: "),
        (&["--read-only", "--snapshot-policy", "x"], at, "error: --snapshot-policy: "),
        (&["--referrals", "/nonexistent/r.conf"], at, "error: --referrals: /nonexistent/r.conf: "),
        (&["--referrals", bad.to_str().unwrap()], at, "line 1"),
        (&[], "127.0.0.1", "error: cannot listen on '127.0.0.1'"),
        (&[], "0.0.0.0:99999", "error: cannot listen on '0.0.0.0:99999'"),
        (&["--cluster", "--node-id", "n1"], "0.0.0.0:nfs", "error: cannot listen on "),
    ];
    for volume in ["/nonexistent/cow.img", URI] {
        for (flags, addr, want) in cases {
            let (code, err) = server(&[flags, &[volume, addr]].concat());
            assert_eq!(code, Some(2), "{volume} {flags:?} {addr}: {err}");
            assert!(err.contains(want), "{volume} {flags:?} {addr}: {err}");
            assert!(!err.contains("panicked"), "{volume} {flags:?}: {err}");
        }
        // A name may resolve later: not a wrong call, but found as early.
        let (code, err) = server(&[volume, "n1.invalid:2049"]);
        assert_eq!(code, Some(1), "{volume}: {err}");
        let want = "error: cannot listen on 'n1.invalid:2049'";
        assert!(err.contains(want), "{volume}: {err}");
    }
    let _ = std::fs::remove_file(&bad);
}

#[test]
fn a_node_id_that_does_not_resolve_is_refused() {
    let out = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
        .args(["--cluster", "--node-id", "n1.invalid", URI, "127.0.0.1:0"])
        // Nobody listens there, and nobody is asked.
        .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env("AWS_REGION", "us-east-1")
        .env_remove("CHURNFS_ETCD")
        .env_remove("CHURNFS_S3_CONDITIONAL")
        .output()
        .expect("spawn churnfs-server");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    let want = "error: node id n1.invalid does not resolve to an address\n";
    assert!(err.contains(want), "{err}");
}

/// A setting of an earlier version ends the start in every mode, before the
/// store is asked: nobody listens there.
#[test]
fn old_settings_are_refused() {
    let modes = [&[][..], &["--read-only"], &["--cluster", "--node-id", "n1"]];
    let settings = [
        ("CHURNFS_ETCD", "http://127.0.0.1:1"),
        ("CHURNFS_S3_CONDITIONAL", "0"),
    ];
    for mode in modes {
        for (name, value) in settings {
            let out = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
                .args(mode)
                .args([URI, "127.0.0.1:0"])
                .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
                .env("AWS_ACCESS_KEY_ID", "test")
                .env("AWS_SECRET_ACCESS_KEY", "test")
                .env_remove("CHURNFS_ETCD")
                .env_remove("CHURNFS_S3_CONDITIONAL")
                .env(name, value)
                .output()
                .expect("spawn churnfs-server");
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{mode:?} {name}: {err}");
            assert!(err.contains(name), "{mode:?}: {err}");
            assert!(err.contains("Unset it"), "{mode:?} {name}: {err}");
        }
    }
}

/// A server that is going to write tests the store before anything else, even
/// before its session. One that only reads does not.
#[test]
fn a_store_that_ignores_conditional_writes_is_refused() {
    let modes = [
        &[][..],
        &["--force-takeover"],
        &["--cluster", "--node-id", "localhost"],
        &["--read-only"],
    ];
    for mode in modes {
        let (url, seen) = careless_store::start();
        let out = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
            .args(mode)
            .args(["--log-dir", "none", URI, "127.0.0.1:0"])
            .env("AWS_ENDPOINT_URL", url)
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env_remove("AWS_SESSION_TOKEN")
            .output()
            .expect("spawn churnfs-server");
        let err = String::from_utf8_lossy(&out.stderr);
        // Without the check the next complaint is about the missing volume.
        assert_eq!(out.status.code(), Some(1), "{mode:?}: {err}");
        let writes = mode != ["--read-only"];
        let refused = err.contains("ignores If-None-Match");
        assert_eq!(refused, writes, "{mode:?}: {err}");
        let seen = seen.lock().unwrap();
        let mut puts = seen.iter().filter(|r| r.starts_with("put "));
        assert!(puts.all(|r| r.contains("/cluster/check/")), "{seen:?}");
        assert_eq!(seen.iter().any(|r| r.contains("check")), writes, "{mode:?}");
    }
}

/// Nobody loses changes by a word that was forgotten. With it both kinds of server
/// go on, here to the missing credentials.
#[test]
fn the_volumes_to_give_up_are_named() {
    for cluster in [&[][..], &["--cluster", "--node-id", "localhost"]] {
        let with = |flag: &str| server(&[cluster, &[flag, URI, "127.0.0.1:0"]].concat());
        let (code, err) = with("--accept-log-loss=");
        assert_eq!(code, Some(2), "{err}");
        assert!(err.contains("--accept-log-loss=: needs a value"), "{err}");
        for flag in ["--accept-log-loss", "--accept-log-loss=v"] {
            let (code, err) = with(flag);
            assert_eq!(code, Some(1), "{flag}: {err}");
            assert!(err.contains("AWS_ACCESS_KEY_ID"), "{flag}: {err}");
        }
    }
}

/// Nobody shall believe by a typo that changes are stored, or that they are not.
#[test]
fn metadata_sync_is_on_or_off() {
    for cluster in [false, true] {
        for value in [Some("yes"), Some(""), Some("ON"), None] {
            let mut args = vec!["/tmp/never-created.img", "--metadata-sync"];
            args.extend(value);
            if cluster {
                args.splice(0..1, ["--cluster", "--node-id", "n1", URI]);
            }
            let (code, err) = server(&args);
            assert_eq!(code, Some(2), "{args:?}: {err}");
            assert!(err.contains("error: --metadata-sync: "), "{args:?}: {err}");
        }
    }
}

/// The level of the promise to clients is never a guess.
#[test]
fn the_options_about_durability_are_checked() {
    let image = "/nonexistent/cow.img";
    let refused = |args: &[&str], want: &str| {
        let (code, err) = server(args);
        assert_eq!(code, Some(2), "{args:?}: {err}");
        assert!(err.contains(&format!("error: {want}")), "{args:?}: {err}");
    };
    for (flag, bad) in [
        ("--durability", "both"),
        ("--durability", ""),
        ("--log-dir", ""),
        ("--log-size", "8"),
        ("--log-size", "ten"),
    ] {
        refused(&[flag, bad, URI], &format!("{flag}: '{bad}' is not "));
    }
    for flag in ["--durability", "--log-dir", "--log-size"] {
        refused(&[URI, flag], &format!("{flag}: needs a value\n"));
    }
    let twice = ["--durability", "s3", "--durability", "local", URI];
    refused(&twice, "--durability: given twice\n");
    for flag in [
        &["--durability", "s3"][..],
        &["--log-dir", "/tmp/never-created"],
        &["--log-size", "1G"],
        &["--log-dir-may-vanish"],
    ] {
        let want = format!("{}: only for a volume in a bucket\n", flag[0]);
        refused(&[flag, &[image]].concat(), &want);
        let want = format!("{}: not with --read-only", flag[0]);
        refused(&[flag, &["--read-only", URI]].concat(), &want);
    }
    for value in ["on", "off"] {
        let sync = ["--metadata-sync", value];
        let want = "--metadata-sync: only for an image file; a volume in a bucket has --durability";
        refused(&[&sync[..], &[URI]].concat(), want);
        refused(
            &[&sync[..], &["--cluster", "--node-id", "n1", URI]].concat(),
            want,
        );
        // For an image it is fine: only that is missing.
        assert_eq!(server(&[&sync[..], &[image]].concat()).0, Some(1));
    }
    // As the server image begins, for everything it may serve.
    for args in [&[image][..], &["--read-only", image], &["--read-only", URI]] {
        let (code, err) = server(&[&["--log-dir", "none"], args].concat());
        assert_eq!(code, Some(1), "{args:?}: {err}");
    }
}

/// One place gives the server a log, the one of its session, which the next start
/// would repeat. So the order of merging cannot make a server promise too much.
#[test]
fn the_log_is_used_in_one_place() {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut dirs = vec![src];
    let mut found = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let text = std::fs::read_to_string(&path).unwrap();
            // Makes a log without a session.
            let made = text.contains("NodeLog::of(");
            assert!(!made || name == "tests.rs", "{}", path.display());
            for (n, line) in text.lines().enumerate() {
                if line.contains(".use_log(") {
                    let before: Vec<&str> = text.lines().take(n).collect();
                    let f = before.iter().rev().find(|l| l.starts_with("fn "));
                    found.push((name.clone(), f.map_or("", |f| f).to_string()));
                }
            }
        }
    }
    found.retain(|(file, _)| file != "tests.rs");
    for (file, f) in found {
        assert!(
            file == "churnfs-server.rs" && f.starts_with("fn begin_replies("),
            "{file}: {f}"
        );
    }
}

/// Two nodes with the same number could take each other's stateids for their own.
#[test]
fn a_server_id_is_a_number() {
    for cluster in [false, true] {
        for value in ["n1", "-1", "4294967296", ""] {
            let mut args = vec!["/tmp/never-created.img", "--server-id", value];
            if cluster {
                args.splice(0..1, ["--cluster", "--node-id", "n1", URI]);
            }
            let (code, err) = server(&args);
            assert_eq!(code, Some(2), "{args:?}: {err}");
            assert!(err.contains("error: --server-id: "), "{args:?}: {err}");
        }
    }
    let (code, err) = server(&["/tmp/never-created.img", "--server-id"]);
    assert_eq!(code, Some(2), "{err}");
}

/// Nobody gets a default where a value was meant, and every error is named.
#[test]
fn a_wrong_or_missing_value_is_never_ignored() {
    let numbers = [
        "--gc-delay-secs",
        "--grace-period-secs",
        "--heartbeat-ms",
        "--lease-ttl",
        "--max-clients",
        "--stale-margin-ms",
        "--stale-ms",
        "--txg-interval-ms",
        "--max-volumes",
    ];
    let addresses = [
        "--admin-addr",
        "--ds-addr",
        "--state-log-addr",
        "--tail-state",
    ];
    let image = "/nonexistent/cow.img";
    let refused = |args: &[&str], want: &str| {
        let (code, err) = server(args);
        assert_eq!(code, Some(2), "{args:?}: {err}");
        assert!(err.contains(want), "{args:?}: {err}");
    };
    for (flags, bad) in [
        (&numbers[..], "30s"),
        (&numbers[..], "-1"),
        (&addresses[..], "3049"),
        (&addresses[..], "n1:nfs"),
        (&["--log-level"][..], "verbose"),
        (&["--quota"][..], "1000"),
        (&["--quota"][..], "1000:10G"),
        (&["--node-id", "--overflow-addr"][..], ""),
        (&["--overflow-addr"][..], "n1:nfs"),
        // Numbers that would stop the server later, or keep it busy for nothing.
        (
            &[
                "--heartbeat-ms",
                "--stale-ms",
                "--txg-interval-ms",
                "--lease-ttl",
            ][..],
            "0",
        ),
        (&numbers[..4], "18446744073709551615"),
        (&numbers[5..], "18446744073709551615"),
    ] {
        for flag in flags {
            refused(
                &[flag, bad, image],
                &format!("error: {flag}: '{bad}' is not "),
            );
        }
    }
    let texts = [
        "--admin-token-file",
        "--export",
        "--node-id",
        "--overflow-addr",
        "--referrals",
        "--snapshot-policy",
        "--state-wal",
    ];
    for flag in numbers.iter().chain(&addresses).chain(&texts) {
        let want = format!("error: {flag}: needs a value\n");
        refused(&[image, flag], &want);
        refused(&[flag, "--read-only", image], &want);
    }
    refused(
        &["--stale-ms", "3999", image],
        "error: --heartbeat-ms (2000) must be at most half of --stale-ms (3999)\n",
    );
    // Good values: only the image is missing.
    for (flag, value) in [
        ("--stale-ms", "4000"),
        ("--overflow-addr", "10.0.0.2"),
        ("--overflow-addr", "fd00::2049"),
        ("--admin-addr", "[::1]:0"),
    ] {
        let (code, err) = server(&[flag, value, image]);
        assert_eq!(code, Some(1), "{flag}: {err}");
    }
    for args in [
        ["--stale-ms", "x", "--stale-ms", "4000", image],
        ["--stale-ms", "4000", image, "--stale-ms", "4000"],
    ] {
        refused(&args, "error: --stale-ms: given twice\n");
    }
    refused(
        &[image, "127.0.0.1:0", "extra"],
        "error: 'extra' is one argument too many\n",
    );
    // A good quota does not hide the bad one after it.
    refused(
        &["--quota", "1:2", "--quota", "x:2", image],
        "error: --quota: 'x:2' is not <uid>:<blocks>\n",
    );
    let (_, err) = server(&["--stale-ms", "x", "--gc-delay-secs", "y", image]);
    assert!(
        err.contains("--stale-ms: 'x'") && err.contains("--gc-delay-secs: 'y'"),
        "{err}"
    );
}

/// An image may have the name that is also the value of a flag.
#[test]
fn a_value_is_not_taken_for_the_image() {
    let (code, err) = server(&["--node-id", "n1", "n1", "127.0.0.1:0"]);
    assert_eq!(code, Some(1), "{err}");
    assert!(err.contains("error: open n1: "), "{err}");
}

/// A limit the server cannot read ends the start, in both modes.
#[test]
fn a_bad_limit_is_refused() {
    let rates = [
        "--client-ops-per-sec",
        "--client-mib-per-sec",
        "--file-mib-per-sec",
    ];
    let counts = [
        "--file-max-writers",
        "--max-connections",
        "--segment-cache-mib",
    ];
    let bad = |flag: &str, value: &str| {
        for args in [
            vec![flag, value, "/nonexistent/cow.img"],
            vec!["--cluster", flag, value, URI],
        ] {
            let (code, err) = server(&args);
            assert_eq!(code, Some(2), "{args:?}: {err}");
            assert!(err.contains(&format!("error: {flag}")), "{args:?}: {err}");
        }
    };
    for flag in rates.iter().chain(&counts) {
        for value in ["", "-1", "nan", "inf", "ten", "--read-only"] {
            bad(flag, value);
        }
        let (code, err) = server(&["/nonexistent/cow.img", flag]);
        assert_eq!(code, Some(2), "{flag}: {err}");
        assert!(
            err.contains(&format!("error: {flag}: needs a value\n")),
            "{err}"
        );
    }
    for flag in counts {
        bad(flag, "1.5");
    }
    // As bytes it is more than fits in a number.
    bad("--segment-cache-mib", "17592186044416");
}

/// Stops the server also when a test fails.
struct Server(std::process::Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn connect(addr: &str) -> TcpStream {
    let start = Instant::now();
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => break s,
            Err(e) => assert!(start.elapsed() < Duration::from_secs(20), "{addr}: {e}"),
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The answer of the admin port that belongs to NFS port `port`.
fn admin(port: u16, path: &str) -> String {
    let mut s = connect(&format!("127.0.0.1:{}", port + 1000));
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(s, "GET {path} HTTP/1.1\r\n\r\n").unwrap();
    let mut text = String::new();
    s.read_to_string(&mut text).unwrap();
    text
}

fn image(name: &str) -> std::path::PathBuf {
    let img = std::env::temp_dir().join(format!("p73-{}-{name}.img", std::process::id()));
    let _ = std::fs::remove_file(&img);
    let mut fs = churnfs_core::engine::Fs::format(&img, 4096).expect("format");
    fs.commit().expect("commit");
    image_file::close_image(fs, &img);
    img
}

/// A process that may open few files serves fewer connections and keeps
/// answering. A soft limit is raised first.
#[test]
fn connections_leave_open_files_for_the_rest() {
    let img = image("files");
    for (ulimit, shown) in [("-n 256", 128), ("-Sn 256", 1000)] {
        let port = port::free_port();
        let nfs = format!("127.0.0.1:{port}");
        let log = img.with_extension("log");
        let child = Command::new("sh")
            .arg("-c")
            .arg(format!("ulimit {ulimit} && exec \"$0\" \"$@\""))
            .arg(env!("CARGO_BIN_EXE_churnfs-server"))
            .args(["--max-connections", "1000"])
            .arg(&img)
            .arg(&nfs)
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .expect("spawn churnfs-server");
        let child = Server(child);
        let slowly = |i| {
            // The system keeps only so many that were not accepted yet.
            if i % 20 == 0 {
                std::thread::sleep(Duration::from_millis(30));
            }
            connect(&nfs)
        };
        let mut open: Vec<TcpStream> = (0..300).map(slowly).collect();
        let start = Instant::now();
        let (served, refused) = (shown.min(300), 300 - shown.min(300));
        // Another test that looks for a free port may add one to the refused.
        let want = |m: &str| {
            let total = m
                .lines()
                .find_map(|l| l.strip_prefix("churnfs_connections_refused_total "));
            m.contains(&format!("\nchurnfs_connections {served}\n"))
                && total.is_some_and(|n| n.parse::<usize>().unwrap() >= refused)
        };
        loop {
            let metrics = admin(port, "/metrics");
            if want(&metrics) {
                break;
            }
            let late = start.elapsed() >= Duration::from_secs(20);
            assert!(!late, "{ulimit}, {served}, {refused}: {metrics}");
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(admin(port, "/healthz").contains(" 200 "), "{ulimit}");
        // The first ones are served, the others were closed.
        for (i, s) in open.iter_mut().enumerate() {
            s.set_read_timeout(Some(Duration::from_millis(if i < served {
                1
            } else {
                10_000
            })))
            .unwrap();
            let got = s.read(&mut [0; 1]);
            let closed = match &got {
                Ok(n) => *n == 0,
                Err(e) => e.kind() == std::io::ErrorKind::ConnectionReset,
            };
            assert_eq!(closed, i >= served, "{ulimit}, {i}: {got:?}");
        }
        drop(child);
        let text = std::fs::read_to_string(&log).unwrap();
        let line = format!("writers per file off, connections {shown}\n");
        assert!(text.contains(&line), "{text}");
        assert_eq!(
            text.contains("warning: at most 128 connections"),
            shown == 128
        );
        assert!(!text.contains("cannot accept"), "{text}");
        let _ = std::fs::remove_file(&log);
    }
    let _ = std::fs::remove_file(&img);
}

/// The real server: the values of the flags are not taken for the image or
/// the address, and the connection limit is the one that was given.
#[test]
fn the_connection_limit_is_a_flag() {
    let img = image("conns");
    let port = port::free_port();
    let nfs = format!("127.0.0.1:{port}");
    #[rustfmt::skip]
    let mut child = Command::new(env!("CARGO_BIN_EXE_churnfs-server"))
        .args(["--max-connections", "2"])
        .args(["--file-max-writers", "7", "--client-ops-per-sec", "0"])
        .arg(&img)
        .args(["--file-mib-per-sec", "9", &nfs, "--client-mib-per-sec", "8"])
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn churnfs-server");

    let metrics = || admin(port, "/metrics");
    let wait_for = |line: &str| {
        let start = Instant::now();
        while !metrics().contains(line) {
            assert!(start.elapsed() < Duration::from_secs(20), "{line}");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let first = connect(&nfs);
    let second = connect(&nfs);
    wait_for("\nchurnfs_connections 2\n");
    let mut third = connect(&nfs);
    third
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!(third.read(&mut [0; 1]).unwrap_or(0), 0);
    wait_for("\nchurnfs_connections_refused_total 1\n");
    // One goes, and there is room again.
    drop(first);
    wait_for("\nchurnfs_connections 1\n");
    let fourth = connect(&nfs);
    wait_for("\nchurnfs_connections 2\n");
    assert!(metrics().contains("\nchurnfs_connections_refused_total 1\n"));

    drop((second, fourth));
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_file(&img);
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
