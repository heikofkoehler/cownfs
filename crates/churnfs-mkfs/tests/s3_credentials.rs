//! Where the S3 credentials come from, checked on the requests that the
//! binary sends to a stub server. The stub refuses every S3 request, so
//! mkfs always fails; what counts is how the requests are signed.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const ROLE: &str = r#"{"AccessKeyId":"ROLEKEY","SecretAccessKey":"rolesecret",
    "Token":"roletoken","Expiration":"2099-01-01T00:00:00Z"}"#;

/// Requests as the stub saw them: the request line, then the headers.
type Seen = Arc<Mutex<Vec<Vec<String>>>>;

/// Serves role credentials like the EC2 metadata service and like a
/// container agent (`/container`), and answers 403 to everything else.
fn stub() -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Seen::default();
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let mut conn = conn.unwrap();
            let request: Vec<String> = BufReader::new(&conn)
                .lines()
                .map_while(Result::ok)
                .take_while(|l| !l.is_empty())
                .collect();
            let Some(line) = request.first() else {
                continue;
            };
            let creds = "/latest/meta-data/iam/security-credentials/";
            let (status, body) = match line.split(' ').nth(1).unwrap() {
                "/latest/api/token" => ("200 OK", "metadata-token"),
                p if p == creds => ("200 OK", "the-role"),
                p if p.strip_prefix(creds) == Some("the-role") => ("200 OK", ROLE),
                "/container" => ("200 OK", ROLE),
                _ => ("403 Forbidden", ""),
            };
            log.lock().unwrap().push(request);
            let _ = write!(
                conn,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, seen)
}

/// Runs mkfs with only `vars` of the `AWS_*` and `CHURNFS_*` variables set.
/// It must fail soon. Returns its output.
fn mkfs(vars: &[(&str, &str)]) -> String {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_churnfs-mkfs"));
    for (name, _) in std::env::vars_os() {
        let n = name.to_string_lossy();
        if n.starts_with("AWS_") || n.starts_with("CHURNFS_") {
            cmd.env_remove(&name);
        }
    }
    let start = Instant::now();
    let out = cmd
        .args(["--size", "16M", "s3://b/r/vol"])
        .envs(vars.iter().copied())
        .output()
        .expect("spawn churnfs-mkfs");
    let took = start.elapsed();
    let text = [out.stdout, out.stderr].concat();
    let text = String::from_utf8_lossy(&text).into_owned();
    assert!(!out.status.success(), "{text}");
    // Far less than the client's attempts to reach a missing metadata service.
    assert!(took < Duration::from_secs(10), "took {took:?}: {text}");
    for (name, value) in vars {
        let secret = name.contains("SECRET") || name.contains("TOKEN");
        assert!(!secret || !text.contains(value), "{name} in: {text}");
    }
    text
}

/// The S3 requests must be signed with key `key` and carry `token`.
fn assert_signed(seen: &Seen, key: &str, token: Option<&str>) {
    let seen = seen.lock().unwrap();
    let s3: Vec<_> = seen.iter().filter(|r| r[0].contains(" /b")).collect();
    assert!(!s3.is_empty(), "no S3 request: {seen:?}");
    for request in s3 {
        let header = |name: &str| {
            request[1..].iter().find_map(|h| {
                let (n, v) = h.split_once(": ")?;
                n.eq_ignore_ascii_case(name).then_some(v)
            })
        };
        let auth = header("authorization").unwrap_or_default();
        assert!(auth.contains(&format!("Credential={key}/")), "{request:?}");
        assert_eq!(header("x-amz-security-token"), token, "{request:?}");
    }
}

#[test]
fn session_token_is_sent() {
    let (url, seen) = stub();
    let keys = [
        ("AWS_ENDPOINT_URL", url.as_str()),
        ("AWS_ACCESS_KEY_ID", "STATICKEY"),
        ("AWS_SECRET_ACCESS_KEY", "staticsecret"),
        ("AWS_SESSION_TOKEN", "statictoken"),
    ];
    let out = mkfs(&keys);
    assert_signed(&seen, "STATICKEY", Some("statictoken"));
    assert!(out.contains("access key with session token"), "{out}");

    seen.lock().unwrap().clear();
    mkfs(&keys[..3]);
    assert_signed(&seen, "STATICKEY", None);
}

#[test]
fn instance_role_is_used() {
    let (url, seen) = stub();
    let out = mkfs(&[
        ("AWS_ENDPOINT_URL", &url),
        ("AWS_METADATA_ENDPOINT", &url),
        // As Compose passes variables that are not set.
        ("AWS_ACCESS_KEY_ID", ""),
    ]);
    assert!(out.contains("instance role"), "{out}");
    assert!(!out.contains("rolesecret") && !out.contains("roletoken"));
    assert_signed(&seen, "ROLEKEY", Some("roletoken"));
}

#[test]
fn container_role_is_used() {
    let (url, seen) = stub();
    let file = std::env::temp_dir().join(format!("s3-credentials-{}", std::process::id()));
    std::fs::write(&file, "agent-token").unwrap();
    let out = mkfs(&[
        ("AWS_ENDPOINT_URL", &url),
        (
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            &format!("{url}/container"),
        ),
        (
            "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
            file.to_str().unwrap(),
        ),
    ]);
    let _ = std::fs::remove_file(&file);
    assert!(out.contains("container role"), "{out}");
    assert!(!out.contains("rolesecret") && !out.contains("roletoken"));
    assert_signed(&seen, "ROLEKEY", Some("roletoken"));
}

#[test]
fn incomplete_credentials_stop_before_any_request() {
    let (url, seen) = stub();
    let cases: [(&[(&str, &str)], &str); 4] = [
        (&[], "CHURNFS_S3_INSTANCE_ROLE=1"),
        (
            &[("AWS_ACCESS_KEY_ID", "STATICKEY")],
            "AWS_SECRET_ACCESS_KEY is not set",
        ),
        (
            &[("AWS_SECRET_ACCESS_KEY", "staticsecret")],
            "AWS_ACCESS_KEY_ID is not set",
        ),
        (
            &[("AWS_SESSION_TOKEN", "statictoken")],
            "AWS_SESSION_TOKEN is set",
        ),
    ];
    for (vars, named) in cases {
        let vars = [&[("AWS_ENDPOINT_URL", url.as_str())], vars].concat();
        let out = mkfs(&vars);
        assert!(out.contains(named), "{vars:?}: {out}");
    }
    assert!(seen.lock().unwrap().is_empty());
}
