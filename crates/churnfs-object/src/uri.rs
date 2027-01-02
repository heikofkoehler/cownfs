//! Volume URIs for the binaries: `s3://<bucket>/<root...>/<volume>`
//! (plan step 1e).
//!
//! The last path component is the name of the volume or its uuid
//! ([`crate::names`]); everything between the bucket and it is the key root
//! (may be empty). Connection settings
//! come from the environment, as with other S3 tools:
//!
//! - `AWS_ENDPOINT_URL` (or `CHURNFS_S3_ENDPOINT`): endpoint, e.g.
//!   `http://rustfs:9000`; unset means AWS.
//! - `AWS_REGION` (default `us-east-1`).
//! - `CHURNFS_S3_ATTEMPT_SECS`, `CHURNFS_S3_RETRY_SECS` and
//!   `CHURNFS_S3_READ_SECS`: time limits of [`connect`], see
//!   [`crate::Limits`].
//!
//! Credentials come from the first of these that is set. Empty variables
//! count as not set.
//!
//! 1. `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with
//!    `AWS_SESSION_TOKEN` for temporary keys. These are not refreshed.
//! 2. Web identity: `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`
//!    (optional: `AWS_ROLE_SESSION_NAME`, `AWS_ENDPOINT_URL_STS`).
//! 3. Container role: `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, or
//!    `AWS_CONTAINER_CREDENTIALS_FULL_URI` with
//!    `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`.
//! 4. Instance role, only with `CHURNFS_S3_INSTANCE_ROLE=1` or
//!    `AWS_METADATA_ENDPOINT`: without the opt-in, a missing key would
//!    turn into minutes of requests to an address that may not exist.
//!
//! The keys of a role are fetched and refreshed by the S3 client.

use std::io;
#[cfg(feature = "s3")]
use std::sync::Arc;

#[cfg(feature = "s3")]
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};

use crate::keys::validate_root;
#[cfg(feature = "s3")]
use crate::metered::{Handle, MeteredBucket, StoreStats};
use crate::names::VolumeRef;

/// A parsed volume URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeUri {
    pub bucket: String,
    pub root: String,
    /// As it was given: a name is not looked up here.
    pub volume: VolumeRef,
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

impl VolumeUri {
    /// True if `s` names an object volume rather than an image path.
    pub fn is_volume_uri(s: &str) -> bool {
        s.starts_with("s3://")
    }

    pub fn parse(s: &str) -> io::Result<Self> {
        let rest = s
            .strip_prefix("s3://")
            .ok_or_else(|| invalid(format!("{s}: not an s3:// URI")))?;
        let rest = rest.trim_end_matches('/');
        let (bucket, path) = rest
            .split_once('/')
            .ok_or_else(|| invalid(format!("{s}: expected s3://bucket/[root/]volume")))?;
        if bucket.is_empty() {
            return Err(invalid(format!("{s}: empty bucket")));
        }
        let (root, volume) = match path.rsplit_once('/') {
            Some((r, v)) => (r, v),
            None => ("", path),
        };
        validate_root(root)?;
        Ok(Self {
            bucket: bucket.to_string(),
            root: root.to_string(),
            volume: VolumeRef::parse(volume)?,
        })
    }
}

impl std::fmt::Display for VolumeUri {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.root.is_empty() {
            write!(f, "s3://{}/{}", self.bucket, self.volume)
        } else {
            write!(f, "s3://{}/{}/{}", self.bucket, self.root, self.volume)
        }
    }
}

/// Add the credentials found in the environment `var` to `builder`.
/// Also returns what kind they are, for the log.
///
/// Not `AmazonS3Builder::from_env`: it would take over other `AWS_*`
/// variables that change how the bucket behaves.
#[cfg(feature = "s3")]
fn with_credentials(
    builder: AmazonS3Builder,
    var: impl Fn(&str) -> Option<String>,
) -> io::Result<(AmazonS3Builder, &'static str)> {
    use AmazonS3ConfigKey as Key;
    let env = |k: &str| var(k).filter(|v| !v.is_empty());
    let set = |mut b: AmazonS3Builder, vars: &[(&str, Key)]| {
        for (name, key) in vars {
            if let Some(v) = env(name) {
                b = b.with_config(*key, v);
            }
        }
        b
    };

    let token = env("AWS_SESSION_TOKEN");
    match (env("AWS_ACCESS_KEY_ID"), env("AWS_SECRET_ACCESS_KEY")) {
        (Some(ak), Some(sk)) => {
            let b = builder.with_access_key_id(ak).with_secret_access_key(sk);
            return Ok(match token {
                Some(t) => (b.with_token(t), "access key with session token"),
                None => (b, "access key"),
            });
        }
        (Some(_), None) => return Err(invalid("AWS_SECRET_ACCESS_KEY is not set".into())),
        (None, Some(_)) => return Err(invalid("AWS_ACCESS_KEY_ID is not set".into())),
        (None, None) if token.is_some() => {
            return Err(invalid(
                "AWS_SESSION_TOKEN is set, but AWS_ACCESS_KEY_ID and \
                 AWS_SECRET_ACCESS_KEY are not"
                    .into(),
            ))
        }
        (None, None) => {}
    }

    const WEB: [&str; 2] = ["AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN"];
    match WEB.map(|k| env(k).is_some()) {
        // The client reads the two variables from the environment itself.
        [true, true] => {
            let vars = [
                ("AWS_ROLE_SESSION_NAME", Key::RoleSessionName),
                ("AWS_ENDPOINT_URL_STS", Key::StsEndpoint),
            ];
            return Ok((set(builder, &vars), "web identity"));
        }
        [true, false] => return Err(invalid(format!("{} is set, but {} is not", WEB[0], WEB[1]))),
        [false, true] => return Err(invalid(format!("{} is set, but {} is not", WEB[1], WEB[0]))),
        [false, false] => {}
    }

    const URI: &str = "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI";
    const FULL_URI: &str = "AWS_CONTAINER_CREDENTIALS_FULL_URI";
    const TOKEN_FILE: &str = "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE";
    let found = if env(URI).is_some() {
        let vars = [(URI, Key::ContainerCredentialsRelativeUri)];
        (set(builder, &vars), "container role")
    } else if env(FULL_URI).is_some() {
        // The client would go on to the instance role without the file.
        if env(TOKEN_FILE).is_none() {
            return Err(invalid(format!(
                "{FULL_URI} is set, but {TOKEN_FILE} is not"
            )));
        }
        let vars = [
            (FULL_URI, Key::ContainerCredentialsFullUri),
            (TOKEN_FILE, Key::ContainerAuthorizationTokenFile),
        ];
        (set(builder, &vars), "container role")
    } else if env("CHURNFS_S3_INSTANCE_ROLE").as_deref() == Some("1")
        || env("AWS_METADATA_ENDPOINT").is_some()
    {
        let vars = [("AWS_METADATA_ENDPOINT", Key::MetadataEndpoint)];
        (set(builder, &vars), "instance role")
    } else {
        return Err(invalid(
            "AWS_ACCESS_KEY_ID is not set, and no role: neither web identity nor \
             container credentials are set; on EC2 set CHURNFS_S3_INSTANCE_ROLE=1"
                .into(),
        ));
    };
    // The client takes empty strings for a web identity, before any other role.
    if WEB.iter().all(|k| var(k).is_some()) {
        return Err(invalid(format!(
            "{} and {} are set but empty: unset them to use the {}",
            WEB[0], WEB[1], found.1
        )));
    }
    Ok(found)
}

/// Connect to the URI's bucket with settings from the environment.
#[cfg(feature = "s3")]
pub fn connect(uri: &VolumeUri) -> io::Result<Arc<dyn crate::Bucket>> {
    let var = |k: &str| std::env::var(k).ok();
    connect_from(uri, &crate::Limits::from_vars(var)?, var)
}

/// [`connect`] with other time limits, for example a second handle for
/// heartbeats. Each handle has its own connections and fetches the keys of
/// a role itself.
#[cfg(feature = "s3")]
pub fn connect_with(uri: &VolumeUri, limits: &crate::Limits) -> io::Result<Arc<dyn crate::Bucket>> {
    connect_from(uri, limits, |k| std::env::var(k).ok())
}

/// Settings of earlier versions that are not there any more. Without them a
/// volume would look empty or missing, or be written without protection, so
/// they are not ignored.
#[cfg(feature = "s3")]
fn refuse_old_settings(var: impl Fn(&str) -> Option<String>) -> io::Result<()> {
    if var("CHURNFS_ETCD").is_some_and(|v| !v.is_empty()) {
        return Err(invalid(
            "CHURNFS_ETCD is set, but this version keeps all logs in the bucket. Unset it. \
             Volumes whose logs are in etcd cannot be opened: create them again"
                .into(),
        ));
    }
    if var("CHURNFS_S3_CONDITIONAL").as_deref() == Some("0") {
        return Err(invalid(
            "CHURNFS_S3_CONDITIONAL=0 is set, but ChurnFS needs a store with conditional \
             writes (If-None-Match and If-Match). Unset it, and use another store if this \
             one lacks them"
                .into(),
        ));
    }
    Ok(())
}

/// [`connect_with`] with settings from `var` instead of the environment.
#[cfg(feature = "s3")]
fn connect_from(
    uri: &VolumeUri,
    limits: &crate::Limits,
    var: impl Fn(&str) -> Option<String>,
) -> io::Result<Arc<dyn crate::Bucket>> {
    refuse_old_settings(&var)?;
    static LOG_KIND: std::sync::Once = std::sync::Once::new();
    let env = |k: &str| var(k).filter(|v| !v.is_empty());
    let endpoint = env("AWS_ENDPOINT_URL").or_else(|| env("CHURNFS_S3_ENDPOINT"));
    let region = env("AWS_REGION").unwrap_or_else(|| "us-east-1".into());
    let (builder, kind) = with_credentials(AmazonS3Builder::new(), &var)?;
    let endpoint = endpoint.unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
    // Once, not again for a second handle.
    LOG_KIND.call_once(|| eprintln!("s3: credentials: {kind}"));
    let bucket = crate::s3::S3Bucket::with_limits(
        builder
            .with_endpoint(endpoint)
            .with_bucket_name(&uri.bucket)
            .with_region(region),
        limits,
    )?;
    // The handle for heartbeats is the one that does not repeat a request.
    let handle = match limits.max_retries {
        0 => Handle::Liveness,
        _ => Handle::Data,
    };
    let stats = Arc::clone(StoreStats::global());
    Ok(Arc::new(MeteredBucket::new(
        Arc::new(bucket),
        stats,
        handle,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The kind of credentials found with only `vars` set, or the error.
    #[cfg(feature = "s3")]
    fn found(vars: &[(&str, &str)]) -> Result<(AmazonS3Builder, &'static str), String> {
        with_credentials(AmazonS3Builder::new(), |k| {
            let v = vars.iter().find(|(name, _)| *name == k)?;
            Some(v.1.to_string())
        })
        .map_err(|e| e.to_string())
    }

    #[test]
    #[cfg(feature = "s3")]
    fn credentials_in_order() {
        use AmazonS3ConfigKey as Key;
        let all = [
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
            ("AWS_SESSION_TOKEN", "st"),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", "/token"),
            ("AWS_ROLE_ARN", "arn"),
            ("AWS_ROLE_SESSION_NAME", "me"),
            ("AWS_ENDPOINT_URL_STS", "https://sts"),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/creds"),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://c/creds"),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/ctoken"),
            ("AWS_METADATA_ENDPOINT", "http://meta"),
        ];
        let (b, kind) = found(&all).unwrap();
        assert_eq!(kind, "access key with session token");
        assert_eq!(b.get_config_value(&Key::Token).as_deref(), Some("st"));
        let (b, kind) = found(&all[..2]).unwrap();
        assert_eq!(kind, "access key");
        assert_eq!(b.get_config_value(&Key::Token), None);

        let (b, kind) = found(&all[3..]).unwrap();
        assert_eq!(kind, "web identity");
        let sts = b.get_config_value(&Key::StsEndpoint);
        assert_eq!(sts.as_deref(), Some("https://sts"));

        let (b, kind) = found(&all[7..]).unwrap();
        assert_eq!(kind, "container role");
        let uri = b.get_config_value(&Key::ContainerCredentialsRelativeUri);
        assert_eq!(uri.as_deref(), Some("/creds"));
        let (b, kind) = found(&all[8..]).unwrap();
        assert_eq!(kind, "container role");
        let file = b.get_config_value(&Key::ContainerAuthorizationTokenFile);
        assert_eq!(file.as_deref(), Some("/ctoken"));

        let (b, kind) = found(&all[10..]).unwrap();
        assert_eq!(kind, "instance role");
        let meta = b.get_config_value(&Key::MetadataEndpoint);
        assert_eq!(meta.as_deref(), Some("http://meta"));
        assert_eq!(
            found(&[("CHURNFS_S3_INSTANCE_ROLE", "1")]).unwrap().1,
            "instance role"
        );
    }

    #[test]
    #[cfg(feature = "s3")]
    fn incomplete_credentials_are_refused() {
        const ON_EC2: (&str, &str) = ("CHURNFS_S3_INSTANCE_ROLE", "1");
        for (vars, named) in [
            (&[][..], "AWS_ACCESS_KEY_ID is not set"),
            (&[("CHURNFS_S3_INSTANCE_ROLE", "0")], "AWS_ACCESS_KEY_ID"),
            (
                &[("AWS_ACCESS_KEY_ID", "ak"), ON_EC2],
                "AWS_SECRET_ACCESS_KEY",
            ),
            (
                &[("AWS_SECRET_ACCESS_KEY", "sk"), ON_EC2],
                "AWS_ACCESS_KEY_ID",
            ),
            (&[("AWS_SESSION_TOKEN", "st"), ON_EC2], "AWS_SESSION_TOKEN"),
            (
                &[("AWS_ROLE_ARN", "arn"), ON_EC2],
                "AWS_WEB_IDENTITY_TOKEN_FILE",
            ),
            (
                &[("AWS_WEB_IDENTITY_TOKEN_FILE", "/t"), ON_EC2],
                "AWS_ROLE_ARN",
            ),
            (
                &[
                    ("AWS_ROLE_ARN", ""),
                    ("AWS_WEB_IDENTITY_TOKEN_FILE", ""),
                    ON_EC2,
                ],
                "set but empty",
            ),
            (
                &[("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://c"), ON_EC2],
                "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
            ),
        ] {
            let err = found(vars).unwrap_err();
            assert!(err.contains(named), "{vars:?}: {err}");
        }
        // Empty is as good as not set.
        let vars = [
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
            ("AWS_SESSION_TOKEN", ""),
        ];
        assert_eq!(found(&vars).unwrap().1, "access key");
    }

    /// A second handle to the same bucket gives up in its own time, and
    /// keeps the settings of the environment.
    #[test]
    #[cfg(feature = "s3")]
    fn a_handle_has_its_own_limits() {
        use std::time::{Duration, Instant};
        // Takes connections, but never answers.
        let store = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", store.local_addr().unwrap());
        let uri = VolumeUri::parse("s3://b/r/v").unwrap();
        let limits = crate::Limits {
            call_timeout: Some(Duration::from_millis(300)),
            ..Default::default()
        };
        let b = connect_from(&uri, &limits, |k| {
            let v = match k {
                "AWS_ENDPOINT_URL" => &url,
                "AWS_ACCESS_KEY_ID" | "AWS_SECRET_ACCESS_KEY" => "test",
                _ => return None,
            };
            Some(v.to_string())
        })
        .unwrap();
        let start = Instant::now();
        let e = b.put("r/hb", vec![1]).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut, "{e}");
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[test]
    #[cfg(feature = "s3")]
    fn old_settings_are_refused() {
        const ETCD: &str = "CHURNFS_ETCD";
        const CONDITIONAL: &str = "CHURNFS_S3_CONDITIONAL";
        for (etcd, conditional, named) in [
            (None, None, None),
            (Some(""), Some(""), None),
            (None, Some("1"), None),
            (Some("http://e:2379"), None, Some(ETCD)),
            (Some("http://e:2379"), Some("1"), Some(ETCD)),
            (None, Some("0"), Some(CONDITIONAL)),
            (Some(""), Some("0"), Some(CONDITIONAL)),
            (Some("http://e:2379"), Some("0"), Some(ETCD)),
        ] {
            let var = |k: &str| match k {
                ETCD => etcd.map(String::from),
                CONDITIONAL => conditional.map(String::from),
                _ => None,
            };
            let case = format!("{etcd:?} {conditional:?}");
            let Some(named) = named else {
                refuse_old_settings(var).expect(&case);
                continue;
            };
            let e = refuse_old_settings(var).expect_err(&case);
            assert!(e.to_string().starts_with(named), "{case}: {e}");
            assert!(e.to_string().contains("Unset it"), "{case}: {e}");
            // Before anything else, also before the credentials.
            let uri = VolumeUri::parse("s3://b/r/v").unwrap();
            let same = connect_from(&uri, &crate::Limits::default(), var);
            assert_eq!(same.err().expect(&case).to_string(), e.to_string());
        }
    }

    #[test]
    fn parses_bucket_root_and_volume() {
        let u = VolumeUri::parse("s3://b/vol1").unwrap();
        let name = |n: &str| VolumeRef::Name(n.into());
        assert_eq!((u.bucket.as_str(), u.root.as_str()), ("b", ""));
        assert_eq!(u.volume, name("vol1"));
        let u = VolumeUri::parse("s3://b/a/b/vol-2/").unwrap();
        assert_eq!((u.root.as_str(), &u.volume), ("a/b", &name("vol-2")));
        assert_eq!(u.to_string(), "s3://b/a/b/vol-2");
        let text = format!("s3://b/r/{}", "0a".repeat(16));
        let u = VolumeUri::parse(&text).unwrap();
        assert_eq!(u.volume, VolumeRef::Id(crate::VolumeId([10; 16])));
        assert_eq!(u.to_string(), text);
        for bad in [
            "s3://b",
            "s3:///v",
            "s3://b/a//v",
            "s3://b/a/../v",
            "/tmp/img",
            "s3://b/x y",
        ] {
            assert!(VolumeUri::parse(bad).is_err(), "{bad}");
        }
        assert!(VolumeUri::is_volume_uri("s3://b/v"));
        assert!(!VolumeUri::is_volume_uri("/tmp/img"));
    }
}
