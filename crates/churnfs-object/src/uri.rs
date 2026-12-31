//! Volume URIs for the binaries: `s3://<bucket>/<root...>/<volume>`
//! (plan step 1e).
//!
//! The last path component is the volume id; everything between the
//! bucket and it is the key root (may be empty). Connection settings
//! come from the environment, as with other S3 tools:
//!
//! - `AWS_ENDPOINT_URL` (or `CHURNFS_S3_ENDPOINT`): endpoint, e.g.
//!   `http://rustfs:9000`; unset means AWS.
//! - `AWS_REGION` (default `us-east-1`).
//! - `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`.

use std::io;

use crate::keys::{validate_id, validate_root, VolumeKeys};

/// A parsed volume URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeUri {
    pub bucket: String,
    pub root: String,
    pub volume: String,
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
        validate_id("volume id", volume)?;
        Ok(Self {
            bucket: bucket.to_string(),
            root: root.to_string(),
            volume: volume.to_string(),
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

/// Connect to the URI's bucket with settings from the environment.
#[cfg(feature = "s3")]
pub fn connect(uri: &VolumeUri) -> io::Result<std::sync::Arc<dyn crate::Bucket>> {
    let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let endpoint = env("AWS_ENDPOINT_URL").or_else(|| env("CHURNFS_S3_ENDPOINT"));
    let region = env("AWS_REGION").unwrap_or_else(|| "us-east-1".into());
    let ak =
        env("AWS_ACCESS_KEY_ID").ok_or_else(|| invalid("AWS_ACCESS_KEY_ID is not set".into()))?;
    let sk = env("AWS_SECRET_ACCESS_KEY")
        .ok_or_else(|| invalid("AWS_SECRET_ACCESS_KEY is not set".into()))?;
    let endpoint = endpoint.unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
    // The volume's own log as well: other clusters, or other volumes under
    // this root, may already have logs under the new prefix.
    let volume = VolumeKeys::new(&uri.root, &uri.volume)?.manifest_dir();
    crate::etcd::refuse_old_logs(&["", &uri.root, &volume])?;
    let bucket = crate::s3::S3Bucket::connect(&endpoint, &uri.bucket, &region, &ak, &sk)?;
    // A store without conditional writes: only with the logs in etcd.
    if env("CHURNFS_S3_CONDITIONAL").as_deref() == Some("0") {
        if crate::etcd::log_backend().is_none() {
            return Err(invalid(
                "CHURNFS_S3_CONDITIONAL=0 needs CHURNFS_ETCD: without conditional \
                 writes the logs must be in etcd"
                    .into(),
            ));
        }
        return Ok(std::sync::Arc::new(bucket.without_conditional_create()));
    }
    Ok(std::sync::Arc::new(bucket))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bucket_root_and_volume() {
        let u = VolumeUri::parse("s3://b/vol1").unwrap();
        assert_eq!(
            (u.bucket.as_str(), u.root.as_str(), u.volume.as_str()),
            ("b", "", "vol1")
        );
        let u = VolumeUri::parse("s3://b/a/b/vol-2/").unwrap();
        assert_eq!((u.root.as_str(), u.volume.as_str()), ("a/b", "vol-2"));
        assert_eq!(u.to_string(), "s3://b/a/b/vol-2");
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
