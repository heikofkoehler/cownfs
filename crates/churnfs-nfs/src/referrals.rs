//! NFSv4.0 referrals (RFC 7530 §6.4).
//!
//! A referral maps a directory to a list of (server, path) locations.
//! When LOOKUP hits a referral, the server returns NFS4ERR_MOVED and the
//! client transparently follows `fs_locations` to the real server.

use std::collections::HashMap;
use std::path::Path;

/// One target for a referral: a server and the path on that server.
#[derive(Debug, Clone)]
pub struct ReferralTarget {
    pub server: String, // hostname or IP
    pub port: u16,      // 2049 if none is given
    pub path: String,   // absolute path on the target, e.g. "/data"
}

impl ReferralTarget {
    /// The server as `fs_locations` names it, see [`location`].
    pub fn location(&self) -> String {
        location(&self.server, self.port)
    }
}

/// Split `<host>[:port]`, where an IPv6 address with a port is in brackets.
/// None if there is no host, or the port is none.
pub fn host_port(s: &str) -> Option<(String, u16)> {
    let (host, port) = if let Some(rest) = s.strip_prefix('[') {
        let (host, port) = rest.split_once(']')?;
        host.parse::<std::net::Ipv6Addr>().ok()?;
        match port {
            "" => (host, None),
            _ => (host, Some(port.strip_prefix(':')?)),
        }
    } else if s.parse::<std::net::Ipv6Addr>().is_ok() {
        (s, None)
    } else {
        match s.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (s, None),
        }
    };
    let port = port.map_or(Some(2049), |p| p.parse().ok())?;
    (!host.is_empty()).then(|| (host.to_string(), port))
}

/// A server as `fs_locations` names it. That has no place for a port
/// (RFC 7530 §7), so the usual one is left out. Another one is for the
/// project's own tests: do not count on a client to follow it.
pub fn location(host: &str, port: u16) -> String {
    match port {
        2049 => host.to_string(),
        _ if host.contains(':') => format!("[{host}]:{port}"),
        _ => format!("{host}:{port}"),
    }
}

/// Table of referrals: directory inode -> list of targets.
/// Loaded from a simple config file: each line is
/// `<ino> <server>[:port] <path>`
#[derive(Debug, Clone, Default)]
pub struct ReferralTable {
    map: HashMap<u64, Vec<ReferralTarget>>,
}

impl ReferralTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Load from a config file. Lines: `<ino> <server>[:port] <path>`.
    /// Blank lines and `#` comments are ignored.
    pub fn load(path: &Path) -> std::io::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        Self::parse(&text)
    }

    /// Parse referral config from text. Exposed for fuzzing (T3).
    pub fn parse(text: &str) -> std::io::Result<Self> {
        let mut t = Self::new();
        for (lineno, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() != 3 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "line {}: expected '<ino> <server>[:port] <path>'",
                        lineno + 1
                    ),
                ));
            }
            let ino: u64 = parts[0].parse().map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("line {}: bad inode", lineno + 1),
                )
            })?;
            let (server, port) = host_port(parts[1]).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("line {}: bad server or port", lineno + 1),
                )
            })?;
            t.map.entry(ino).or_default().push(ReferralTarget {
                server,
                port,
                path: parts[2].to_string(),
            });
        }
        Ok(t)
    }

    pub fn lookup(&self, ino: u64) -> Option<&[ReferralTarget]> {
        self.map.get(&ino).map(|v| v.as_slice())
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn a_host_may_have_a_port() {
        for (given, sent) in [
            ("n1", Some("n1")),
            ("n1:2049", Some("n1")),
            ("n1:12049", Some("n1:12049")),
            ("10.0.0.2:2049", Some("10.0.0.2")),
            ("fd00::2", Some("fd00::2")),
            ("fd00::2049", Some("fd00::2049")),
            ("[fd00::2]", Some("fd00::2")),
            ("[fd00::2]:2049", Some("fd00::2")),
            ("[fd00::2]:12049", Some("[fd00::2]:12049")),
            ("", None),
            (":2049", None),
            ("n1:", None),
            ("n1:nfs", None),
            ("n1:99999", None),
            ("n1:1:2", None),
            ("[n1]:2049", None),
            ("[fd00::2", None),
            ("[fd00::2]2049", None),
        ] {
            let got = host_port(given).map(|(host, port)| location(&host, port));
            assert_eq!(got.as_deref(), sent, "{given}");
        }
    }

    #[test]
    fn parse_referral_config() {
        let dir = std::env::temp_dir();
        let p = dir.join(format!("churnfs-referral-{}.conf", std::process::id()));
        let mut f = std::fs::File::create(&p).unwrap();
        writeln!(f, "# referral config").unwrap();
        writeln!(f, "100 shard0.example.com /data").unwrap();
        writeln!(f, "101 10.0.0.5:12049 /shard1").unwrap();
        writeln!(f, "102 fd00::2 /shard2").unwrap();
        drop(f);

        let t = ReferralTable::load(&p).unwrap();
        let r0 = t.lookup(100).unwrap();
        assert_eq!(r0.len(), 1);
        assert_eq!(r0[0].server, "shard0.example.com");
        assert_eq!(r0[0].port, 2049);
        assert_eq!(r0[0].path, "/data");

        let r1 = t.lookup(101).unwrap();
        assert_eq!(r1[0].server, "10.0.0.5");
        assert_eq!(r1[0].port, 12049);

        let r2 = t.lookup(102).unwrap();
        assert_eq!((&*r2[0].server, r2[0].port), ("fd00::2", 2049));

        assert!(t.lookup(999).is_none());

        std::fs::write(&p, "100 a /data\n101 b:99999 /data\n").unwrap();
        let e = ReferralTable::load(&p).err().expect("a wrong port");
        assert_eq!(e.to_string(), "line 2: bad server or port");
        std::fs::remove_file(&p).ok();
    }
}
