//! Export rules (`--export`): which addresses may connect, whether they may
//! change anything, and whether their root is root here.

use std::fmt;
use std::net::IpAddr;

use crate::perm::{Cred, NOBODY};

/// One `--export` rule: `<addr>/<len>[:ro|rw][,root_squash|no_root_squash]`.
/// What is left out is `rw` and `no_root_squash`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExportRule {
    net: IpAddr,
    /// Prefix length, at most 32 or 128.
    len: u8,
    pub writable: bool,
    pub root_squash: bool,
    /// The rule names one of the two squash options.
    squash_given: bool,
}

impl ExportRule {
    /// What every client gets when there are no rules.
    pub fn everyone() -> Self {
        ExportRule {
            net: IpAddr::from([0; 4]),
            len: 0,
            writable: true,
            root_squash: false,
            squash_given: false,
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        let err = |why: String| Err(format!("'{s}': {why}"));
        let Some((addr, rest)) = s.split_once('/') else {
            return err("no prefix length; a single host is <addr>/32 or /128".into());
        };
        let Ok(net) = addr.parse::<IpAddr>() else {
            return err(format!("'{addr}' is not an IP address"));
        };
        if let IpAddr::V6(v6) = net {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return err(format!("write the network as IPv4, {v4}"));
            }
        }
        let digits = rest.find(|c: char| !c.is_ascii_digit());
        let (len, options) = rest.split_at(digits.unwrap_or(rest.len()));
        let max = if net.is_ipv4() { 32 } else { 128 };
        let Some(len) = len.parse::<u8>().ok().filter(|l| *l <= max) else {
            return err(format!("the prefix length must be 0 to {max}"));
        };
        // A shift by the full width leaves nothing.
        let host_bits = match net {
            IpAddr::V4(a) => u32::from(a) & u32::MAX.checked_shr(len.into()).unwrap_or(0) != 0,
            IpAddr::V6(a) => u128::from(a) & u128::MAX.checked_shr(len.into()).unwrap_or(0) != 0,
        };
        if host_bits {
            return err(format!("the address has bits set after the first {len}"));
        }
        let (mode, squash) = match options.split_once(',') {
            Some((mode, squash)) => (mode, Some(squash)),
            None => (options, None),
        };
        let writable = match mode {
            "" | ":rw" => true,
            ":ro" => false,
            _ => return err(format!("'{mode}' is not :ro or :rw")),
        };
        let root_squash = match squash {
            None | Some("no_root_squash") => false,
            Some("root_squash") => true,
            Some(o) => return err(format!("'{o}' is not root_squash or no_root_squash")),
        };
        Ok(ExportRule {
            net,
            len,
            writable,
            root_squash,
            squash_given: squash.is_some(),
        })
    }

    /// Whether the rule covers `ip`. An IPv4 client of an IPv6 listener
    /// counts as IPv4.
    pub fn matches(&self, ip: IpAddr) -> bool {
        let len = u32::from(self.len);
        match (self.net, ip.to_canonical()) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let differ = u32::from(net) ^ u32::from(ip);
                differ.checked_shr(32 - len).unwrap_or(0) == 0
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let differ = u128::from(net) ^ u128::from(ip);
                differ.checked_shr(128 - len).unwrap_or(0) == 0
            }
            _ => false,
        }
    }

    /// Turn root into nobody, if the rule says so.
    pub fn squash(&self, cred: &mut Cred) {
        if self.root_squash {
            for id in [&mut cred.uid, &mut cred.gid]
                .into_iter()
                .chain(&mut cred.groups)
            {
                if *id == 0 {
                    *id = NOBODY;
                }
            }
        }
    }

    /// Whether the rule covers addresses of this machine only.
    fn is_loopback(&self) -> bool {
        self.net.is_loopback() && (self.net.is_ipv6() || self.len >= 8)
    }
}

impl fmt::Display for ExportRule {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mode = if self.writable { "rw" } else { "ro" };
        let no = if self.root_squash { "" } else { "no_" };
        write!(f, "{}/{}:{mode},{no}root_squash", self.net, self.len)
    }
}

/// The first rule that covers `ip`.
pub fn find(rules: &[ExportRule], ip: IpAddr) -> Option<ExportRule> {
    rules.iter().find(|r| r.matches(ip)).copied()
}

/// What the server says about its rules when it starts.
pub fn startup_lines(rules: &[ExportRule], listens_on_loopback: bool) -> Vec<String> {
    if rules.is_empty() {
        if listens_on_loopback {
            return Vec::new();
        }
        return vec![
            "warning: no --export: every host that can reach the NFS port may \
             connect, and its root is root here"
                .into(),
        ];
    }
    let mut lines = Vec::new();
    for r in rules {
        lines.push(format!("export: {r}"));
        if r.writable && !r.squash_given && !r.is_loopback() {
            lines.push(format!(
                "warning: client root is root for {}/{}; add root_squash, \
                 or no_root_squash to silence this",
                r.net, r.len
            ));
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(s: &str) -> ExportRule {
        ExportRule::parse(s).unwrap()
    }

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn good_rules() {
        for (text, shown) in [
            ("10.0.0.0/8", "10.0.0.0/8:rw,no_root_squash"),
            ("10.0.0.0/8:ro", "10.0.0.0/8:ro,no_root_squash"),
            ("10.0.0.0/8:rw", "10.0.0.0/8:rw,no_root_squash"),
            ("10.0.0.0/8,root_squash", "10.0.0.0/8:rw,root_squash"),
            ("10.0.0.5/32:ro,root_squash", "10.0.0.5/32:ro,root_squash"),
            (
                "10.0.0.0/8:rw,no_root_squash",
                "10.0.0.0/8:rw,no_root_squash",
            ),
            ("0.0.0.0/0", "0.0.0.0/0:rw,no_root_squash"),
            ("::/0:ro", "::/0:ro,no_root_squash"),
            ("::1/128", "::1/128:rw,no_root_squash"),
            ("fd00:1::/32:ro,root_squash", "fd00:1::/32:ro,root_squash"),
        ] {
            assert_eq!(rule(text).to_string(), shown);
        }
    }

    #[test]
    fn bad_rules() {
        for (text, why) in [
            ("", "no prefix length"),
            ("10.0.0.5", "no prefix length"),
            ("10.0.0.5:ro", "no prefix length"),
            ("fd00::1", "no prefix length"),
            ("10.0.0/8", "not an IP address"),
            ("host/32", "not an IP address"),
            (" 10.0.0.0/8", "not an IP address"),
            ("/8", "not an IP address"),
            ("10.0.0.0/", "prefix length must be 0 to 32"),
            ("10.0.0.0/33", "prefix length must be 0 to 32"),
            ("10.0.0.0/+8", "prefix length must be 0 to 32"),
            ("10.0.0.0/-1", "prefix length must be 0 to 32"),
            ("10.0.0.0/999", "prefix length must be 0 to 32"),
            ("fd00::/129", "prefix length must be 0 to 128"),
            ("10.0.0.5/24", "bits set after the first 24"),
            ("10.0.0.0/0", "bits set after the first 0"),
            ("fd00::1/64", "bits set after the first 64"),
            ("::ffff:10.0.0.0/104", "write the network as IPv4, 10.0.0.0"),
            ("10.0.0.0/8:rx", "':rx' is not :ro or :rw"),
            ("10.0.0.0/8:", "':' is not :ro or :rw"),
            ("10.0.0.0/8ro", "'ro' is not :ro or :rw"),
            ("10.0.0.0/8 ", "' ' is not :ro or :rw"),
            ("10.0.0.0/8:ro ", "':ro ' is not :ro or :rw"),
            ("10.0.0.0/8,squash", "'squash' is not root_squash"),
            ("10.0.0.0/8:rw,", "'' is not root_squash"),
            ("10.0.0.0/8,root_squash:ro", "'root_squash:ro' is not"),
            ("10.0.0.0/8,root_squash,x", "'root_squash,x' is not"),
        ] {
            let e = ExportRule::parse(text).unwrap_err();
            assert!(e.contains(why), "'{text}': {e}");
        }
    }

    #[test]
    fn networks() {
        for (net, inside, outside) in [
            ("10.0.0.0/8", "10.255.1.2", "11.0.0.0"),
            ("10.0.0.4/30", "10.0.0.7", "10.0.0.8"),
            ("10.0.0.5/32", "10.0.0.5", "10.0.0.4"),
            ("0.0.0.0/0", "203.0.113.1", "::1"),
            ("::/0", "fd00::1", "10.0.0.1"),
            ("fd00::/64", "fd00::ffff", "fd00:0:0:1::"),
            ("::1/128", "::1", "::2"),
            // An IPv4 client as a [::] listener reports it.
            ("10.0.0.0/8", "::ffff:10.0.0.1", "::ffff:11.0.0.1"),
            ("::/0", "::1", "::ffff:10.0.0.1"),
        ] {
            assert!(rule(net).matches(ip(inside)), "{net} {inside}");
            assert!(!rule(net).matches(ip(outside)), "{net} {outside}");
        }
    }

    #[test]
    fn first_match_wins() {
        let (host, net) = (rule("10.0.0.5/32:ro"), rule("10.0.0.0/24"));
        assert_eq!(find(&[host, net], ip("10.0.0.5")), Some(host));
        assert_eq!(find(&[net, host], ip("10.0.0.5")), Some(net));
        assert_eq!(find(&[host, net], ip("10.0.0.6")), Some(net));
        assert_eq!(find(&[host, net], ip("10.0.1.5")), None);
    }

    #[test]
    fn squash_maps_root_only() {
        let cred = |uid, gid, groups: &[u32]| Cred {
            uid,
            gid,
            groups: groups.to_vec(),
        };
        let ids = |mut c: Cred, r: &str| {
            rule(r).squash(&mut c);
            (c.uid, c.gid, c.groups)
        };
        let on = "10.0.0.0/8,root_squash";
        let n = NOBODY;
        assert_eq!(ids(cred(0, 0, &[0, 5, 0]), on), (n, n, vec![n, 5, n]));
        assert_eq!(ids(cred(1000, 0, &[0]), on), (1000, n, vec![n]));
        assert_eq!(ids(cred(0, 7, &[]), on), (n, 7, vec![]));
        assert_eq!(ids(cred(1000, 7, &[8]), on), (1000, 7, vec![8]));
        assert_eq!(ids(cred(0, 0, &[0]), "10.0.0.0/8"), (0, 0, vec![0]));
    }

    #[test]
    fn startup_warnings() {
        let lines = |rules: &[&str], loopback| {
            let rules: Vec<_> = rules.iter().map(|r| rule(r)).collect();
            startup_lines(&rules, loopback)
        };
        assert!(lines(&[], true).is_empty());
        assert!(lines(&[], false)[0].starts_with("warning: no --export"));
        for quiet in [
            "10.0.0.0/8,root_squash",
            "10.0.0.5/32,no_root_squash",
            "10.0.0.0/8:ro",
            "127.0.0.0/8",
            "::1/128",
        ] {
            assert_eq!(lines(&[quiet], false).len(), 1, "{quiet}");
        }
        let two = lines(&["10.0.0.0/8", "0.0.0.0/0:ro"], false);
        assert_eq!(two[0], "export: 10.0.0.0/8:rw,no_root_squash");
        assert!(two[1].starts_with("warning: client root is root for 10.0.0.0/8;"));
        assert_eq!(two[2], "export: 0.0.0.0/0:ro,no_root_squash");
    }
}
