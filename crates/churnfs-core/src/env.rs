//! The environment variables of the time when this project was called
//! cownfs.

/// The variables among `names` that still have the old `COWNFS_` prefix,
/// each with its new name.
///
/// Names in the form that Kubernetes and Docker links make up for a
/// service called `cownfs*` (`COWNFS_PORT_2049_TCP`,
/// `COWNFS_SERVICE_HOST`) are left out: nobody set them as a setting, and
/// no program ever read one.
fn renamed(names: impl Iterator<Item = String>) -> Vec<(String, String)> {
    let mut found: Vec<_> = names
        .filter(|n| !n.contains("_PORT") && !n.ends_with("_SERVICE_HOST"))
        .filter_map(|n| {
            let new = format!("CHURNFS_{}", n.strip_prefix("COWNFS_")?);
            Some((n, new))
        })
        .collect();
    found.sort();
    found
}

/// Stops the process (exit 2) if a `COWNFS_*` variable is set: ignoring
/// it could, for example, look for a volume's log in the wrong store.
/// Every program calls this first.
pub fn refuse_old_names() {
    let found = renamed(std::env::vars_os().filter_map(|(n, _)| n.into_string().ok()));
    if found.is_empty() {
        return;
    }
    for (old, new) in found {
        eprintln!("error: the environment variable {old} is now called {new}");
    }
    eprintln!("cownfs was renamed to churnfs; set the new names and unset the old ones");
    std::process::exit(2);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_old_names_only() {
        let names = [
            "PATH",
            "COWNFS_ETCD_PREFIX",
            "COWNFS_ETCD",
            "CHURNFS_ETCD",
            "MY_COWNFS_X",
            "COWNFS_PORT",
            "COWNFS_SERVER_PORT_2049_TCP_ADDR",
            "COWNFS_SERVICE_HOST",
        ];
        let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(
            renamed(names.into_iter().map(String::from)),
            [
                pair("COWNFS_ETCD", "CHURNFS_ETCD"),
                pair("COWNFS_ETCD_PREFIX", "CHURNFS_ETCD_PREFIX"),
            ]
        );
    }
}
