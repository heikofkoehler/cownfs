//! What the command line programs have in common.

use std::ops::RangeInclusive;

/// Whether these arguments ask for the usage. A program calls it before it
/// opens anything.
pub fn is_help(args: &[String]) -> bool {
    args.iter().any(|a| a == "--help" || a == "-h")
}

/// Print `usage` and end the program if `args` ask for it.
pub fn help(args: &[String], usage: &str) {
    if is_help(args) {
        println!("{usage}");
        std::process::exit(0);
    }
}

/// Refuse the first of `args` that looks like a flag. A file with such a
/// name can be given as `./-name`.
pub fn no_flags(args: &[String], usage: &str) {
    if let Some(a) = args.iter().find(|a| a.starts_with('-')) {
        eprintln!("unknown argument: {a}\n{usage}");
        std::process::exit(1);
    }
}

/// A command line, split into flags and the rest.
#[derive(Debug, Default)]
pub struct Options {
    /// Each flag with its value, in order. None for a switch.
    given: Vec<(String, Option<String>)>,
    /// What is neither a flag nor the value of one. An unknown flag is here.
    pub rest: Vec<String>,
    /// What is wrong, without the "error: ".
    pub errors: Vec<String>,
}

impl Options {
    /// `valued` are the flags that take a value, `switches` those that do not.
    /// Only the values of `repeated` are a list. Of `last_wins` the last value
    /// counts, so that an image can have a default. Another flag that is given
    /// twice is an error, since one of its values would be ignored. A switch that
    /// is in `repeated` too may have a value, but only behind a `=`.
    pub fn parse(
        args: &[String],
        valued: &[&str],
        switches: &[&str],
        repeated: &[&str],
        last_wins: &[&str],
    ) -> Self {
        let mut o = Self::default();
        let mut args = args.iter().peekable();
        while let Some(a) = args.next() {
            if last_wins.contains(&a.as_str()) {
                o.given.retain(|(name, _)| name != a);
            } else if valued.contains(&a.as_str()) && !repeated.contains(&a.as_str()) && o.has(a) {
                o.errors.push(format!("{a}: given twice"));
            }
            if switches.contains(&a.as_str()) {
                o.given.push((a.clone(), None));
            } else if valued.contains(&a.as_str()) {
                match args.next_if(|v| !v.starts_with("--")) {
                    Some(v) => o.given.push((a.clone(), Some(v.clone()))),
                    None => o.errors.push(format!("{a}: needs a value")),
                }
            } else if let Some((name, v)) = a
                .split_once('=')
                .filter(|(name, _)| switches.contains(name) && repeated.contains(name))
            {
                match v.is_empty() {
                    true => o.errors.push(format!("{name}=: needs a value")),
                    false => o.given.push((name.into(), Some(v.into()))),
                }
            } else {
                o.rest.push(a.clone());
            }
        }
        o
    }

    /// The names of the flags that were given.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.given.iter().map(|(name, _)| name.as_str())
    }

    pub fn has(&self, flag: &str) -> bool {
        self.names().any(|name| name == flag)
    }

    /// Was it given without a value?
    pub fn is_bare(&self, flag: &str) -> bool {
        (self.given.iter()).any(|(name, value)| name == flag && value.is_none())
    }

    /// The values of a flag that may be repeated, in order.
    pub fn values<'a>(&'a self, flag: &'a str) -> impl Iterator<Item = &'a str> {
        let of_flag = self.given.iter().filter(move |(name, _)| name == flag);
        of_flag.filter_map(|(_, value)| value.as_deref())
    }

    pub fn value(&self, flag: &str) -> Option<String> {
        self.values(flag).next().map(str::to_string)
    }

    /// The value of `flag` as `read` takes it. If it takes it not, that is an
    /// error: the program must not run with another value than was meant.
    pub fn read<T>(
        &mut self,
        flag: &str,
        what: &str,
        read: impl Fn(&str) -> Option<T>,
    ) -> Option<T> {
        let value = self.value(flag)?;
        let done = read(&value);
        if done.is_none() {
            self.errors.push(format!("{flag}: '{value}' is not {what}"));
        }
        done
    }

    pub fn number<T: std::str::FromStr>(&mut self, flag: &str) -> Option<T> {
        self.read(flag, "a number from 0 up", |v| v.parse().ok())
    }

    pub fn number_in(&mut self, flag: &str, range: RangeInclusive<u64>) -> Option<u64> {
        let what = format!("a number from {} to {}", range.start(), range.end());
        self.read(flag, &what, |v| {
            v.parse().ok().filter(|n| range.contains(n))
        })
    }

    pub fn text(&mut self, flag: &str) -> Option<String> {
        self.read(flag, "a name", |v| (!v.is_empty()).then(|| v.to_string()))
    }

    /// A number of bytes, at least `least`, with K, M, G or T behind it or nothing.
    pub fn size(&mut self, flag: &str, least: u64) -> Option<u64> {
        let what = format!("a size like 8G, at least {}M", least >> 20);
        self.read(flag, &what, |v| {
            let unit = v.find(|c: char| !c.is_ascii_digit()).unwrap_or(v.len());
            let (n, unit) = v.split_at(unit);
            let shift = match unit {
                "" => 0,
                "K" | "k" => 10,
                "M" | "m" => 20,
                "G" | "g" => 30,
                "T" | "t" => 40,
                _ => return None,
            };
            let bytes = n.parse::<u64>().ok()?.checked_mul(1 << shift)?;
            (bytes >= least).then_some(bytes)
        })
    }

    /// An address with a port. Its name need not resolve yet.
    pub fn address(&mut self, flag: &str) -> Option<String> {
        self.read(flag, "like 127.0.0.1:2049", |v| {
            let (host, port) = v.rsplit_once(':')?;
            let brackets = host.starts_with('[') == host.ends_with(']');
            (!host.is_empty() && brackets && port.parse::<u16>().is_ok()).then(|| v.to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Options;

    fn parse(line: &str) -> Options {
        let args: Vec<String> = line.split_whitespace().map(String::from).collect();
        let valued = ["--n", "--at", "--rule", "--dir"];
        let (switches, repeated) = (["--on", "--lose"], ["--rule", "--lose"]);
        Options::parse(&args, &valued, &switches, &repeated, &["--dir"])
    }

    #[test]
    fn a_line_is_split_into_flags_and_the_rest() {
        let o = parse("--n 1 img --on --rule a 1 --rule b --on");
        assert!(o.errors.is_empty(), "{:?}", o.errors);
        // The image may be called like the value of a flag.
        assert_eq!(o.rest, ["img", "1"]);
        assert!(o.has("--on") && o.has("--n") && !o.has("--at"));
        assert_eq!(o.values("--rule").collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(o.value("--n").as_deref(), Some("1"));
        assert_eq!(parse("--other x").rest, ["--other", "x"]);
    }

    #[test]
    fn the_last_value_can_win() {
        let o = parse("--dir none --n 1 --dir /a --rule x --dir /b");
        assert!(o.errors.is_empty(), "{:?}", o.errors);
        assert_eq!(o.value("--dir").as_deref(), Some("/b"));
        assert_eq!(o.names().filter(|n| *n == "--dir").count(), 1);
        // The last one is not taken for one that was not given.
        assert_eq!(parse("--dir /a --dir").errors, ["--dir: needs a value"]);
    }

    #[test]
    fn a_switch_may_have_values() {
        let o = parse("--lose=a img --lose=b=c");
        assert_eq!(o.values("--lose").collect::<Vec<_>>(), ["a", "b=c"]);
        assert!(!o.is_bare("--lose") && o.rest == ["img"]);
        let o = parse("--lose img --lose=a");
        assert!(o.is_bare("--lose") && o.has("--lose") && o.rest == ["img"]);
        assert_eq!(parse("--lose= img").errors, ["--lose=: needs a value"]);
        // Of no other one.
        assert_eq!(parse("--on=1 --n=1").rest, ["--on=1", "--n=1"]);
    }

    #[test]
    fn a_missing_or_wrong_value_is_an_error() {
        for line in ["img --n", "--n --on img", "--n --rule a img"] {
            assert_eq!(parse(line).errors, ["--n: needs a value"], "{line}");
        }
        assert_eq!(parse("--n 1 img --n 1").errors, ["--n: given twice"]);
        for (value, good) in [("0", false), ("1", true), ("9", true), ("10", false)] {
            let mut o = parse(&format!("--n {value}"));
            assert_eq!(o.number_in("--n", 1..=9).is_some(), good, "{value}");
            assert_eq!(o.errors.is_empty(), good, "{value}");
        }
        for (value, good) in [("7", true), ("-1", false), ("7s", false), ("", false)] {
            let args = ["--n".to_string(), value.to_string()];
            let mut o = Options::parse(&args, &["--n"], &[], &[], &[]);
            assert_eq!(o.number::<u64>("--n").is_some(), good, "{value}");
            assert_eq!(o.errors.is_empty(), good, "{value}");
        }
        for (value, good) in [
            ("127.0.0.1:0", true),
            ("n1:2049", true),
            ("[::1]:2049", true),
            ("n1", false),
            (":2049", false),
            ("n1:99999", false),
            ("[::1:2049", false),
        ] {
            let mut o = parse(&format!("--at {value}"));
            assert_eq!(o.address("--at").is_some(), good, "{value}");
            assert_eq!(o.errors.is_empty(), good, "{value}");
        }
        assert!(parse("img").number::<u64>("--n").is_none());
    }

    #[test]
    fn a_size_may_have_a_unit() {
        for (value, want) in [
            ("268435456", Some(256 << 20)),
            ("256M", Some(256 << 20)),
            ("262144k", Some(256 << 20)),
            ("8G", Some(8 << 30)),
            ("1t", Some(1 << 40)),
            ("255M", None),
            ("8", None),
            ("8GB", None),
            ("G", None),
            ("-1G", None),
            ("1.5G", None),
            ("16777216T", None),
        ] {
            let mut o = parse(&format!("--n {value}"));
            assert_eq!(o.size("--n", 256 << 20), want, "{value}");
            assert_eq!(o.errors.is_empty(), want.is_some(), "{value}");
        }
    }
}
