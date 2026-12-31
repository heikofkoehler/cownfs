//! What the command line programs have in common.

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
