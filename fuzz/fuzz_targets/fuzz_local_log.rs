#![no_main]
use churnfs_object::local_log::fuzz::fuzz;
use libfuzzer_sys::fuzz_target;

// The log of a node after any damage: no panic, and no record that nobody wrote.
fuzz_target!(|data: &[u8]| fuzz(data));
