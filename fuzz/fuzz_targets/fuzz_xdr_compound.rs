#![no_main]
use libfuzzer_sys::fuzz_target;
use churnfs_nfs::nfs4::{Compound, Op};
use churnfs_nfs::xdr::Reader;

fuzz_target!(|data: &[u8]| {
    // T3: XDR/COMPOUND decode. Must not panic on arbitrary bytes.
    let mut r = Reader::new(data);
    if let Ok(c) = Compound::decode(&mut r) {
        // Nothing is read behind an operation that cannot be decoded.
        let bad = c.ops.iter().position(|op| matches!(op, Op::Bad { .. }));
        assert!(bad.is_none_or(|i| i + 1 == c.ops.len()));
    }
});
