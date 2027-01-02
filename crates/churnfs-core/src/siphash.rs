//! The keyed hash of names: SipHash-2-4. Its key is a secret of the volume,
//! so that nobody can choose names that collide, also not from the cookies of
//! READDIR, which show most of the hash. Hashes are stored: this must never
//! give other results.

/// SipHash-2-4 of `data`.
pub fn siphash24(key: &[u8; 16], data: &[u8]) -> u64 {
    let word = |b: &[u8]| u64::from_le_bytes(b.try_into().expect("8 bytes"));
    let (k0, k1) = (word(&key[..8]), word(&key[8..]));
    let mut v = [
        k0 ^ 0x736f_6d65_7073_6575,
        k1 ^ 0x646f_7261_6e64_6f6d,
        k0 ^ 0x6c79_6765_6e65_7261,
        k1 ^ 0x7465_6462_7974_6573,
    ];
    let add = |v: &mut [u64; 4], m: u64| {
        v[3] ^= m;
        rounds(v, 2);
        v[0] ^= m;
    };
    let chunks = data.chunks_exact(8);
    let rest = chunks.remainder();
    chunks.for_each(|c| add(&mut v, word(c)));
    let mut last = [0; 8];
    last[..rest.len()].copy_from_slice(rest);
    last[7] = data.len() as u8;
    add(&mut v, word(&last));
    v[2] ^= 0xff;
    rounds(&mut v, 4);
    v[0] ^ v[1] ^ v[2] ^ v[3]
}

fn rounds(v: &mut [u64; 4], n: usize) {
    for _ in 0..n {
        v[0] = v[0].wrapping_add(v[1]);
        v[1] = v[1].rotate_left(13) ^ v[0];
        v[0] = v[0].rotate_left(32);
        v[2] = v[2].wrapping_add(v[3]);
        v[3] = v[3].rotate_left(16) ^ v[2];
        v[0] = v[0].wrapping_add(v[3]);
        v[3] = v[3].rotate_left(21) ^ v[0];
        v[2] = v[2].wrapping_add(v[1]);
        v[1] = v[1].rotate_left(17) ^ v[2];
        v[2] = v[2].rotate_left(32);
    }
}

/// Bits of [`name_hash`]. With the 8 bits of a collision number behind them
/// a slot has 63: the clients of NFS take the cookie of an entry for a signed
/// position in the directory.
const BITS: u32 = 55;

/// The hash of `name` (at most 255 bytes), never 0 and never the largest
/// number: no slot may be 0, 1 or 2, which NFS reserves, or `i64::MAX`.
/// `scope` keeps the users of one key apart: it is the inode of the
/// directory, always below 2^63, or 2^63 and the number of a snapshot, for the
/// names of its forks.
pub fn name_hash(key: &[u8; 16], scope: u64, name: &[u8]) -> u64 {
    let mut data = [0; 8 + 255];
    data[..8].copy_from_slice(&scope.to_le_bytes());
    data[8..8 + name.len()].copy_from_slice(name);
    let hash = siphash24(key, &data[..8 + name.len()]) >> (64 - BITS);
    #[cfg(test)]
    let hash = HASHES.get().map_or(hash, |n| hash % n);
    hash.clamp(1, (1 << BITS) - 2)
}

#[cfg(test)]
thread_local! {
    static HASHES: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Until this is dropped, the names that this thread uses have so many
/// different hashes only, if a number is given. A filesystem must keep what it
/// was made with.
#[cfg(test)]
pub(crate) struct Hashes(());

#[cfg(test)]
impl Hashes {
    pub(crate) fn only(n: Option<u64>) -> Self {
        HASHES.set(n);
        Hashes(())
    }
}

#[cfg(test)]
impl Drop for Hashes {
    fn drop(&mut self) {
        HASHES.set(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The vectors of the paper of Aumasson and Bernstein, and of its
    /// reference code: the key and the data count up from 0.
    #[test]
    fn published_vectors() {
        let key: [u8; 16] = std::array::from_fn(|i| i as u8);
        let data: Vec<u8> = (0..15).collect();
        for (len, hash) in [
            (0, 0x726f_db47_dd0e_0e31),
            (8, 0x93f5_f579_9a93_2462),
            (15, 0xa129_ca61_49be_45e5),
        ] {
            assert_eq!(siphash24(&key, &data[..len]), hash, "{len} bytes");
        }
    }

    #[test]
    #[allow(deprecated)]
    fn the_same_as_that_of_the_standard_library() {
        use std::hash::{Hasher, SipHasher};
        let key: [u8; 16] = std::array::from_fn(|i| (i * 37 + 5) as u8);
        let half = |r: std::ops::Range<usize>| u64::from_le_bytes(key[r].try_into().unwrap());
        let data: Vec<u8> = (0..=263).map(|i| (i * 11) as u8).collect();
        for len in 0..data.len() {
            let mut std = SipHasher::new_with_keys(half(0..8), half(8..16));
            std.write(&data[..len]);
            assert_eq!(siphash24(&key, &data[..len]), std.finish(), "{len} bytes");
        }
    }

    /// Stored trees depend on it.
    #[test]
    fn hashes_of_names_stay_what_they_are() {
        let key = [7; 16];
        let hash = name_hash(&key, 1, b"name");
        let data = [&1u64.to_le_bytes()[..], b"name"].concat();
        assert_eq!(hash, siphash24(&key, &data) >> 9);
        assert!(hash != name_hash(&key, 2, b"name") && hash != name_hash(&[8; 16], 1, b"name"));
        name_hash(&key, u64::MAX, &[255; 255]);
        let _one = Hashes::only(Some(1));
        assert_eq!(name_hash(&key, 1, b"name"), 1);
    }
}
