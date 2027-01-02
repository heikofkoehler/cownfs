//! P0.1: Bitmap CRC32C sidecars + generation fallback.
//!
//! Tests for the per-bitmap-block CRC32C sidecars and the newest-to-oldest
//! superblock fallback on `BitmapCorrupt`.

use churnfs_core::engine::{Fs, FsError};
use std::path::PathBuf;

/// Helper to create a test image path.
fn test_img(name: &str) -> PathBuf {
    let mut p = std::env::temp_dir();
    p.push(format!("churnfs-p53-{name}-{}.img", std::process::id()));
    let _ = std::fs::remove_file(&p);
    p
}

/// Corrupt a single bit in the bitmap area of the newest slot's active bitmap.
fn corrupt_bitmap_bit(img: &PathBuf, bit_offset: u64) {
    use churnfs_core::block::{BlockDevice, FileDevice};
    use churnfs_core::superblock;

    let dev = FileDevice::open(img).unwrap();
    let (sb, _) = superblock::open(&dev).unwrap();
    let bitmap_start = sb.bitmap_start + sb.bitmap_base_area * sb.bitmap_blocks;
    let block_idx = bit_offset / 4096 / 8;
    let byte_in_block = (bit_offset / 8) % 4096;
    let bit_in_byte = bit_offset % 8;

    let mut blk = [0u8; 4096];
    dev.read_block(bitmap_start + block_idx, &mut blk).unwrap();
    blk[byte_in_block as usize] ^= 1 << bit_in_byte;
    dev.write_block(bitmap_start + block_idx, &blk).unwrap();
    dev.sync().unwrap();
}

/// Test 1: Corrupt the newest bitmap, verify fallback to older generation.
#[test]
fn bitmap_corrupt_falls_back_to_older_generation() {
    let img = test_img("fallback");
    {
        let mut fs = Fs::format(&img, 4096).unwrap();
        // Do a commit to create a second generation.
        fs.commit().unwrap();
        // Write some data to ensure the bitmap changes.
        let ino = fs.create(1, b"testfile", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, b"hello world").unwrap();
        fs.commit().unwrap();
    }
    // Corrupt a bit in the newest bitmap.
    corrupt_bitmap_bit(&img, 100);

    // Open should fall back to the older generation.
    let fs = Fs::open(&img).expect("open should fall back to older generation");
    // Verify the filesystem is consistent.
    fs.check()
        .expect("check should pass on fallback generation");
    let _ = std::fs::remove_file(&img);
}

/// Test 2: Corrupt both bitmap areas, verify open fails with BitmapCorrupt.
#[test]
fn bitmap_corrupt_both_areas_fails() {
    let img = test_img("both-corrupt");
    {
        let mut fs = Fs::format(&img, 4096).unwrap();
        fs.commit().unwrap();
    }
    // Corrupt bits in both bitmap areas.
    // Area 0 starts at block 2, area 1 at block 2 + bblocks.
    use churnfs_core::block::{BlockDevice, FileDevice};
    use churnfs_core::superblock;

    let dev = FileDevice::open(&img).unwrap();
    let (sb, _) = superblock::open(&dev).unwrap();
    let bblocks = sb.bitmap_blocks;
    for area in 0..2 {
        let bitmap_start = sb.bitmap_start + area * bblocks;
        let mut blk = [0u8; 4096];
        dev.read_block(bitmap_start, &mut blk).unwrap();
        blk[0] ^= 0xFF; // Flip all bits in first byte
        dev.write_block(bitmap_start, &blk).unwrap();
    }
    dev.sync().unwrap();
    drop(dev);

    // Open should fail with BitmapCorrupt (both slots' bitmaps are bad).
    match Fs::open(&img) {
        Err(FsError::BitmapCorrupt) => {} // expected
        Err(e) => panic!("expected BitmapCorrupt, got: {e:?}"),
        Ok(_) => panic!("expected BitmapCorrupt, got Ok"),
    }
    let _ = std::fs::remove_file(&img);
}

/// Test 3: Fresh format reopens immediately without another checkpoint.
#[test]
fn fresh_format_reopens_immediately() {
    let img = test_img("fresh");
    {
        let _fs = Fs::format(&img, 4096).unwrap();
        // No commit, drop immediately.
    }
    // Should open without needing another commit.
    let fs = Fs::open(&img).expect("fresh format should reopen immediately");
    fs.check().expect("check should pass on fresh format");
    let _ = std::fs::remove_file(&img);
}

/// Write `bytes` over the start of block `block`.
fn overwrite(img: &PathBuf, block: u64, at: usize, bytes: &[u8]) {
    use churnfs_core::block::{BlockDevice, FileDevice};
    let dev = FileDevice::open(img).unwrap();
    let mut blk = [0u8; 4096];
    dev.read_block(block, &mut blk).unwrap();
    blk[at..at + bytes.len()].copy_from_slice(bytes);
    dev.write_block(block, &blk).unwrap();
    dev.sync().unwrap();
}

/// The first block with the checksums of slot `slot`'s bitmap.
fn checksums_of(img: &PathBuf, slot: u64) -> u64 {
    use churnfs_core::superblock;
    let dev = churnfs_core::block::FileDevice::open(img).unwrap();
    let (sb, _) = superblock::open(&dev).unwrap();
    let cb = superblock::bitmap_crc_blocks(sb.bitmap_blocks);
    sb.bitmap_start + 2 * sb.bitmap_blocks + slot * cb
}

/// Test 4: A bitmap whose checksums have lost their tag counts as damaged.
#[test]
fn a_missing_crc_magic_is_damage() {
    let img = test_img("no-magic");
    let before = {
        let mut fs = Fs::format(&img, 4096).unwrap();
        for name in [b"a", b"b", b"c"] {
            fs.create(1, name, 0o644, 0, 0).unwrap();
            fs.commit().unwrap();
        }
        fs.generation() - 1
    };
    let active = {
        let dev = churnfs_core::block::FileDevice::open(&img).unwrap();
        churnfs_core::superblock::open(&dev).unwrap().1 as u64
    };
    overwrite(&img, checksums_of(&img, active), 0, &[0; 8]);
    {
        let fs = Fs::open(&img).expect("the other slot is good");
        assert_eq!(fs.generation(), before);
        assert!(fs.lookup(1, b"b").unwrap().is_some());
        assert!(fs.lookup(1, b"c").unwrap().is_none());
        fs.check().unwrap();
    }
    overwrite(&img, checksums_of(&img, 1 - active), 0, &[0; 8]);
    match Fs::open(&img) {
        Err(FsError::BitmapCorrupt) => {}
        Err(e) => panic!("expected BitmapCorrupt, got: {e:?}"),
        Ok(_) => panic!("expected BitmapCorrupt, got Ok"),
    }
    let _ = std::fs::remove_file(&img);
}

/// Either superblock slot of a new image is enough.
#[test]
fn a_new_image_survives_the_loss_of_a_slot() {
    // With one bitmap block, and with four.
    for blocks in [4096, 100_000] {
        for slot in 0..2 {
            let img = test_img(&format!("new-{blocks}-{slot}"));
            drop(Fs::format(&img, blocks).unwrap());
            overwrite(&img, slot, 0, &[0xFF; 4096]);
            {
                let mut fs = Fs::open(&img).unwrap();
                fs.check().unwrap_or_else(|e| panic!("slot {slot}: {e}"));
                for i in 0..20u8 {
                    let ino = fs.create(1, &[b'a' + i], 0o644, 0, 0).unwrap();
                    fs.write(ino, 0, &vec![i; 20_000]).unwrap();
                }
                fs.commit().unwrap();
            }
            let fs = Fs::open(&img).unwrap_or_else(|e| panic!("slot {slot}: {e}"));
            fs.check().unwrap_or_else(|e| panic!("slot {slot}: {e}"));
            for i in 0..20u8 {
                let (ino, _) = fs.lookup(1, &[b'a' + i]).unwrap().unwrap();
                assert_eq!(fs.read(ino, 0, 30_000).unwrap(), vec![i; 20_000]);
            }
            let _ = std::fs::remove_file(&img);
        }
    }
}

/// An image of another format version is not a damaged one.
#[test]
fn another_format_version_is_named() {
    let img = test_img("version");
    drop(Fs::format(&img, 4096).unwrap());
    overwrite(&img, 1, 8, &[5]);
    Fs::open(&img).unwrap().check().unwrap();
    // Named also if the other slot is damaged.
    overwrite(&img, 0, 100, &[0xFF; 8]);
    let named = |img: &PathBuf| {
        let e = Fs::open(img).err().unwrap().to_string();
        assert!(e.contains("version 5") && e.contains("version 6"), "{e}");
    };
    named(&img);
    overwrite(&img, 0, 8, &[5]);
    named(&img);
    let _ = std::fs::remove_file(&img);
}

/// Test 5: Sidecars spanning multiple blocks (large image).
/// Uses a large image where bblocks > 1, ensuring the sidecar spans multiple blocks.
/// Verifies that CRCs are written and verified correctly for multi-block bitmaps.
#[test]
fn sidecar_spans_multiple_blocks() {
    // 100K blocks: bitmap bits = 100K, bytes = 12500, blocks = 4 (12500/4096=3.05).
    let img = test_img("multiblock");
    let blocks = 100_000u64;
    {
        let mut fs = Fs::format(&img, blocks).unwrap();
        fs.commit().unwrap();
        // Write data to dirty the bitmap.
        let ino = fs.create(1, b"bigfile", 0o644, 0, 0).unwrap();
        fs.write(ino, 0, b"x".repeat(10000).as_slice()).unwrap();
        fs.commit().unwrap();
    }
    // Verify it opens and the bitmap is consistent.
    // This exercises the multi-block sidecar read path in verify_bitmap_crcs.
    let fs = Fs::open(&img).expect("multi-block sidecar should open");
    fs.check().expect("check should pass");
    let _ = std::fs::remove_file(&img);
}
