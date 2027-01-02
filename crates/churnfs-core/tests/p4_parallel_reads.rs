//! P4: truly parallel reads.
//!
//! Before P4, every read ran one after the other behind the global `Shared`
//! mutex (`read_from` held it across the whole read); after P4, data I/O goes
//! straight to the device via `&self` (positional pread) with no lock.
//!
//! `p4_parallel_reads_run_at_once` looks for that fault without a clock: the
//! device holds each read until 16 of them are in it. However slow or busy the
//! machine is, they get there, unless one read keeps the others out.
//!
//! `p4_parallel_reads_scale` measures, by hand: 16 readers are to have >= 8x
//! the throughput of one on cached data. That compares two times, so it says
//! nothing on a machine with fewer cores or with other work. It writes 16 files
//! (3 MiB each), warms the page cache and the node cache, then measures
//! aggregate `Fs::read` throughput with 1 and with 16 threads doing sequential
//! 1 MiB reads.
//!
//! One file per reader thread: the readahead tracker is per-inode shared
//! state, so 16 threads on one inode would defeat each other's readahead
//! and make the comparison unfair. Separate files give every thread the
//! same sequential pattern.

use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use churnfs_core::block::{BlockDevice, FileDevice};
use churnfs_core::engine::{Fs, ROOT_INO};

/// 1 MiB read chunks; 16 files x 3 MiB; 64 MiB image.
const CHUNK: usize = 1024 * 1024;
const FILE_SIZE: usize = 3 * 1024 * 1024;
const NFILES: usize = 16;
const IMAGE_BLOCKS: u64 = 16384;

/// Timed passes per thread count. Enough for a stable number, short enough
/// for CI.
const PASSES: usize = 6;

fn tmp_path(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("churnfs-p4-{tag}-{}.img", std::process::id()))
}

/// Cheap rolling checksum (u64 lanes) for benchmark data verification.
fn checksum(data: &[u8]) -> u64 {
    let mut acc = 0u64;
    let (chunks, tail) = data.as_chunks::<8>();
    for c in chunks {
        acc = acc.wrapping_add(u64::from_le_bytes(*c));
    }
    for &b in tail {
        acc = acc.wrapping_add(b as u64);
    }
    acc
}

/// Aggregate read throughput (bytes/sec). Thread `t` reads file `t % ninos`
/// sequentially; with 1 thread only file 0 is read.
fn measure(fs: &Arc<Fs>, inos: &[u64], expected: &[u64], nthreads: usize) -> f64 {
    // Warmup: one full sequential pass over every file (page cache + node
    // cache hot), capturing each file's expected checksum.
    let mut warm: Vec<u64> = vec![0; inos.len()];
    for (fi, &ino) in inos.iter().enumerate() {
        let mut off = 0u64;
        while off < FILE_SIZE as u64 {
            let n = CHUNK.min(FILE_SIZE - off as usize);
            let data = fs.read(ino, off, n).expect("warmup read");
            assert_eq!(data.len(), n);
            warm[fi] = warm[fi].wrapping_add(checksum(&data));
            off += n as u64;
        }
        assert_eq!(warm[fi], expected[fi], "warmup checksum mismatch");
    }

    let start = Instant::now();
    std::thread::scope(|s| {
        for t in 0..nthreads {
            let fs = Arc::clone(fs);
            // 1 thread reads file 0; 16 threads read files 0..16.
            let ino = inos[t % inos.len()];
            let exp = expected[t % expected.len()];
            s.spawn(move || {
                for _ in 0..PASSES {
                    let mut total: u64 = 0;
                    let mut off = 0u64;
                    while off < FILE_SIZE as u64 {
                        let n = CHUNK.min(FILE_SIZE - off as usize);
                        let data = fs.read(ino, off, n).expect("bench read");
                        assert_eq!(data.len(), n);
                        total = total.wrapping_add(checksum(&data));
                        off += n as u64;
                    }
                    // Parallel reads must return correct data, not just
                    // run fast.
                    assert_eq!(total, exp, "data corruption under parallel read");
                }
            });
        }
    });
    let secs = start.elapsed().as_secs_f64();
    // Bytes actually read: 1 thread reads 1 file, 16 threads read 16 files.
    let files_read = if nthreads == 1 { 1 } else { nthreads };
    (files_read * PASSES * FILE_SIZE) as f64 / secs
}

/// A device whose reads wait for each other once [`Meeting::call`] was called.
struct Meeting {
    dev: FileDevice,
    state: Mutex<Met>,
    all_here: Condvar,
}

#[derive(Default)]
struct Met {
    called: bool,
    here: usize,
    /// The most that were here at a time.
    most: usize,
}

impl Meeting {
    /// The next reads wait in here until there are [`NFILES`] of them.
    fn call(&self) {
        self.state.lock().unwrap().called = true;
    }

    fn attend(&self) {
        let mut s = self.state.lock().unwrap();
        s.here += 1;
        s.most = s.most.max(s.here);
        if s.here == NFILES {
            s.called = false;
            self.all_here.notify_all();
        }
        // Long, since it is only waited for if somebody cannot come.
        let limit = Duration::from_secs(60);
        let wait = self.all_here.wait_timeout_while(s, limit, |s| s.called);
        let mut s = wait.unwrap().0;
        // Or each of them would wait so long.
        s.called = false;
        s.here -= 1;
    }
}

impl BlockDevice for Meeting {
    fn block_count(&self) -> u64 {
        self.dev.block_count()
    }
    fn read_block(&self, n: u64, buf: &mut churnfs_core::Block) -> std::io::Result<()> {
        self.attend();
        self.dev.read_block(n, buf)
    }
    fn read_blocks(&self, start: u64, buf: &mut [u8]) -> std::io::Result<()> {
        self.attend();
        self.dev.read_blocks(start, buf)
    }
    fn write_block(&self, n: u64, buf: &churnfs_core::Block) -> std::io::Result<()> {
        self.dev.write_block(n, buf)
    }
    fn sync(&self) -> std::io::Result<()> {
        self.dev.sync()
    }
}

#[test]
fn p4_parallel_reads_run_at_once() {
    let path = tmp_path("meeting");
    let dev = Arc::new(Meeting {
        dev: FileDevice::create(&path, 4096).expect("create"),
        state: Mutex::default(),
        all_here: Condvar::new(),
    });
    let mut fs = Fs::format_on(dev.clone(), 4096).expect("format");
    let inos: Vec<u64> = (0..NFILES)
        .map(|i| {
            let name = format!("f{i}");
            let ino = fs.create(ROOT_INO, name.as_bytes(), 0o644, 0, 0).unwrap();
            fs.write(ino, 0, &[i as u8; 8192]).unwrap();
            ino
        })
        .collect();
    fs.commit().expect("commit");
    // So that only the data comes from the device afterwards.
    for &ino in &inos {
        fs.read(ino, 0, 8192).unwrap();
    }
    dev.call();
    std::thread::scope(|s| {
        for (i, &ino) in inos.iter().enumerate() {
            let fs = &fs;
            s.spawn(move || assert_eq!(fs.read(ino, 0, 8192).unwrap(), [i as u8; 8192]));
        }
    });
    let most = dev.state.lock().unwrap().most;
    assert_eq!(most, NFILES, "so many reads were in the device at a time");
    let _ = std::fs::remove_file(&path);
}

#[test]
#[ignore = "a measurement: needs 16 cores and nothing else running"]
fn p4_parallel_reads_scale() {
    let path = tmp_path("bench");
    let _ = std::fs::remove_file(&path);

    // Build the image: 16 files x 3 MiB with deterministic content.
    // Byte (fi, off+i) = (fi * 31 + off + i) % 251 so every file differs.
    let mut fs = Fs::format(&path, IMAGE_BLOCKS).expect("format");
    let mut inos = Vec::with_capacity(NFILES);
    for fi in 0..NFILES {
        let ino = fs
            .create(ROOT_INO, format!("f{fi}").as_bytes(), 0o644, 0, 0)
            .expect("create");
        let mut off = 0u64;
        while off < FILE_SIZE as u64 {
            let n = CHUNK.min(FILE_SIZE - off as usize);
            let data: Vec<u8> = (0..n)
                .map(|i| ((fi * 31 + off as usize + i) % 251) as u8)
                .collect();
            fs.write(ino, off, &data).expect("write");
            off += n as u64;
        }
        inos.push(ino);
    }
    fs.commit().expect("commit");
    drop(fs);

    // Reopen (cold node cache, warm page cache); the timed warmup reheats it.
    let fs = Arc::new(Fs::open(&path).expect("open"));

    // Expected checksums, computed once on a quiet single pass.
    let mut expected = vec![0u64; NFILES];
    for (fi, &ino) in inos.iter().enumerate() {
        let mut off = 0u64;
        while off < FILE_SIZE as u64 {
            let n = CHUNK.min(FILE_SIZE - off as usize);
            let data = fs.read(ino, off, n).expect("expected read");
            expected[fi] = expected[fi].wrapping_add(checksum(&data));
            off += n as u64;
        }
    }

    let t1 = measure(&fs, &inos, &expected, 1);
    let t16 = measure(&fs, &inos, &expected, 16);
    let ratio = t16 / t1;
    println!("P4: 1-thread read throughput:  {:.1} MiB/s", t1 / 1048576.0);
    println!(
        "P4: 16-thread read throughput: {:.1} MiB/s",
        t16 / 1048576.0
    );
    println!("P4: scaling ratio 16/1: {ratio:.2}x");

    let parallelism = std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(2) as f64;
    // P4 authoritative gate (docs/history.md): 16 readers scale >= 8x vs 1 reader
    // on cached data. UNCONDITIONAL — no adaptive relaxation.
    // This gate requires a 16-core machine to measure. On smaller hardware
    // the gate is RED (cannot be validated), not weakened.
    assert!(
        parallelism >= 16.0,
        "P4 GATE RED: 8x scaling requires 16 cores to measure (have {parallelism}). \
         Run on a 16-core machine; do not weaken the assertion."
    );
    println!("P4: available parallelism {parallelism}, required ratio 8.00x");
    assert!(
        ratio >= 8.0,
        "P4 FAILED: 16-thread scaling {ratio:.2}x < required 8.00x \
         (1-thread {t1:.1} B/s, 16-thread {t16:.1} B/s)"
    );

    let _ = std::fs::remove_file(&path);
}
