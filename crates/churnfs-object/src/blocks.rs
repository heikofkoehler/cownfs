//! Memory for the content of segments: cached ones, and those that are not
//! uploaded yet.
//!
//! It comes from one pool for the process, in blocks. glibc keeps freed memory
//! in the heap that it came from, and there is one for each CPU: when the
//! content of the cache changed, its old and its new memory lay in different
//! heaps, and the process took several times the budget. Blocks of one size
//! fit everywhere, so what is free is used by the next segment, whatever its
//! length and whichever thread has it. Free blocks above a reserve go back to
//! the kernel. So the process takes what is in use and at most [`RESERVE`]
//! more.

use std::alloc::{handle_alloc_error, Layout};
use std::fmt;
use std::ptr::NonNull;
use std::sync::{Mutex, MutexGuard};

use churnfs_core::{Block, BLOCK_SIZE};

/// Mapped at a time. It takes memory only once it is used.
const REGION: usize = 32 << 20;
/// Free blocks that stay in memory, at most, in bytes. Half of them stay when
/// the others are given back.
pub const RESERVE: usize = 16 << 20;

static ZERO: Block = [0; BLOCK_SIZE];

/// A block of the pool. Whoever has it is the only one, and nobody can copy
/// it. Its content is anything until it is written.
struct Place(NonNull<Block>);

// SAFETY: it owns its block, as a Box would.
unsafe impl Send for Place {}
// SAFETY: a shared one only allows reads.
unsafe impl Sync for Place {}

struct Pool {
    /// Free and in memory, and free without memory.
    warm: Vec<Place>,
    cold: Vec<Place>,
    used: usize,
}

static POOL: Mutex<Pool> = Mutex::new(Pool {
    warm: Vec::new(),
    cold: Vec::new(),
    used: 0,
});

/// Nothing in here panics between two changes that belong together.
fn pool() -> MutexGuard<'static, Pool> {
    POOL.lock().unwrap_or_else(|e| e.into_inner())
}

impl Pool {
    fn take(&mut self) -> Place {
        if self.warm.is_empty() && self.cold.is_empty() {
            self.map();
        }
        self.used += 1;
        let free = self.warm.pop().or_else(|| self.cold.pop());
        free.expect("a region was mapped")
    }

    fn map(&mut self) {
        let (read_write, private) = (
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANON | libc::MAP_NORESERVE,
        );
        // SAFETY: a new mapping at a place that the kernel chooses.
        let at = unsafe { libc::mmap(std::ptr::null_mut(), REGION, read_write, private, -1, 0) };
        if at == libc::MAP_FAILED {
            // As a Vec without memory.
            handle_alloc_error(Layout::new::<[Block; REGION / BLOCK_SIZE]>());
        }
        // A huge page would stay in memory for a single block of it.
        #[cfg(target_os = "linux")]
        // SAFETY: the region that was just mapped.
        unsafe {
            libc::madvise(at, REGION, libc::MADV_NOHUGEPAGE)
        };
        let first = at.cast::<Block>();
        let blocks = (0..REGION / BLOCK_SIZE).rev();
        // SAFETY: all of them are in the region.
        let places = blocks.map(|i| Place(unsafe { NonNull::new_unchecked(first.add(i)) }));
        self.cold.extend(places);
    }
}

fn give_back(places: impl Iterator<Item = Place>) {
    let mut p = pool();
    let before = p.warm.len();
    p.warm.extend(places);
    p.used -= p.warm.len() - before;
    if p.warm.len() * BLOCK_SIZE <= RESERVE {
        return;
    }
    let most = p.warm.len() - RESERVE / BLOCK_SIZE / 2;
    let mut old: Vec<Place> = p.warm.drain(..most).collect();
    // The kernel takes its time, and nobody else has these blocks.
    drop(p);
    release(&mut old, page_size());
    pool().cold.extend(old);
}

/// The unit in which the kernel takes memory back.
fn page_size() -> usize {
    // SAFETY: it only reads a number.
    (unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize).max(BLOCK_SIZE)
}

/// Give the memory of free blocks to the kernel. Their content is lost. Only
/// whole pages go, since the rest of one may be in use.
fn release(free: &mut [Place], page: usize) {
    let advice = match cfg!(target_os = "linux") {
        true => libc::MADV_DONTNEED,
        false => libc::MADV_FREE,
    };
    free.sort_unstable_by_key(|p| p.0);
    let touch = |a: &Place, b: &Place| a.0.addr().get() + BLOCK_SIZE == b.0.addr().get();
    for run in free.chunk_by(touch) {
        let start = run[0].0.as_ptr().cast::<u8>();
        let skip = start.align_offset(page);
        let len = (run.len() * BLOCK_SIZE).saturating_sub(skip) / page * page;
        if len > 0 {
            // SAFETY: all of it is in `run`, which nobody else has.
            unsafe { libc::madvise(start.add(skip).cast(), len, advice) };
        }
    }
}

/// Bytes of the pool that are in use, and that are free and in memory.
pub fn memory() -> [usize; 2] {
    let p = pool();
    [p.used, p.warm.len()].map(|n| n * BLOCK_SIZE)
}

/// The blocks of a segment from its first one on. Those that were never
/// written read as zeros and take no memory.
#[derive(Default)]
pub struct Blocks {
    at: Vec<Option<Place>>,
    written: usize,
}

impl Blocks {
    /// A copy of `data`, which is whole blocks.
    pub fn of(data: &[u8]) -> Self {
        let (blocks, rest) = data.as_chunks::<BLOCK_SIZE>();
        assert!(rest.is_empty(), "not whole blocks");
        let at: Vec<_> = {
            let mut p = pool();
            blocks.iter().map(|_| Some(p.take())).collect()
        };
        for (to, from) in at.iter().flatten().zip(blocks) {
            // SAFETY: nobody else has the new block yet.
            unsafe { to.0.write(*from) };
        }
        let written = at.len();
        Self { at, written }
    }

    pub fn set(&mut self, i: usize, block: &Block) {
        if i >= self.at.len() {
            self.at.resize_with(i + 1, || None);
        }
        let place = self.at[i].get_or_insert_with(|| {
            self.written += 1;
            pool().take()
        });
        // SAFETY: `&mut self`, so nobody reads it.
        unsafe { place.0.write(*block) };
    }

    /// One past the highest block that was written.
    pub fn len(&self) -> usize {
        self.at.len()
    }

    pub fn is_empty(&self) -> bool {
        self.at.is_empty()
    }

    /// Memory of the written blocks and of the list of all of them.
    pub fn memory(&self) -> usize {
        self.written * BLOCK_SIZE + self.at.len() * size_of::<Option<Place>>()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Block> {
        self.from(0)
    }

    fn from(&self, first: usize) -> impl Iterator<Item = &Block> {
        // SAFETY: a place in `at` was written, and changes only with `&mut self`.
        let content = |p: &Place| unsafe { p.0.as_ref() };
        let at = self.at.get(first..).unwrap_or_default();
        at.iter().map(move |p| p.as_ref().map_or(&ZERO, content))
    }

    /// Fill `to`, whole blocks, from block `first` on. Beyond the end are zeros.
    pub fn copy_to(&self, first: usize, to: &mut [u8]) {
        let (blocks, rest) = to.as_chunks_mut::<BLOCK_SIZE>();
        assert!(rest.is_empty(), "not whole blocks");
        let content = self.from(first).chain(std::iter::repeat(&ZERO));
        for (to, from) in blocks.iter_mut().zip(content) {
            *to = *from;
        }
    }
}

impl Drop for Blocks {
    fn drop(&mut self) {
        give_back(self.at.drain(..).flatten());
    }
}

impl fmt::Debug for Blocks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} blocks, {} written", self.at.len(), self.written)
    }
}

// The pool is that of all tests of this program, so its numbers are bounds.
#[cfg(test)]
mod tests {
    use super::*;

    fn block(tag: usize) -> Block {
        let mut b = [tag as u8; BLOCK_SIZE];
        b[..8].copy_from_slice(&tag.to_le_bytes());
        b
    }

    /// The pool has free blocks that are full of ones.
    fn leave_ones() {
        drop(Blocks::of(&vec![0xff; 64 * BLOCK_SIZE]));
    }

    #[test]
    fn what_was_not_written_is_zero() {
        leave_ones();
        let mut b = Blocks::default();
        assert!(b.is_empty() && b.memory() == 0);
        b.set(5, &block(5));
        b.set(2, &block(1));
        b.set(2, &block(2)); // again, in the same place
        assert_eq!((b.len(), b.is_empty()), (6, false));
        assert_eq!(b.memory(), 2 * BLOCK_SIZE + 6 * 8);
        let all = [ZERO, ZERO, block(2), ZERO, ZERO, block(5)];
        assert!(b.iter().eq(&all));

        let mut to = [0xee; 4 * BLOCK_SIZE];
        b.copy_to(2, &mut to[..3 * BLOCK_SIZE]);
        assert_eq!(to[..3 * BLOCK_SIZE], all[2..5].concat());
        assert_eq!(to[3 * BLOCK_SIZE..], [0xee; BLOCK_SIZE], "not asked for");
        b.copy_to(4, &mut to);
        assert_eq!(to, [ZERO, block(5), ZERO, ZERO].concat()[..]);
        b.copy_to(9, &mut to);
        assert_eq!(to, [0; 4 * BLOCK_SIZE]);

        let whole = Blocks::of(&all.concat());
        assert!(whole.iter().eq(&all));
        assert_eq!(whole.memory(), 6 * (BLOCK_SIZE + 8));
    }

    #[test]
    fn threads_do_not_get_the_same_block() {
        const THREADS: usize = 8;
        // More than the reserve each, so blocks go to the kernel and back.
        const EACH: usize = RESERVE / BLOCK_SIZE + 1000;
        std::thread::scope(|s| {
            for t in 0..THREADS {
                s.spawn(move || {
                    for round in 0..3 {
                        let tag = |i: usize| block(i * THREADS * 3 + t * 3 + round);
                        let mut parts: Vec<Blocks> = Vec::new();
                        for first in (0..EACH).step_by(100) {
                            let some = first..(first + 100).min(EACH);
                            if first % 200 == 0 {
                                let content: Vec<Block> = some.map(tag).collect();
                                parts.push(Blocks::of(content.as_flattened()));
                            } else {
                                let mut b = Blocks::default();
                                some.rev().for_each(|i| b.set(i - first, &tag(i)));
                                parts.push(b);
                            }
                        }
                        assert!(parts
                            .iter()
                            .flat_map(Blocks::iter)
                            .copied()
                            .eq((0..EACH).map(tag)));
                        assert!(memory()[0] >= EACH * BLOCK_SIZE);
                        drop(parts);
                        assert!(memory()[1] <= RESERVE);
                    }
                });
            }
        });
    }

    #[test]
    fn only_whole_pages_go_to_the_kernel() {
        const PAGE: usize = 16 << 10; // four blocks
        const BLOCKS: usize = 24;
        #[repr(align(16384))]
        struct Pages([Block; BLOCKS]);
        let mut pages = Box::new(Pages(std::array::from_fn(|i| block(i + 1))));
        let first = pages.0.as_mut_ptr();
        // SAFETY: both are in `pages`, which nobody else uses meanwhile.
        let place = |i: usize| Place(unsafe { NonNull::new_unchecked(first.add(i)) });
        // Three runs in no order: 1 to 9, 13 and 14, and 16 to 20. The whole
        // pages in them are those from 4 and from 16 on.
        let free = [3, 9, 5, 4, 1, 7, 2, 6, 8, 20, 17, 19, 16, 18, 13, 14];
        release(&mut free.map(place), PAGE);
        for i in 0..BLOCKS {
            // SAFETY: as above.
            let now = unsafe { first.add(i).read_volatile() };
            match i {
                // Elsewhere the kernel takes it when it needs it.
                4..8 | 16..20 if cfg!(target_os = "linux") && page_size() <= PAGE => {
                    assert!(now == ZERO, "block {i} is still there")
                }
                4..8 | 16..20 => {}
                _ => assert!(now == block(i + 1), "block {i}"),
            }
        }
    }
}
