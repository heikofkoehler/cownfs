//! What one frame holds, byte by byte, and the file `id`.
//! The layout is in `docs/storage-layout.md`, "The local log".

use super::{LogId, Place, VolumeId};

/// Frames start at a multiple of this and are filled up to the next one with
/// zeros: also the unit in which a log is read past the page cache.
pub(super) const ALIGN: usize = 4096;
const TAG: &[u8; 8] = b"CLOGFRM\0";
/// Version of the whole log. The file `id` has it too, and decides.
pub(super) const VERSION: u16 = 1;
pub(super) const HEAD: usize = 80;
pub(super) const NOTE: usize = 32;
pub(super) const GROUP: usize = 40;
/// The length in front of each record.
pub(super) const LEN: usize = 4;
const CRC_AT: usize = 12;

/// CRC32C like `churnfs_core::checksum`, with a table that is three times as
/// fast: a frame of 8 MiB would otherwise take longer to sum up than to sync.
static CRC32C: crc::Crc<u32, crc::Table<16>> =
    crc::Crc::<u32, crc::Table<16>>::new(&crc::CRC_32_ISCSI);

pub(super) fn crc32c(data: &[u8]) -> u32 {
    CRC32C.checksum(data)
}

/// `buf` must be long enough: all callers have checked that.
pub(super) fn u32_at(buf: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(buf[at..at + 4].try_into().unwrap())
}
pub(super) fn u64_at(buf: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(buf[at..at + 8].try_into().unwrap())
}
fn id_at(buf: &[u8], at: usize) -> [u8; 16] {
    buf[at..at + 16].try_into().unwrap()
}

pub(super) fn padded(len: usize) -> usize {
    len.next_multiple_of(ALIGN)
}

/// "Up to `up_to`, and all earlier epochs, this volume needs nothing."
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Note {
    pub volume: VolumeId,
    pub epoch: u64,
    pub up_to: u64,
}

/// Consecutive records of one volume. `bytes` has the length of each in
/// front of it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Group<'a> {
    pub volume: VolumeId,
    pub epoch: u64,
    pub first_seq: u64,
    pub count: u32,
    pub bytes: &'a [u8],
}

/// Everything of a frame that is not a note or a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Head {
    pub log: LogId,
    pub at: Place,
    /// Where the valid frame before this one ended.
    pub prev: Place,
    /// Lowest segment that was still needed.
    pub oldest: u64,
}

/// Encodes a frame into `out`, which it replaces.
pub(super) fn encode<'a>(
    out: &mut Vec<u8>,
    head: &Head,
    notes: &[Note],
    groups: impl Iterator<Item = Group<'a>>,
) {
    out.clear();
    out.extend_from_slice(TAG);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&[0; 6]); // 2 unused, then the checksum
    out.extend_from_slice(&head.log);
    out.extend_from_slice(&head.at.segno.to_le_bytes());
    out.extend_from_slice(&head.at.pos.to_le_bytes());
    out.extend_from_slice(&[0; 4]); // length
    out.extend_from_slice(&head.prev.segno.to_le_bytes());
    out.extend_from_slice(&head.prev.pos.to_le_bytes());
    out.extend_from_slice(&(notes.len() as u32).to_le_bytes());
    out.extend_from_slice(&head.oldest.to_le_bytes());
    out.extend_from_slice(&[0; 8]); // number of groups, 4 unused
    debug_assert_eq!(out.len(), HEAD);
    for n in notes {
        out.extend_from_slice(&n.volume);
        out.extend_from_slice(&n.epoch.to_le_bytes());
        out.extend_from_slice(&n.up_to.to_le_bytes());
    }
    let mut count = 0u32;
    for g in groups {
        out.extend_from_slice(&g.volume);
        out.extend_from_slice(&g.epoch.to_le_bytes());
        out.extend_from_slice(&g.first_seq.to_le_bytes());
        out.extend_from_slice(&g.count.to_le_bytes());
        out.extend_from_slice(&(g.bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(g.bytes);
        count += 1;
    }
    let len = out.len();
    out[44..48].copy_from_slice(&(len as u32).to_le_bytes());
    out[72..76].copy_from_slice(&count.to_le_bytes());
    let crc = crc32c(out);
    out[CRC_AT..CRC_AT + 4].copy_from_slice(&crc.to_le_bytes());
    out.resize(padded(len), 0);
}

/// The checksum of an encoded frame.
pub(super) fn crc_of(frame: &[u8]) -> u32 {
    u32_at(frame, CRC_AT)
}

/// The length of the frame that `block` begins, if it looks like one of this
/// log. `max` is the largest frame there can be.
pub(super) fn length(block: &[u8], ids: &[LogId], max: usize) -> Option<usize> {
    if block.len() < HEAD || &block[..8] != TAG || block[8..12] != [VERSION as u8, 0, 0, 0] {
        return None;
    }
    // The ID is a secret of the directory, so what a client wrote into a
    // file never gets further than this.
    if !ids.contains(&id_at(block, 16)) {
        return None;
    }
    let len = u32_at(block, 44) as usize;
    (HEAD..=max).contains(&len).then_some(len)
}

/// The log ID in what may be a frame.
pub(super) fn id_of(block: &[u8]) -> Option<LogId> {
    (block.len() >= HEAD && &block[..8] == TAG).then(|| id_at(block, 16))
}

/// A frame whose checksum and structure are right. Whether it belongs where it
/// was found is for the caller to say.
pub(super) struct Frame<'a> {
    pub head: Head,
    pub crc: u32,
    buf: &'a [u8],
    notes: usize,
    groups: u32,
}

/// Checks the frame in `buf`, which is `padded(length(..))` long. `buf` is
/// changed for a moment only.
pub(super) fn decode(buf: &mut [u8], len: usize) -> Option<Frame<'_>> {
    if buf.len() != padded(len) || buf[len..].iter().any(|b| *b != 0) {
        return None;
    }
    let crc = u32_at(buf, CRC_AT);
    buf[CRC_AT..CRC_AT + 4].fill(0);
    let right = crc32c(&buf[..len]) == crc;
    buf[CRC_AT..CRC_AT + 4].copy_from_slice(&crc.to_le_bytes());
    if !right {
        return None;
    }
    let notes = u32_at(buf, 60) as usize;
    if notes > (len - HEAD) / NOTE {
        return None;
    }
    let frame = Frame {
        head: Head {
            log: id_at(buf, 16),
            at: Place {
                segno: u64_at(buf, 32),
                pos: u32_at(buf, 40),
            },
            prev: Place {
                segno: u64_at(buf, 48),
                pos: u32_at(buf, 56),
            },
            oldest: u64_at(buf, 64),
        },
        crc,
        buf: &buf[..len],
        notes,
        groups: u32_at(buf, 72),
    };
    frame.structure_is_right().then_some(frame)
}

impl<'a> Frame<'a> {
    /// The groups with their records must fill the frame exactly.
    fn structure_is_right(&self) -> bool {
        let mut at = HEAD + self.notes * NOTE;
        for _ in 0..self.groups {
            let Some(g) = self.group(at) else {
                return false;
            };
            let fits = g.first_seq > 0 && g.first_seq.checked_add(u64::from(g.count)).is_some();
            if g.count == 0 || !fits || !splits_into(g.bytes, g.count) {
                return false;
            }
            at += GROUP + g.bytes.len();
        }
        at == self.buf.len()
    }

    fn group(&self, at: usize) -> Option<Group<'a>> {
        let head = self.buf.get(at..at + GROUP)?;
        let bytes = u32_at(head, 36) as usize;
        Some(Group {
            volume: id_at(head, 0),
            epoch: u64_at(head, 16),
            first_seq: u64_at(head, 24),
            count: u32_at(head, 32),
            bytes: self.buf[at + GROUP..].get(..bytes)?,
        })
    }

    pub fn notes(&self) -> impl Iterator<Item = Note> + '_ {
        (0..self.notes).map(|i| {
            let n = &self.buf[HEAD + i * NOTE..];
            Note {
                volume: id_at(n, 0),
                epoch: u64_at(n, 16),
                up_to: u64_at(n, 24),
            }
        })
    }

    /// Each group, and where its bytes are in the frame.
    pub fn groups(&self) -> impl Iterator<Item = (usize, Group<'a>)> + '_ {
        let mut at = HEAD + self.notes * NOTE;
        (0..self.groups).map_while(move |_| {
            let g = self.group(at)?;
            let bytes_at = at + GROUP;
            at = bytes_at + g.bytes.len();
            Some((bytes_at, g))
        })
    }
}

/// The records in the bytes of a group. Ends early if the lengths are wrong.
pub(super) fn records(mut bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        let len = u32_at(bytes.get(..LEN)?, 0) as usize;
        let record = bytes[LEN..].get(..len)?;
        bytes = &bytes[LEN + len..];
        Some(record)
    })
}

fn splits_into(bytes: &[u8], count: u32) -> bool {
    let (mut n, mut used) = (0u64, 0);
    for r in records(bytes) {
        n += 1;
        used += LEN + r.len();
    }
    n == u64::from(count) && used == bytes.len()
}

const ID_TAG: &[u8; 8] = b"CLOGIDS\0";
const ID_HEAD: usize = 32;
/// More log IDs than this are not kept in either list: the disk is broken.
pub(super) const MAX_IDS: usize = 4096;
/// The longest file `id`.
pub(super) const MAX_ID_FILE: usize = ID_HEAD + 2 * 16 * MAX_IDS + 4;
/// Stands in `id` for earlier log IDs that are not known any more.
pub(super) const UNKNOWN: LogId = [0; 16];

/// The file `id`. Its first 12 bytes and the checksum at its end have the
/// same place in every version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Ids {
    /// Set after a clean end, and while nothing was written yet: no record
    /// up to this end of the log is needed any more. If the log ends somewhere
    /// else, this file is older than the log.
    pub closed: Option<Place>,
    /// The present log ID, then the earlier ones, whose records may still be
    /// needed.
    pub ids: Vec<LogId>,
    /// IDs that this directory had before and of which no record is needed any
    /// more, the newest first. It only tells whether a log was this one: no
    /// frame is valid because of it, and it says nothing about damage.
    pub past: Vec<LogId>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum IdFile {
    Ids(Ids),
    OtherVersion { found: u16, empty: bool },
    Damaged,
}

impl Ids {
    /// Puts `old` in front of `past`, each ID once.
    pub fn retire(&mut self, old: &[LogId]) {
        let mut past: Vec<LogId> = Vec::new();
        for id in old.iter().chain(&self.past) {
            if *id != UNKNOWN && *id != self.ids[0] && !past.contains(id) {
                past.push(*id);
            }
        }
        past.truncate(MAX_IDS);
        self.past = past;
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = ID_TAG.to_vec();
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&[u8::from(self.closed.is_some()), 0]);
        out.extend_from_slice(&(self.ids.len() as u32).to_le_bytes());
        let end = self.closed.unwrap_or_default();
        out.extend_from_slice(&end.segno.to_le_bytes());
        out.extend_from_slice(&end.pos.to_le_bytes());
        out.extend_from_slice(&(self.past.len() as u32).to_le_bytes());
        for id in self.ids.iter().chain(&self.past) {
            out.extend_from_slice(id);
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(buf: &[u8]) -> IdFile {
        let Some(at) = buf.len().checked_sub(4).filter(|at| *at >= 12) else {
            return IdFile::Damaged;
        };
        let body = &buf[..at];
        if crc32c(body) != u32_at(buf, at) || &body[..8] != ID_TAG || body[10] > 1 {
            return IdFile::Damaged;
        }
        let empty = body[10] == 1;
        let found = u16::from_le_bytes([body[8], body[9]]);
        if found != VERSION {
            return IdFile::OtherVersion { found, empty };
        }
        if body.len() < ID_HEAD || (body.len() - ID_HEAD) % 16 != 0 {
            return IdFile::Damaged;
        }
        let end = Place {
            segno: u64_at(body, 16),
            pos: u32_at(body, 24),
        };
        let mut ids: Vec<LogId> = body[ID_HEAD..].chunks(16).map(|c| id_at(c, 0)).collect();
        let (n, past) = (u32_at(body, 12) as usize, u32_at(body, 28) as usize);
        let right = (1..=MAX_IDS).contains(&n) && past <= MAX_IDS && ids.len() == n + past;
        let past = if right { ids.split_off(n) } else { Vec::new() };
        if right && !past.contains(&UNKNOWN) {
            IdFile::Ids(Ids {
                closed: empty.then_some(end),
                ids,
                past,
            })
        } else {
            IdFile::Damaged
        }
    }
}
