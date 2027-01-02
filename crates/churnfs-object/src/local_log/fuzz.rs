//! Recovery of a log that anything may have happened to. The fuzz target
//! `fuzz_local_log` calls [`fuzz`], and a unit test does with random input.
//!
//! Exists with the feature `sparse-mem` only, like [`super::sim`].

use std::sync::{Arc, OnceLock};

use super::frame::{self, Ids, ALIGN, HEAD};
use super::sim::{Copy, SimDisk};
use super::{recover, Recovered, Sizes, VolumeId, ID};
use super::{
    segment_name, LastBeat, LocalLog, LogDir, LogId, LogNotify, OpenError, Outcome, Place,
};

/// Four frames of one block fit into a segment.
pub(super) const SMALL: Sizes = Sizes {
    segment: 16 << 10,
    frame: 8 << 10,
    share: 2 << 10,
    record: 4 << 10,
    idle: 3 << 10,
    waiting: 32 << 10,
    notes: 4,
    files: 6,
    keep: 3,
};

/// Frames in the [`sample`], each with one record of every volume.
pub(super) const ROUNDS: u64 = 11;
pub(super) const SAMPLE_ID: LogId = [7; 16];
/// An ID that the sample had before.
pub(super) const PAST_ID: LogId = [5; 16];

struct Silent;
impl LogNotify for Silent {
    fn logged(&self, _: VolumeId, _: u64, _: Outcome) {}
}

/// The record of a change, so that whoever finds it can tell if it is right.
pub(super) fn sample_record(volume: u8, epoch: u64, seq: u64) -> Vec<u8> {
    let len = (seq * 53 + epoch * 7 + u64::from(volume)) % 700;
    (0..len)
        .map(|i| (i * 31 + seq * 17 + epoch * 5) as u8 ^ volume)
        .collect()
}

/// A log with three segments, and the place of its last frame but one. Volume 1
/// has an earlier epoch, volume 2 a commit in between, volume 3 nothing that
/// is still needed.
pub(super) fn sample() -> &'static (Copy, Place, Place) {
    static SAMPLE: OnceLock<(Copy, Place, Place)> = OnceLock::new();
    SAMPLE.get_or_init(|| {
        let disk = SimDisk::new(1);
        let ids = Ids {
            closed: Some(Place::default()),
            ids: vec![SAMPLE_ID],
            past: vec![PAST_ID],
        };
        disk.set_content(ID, Some(ids.encode()));
        let dir = LogDir::with_sizes(Arc::new(disk.clone()), SMALL).unwrap();
        let beat = LastBeat {
            log: SAMPLE_ID,
            synced: Place::default(),
            crc: 0,
        };
        let (mut writer, _) = recover::recover(dir, Some(beat), Arc::new(Silent)).unwrap();
        writer.prepare();
        let log = LocalLog {
            core: writer.core.clone(),
            thread: Default::default(),
        };
        let (mut before, mut end) = (Place::default(), Place::default());
        for round in 1..=ROUNDS {
            for volume in 1..=3u8 {
                let (epoch, seq) = if volume == 1 && round > 4 {
                    (2, round - 4)
                } else {
                    (1, round)
                };
                let record = sample_record(volume, epoch, seq);
                let id = [volume; 16];
                let stored = if volume == 3 { seq - 1 } else { 0 };
                log.append(id, epoch, seq, stored, &record, b"").unwrap();
                assert_eq!(log.want(id, epoch, seq), None);
            }
            while writer.step() {}
            (before, end) = (end, log.synced());
            if round == 5 {
                log.committed([2; 16], 1, 3);
            }
            log.committed([3; 16], 1, round);
        }
        assert!(end.segno == 3 && end.pos == 3 * ALIGN as u32, "{end:?}");
        (disk.copy(), before, end)
    })
}

/// Reads everything that recovery has found.
pub(super) fn read_all(
    log: &LocalLog,
    found: &Recovered,
    each: &mut dyn FnMut(VolumeId, u64, u64, &[u8]),
) {
    for f in &found.volumes {
        log.read(f.volume, f.log, f.epoch, f.first_seq, &mut |seq, record| {
            each(f.volume, f.epoch, seq, record);
            true
        })
        .expect("what was found can be read");
    }
}

/// Recovers from a directory made of `data`, which must not panic, take more
/// memory than the directory is large, or find a record that nobody wrote.
pub fn fuzz(data: &[u8]) {
    let Some((mode, data)) = data.split_first() else {
        return;
    };
    let disk = SimDisk::new(1);
    disk.cache_shines_through(mode & 2 != 0);
    let (mut input, mut input_size) = (data, 0);
    let mut number = |max: usize| {
        let Some((n, rest)) = input.split_first_chunk::<2>() else {
            return None;
        };
        input = rest;
        Some(usize::from(u16::from_le_bytes(*n)) % max)
    };
    let genuine = mode & 1 == 0;
    if genuine {
        // A log that was written properly, with some changes to it.
        disk.put_back(&sample().0);
        while let (Some(what), Some(segno), Some(at)) = (number(8), number(5), number(16 << 10)) {
            let name = if segno == 0 {
                ID.to_owned()
            } else {
                segment_name(segno as u64)
            };
            let Some(mut content) = disk.content(&name) else {
                continue;
            };
            match what {
                0 => disk.set_content(&name, None),
                1 => {
                    content.truncate(at);
                    disk.set_content(&name, Some(content));
                }
                2 => {
                    let other = segment_name(1 + at as u64 % 5);
                    let swapped = disk.content(&other);
                    disk.set_content(&other, Some(content));
                    disk.set_content(&name, swapped);
                }
                3 => content
                    .get_mut(at..)
                    .into_iter()
                    .flat_map(|c| c.iter_mut().take(512))
                    .for_each(|b| *b = 0),
                _ if !content.is_empty() => {
                    disk.flip(&name, at % content.len(), 1 << (what & 7));
                }
                _ => {}
            }
        }
    } else {
        // Files with any content, in which the parts that nobody could guess
        // are put right, so that the decoder gets to see the rest.
        // The file `id` has up to one earlier ID and up to three past ones.
        let more = |n: u8, from: u8| (0..n).map(move |i| [from + i; 16]);
        let ids = Ids {
            closed: None,
            ids: [SAMPLE_ID]
                .into_iter()
                .chain(more(mode >> 2 & 1, 20))
                .collect(),
            past: more(mode >> 3 & 3, PAST_ID[0]).collect(),
        };
        disk.set_content(ID, Some(ids.encode()));
        let size = data.len().next_multiple_of(ALIGN);
        for (i, part) in data.chunks(SMALL.segment as usize).enumerate().take(8) {
            let segno = i as u64 + 1;
            let mut file = part.to_vec();
            file.resize(SMALL.segment as usize, 0);
            for pos in (0..file.len()).step_by(ALIGN) {
                repair(
                    &mut file[pos..],
                    Place {
                        segno,
                        pos: pos as u32,
                    },
                );
            }
            disk.set_content(&segment_name(segno), Some(file));
        }
        input_size = size;
    }
    let dir = match LogDir::with_sizes(Arc::new(disk.clone()), SMALL) {
        Ok(dir) => dir,
        Err(OpenError::OtherVersion { .. }) => return,
        Err(e) => panic!("{e}"),
    };
    let last = LastBeat {
        log: SAMPLE_ID,
        synced: Place::default(),
        crc: 0,
    };
    let (mut writer, found) = match recover::recover(dir, Some(last), Arc::new(Silent)) {
        Ok(r) => r,
        Err(e) => panic!("{e}"),
    };
    assert!(found.volumes.iter().all(|f| f.log != PAST_ID));
    let log = LocalLog {
        core: writer.core.clone(),
        thread: Default::default(),
    };
    let mut bytes = 0;
    read_all(&log, &found, &mut |volume, epoch, seq, record| {
        bytes += record.len();
        if genuine {
            assert!(
                record == sample_record(volume[0], epoch, seq),
                "nobody wrote this"
            );
        }
    });
    if !genuine {
        assert!(bytes <= input_size, "more records than there is input");
    }
    // The log can be used afterwards.
    let _ = log.append([9; 16], 1, 1, 0, b"new", b"");
    assert_eq!(log.want([9; 16], 1, 1), None);
    while writer.step() {}
    assert!(log.synced() > Place::default());
}

/// Makes the head of a frame at `at` valid where that takes a secret or a
/// checksum. Lengths, numbers and all the rest stay as they are.
fn repair(file: &mut [u8], at: Place) {
    if file[0] & 1 == 0 {
        return;
    }
    let id = [SAMPLE_ID, PAST_ID][usize::from(file[0] & 6 == 6)];
    file[..8].copy_from_slice(b"CLOGFRM\0");
    file[8..16].copy_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0]);
    file[16..32].copy_from_slice(&id);
    file[32..40].copy_from_slice(&at.segno.to_le_bytes());
    file[40..44].copy_from_slice(&at.pos.to_le_bytes());
    let len = (frame::u32_at(file, 44) as usize % SMALL.frame).clamp(HEAD, file.len());
    file[44..48].copy_from_slice(&(len as u32).to_le_bytes());
    if at.pos > 0 {
        file[48..56].copy_from_slice(&at.segno.to_le_bytes());
        file[56..60].copy_from_slice(&at.pos.to_le_bytes());
    }
    let end = frame::padded(len).min(file.len());
    file[len..end].fill(0);
    let crc = frame::crc32c(&file[..len]);
    file[12..16].copy_from_slice(&crc.to_le_bytes());
}
