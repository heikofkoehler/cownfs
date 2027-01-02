//! State mutation log tailing (v40-state-partitioning §4.3, step 4).
//!
//! The primary appends a [`StateLogRecord`] for every state mutation.
//! A standby connects to the primary's `--state-log-addr`, sends the
//! sequence number to resume from, and receives a stream of records
//! which it applies to its own [`StateManager`] via `apply_record`.
//!
//! Wire protocol (all integers big-endian):
//! - Standby -> Primary: `b"CWTL"`, `u8` [`STATE_VERSION`], `u64 from_seq`
//! - Primary -> Standby: `u8 status` (0 = too far behind, 1 = ok, 2 = another
//!   version), `b"CWTL"`, `u8` its version, 3 bytes 0
//! - Then, repeatedly: `u64 seq` + `u32 len` + `len` bytes (encoded record).
//!   The stream stays open; the primary sends new records as they appear.
//!
//! In version 1 the standby sent `from_seq` only, and 8 bytes of any value
//! followed the status. So each version sees that the other one is another.
//! That is no loss of the primary: the standby stops to follow and is not
//! promoted.

use crate::state::{StateLogRecord, StateManager, STATE_VERSION};
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const TAIL_MAGIC: &[u8; 4] = b"CWTL";

/// Run the tail server on `addr`. Each connection gets its own thread.
/// `state` is the primary's StateManager.
pub fn serve_tail(addr: &str, state: Arc<StateManager>) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    state.keep_log();
    let told = Arc::new(AtomicBool::new(false));
    for conn in listener.incoming() {
        match conn {
            Ok(stream) => {
                let (state, told) = (Arc::clone(&state), Arc::clone(&told));
                std::thread::spawn(move || {
                    if let Err(e) = handle_tail(stream, &state, &told) {
                        eprintln!("state-log tail error: {e}");
                    }
                });
            }
            Err(e) => eprintln!("state-log accept error: {e}"),
        }
    }
    Ok(())
}

/// `told`: that a standby of another version was here. It comes again and again.
fn handle_tail(
    mut stream: TcpStream,
    state: &Arc<StateManager>,
    told: &AtomicBool,
) -> std::io::Result<()> {
    let answer = |status: u8| {
        let mut out = [0u8; 9];
        out[0] = status;
        out[1..5].copy_from_slice(TAIL_MAGIC);
        out[5] = STATE_VERSION;
        out
    };
    // All that version 1 sends.
    let mut buf = [0u8; 8];
    stream.read_exact(&mut buf)?;
    let version = match buf.starts_with(TAIL_MAGIC) {
        true => buf[4],
        false => 1,
    };
    if version != STATE_VERSION {
        if !told.swap(true, Ordering::Relaxed) {
            eprintln!(
                "state-log: a standby reads state of version {version}, this build writes \
                 {STATE_VERSION}: it gets nothing"
            );
        }
        stream.write_all(&answer(2))?;
        // Version 1 takes this for a primary with nothing to say. It would
        // count an error, or 30 s without a record, as a step to its
        // promotion, and after an end it connects again at once.
        let end = Instant::now() + Duration::from_secs(20);
        stream.set_read_timeout(Some(Duration::from_secs(1)))?;
        while Instant::now() < end && !closed(&stream) {}
        return Ok(());
    }
    let mut rest = [0u8; 5];
    stream.read_exact(&mut rest)?;
    let mut from_seq = u64::from_be_bytes([
        buf[5], buf[6], buf[7], rest[0], rest[1], rest[2], rest[3], rest[4],
    ]);

    // Check if we're too far behind.
    let oldest = state.log_oldest_seq();
    if from_seq < oldest {
        stream.write_all(&answer(0))?;
        return Ok(());
    }
    if from_seq < 1 {
        from_seq = 1;
    }
    stream.write_all(&answer(1))?;

    // The standby sends nothing more: the peek below waits this long for new
    // records, and sees when the connection closes.
    let pause = Duration::from_millis(10);
    stream.set_read_timeout(Some(pause))?;

    // Stream records.
    let mut next = from_seq;
    loop {
        let (records, _) = state
            .log_since(next)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "log truncated"))?;
        for (seq, rec) in records {
            let encoded = rec.encode();
            stream.write_all(&seq.to_be_bytes())?;
            stream.write_all(&(encoded.len() as u32).to_be_bytes())?;
            stream.write_all(&encoded)?;
            next = seq + 1;
        }
        if closed(&stream) {
            return Ok(());
        }
    }
}

/// Whether the other side has closed the connection. Waits for the read
/// timeout of the stream to see it.
fn closed(stream: &TcpStream) -> bool {
    match stream.peek(&mut [0u8; 1]) {
        Ok(0) => true,
        Ok(_) => {
            std::thread::sleep(Duration::from_millis(10)); // unexpected data; ignore
            false
        }
        Err(e) => !matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
    }
}

/// Tail the primary's log forever, applying records to `state`.
/// `from_seq` is the sequence to resume from (1 = from the beginning).
/// Calls `on_primary_loss` when the connection breaks and reconnect fails.
/// Returns without that if the primary has another version of the records.
pub fn tail_forever(
    primary_addr: &str,
    state: Arc<StateManager>,
    mut from_seq: u64,
    on_primary_loss: impl Fn() + Send + 'static,
) {
    let mut consecutive_failures = 0u32;
    loop {
        match tail_once(primary_addr, &state, &mut from_seq) {
            Ok(Tailed::OtherVersion(version)) => {
                eprintln!(
                    "state-log tail: the primary writes state of version {version}, this build \
                     reads {STATE_VERSION}: no longer following it, and not promoting"
                );
                return;
            }
            Ok(Tailed::ToTheEnd) => {
                // Clean EOF (primary closed). Reconnect after a beat.
                consecutive_failures = 0;
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => {
                consecutive_failures += 1;
                eprintln!("state-log tail: {e} (failure {consecutive_failures})");
                if consecutive_failures >= 5 {
                    eprintln!("state-log tail: primary appears lost, promoting");
                    on_primary_loss();
                    return;
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
}

enum Tailed {
    ToTheEnd,
    /// The primary has this one.
    OtherVersion(u8),
}

/// One tail session: connect, stream until EOF or error.
/// Updates `from_seq` as records are applied.
fn tail_once(
    primary_addr: &str,
    state: &Arc<StateManager>,
    from_seq: &mut u64,
) -> std::io::Result<Tailed> {
    let mut stream = TcpStream::connect(primary_addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    // Make peek non-blocking for close detection.
    stream.set_nonblocking(false)?;
    let mut hello = TAIL_MAGIC.to_vec();
    hello.push(STATE_VERSION);
    hello.extend_from_slice(&from_seq.to_be_bytes());
    stream.write_all(&hello)?;
    let mut answer = [0u8; 9];
    stream.read_exact(&mut answer)?;
    let version = match answer[1..].starts_with(TAIL_MAGIC) {
        true => answer[5],
        false => 1,
    };
    if version != STATE_VERSION {
        return Ok(Tailed::OtherVersion(version));
    }
    if answer[0] != 1 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            "standby too far behind; resync required",
        ));
    }
    loop {
        let mut hdr = [0u8; 12];
        match stream.read_exact(&mut hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(Tailed::ToTheEnd),
            Err(e) => return Err(e),
        }
        let seq = u64::from_be_bytes(hdr[0..8].try_into().unwrap());
        let len = u32::from_be_bytes(hdr[8..12].try_into().unwrap()) as usize;
        if len > 10 * 1024 * 1024 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "record too large",
            ));
        }
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf)?;
        let (rec, _) = StateLogRecord::decode(&buf)
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad record"))?;
        state.apply_record(&rec);
        *from_seq = seq + 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slot::FileKey;
    use std::sync::mpsc;

    fn primary() -> (Arc<StateManager>, TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (Arc::new(StateManager::new()), listener, addr)
    }

    /// A standby of version 1 sends 8 bytes, reads a status that is not 0 and 8
    /// bytes more, and waits 30 s for a record. An end of the connection makes
    /// it connect again at once, and an error counts towards its promotion.
    #[test]
    fn a_standby_of_version_1_gets_nothing_and_waits() {
        let (state, listener, addr) = primary();
        let (cid, confirm) = state.setclientid([1; 8], b"c".to_vec(), 0).unwrap();
        state.keep_log();
        state.confirm(cid, confirm, 0).unwrap();
        let told = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                let (conn, _) = listener.accept().unwrap();
                handle_tail(conn, &state, &told).unwrap();
            });
            let mut standby = TcpStream::connect(&addr).unwrap();
            standby.write_all(&1u64.to_be_bytes()).unwrap();
            let mut answer = [0; 9];
            standby.read_exact(&mut answer).unwrap();
            assert_eq!(&answer, b"\x02CWTL\x02\0\0\0");
            let wait = Duration::from_secs(2);
            standby.set_read_timeout(Some(wait)).unwrap();
            let e = standby.read(&mut [0; 1]).unwrap_err();
            assert!(matches!(
                e.kind(),
                ErrorKind::WouldBlock | ErrorKind::TimedOut
            ));
            assert!(told.load(Ordering::Relaxed));
        });
    }

    /// The answers of a primary of version 1 (status, server ID, boot
    /// generation, then records) and of a later one.
    #[test]
    fn a_primary_of_another_version_is_not_lost() {
        for answer in [b"\x01\0\0\0\x07\0\0\0\x08", b"\x02CWTL\x03\0\0\0"] {
            let (state, listener, addr) = primary();
            let (done, ended) = mpsc::channel();
            let lost = Arc::new(AtomicBool::new(false));
            let (tailed, on_loss) = (Arc::clone(&state), Arc::clone(&lost));
            std::thread::spawn(move || {
                tail_forever(&addr, tailed, 1, move || {
                    on_loss.store(true, Ordering::Relaxed)
                });
                done.send(()).unwrap();
            });
            let (mut conn, _) = listener.accept().unwrap();
            conn.read_exact(&mut [0; 8]).unwrap();
            conn.write_all(answer).unwrap();
            // A record that only version 1 reads so.
            conn.write_all(b"\0\0\0\0\0\0\0\x01\0\0\0\x09\x02\0\0\0\0\0\0\0\x01")
                .unwrap();
            ended.recv_timeout(Duration::from_secs(10)).unwrap();
            assert!(!lost.load(Ordering::Relaxed), "promoted");
            // It does not come again.
            listener.set_nonblocking(true).unwrap();
            std::thread::sleep(Duration::from_millis(1500));
            assert!(listener.accept().is_err());
        }
    }

    /// The opens of two volumes, with what the owner did last.
    #[test]
    fn a_standby_has_the_opens_of_all_volumes() {
        let (state, listener, addr) = primary();
        state.keep_log();
        let (cid, confirm) = state.setclientid([1; 8], b"c".to_vec(), 0).unwrap();
        state.confirm(cid, confirm, 0).unwrap();
        let open = |n, volume| {
            let volume = [volume; 16];
            let f = FileKey { volume, ino: 5 };
            state.open(n, cid, b"o".to_vec(), f, 3, 0, false).unwrap()
        };
        let (a, b) = (open(1, 7), open(2, 8));
        let served = Arc::clone(&state);
        std::thread::spawn(move || {
            let (conn, _) = listener.accept().unwrap();
            let _ = handle_tail(conn, &served, &AtomicBool::new(false));
        });
        let standby = Arc::new(StateManager::new());
        let tailed = Arc::clone(&standby);
        std::thread::spawn(move || tail_forever(&addr, tailed, 1, || {}));
        let start = Instant::now();
        let down = state.open_downgrade(&a.stateid, 3, 1, 0).unwrap();
        while standby.find_open(&down).is_none() {
            assert!(start.elapsed() < Duration::from_secs(10));
            std::thread::sleep(Duration::from_millis(5));
        }
        for volume in [7, 8] {
            assert_eq!(standby.opens_of(&[volume; 16]).len(), 1);
        }
        let again = standby.open_downgrade(&a.stateid, 3, 1, 0);
        assert_eq!(again.unwrap(), down);
        standby.close(&b.stateid, 4).unwrap();
    }
}
