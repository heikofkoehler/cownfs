//! What a connection still has to send. A reply that waits for a commit is
//! sent by another thread than the one that reads the requests, and a client
//! that does not read must stop neither.
//!
//! The socket is not blocking: who may wait, waits in `poll`.
//!
//! Lock order: [`Out`], then [`Room`], which is a leaf.

use std::collections::VecDeque;
use std::io::{self, ErrorKind, Write};
use std::net::{Shutdown, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use super::lock_recover;

/// How many replies of one connection may wait, and their bytes. The last one
/// may go over the bytes. A client that uses the same connection for more
/// requests at a time has to wait for one of them.
pub(super) const MAX_WAITING: usize = 64;
const MAX_WAITING_BYTES: usize = 4 << 20;

/// The same for all connections together. Above it, requests wait on the
/// thread of their connection.
const MAX_ALL: usize = 65_536;
const MAX_ALL_BYTES: usize = 64 << 20;

/// How often somebody who waits looks whether that still has a purpose.
const SLICE: Duration = Duration::from_secs(1);

/// Counts replies that wait, those of one connection or of all. One that is
/// decided, but that the client has not taken yet, still counts.
#[derive(Default)]
pub(super) struct Room {
    taken: Mutex<Taken>,
    less: Condvar,
}

#[derive(Default)]
struct Taken {
    replies: usize,
    bytes: usize,
    /// The connection is closed: nobody need wait for room.
    closed: bool,
}

impl Room {
    pub(super) fn replies(&self) -> usize {
        lock_recover(&self.taken).replies
    }

    fn take(&self, bytes: usize) {
        let mut t = lock_recover(&self.taken);
        t.replies += 1;
        t.bytes += bytes;
    }

    fn take_below(&self, max: usize, max_bytes: usize, bytes: usize) -> bool {
        let mut t = lock_recover(&self.taken);
        let fits = t.replies < max && t.bytes + bytes <= max_bytes;
        if fits {
            t.replies += 1;
            t.bytes += bytes;
        }
        fits
    }

    fn give_back(&self, bytes: usize) {
        let mut t = lock_recover(&self.taken);
        t.replies -= 1;
        t.bytes -= bytes;
        drop(t);
        self.less.notify_all();
    }

    /// Wait until fewer than `max` replies and `max_bytes` are left. False:
    /// the connection is closed, `gone` said so, or it took until `end`.
    fn wait(
        &self,
        max: usize,
        max_bytes: usize,
        end: Option<Instant>,
        gone: impl Fn() -> bool,
    ) -> bool {
        let mut t = lock_recover(&self.taken);
        loop {
            if t.closed {
                return false;
            }
            if t.replies < max && t.bytes < max_bytes {
                return true;
            }
            let left = end.map_or(SLICE, |e| e.saturating_duration_since(Instant::now()));
            if left.is_zero() {
                return false;
            }
            let (guard, timeout) = self
                .less
                .wait_timeout(t, left.min(SLICE))
                .unwrap_or_else(|e| e.into_inner());
            t = guard;
            if timeout.timed_out() {
                drop(t);
                if gone() {
                    return false;
                }
                t = lock_recover(&self.taken);
            }
        }
    }
}

/// The place of a reply that waits, until it is sent or given up.
pub(super) struct Place {
    connection: Arc<Room>,
    all: Arc<Room>,
    bytes: usize,
}

impl Drop for Place {
    fn drop(&mut self) {
        self.connection.give_back(self.bytes);
        self.all.give_back(self.bytes);
    }
}

/// The sending side of a connection.
pub(super) struct Outbox {
    out: Mutex<Out>,
    /// Somebody has stopped writing.
    idle: Condvar,
    room: Arc<Room>,
    /// A number that spreads the connections over the settler's threads.
    pub(super) number: usize,
}

struct Out {
    /// None once the connection is closed. It does not keep the descriptor
    /// open then, however long a reply still waits.
    stream: Option<Arc<TcpStream>>,
    /// Whole replies with their record marks, in the order they are sent.
    queue: VecDeque<Frame>,
    /// How much of the first one is sent.
    sent: usize,
    /// Somebody writes: always what is first in the queue, until that is
    /// empty or the client takes no more. Nobody else may write then.
    writing: bool,
}

struct Frame {
    bytes: Arc<[u8]>,
    _place: Option<Place>,
}

impl Outbox {
    /// `stream` must not be blocking.
    pub(super) fn new(stream: Arc<TcpStream>) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        Outbox {
            out: Mutex::new(Out {
                stream: Some(stream),
                queue: VecDeque::new(),
                sent: 0,
                writing: false,
            }),
            idle: Condvar::new(),
            room: Arc::default(),
            number: NEXT.fetch_add(1, Relaxed),
        }
    }

    /// A place for a reply of `bytes` bytes, unless all connections together
    /// have too many. The limit of this connection is for
    /// [`Self::wait_for_room`].
    pub(super) fn place(&self, all: &Arc<Room>, bytes: usize) -> Option<Place> {
        if !all.take_below(MAX_ALL, MAX_ALL_BYTES, bytes) {
            return None;
        }
        self.room.take(bytes);
        Some(Place {
            connection: Arc::clone(&self.room),
            all: Arc::clone(all),
            bytes,
        })
    }

    /// Wait until one more reply may wait. False: no request need run any
    /// more, because the connection is closed or `gone` says so.
    pub(super) fn wait_for_room(&self, gone: impl Fn() -> bool) -> bool {
        self.room.wait(MAX_WAITING, MAX_WAITING_BYTES, None, gone)
    }

    /// Wait until all replies that waited are sent, but at most `limit`.
    pub(super) fn wait_empty(&self, limit: Duration, gone: impl Fn() -> bool) {
        let end = Instant::now().checked_add(limit);
        self.room.wait(1, usize::MAX, end, gone);
    }

    /// Does a reply wait?
    pub(super) fn waiting(&self) -> bool {
        self.room.replies() > 0
    }

    pub(super) fn is_closed(&self) -> bool {
        lock_recover(&self.out).stream.is_none()
    }

    pub(super) fn stream(&self) -> Option<Arc<TcpStream>> {
        lock_recover(&self.out).stream.clone()
    }

    /// Send a reply, and wait until the client has taken it. For the thread
    /// of the connection: so a client that reads nothing gets nothing done.
    pub(super) fn send(&self, bytes: Arc<[u8]>) -> io::Result<()> {
        let mut out = lock_recover(&self.out);
        if !bytes.is_empty() {
            out.queue.push_back(Frame {
                bytes,
                _place: None,
            });
        }
        loop {
            let Some(stream) = out.stream.clone() else {
                return Err(ErrorKind::BrokenPipe.into());
            };
            if out.queue.is_empty() {
                return Ok(());
            }
            if out.writing {
                out = self.idle.wait(out).unwrap_or_else(|e| e.into_inner());
                continue;
            }
            out.writing = true;
            drop(out);
            if self.write()? {
                wait_writable(&stream)?;
            }
            out = lock_recover(&self.out);
        }
    }

    /// Send a reply without waiting for the client. True: something is left,
    /// and the caller has to see to it that [`Self::resume`] is called once
    /// the client takes more.
    #[must_use]
    pub(super) fn offer(&self, bytes: Arc<[u8]>, place: Place) -> bool {
        let mut out = lock_recover(&self.out);
        if out.stream.is_none() {
            return false;
        }
        out.queue.push_back(Frame {
            bytes,
            _place: Some(place),
        });
        drop(out);
        self.resume()
    }

    /// Go on sending, as [`Self::offer`]. Whoever writes already sends all
    /// that is in the queue.
    pub(super) fn resume(&self) -> bool {
        let mut out = lock_recover(&self.out);
        if out.stream.is_none() || out.queue.is_empty() || out.writing {
            return false;
        }
        out.writing = true;
        drop(out);
        self.write().unwrap_or(false)
    }

    /// Write the queue, for the one who has set `writing`, and take that back.
    /// True: the client takes no more for now. An error closes the
    /// connection.
    fn write(&self) -> io::Result<bool> {
        let mut out = lock_recover(&self.out);
        let result = loop {
            let (Some(stream), Some(first)) = (out.stream.clone(), out.queue.front()) else {
                break Ok(false);
            };
            let (bytes, sent) = (Arc::clone(&first.bytes), out.sent);
            drop(out);
            let n = (&*stream).write(&bytes[sent..]);
            out = lock_recover(&self.out);
            match n {
                // Closed meanwhile.
                _ if out.stream.is_none() => break Ok(false),
                Ok(0) => break Err(ErrorKind::WriteZero.into()),
                Ok(n) => out.sent += n,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => break Ok(true),
                Err(e) => break Err(e),
            }
            if out.sent == bytes.len() {
                out.queue.pop_front();
                out.sent = 0;
            }
        };
        out.writing = false;
        drop(out);
        self.idle.notify_all();
        if result.is_err() {
            self.close();
        }
        result
    }

    /// Close the connection. What is not sent yet is dropped.
    pub(super) fn close(&self) {
        let mut out = lock_recover(&self.out);
        let stream = out.stream.take();
        out.queue.clear();
        out.sent = 0;
        drop(out);
        if let Some(s) = stream {
            // Wakes the thread that reads from it.
            let _ = s.shutdown(Shutdown::Both);
        }
        lock_recover(&self.room.taken).closed = true;
        self.room.less.notify_all();
        self.idle.notify_all();
    }
}

/// Wait until `stream` takes data again, or is closed. May return early.
fn wait_writable(stream: &TcpStream) -> io::Result<()> {
    let mut p = libc::pollfd {
        fd: stream.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: one valid pollfd.
    if unsafe { libc::poll(&mut p, 1, SLICE.as_millis() as libc::c_int) } < 0 {
        let e = io::Error::last_os_error();
        if e.kind() != ErrorKind::Interrupted {
            return Err(e);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;

    fn pair() -> (TcpStream, Arc<Outbox>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let limit = Some(Duration::from_secs(20));
        client.set_read_timeout(limit).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        (client, Arc::new(Outbox::new(Arc::new(stream))))
    }

    fn frame(n: u8, len: usize) -> Arc<[u8]> {
        vec![n; len].into()
    }

    /// Many threads send while the client reads slowly or not at all: every
    /// reply arrives whole, and only those that may wait do.
    #[test]
    fn replies_are_never_mixed() {
        const LEN: usize = 300_000;
        let (mut client, outbox) = pair();
        let all = Arc::new(Room::default());
        let begin = Instant::now();
        let mut left = false;
        for n in 0..40 {
            let place = outbox.place(&all, LEN).unwrap();
            left |= outbox.offer(frame(n, LEN), place);
        }
        assert!(left, "the client took 12 MB without reading");
        assert!(begin.elapsed() < Duration::from_secs(5), "it waited");
        assert!(all.replies() > 0 && outbox.waiting());
        let sender = {
            let outbox = Arc::clone(&outbox);
            std::thread::spawn(move || (40..60).try_for_each(|n| outbox.send(frame(n, LEN))))
        };
        let offers = {
            let (outbox, all) = (Arc::clone(&outbox), Arc::clone(&all));
            std::thread::spawn(move || {
                for n in 60..80 {
                    let place = outbox.place(&all, LEN).unwrap();
                    let mut left = outbox.offer(frame(n, LEN), place);
                    while left {
                        std::thread::yield_now();
                        left = outbox.resume();
                    }
                }
            })
        };
        let mut seen = Vec::new();
        for _ in 0..80 {
            let mut got = vec![0; LEN];
            client.read_exact(&mut got).unwrap();
            assert!(got.iter().all(|b| *b == got[0]), "mixed");
            seen.push(got[0]);
        }
        sender.join().unwrap().unwrap();
        offers.join().unwrap();
        // Each thread's replies are in order.
        for part in [0..40, 40..60, 60..80] {
            let of: Vec<u8> = seen.iter().copied().filter(|n| part.contains(n)).collect();
            assert!(of.iter().copied().eq(part));
        }
        outbox.wait_empty(Duration::from_secs(20), || false);
        assert!(!outbox.waiting() && all.replies() == 0);
    }

    #[test]
    fn a_closed_connection_gives_its_places_back() {
        let (mut client, outbox) = pair();
        let all = Arc::new(Room::default());
        let held = outbox.place(&all, 10).unwrap();
        let place = || outbox.place(&all, 1 << 20).unwrap();
        // More than the buffers of a connection take.
        let mut left = false;
        (0..32).for_each(|_| left |= outbox.offer(frame(1, 1 << 20), place()));
        assert!(left);
        let blocked = {
            let outbox = Arc::clone(&outbox);
            std::thread::spawn(move || outbox.send(frame(2, 1)))
        };
        std::thread::sleep(Duration::from_millis(50));
        outbox.close();
        assert!(blocked.join().unwrap().is_err());
        assert!(outbox.is_closed() && !outbox.wait_for_room(|| false));
        assert_eq!(all.replies(), 1);
        drop(held);
        assert_eq!((all.replies(), outbox.waiting()), (0, false));
        assert!(!outbox.offer(frame(3, 1), outbox.place(&all, 1).unwrap()));
        assert_eq!(all.replies(), 0);
        // The client sees the end.
        let mut rest = Vec::new();
        let _ = client.read_to_end(&mut rest);
        assert!(rest.iter().all(|b| *b == 1));
    }

    #[test]
    fn room_for_one_more() {
        let (_client, outbox) = pair();
        let all = Arc::new(Room::default());
        let mut places: Vec<_> = (0..MAX_WAITING)
            .map(|_| outbox.place(&all, 1).unwrap())
            .collect();
        let gone = std::cell::Cell::new(0);
        let count = || gone.replace(gone.get() + 1) > 0;
        assert!(!outbox.wait_for_room(count));
        assert_eq!(gone.get(), 2);
        places.pop();
        assert!(outbox.wait_for_room(|| true));
        places.clear();
        let big = outbox.place(&all, MAX_WAITING_BYTES).unwrap();
        assert!(!outbox.wait_for_room(|| true));
        drop(big);
        // All connections together.
        assert!(outbox.place(&all, MAX_ALL_BYTES + 1).is_none());
        let full = outbox.place(&all, MAX_ALL_BYTES).unwrap();
        assert!(outbox.place(&all, 1).is_none());
        drop(full);
        assert!(outbox.place(&all, 1).is_some());
        assert_eq!(all.replies(), 0);
    }
}
