//! Memory for large requests and large replies, of all connections together.
//! A thread asks for it before it uses it, and waits if there is none: in
//! turns by client address, of which each has a share. So a client that
//! behaves is served, whatever the others do.
//!
//! Who holds memory for its client may lose its connection, but only if
//! somebody waits for that memory and the client neither sends nor reads.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use super::conn::LogRate;
use super::lock_recover;
use super::outbox::Outbox;

/// Of all clients, for requests, and as much again for replies.
pub(super) const TOTAL: usize = 256 << 20;
/// Of one address. More than the largest request.
pub(super) const PER_CLIENT: usize = 32 << 20;
/// A client whose turn it is must send or take [`STEP`] bytes in this time,
/// if it is in somebody's way.
pub(super) const STALL: Duration = Duration::from_secs(5);
pub(super) const STEP: usize = 256 * 1024;
/// How often somebody who waits looks whether that still has a purpose, and
/// who is in the way.
const SLICE: Duration = Duration::from_secs(1);

/// What a client has to do before its memory comes back.
#[derive(Debug, Clone, Copy)]
pub(super) enum Side {
    /// Send the rest of a request.
    Receive,
    /// Take a reply.
    Send,
}

/// Connections closed because they were in the way.
#[derive(Default)]
pub(super) struct Stalled {
    pub(super) connections: u64,
    log: LogRate,
}

impl Stalled {
    /// Count one. The result is for [`log_stalled`], without the lock.
    pub(super) fn count(&mut self) -> Option<u64> {
        self.connections += 1;
        self.log.event(Instant::now())
    }
}

pub(super) fn log_stalled(client: IpAddr, since_last_line: Option<u64>) {
    if let Some(n) = since_last_line {
        let (client, n) = (client.to_string(), n.to_string());
        let fields = [("client", &*client), ("since_last_line", &*n)];
        crate::log::warn(
            "closed a connection that held memory and did nothing",
            &fields,
        );
    }
}

/// See the module. There is one for requests and one for replies, and who
/// needs both asks for the one of the request first. So whoever holds memory
/// waits for its client, for the store or for memory of the other kind, but
/// never in a circle.
pub(super) struct Budget {
    state: Mutex<State>,
    total: usize,
    per_client: usize,
    stall: Duration,
    start: Instant,
}

#[derive(Default)]
struct State {
    used: usize,
    /// Those that hold something, wait or are in `turn`.
    clients: HashMap<IpAddr, Client>,
    /// The addresses that wait and have room in their own share, in the order
    /// in which they get something. One whose last thread gave up may still
    /// be here, but never in front.
    turn: VecDeque<IpAddr>,
    holds: HashMap<u64, Arc<Hold>>,
    next: u64,
    /// When somebody last looked for clients that are in the way.
    looked: Option<Instant>,
    stalled: Stalled,
}

#[derive(Default)]
struct Client {
    used: usize,
    waiting: VecDeque<Arc<Waiter>>,
    in_turn: bool,
}

struct Waiter {
    number: u64,
    bytes: usize,
    hold: Arc<Hold>,
    granted: AtomicBool,
    thread: Thread,
}

/// Who has memory, or will have it.
struct Hold {
    ip: IpAddr,
    outbox: Arc<Outbox>,
    side: Side,
    /// When the client last moved, as [`Budget::now`]. 0: it is the server
    /// that has something to do.
    since: AtomicU64,
    /// See [`Permit::must_read`].
    must_read: AtomicBool,
}

/// Memory for one request or reply. Dropping it gives the memory back, also
/// when the thread panics.
pub(super) struct Permit {
    budget: Arc<Budget>,
    number: u64,
    bytes: usize,
    /// What the client moved since `since`.
    step: usize,
    hold: Arc<Hold>,
}

impl State {
    /// Give memory to those whose turn it is, as long as there is some. Who
    /// does not fit into what is left is next, and nobody smaller passes it.
    fn serve(&mut self, budget: &Budget) {
        while let Some(&ip) = self.turn.front() {
            let client = self.clients.get_mut(&ip).expect("it is in `turn`");
            let fits = |w: &&Arc<Waiter>| client.used + w.bytes <= budget.per_client;
            match client.waiting.front().filter(fits) {
                Some(next) if self.used + next.bytes > budget.total => return,
                Some(_) => {
                    let next = client.waiting.pop_front().expect("looked at");
                    self.used += next.bytes;
                    client.used += next.bytes;
                    next.hold.since.store(budget.now(), Ordering::Relaxed);
                    self.holds.insert(next.number, Arc::clone(&next.hold));
                    next.granted.store(true, Ordering::Release);
                    next.thread.unpark();
                    self.turn.pop_front();
                    client.in_turn = !client.waiting.is_empty();
                    if client.in_turn {
                        self.turn.push_back(ip);
                    }
                }
                // It waits for memory of its own, or for nothing any more.
                None => {
                    self.turn.pop_front();
                    client.in_turn = false;
                    self.forget_idle(ip);
                }
            }
        }
    }

    fn give_back(&mut self, ip: IpAddr, bytes: usize, budget: &Budget) {
        let client = self.clients.get_mut(&ip).expect("it holds memory");
        self.used -= bytes;
        client.used -= bytes;
        if !client.in_turn && !client.waiting.is_empty() {
            client.in_turn = true;
            self.turn.push_back(ip);
        }
        self.forget_idle(ip);
        self.serve(budget);
    }

    fn forget_idle(&mut self, ip: IpAddr) {
        let idle = |c: &Client| c.used == 0 && c.waiting.is_empty() && !c.in_turn;
        if self.clients.get(&ip).is_some_and(idle) {
            self.clients.remove(&ip);
        }
    }
}

impl Default for Budget {
    fn default() -> Self {
        Self::new(TOTAL, PER_CLIENT, STALL)
    }
}

impl Budget {
    pub(super) fn new(total: usize, per_client: usize, stall: Duration) -> Self {
        Budget {
            state: Mutex::default(),
            total,
            per_client: per_client.min(total),
            stall,
            start: Instant::now(),
        }
    }

    /// Never 0.
    fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64 + 1
    }

    /// Wait for `bytes` bytes, or for the whole share of the address if that
    /// is less, so that each request can be served alone. They are for the
    /// connection of `outbox`, and it is the turn of its client. None: `gone`
    /// said so.
    pub(super) fn acquire(
        self: &Arc<Self>,
        ip: IpAddr,
        bytes: usize,
        outbox: &Arc<Outbox>,
        side: Side,
        gone: impl Fn() -> bool,
    ) -> Option<Permit> {
        let ip = ip.to_canonical();
        let bytes = bytes.min(self.per_client);
        let hold = Arc::new(Hold {
            ip,
            outbox: Arc::clone(outbox),
            side,
            since: AtomicU64::new(0),
            must_read: AtomicBool::new(false),
        });
        let mut state = lock_recover(&self.state);
        let number = state.next;
        state.next += 1;
        let me = Arc::new(Waiter {
            number,
            bytes,
            hold: Arc::clone(&hold),
            granted: AtomicBool::new(false),
            thread: thread::current(),
        });
        let client = state.clients.entry(ip).or_default();
        client.waiting.push_back(Arc::clone(&me));
        if !std::mem::replace(&mut client.in_turn, true) {
            state.turn.push_back(ip);
        }
        state.serve(self);
        drop(state);

        let mut waited = false;
        while !me.granted.load(Ordering::Acquire) {
            if gone() {
                self.give_up(&me);
                return None;
            }
            if waited {
                self.close_slow();
            }
            thread::park_timeout(SLICE);
            waited = true;
        }
        Some(Permit {
            budget: Arc::clone(self),
            number,
            bytes,
            step: 0,
            hold,
        })
    }

    fn give_up(&self, me: &Arc<Waiter>) {
        let mut state = lock_recover(&self.state);
        let ip = me.hold.ip;
        if me.granted.load(Ordering::Acquire) {
            state.holds.remove(&me.number);
            state.give_back(ip, me.bytes, self);
            return;
        }
        let client = state.clients.get_mut(&ip).expect("it waits");
        client.waiting.retain(|w| !Arc::ptr_eq(w, me));
        state.forget_idle(ip);
        // It may have been the next one.
        state.serve(self);
    }

    /// Close the connections that hold memory somebody waits for, and whose
    /// clients do nothing. One address over its own share costs no other one
    /// a connection.
    fn close_slow(&self) {
        let mut state = lock_recover(&self.state);
        let at = Instant::now();
        if state.looked.is_some_and(|t| at.duration_since(t) < SLICE) {
            return;
        }
        state.looked = Some(at);
        let old = self.now().saturating_sub(self.stall.as_millis() as u64);
        let everybody = !state.turn.is_empty();
        let waits = |ip| {
            let client: Option<&Client> = state.clients.get(ip);
            client.is_some_and(|c| !c.waiting.is_empty())
        };
        let slow: Vec<(Arc<Hold>, u64)> = state
            .holds
            .values()
            .filter(|h| everybody || waits(&h.ip))
            .map(|h| (Arc::clone(h), h.since.load(Ordering::Relaxed)))
            .filter(|(_, since)| *since != 0 && *since <= old)
            .collect();
        drop(state);
        for (hold, since) in slow {
            // The stream stays open until it was looked at.
            let Some(stream) = hold.outbox.stream() else {
                continue;
            };
            // Else the server is late, not the client.
            let clients_turn = match hold.must_read.load(Ordering::Acquire) {
                true => hold.outbox.is_stuck(self.stall),
                false => !ready(&stream, hold.side),
            };
            if clients_turn && hold.since.load(Ordering::Relaxed) == since {
                hold.outbox.close();
                let line = lock_recover(&self.state).stalled.count();
                log_stalled(hold.ip, line);
            }
        }
    }

    /// Bytes given out.
    pub(super) fn used(&self) -> usize {
        lock_recover(&self.state).used
    }

    /// Connections closed because they were in the way.
    pub(super) fn stalled(&self) -> u64 {
        lock_recover(&self.state).stalled.connections
    }
}

/// Can the server go on with `stream`, or is it broken? Does not wait.
pub(super) fn ready(stream: &TcpStream, side: Side) -> bool {
    let mut p = libc::pollfd {
        fd: stream.as_raw_fd(),
        events: match side {
            Side::Receive => libc::POLLIN,
            Side::Send => libc::POLLOUT,
        },
        revents: 0,
    };
    // SAFETY: one valid pollfd, and a time-out of zero.
    unsafe { libc::poll(&mut p, 1, 0) != 0 }
}

impl Permit {
    /// From now on the client has to do something.
    pub(super) fn clients_turn(&mut self) {
        self.step = 0;
        let now = self.budget.now();
        self.hold.since.store(now, Ordering::Relaxed);
    }

    /// From now on the server has to do something, however long it takes.
    pub(super) fn servers_turn(&self) {
        self.hold.since.store(0, Ordering::Relaxed);
    }

    /// The request is here, but begins only once the client has read replies
    /// that came before. Until [`Self::servers_turn`].
    pub(super) fn must_read(&mut self) {
        self.clients_turn();
        self.hold.must_read.store(true, Ordering::Release);
    }

    /// The client sent or took `n` bytes.
    pub(super) fn moved(&mut self, n: usize) {
        self.step += n;
        if self.step >= STEP {
            self.clients_turn();
        }
    }

    /// Give back what is more than `bytes`.
    pub(super) fn keep(&mut self, bytes: usize) {
        let more = self.bytes.saturating_sub(bytes);
        if more > 0 {
            self.bytes -= more;
            let mut state = lock_recover(&self.budget.state);
            state.give_back(self.hold.ip, more, &self.budget);
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = lock_recover(&self.budget.state);
        state.holds.remove(&self.number);
        state.give_back(self.hold.ip, self.bytes, &self.budget);
    }
}

#[cfg(test)]
mod tests {
    use super::super::outbox::pair;
    use super::*;
    use std::io::Write;
    use std::sync::mpsc;

    const MS: Duration = Duration::from_millis(1);
    /// Nothing takes this long unless it hangs.
    const LIMIT: Duration = Duration::from_secs(60);

    fn budget(total: usize, per_client: usize) -> Arc<Budget> {
        Arc::new(Budget::new(total, per_client, MS * 50))
    }

    fn ip(n: u32) -> IpAddr {
        IpAddr::V4(n.into())
    }

    /// Take what is there at once.
    fn take(b: &Arc<Budget>, n: u32, bytes: usize, of: &Arc<Outbox>) -> Permit {
        b.acquire(ip(n), bytes, of, Side::Receive, || panic!("it waits"))
            .unwrap()
    }

    fn until(what: &str, done: impl Fn() -> bool) {
        let begin = Instant::now();
        while !done() {
            assert!(begin.elapsed() < LIMIT, "{what}");
            thread::sleep(MS);
        }
    }

    fn waiting(b: &Budget) -> usize {
        let state = lock_recover(&b.state);
        state.clients.values().map(|c| c.waiting.len()).sum()
    }

    /// A thread that waits for memory, says when it has it, and holds it until
    /// its sender is dropped.
    struct Waits {
        name: &'static str,
        go: Option<mpsc::Sender<()>>,
        thread: Option<thread::JoinHandle<()>>,
    }

    impl Drop for Waits {
        fn drop(&mut self) {
            self.go.take();
            let done = self.thread.take().unwrap().join();
            assert!(done.is_ok() || thread::panicking(), "{}", self.name);
        }
    }

    /// Returns once it waits, or has the memory.
    fn wait(
        b: &Arc<Budget>,
        name: &'static str,
        n: u32,
        bytes: usize,
        got: &mpsc::Sender<&'static str>,
    ) -> Waits {
        let (go, stop) = mpsc::channel::<()>();
        let before = lock_recover(&b.state).next;
        let (to, got) = (Arc::clone(b), got.clone());
        let thread = thread::spawn(move || {
            let (_client, of) = pair();
            let permit = to.acquire(ip(n), bytes, &of, Side::Receive, || false);
            permit.as_ref().unwrap().servers_turn();
            got.send(name).unwrap();
            let _ = stop.recv();
        });
        until(name, || lock_recover(&b.state).next > before);
        Waits {
            name,
            go: Some(go),
            thread: Some(thread),
        }
    }

    fn is_empty(b: &Budget) -> bool {
        let s = lock_recover(&b.state);
        s.used == 0 && s.clients.is_empty() && s.turn.is_empty() && s.holds.is_empty()
    }

    #[test]
    fn an_address_has_a_share() {
        let b = budget(100, 40);
        let (_client, of) = pair();
        let (got, names) = mpsc::channel();
        let held = [take(&b, 1, 20, &of), take(&b, 1, 20, &of)];
        let more = wait(&b, "more", 1, 10, &got);
        assert_eq!(waiting(&b), 1);
        // Others are served at once. A larger request gets the whole share.
        let other = take(&b, 2, 1000, &of);
        assert_eq!(b.used(), 80);
        // The same address, written in another way.
        let mapped = match ip(2) {
            IpAddr::V4(a) => a.to_ipv6_mapped().into(),
            a => a,
        };
        assert!(b.acquire(mapped, 1, &of, Side::Receive, || true).is_none());
        assert!(names.try_recv().is_err());
        drop(held);
        assert_eq!(names.recv_timeout(LIMIT), Ok("more"));
        assert_eq!(b.used(), 50);
        drop((more, other));
        assert!(is_empty(&b));
    }

    #[test]
    fn nobody_passes_the_next_one() {
        let b = budget(100, 100);
        let (_client, of) = pair();
        let (got, names) = mpsc::channel();
        let held = take(&b, 1, 60, &of);
        let large = wait(&b, "large", 2, 60, &got);
        // There is room for this one.
        let small = wait(&b, "small", 3, 10, &got);
        assert_eq!((waiting(&b), b.used()), (2, 60));
        drop(held);
        let mut both = [(); 2].map(|()| names.recv_timeout(LIMIT).unwrap());
        both.sort();
        assert_eq!((both, b.used()), (["large", "small"], 70));
        drop((large, small));
        assert!(is_empty(&b));
    }

    /// One whose own share is full does not stop others, although it came
    /// first and the rest is short too.
    #[test]
    fn a_full_share_stops_nobody_else() {
        let b = budget(100, 60);
        let (_client, of) = pair();
        let (got, names) = mpsc::channel();
        let (mine, held) = (take(&b, 1, 50, &of), take(&b, 2, 30, &of));
        let over = wait(&b, "over", 1, 50, &got);
        let other = wait(&b, "other", 3, 20, &got);
        assert_eq!(names.recv_timeout(LIMIT), Ok("other"));
        assert_eq!((waiting(&b), b.used()), (1, 100));
        drop(mine);
        assert_eq!(names.recv_timeout(LIMIT), Ok("over"));
        drop((held, over, other));
        assert!(is_empty(&b));
    }

    #[test]
    fn addresses_take_turns() {
        let b = budget(10, 10);
        let (_client, of) = pair();
        let (got, names) = mpsc::channel();
        let held = take(&b, 9, 10, &of);
        let all = ["a1", "a2", "a3", "b1", "b2", "c1"];
        let mut waits: HashMap<&str, Waits> = all
            .iter()
            .map(|name| (*name, wait(&b, name, name.as_bytes()[0] as u32, 10, &got)))
            .collect();
        assert_eq!(waiting(&b), 6);
        drop(held);
        let order: Vec<&str> = (0..6)
            .map(|_| {
                let name = names.recv_timeout(LIMIT).unwrap();
                assert!(names.try_recv().is_err(), "two at once");
                waits.remove(name);
                name
            })
            .collect();
        assert_eq!(order, ["a1", "b1", "c1", "a2", "b2", "a3"]);
        assert!(is_empty(&b));
    }

    #[test]
    fn who_gives_up_leaves_nothing() {
        let b = budget(100, 100);
        let (_client, of) = pair();
        let (got, names) = mpsc::channel();
        // It gets the memory just when it gives up.
        let held = Mutex::new(Some(take(&b, 1, 100, &of)));
        let gone = || held.lock().unwrap().take().is_some();
        assert!(b.acquire(ip(2), 50, &of, Side::Send, gone).is_none());
        assert!(is_empty(&b));

        // It was the next one, and a smaller one behind it now fits.
        let held = take(&b, 1, 60, &of);
        let small = Mutex::new(None);
        let gone = || {
            *small.lock().unwrap() = Some(wait(&b, "small", 3, 10, &got));
            assert_eq!(waiting(&b), 2);
            true
        };
        assert!(b.acquire(ip(2), 60, &of, Side::Send, gone).is_none());
        assert_eq!(names.recv_timeout(LIMIT), Ok("small"));
        drop((held, small));
        assert!(is_empty(&b));
    }

    #[test]
    fn memory_comes_back() {
        let b = budget(100, 100);
        let (_client, of) = pair();
        let mut kept = take(&b, 1, 80, &of);
        kept.keep(200);
        assert_eq!(b.used(), 80);
        kept.keep(30);
        assert_eq!(b.used(), 30);
        let (to, conn) = (Arc::clone(&b), Arc::clone(&of));
        let thread = thread::spawn(move || {
            let _permit = take(&to, 2, 70, &conn);
            panic!("on purpose");
        });
        assert!(thread.join().is_err());
        assert_eq!(b.used(), 30);
        drop(kept);
        assert!(is_empty(&b));
    }

    /// Only a client that is in the way and has something to do loses its
    /// connection.
    #[test]
    fn a_stalled_client_makes_room() {
        let b = budget(100, 40);
        let (got, names) = mpsc::channel();
        let conns: Vec<_> = (0..5).map(|_| pair()).collect();
        let closed = || conns.iter().map(|c| c.1.is_closed()).collect::<Vec<_>>();
        let of = |i: usize| &conns[i].1;
        // Of the address 1: one that does nothing, one that has sent something
        // the server did not read, one whose request runs, and one that could
        // take more of its reply.
        let stalled = take(&b, 1, 10, of(0));
        let _late = take(&b, 1, 10, of(1));
        (&conns[1].0).write_all(b"more").unwrap();
        until("the data arrives", || {
            ready(&of(1).stream().unwrap(), Side::Receive)
        });
        let runs = take(&b, 1, 10, of(2));
        runs.servers_turn();
        let writable = b.acquire(ip(1), 10, of(3), Side::Send, || false);
        // This one does nothing too, but is in nobody's way.
        let apart = take(&b, 2, 10, of(4));
        thread::sleep(MS * 100);
        b.close_slow();
        assert_eq!(closed(), [false; 5]);

        let more = wait(&b, "more", 1, 10, &got);
        until("one is closed", || b.stalled() == 1);
        assert_eq!(closed(), [true, false, false, false, false]);
        // Its thread ends, and then its memory is there.
        assert!(names.try_recv().is_err());
        drop(stalled);
        assert_eq!(names.recv_timeout(LIMIT), Ok("more"));

        // All memory is short: now it is in the way.
        let large = take(&b, 3, 40, of(2));
        large.servers_turn();
        let other = wait(&b, "other", 4, 20, &got);
        until("the other one is closed", || b.stalled() == 2);
        assert_eq!(closed(), [true, false, false, false, true]);
        drop((apart, large, other, writable, runs, more));
    }

    /// A large request is here, and waits for room for its reply. Its client
    /// has to read, whether it sends more or not.
    #[test]
    fn who_must_read_before_its_request_runs() {
        const LEN: usize = 1 << 20;
        let b = budget(100, 40);
        let (got, names) = mpsc::channel();
        let all = Arc::default();
        let [stuck, waits] = [(); 2].map(|()| pair());
        let [mut first, mut second] = [&stuck, &waits].map(|c| take(&b, 1, 20, &c.1));
        // More than the buffers of a connection take.
        for _ in 0..16 {
            let place = stuck.1.place(&all, LEN).unwrap();
            let _ = stuck.1.offer(vec![1; LEN].into(), place);
        }
        // The other one waits for the commit of an earlier request.
        let _place = waits.1.place(&all, LEN).unwrap();
        for (client, of) in [&stuck, &waits] {
            (&*client).write_all(b"more").unwrap();
            until("the data arrives", || {
                ready(&of.stream().unwrap(), Side::Receive)
            });
        }
        first.must_read();
        second.must_read();
        let more = wait(&b, "more", 1, 10, &got);
        until("one is closed", || {
            // The system may still take some of it.
            let _ = stuck.1.resume();
            b.stalled() == 1
        });
        assert!(stuck.1.is_closed());
        drop(first);
        // Who waited for it has looked at both.
        assert_eq!(names.recv_timeout(LIMIT), Ok("more"));
        assert!(!waits.1.is_closed() && b.stalled() == 1);
        drop((more, second));
        assert!(is_empty(&b));
    }

    /// Who moves enough keeps its connection.
    #[test]
    fn a_client_that_moves_stays() {
        let b = budget(100, 100);
        let (_client, of) = pair();
        let mut held = take(&b, 1, 100, &of);
        let since = |p: &Permit| p.hold.since.load(Ordering::Relaxed);
        let begin = since(&held);
        thread::sleep(MS * 5);
        held.moved(STEP - 1);
        assert_eq!(since(&held), begin);
        held.moved(1);
        assert!(since(&held) > begin);
        held.servers_turn();
        assert_eq!(since(&held), 0);
        held.clients_turn();
        assert!(since(&held) > begin && held.step == 0);
    }

    #[test]
    fn many_threads() {
        const TOTAL: usize = 1000;
        let b = budget(TOTAL, 300);
        let conns: Vec<_> = (0..8).map(|_| pair()).collect();
        let (used, most) = (Mutex::new([0usize; 9]), Mutex::new(0));
        thread::scope(|s| {
            for t in 0..200usize {
                let (b, used, most, conns) = (&b, &used, &most, &conns);
                s.spawn(move || {
                    let mut random = t as u64 + 1;
                    for _ in 0..50 {
                        random = random.wrapping_mul(6_364_136_223_846_793_005) + 1;
                        let bytes = (random >> 33) as usize % 300 + 1;
                        let who = t % 8;
                        let gives_up = (random >> 50) % 7 == 0;
                        let of = &conns[who].1;
                        let permit = b.acquire(ip(who as u32), bytes, of, Side::Send, || gives_up);
                        let Some(permit) = permit else { continue };
                        permit.servers_turn();
                        {
                            let mut used = used.lock().unwrap();
                            used[who] += bytes;
                            used[8] += bytes;
                            assert!(used[who] <= 300 && used[8] <= TOTAL);
                            let mut most = most.lock().unwrap();
                            *most = used[8].max(*most);
                        }
                        thread::yield_now();
                        let mut used = used.lock().unwrap();
                        used[who] -= bytes;
                        used[8] -= bytes;
                        drop(used);
                        drop(permit);
                    }
                });
            }
        });
        assert!(*most.lock().unwrap() > TOTAL / 2);
        assert!(is_empty(&b) && b.stalled() == 0);
    }
}
