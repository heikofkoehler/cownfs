//! ONC RPC over TCP (RFC 5531): record marking, CALL/REPLY framing,
//! AUTH_SYS credential parsing. Only what NFSv4 needs.

use crate::perm::NOBODY;
use crate::xdr::{Reader, Writer, XdrError};

pub const RPC_VERSION: u32 = 2;
pub const NFS_PROGRAM: u32 = 100003;
pub const NFS_VERSION: u32 = 4;

pub const PROC_NULL: u32 = 0;
pub const PROC_COMPOUND: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcError {
    Xdr(XdrError),
    /// Unsupported RPC version.
    BadVersion,
    /// Not a CALL message.
    NotCall,
    /// Wrong program or version.
    BadProgram,
    /// Unsupported auth flavor (only AUTH_SYS and AUTH_NONE accepted).
    BadAuth,
    /// Record too large.
    RecordTooLarge,
}

impl From<XdrError> for RpcError {
    fn from(e: XdrError) -> Self {
        RpcError::Xdr(e)
    }
}

/// AUTH_SYS credential body (RFC 5531 §9.2).
#[derive(Debug, Clone)]
pub struct AuthSys {
    pub stamp: u32,
    pub machine: Vec<u8>,
    pub uid: u32,
    pub gid: u32,
    pub gids: Vec<u32>,
}

/// A decoded RPC CALL.
pub struct Call<'a> {
    pub xid: u32,
    pub proc: u32,
    pub auth: AuthSys,
    /// The credential as it was sent: its flavor, and its body without the
    /// stamp of AUTH_SYS. A client may choose that one anew when it sends a
    /// call again, and it says nothing about the caller.
    pub cred: (u32, &'a [u8]),
    /// Everything behind the credential.
    pub rest: &'a [u8],
    pub params: Reader<'a>,
}

impl<'a> Call<'a> {
    /// Decode an RPC CALL from one complete record's payload.
    pub fn decode(buf: &'a [u8]) -> Result<Self, RpcError> {
        let mut r = Reader::new(buf);
        let xid = r.u32()?;
        let msg_type = r.u32()?;
        if msg_type != 0 {
            return Err(RpcError::NotCall);
        }
        if r.u32()? != RPC_VERSION {
            return Err(RpcError::BadVersion);
        }
        if r.u32()? != NFS_PROGRAM || r.u32()? != NFS_VERSION {
            return Err(RpcError::BadProgram);
        }
        let proc = r.u32()?;
        let mut raw = r.clone();
        let auth = decode_cred(&mut r)?;
        let (flavor, body) = (raw.u32()?, raw.opaque()?);
        let cred = (flavor, &body[if flavor == 1 { 4 } else { 0 }..]);
        let rest = &buf[buf.len() - r.remaining()..];
        let _ = decode_opaque(&mut r)?; // reply verifier, ignore
        Ok(Call {
            xid,
            proc,
            auth,
            cred,
            rest,
            params: r,
        })
    }
}

/// The body of a credential or verifier, which RFC 5531 §8.2 limits. The
/// server keeps the credential of each call that runs.
fn auth_body<'a>(r: &mut Reader<'a>) -> Result<&'a [u8], RpcError> {
    let body = r.opaque()?;
    match body.len() {
        0..=400 => Ok(body),
        _ => Err(RpcError::BadAuth),
    }
}

fn decode_opaque(r: &mut Reader) -> Result<(), RpcError> {
    let _flavor = r.u32()?;
    auth_body(r)?;
    Ok(())
}

fn decode_cred(r: &mut Reader) -> Result<AuthSys, RpcError> {
    let flavor = r.u32()?;
    let body = auth_body(r)?;
    match flavor {
        0 => Ok(AuthSys {
            // AUTH_NONE: the caller is nobody, no groups.
            stamp: 0,
            machine: Vec::new(),
            uid: NOBODY,
            gid: NOBODY,
            gids: Vec::new(),
        }),
        1 => {
            let mut b = Reader::new(body);
            let stamp = b.u32()?;
            let machine = b.string()?.to_vec();
            let uid = b.u32()?;
            let gid = b.u32()?;
            let ngids = b.u32()? as usize;
            if ngids > 16 {
                return Err(RpcError::BadAuth);
            }
            let mut gids = Vec::with_capacity(ngids);
            for _ in 0..ngids {
                gids.push(b.u32()?);
            }
            b.end()?;
            Ok(AuthSys {
                stamp,
                machine,
                uid,
                gid,
                gids,
            })
        }
        _ => Err(RpcError::BadAuth),
    }
}

/// Encode a successful RPC REPLY carrying `results`.
pub fn encode_reply(xid: u32, results: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(xid);
    w.u32(1); // REPLY
    w.u32(0); // MSG_ACCEPTED
    w.u32(0); // AUTH_NONE verifier flavor
    w.u32(0); // verifier length
    w.u32(0); // SUCCESS
    w.raw(results);
    w.into_bytes()
}

/// Encode an RPC-level rejection (e.g. bad program/version).
pub fn encode_reject(xid: u32, accept_stat: u32) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(xid);
    w.u32(1); // REPLY
    w.u32(0); // MSG_ACCEPTED
    w.u32(0);
    w.u32(0);
    w.u32(accept_stat);
    w.into_bytes()
}

/// Largest record accepted, all its fragments together.
const MAX_RECORD: usize = 8 * 1024 * 1024;

/// So much is read at once, and kept of a record, without asking for memory.
pub const SMALL: usize = 16 * 1024;

/// Split a byte stream into TCP records (RFC 5531 §5): 4-byte header
/// with the high bit marking the last fragment.
#[derive(Default)]
pub struct RecordReader {
    /// What was read. Not looked at yet: from `at` on.
    buf: Vec<u8>,
    at: usize,
    /// The record so far, without its marks.
    record: Vec<u8>,
    /// How much of the fragment is missing, and whether it is the last one.
    /// None: a mark comes next.
    fragment: Option<(usize, bool)>,
}

impl RecordReader {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, data: &[u8]) {
        self.buf.drain(..self.at);
        self.at = 0;
        self.buf.extend_from_slice(data);
    }

    /// Take the next complete record, if available. A mark alone takes no
    /// memory, whatever it says.
    pub fn next_record(&mut self) -> Result<Option<Vec<u8>>, RpcError> {
        loop {
            let unread = &self.buf[self.at..];
            let Some((left, last)) = self.fragment else {
                let Some(mark) = unread.first_chunk::<4>() else {
                    return Ok(None);
                };
                let mark = u32::from_be_bytes(*mark);
                let len = (mark & 0x7fff_ffff) as usize;
                if self.record.len() + len > MAX_RECORD {
                    return Err(RpcError::RecordTooLarge);
                }
                self.at += 4;
                self.fragment = Some((len, mark & 0x8000_0000 != 0));
                continue;
            };
            let n = left.min(unread.len());
            self.record.extend_from_slice(&unread[..n]);
            self.at += n;
            if n < left {
                self.fragment = Some((left - n, last));
                return Ok(None);
            }
            self.fragment = None;
            if last {
                return Ok(Some(std::mem::take(&mut self.record)));
            }
        }
    }

    /// Much of the record is here and more is to come: that needs memory for
    /// [`Self::wants`] bytes.
    pub fn is_large(&self) -> bool {
        self.record.len() >= SMALL
    }

    /// What the record takes, as far as its marks say.
    pub fn wants(&self) -> usize {
        match self.fragment {
            Some((left, true)) => self.record.len() + left,
            _ => MAX_RECORD,
        }
    }

    /// Keep nothing but what is not looked at yet, before a long wait.
    pub fn rest(&mut self) {
        self.buf = self.buf[self.at..].to_vec();
        self.at = 0;
    }

    /// Read once, after [`Self::next_record`] had nothing left. `read` appends
    /// at most as many bytes as it is told, for which there is room.
    pub fn fill(
        &mut self,
        read: impl FnOnce(&mut Vec<u8>, usize) -> std::io::Result<usize>,
    ) -> std::io::Result<usize> {
        if self.is_large() {
            // Once for the whole record, so that it is never copied.
            self.record.reserve_exact(self.wants() - self.record.len());
            if let Some((left, last)) = self.fragment.filter(|(left, _)| *left > SMALL) {
                debug_assert_eq!(self.at, self.buf.len());
                let n = read(&mut self.record, left)?;
                self.fragment = Some((left - n, last));
                return Ok(n);
            }
        }
        // With its mark, so that the next read of a large record can go to
        // its place.
        let most = SMALL + 4;
        self.buf.reserve_exact(most);
        read(&mut self.buf, most)
    }
}

/// Frame a reply payload as a single TCP record.
pub fn frame_record(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&((payload.len() as u32) | 0x8000_0000).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// [`frame_record`] for a reply that several may keep. Copies it once.
pub fn frame_shared(payload: &[u8]) -> std::sync::Arc<[u8]> {
    let zeros = std::iter::repeat_n(0, 4 + payload.len());
    let mut out: std::sync::Arc<[u8]> = zeros.collect();
    let bytes = std::sync::Arc::get_mut(&mut out).expect("nobody else has it");
    bytes[..4].copy_from_slice(&((payload.len() as u32) | 0x8000_0000).to_be_bytes());
    bytes[4..].copy_from_slice(payload);
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn both_ways_to_frame_are_the_same() {
        for len in [0, 1, 70_000] {
            let payload = vec![7; len];
            assert_eq!(*frame_shared(&payload), *frame_record(&payload));
        }
    }

    use super::*;

    #[test]
    fn auth_none_is_nobody() {
        // Flavor 0, empty body.
        let auth = decode_cred(&mut Reader::new(&[0; 8])).unwrap();
        assert_eq!((auth.uid, auth.gid), (65534, 65534));
        assert!(auth.gids.is_empty());
    }

    #[test]
    fn record_roundtrip() {
        let mut rr = RecordReader::new();
        // Feed a record split across two feeds, in two fragments.
        let payload = b"hello-rpc";
        let mut frag1 = Vec::new();
        frag1.extend_from_slice(&(4u32.to_be_bytes())); // not last, len 4
        frag1.extend_from_slice(b"hell");
        let mut frag2 = Vec::new();
        frag2.extend_from_slice(&((5u32 | 0x8000_0000).to_be_bytes())); // last, len 5
        frag2.extend_from_slice(b"o-rpc");
        rr.feed(&frag1);
        assert!(rr.next_record().unwrap().is_none());
        rr.feed(&frag2);
        assert_eq!(rr.next_record().unwrap().unwrap(), payload);
    }

    /// The limit is on the record, not on each fragment: a record that never
    /// ends would grow without bound.
    #[test]
    fn fragments_count_together() {
        let fragment = |len: usize, last: bool| {
            let mut f = (len as u32 | (last as u32) << 31).to_be_bytes().to_vec();
            f.resize(4 + len, 7);
            f
        };
        let half = MAX_RECORD / 2;
        let mut rr = RecordReader::new();
        rr.feed(&fragment(half, false));
        assert_eq!(rr.next_record(), Ok(None));
        rr.feed(&fragment(half, true));
        assert_eq!(rr.next_record().unwrap().unwrap().len(), MAX_RECORD);

        for _ in 0..2 {
            rr.feed(&fragment(half, false));
            assert_eq!(rr.next_record(), Ok(None));
        }
        rr.feed(&fragment(1, false));
        assert_eq!(rr.next_record(), Err(RpcError::RecordTooLarge));
    }

    fn rpc_mark(len: usize, last: bool) -> [u8; 4] {
        (len as u32 | (last as u32) << 31).to_be_bytes()
    }

    /// Any pieces of a stream give the same records, whether they are fed or
    /// read.
    #[test]
    fn records_in_random_pieces() {
        let mut state = 7u64;
        let mut random = move |below: usize| {
            state = state.wrapping_mul(6_364_136_223_846_793_005) + 1;
            (state >> 33) as usize % below
        };
        let (mut stream, mut records) = (Vec::new(), Vec::new());
        for i in 0..300usize {
            let most = [10, 300, SMALL + 200, 200_000][random(4)];
            let record: Vec<u8> = (0..random(most)).map(|k| (i * 31 + k) as u8).collect();
            let mut left = &record[..];
            while random(3) == 0 {
                let (part, rest) = left.split_at(random(left.len() + 1));
                stream.extend_from_slice(&rpc_mark(part.len(), false));
                stream.extend_from_slice(part);
                left = rest;
            }
            stream.extend_from_slice(&rpc_mark(left.len(), true));
            stream.extend_from_slice(left);
            records.push(record);
        }

        let (mut fed, mut got) = (RecordReader::new(), Vec::new());
        let mut left = &stream[..];
        while !left.is_empty() {
            let (part, rest) = left.split_at(random(70_000).min(left.len()));
            fed.feed(part);
            left = rest;
            while let Some(r) = fed.next_record().unwrap() {
                got.push(r);
            }
        }
        assert!(got == records, "fed");

        let (mut read, mut got) = (RecordReader::new(), Vec::new());
        let mut left = &stream[..];
        while !left.is_empty() {
            read.rest();
            let large = read.is_large();
            let n = [1, 5, 1000, 300_000][random(4)];
            let n = read.fill(|into, most| {
                assert!(most > 0 && into.capacity() - into.len() >= most);
                let (part, rest) = left.split_at(n.min(most).min(left.len()));
                into.extend_from_slice(part);
                left = rest;
                Ok(part.len())
            });
            assert!(n.unwrap() > 0);
            if large {
                assert!(read.record.capacity() <= MAX_RECORD);
            } else {
                assert!(read.buf.capacity() + read.record.capacity() <= 4 * SMALL);
            }
            while let Some(r) = read.next_record().unwrap() {
                got.push(r);
            }
        }
        assert!(got == records, "read");
        read.rest();
        assert_eq!((read.buf.capacity(), read.record.capacity()), (0, 0));
    }

    /// A large record is read to its place at once, and only once its head is
    /// here.
    #[test]
    fn a_mark_takes_no_memory() {
        let mut rr = RecordReader::new();
        let give = |rr: &mut RecordReader, bytes: &[u8]| {
            rr.rest();
            let most = rr.fill(|into, most| {
                into.extend_from_slice(bytes);
                Ok(most)
            });
            let record = rr.next_record().unwrap();
            (most.unwrap(), record)
        };
        let mut head = rpc_mark(MAX_RECORD, true).to_vec();
        head.resize(SMALL + 4, 1);
        let (most, record) = give(&mut rr, &head);
        assert_eq!((most, record), (SMALL + 4, None));
        assert!(rr.is_large() && rr.record.capacity() < 2 * SMALL);
        assert_eq!(rr.wants(), MAX_RECORD);
        let (most, record) = give(&mut rr, &vec![1; MAX_RECORD - SMALL]);
        assert_eq!(most, MAX_RECORD - SMALL);
        assert_eq!(record.unwrap(), vec![1; MAX_RECORD]);
        assert!(!rr.is_large());

        // Not the last fragment: nobody knows how long it gets.
        let mut head = rpc_mark(SMALL, false).to_vec();
        head.resize(SMALL + 4, 1);
        give(&mut rr, &head);
        assert!(rr.is_large());
        assert_eq!(rr.wants(), MAX_RECORD);

        // Too long: refused before anything of it came.
        let mut rr = RecordReader::new();
        rr.feed(&rpc_mark(MAX_RECORD + 1, true));
        assert_eq!(rr.next_record(), Err(RpcError::RecordTooLarge));
    }

    #[test]
    fn a_credential_has_a_limit() {
        let opaque = |flavor: u32, len: usize| {
            let mut w = Writer::new();
            w.u32(flavor);
            w.opaque(&vec![0; len]);
            w.into_bytes()
        };
        let long = opaque(0, 401);
        assert!(decode_cred(&mut Reader::new(&opaque(0, 400))).is_ok());
        let refused = decode_cred(&mut Reader::new(&long)).err();
        assert_eq!(refused, Some(RpcError::BadAuth));
        assert_eq!(decode_opaque(&mut Reader::new(&opaque(6, 400))), Ok(()));
        let refused = decode_opaque(&mut Reader::new(&long));
        assert_eq!(refused, Err(RpcError::BadAuth));
    }
}
