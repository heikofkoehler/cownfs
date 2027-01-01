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

fn decode_opaque(r: &mut Reader) -> Result<(), RpcError> {
    let flavor = r.u32()?;
    let body = r.opaque()?;
    let _ = (flavor, body);
    Ok(())
}

fn decode_cred(r: &mut Reader) -> Result<AuthSys, RpcError> {
    let flavor = r.u32()?;
    let body = r.opaque()?;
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

/// Split a byte stream into TCP records (RFC 5531 §5): 4-byte header
/// with the high bit marking the last fragment.
#[derive(Default)]
pub struct RecordReader {
    buf: Vec<u8>,
    partial: Vec<u8>,
}

impl RecordReader {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// Take the next complete record, if available.
    pub fn next_record(&mut self) -> Result<Option<Vec<u8>>, RpcError> {
        loop {
            if self.buf.len() < 4 {
                return Ok(None);
            }
            let hdr = u32::from_be_bytes(self.buf[..4].try_into().unwrap());
            let last = hdr & 0x8000_0000 != 0;
            let len = (hdr & 0x7fff_ffff) as usize;
            if self.partial.len() + len > MAX_RECORD {
                return Err(RpcError::RecordTooLarge);
            }
            if self.buf.len() < 4 + len {
                return Ok(None);
            }
            self.partial.extend_from_slice(&self.buf[4..4 + len]);
            self.buf.drain(..4 + len);
            if last {
                return Ok(Some(std::mem::take(&mut self.partial)));
            }
        }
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
}
