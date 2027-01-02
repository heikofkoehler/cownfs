//! NFSv4.0 (RFC 7530) types and XDR codecs: filehandles, COMPOUND and its
//! operations, and attribute encoding. Also the operations of NFSv4.1 that
//! `sessions` and `layouts` need.

use crate::xdr::{Reader, Writer, XdrError};

// -- protocol constants ----------------------------------------------------

pub const NFS4_OK: u32 = 0;
pub const NFS4ERR_PERM: u32 = 1;
pub const NFS4ERR_NOENT: u32 = 2;
pub const NFS4ERR_IO: u32 = 5;
pub const NFS4ERR_ACCESS: u32 = 13;
pub const NFS4ERR_EXIST: u32 = 17;
pub const NFS4ERR_XDEV: u32 = 18;
pub const NFS4ERR_NOTDIR: u32 = 20;
pub const NFS4ERR_BADHANDLE: u32 = 10001;
pub const NFS4ERR_DELAY: u32 = 10008;
pub const NFS4ERR_RESOURCE: u32 = 10018;
pub const NFS4ERR_NOFILEHANDLE: u32 = 10020;
pub const NFS4ERR_MINOR_VERS_MISMATCH: u32 = 10021;
pub const NFS4ERR_ATTRNOTSUPP: u32 = 10032;
pub const NFS4ERR_BADXDR: u32 = 10036;
pub const NFS4ERR_LOCKS_HELD: u32 = 10037;
pub const NFS4ERR_NAMETOOLONG: u32 = 63;
pub const NFS4ERR_BADNAME: u32 = 10041;
pub const NFS4ERR_BADOWNER: u32 = 10039;
pub const NFS4ERR_BADTYPE: u32 = 10007;
pub const NFS4ERR_BAD_COOKIE: u32 = 10003;
pub const NFS4ERR_TOOSMALL: u32 = 10005;
pub const NFS4ERR_ISDIR: u32 = 21;
pub const NFS4ERR_INVAL: u32 = 22;
pub const NFS4ERR_FBIG: u32 = 27;
pub const NFS4ERR_NOSPC: u32 = 28;
pub const NFS4ERR_DQUOT: u32 = 69;
pub const NFS4ERR_ROFS: u32 = 30;
pub const NFS4ERR_NOTSUPP: u32 = 10004;
pub const NFS4ERR_SERVERFAULT: u32 = 10006;
pub const NFS4ERR_OLD_STATEID: u32 = 10024;
pub const NFS4ERR_BAD_STATEID: u32 = 10025;
pub const NFS4ERR_OPENMODE: u32 = 10038;
pub const NFS4ERR_EXPIRED: u32 = 10011;
pub const NFS4ERR_LOCKED: u32 = 10012;
pub const NFS4ERR_DENIED: u32 = 10010;
pub const NFS4ERR_SHARE_DENIED: u32 = 10015;
pub const NFS4ERR_BAD_SEQID: u32 = 10026;
pub const NFS4ERR_RESTOREFH: u32 = 10030;
pub const NFS4ERR_LEASE_MOVED: u32 = 10031;
pub const NFS4ERR_STALE: u32 = 70;
pub const NFS4ERR_CLID_INUSE: u32 = 10017;
pub const NFS4ERR_MOVED: u32 = 10019;
pub const NFS4ERR_STALE_CLIENTID: u32 = 10022;
pub const NFS4ERR_STALE_STATEID: u32 = 10023;
pub const NFS4ERR_GRACE: u32 = 10013;
pub const NFS4ERR_NO_GRACE: u32 = 10033;
pub const NFS4ERR_RECLAIM_BAD: u32 = 10034;
pub const NFS4ERR_OP_ILLEGAL: u32 = 10044;
// NFSv4.1 session errors (RFC 5661 §18).
pub const NFS4ERR_BADSESSION: u32 = 10052;
pub const NFS4ERR_BADSLOT: u32 = 10053;
pub const NFS4ERR_SEQ_MISORDERED: u32 = 10063;
pub const NFS4ERR_SEQ_FALSE_RETRY: u32 = 10076;
pub const NFS4ERR_RECALLCONFLICT: u32 = 10061;
pub const NFS4ERR_UNKNOWN_LAYOUTTYPE: u32 = 10062;

// Operation numbers.
pub const OP_ACCESS: u32 = 3;
pub const OP_CREATE: u32 = 6;
pub const OP_GETATTR: u32 = 9;
pub const OP_GETFH: u32 = 10;
pub const OP_LOOKUP: u32 = 15;
pub const OP_LOOKUPP: u32 = 16;
pub const OP_COMMIT: u32 = 5;
pub const OP_PUTFH: u32 = 22;
pub const OP_PUTROOTFH: u32 = 24;
pub const OP_READ: u32 = 25;
pub const OP_READDIR: u32 = 26;
pub const OP_READLINK: u32 = 27;
pub const OP_REMOVE: u32 = 28;
pub const OP_RENAME: u32 = 29;
pub const OP_LINK: u32 = 11;
pub const OP_RESTOREFH: u32 = 31;
pub const OP_SAVEFH: u32 = 32;
pub const OP_SECINFO: u32 = 33;
pub const OP_SETATTR: u32 = 34;
pub const OP_WRITE: u32 = 38;
pub const OP_OPEN: u32 = 18;
pub const OP_OPEN_DOWNGRADE: u32 = 21;
pub const OP_CLOSE: u32 = 4;
pub const OP_LOCK: u32 = 12;
pub const OP_LOCKT: u32 = 13;
pub const OP_LOCKU: u32 = 14;
pub const OP_RENEW: u32 = 30;
pub const OP_SETCLIENTID: u32 = 35;
pub const OP_SETCLIENTID_CONFIRM: u32 = 36;
pub const OP_RELEASE_LOCKOWNER: u32 = 39;
pub const OP_ILLEGAL: u32 = 10044;
// Known, but answered with NFS4ERR_NOTSUPP.
pub const OP_DELEGPURGE: u32 = 7;
pub const OP_DELEGRETURN: u32 = 8;
pub const OP_NVERIFY: u32 = 17;
pub const OP_OPENATTR: u32 = 19;
pub const OP_OPEN_CONFIRM: u32 = 20;
pub const OP_PUTPUBFH: u32 = 23;
pub const OP_VERIFY: u32 = 37;
// NFSv4.1 session ops (RFC 5661).
pub const OP_EXCHANGE_ID: u32 = 42;
pub const OP_CREATE_SESSION: u32 = 43;
pub const OP_DESTROY_SESSION: u32 = 44;
pub const OP_SEQUENCE: u32 = 53;
pub const OP_DESTROY_CLIENTID: u32 = 57;
// pNFS file layout ops (RFC 5661 §12). Single data server in v1.
pub const OP_LAYOUTGET: u32 = 50;
pub const OP_LAYOUTCOMMIT: u32 = 49;
pub const OP_LAYOUTRETURN: u32 = 51;
/// Layout type for NFSv4.1 files (RFC 5661 §12.2).
pub const LAYOUT4_NFSV4_1_FILES: u32 = 1;

// Attribute numbers (RFC 7530 §5).
// --- REQUIRED (MUST be returned when requested) ---
pub const FATTR4_SUPPORTED_ATTRS: u32 = 0;
pub const FATTR4_TYPE: u32 = 1;
pub const FATTR4_FH_EXPIRE_TYPE: u32 = 2;
pub const FATTR4_CHANGE: u32 = 3;
pub const FATTR4_SIZE: u32 = 4;
pub const FATTR4_LINK_SUPPORT: u32 = 5;
pub const FATTR4_SYMLINK_SUPPORT: u32 = 6;
pub const FATTR4_NAMED_ATTR: u32 = 7;
pub const FATTR4_FSID: u32 = 8;
pub const FATTR4_UNIQUE_HANDLES: u32 = 9;
pub const FATTR4_LEASE_TIME: u32 = 10;
// --- RECOMMENDED (filesystem-level) ---
pub const FATTR4_CANSETTIME: u32 = 15;
pub const FATTR4_CASE_INSENSITIVE: u32 = 16;
pub const FATTR4_CASE_PRESERVING: u32 = 17;
pub const FATTR4_CHOWN_RESTRICTED: u32 = 18;
pub const FATTR4_FILEHANDLE: u32 = 19;
pub const FATTR4_FILEID: u32 = 20;
pub const FATTR4_FILES_AVAIL: u32 = 21;
pub const FATTR4_FILES_FREE: u32 = 22;
pub const FATTR4_FILES_TOTAL: u32 = 23;
pub const FATTR4_HOMOGENEOUS: u32 = 26;
pub const FATTR4_MAXFILESIZE: u32 = 27;
pub const FATTR4_MAXLINK: u32 = 28;
pub const FATTR4_MAXNAME: u32 = 29;
pub const FATTR4_MAXREAD: u32 = 30;
pub const FATTR4_MAXWRITE: u32 = 31;
pub const FATTR4_MODE: u32 = 33;
pub const FATTR4_NUMLINKS: u32 = 35;
pub const FATTR4_OWNER: u32 = 36;
pub const FATTR4_OWNER_GROUP: u32 = 37;
pub const FATTR4_SPACE_AVAIL: u32 = 42;
pub const FATTR4_SPACE_FREE: u32 = 43;
pub const FATTR4_SPACE_TOTAL: u32 = 44;
pub const FATTR4_SPACE_USED: u32 = 45;
pub const FATTR4_TIME_ACCESS: u32 = 47;
/// settime4 (write-only): SET_TO_SERVER_TIME4 or SET_TO_CLIENT_TIME4 + nfstime4.
pub const FATTR4_TIME_ACCESS_SET: u32 = 48;
pub const FATTR4_TIME_METADATA: u32 = 52;
pub const FATTR4_TIME_MODIFY: u32 = 53;
pub const FATTR4_TIME_MODIFY_SET: u32 = 54;
/// settime4 discriminants (RFC 7530 §3.3.2).
pub const SET_TO_SERVER_TIME4: u32 = 0;
pub const SET_TO_CLIENT_TIME4: u32 = 1;
pub const FATTR4_MOUNTED_ON_FILEID: u32 = 55;
pub const FATTR4_FS_LOCATIONS: u32 = 24;
/// READDIR: the error an entry's attributes would have given.
pub const FATTR4_RDATTR_ERROR: u32 = 11;

// File types.
pub const NF4REG: u32 = 1;
pub const NF4DIR: u32 = 2;
pub const NF4LNK: u32 = 5;

// Create modes.
pub const UNCHECKED4: u32 = 0;
pub const GUARDED4: u32 = 1;
pub const EXCLUSIVE4: u32 = 2;

// Open flags.
pub const OPEN4_NOCREATE: u32 = 0;
pub const OPEN4_CREATE: u32 = 1;

// Lock types.
pub const READ_LT: u32 = 1;
pub const WRITE_LT: u32 = 2;
pub const READW_LT: u32 = 3;
pub const WRITEW_LT: u32 = 4;

/// READ_LT or WRITE_LT for any lock type: the blocking types (READW_LT,
/// WRITEW_LT) lock the same way. None for an invalid type.
pub fn base_lock_type(t: u32) -> Option<u32> {
    match t {
        READ_LT | READW_LT => Some(READ_LT),
        WRITE_LT | WRITEW_LT => Some(WRITE_LT),
        _ => None,
    }
}

// Stable write modes.
pub const UNSTABLE4: u32 = 0;
pub const DATA_SYNC4: u32 = 1;
pub const FILE_SYNC4: u32 = 2;

// Access bits.
pub const ACCESS4_READ: u32 = 0x0001;
pub const ACCESS4_LOOKUP: u32 = 0x0002;
pub const ACCESS4_MODIFY: u32 = 0x0004;
pub const ACCESS4_EXTEND: u32 = 0x0008;
pub const ACCESS4_DELETE: u32 = 0x0010;
pub const ACCESS4_EXECUTE: u32 = 0x0020;

/// NFSv4 stateid (16 bytes: seqid + 12-byte other).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateId {
    pub seqid: u32,
    pub other: [u8; 12],
}

impl StateId {
    pub fn decode(r: &mut Reader) -> Result<Self, NfsError> {
        let seqid = r.u32()?;
        let b = r.opaque_fixed(12)?;
        let mut other = [0u8; 12];
        other.copy_from_slice(b);
        Ok(StateId { seqid, other })
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.seqid);
        w.opaque_fixed(&self.other);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NfsError {
    Xdr(XdrError),
    /// Unknown operation number.
    BadOp(u32),
    /// Minor version != 0.
    BadMinor,
    /// More operations than one COMPOUND may have.
    TooManyOps,
    /// NFS status code (for state management errors).
    Status(u32),
    /// LOCK or LOCKT conflicts with this lock (NFS4ERR_DENIED plus a body).
    LockDenied(LockDenied),
}

/// The lock that made a LOCK or LOCKT fail (RFC 7530 LOCK4denied).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockDenied {
    pub offset: u64,
    pub length: u64,
    pub locktype: u32,
    pub clientid: u64,
    pub owner: Vec<u8>,
}

impl LockDenied {
    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.offset);
        w.u64(self.length);
        w.u32(self.locktype);
        w.u64(self.clientid);
        w.opaque(&self.owner);
    }
}

impl From<XdrError> for NfsError {
    fn from(e: XdrError) -> Self {
        NfsError::Xdr(e)
    }
}

// -- filehandles -----------------------------------------------------------

/// Opaque filehandle layout (32 bytes):
/// `[magic:4][fs_uuid:16][inode:8][gen:4]`.
/// `gen` is the inode's generation: a handle of a deleted file is
/// NFS4ERR_STALE. With 0 the server does not compare it.
pub const FH_MAGIC: u32 = 0x434f5746; // "COWF"
pub const FH_LEN: usize = 32;

/// Snapshot filehandle magic: `[magic:4][fs_uuid:16][snap_id:4][inode:8]`.
/// snap_id=0 is the `.snapshots` directory itself; snap_id>0 is a specific
/// snapshot's view (read-only).
pub const SNAP_FH_MAGIC: u32 = 0x534E4150; // "SNAP"

/// Cluster namespace root filehandle (plan step 4a):
/// `[magic:4][namespace uuid:16][zero:12]`. Every node of a cluster
/// serves the same root, so the handle is the same on all of them.
pub const NS_FH_MAGIC: u32 = 0x43574e53; // "CWNS"

/// The raw bytes of a namespace root handle.
pub fn ns_fh_bytes(ns_uuid: &[u8; 16]) -> [u8; FH_LEN] {
    let mut fh = [0u8; FH_LEN];
    fh[0..4].copy_from_slice(&NS_FH_MAGIC.to_be_bytes());
    fh[4..20].copy_from_slice(ns_uuid);
    fh
}

/// A filehandle pointing into a snapshot (or the `.snapshots` dir).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapFileHandle {
    pub fs_uuid: [u8; 16],
    pub snap_id: u32, // 0 = .snapshots dir, >0 = snapshot id
    pub inode: u64,   // inode within the snapshot (ignored for snap_id=0)
}

/// Either a live filehandle or a snapshot filehandle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnyFileHandle {
    Live(FileHandle),
    Snap(SnapFileHandle),
    /// A cluster's namespace root (its uuid).
    Ns([u8; 16]),
}

impl AnyFileHandle {
    pub fn decode(r: &mut Reader) -> Result<Self, NfsError> {
        let b = r.opaque()?;
        if let Some(snap) = SnapFileHandle::detect(&b) {
            return Ok(AnyFileHandle::Snap(snap));
        }
        if b.len() == FH_LEN && u32::from_be_bytes(b[0..4].try_into().unwrap()) == NS_FH_MAGIC {
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(&b[4..20]);
            return Ok(AnyFileHandle::Ns(uuid));
        }
        // Fall back to live filehandle decode.
        if b.len() != FH_LEN || u32::from_be_bytes(b[0..4].try_into().unwrap()) != FH_MAGIC {
            return Err(NfsError::Status(NFS4ERR_BADHANDLE));
        }
        let mut fs_uuid = [0u8; 16];
        fs_uuid.copy_from_slice(&b[4..20]);
        let inode = u64::from_be_bytes(b[20..28].try_into().unwrap());
        let gen = u32::from_be_bytes(b[28..32].try_into().unwrap());
        Ok(AnyFileHandle::Live(FileHandle {
            fs_uuid,
            inode,
            gen,
        }))
    }
}

impl SnapFileHandle {
    pub fn to_bytes(&self) -> [u8; FH_LEN] {
        let mut fh = [0u8; FH_LEN];
        fh[0..4].copy_from_slice(&SNAP_FH_MAGIC.to_be_bytes());
        fh[4..20].copy_from_slice(&self.fs_uuid);
        fh[20..24].copy_from_slice(&self.snap_id.to_be_bytes());
        fh[24..32].copy_from_slice(&self.inode.to_be_bytes());
        fh
    }

    pub fn encode(&self, w: &mut Writer) {
        w.opaque(&self.to_bytes());
    }

    /// Returns Some if the bytes are a snapshot filehandle.
    pub fn detect(b: &[u8]) -> Option<Self> {
        if b.len() != FH_LEN {
            return None;
        }
        if u32::from_be_bytes(b[0..4].try_into().unwrap()) != SNAP_FH_MAGIC {
            return None;
        }
        let mut fs_uuid = [0u8; 16];
        fs_uuid.copy_from_slice(&b[4..20]);
        let snap_id = u32::from_be_bytes(b[20..24].try_into().unwrap());
        let inode = u64::from_be_bytes(b[24..32].try_into().unwrap());
        Some(Self {
            fs_uuid,
            snap_id,
            inode,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileHandle {
    pub fs_uuid: [u8; 16],
    pub inode: u64,
    pub gen: u32,
}

impl FileHandle {
    /// Raw FH_LEN-byte encoding (magic + uuid + inode + gen), without the
    /// XDR opaque<> wrapper. Used for FATTR4_FILEHANDLE attr values.
    pub fn to_bytes(&self) -> [u8; FH_LEN] {
        let mut fh = [0u8; FH_LEN];
        fh[0..4].copy_from_slice(&FH_MAGIC.to_be_bytes());
        fh[4..20].copy_from_slice(&self.fs_uuid);
        fh[20..28].copy_from_slice(&self.inode.to_be_bytes());
        fh[28..32].copy_from_slice(&self.gen.to_be_bytes());
        fh
    }

    pub fn encode(&self, w: &mut Writer) {
        w.opaque(&self.to_bytes());
    }

    pub fn decode(r: &mut Reader) -> Result<Self, NfsError> {
        let b = r.opaque()?;
        if b.len() != FH_LEN {
            return Err(NfsError::Xdr(XdrError::Invalid("filehandle length")));
        }
        if u32::from_be_bytes(b[0..4].try_into().unwrap()) != FH_MAGIC {
            return Err(NfsError::Xdr(XdrError::Invalid("filehandle magic")));
        }
        let mut fs_uuid = [0u8; 16];
        fs_uuid.copy_from_slice(&b[4..20]);
        let inode = u64::from_be_bytes(b[20..28].try_into().unwrap());
        let gen = u32::from_be_bytes(b[28..32].try_into().unwrap());
        Ok(FileHandle {
            fs_uuid,
            inode,
            gen,
        })
    }
}

// -- COMPOUND --------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum Op {
    PutFh(AnyFileHandle),
    PutRootFh,
    GetFh,
    Lookup(Vec<u8>),
    LookupP,
    GetAttr(AttrMask),
    ReadDir {
        cookie: u64,
        cookieverf: [u8; 8],
        dircount: u32,
        maxcount: u32,
        mask: AttrMask,
    },
    Read {
        stateid: StateId,
        offset: u64,
        count: u32,
    },
    ReadLink,
    Access {
        access: u32,
    },
    Open {
        seqid: u32,
        share_access: u32,
        share_deny: u32,
        clientid: u64,
        owner: Vec<u8>,
        opentype: u32,
        createmode: u32,
        createattrs: Vec<(u32, Vec<u8>)>,
        /// EXCLUSIVE4 create verifier (zero for other create modes).
        createverf: [u8; 8],
        claim_type: u32,
        filename: Vec<u8>,
    },
    Create {
        ftype: u32,
        linkdata: Vec<u8>,
        name: Vec<u8>,
        attrs: Vec<(u32, Vec<u8>)>,
    },
    Remove(Vec<u8>),
    Secinfo(Vec<u8>),
    Illegal,
    /// This operation could not be decoded and fails with `status`. Always
    /// the last one: nothing behind it was read.
    Bad {
        opnum: u32,
        status: u32,
    },
    Rename {
        old: Vec<u8>,
        new: Vec<u8>,
    },
    Link(Vec<u8>),
    SaveFh,
    RestoreFh,
    SetAttr {
        stateid: StateId,
        attrs: Vec<(u32, Vec<u8>)>,
    },
    Write {
        stateid: StateId,
        offset: u64,
        stable: u32,
        data: Vec<u8>,
    },
    Commit {
        offset: u64,
        count: u32,
    },
    SetClientId {
        verifier: [u8; 8],
        client_name: Vec<u8>,
        callback_prog: u32,
        netid: String,
        addr: String,
    },
    SetClientIdConfirm {
        clientid: u64,
        verifier: [u8; 8],
    },
    Close {
        seqid: u32,
        stateid: StateId,
    },
    OpenDowngrade {
        stateid: StateId,
        seqid: u32,
        share_access: u32,
        share_deny: u32,
    },
    Lock {
        locktype: u32,
        reclaim: bool,
        offset: u64,
        length: u64,
        new_lock_owner: bool,
        open_seqid: u32,
        open_stateid: StateId,
        lock_seqid: u32,
        lock_stateid: StateId,
        /// (clientid, owner) for a new lock owner; the clientid is needed to
        /// attribute reclaim locks (their open_stateid is pre-restart and
        /// unresolvable after a server restart).
        lock_owner: (u64, Vec<u8>),
    },
    LockU {
        locktype: u32,
        seqid: u32,
        stateid: StateId,
        offset: u64,
        length: u64,
    },
    LockT {
        locktype: u32,
        offset: u64,
        length: u64,
        clientid: u64,
        owner: Vec<u8>,
    },
    ReleaseLockOwner {
        clientid: u64,
        owner: Vec<u8>,
    },
    Renew {
        clientid: u64,
    },
    // NFSv4.1 sessions (RFC 5661).
    ExchangeId {
        verifier: [u8; 8],
        owner: Vec<u8>,
        flags: u32,
    },
    CreateSession {
        clientid: u64,
        sequence: u32,
        max_slots: u32,
    },
    DestroySession {
        sessionid: [u8; 16],
    },
    Sequence {
        sessionid: [u8; 16],
        sequenceid: u32,
        slotid: u32,
        cachethis: bool,
    },
    DestroyClientid {
        clientid: u64,
    },
    // pNFS file layouts (RFC 5661 §12). Single data server in v1:
    // the DS is a staging area; LAYOUTCOMMIT copies verified blocks
    // into the CoW filesystem.
    LayoutGet {
        offset: u64,
        length: u64,
        minlength: u64,
    },
    LayoutCommit {
        offset: u64,
        length: u64,
        /// (block_id, checksum) per 4KiB block, in offset order.
        blocks: Vec<(u64, u64)>,
        new_size: Option<u64>,
    },
    LayoutReturn {
        offset: u64,
        length: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AttrMask {
    /// Counted array of u32 words (v4.0 uses 2, but accept more).
    pub words: Vec<u32>,
}

impl AttrMask {
    pub fn decode(r: &mut Reader) -> Result<Self, NfsError> {
        let n = r.u32()? as usize;
        if n > 8 {
            return Err(NfsError::Xdr(XdrError::Invalid("attr mask")));
        }
        let mut words = Vec::with_capacity(n);
        for _ in 0..n {
            words.push(r.u32()?);
        }
        Ok(AttrMask { words })
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.words.len() as u32);
        for word in &self.words {
            w.u32(*word);
        }
    }

    /// Test whether attribute `attr` is requested.
    pub fn wants(&self, attr: u32) -> bool {
        let word = (attr / 32) as usize;
        let bit = attr % 32;
        self.words
            .get(word)
            .map(|w| w & (1 << bit) != 0)
            .unwrap_or(false)
    }
}

#[derive(Debug)]
pub struct Compound<'a> {
    pub tag: &'a [u8],
    pub ops: Vec<Op>,
}

impl<'a> Compound<'a> {
    /// An error is one of the whole COMPOUND. An operation that cannot be
    /// decoded becomes [`Op::Bad`], so that those before it still run.
    pub fn decode(params: &mut Reader<'a>) -> Result<Self, NfsError> {
        let tag = params.string()?;
        let minor = params.u32()?;
        if minor != 0 {
            return Err(NfsError::BadMinor);
        }
        let nops = params.u32()? as usize;
        if nops > 64 {
            return Err(NfsError::TooManyOps);
        }
        let mut ops = Vec::with_capacity(nops);
        for _ in 0..nops {
            // Without a number there is no operation to name in the result.
            let opnum = params.u32().ok();
            let op = match opnum {
                Some(n) => Op::decode_args(n, params),
                None => Err(XdrError::Truncated.into()),
            };
            match op {
                Ok(op) => ops.push(op),
                Err(e) => {
                    ops.push(Op::bad(opnum.unwrap_or(OP_ILLEGAL), e));
                    // Where the next one begins is unknown.
                    return Ok(Compound { tag, ops });
                }
            }
        }
        params.end()?;
        Ok(Compound { tag, ops })
    }
}

/// The name of a client or of the owner of an open or a lock, which has at
/// most NFS4_OPAQUE_LIMIT bytes (RFC 7531). The server keeps it, and
/// sends that of a lock to everybody whom the lock keeps out.
fn owner_name(r: &mut Reader) -> Result<Vec<u8>, NfsError> {
    match r.opaque()? {
        name if name.len() <= 1024 => Ok(name.to_vec()),
        _ => Err(XdrError::OutOfRange.into()),
    }
}

/// Parse an fattr4 (bitmap + attr values) into (attrnum, raw XDR value) pairs.
pub fn parse_fattr(r: &mut Reader) -> Result<Vec<(u32, Vec<u8>)>, NfsError> {
    let mask = AttrMask::decode(r)?;
    let blob = r.opaque()?;
    let mut br = Reader::new(blob);
    let mut out = Vec::new();
    for (wi, word) in mask.words.iter().enumerate() {
        for bit in 0..32 {
            if word & (1 << bit) == 0 {
                continue;
            }
            let attr = wi as u32 * 32 + bit;
            // Capture the raw bytes for this attr by recording position.
            let before = br.remaining();
            skip_attr_value(&mut br, attr)?;
            let after = br.remaining();
            let len = before - after;
            let start = blob.len() - before;
            out.push((attr, blob[start..start + len].to_vec()));
        }
    }
    Ok(out)
}

/// Skip one attribute value in an attrlist, based on its type.
fn skip_attr_value(br: &mut Reader, attr: u32) -> Result<(), NfsError> {
    match attr {
        FATTR4_TYPE => {
            br.u32()?;
        }
        FATTR4_SIZE | FATTR4_FILEID | FATTR4_SPACE_USED | FATTR4_MOUNTED_ON_FILEID => {
            br.u64()?;
        }
        FATTR4_FSID => {
            br.u64()?;
            br.u64()?;
        }
        FATTR4_NUMLINKS | FATTR4_MODE | FATTR4_LINK_SUPPORT | FATTR4_RDATTR_ERROR => {
            br.u32()?;
        }
        FATTR4_OWNER | FATTR4_OWNER_GROUP | FATTR4_FILEHANDLE => {
            br.opaque()?;
        }
        FATTR4_SUPPORTED_ATTRS => {
            // bitmap4: word count, then words
            let n = br.u32()? as usize;
            for _ in 0..n {
                br.u32()?;
            }
        }
        FATTR4_FH_EXPIRE_TYPE | FATTR4_LEASE_TIME | FATTR4_MAXLINK | FATTR4_MAXNAME => {
            br.u32()?;
        }
        FATTR4_CHANGE | FATTR4_FILES_AVAIL | FATTR4_FILES_FREE | FATTR4_FILES_TOTAL
        | FATTR4_MAXFILESIZE | FATTR4_MAXREAD | FATTR4_MAXWRITE | FATTR4_SPACE_AVAIL
        | FATTR4_SPACE_FREE | FATTR4_SPACE_TOTAL => {
            br.u64()?;
        }
        // Booleans are u32 on the wire, so skipping as u32 is exact.
        FATTR4_SYMLINK_SUPPORT
        | FATTR4_NAMED_ATTR
        | FATTR4_UNIQUE_HANDLES
        | FATTR4_CANSETTIME
        | FATTR4_CASE_INSENSITIVE
        | FATTR4_CASE_PRESERVING
        | FATTR4_CHOWN_RESTRICTED
        | FATTR4_HOMOGENEOUS => {
            br.u32()?;
        }
        FATTR4_TIME_ACCESS | FATTR4_TIME_METADATA | FATTR4_TIME_MODIFY => {
            br.i64()?;
            br.u32()?;
        }
        FATTR4_TIME_ACCESS_SET | FATTR4_TIME_MODIFY_SET => {
            // settime4: discriminant, then nfstime4 only for client time.
            match br.u32()? {
                SET_TO_SERVER_TIME4 => {}
                SET_TO_CLIENT_TIME4 => {
                    br.i64()?;
                    br.u32()?;
                }
                _ => return Err(NfsError::Xdr(XdrError::Invalid("settime4"))),
            }
        }
        FATTR4_FS_LOCATIONS => {
            // fs_locations4: fl_root (pathname4) + locations<>
            let ncomps = br.u32()?;
            for _ in 0..ncomps {
                br.string()?;
            }
            let nlocs = br.u32()?;
            for _ in 0..nlocs {
                let nservers = br.u32()?;
                for _ in 0..nservers {
                    br.string()?;
                }
                let npath = br.u32()?;
                for _ in 0..npath {
                    br.string()?;
                }
            }
        }
        _ => return Err(NfsError::Status(NFS4ERR_ATTRNOTSUPP)),
    }
    Ok(())
}

impl Op {
    pub fn decode(r: &mut Reader) -> Result<Self, NfsError> {
        let opnum = r.u32()?;
        Self::decode_args(opnum, r)
    }

    /// The result for operation `opnum`, which failed to decode with `e`.
    fn bad(opnum: u32, e: NfsError) -> Self {
        let (opnum, status) = match e {
            // The result has the number of ILLEGAL (RFC 7530 §15.2.4).
            NfsError::BadOp(_) => (OP_ILLEGAL, NFS4ERR_OP_ILLEGAL),
            NfsError::Status(status) => (opnum, status),
            _ => (opnum, NFS4ERR_BADXDR),
        };
        Op::Bad { opnum, status }
    }

    fn decode_args(opnum: u32, r: &mut Reader) -> Result<Self, NfsError> {
        let op = match opnum {
            OP_PUTFH => Op::PutFh(AnyFileHandle::decode(r)?),
            OP_PUTROOTFH => Op::PutRootFh,
            OP_GETFH => Op::GetFh,
            OP_LOOKUP => Op::Lookup(r.string()?.to_vec()),
            OP_LOOKUPP => Op::LookupP,
            OP_GETATTR => Op::GetAttr(AttrMask::decode(r)?),
            OP_READDIR => Op::ReadDir {
                cookie: r.u64()?,
                cookieverf: {
                    let b = r.opaque_fixed(8)?;
                    let mut v = [0u8; 8];
                    v.copy_from_slice(b);
                    v
                },
                dircount: r.u32()?,
                maxcount: r.u32()?,
                mask: AttrMask::decode(r)?,
            },
            OP_READ => Op::Read {
                stateid: StateId::decode(r)?,
                offset: r.u64()?,
                count: r.u32()?,
            },
            OP_READLINK => Op::ReadLink,
            OP_ACCESS => Op::Access { access: r.u32()? },
            OP_OPEN => {
                // RFC 7530 §16.16 / RFC 7531 OPEN4args:
                //   seqid4 seqid;
                //   uint32_t share_access;
                //   uint32_t share_deny;
                //   open_owner4 { clientid4 clientid; opaque owner<>; };
                //   openflag4 { opentype4 opentype; [createhow4] };
                //   open_claim4 { claim_type; ... };
                let seqid = r.u32()?;
                let share_access = r.u32()?;
                let share_deny = r.u32()?;
                let clientid = r.u64()?;
                let owner = owner_name(r)?;
                let opentype = r.u32()?;
                if opentype > OPEN4_CREATE {
                    return Err(NfsError::Xdr(XdrError::Invalid("opentype")));
                }
                let mut createverf = [0u8; 8];
                let (createmode, createattrs) = if opentype == OPEN4_CREATE {
                    let mode = r.u32()?;
                    let attrs = match mode {
                        UNCHECKED4 | GUARDED4 => parse_fattr(r)?,
                        EXCLUSIVE4 => {
                            createverf.copy_from_slice(r.opaque_fixed(8)?);
                            Vec::new()
                        }
                        _ => return Err(NfsError::Xdr(XdrError::Invalid("createmode"))),
                    };
                    (mode, attrs)
                } else {
                    (0, Vec::new())
                };
                let claim_type = r.u32()?;
                // RFC 7530 §16.16 open_claim4 union:
                //   CLAIM_NULL(0): utf8str_cs file;
                //   CLAIM_PREVIOUS(1): open_delegation_type4 delegate_type;
                //   CLAIM_DELEGATE_CUR(2): open_delegate_owner4 ...
                let (claim_type, filename) = match claim_type {
                    0 => (0, r.string()?.to_vec()), // CLAIM_NULL
                    1 => {
                        let _delegate_type = r.u32()?;
                        (1, Vec::new())
                    } // CLAIM_PREVIOUS: no filename; the current FH is the file.
                    // The claims of a delegation: none is ever granted.
                    2 | 3 => return Err(NfsError::Status(NFS4ERR_NOTSUPP)),
                    _ => return Err(NfsError::Xdr(XdrError::Invalid("claim_type"))),
                };
                Op::Open {
                    seqid,
                    share_access,
                    share_deny,
                    clientid,
                    owner,
                    opentype,
                    createmode,
                    createattrs,
                    createverf,
                    claim_type,
                    filename,
                }
            }
            OP_CREATE => {
                let ftype = r.u32()?;
                let linkdata = match ftype {
                    NF4LNK => r.string()?.to_vec(),
                    3 | 4 => {
                        // NF4BLK/NF4CHR: specdata4
                        let _ = r.u32()?;
                        let _ = r.u32()?;
                        Vec::new()
                    }
                    _ => Vec::new(),
                };
                let name = r.string()?.to_vec();
                let attrs = parse_fattr(r)?;
                Op::Create {
                    ftype,
                    linkdata,
                    name,
                    attrs,
                }
            }
            OP_REMOVE => Op::Remove(r.string()?.to_vec()),
            OP_SECINFO => Op::Secinfo(r.string()?.to_vec()),
            OP_RENAME => {
                let old = r.string()?.to_vec();
                let new = r.string()?.to_vec();
                Op::Rename { old, new }
            }
            OP_LINK => Op::Link(r.string()?.to_vec()),
            OP_SAVEFH => Op::SaveFh,
            OP_RESTOREFH => Op::RestoreFh,
            OP_SETATTR => {
                let stateid = StateId::decode(r)?;
                let attrs = parse_fattr(r)?;
                Op::SetAttr { stateid, attrs }
            }
            OP_WRITE => {
                let stateid = StateId::decode(r)?;
                let offset = r.u64()?;
                let stable = r.u32()?;
                let data = r.opaque()?.to_vec();
                Op::Write {
                    stateid,
                    offset,
                    stable,
                    data,
                }
            }
            OP_COMMIT => {
                let offset = r.u64()?;
                let count = r.u32()?;
                Op::Commit { offset, count }
            }
            OP_SETCLIENTID => {
                // nfs_client_id4: verifier + id
                let v = r.opaque_fixed(8)?;
                let mut verifier = [0u8; 8];
                verifier.copy_from_slice(v);
                let client_name = owner_name(r)?;
                // cb_client4: program + location (netid, addr)
                let callback_prog = r.u32()?;
                let netid = String::from_utf8_lossy(r.string()?).to_string();
                let addr = String::from_utf8_lossy(r.string()?).to_string();
                // callback_ident
                let _ = r.u32()?;
                Op::SetClientId {
                    verifier,
                    client_name,
                    callback_prog,
                    netid,
                    addr,
                }
            }
            OP_SETCLIENTID_CONFIRM => {
                let clientid = r.u64()?;
                let v = r.opaque_fixed(8)?;
                let mut verifier = [0u8; 8];
                verifier.copy_from_slice(v);
                Op::SetClientIdConfirm { clientid, verifier }
            }
            OP_CLOSE => {
                let seqid = r.u32()?;
                let stateid = StateId::decode(r)?;
                Op::Close { seqid, stateid }
            }
            OP_OPEN_DOWNGRADE => {
                let stateid = StateId::decode(r)?;
                let seqid = r.u32()?;
                let share_access = r.u32()?;
                let share_deny = r.u32()?;
                Op::OpenDowngrade {
                    stateid,
                    seqid,
                    share_access,
                    share_deny,
                }
            }
            OP_LOCK => {
                let locktype = r.u32()?;
                let reclaim = r.bool()?;
                let offset = r.u64()?;
                let length = r.u64()?;
                let new_lock_owner = r.bool()?;
                let (open_seqid, open_stateid, lock_seqid, lock_stateid, lock_owner) =
                    if new_lock_owner {
                        let os = r.u32()?;
                        let ost = StateId::decode(r)?;
                        let ls = r.u32()?;
                        let lock_clientid = r.u64()?;
                        let owner = owner_name(r)?;
                        (
                            os,
                            ost,
                            ls,
                            StateId {
                                seqid: 0,
                                other: [0u8; 12],
                            },
                            (lock_clientid, owner),
                        )
                    } else {
                        let lst = StateId::decode(r)?;
                        let ls = r.u32()?;
                        (
                            0,
                            StateId {
                                seqid: 0,
                                other: [0u8; 12],
                            },
                            ls,
                            lst,
                            (0, Vec::new()),
                        )
                    };
                Op::Lock {
                    locktype,
                    reclaim,
                    offset,
                    length,
                    new_lock_owner,
                    open_seqid,
                    open_stateid,
                    lock_seqid,
                    lock_stateid,
                    lock_owner,
                }
            }
            OP_LOCKU => {
                let locktype = r.u32()?;
                let seqid = r.u32()?;
                let stateid = StateId::decode(r)?;
                let offset = r.u64()?;
                let length = r.u64()?;
                Op::LockU {
                    locktype,
                    seqid,
                    stateid,
                    offset,
                    length,
                }
            }
            OP_LOCKT => Op::LockT {
                locktype: r.u32()?,
                offset: r.u64()?,
                length: r.u64()?,
                clientid: r.u64()?,
                owner: owner_name(r)?,
            },
            OP_RELEASE_LOCKOWNER => Op::ReleaseLockOwner {
                clientid: r.u64()?,
                owner: owner_name(r)?,
            },
            OP_RENEW => {
                let clientid = r.u64()?;
                Op::Renew { clientid }
            }
            OP_EXCHANGE_ID => {
                // eia_clientowner: verifier[8] + owner opaque.
                let verifier_bytes = r.opaque_fixed(8)?;
                let mut verifier = [0u8; 8];
                verifier.copy_from_slice(verifier_bytes);
                let owner = owner_name(r)?;
                let flags = r.u32()?;
                // state_protect: SP4_NONE only.
                if r.u32()? != 0 {
                    return Err(NfsError::Status(NFS4ERR_NOTSUPP));
                }
                Op::ExchangeId {
                    verifier,
                    owner,
                    flags,
                }
            }
            OP_CREATE_SESSION => {
                let clientid = r.u64()?;
                let sequence = r.u32()?;
                let flags = r.u32()?;
                // fore_chan_attrs: headerpadsize, maxreq_sz, maxresp_sz,
                // maxresp_cached, maxops, maxreqs.
                let _pad = r.u32()?;
                let _maxreq = r.u32()?;
                let _maxresp = r.u32()?;
                let _maxcached = r.u32()?;
                let maxops = r.u32()?;
                let maxreqs = r.u32()?;
                // Skip back_chan_attrs (same shape) and cb_program.
                for _ in 0..6 {
                    let _ = r.u32()?;
                }
                let _cb = r.u32()?;
                let _ = flags;
                Op::CreateSession {
                    clientid,
                    sequence,
                    max_slots: maxreqs.max(1).min(64).max(maxops.min(64)),
                }
            }
            OP_DESTROY_SESSION => {
                let sid = r.opaque_fixed(16)?;
                let mut sessionid = [0u8; 16];
                sessionid.copy_from_slice(sid);
                Op::DestroySession { sessionid }
            }
            OP_SEQUENCE => {
                let sid = r.opaque_fixed(16)?;
                let mut sessionid = [0u8; 16];
                sessionid.copy_from_slice(sid);
                let sequenceid = r.u32()?;
                let slotid = r.u32()?;
                let _highest = r.u32()?;
                let cachethis = r.u32()? != 0;
                Op::Sequence {
                    sessionid,
                    sequenceid,
                    slotid,
                    cachethis,
                }
            }
            OP_DESTROY_CLIENTID => {
                let clientid = r.u64()?;
                Op::DestroyClientid { clientid }
            }
            OP_LAYOUTGET => {
                let layouttype = r.u32()?;
                if layouttype != LAYOUT4_NFSV4_1_FILES {
                    return Err(NfsError::Status(NFS4ERR_UNKNOWN_LAYOUTTYPE));
                }
                let _iomode = r.u32()?;
                let offset = r.u64()?;
                let length = r.u64()?;
                let minlength = r.u64()?;
                let _stateid = r.opaque_fixed(16)?;
                let _maxcount = r.u32()?;
                Op::LayoutGet {
                    offset,
                    length,
                    minlength,
                }
            }
            OP_LAYOUTCOMMIT => {
                let offset = r.u64()?;
                let length = r.u64()?;
                let _reclaim = r.bool()?;
                let _stateid = r.opaque_fixed(16)?;
                let has_new_size = r.bool()?;
                let new_size = if has_new_size { Some(r.u64()?) } else { None };
                // layoutupdate: layouttype + opaque body.
                let layouttype = r.u32()?;
                if layouttype != LAYOUT4_NFSV4_1_FILES {
                    return Err(NfsError::Status(NFS4ERR_UNKNOWN_LAYOUTTYPE));
                }
                let body = r.opaque()?;
                let mut br = crate::xdr::Reader::new(body);
                let nblocks = br.u32()? as usize;
                if nblocks > 1024 {
                    return Err(NfsError::Xdr(crate::xdr::XdrError::Invalid(
                        "too many blocks",
                    )));
                }
                let mut blocks = Vec::with_capacity(nblocks);
                for _ in 0..nblocks {
                    blocks.push((br.u64()?, br.u64()?));
                }
                Op::LayoutCommit {
                    offset,
                    length,
                    blocks,
                    new_size,
                }
            }
            OP_LAYOUTRETURN => {
                let _reclaim = r.bool()?;
                let layouttype = r.u32()?;
                if layouttype != LAYOUT4_NFSV4_1_FILES {
                    return Err(NfsError::Status(NFS4ERR_UNKNOWN_LAYOUTTYPE));
                }
                let _iomode = r.u32()?;
                // Simplified: always an explicit range.
                let offset = r.u64()?;
                let length = r.u64()?;
                Op::LayoutReturn { offset, length }
            }
            OP_ILLEGAL => Op::Illegal,
            OP_DELEGPURGE | OP_DELEGRETURN | OP_NVERIFY | OP_OPENATTR | OP_OPEN_CONFIRM
            | OP_PUTPUBFH | OP_VERIFY => return Err(NfsError::Status(NFS4ERR_NOTSUPP)),
            n => return Err(NfsError::BadOp(n)),
        };
        Ok(op)
    }

    pub fn number(&self) -> u32 {
        match self {
            Op::PutFh(_) => OP_PUTFH,
            Op::PutRootFh => OP_PUTROOTFH,
            Op::GetFh => OP_GETFH,
            Op::Lookup(_) => OP_LOOKUP,
            Op::LookupP => OP_LOOKUPP,
            Op::GetAttr(_) => OP_GETATTR,
            Op::ReadDir { .. } => OP_READDIR,
            Op::Read { .. } => OP_READ,
            Op::ReadLink => OP_READLINK,
            Op::Access { .. } => OP_ACCESS,
            Op::Open { .. } => OP_OPEN,
            Op::Create { .. } => OP_CREATE,
            Op::Remove(_) => OP_REMOVE,
            Op::Secinfo(_) => OP_SECINFO,
            Op::Illegal => OP_ILLEGAL,
            Op::Bad { opnum, .. } => *opnum,
            Op::Rename { .. } => OP_RENAME,
            Op::Link(_) => OP_LINK,
            Op::SaveFh => OP_SAVEFH,
            Op::RestoreFh => OP_RESTOREFH,
            Op::SetAttr { .. } => OP_SETATTR,
            Op::Write { .. } => OP_WRITE,
            Op::Commit { .. } => OP_COMMIT,
            Op::SetClientId { .. } => OP_SETCLIENTID,
            Op::SetClientIdConfirm { .. } => OP_SETCLIENTID_CONFIRM,
            Op::Close { .. } => OP_CLOSE,
            Op::OpenDowngrade { .. } => OP_OPEN_DOWNGRADE,
            Op::Lock { .. } => OP_LOCK,
            Op::LockU { .. } => OP_LOCKU,
            Op::LockT { .. } => OP_LOCKT,
            Op::ReleaseLockOwner { .. } => OP_RELEASE_LOCKOWNER,
            Op::Renew { .. } => OP_RENEW,
            Op::ExchangeId { .. } => OP_EXCHANGE_ID,
            Op::CreateSession { .. } => OP_CREATE_SESSION,
            Op::DestroySession { .. } => OP_DESTROY_SESSION,
            Op::Sequence { .. } => OP_SEQUENCE,
            Op::DestroyClientid { .. } => OP_DESTROY_CLIENTID,
            Op::LayoutGet { .. } => OP_LAYOUTGET,
            Op::LayoutCommit { .. } => OP_LAYOUTCOMMIT,
            Op::LayoutReturn { .. } => OP_LAYOUTRETURN,
        }
    }
}

// -- operation results -----------------------------------------------------

/// One operation's result: status + optional XDR body.
#[derive(Clone)]
pub struct OpResult {
    pub opnum: u32,
    pub status: u32,
    pub body: Vec<u8>,
}

impl OpResult {
    pub fn ok(opnum: u32, body: Vec<u8>) -> Self {
        OpResult {
            opnum,
            status: NFS4_OK,
            body,
        }
    }

    pub fn err(opnum: u32, status: u32) -> Self {
        OpResult {
            opnum,
            status,
            body: Vec::new(),
        }
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.opnum);
        w.u32(self.status);
        // Some ops (e.g. SETATTR) have mandatory res fields after status
        // even on error (RFC 7530). Write the body whenever present.
        w.raw(&self.body);
    }
}

/// Encode a full COMPOUND response.
pub fn encode_compound(tag: &[u8], overall: u32, results: &[OpResult]) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(overall);
    w.string(tag);
    w.u32(results.len() as u32);
    for r in results {
        r.encode(&mut w);
    }
    w.into_bytes()
}

// -- attributes ------------------------------------------------------------

/// Attribute values for one file, encoded per the request mask.
pub struct AttrValues {
    pub mask: AttrMask,
    pub values: Vec<u8>, // XDR-encoded attrlist
}

/// File attributes for GETATTR/READDIR encoding.
pub struct FileAttrs {
    pub ftype: u32,
    pub size: u64,
    pub fileid: u64,
    /// The fileid of the directory entry that this object is mounted on, for the root
    /// of a filesystem. Every node must give the same number: Linux takes another one
    /// for another directory, and detaches the mount there. Otherwise `fileid`.
    pub mounted_on: u64,
    pub mode: u32,
    pub nlink: u32,
    pub fsid_major: u64,
    pub fsid_minor: u64,
    /// Wire encoding of this object's filehandle (for FATTR4_FILEHANDLE).
    pub fh: Vec<u8>,
    pub uid: u32,
    pub gid: u32,
    pub atime: u64,
    pub mtime: u64,
    pub ctime: u64,
    /// CHANGE (attr 3): another value after every change of the file.
    pub change: u64,
    /// Filesystem-level space counters (bytes).
    pub space_total: u64,
    pub space_free: u64,
    pub files_total: u64,
    pub files_free: u64,
    /// fs_locations for referrals (None = not a referral).
    pub fs_locations: Option<Place>,
}

/// Encoded as fs_locations4: `fl_root`, the path of the absent
/// filesystem on this server (Linux follows a referral only when it
/// names the directory it walked into), then (server, path) pairs.
pub type Place = (String, Vec<(String, String)>);

impl AttrValues {
    /// Encode `requested` attributes of an inode. Unknown/unset
    /// attributes are silently omitted from the returned mask.
    pub fn encode(requested: &AttrMask, a: &FileAttrs) -> Self {
        // macOS sends an empty GETATTR mask as an fh-validity probe. Returning
        // zero attrs makes xnu's nfs_loadattrcache mark the vnode type as 0
        // (VNON), which later surfaces as ESTALE on open/readdir. Treat an
        // empty mask as a request for TYPE so the vnode type stays stable.
        let empty = requested.words.iter().all(|w| *w == 0);

        // All attrs we are willing to return (for SUPPORTED_ATTRS).
        // Build the bitmap4 value from these constants.
        const SUPPORTED: &[u32] = &[
            FATTR4_SUPPORTED_ATTRS,
            FATTR4_TYPE,
            FATTR4_FH_EXPIRE_TYPE,
            FATTR4_CHANGE,
            FATTR4_SIZE,
            FATTR4_LINK_SUPPORT,
            FATTR4_SYMLINK_SUPPORT,
            FATTR4_NAMED_ATTR,
            FATTR4_FSID,
            FATTR4_UNIQUE_HANDLES,
            FATTR4_LEASE_TIME,
            FATTR4_RDATTR_ERROR,
            FATTR4_CANSETTIME,
            FATTR4_CASE_INSENSITIVE,
            FATTR4_CASE_PRESERVING,
            FATTR4_CHOWN_RESTRICTED,
            FATTR4_FILEHANDLE,
            FATTR4_FILEID,
            FATTR4_FILES_AVAIL,
            FATTR4_FILES_FREE,
            FATTR4_FILES_TOTAL,
            FATTR4_HOMOGENEOUS,
            FATTR4_MAXFILESIZE,
            FATTR4_MAXLINK,
            FATTR4_MAXNAME,
            FATTR4_MAXREAD,
            FATTR4_MAXWRITE,
            FATTR4_MODE,
            FATTR4_NUMLINKS,
            FATTR4_OWNER,
            FATTR4_OWNER_GROUP,
            FATTR4_SPACE_AVAIL,
            FATTR4_SPACE_FREE,
            FATTR4_SPACE_TOTAL,
            FATTR4_SPACE_USED,
            FATTR4_TIME_ACCESS,
            FATTR4_TIME_ACCESS_SET,
            FATTR4_TIME_METADATA,
            FATTR4_TIME_MODIFY,
            FATTR4_TIME_MODIFY_SET,
            FATTR4_MOUNTED_ON_FILEID,
            FATTR4_FS_LOCATIONS,
        ];
        // Pre-build supported_attrs bitmap4 (2 words covers attrs 0-63).
        let mut sup_words = [0u32; 2];
        for &attr in SUPPORTED {
            sup_words[(attr / 32) as usize] |= 1 << (attr % 32);
        }

        // out_mask needs 2 words for attrs 0-63 (MOUNTED_ON_FILEID=55).
        let mut out_mask = AttrMask {
            words: vec![0u32; 2],
        };
        let mut w = Writer::new();
        // Helper: record attr in mask and run body to write value bytes.
        let mut set = |attr: u32, body: &mut dyn FnMut(&mut Writer)| {
            let word = (attr / 32) as usize;
            let bit = attr % 32;
            if word < out_mask.words.len() {
                out_mask.words[word] |= 1 << bit;
            }
            body(&mut w);
        };

        // Attributes MUST be emitted in strictly increasing numeric order.

        // 0 — SUPPORTED_ATTRS (REQUIRED): value is a bitmap4
        if requested.wants(FATTR4_SUPPORTED_ATTRS) {
            set(FATTR4_SUPPORTED_ATTRS, &mut |w| {
                w.u32(sup_words.len() as u32);
                for &word in &sup_words {
                    w.u32(word);
                }
            });
        }
        // 1 — TYPE (REQUIRED)
        if empty || requested.wants(FATTR4_TYPE) {
            set(FATTR4_TYPE, &mut |w| w.u32(a.ftype));
        }
        // 2 — FH_EXPIRE_TYPE (REQUIRED): 0 = FH4_PERSISTENT (filehandles never expire)
        if requested.wants(FATTR4_FH_EXPIRE_TYPE) {
            set(FATTR4_FH_EXPIRE_TYPE, &mut |w| w.u32(0));
        }
        // 3 — CHANGE (REQUIRED)
        if requested.wants(FATTR4_CHANGE) {
            set(FATTR4_CHANGE, &mut |w| w.u64(a.change));
        }
        // 4 — SIZE
        if requested.wants(FATTR4_SIZE) {
            set(FATTR4_SIZE, &mut |w| w.u64(a.size));
        }
        // 5 — LINK_SUPPORT (REQUIRED)
        if requested.wants(FATTR4_LINK_SUPPORT) {
            set(FATTR4_LINK_SUPPORT, &mut |w| w.bool(true));
        }
        // 6 — SYMLINK_SUPPORT (REQUIRED)
        if requested.wants(FATTR4_SYMLINK_SUPPORT) {
            set(FATTR4_SYMLINK_SUPPORT, &mut |w| w.bool(true));
        }
        // 7 — NAMED_ATTR (REQUIRED): false = no named attributes
        if requested.wants(FATTR4_NAMED_ATTR) {
            set(FATTR4_NAMED_ATTR, &mut |w| w.bool(false));
        }
        // 8 — FSID (REQUIRED)
        if requested.wants(FATTR4_FSID) {
            set(FATTR4_FSID, &mut |w| {
                w.u64(a.fsid_major);
                w.u64(a.fsid_minor);
            });
        }
        // 9 — UNIQUE_HANDLES (REQUIRED): true = different files always have different FHs
        if requested.wants(FATTR4_UNIQUE_HANDLES) {
            set(FATTR4_UNIQUE_HANDLES, &mut |w| w.bool(true));
        }
        // 10 — LEASE_TIME (REQUIRED): 90 seconds (matches state::LEASE_DURATION)
        if requested.wants(FATTR4_LEASE_TIME) {
            set(FATTR4_LEASE_TIME, &mut |w| w.u32(90));
        }
        // 11 — RDATTR_ERROR (REQUIRED): no error, the attributes are here
        if requested.wants(FATTR4_RDATTR_ERROR) {
            set(FATTR4_RDATTR_ERROR, &mut |w| w.u32(NFS4_OK));
        }
        // 15 — CANSETTIME: we allow the client to set timestamps
        if requested.wants(FATTR4_CANSETTIME) {
            set(FATTR4_CANSETTIME, &mut |w| w.bool(true));
        }
        // 16 — CASE_INSENSITIVE: false (churnfs is case-sensitive)
        if requested.wants(FATTR4_CASE_INSENSITIVE) {
            set(FATTR4_CASE_INSENSITIVE, &mut |w| w.bool(false));
        }
        // 17 — CASE_PRESERVING: true
        if requested.wants(FATTR4_CASE_PRESERVING) {
            set(FATTR4_CASE_PRESERVING, &mut |w| w.bool(true));
        }
        // 18 — CHOWN_RESTRICTED: false (root can chown freely)
        if requested.wants(FATTR4_CHOWN_RESTRICTED) {
            set(FATTR4_CHOWN_RESTRICTED, &mut |w| w.bool(false));
        }
        // 19 — FILEHANDLE
        if requested.wants(FATTR4_FILEHANDLE) {
            set(FATTR4_FILEHANDLE, &mut |w| w.opaque(&a.fh));
        }
        // 20 — FILEID
        if requested.wants(FATTR4_FILEID) {
            set(FATTR4_FILEID, &mut |w| w.u64(a.fileid));
        }
        // 21 — FILES_AVAIL
        if requested.wants(FATTR4_FILES_AVAIL) {
            set(FATTR4_FILES_AVAIL, &mut |w| w.u64(a.files_free));
        }
        // 22 — FILES_FREE
        if requested.wants(FATTR4_FILES_FREE) {
            set(FATTR4_FILES_FREE, &mut |w| w.u64(a.files_free));
        }
        // 23 — FILES_TOTAL
        if requested.wants(FATTR4_FILES_TOTAL) {
            set(FATTR4_FILES_TOTAL, &mut |w| w.u64(a.files_total));
        }
        // 24 — FS_LOCATIONS (referrals)
        if requested.wants(FATTR4_FS_LOCATIONS) {
            if let Some((root, locs)) = &a.fs_locations {
                set(FATTR4_FS_LOCATIONS, &mut |w| {
                    // fs_locations4: fl_root (pathname4) + locations<>
                    let comps: Vec<&str> = root.split('/').filter(|s| !s.is_empty()).collect();
                    w.u32(comps.len() as u32);
                    for c in comps {
                        w.string(c.as_bytes());
                    }
                    w.u32(locs.len() as u32);
                    for (server, path) in locs {
                        // fs_location4: server<> + rootpath<>
                        w.u32(1);
                        w.string(server.as_bytes());
                        // rootpath: pathname4 (list of components)
                        let comps: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
                        w.u32(comps.len() as u32);
                        for c in comps {
                            w.string(c.as_bytes());
                        }
                    }
                });
            }
        }

        // 26 — HOMOGENEOUS: true (all files on this fs have the same attrs)
        if requested.wants(FATTR4_HOMOGENEOUS) {
            set(FATTR4_HOMOGENEOUS, &mut |w| w.bool(true));
        }
        // 27 — MAXFILESIZE: the limit the engine enforces
        if requested.wants(FATTR4_MAXFILESIZE) {
            set(FATTR4_MAXFILESIZE, &mut |w| {
                w.u64(churnfs_core::engine::MAX_FILE_SIZE)
            });
        }
        // 28 — MAXLINK
        if requested.wants(FATTR4_MAXLINK) {
            set(FATTR4_MAXLINK, &mut |w| w.u32(32767));
        }
        // 29 — MAXNAME
        if requested.wants(FATTR4_MAXNAME) {
            set(FATTR4_MAXNAME, &mut |w| w.u32(255));
        }
        // 30 — MAXREAD: 1 MiB
        if requested.wants(FATTR4_MAXREAD) {
            set(FATTR4_MAXREAD, &mut |w| w.u64(1 << 20));
        }
        // 31 — MAXWRITE: 1 MiB
        if requested.wants(FATTR4_MAXWRITE) {
            set(FATTR4_MAXWRITE, &mut |w| w.u64(1 << 20));
        }
        // 33 — MODE
        if requested.wants(FATTR4_MODE) {
            set(FATTR4_MODE, &mut |w| w.u32(a.mode));
        }
        // 35 — NUMLINKS (sits between MODE=33 and OWNER=36)
        if requested.wants(FATTR4_NUMLINKS) {
            set(FATTR4_NUMLINKS, &mut |w| w.u32(a.nlink));
        }
        // 36 — OWNER (as decimal uid string per RFC 7530 §5.8)
        if requested.wants(FATTR4_OWNER) {
            let s = a.uid.to_string();
            set(FATTR4_OWNER, &mut |w| w.string(s.as_bytes()));
        }
        // 37 — OWNER_GROUP
        if requested.wants(FATTR4_OWNER_GROUP) {
            let s = a.gid.to_string();
            set(FATTR4_OWNER_GROUP, &mut |w| w.string(s.as_bytes()));
        }
        // 42 — SPACE_AVAIL
        if requested.wants(FATTR4_SPACE_AVAIL) {
            set(FATTR4_SPACE_AVAIL, &mut |w| w.u64(a.space_free));
        }
        // 43 — SPACE_FREE
        if requested.wants(FATTR4_SPACE_FREE) {
            set(FATTR4_SPACE_FREE, &mut |w| w.u64(a.space_free));
        }
        // 44 — SPACE_TOTAL
        if requested.wants(FATTR4_SPACE_TOTAL) {
            set(FATTR4_SPACE_TOTAL, &mut |w| w.u64(a.space_total));
        }
        // 45 — SPACE_USED (bytes consumed by this file, rounded to block size)
        if requested.wants(FATTR4_SPACE_USED) {
            set(FATTR4_SPACE_USED, &mut |w| {
                w.u64(a.size.div_ceil(4096) * 4096)
            });
        }
        // 47 — TIME_ACCESS: nfstime4 { seconds: i64, nseconds: u32 }
        if requested.wants(FATTR4_TIME_ACCESS) {
            set(FATTR4_TIME_ACCESS, &mut |w| {
                w.i64(a.atime as i64);
                w.u32(0);
            });
        }
        // 52 — TIME_METADATA (ctime)
        if requested.wants(FATTR4_TIME_METADATA) {
            set(FATTR4_TIME_METADATA, &mut |w| {
                w.i64(a.ctime as i64);
                w.u32(0);
            });
        }
        // 53 — TIME_MODIFY (mtime)
        if requested.wants(FATTR4_TIME_MODIFY) {
            set(FATTR4_TIME_MODIFY, &mut |w| {
                w.i64(a.mtime as i64);
                w.u32(0);
            });
        }
        // 55 — MOUNTED_ON_FILEID
        if requested.wants(FATTR4_MOUNTED_ON_FILEID) {
            set(FATTR4_MOUNTED_ON_FILEID, &mut |w| w.u64(a.mounted_on));
        }
        AttrValues {
            mask: out_mask,
            values: w.into_bytes(),
        }
    }

    pub fn encode_result(&self, w: &mut Writer) {
        self.mask.encode(w);
        w.opaque(&self.values);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression test for the macOS CREATE issue: the OPEN decode was missing
    /// `seqid` and read share_access/share_deny into the wrong fields. This test
    /// constructs a wire-correct OPEN4args (per RFC 7530 §16.16 / RFC 7531) and
    /// verifies the decoder extracts all fields at the right offsets.
    #[test]
    fn open_decode_rfc7530_wire_layout() {
        let mut w = Writer::new();
        w.u32(OP_OPEN);
        w.u32(7); // seqid
        w.u32(3); // share_access: READ|WRITE
        w.u32(0); // share_deny: NONE
        w.u64(0xDEAD_BEEF_CAFE_1234); // open_owner4.clientid
        w.opaque(b"testowner"); // open_owner4.owner
        w.u32(OPEN4_CREATE); // opentype
        w.u32(UNCHECKED4); // createmode
                           // createattrs: empty fattr4 (bitmap word count=2, words=0,0, empty attrlist)
        w.u32(2);
        w.u32(0);
        w.u32(0);
        w.opaque(&[]); // empty attrlist
        w.u32(0); // claim_type CLAIM_NULL
        w.string(b"myfile"); // CLAIM_NULL: filename
        let bytes = w.into_bytes();
        let mut r = Reader::new(&bytes);
        let op = Op::decode(&mut r).unwrap();
        match op {
            Op::Open {
                seqid,
                share_access,
                share_deny,
                clientid,
                ref owner,
                opentype,
                createmode,
                ref filename,
                ..
            } => {
                assert_eq!(seqid, 7);
                assert_eq!(share_access, 3);
                assert_eq!(share_deny, 0);
                assert_eq!(clientid, 0xDEAD_BEEF_CAFE_1234);
                assert_eq!(owner, b"testowner");
                assert_eq!(opentype, OPEN4_CREATE);
                assert_eq!(createmode, UNCHECKED4);
                assert_eq!(filename, b"myfile");
            }
            _ => panic!("wrong op: {op:?}"),
        }
        assert!(r.is_empty(), "leftover bytes after OPEN decode");
    }

    /// What the state ID names gets a new lease, see `Session::keep_client`.
    #[test]
    fn reads_and_writes_keep_their_state_id() {
        let sent = StateId {
            seqid: 7,
            other: *b"twelve bytes",
        };
        let decoded = |opnum, rest: &dyn Fn(&mut Writer)| {
            let mut w = Writer::new();
            w.u32(opnum);
            sent.encode(&mut w);
            rest(&mut w);
            let bytes = w.into_bytes();
            let mut r = Reader::new(&bytes);
            let op = Op::decode(&mut r).unwrap();
            assert!(r.is_empty(), "{op:?}");
            op
        };
        let read = decoded(OP_READ, &|w| {
            w.u64(5);
            w.u32(6);
        });
        let Op::Read {
            stateid,
            offset: 5,
            count: 6,
        } = read
        else {
            panic!("{read:?}")
        };
        assert_eq!(stateid, sent);
        let write = decoded(OP_WRITE, &|w| {
            w.u64(5);
            w.u32(FILE_SYNC4);
            w.opaque(b"data");
        });
        let Op::Write {
            stateid,
            offset: 5,
            stable: FILE_SYNC4,
            data,
        } = write
        else {
            panic!("{write:?}")
        };
        assert_eq!((stateid, &data[..]), (sent.clone(), &b"data"[..]));
        let setattr = decoded(OP_SETATTR, &|w| {
            w.u32(1);
            w.u32(1 << FATTR4_SIZE);
            w.opaque(&9u64.to_be_bytes());
        });
        let Op::SetAttr { stateid, attrs } = setattr else {
            panic!("{setattr:?}")
        };
        assert_eq!((stateid, attrs.len()), (sent.clone(), 1));
    }

    #[test]
    fn filehandle_roundtrip() {
        let fh = FileHandle {
            fs_uuid: [7u8; 16],
            inode: 42,
            gen: 3,
        };
        let mut w = Writer::new();
        fh.encode(&mut w);
        let bytes = w.into_bytes();
        let mut r = Reader::new(&bytes);
        assert_eq!(FileHandle::decode(&mut r).unwrap(), fh);
    }

    #[test]
    fn test_lock_decode() {
        let mut w = Writer::new();
        w.u32(OP_LOCK);
        w.u32(2); // WRITE_LT
        w.bool(false); // reclaim
        w.u64(0); // offset
        w.u64(1000); // length
        w.bool(true); // new_lock_owner
        w.u32(0); // open seqid
        w.u32(0);
        w.opaque_fixed(&[1u8; 12]);
        w.u32(0); // lock seqid
        w.u64(1); // lock_owner clientid
        w.opaque(b"owner1");
        let bytes = w.into_bytes();
        let mut r = Reader::new(&bytes);
        let op = Op::decode(&mut r).unwrap();
        match op {
            Op::Lock {
                locktype,
                offset,
                length,
                ..
            } => {
                assert_eq!(locktype, 2);
                assert_eq!(offset, 0);
                assert_eq!(length, 1000);
            }
            _ => panic!("wrong op: {op:?}"),
        }
    }

    fn test_attrs() -> FileAttrs {
        FileAttrs {
            ftype: NF4DIR,
            size: 1234,
            fileid: 7,
            mounted_on: 7,
            mode: 0o755,
            nlink: 3,
            fsid_major: 0x1111_2222_3333_4444,
            fsid_minor: 0x5555_6666_7777_8888,
            fh: vec![0xAA; 32],
            uid: 1000,
            gid: 1000,
            atime: 111,
            mtime: 222,
            ctime: 333,
            change: 333,
            space_total: 64 * 1024 * 1024,
            space_free: 32 * 1024 * 1024,
            files_total: 4096,
            files_free: 2048,
            fs_locations: None,
        }
    }

    fn req_mask(attrs: &[u32]) -> AttrMask {
        let mut m = AttrMask { words: vec![0, 0] };
        for &a in attrs {
            m.words[(a / 32) as usize] |= 1 << (a % 32);
        }
        m
    }

    /// Regression test for the macOS mount failure ("RPC struct is bad"):
    /// FATTR4_NUMLINKS is 35, bit 5 is FATTR4_LINK_SUPPORT (bool). The old
    /// code had NUMLINKS=5 and wrote the link count into the LINK_SUPPORT
    /// slot, which strict clients reject (bool must be 0/1).
    #[test]
    fn link_support_and_numlinks_slots() {
        let av = AttrValues::encode(
            &req_mask(&[
                FATTR4_LINK_SUPPORT,
                FATTR4_FILEID,
                FATTR4_MODE,
                FATTR4_NUMLINKS,
            ]),
            &test_attrs(),
        );
        assert!(av.mask.wants(FATTR4_LINK_SUPPORT));
        assert!(av.mask.wants(FATTR4_NUMLINKS));
        let mut r = Reader::new(&av.values);
        // Attrs in increasing number order: 5, 20, 33, 35.
        assert_eq!(r.u32().unwrap(), 1); // LINK_SUPPORT = true
        assert_eq!(r.u64().unwrap(), 7); // FILEID
        assert_eq!(r.u32().unwrap(), 0o755); // MODE
        assert_eq!(r.u32().unwrap(), 3); // NUMLINKS = nlink
        assert!(r.is_empty());
    }

    /// Attr values must be in increasing attribute-number order (RFC 7530 §5.5).
    #[test]
    fn time_attrs_in_numeric_order() {
        let av = AttrValues::encode(
            &req_mask(&[FATTR4_TIME_ACCESS, FATTR4_TIME_METADATA, FATTR4_TIME_MODIFY]),
            &test_attrs(),
        );
        let mut r = Reader::new(&av.values);
        assert_eq!(r.i64().unwrap(), 111); // TIME_ACCESS
        assert_eq!(r.u32().unwrap(), 0);
        assert_eq!(r.i64().unwrap(), 333); // TIME_METADATA
        assert_eq!(r.u32().unwrap(), 0);
        assert_eq!(r.i64().unwrap(), 222); // TIME_MODIFY
        assert_eq!(r.u32().unwrap(), 0);
        assert!(r.is_empty());
    }

    /// FSID (attr 8) is a REQUIRED attribute; it must be returned when
    /// requested and sit between LINK_SUPPORT(5) and FILEID(20) on the wire.
    #[test]
    fn fsid_returned_in_order() {
        let av = AttrValues::encode(
            &req_mask(&[FATTR4_LINK_SUPPORT, FATTR4_FSID, FATTR4_FILEID]),
            &test_attrs(),
        );
        assert!(av.mask.wants(FATTR4_FSID));
        let mut r = Reader::new(&av.values);
        assert_eq!(r.u32().unwrap(), 1); // LINK_SUPPORT
        assert_eq!(r.u64().unwrap(), 0x1111_2222_3333_4444); // FSID major
        assert_eq!(r.u64().unwrap(), 0x5555_6666_7777_8888); // FSID minor
        assert_eq!(r.u64().unwrap(), 7); // FILEID
        assert!(r.is_empty());
    }

    /// macOS's mount probe requires FATTR4_FILEHANDLE in the GETATTR reply
    /// (xnu returns EBADRPC without it); it sits between FSID(8) and
    /// FILEID(20) on the wire.
    #[test]
    fn filehandle_returned_in_order() {
        let av = AttrValues::encode(
            &req_mask(&[FATTR4_FSID, FATTR4_FILEHANDLE, FATTR4_FILEID]),
            &test_attrs(),
        );
        assert!(av.mask.wants(FATTR4_FILEHANDLE));
        let mut r = Reader::new(&av.values);
        assert_eq!(r.u64().unwrap(), 0x1111_2222_3333_4444); // FSID major
        assert_eq!(r.u64().unwrap(), 0x5555_6666_7777_8888); // FSID minor
        let fh = r.opaque().unwrap();
        assert_eq!(fh, &[0xAA; 32]); // FILEHANDLE
        assert_eq!(r.u64().unwrap(), 7); // FILEID
        assert!(r.is_empty());
    }

    #[test]
    fn attr_mask_wants() {
        let mask = AttrMask {
            words: vec![(1 << 1) | (1 << 4), 1 << (33 - 32)],
        };
        assert!(mask.wants(FATTR4_TYPE));
        assert!(mask.wants(FATTR4_SIZE));
        assert!(mask.wants(FATTR4_MODE));
        assert!(!mask.wants(FATTR4_FILEID));
    }
}
