//! Protocol constant regression tests. The expected values are the literal
//! numbers from RFC 7530 (NFSv4.0) and RFC 5661 (NFSv4.1), never another
//! constant.

use churnfs_nfs::nfs4::*;

/// Every NFSv4.0 error constant (RFC 7530 §13.1).
#[test]
fn error_codes_match_rfc() {
    assert_eq!(NFS4_OK, 0);
    assert_eq!(NFS4ERR_PERM, 1);
    assert_eq!(NFS4ERR_NOENT, 2);
    assert_eq!(NFS4ERR_IO, 5);
    assert_eq!(NFS4ERR_ACCESS, 13);
    assert_eq!(NFS4ERR_EXIST, 17);
    assert_eq!(NFS4ERR_XDEV, 18);
    assert_eq!(NFS4ERR_NOTDIR, 20);
    assert_eq!(NFS4ERR_ISDIR, 21);
    assert_eq!(NFS4ERR_INVAL, 22);
    assert_eq!(NFS4ERR_NOSPC, 28);
    assert_eq!(NFS4ERR_ROFS, 30);
    assert_eq!(NFS4ERR_NAMETOOLONG, 63);
    assert_eq!(NFS4ERR_DQUOT, 69);
    assert_eq!(NFS4ERR_STALE, 70);
    assert_eq!(NFS4ERR_BADHANDLE, 10001);
    assert_eq!(NFS4ERR_BAD_COOKIE, 10003);
    assert_eq!(NFS4ERR_NOTSUPP, 10004);
    assert_eq!(NFS4ERR_TOOSMALL, 10005);
    assert_eq!(NFS4ERR_SERVERFAULT, 10006);
    assert_eq!(NFS4ERR_BADTYPE, 10007);
    assert_eq!(NFS4ERR_DELAY, 10008);
    assert_eq!(NFS4ERR_DENIED, 10010);
    assert_eq!(NFS4ERR_EXPIRED, 10011);
    assert_eq!(NFS4ERR_LOCKED, 10012);
    assert_eq!(NFS4ERR_GRACE, 10013);
    assert_eq!(NFS4ERR_SHARE_DENIED, 10015);
    assert_eq!(NFS4ERR_CLID_INUSE, 10017);
    assert_eq!(NFS4ERR_RESOURCE, 10018);
    assert_eq!(NFS4ERR_MOVED, 10019);
    assert_eq!(NFS4ERR_NOFILEHANDLE, 10020);
    assert_eq!(NFS4ERR_MINOR_VERS_MISMATCH, 10021);
    assert_eq!(NFS4ERR_STALE_CLIENTID, 10022);
    assert_eq!(NFS4ERR_STALE_STATEID, 10023);
    assert_eq!(NFS4ERR_BAD_STATEID, 10025);
    assert_eq!(NFS4ERR_BAD_SEQID, 10026);
    assert_eq!(NFS4ERR_RESTOREFH, 10030);
    assert_eq!(NFS4ERR_ATTRNOTSUPP, 10032);
    assert_eq!(NFS4ERR_NO_GRACE, 10033);
    assert_eq!(NFS4ERR_RECLAIM_BAD, 10034);
    assert_eq!(NFS4ERR_BADXDR, 10036);
    assert_eq!(NFS4ERR_LOCKS_HELD, 10037);
    assert_eq!(NFS4ERR_OPENMODE, 10038);
    assert_eq!(NFS4ERR_BADOWNER, 10039);
    assert_eq!(NFS4ERR_BADNAME, 10041);
    assert_eq!(NFS4ERR_OP_ILLEGAL, 10044);
}

/// NFSv4.1 session and layout error codes (RFC 5661 §15.1).
#[test]
fn v41_error_codes_match_rfc() {
    assert_eq!(NFS4ERR_BADSESSION, 10052);
    assert_eq!(NFS4ERR_BADSLOT, 10053);
    assert_eq!(NFS4ERR_RECALLCONFLICT, 10061);
    assert_eq!(NFS4ERR_UNKNOWN_LAYOUTTYPE, 10062);
    assert_eq!(NFS4ERR_SEQ_MISORDERED, 10063);
}

#[test]
fn op_codes_match_rfc() {
    assert_eq!(OP_ACCESS, 3);
    assert_eq!(OP_CLOSE, 4);
    assert_eq!(OP_COMMIT, 5);
    assert_eq!(OP_CREATE, 6);
    assert_eq!(OP_DELEGPURGE, 7);
    assert_eq!(OP_DELEGRETURN, 8);
    assert_eq!(OP_GETATTR, 9);
    assert_eq!(OP_GETFH, 10);
    assert_eq!(OP_LINK, 11);
    assert_eq!(OP_LOCK, 12);
    assert_eq!(OP_LOCKT, 13);
    assert_eq!(OP_LOCKU, 14);
    assert_eq!(OP_LOOKUP, 15);
    assert_eq!(OP_LOOKUPP, 16);
    assert_eq!(OP_NVERIFY, 17);
    assert_eq!(OP_OPEN, 18);
    assert_eq!(OP_OPENATTR, 19);
    assert_eq!(OP_OPEN_CONFIRM, 20);
    assert_eq!(OP_OPEN_DOWNGRADE, 21);
    assert_eq!(OP_PUTFH, 22);
    assert_eq!(OP_PUTPUBFH, 23);
    assert_eq!(OP_PUTROOTFH, 24);
    assert_eq!(OP_READ, 25);
    assert_eq!(OP_READDIR, 26);
    assert_eq!(OP_REMOVE, 28);
    assert_eq!(OP_RENAME, 29);
    assert_eq!(OP_RENEW, 30);
    assert_eq!(OP_RESTOREFH, 31);
    assert_eq!(OP_SAVEFH, 32);
    assert_eq!(OP_SECINFO, 33);
    assert_eq!(OP_SETATTR, 34);
    assert_eq!(OP_SETCLIENTID, 35);
    assert_eq!(OP_SETCLIENTID_CONFIRM, 36);
    assert_eq!(OP_VERIFY, 37);
    assert_eq!(OP_WRITE, 38);
    assert_eq!(OP_RELEASE_LOCKOWNER, 39);
    assert_eq!(OP_ILLEGAL, 10044);
}

/// NFSv4.1 session and pNFS operations (RFC 5661 §18).
#[test]
fn v41_op_codes_match_rfc() {
    assert_eq!(OP_EXCHANGE_ID, 42);
    assert_eq!(OP_CREATE_SESSION, 43);
    assert_eq!(OP_DESTROY_SESSION, 44);
    assert_eq!(OP_LAYOUTCOMMIT, 49);
    assert_eq!(OP_LAYOUTGET, 50);
    assert_eq!(OP_LAYOUTRETURN, 51);
    assert_eq!(OP_SEQUENCE, 53);
    assert_eq!(OP_DESTROY_CLIENTID, 57);
}
