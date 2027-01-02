//! Calls on the admin port of a server, by another node or a tool. Plain HTTP.

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

/// Marks a call that another node passed on. Whoever gets one answers it
/// itself, or says [`NOT_HERE`].
pub const FORWARDED: &str = "X-Churnfs-Forwarded";

/// The status for a forwarded call about a volume that is not served there.
pub const NOT_HERE: u16 = 421;

const MAX_ANSWER: u64 = 1 << 20;
const CONNECT_LIMIT: Duration = Duration::from_secs(5);

/// POST `path`, which may have a query, to the admin port at `addr`. Returns
/// the status and the text. An error says nothing about what the server did.
pub fn post(
    addr: &str,
    path: &str,
    token: Option<&str>,
    forwarded: bool,
    until: Instant,
) -> io::Result<(u16, String)> {
    let mut s = connect(addr, until)?;
    let mut request = format!("POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\n");
    if let Some(token) = token {
        request += &format!("Authorization: Bearer {token}\r\n");
    }
    if forwarded {
        request += &format!("{FORWARDED}: 1\r\n");
    }
    request += "\r\n";
    s.set_write_timeout(Some(left(until)?))?;
    s.write_all(request.as_bytes())?;
    let mut answer = Vec::new();
    let mut buf = [0; 8192];
    loop {
        s.set_read_timeout(Some(left(until)?))?;
        match s.read(&mut buf) {
            Ok(0) => return parse(&answer),
            Ok(n) => answer.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            // The clock of the socket and that of `until` differ a little.
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Err(too_slow()),
            Err(e) => return Err(e),
        }
        if answer.len() as u64 > MAX_ANSWER {
            return Err(invalid("the answer is too long"));
        }
    }
}

fn connect(addr: &str, until: Instant) -> io::Result<TcpStream> {
    let mut last = io::Error::new(io::ErrorKind::NotFound, "the name has no address");
    for a in addr.to_socket_addrs()? {
        match TcpStream::connect_timeout(&a, left(until)?.min(CONNECT_LIMIT)) {
            Ok(s) => return Ok(s),
            Err(e) => last = e,
        }
    }
    Err(last)
}

fn left(until: Instant) -> io::Result<Duration> {
    let left = until.saturating_duration_since(Instant::now());
    match left.is_zero() {
        true => Err(too_slow()),
        false => Ok(left),
    }
}

fn too_slow() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "no answer in time")
}

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}

/// The status and the whole body. A part of one is an error.
fn parse(answer: &[u8]) -> io::Result<(u16, String)> {
    let cut = || io::Error::new(io::ErrorKind::UnexpectedEof, "the answer is cut off");
    let text = std::str::from_utf8(answer).map_err(|_| invalid("the answer is not text"))?;
    let (head, body) = text.split_once("\r\n\r\n").ok_or_else(cut)?;
    let mut lines = head.split("\r\n");
    let status = lines.next().and_then(|l| l.strip_prefix("HTTP/1.1 "));
    let status = status.and_then(|l| l.get(..3)?.parse().ok());
    let status = status.ok_or_else(|| invalid("this is not an admin port"))?;
    let length = lines
        .filter_map(|l| l.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, n)| n.trim().parse::<usize>().ok());
    match length {
        Some(n) if body.len() == n => Ok((status, body.to_string())),
        _ => Err(cut()),
    }
}

/// `text` for a query or a list: everything but letters, digits and `-._~` as
/// `%` and two hex digits.
pub fn encode(text: &[u8]) -> String {
    let mut out = String::new();
    for &b in text {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out += &format!("%{b:02X}"),
        }
    }
    out
}

/// What [`encode`] made of it. A plus sign is one. None: a `%` without two hex
/// digits.
pub fn decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut rest = text.as_bytes();
    while let [first, more @ ..] = rest {
        rest = more;
        if *first != b'%' {
            out.push(*first);
            continue;
        }
        let digit = |i: usize| (*more.get(i)? as char).to_digit(16);
        out.push((digit(0)? * 16 + digit(1)?) as u8);
        rest = &more[2..];
    }
    Some(out)
}

/// The admin token in the file at `path`. Errors never show the token.
pub fn read_token(path: &str) -> Result<String, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("cannot read {path}: {e}"))?;
    let token = text.trim();
    if token.is_empty() {
        return Err(format!("{path} holds no token"));
    }
    if !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(format!(
            "the token in {path} may hold only printable ASCII characters and no spaces"
        ));
    }
    Ok(token.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_survives_a_query() {
        let all: Vec<u8> = (0..=255).collect();
        let text = encode(&all);
        assert!(text.bytes().all(|b| b.is_ascii_graphic()));
        assert!(!text.contains(['&', '=', '+', '/', '?', '#']));
        assert_eq!(decode(&text).unwrap(), all);
        assert_eq!(decode("a+b%2f%2F").unwrap(), b"a+b//");
        for bad in ["%", "%a", "x%", "%g0", "%+1", "%%41"] {
            assert_eq!(decode(bad), None, "{bad}");
        }
    }

    #[test]
    fn half_an_answer_is_none() {
        let whole = b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 6\r\n\r\nagain\n";
        assert_eq!(parse(whole).unwrap(), (503, "again\n".to_string()));
        for end in 0..whole.len() {
            assert!(parse(&whole[..end]).is_err(), "{end}");
        }
        assert!(parse(b"SSH-2.0-x\r\n\r\n").is_err());
    }
}
