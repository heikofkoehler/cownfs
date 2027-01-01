//! An S3 server that takes every write and ignores what its headers ask for.
//! It keeps nothing.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

/// Its address, and the first line of each request so far.
pub fn start() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::<Mutex<Vec<String>>>::default();
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for (n, conn) in listener.incoming().enumerate() {
            let mut conn = conn.unwrap();
            let mut input = BufReader::new(&conn);
            let (mut lines, mut body) = (Vec::new(), 0);
            loop {
                let mut line = String::new();
                input.read_line(&mut line).unwrap();
                let line = line.trim_end().to_ascii_lowercase();
                if line.is_empty() {
                    break;
                }
                if let Some(len) = line.strip_prefix("content-length:") {
                    body = len.trim().parse().unwrap();
                }
                lines.push(line);
            }
            input.read_exact(&mut vec![0; body]).unwrap();
            let Some(first) = lines.first().cloned() else {
                continue;
            };
            let (status, answer) = match first.split(' ').next().unwrap() {
                "put" => ("200 OK", ""),
                "delete" => ("204 No Content", ""),
                _ if first.contains("list-type") => ("200 OK", "<ListBucketResult/>"),
                _ => ("404 Not Found", ""),
            };
            log.lock().unwrap().push(first);
            let _ = write!(
                conn,
                "HTTP/1.1 {status}\r\nETag: \"{n}\"\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{answer}",
                answer.len()
            );
        }
    });
    (url, seen)
}
