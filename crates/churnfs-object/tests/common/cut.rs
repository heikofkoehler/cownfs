//! A store that a process loses after a number of requests, as if it was killed
//! there.

use std::sync::{Arc, Mutex};

use churnfs_object::{Bucket, CreateError, ETag, Fetched, ObjectMeta, ReplaceError};

/// Every request after the first `left` fails.
pub struct Cut {
    inner: Arc<dyn Bucket>,
    left: Mutex<u64>,
}

impl Cut {
    pub fn new(inner: &Arc<dyn Bucket>, left: u64) -> Arc<Cut> {
        Arc::new(Cut {
            inner: Arc::clone(inner),
            left: Mutex::new(left),
        })
    }

    pub fn left(&self) -> u64 {
        *self.left.lock().unwrap()
    }

    pub fn set_left(&self, left: u64) {
        *self.left.lock().unwrap() = left;
    }

    fn next(&self) -> std::io::Result<&dyn Bucket> {
        let mut left = self.left.lock().unwrap();
        if *left == 0 {
            return Err(std::io::Error::other("this process is dead"));
        }
        *left -= 1;
        Ok(self.inner.as_ref())
    }
}

impl Bucket for Cut {
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        self.next()?.get(key)
    }
    fn get_range(&self, key: &str, start: u64, len: u64) -> std::io::Result<Option<Vec<u8>>> {
        self.next()?.get_range(key, start, len)
    }
    fn list_after(&self, dir: &str, after: Option<&str>) -> std::io::Result<Vec<String>> {
        self.next()?.list_after(dir, after)
    }
    fn delete(&self, key: &str) -> std::io::Result<()> {
        self.next()?.delete(key)
    }
    fn head(&self, key: &str) -> std::io::Result<Option<ObjectMeta>> {
        self.next()?.head(key)
    }
    fn list_meta(
        &self,
        dir: &str,
        after: Option<&str>,
    ) -> std::io::Result<Vec<(String, ObjectMeta)>> {
        self.next()?.list_meta(dir, after)
    }
    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> std::io::Result<Fetched> {
        self.next()?.get_if_changed(key, known)
    }
    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        self.next()?.put_create_etag(key, data)
    }
    fn put_etag(&self, key: &str, data: Vec<u8>) -> std::io::Result<ETag> {
        self.next()?.put_etag(key, data)
    }
    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        let inner = self.next().map_err(ReplaceError::Io)?;
        inner.put_if_match(key, data, expected)
    }
}
