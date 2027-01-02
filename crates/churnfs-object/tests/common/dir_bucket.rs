//! A store in a directory, which several processes of this machine can use at
//! once. A process may be killed at any time: an object is there as a whole, or
//! not at all.

use std::fs::{self, File};
use std::io;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

use churnfs_object::{Bucket, CreateError, ETag, Fetched, ObjectMeta, ReplaceError};

pub struct DirBucket {
    dir: PathBuf,
}

/// The name of the file for `key`. Sorts as the key does.
fn file_of(key: &str) -> String {
    key.bytes().map(|b| format!("{b:02x}")).collect()
}

fn key_of(file: &str) -> Option<String> {
    let byte = |i| u8::from_str_radix(file.get(i..i + 2)?, 16).ok();
    let bytes: Option<Vec<u8>> = (0..file.len()).step_by(2).map(byte).collect();
    String::from_utf8(bytes?).ok()
}

fn etag_of(data: &[u8]) -> ETag {
    use std::hash::{DefaultHasher, Hasher};
    let mut h = DefaultHasher::new();
    h.write(data);
    ETag::new(format!("{:x}-{:016x}", data.len(), h.finish()))
}

impl DirBucket {
    pub fn new(dir: &Path) -> Self {
        fs::create_dir_all(dir.join("objects")).unwrap();
        fs::create_dir_all(dir.join("new")).unwrap();
        File::create(dir.join("lock")).unwrap();
        Self { dir: dir.into() }
    }

    /// The lock of all writes, until it is dropped.
    fn lock(&self) -> io::Result<File> {
        let f = File::open(self.dir.join("lock"))?;
        // SAFETY: a plain call with a descriptor that is open.
        match unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } {
            0 => Ok(f),
            _ => Err(io::Error::last_os_error()),
        }
    }

    fn path(&self, key: &str) -> PathBuf {
        // A name of a file has at most 255 bytes.
        let name = file_of(key);
        assert!(name.len() <= 250, "{key} is too long");
        self.dir.join("objects").join(name)
    }

    fn store(&self, key: &str, data: &[u8]) -> io::Result<ETag> {
        let new = self.dir.join("new").join(std::process::id().to_string());
        fs::write(&new, data)?;
        fs::rename(&new, self.path(key))?;
        Ok(etag_of(data))
    }
}

impl Bucket for DirBucket {
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        match fs::read(self.path(key)) {
            Ok(data) => Ok(Some(data)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> io::Result<Option<Vec<u8>>> {
        let found = self.get(key)?;
        Ok(found.map(|d| d[start as usize..(start + len) as usize].to_vec()))
    }

    fn list_after(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<String>> {
        let prefix = format!("{}/", dir.trim_end_matches('/'));
        let mut keys = Vec::new();
        for entry in fs::read_dir(self.dir.join("objects"))? {
            let name = entry?.file_name();
            let key = key_of(name.to_str().unwrap()).unwrap();
            if key.starts_with(&prefix) && after.is_none_or(|a| key.as_str() > a) {
                keys.push(key);
            }
        }
        keys.sort();
        Ok(keys)
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        match fs::remove_file(self.path(key)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    fn head(&self, key: &str) -> io::Result<Option<ObjectMeta>> {
        let found = self.get(key)?;
        Ok(found.map(|d| ObjectMeta {
            etag: etag_of(&d),
            size: d.len() as u64,
        }))
    }

    fn list_meta(&self, dir: &str, after: Option<&str>) -> io::Result<Vec<(String, ObjectMeta)>> {
        let mut out = Vec::new();
        for key in self.list_after(dir, after)? {
            if let Some(meta) = self.head(&key)? {
                out.push((key, meta));
            }
        }
        Ok(out)
    }

    fn get_if_changed(&self, key: &str, known: Option<&ETag>) -> io::Result<Fetched> {
        let Some(data) = self.get(key)? else {
            return Ok(Fetched::Missing);
        };
        let etag = etag_of(&data);
        Ok(match known == Some(&etag) {
            true => Fetched::Unchanged,
            false => Fetched::Object { data, etag },
        })
    }

    fn put_create_etag(&self, key: &str, data: Vec<u8>) -> Result<ETag, CreateError> {
        let _one = self.lock()?;
        if self.path(key).exists() {
            return Err(CreateError::Exists);
        }
        Ok(self.store(key, &data)?)
    }

    fn put_etag(&self, key: &str, data: Vec<u8>) -> io::Result<ETag> {
        let _one = self.lock()?;
        self.store(key, &data)
    }

    fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        expected: &ETag,
    ) -> Result<ETag, ReplaceError> {
        let _one = self.lock().map_err(ReplaceError::Io)?;
        let now = self.get(key).map_err(ReplaceError::Io)?;
        if now.map(|d| etag_of(&d)).as_ref() != Some(expected) {
            return Err(ReplaceError::Stale);
        }
        self.store(key, &data).map_err(ReplaceError::Io)
    }
}
