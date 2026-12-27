use crate::{Error, Result};
use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::TempDir;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Metrics {
    pub heads: u64,
    pub gets: u64,
    pub retries: u64,
    pub fetched: u64,
    pub written: u64,
    pub metadata: u64,
    pub copies: u64,
    pub failed_writes: u64,
    pub reused_strips: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    PartialWrite,
    BeforePublish,
    ReadOnce,
    ReadAlways,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub(crate) struct Object {
    pub id: u64,
    pub len: u64,
}

pub(crate) struct FilePin {
    pub object: Object,
    pub path: PathBuf,
    _root: Arc<TempDir>,
}

impl Drop for FilePin {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(crate) struct Store {
    root: Arc<TempDir>,
    next: u64,
    pub metrics: Metrics,
    pub fault: Option<Fault>,
}

impl Store {
    pub fn new() -> Result<Self> {
        Ok(Self {
            root: Arc::new(tempfile::tempdir()?),
            next: 1,
            metrics: Metrics::default(),
            fault: None,
        })
    }

    pub fn put(&mut self, bytes: &[u8], metadata: bool) -> Result<Arc<FilePin>> {
        let id = self.next;
        self.next = self.next.checked_add(1).ok_or(Error::Overflow)?;
        let path = self.root.path().join(format!("{id}.obj"));
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        let pin = Arc::new(FilePin {
            object: Object {
                id,
                len: bytes.len() as u64,
            },
            path,
            _root: self.root.clone(),
        });
        let partial = self.fault == Some(Fault::PartialWrite);
        let bytes = if partial {
            &bytes[..bytes.len() / 2]
        } else {
            bytes
        };
        let mut remaining = bytes;
        while !remaining.is_empty() {
            let n = file.write(remaining)?;
            if n == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into());
            }
            self.metrics.written += n as u64;
            if metadata {
                self.metrics.metadata += n as u64;
            }
            remaining = &remaining[n..];
        }
        if partial {
            self.fault = None;
            return Err(Error::Injected("partial object"));
        }
        file.sync_data()?;
        Ok(pin)
    }

    /// One conditional range GET. The simulator checks the immutable object's
    /// generation and extent before delivering bytes. No separate HEAD is needed.
    pub fn range(
        &mut self,
        pin: &FilePin,
        expected: Object,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        self.metrics.gets += 1;
        if self.fault == Some(Fault::ReadOnce) {
            self.fault = None;
            self.metrics.retries += 1;
            self.metrics.gets += 1;
        }
        if self.fault == Some(Fault::ReadAlways) {
            self.metrics.retries += 1;
            self.metrics.gets += 1;
            return Err(Error::Injected("range GET"));
        }
        let mut file = File::open(&pin.path)?;
        if pin.object.id != expected.id
            || file.metadata()?.len() != expected.len
            || offset
                .checked_add(len as u64)
                .is_none_or(|end| end > expected.len)
        {
            return Err(Error::Corrupt);
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes)?;
        self.metrics.fetched += len as u64;
        Ok(bytes)
    }
}
