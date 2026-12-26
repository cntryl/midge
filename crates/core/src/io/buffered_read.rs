//! Bounded read-ahead over a stable read-only file handle.

use super::{FsError, FsResult, ReadFile};
use bytes::{Bytes, BytesMut};

#[derive(Default)]
struct ReadWindow {
    offset: u64,
    bytes: Bytes,
}

pub struct BufferedReadFile<'a> {
    inner: Box<dyn ReadFile + 'a>,
    file_len: u64,
    range_buffer_bytes: usize,
    window: parking_lot::Mutex<ReadWindow>,
}

impl<'a> BufferedReadFile<'a> {
    pub fn new(inner: Box<dyn ReadFile + 'a>, range_buffer_bytes: usize) -> FsResult<Self> {
        if range_buffer_bytes == 0 {
            return Err(FsError::Io("read window must be positive".into()));
        }
        let file_len = inner.len()?;
        Ok(Self {
            inner,
            file_len,
            range_buffer_bytes,
            window: parking_lot::Mutex::new(ReadWindow::default()),
        })
    }

    fn window_slice(&self, offset: u64, remaining: usize) -> FsResult<Bytes> {
        let window_size = self.range_buffer_bytes as u64;
        let aligned_offset = (offset / window_size) * window_size;
        let mut window = self.window.lock();
        if window.bytes.is_empty() || window.offset != aligned_offset {
            let length = window_size.min(self.file_len - aligned_offset);
            let bytes = self.inner.read_at(aligned_offset, length)?;
            if bytes.len() as u64 != length {
                return Err(FsError::Corruption(
                    "immutable source returned a short immutable range".into(),
                ));
            }
            *window = ReadWindow {
                offset: aligned_offset,
                bytes,
            };
        }
        let start = usize::try_from(offset - window.offset)
            .map_err(|_| FsError::Io("file read offset exceeds addressable memory".into()))?;
        let length = remaining.min(window.bytes.len() - start);
        Ok(window.bytes.slice(start..start + length))
    }
}

impl ReadFile for BufferedReadFile<'_> {
    fn read_at(&self, offset: u64, length: u64) -> FsResult<Bytes> {
        let length = usize::try_from(length.min(self.file_len.saturating_sub(offset)))
            .map_err(|_| FsError::Io("file read exceeds addressable memory".into()))?;
        if length == 0 {
            return Ok(Bytes::new());
        }
        let first = self.window_slice(offset, length)?;
        if first.len() == length {
            return Ok(first);
        }
        // The caller owns its bounded frame buffer. Independently cap each
        // provider request and the retained read-ahead window.
        let mut output = BytesMut::with_capacity(length);
        output.extend_from_slice(&first);
        while output.len() < length {
            let next = self.window_slice(offset + output.len() as u64, length - output.len())?;
            output.extend_from_slice(&next);
        }
        Ok(output.freeze())
    }

    fn len(&self) -> FsResult<u64> {
        Ok(self.file_len)
    }

    fn has_read_ahead(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    type RecordedCalls = Arc<Mutex<Vec<(u64, u64)>>>;

    struct RecordingReadFile {
        bytes: Bytes,
        calls: RecordedCalls,
        short_reads: bool,
        fail_at: Option<u64>,
        fail_len: bool,
    }

    impl ReadFile for RecordingReadFile {
        fn read_at(&self, offset: u64, length: u64) -> FsResult<Bytes> {
            self.calls.lock().unwrap().push((offset, length));
            if self.fail_at == Some(offset) {
                return Err(FsError::Unavailable("range unavailable".into()));
            }

            let start = usize::try_from(offset)
                .map_err(|_| FsError::Io("test offset is not addressable".into()))?;
            let length = usize::try_from(length)
                .map_err(|_| FsError::Io("test range is not addressable".into()))?;
            let available = self.bytes.len().saturating_sub(start).min(length);
            let returned = if self.short_reads && available > 0 {
                available - 1
            } else {
                available
            };
            Ok(self.bytes.slice(start..start + returned))
        }

        fn len(&self) -> FsResult<u64> {
            if self.fail_len {
                return Err(FsError::Io("length unavailable".into()));
            }
            Ok(self.bytes.len() as u64)
        }
    }

    fn recording_file(bytes: &'static [u8]) -> (RecordingReadFile, RecordedCalls) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        (
            RecordingReadFile {
                bytes: Bytes::from_static(bytes),
                calls: Arc::clone(&calls),
                short_reads: false,
                fail_at: None,
                fail_len: false,
            },
            calls,
        )
    }

    #[test]
    fn should_reuse_aligned_windows_when_reads_cross_window_boundaries() {
        // Arrange
        let (inner, calls) = recording_file(b"abcdefghijkl");
        let buffered = BufferedReadFile::new(Box::new(inner), 4).unwrap();

        // Act
        let spanning = buffered.read_at(2, 8).unwrap();
        let repeated = buffered.read_at(9, 2).unwrap();

        // Assert
        assert_eq!(spanning, Bytes::from_static(b"cdefghij"));
        assert_eq!(repeated, Bytes::from_static(b"jk"));
        assert_eq!(*calls.lock().unwrap(), vec![(0, 4), (4, 4), (8, 4)]);
    }

    #[test]
    fn should_clip_reads_at_eof_without_requesting_empty_ranges() {
        // Arrange
        let (inner, calls) = recording_file(b"abcdefghij");
        let buffered = BufferedReadFile::new(Box::new(inner), 4).unwrap();

        // Act
        let tail = buffered.read_at(8, 8).unwrap();
        let empty = buffered.read_at(10, 8).unwrap();
        let zero_length = buffered.read_at(0, 0).unwrap();

        // Assert
        assert_eq!(tail, Bytes::from_static(b"ij"));
        assert!(empty.is_empty());
        assert!(zero_length.is_empty());
        assert_eq!(*calls.lock().unwrap(), vec![(8, 2)]);
    }

    #[test]
    fn should_reject_short_immutable_ranges_as_corruption() {
        // Arrange
        let (mut inner, calls) = recording_file(b"abcdefgh");
        inner.short_reads = true;
        let buffered = BufferedReadFile::new(Box::new(inner), 4).unwrap();

        // Act
        let result = buffered.read_at(0, 1);

        // Assert
        assert!(matches!(result, Err(FsError::Corruption(_))));
        assert_eq!(*calls.lock().unwrap(), vec![(0, 4)]);
    }

    #[test]
    fn should_preserve_provider_errors_when_filling_a_window() {
        // Arrange
        let (mut inner, calls) = recording_file(b"abcdefgh");
        inner.fail_at = Some(0);
        let buffered = BufferedReadFile::new(Box::new(inner), 4).unwrap();

        // Act
        let result = buffered.read_at(0, 1);

        // Assert
        assert!(matches!(result, Err(FsError::Unavailable(_))));
        assert_eq!(*calls.lock().unwrap(), vec![(0, 4)]);
    }

    #[test]
    fn should_return_provider_error_when_a_later_window_fails() {
        // Arrange
        let (mut inner, calls) = recording_file(b"abcdefgh");
        inner.fail_at = Some(4);
        let buffered = BufferedReadFile::new(Box::new(inner), 4).unwrap();

        // Act
        let result = buffered.read_at(2, 4);

        // Assert
        assert!(matches!(result, Err(FsError::Unavailable(_))));
        assert_eq!(*calls.lock().unwrap(), vec![(0, 4), (4, 4)]);
    }

    #[test]
    fn should_reject_zero_sized_windows() {
        // Arrange
        let inner = recording_file(b"abc").0;

        // Act
        let zero_window = BufferedReadFile::new(Box::new(inner), 0);

        // Assert
        assert!(matches!(zero_window, Err(FsError::Io(_))));
    }

    #[test]
    fn should_preserve_length_errors_when_opening() {
        // Arrange
        let (mut inner, _) = recording_file(b"abc");
        inner.fail_len = true;

        // Act
        let failed_length = BufferedReadFile::new(Box::new(inner), 4);

        // Assert
        assert!(matches!(failed_length, Err(FsError::Io(_))));
    }

    #[test]
    fn should_share_one_window_when_reads_arrive_concurrently() {
        // Arrange
        let (inner, calls) = recording_file(b"abcdefgh");
        let buffered = Arc::new(BufferedReadFile::new(Box::new(inner), 4).unwrap());

        // Act
        let readers = (0..8)
            .map(|_| {
                let buffered = Arc::clone(&buffered);
                std::thread::spawn(move || buffered.read_at(1, 2).unwrap())
            })
            .collect::<Vec<_>>();
        let results = readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect::<Vec<_>>();

        // Assert
        assert!(results
            .iter()
            .all(|bytes| *bytes == Bytes::from_static(b"bc")));
        assert_eq!(*calls.lock().unwrap(), vec![(0, 4)]);
    }
}
