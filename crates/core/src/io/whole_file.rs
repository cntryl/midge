//! Whole-file reads for small control files (markers, catalogs, leases),
//! and durable copies and cuts of files that salvage keeps.

use super::{Durability, Fs, FsError, FsPath, FsResult, OpenMode, OpenOptions, ReadFs};
use bytes::Bytes;

/// Bytes one copy step reads, so a large file is never held whole.
const COPY_CHUNK: u64 = 4 << 20;

/// Read every byte of the file at `path`.
///
/// # Errors
///
/// Returns the backend's error when the file cannot be opened, measured or read;
/// a missing file is `FsError::NotFound`.
pub fn read_all(fs: &dyn ReadFs, path: &FsPath) -> FsResult<Bytes> {
    let file = fs.open_read(path)?;
    let length = file.len()?;
    file.read_at(0, length)
}

/// Copy the file at `from` to a new file at `to`, durably: the copy is
/// synced before this returns. Returns the bytes copied.
///
/// # Errors
///
/// Returns the backend's error, an `Io` error on a short read, and
/// `AlreadyExists` (from the backend) when `to` exists.
pub fn copy_durably(fs: &dyn Fs, from: &FsPath, to: &FsPath) -> FsResult<u64> {
    let source = fs.open(
        from,
        OpenOptions {
            mode: OpenMode::ReadOnly,
            create: false,
            create_new: false,
            truncate: false,
        },
    )?;
    let mut copy = fs.open(
        to,
        OpenOptions {
            mode: OpenMode::ReadWrite,
            create: true,
            create_new: true,
            truncate: false,
        },
    )?;
    let length = source.len()?;
    let mut offset = 0;
    while offset < length {
        let chunk = source.read_at(offset, COPY_CHUNK.min(length - offset))?;
        if chunk.is_empty() {
            return Err(FsError::Io(format!(
                "short read copying '{}' at byte {offset}",
                from.0
            )));
        }
        let read = chunk.len() as u64;
        copy.write_at(offset, chunk)?;
        offset += read;
    }
    copy.sync(Durability::Durable)?;
    Ok(length)
}

/// Cut the file at `path` to `len` bytes, durably. A file already that short
/// is left alone. Returns the bytes cut off.
///
/// # Errors
///
/// Returns the backend's error.
pub fn truncate_durably(fs: &dyn Fs, path: &FsPath, len: u64) -> FsResult<u64> {
    let mut file = fs.open(
        path,
        OpenOptions {
            mode: OpenMode::ReadWrite,
            create: false,
            create_new: false,
            truncate: false,
        },
    )?;
    let length = file.len()?;
    if length <= len {
        return Ok(0);
    }
    file.truncate(len)?;
    file.sync(Durability::Durable)?;
    Ok(length - len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::MockFs;
    use crate::simulation::crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp};
    use std::collections::BTreeMap;

    #[test]
    fn should_read_every_byte_when_file_exists() {
        // Arrange
        let fs = MockFs::new();
        let path = FsPath::new("FORMAT");
        fs.open(
            &path,
            OpenOptions {
                mode: OpenMode::ReadWrite,
                create: true,
                create_new: false,
                truncate: false,
            },
        )
        .unwrap()
        .append(Bytes::from_static(b"marker\n"))
        .unwrap();

        // Act
        let bytes = read_all(&fs, &path).unwrap();

        // Assert
        assert_eq!(&bytes[..], b"marker\n");
    }

    #[test]
    fn should_report_not_found_when_file_is_missing() {
        // Arrange
        let fs = MockFs::new();

        // Act
        let result = read_all(&fs, &FsPath::new("missing"));

        // Assert
        assert!(matches!(result, Err(FsError::NotFound(_))));
    }

    #[test]
    fn should_keep_durably_copied_bytes_after_power_loss_when_copy_spans_chunks() {
        // Arrange
        let source =
            vec![0x5a; usize::try_from(COPY_CHUNK).expect("copy chunk fits in usize") + 17];
        let source_len = u64::try_from(source.len()).expect("source length fits in u64");
        let device =
            CrashDevice::with_files(&BTreeMap::from([("source".to_string(), source.clone())]));
        let fs = device.fs();

        // Act
        let copied = copy_durably(&fs, &FsPath::new("source"), &FsPath::new("copy"))
            .expect("copy and sync the file data");
        fs.sync_dir(&FsPath::new(""), Durability::Durable)
            .expect("make the new directory entry durable");
        device.power_loss(0);

        // Assert
        assert_eq!(copied, source_len);
        assert_eq!(device.files().get("copy"), Some(&source));
    }

    #[test]
    fn should_preserve_existing_destination_when_durable_copy_is_refused() {
        // Arrange
        let source = b"source bytes".to_vec();
        let destination = b"existing bytes".to_vec();
        let device = CrashDevice::with_files(&BTreeMap::from([
            ("source".to_string(), source),
            ("destination".to_string(), destination.clone()),
        ]));
        let fs = device.fs();

        // Act
        let result = copy_durably(&fs, &FsPath::new("source"), &FsPath::new("destination"));

        // Assert
        assert!(matches!(result, Err(FsError::AlreadyExists(_))));
        assert_eq!(device.files().get("destination"), Some(&destination));
    }

    #[test]
    fn should_return_sync_failure_when_durable_copy_cannot_sync_destination() {
        // Arrange
        let device = CrashDevice::with_files(&BTreeMap::from([(
            "source".to_string(),
            b"source bytes".to_vec(),
        )]));
        let fault = device.inject(Fault {
            op: FaultOp::Sync,
            path: "copy".to_string(),
            nth: 1,
            effect: FaultEffect::Before,
            error: FaultError::Io,
        });
        let fs = device.fs();

        // Act
        let result = copy_durably(&fs, &FsPath::new("source"), &FsPath::new("copy"));

        // Assert
        assert!(matches!(result, Err(FsError::Io(_))));
        assert!(device.fired(fault));
    }

    #[test]
    fn should_keep_durable_truncation_after_power_loss() {
        // Arrange
        let original = b"verified prefix and tail".to_vec();
        let retained_len = 15_usize;
        let retained_len_bytes = u64::try_from(retained_len).expect("retained length fits u64");
        let device =
            CrashDevice::with_files(&BTreeMap::from([("segment".to_string(), original.clone())]));
        let fs = device.fs();

        // Act
        let removed = truncate_durably(&fs, &FsPath::new("segment"), retained_len_bytes)
            .expect("truncate and sync the file");
        device.power_loss(0);

        // Assert
        let expected_removed =
            u64::try_from(original.len() - retained_len).expect("removed length fits u64");
        let expected = original[..retained_len].to_vec();
        assert_eq!(removed, expected_removed);
        assert_eq!(device.files().get("segment"), Some(&expected));
    }

    #[test]
    fn should_keep_file_unchanged_when_durable_truncation_does_not_shorten_it() {
        // Arrange
        let original = b"verified prefix".to_vec();
        let device =
            CrashDevice::with_files(&BTreeMap::from([("segment".to_string(), original.clone())]));
        let fs = device.fs();

        // Act
        let original_len = u64::try_from(original.len()).expect("original length fits u64");
        let equal = truncate_durably(&fs, &FsPath::new("segment"), original_len)
            .expect("equal length is a no-op");
        let longer = truncate_durably(&fs, &FsPath::new("segment"), original_len + 5)
            .expect("greater length is a no-op");
        device.power_loss(0);

        // Assert
        assert_eq!((equal, longer), (0, 0));
        assert_eq!(device.files().get("segment"), Some(&original));
    }

    #[test]
    fn should_return_sync_failure_when_durable_truncation_cannot_sync_file() {
        // Arrange
        let device = CrashDevice::with_files(&BTreeMap::from([(
            "segment".to_string(),
            b"verified prefix and tail".to_vec(),
        )]));
        let fault = device.inject(Fault {
            op: FaultOp::Sync,
            path: "segment".to_string(),
            nth: 1,
            effect: FaultEffect::Before,
            error: FaultError::Io,
        });
        let fs = device.fs();

        // Act
        let result = truncate_durably(&fs, &FsPath::new("segment"), 15);

        // Assert
        assert!(matches!(result, Err(FsError::Io(_))));
        assert!(device.fired(fault));
    }

    #[test]
    fn should_report_error_when_durable_truncation_sync_fails_after_effect() {
        // Arrange
        let original = b"verified prefix and tail".to_vec();
        let device = CrashDevice::with_files(&BTreeMap::from([("segment".to_string(), original)]));
        let fault = device.inject(Fault {
            op: FaultOp::Sync,
            path: "segment".to_string(),
            nth: 1,
            effect: FaultEffect::After,
            error: FaultError::Io,
        });
        let fs = device.fs();

        // Act
        let result = truncate_durably(&fs, &FsPath::new("segment"), 15);
        device.power_loss(0);

        // Assert
        assert!(matches!(result, Err(FsError::Io(_))));
        assert!(device.fired(fault));
        assert_eq!(
            device.files().get("segment"),
            Some(&b"verified prefix".to_vec())
        );
    }
}
