use cntryl_midge_core::io::{Fs, FsError, FsPath, OpenMode, OpenOptions, RealFs};
use cntryl_midge_storage::remote_sst::RemoteSstFs;
use cntryl_midge_storage::StorageBackend;
use std::{sync::Arc, time::Duration};

struct RecordingBackend {
    inner: cntryl_midge_storage::filesystem::FileSystem,
    ranges: std::sync::Mutex<Vec<(u64, u64)>>,
    next_range_failure: std::sync::atomic::AtomicU8,
}

impl StorageBackend for RecordingBackend {
    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        self.ranges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((range.start, range.end));
        match self
            .next_range_failure
            .swap(0, std::sync::atomic::Ordering::SeqCst)
        {
            1 => {
                let _ = callback.send(Err("timeout: injected range timeout".into()));
                return;
            }
            2 => {
                let _ = callback.send(Ok(vec![0]));
                return;
            }
            3 => return,
            _ => {}
        }
        self.inner
            .submit_range_read_request(request, range, callback);
    }

    cntryl_midge_storage::forward_storage_backend!(
        inner;
        submit_write_request, submit_delete_request, submit_head_request, submit_range_head_request, submit_metadata_read_request,

    );
}

#[test]
fn should_count_failed_range_payloads_without_counting_unsubmitted_reads(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let local = tempfile::tempdir()?;
    let remote = tempfile::tempdir()?;
    std::fs::create_dir_all(remote.path().join("sst"))?;
    std::fs::write(remote.path().join("sst/remote.sst"), b"abcdefgh")?;
    let cloud = Arc::new(RecordingBackend {
        inner: cntryl_midge_storage::filesystem::FileSystem::new(remote.path())?,
        ranges: std::sync::Mutex::new(Vec::new()),
        next_range_failure: std::sync::atomic::AtomicU8::new(0),
    });
    let diagnostics = Arc::new(crate::diagnostics::RuntimeDiagnostics::default());
    let fs = RemoteSstFs::new(
        Arc::new(RealFs::new(local.path()).map_err(FsError::into_midge)?),
        cloud.clone(),
        Duration::from_secs(5),
    )
    .with_read_observer(diagnostics.clone())
    .expect("remote observation view");
    let file = fs
        .open(&FsPath::new("remote.sst"), read_options())
        .map_err(FsError::into_midge)?;
    // Act
    assert_eq!(
        file.read_at(0, 3).map_err(FsError::into_midge)?.as_ref(),
        b"abc"
    );
    assert!(file.read_at(0, 0).map_err(FsError::into_midge)?.is_empty());
    assert!(file.read_at(8, 1).is_err());
    for failure in 1..=3 {
        cloud
            .next_range_failure
            .store(failure, std::sync::atomic::Ordering::SeqCst);
        assert!(file.read_at(0, 3).is_err());
    }
    let snapshot = diagnostics.snapshot();
    // Assert
    assert_eq!(snapshot.remote_range_requests_total, 4);
    assert_eq!(snapshot.remote_range_bytes_total, 4);
    assert_eq!(snapshot.remote_range_failures_total, 3);
    assert!(snapshot.remote_range_latency_ns_max > 0);
    assert!(snapshot.remote_range_latency_ns_total >= snapshot.remote_range_latency_ns_max);
    assert_eq!(
        cloud
            .ranges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len(),
        4
    );
    Ok(())
}

#[test]
fn should_keep_observations_separate_when_reusing_a_pinned_remote_view(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let local = tempfile::tempdir()?;
    let remote = tempfile::tempdir()?;
    std::fs::create_dir_all(remote.path().join("sst"))?;
    std::fs::write(remote.path().join("sst/remote.sst"), b"abcdefgh")?;
    let fs = RemoteSstFs::new(
        Arc::new(RealFs::new(local.path()).map_err(FsError::into_midge)?),
        Arc::new(cntryl_midge_storage::filesystem::FileSystem::new(
            remote.path(),
        )?),
        Duration::from_secs(5),
    );
    let path = FsPath::new("remote.sst");
    let pinned = fs
        .immutable_read_view(&path)
        .map_err(FsError::into_midge)?
        .expect("pinned view");
    let first = Arc::new(crate::diagnostics::RuntimeDiagnostics::default());
    let second = Arc::new(crate::diagnostics::RuntimeDiagnostics::default());
    let first_view = pinned
        .with_read_observer(first.clone())
        .expect("first observer");
    let second_view = first_view
        .with_read_observer(second.clone())
        .expect("second observer");
    // Act
    first_view
        .open(&path, read_options())
        .map_err(FsError::into_midge)?
        .read_at(0, 3)
        .map_err(FsError::into_midge)?;
    second_view
        .open(&path, read_options())
        .map_err(FsError::into_midge)?
        .read_at(3, 5)
        .map_err(FsError::into_midge)?;
    // Assert
    assert_eq!(first.snapshot().remote_range_requests_total, 1);
    assert_eq!(first.snapshot().remote_range_bytes_total, 3);
    assert_eq!(second.snapshot().remote_range_requests_total, 1);
    assert_eq!(second.snapshot().remote_range_bytes_total, 5);
    Ok(())
}

fn read_options() -> OpenOptions {
    OpenOptions {
        mode: OpenMode::ReadOnly,
        create: false,
        create_new: false,
        truncate: false,
    }
}
