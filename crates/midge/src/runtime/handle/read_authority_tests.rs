use super::*;
use crate::runtime::RuntimeState;
use std::sync::Barrier;

/// A handle that reads under the lease of this cloud state. Dropping the state
/// stops the lease owner.
fn live_handle() -> (crate::runtime::Runtime, RuntimeHandle, RuntimeState) {
    let (runtime, mut handle) = crate::runtime::Runtime::new();
    let directory = tempfile::tempdir().unwrap();
    let state = crate::runtime::tests::create_test_cloud_state(directory.path()).unwrap();
    let owner = state.wal.cloud_owner().expect("cloud owner");
    handle.read_authority = Some(owner.read_lease(&state.fs, state.writer_epoch).unwrap());
    (runtime, handle, state)
}

#[test]
fn should_discard_read_outcomes_when_lease_expires_during_the_read() {
    // Arrange: include a stale storage error and end-of-range as well as a row.
    for outcome in [Ok(Some(42)), Ok(None), Err(MidgeError::NotFound)] {
        let (_runtime, handle, state) = live_handle();
        handle.ensure_read_authority().unwrap();
        let mut read_executed = false;

        // Act: authority expires inside the read, before the caller receives it.
        let result = handle.read_with_authority(|| {
            read_executed = true;
            drop(state);
            outcome
        });

        // Assert: stale I/O errors do not escape.
        assert!(read_executed);
        assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
        assert!(matches!(
            handle.ensure_read_authority(),
            Err(MidgeError::Fenced(_))
        ));
    }
}

#[test]
fn should_fence_read_when_authority_expires_while_fetch_is_blocked() {
    // Arrange: keep the read inside its storage operation until another thread
    // has expired its authority.
    for outcome_kind in 0..3 {
        let (_runtime, handle, state) = live_handle();
        let fetch_entered = Arc::new(Barrier::new(2));
        let release_fetch = Arc::new(Barrier::new(2));
        let worker_entered = Arc::clone(&fetch_entered);
        let worker_release = Arc::clone(&release_fetch);

        // Act: expiry happens concurrently while the fetch closure is blocked.
        let read = std::thread::spawn(move || {
            handle.read_with_authority(|| {
                worker_entered.wait();
                worker_release.wait();
                match outcome_kind {
                    0 => Ok(Some(42)),
                    1 => Ok(None),
                    _ => Err(MidgeError::NotFound),
                }
            })
        });
        fetch_entered.wait();
        drop(state);
        release_fetch.wait();
        let result = read.join().expect("blocked read thread should complete");

        // Assert: stale rows, end-of-range and I/O errors are all suppressed.
        assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    }
}

#[test]
fn should_reject_read_without_io_when_the_lease_is_already_lost() {
    // Arrange
    let (_runtime, handle, state) = live_handle();
    drop(state);

    // Act
    let result: MidgeResult<()> = handle.read_with_authority(|| panic!("fenced read reached I/O"));

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
}

#[test]
fn should_preserve_read_outcome_when_cloud_lease_remains_valid() {
    // Arrange
    let (_runtime, handle, _state) = live_handle();

    // Act
    let row = handle.read_with_authority(|| Ok(Some(42)));
    let error: MidgeResult<()> = handle.read_with_authority(|| Err(MidgeError::NotFound));

    // Assert
    assert_eq!(row.unwrap(), Some(42));
    assert!(matches!(error, Err(MidgeError::NotFound)));
}
