//! Lease TTL limits through the public API.

use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;

#[test]
fn should_keep_accepting_writes_when_build_accepted_the_local_lease_ttl() {
    // Arrange
    let run = |ttl: Duration| -> MidgeResult<()> {
        let directory = tempfile::tempdir()?;
        let options = OpenOptions::local(directory.path())
            .lease_ttl(ttl)
            .build()?;
        let engine = Engine::open(options)?;
        std::thread::sleep(Duration::from_secs(1));
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        tx.put(b"key".to_vec(), b"value".to_vec(), None)?;
        tx.commit(WriteOptions::strict())?;
        Ok(())
    };

    // Act
    let results = [Duration::from_nanos(1), Duration::from_millis(1)].map(|ttl| (ttl, run(ttl)));

    // Assert: either refuse the value as an argument, or keep working.
    assert!(
        results
            .iter()
            .all(|(_, result)| matches!(result, Ok(()) | Err(MidgeError::InvalidArgument(_)))),
        "build() accepted lease TTLs that cannot work: {results:?}"
    );
}
