//! Calling Midge, whose reads block, from async tasks.

use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use cntryl_midge::{
    Bytes, Engine, MidgeError, MidgeResult, OpenOptions, Query, Transaction, TransactionMode,
    WriteOptions,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

type Row = (Bytes, Bytes);

/// Scan on a blocking thread and hand the rows over as they come.
///
/// The channel holds `capacity` rows, so a slow receiver slows the scan.
/// Dropping the receiver ends the scan at its next row. The task returns how
/// many rows it handed over, or the scan's error.
pub fn stream_rows(
    engine: Arc<Engine>,
    family: u32,
    query: Query,
    capacity: usize,
) -> (mpsc::Receiver<Row>, JoinHandle<MidgeResult<u64>>) {
    let (rows, receiver) = mpsc::channel(capacity);
    let scan = tokio::task::spawn_blocking(move || {
        let read = engine.begin_tx(family, TransactionMode::ReadOnly)?;
        read.try_fold_scan(&query, 0, |sent, key, value| -> MidgeResult<_> {
            let row = (Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
            Ok(match rows.blocking_send(row) {
                Ok(()) => ControlFlow::Continue(sent + 1),
                Err(_) => ControlFlow::Break(sent),
            })
        })
    });
    (receiver, scan)
}

/// Commit without holding a thread while the commit becomes safe.
///
/// Dropping this future does not cancel a commit that was submitted.
///
/// # Errors
/// Returns what [`Transaction::commit`] would.
pub async fn commit(tx: Transaction, options: WriteOptions) -> MidgeResult<u64> {
    let mut handle = tx.submit(options)?;
    let (answered, answer) = oneshot::channel();
    handle.on_answer(move || {
        let _ = answered.send(());
    });
    let _ = answer.await;
    handle.try_result().unwrap_or_else(|| {
        Err(MidgeError::OutcomeUnknown(
            "the commit has no answer".into(),
        ))
    })
}

#[allow(dead_code)] // The tests use this file as a module.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(Engine::open(OpenOptions::in_memory().build()?)?);
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    runtime.block_on(async {
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        tx.put(b"user:1".to_vec(), b"alice".to_vec(), None)?;
        tx.put(b"user:2".to_vec(), b"bob".to_vec(), None)?;
        commit(tx, WriteOptions::strict()).await?;

        let (mut rows, scan) = stream_rows(Arc::clone(&engine), 0, Query::new(), 16);
        while let Some((key, value)) = rows.recv().await {
            println!("{key:?} = {value:?}");
        }
        // The rows are complete only if the scan ended without an error.
        assert_eq!(scan.await??, 2);
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    drop(runtime);
    if let Ok(mut engine) = Arc::try_unwrap(engine) {
        engine.shutdown(Duration::from_secs(5))?;
    }
    Ok(())
}
