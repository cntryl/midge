//! Exact reopen evidence for the hybrid duration workloads.

use super::{
    flush_after_phase, make_value, open_tier4_engine, retry_write_stall_observed, KEY_SIZE,
};
use cntryl_midge::{
    ColumnFamilyHandle, ColumnFamilyId, Engine, MidgeResult, TransactionMode, WriteOptions,
};
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

type RowKey = [u8; KEY_SIZE];
type RowValues = HashMap<RowKey, (u64, u8)>;

#[derive(Clone, Default)]
pub struct ClientUpdates(Arc<Mutex<RowValues>>);

pub fn commit_update(
    engine: &Engine,
    cf: ColumnFamilyId,
    key: RowKey,
    fill: u8,
    stop: &AtomicBool,
    options: WriteOptions,
    acknowledged: Option<&ClientUpdates>,
) -> MidgeResult<bool> {
    let value = make_value(fill);
    retry_write_stall_observed(engine, cf, stop, || {
        let mut tx = engine.begin_tx(cf, TransactionMode::ReadWrite)?;
        tx.put(key.to_vec(), value.clone(), None)?;
        let sequence = tx.commit_with_sequence(options)?;
        if let Some(acknowledged) = acknowledged {
            acknowledged.0.lock().unwrap().insert(key, (sequence, fill));
        }
        Ok(())
    })
}

pub fn verify_reopened_updates(
    engine: Arc<Engine>,
    options: super::MidgeOptions,
    family: &ColumnFamilyHandle,
    clients: &[ClientUpdates],
) -> MidgeResult<u64> {
    let mut expected = RowValues::new();
    for client in clients {
        for (&key, &(sequence, fill)) in client.0.lock().unwrap().iter() {
            let stored = expected.entry(key).or_insert((sequence, fill));
            if sequence > stored.0 {
                *stored = (sequence, fill);
            }
        }
    }
    assert!(
        !expected.is_empty(),
        "the hybrid window must acknowledge updates"
    );

    let mut engine = Arc::try_unwrap(engine)
        .ok()
        .expect("all measured writers joined");
    flush_after_phase(&engine, family)?;
    engine.shutdown(Duration::from_secs(60))?;
    drop(engine);

    let mut reopened = open_tier4_engine(options);
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    for (key, &(_, fill)) in &expected {
        let value = make_value(fill);
        assert_eq!(
            read.get(key)?.as_deref(),
            Some(value.as_slice()),
            "acknowledged hybrid update at {key:?}"
        );
    }
    drop(read);
    reopened.shutdown(Duration::from_secs(60))?;
    Ok(u64::try_from(expected.len()).expect("updated key count fits u64"))
}
