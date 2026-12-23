//! Concurrent large-value flushes, overlapping generations and delayed uploads.

use super::{fixture::Campaign, workload};
use cntryl_midge::{
    Bytes, ColumnFamilyHandle, Engine, MidgeError, Query, TransactionMode, WriteOptions,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const FAMILIES: u8 = 4;
const ROUNDS: u8 = 8;
const GENERATION_KEY: &[u8] = b"g";

fn name(family: u8) -> String {
    format!("flush-stress-{family}")
}

fn value_size(campaign: &Campaign) -> usize {
    let target = campaign.profile.memtable_bytes.unwrap_or_else(|| {
        usize::try_from(campaign.profile.local_bytes / 8)
            .unwrap_or(usize::MAX)
            .min(campaign.profile.memory_bytes / 16)
    });
    (target / 8)
        .min(campaign.profile.memory_bytes / 128)
        .max(16)
}

fn value(family: u8, round: u8, key: u8, size: usize) -> Vec<u8> {
    let mut state = 0x243f_6a88_85a3_08d3_u64
        ^ u64::from(family) << 16
        ^ u64::from(round) << 8
        ^ u64::from(key);
    let mut bytes = vec![0; size];
    for byte in &mut bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state.to_le_bytes()[0];
    }
    bytes[..3].copy_from_slice(&[family, round, key]);
    bytes
}

struct Stop(Arc<AtomicBool>);
impl Drop for Stop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

struct UploadDelay;
impl Drop for UploadDelay {
    fn drop(&mut self) {
        fail::remove("midge::cloud::inject_fail_sst_upload");
    }
}

fn seed(engine: &Engine) -> Vec<ColumnFamilyHandle> {
    let families: Vec<_> = (0..FAMILIES)
        .map(|family| {
            engine
                .create_column_family(&name(family))
                .expect("stress family")
        })
        .collect();
    for cf in &families {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        for key in 0..64_u8 {
            tx.put(vec![b'd', key], b"deleted by later ranges".to_vec(), None)
                .unwrap();
        }
        tx.put(GENERATION_KEY.to_vec(), vec![0], None)
            .expect("seed generation marker");
        tx.commit(WriteOptions::cloud_strict())
            .expect("seed tombstone targets");
        engine.flush_cf(cf).expect("seed older SST");
    }
    families
}

pub(super) fn exercise(
    engine: &Engine,
    campaign: &Campaign,
    progress: &mut workload::WorkloadProgress,
) {
    let before = engine
        .metrics()
        .get_runtime_metrics()
        .expect("initial stress metrics");
    let families = seed(engine);
    let delayed = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&delayed);
    fail::cfg_callback("midge::cloud::inject_fail_sst_upload", move || {
        if counter.fetch_add(1, Ordering::Relaxed) < 32 {
            std::thread::sleep(Duration::from_millis(100));
        }
    })
    .expect("delay SST uploads");
    let _delay = UploadDelay;
    let stopped = Arc::new(AtomicBool::new(false));
    let scans = AtomicU64::new(0);
    let overlap = AtomicU64::new(0);
    let acknowledged = AtomicU64::new(0);
    let deadline = Instant::now() + Duration::from_secs(campaign.profile.timeout_seconds);
    std::thread::scope(|scope| {
        let _stop = Stop(Arc::clone(&stopped));
        scope.spawn(|| {
            observe(
                engine, campaign, &families, &stopped, &scans, &overlap, deadline,
            );
        });
        let maintenance = scope.spawn(|| {
            while acknowledged.load(Ordering::Acquire) < u64::from(FAMILIES) * 2 {
                assert!(Instant::now() < deadline, "stress maintenance deadline");
                std::thread::sleep(Duration::from_millis(5));
            }
            // Uploads can hold nearly all of the small memory budget. Then
            // compaction reports the shortage at once; it must succeed below,
            // when the writers have finished.
            let result = engine.compact_all();
            assert!(
                matches!(result, Ok(()) | Err(MidgeError::ResourceLimit(_))),
                "compaction while writers continue: {result:?}"
            );
        });
        let writers: Vec<_> = families
            .iter()
            .enumerate()
            .map(|(family, cf)| {
                let acknowledged = &acknowledged;
                scope.spawn(move || {
                    for round in 0..ROUNDS {
                        write(
                            engine,
                            cf,
                            u8::try_from(family).unwrap(),
                            round,
                            value_size(campaign),
                            deadline,
                        );
                        acknowledged.fetch_add(1, Ordering::Relaxed);
                        engine.flush_cf(cf).expect("concurrent stress flush");
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().expect("stress writer");
        }
        maintenance.join().expect("concurrent stress compaction");
        workload::compact_all(engine, progress);
    });
    let after = engine
        .metrics()
        .get_runtime_metrics()
        .expect("completed stress metrics");
    let flushes = after.flush_publish_count - before.flush_publish_count;
    let compactions = after.compactions_run - before.compactions_run;
    write_stress_evidence(
        campaign,
        flushes,
        compactions,
        acknowledged.load(Ordering::Relaxed),
        delayed.load(Ordering::Relaxed).min(32),
        scans.load(Ordering::Relaxed),
        overlap.load(Ordering::Relaxed),
    );
    assert_eq!(
        acknowledged.load(Ordering::Relaxed),
        u64::from(FAMILIES) * u64::from(ROUNDS)
    );
    assert!(scans.load(Ordering::Relaxed) > 0);
    assert!(delayed.load(Ordering::Relaxed) > 0);
    assert!(
        flushes > 0 && compactions > 0,
        "both maintenance paths must complete"
    );
    // Accepted compaction computation may overlap explicit flush work. These
    // broad activity gauges are diagnostic; they do not identify metadata
    // publication owners. Exact durable data remains the acceptance gate.
    verify(engine, campaign);
}

fn write_stress_evidence(
    campaign: &Campaign,
    flushes: u64,
    compactions: u64,
    acknowledged: u64,
    delayed: u64,
    scans: u64,
    overlap: u64,
) {
    let evidence = serde_json::json!({
        "families": FAMILIES,
        "flush_publications": flushes,
        "completed_compactions": compactions,
        "rounds": ROUNDS,
        "value_bytes": value_size(campaign),
        "acknowledged_transactions": acknowledged,
        "delayed_uploads": delayed,
        "verified_maintenance_scans": scans,
        "flush_compaction_overlap_samples": overlap,
        "flush_compaction_overlap_scope": "owned_compaction_and_flush_pipeline_activity",
    });
    std::fs::write(
        campaign.artifacts.join("flush-stress.json"),
        serde_json::to_vec_pretty(&evidence).unwrap(),
    )
    .unwrap();
    eprintln!("MIDGE_FLUSH_STRESS {evidence}");
}

fn observe(
    engine: &Engine,
    campaign: &Campaign,
    families: &[ColumnFamilyHandle],
    stopped: &AtomicBool,
    scans: &AtomicU64,
    overlap: &AtomicU64,
    deadline: Instant,
) {
    while !stopped.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "stress scan deadline");
        let metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("stress metrics");
        if metrics.active_compactions > 0 && metrics.flush_inflight > 0 {
            overlap.fetch_add(1, Ordering::Relaxed);
        }
        for (family, cf) in families.iter().enumerate() {
            scan(
                engine,
                cf,
                u8::try_from(family).unwrap(),
                value_size(campaign),
            );
            scans.fetch_add(1, Ordering::Relaxed);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn write(
    engine: &Engine,
    cf: &ColumnFamilyHandle,
    family: u8,
    round: u8,
    size: usize,
    deadline: Instant,
) {
    loop {
        assert!(
            Instant::now() < deadline,
            "concurrent stress admission deadline"
        );
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("stress write");
        let key = round % 4;
        tx.put(GENERATION_KEY.to_vec(), vec![round + 1], None)
            .expect("atomic generation marker");
        tx.put(vec![b'l', key], value(family, round, key, size), None)
            .expect("large value");
        tx.delete(vec![b'l', (round + 1) % 4])
            .expect("point tombstone");
        for part in 0..8_u8 {
            tx.delete_range(vec![b'd', part * 8], vec![b'd', (part + 1) * 8])
                .expect("dense range tombstones");
        }
        match tx.commit(WriteOptions::cloud_strict()) {
            Ok(()) => return,
            Err(cntryl_midge::MidgeError::WriteStall(_)) => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(error) => panic!("stress acknowledgment failed: {error}"),
        }
    }
}

fn scan(engine: &Engine, cf: &ColumnFamilyHandle, family: u8, size: usize) {
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("stress snapshot");
    let marker = tx
        .get(GENERATION_KEY)
        .expect("generation read")
        .expect("seeded generation");
    assert_eq!(marker.len(), 1);
    let completed = marker[0];
    assert!(completed <= ROUNDS);
    let mut expected: BTreeMap<_, _> = (0..64_u8)
        .map(|key| (vec![b'd', key], b"deleted by later ranges".to_vec()))
        .collect();
    for round in 0..completed {
        expected.retain(|key, _| key[0] != b'd');
        let key = round % 4;
        expected.insert(vec![b'l', key], value(family, round, key, size));
        expected.remove(&vec![b'l', (round + 1) % 4]);
    }
    expected.insert(GENERATION_KEY.to_vec(), vec![completed]);
    for (key, value) in &expected {
        assert_eq!(
            tx.get(key).expect("snapshot point read").as_deref(),
            Some(value.as_slice())
        );
    }
    let actual: Vec<_> = tx
        .scan(&Query::new())
        .expect("stress scan")
        .try_collect()
        .expect("complete stress snapshot");
    let expected: Vec<_> = expected
        .into_iter()
        .map(|(key, value)| (Bytes::from(key), Bytes::from(value)))
        .collect();
    assert_eq!(
        actual, expected,
        "snapshot must include every atomic put/delete effect"
    );
}

pub(super) fn verify(engine: &Engine, campaign: &Campaign) {
    for family in 0..FAMILIES {
        let cf = engine
            .get_column_family(&name(family))
            .expect("recovered stress family");
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("stress verify");
        for key in 0..64_u8 {
            assert!(tx.get(&[b'd', key]).expect("range-deleted key").is_none());
        }
        assert!(tx.get(&[b'l', 0]).expect("point-deleted key").is_none());
        assert_eq!(
            tx.get(GENERATION_KEY).expect("final generation"),
            Some(Bytes::from(vec![ROUNDS]))
        );
        for key in 1..4_u8 {
            assert_eq!(
                tx.get(&[b'l', key]).expect("stress live value").as_deref(),
                Some(value(family, key + 4, key, value_size(campaign)).as_slice())
            );
        }
        let keys: Vec<_> = tx
            .scan(&Query::new())
            .expect("stress complete keyset")
            .map(|entry| entry.unwrap().0.to_vec())
            .collect();
        assert_eq!(
            keys,
            std::iter::once(GENERATION_KEY.to_vec())
                .chain((1..4_u8).map(|key| vec![b'l', key]))
                .collect::<Vec<_>>()
        );
    }
}
