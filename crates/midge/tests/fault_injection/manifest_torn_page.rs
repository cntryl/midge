//! A torn candidate manifest can retain its length and first page (#1251).
//! Until the durable ROOT switches, the previous generation must still replay.
use cntryl_midge::__internal::simulation::{CrashDevice, SimulatedClock, Subject};
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const PAGE_BYTES: usize = 4096;
const LEASE_TTL: Duration = Duration::from_secs(60);
const SYNC_POINT: &str = "midge::selection::before_manifest_sync";

fn options(device: &CrashDevice, directory: &Path, lease_clock: &SimulatedClock) -> OpenOptions {
    OpenOptions::local(directory)
        .background_compaction_for_testing(false)
        .lease_ttl(LEASE_TTL)
        .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
        .lease_clock_for_testing(Arc::new(lease_clock.clone()))
        .filesystem_for_testing(Arc::new(device.fs()))
        .build()
        .expect("crash-device options")
}

fn key(round: usize) -> Vec<u8> {
    format!("key-{round:04}").into_bytes()
}

fn value(round: usize) -> Vec<u8> {
    format!("value-{round:04}-{}", "v".repeat(48)).into_bytes()
}

/// Synced commits, each followed by a family edit, until the process dies inside
/// the first candidate manifest spanning two pages.
/// Returns the rounds whose commits were acknowledged.
fn write_until_manifest_spans_pages(engine: &Engine, crashed: &AtomicBool) -> Vec<usize> {
    let family = engine.get_column_family("default").expect("default family");
    let mut acknowledged = Vec::new();
    for round in 0..32 {
        let mut transaction = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin write");
        transaction
            .put(key(round), value(round), None)
            .expect("put");
        transaction
            .commit(WriteOptions::strict())
            .expect("sync before the next catalog edit");
        acknowledged.push(round);
        // Grow the catalog independently of the L0 admission limit.
        let edit = engine.create_column_family(&format!("round-{round}-{}", "f".repeat(192)));
        if crashed.load(Ordering::SeqCst) {
            assert!(edit.is_err(), "a torn candidate cannot be acknowledged");
            break;
        }
        edit.expect("select the preceding single-page manifest");
    }
    acknowledged
}

#[test]
fn should_reopen_with_acknowledged_writes_when_power_loss_drops_page_of_unsynced_manifest() {
    // Arrange
    let directory = tempfile::tempdir().expect("database directory");
    let device = CrashDevice::new();
    let lease_clock = SimulatedClock::new();
    let engine = Engine::open(options(&device, directory.path(), &lease_clock)).expect("open");
    let scenario = fail::FailScenario::setup();
    let crashed = Arc::new(AtomicBool::new(false));
    let candidate = Arc::new(std::sync::OnceLock::new());
    let torn = Arc::clone(&candidate);
    let (crashing, crash_flag) = (device.clone(), Arc::clone(&crashed));
    fail::cfg_callback(SYNC_POINT, move || {
        if let Some((name, _)) = crashing
            .files()
            .into_iter()
            .find(|(name, data)| name.starts_with("MANIFEST-") && data.len() > PAGE_BYTES)
        {
            torn.set(name).unwrap();
            crashing.process_crash();
            crash_flag.store(true, Ordering::SeqCst);
        }
    })
    .expect("configure crash before manifest sync");
    let acknowledged = write_until_manifest_spans_pages(&engine, &crashed);
    drop(engine);
    fail::remove(SYNC_POINT);
    scenario.teardown();
    assert!(
        crashed.load(Ordering::SeqCst),
        "no candidate manifest crossed the first page"
    );

    // Act
    let name = candidate.get().unwrap();
    let mut dropped = false;
    device.power_loss_with(|decision| match &decision.subject {
        Subject::Page { file, page: 1, .. } if file.ends_with(name) => {
            dropped = true;
            0
        }
        _ => decision.options - 1,
    });
    assert!(
        dropped,
        "the selected fault must tear the candidate's second page"
    );
    lease_clock.advance(LEASE_TTL * 2);
    let reopened = Engine::open(options(&device, directory.path(), &lease_clock));

    // Assert
    let engine = reopened.expect("unselected manifest must not displace the durable ROOT");
    let family = engine.get_column_family("default").expect("default family");
    let transaction = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    assert_ne!(acknowledged.len(), 0);
    for round in acknowledged {
        assert_eq!(
            transaction.get(&key(round)).expect("get").as_deref(),
            Some(value(round).as_slice()),
            "acknowledged round {round} was lost"
        );
    }
}
