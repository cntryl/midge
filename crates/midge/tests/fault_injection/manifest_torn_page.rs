//! A power loss during an unsynced manifest append can keep the append's first
//! page and the journal's new length without its next page (#1251). The
//! engine must reopen with every acknowledged write.

use cntryl_midge::__internal::io::{FsPath, ReadFs};
use cntryl_midge::__internal::simulation::{CrashDevice, SimulatedClock, Subject};
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const JOURNAL: &str = "manifest.journal";
const PAGE_BYTES: u64 = 4096;
const LEASE_TTL: Duration = Duration::from_secs(60);
const SYNC_POINT: &str = "midge::manifest::before_required_sync";

fn options(device: &CrashDevice, directory: &Path, lease_clock: &SimulatedClock) -> OpenOptions {
    OpenOptions::local(directory)
        .background_compaction(false)
        .lease_ttl(LEASE_TTL)
        .lease_clock_skew_tolerance(Duration::ZERO)
        .lease_clock_for_testing(Arc::new(lease_clock.clone()))
        .filesystem_for_testing(Arc::new(device.fs()))
        .build()
        .expect("crash-device options")
}

fn journal_len(device: &CrashDevice) -> u64 {
    device
        .fs()
        .metadata(&FsPath::new(JOURNAL))
        .map_or(0, |metadata| metadata.len)
}

fn key(round: usize) -> Vec<u8> {
    format!("key-{round:04}").into_bytes()
}

fn value(round: usize) -> Vec<u8> {
    format!("value-{round:04}-{}", "v".repeat(48)).into_bytes()
}

/// Synced commits, each followed by a flush, until the process dies inside
/// the first manifest append that reaches past the journal's first page.
/// Returns the rounds whose commits were acknowledged.
fn write_until_crash_in_page_crossing_append(engine: &Engine, crashed: &AtomicBool) -> Vec<usize> {
    let family = engine.get_column_family("default").expect("default family");
    let mut acknowledged = Vec::new();
    for round in 0..1_000 {
        let mut transaction = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin write");
        transaction
            .put(key(round), value(round), None)
            .expect("put");
        if transaction.commit(WriteOptions::sync()).is_err() {
            break;
        }
        acknowledged.push(round);
        if engine.flush_cf(&family).is_err() || crashed.load(Ordering::SeqCst) {
            break;
        }
    }
    acknowledged
}

#[test]
fn should_reopen_with_acknowledged_writes_when_power_loss_drops_page_of_unsynced_manifest_append() {
    // Arrange: crash the process inside the first manifest append that
    // crosses the journal's first page boundary, before that append syncs.
    let directory = tempfile::tempdir().expect("database directory");
    let device = CrashDevice::new();
    let lease_clock = SimulatedClock::new();
    let engine = Engine::open(options(&device, directory.path(), &lease_clock)).expect("open");
    let scenario = fail::FailScenario::setup();
    let crashed = Arc::new(AtomicBool::new(false));
    let (crashing, crash_flag) = (device.clone(), Arc::clone(&crashed));
    fail::cfg_callback(SYNC_POINT, move || {
        if !crash_flag.load(Ordering::SeqCst) && journal_len(&crashing) > PAGE_BYTES {
            crashing.process_crash();
            crash_flag.store(true, Ordering::SeqCst);
        }
    })
    .expect("configure crash before manifest sync");
    let acknowledged = write_until_crash_in_page_crossing_append(&engine, &crashed);
    drop(engine);
    fail::remove(SYNC_POINT);
    scenario.teardown();
    assert!(
        crashed.load(Ordering::SeqCst),
        "no manifest append crossed the first page"
    );

    // Act: power loss keeps the journal's full length and first page, but
    // not the second; every other choice keeps the newest state.
    device.power_loss_with(|decision| match &decision.subject {
        Subject::Page { file, page: 1, .. } if file.ends_with(JOURNAL) => 0,
        _ => decision.options - 1,
    });
    lease_clock.advance(LEASE_TTL * 2);
    let reopened = Engine::open(options(&device, directory.path(), &lease_clock));

    // Assert
    let engine = reopened.expect("a lost page of an unsynced manifest append is a torn tail");
    let family = engine.get_column_family("default").expect("default family");
    let transaction = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    for round in acknowledged {
        assert_eq!(
            transaction.get(&key(round)).expect("get").as_deref(),
            Some(value(round).as_slice()),
            "acknowledged round {round} was lost"
        );
    }
}
