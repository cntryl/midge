//! Engine campaigns (#831, #838).
//!
//! Seeded workloads drive an engine on a simulated device through clean
//! restarts, process crashes, power losses and injected faults. Cloud
//! campaigns add a simulated object store, which can fail, lose answers and
//! land requests late, and, in provider mode, takeovers by a process with a
//! fresh cache. After
//! every reopen the oracle judges every key the workload can touch, in every
//! family, against the history of commits, and a WAL invariant checks that
//! no segment name is durably given twice. What recovery serves becomes the
//! verified base for the next history: the engine may not lose a value it has
//! already returned after a crash.
//!
//! A finding carries a crash image: the device files and store objects of
//! the last recovery point before it, with the history, the names given so
//! far and the remaining workload, so replaying it needs nothing else. Images are written
//! below `MIDGE_CAMPAIGN_IMAGES` when that variable names a directory, and
//! load back for replay.
//!
//! Control campaigns, which must find nothing, run a seed budget: the
//! default per pull request, and `MIDGE_CAMPAIGN_PROFILE=nightly` for the
//! nightly run, which also moves its seeds to `MIDGE_CAMPAIGN_SEED_BASE`.
//! Regression campaigns keep fixed seeds and require the invariant to hold.
//! `MIDGE_CAMPAIGN_REPLAY` can select a saved image for the crash control.

#[path = "wal_campaigns/config.rs"]
mod config;
#[path = "wal_campaigns/harness.rs"]
mod harness;
#[path = "wal_campaigns/images.rs"]
mod images;
#[path = "wal_campaigns/search.rs"]
mod search;
#[path = "wal_campaigns/workload.rs"]
mod workload;

use cntryl_midge::__internal::simulation::{Fault, FaultEffect, FaultError, FaultOp};
use config::{Config, Mode, StoreFaults, RENEWING_LEASE_TTL_MILLIS};
use harness::{Campaign, Stop};
use images::{assert_clean, load_image};
use search::campaign;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use workload::{control_seeds, Durability, Op, Profile, DEFAULT, DETECTION_SEEDS, KEYS};

// These campaigns use 60 ms simulated lease TTLs and spawn worker threads.
// Parallel campaigns contend for host scheduling and can produce lease
// acquisition timeouts unrelated to the invariant each workload checks.
static CAMPAIGN_TEST_LOCK: Mutex<()> = Mutex::new(());

fn campaign_test_guard() -> MutexGuard<'static, ()> {
    CAMPAIGN_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[test]
fn should_find_no_violation_when_synced_writes_survive_crashes() {
    let _campaign_guard = campaign_test_guard();
    // Arrange: lease renewals interleave with the crashes.
    if let Some(directory) = std::env::var_os("MIDGE_CAMPAIGN_REPLAY") {
        let image = load_image(Path::new(&directory));
        let recovered = Campaign::replay(&image);
        assert!(recovered.is_ok(), "saved recovery image: {recovered:#?}");
        return;
    }
    let workloads = control_seeds(32);
    let config = Config {
        lease_ttl_millis: RENEWING_LEASE_TTL_MILLIS,
        ..Config::default()
    };

    // Act
    let finding = campaign(Profile::CrashControl, workloads, 24, config);

    // Assert
    assert_clean("crash-control", finding);
}

#[test]
fn should_find_no_violation_when_buffered_writes_retire_through_power_loss() {
    let _campaign_guard = campaign_test_guard();
    // Arrange: a power loss may leave an unselected successor file.
    let workloads = control_seeds(32);
    let config = Config::default();

    // Act
    let finding = campaign(Profile::RetentionControl, workloads, 30, config);

    // Assert
    assert_clean("retention-control", finding);
}

#[test]
fn should_keep_created_families_when_process_crash_precedes_power_loss() {
    let _campaign_guard = campaign_test_guard();
    // Arrange: a catalog publication must survive both crashes.
    let workloads = control_seeds(32);

    // Act
    let finding = campaign(Profile::FamilyCrashes, workloads, 24, Config::default());

    // Assert
    assert_clean("family-crashes", finding);
}

#[test]
fn should_keep_best_effort_deleted_keys_absent_when_recovering_completed_flushes() {
    let _campaign_guard = campaign_test_guard();
    // Arrange
    let config = Config::default();

    // Act
    let finding = campaign(Profile::BestEffortDelete, DETECTION_SEEDS, 16, config);

    // Assert: a completed flush makes the delete recoverable.
    assert_clean("best-effort-delete", finding);
}

/// A retained, retired WAL file cannot bring a deleted key back. Only the
/// chain selected by ROOT is eligible for replay (#842).
#[test]
fn should_keep_deleted_keys_absent_when_wal_removals_fail() {
    let _campaign_guard = campaign_test_guard();
    // Arrange
    let workloads = control_seeds(32);

    // Act
    let finding = campaign(Profile::FailedUnlink, workloads, 30, Config::default());

    // Assert
    assert_clean("failed-unlink-control", finding);
}

/// Formerly the detection of `restarted-segment-id`: once flushes retired
/// every sealed segment, a restart allocated its segment id from what the
/// directory still listed and durably gave a retired name again. The
/// selected reservation now excludes previously allocated IDs (#842).
#[test]
fn should_not_reuse_segment_names_when_flushes_retire_every_sealed_segment() {
    let _campaign_guard = campaign_test_guard();
    // Arrange
    let workloads = control_seeds(32);

    // Act
    let finding = campaign(Profile::SegmentRetirement, workloads, 16, Config::default());

    // Assert
    assert_clean("segment-retirement-control", finding);
}

/// Formerly the detection of `recovered-tail-not-durable`: recovery replayed
/// a buffered WAL tail from the page cache and served it without making it
/// durable. Only a selected prefix can be served after a restart (#843).
#[test]
fn should_find_no_violation_when_buffered_tails_meet_power_loss() {
    let _campaign_guard = campaign_test_guard();
    // Arrange
    let workloads = control_seeds(32);

    // Act
    let finding = campaign(Profile::BufferedCrashes, workloads, 12, Config::default());

    // Assert
    assert_clean("buffered-crashes-control", finding);
}

/// A completed lease release must survive power loss without a subsequent
/// open syncing the directory on its behalf (#811).
#[test]
fn should_allow_successor_when_power_loss_follows_completed_lease_release() {
    let _campaign_guard = campaign_test_guard();
    // Arrange: the operator's workaround is off.
    let config = Config {
        clear_stale_lease_lock: false,
        ..Config::default()
    };
    let workload = [
        Op::Put {
            family: 0,
            key: 1,
            durability: Durability::Sync,
        },
        Op::PowerLossAfterShutdown,
    ];

    // Act
    let found = Campaign::run(0, &workload, config)
        .err()
        .map(|finding| *finding);

    // Assert
    assert_clean("completed-lease-release", found);
}

/// A recovery must never expose bytes it can lose on the next crash (#843).
#[test]
fn should_keep_recovered_tail_when_power_is_lost_after_a_process_crash() {
    let _campaign_guard = campaign_test_guard();
    // Arrange: one buffered put is selected by a subsequent strict group.
    // A later buffered suffix reaches the page cache outside that group.
    let mut campaign = Campaign::new(Config::default(), 0);
    campaign.recover(Stop::Clean).expect("first open");
    assert!(campaign
        .write(0, 1, false, Durability::Buffered)
        .expect("buffered put"));
    assert!(campaign
        .write(0, 2, false, Durability::Sync)
        .expect("select buffered prefix"));
    assert!(campaign
        .write(0, 3, false, Durability::Buffered)
        .expect("unselected tail"));
    campaign.crash_process();
    campaign
        .recover(Stop::ProcessCrash)
        .expect("recover from the process crash");
    let served = campaign.served(&(DEFAULT.to_string(), vec![1]));
    let unselected = campaign.served(&(DEFAULT.to_string(), vec![3]));

    // Act: power is lost with nothing unsynced reaching the device.
    campaign.lose_power_with(|_| 0);
    let recovered = campaign.recover(Stop::PowerLoss);

    // Assert
    assert!(served, "recovery lost the selected buffered write");
    assert!(!unselected, "recovery served an unselected tail");
    assert!(
        recovered.is_ok(),
        "recovered WAL tail was served, then lost after power loss: {recovered:?}"
    );
}

/// Publishing a flush must first select a buffered deletion. If that
/// selection fails, the caller cannot be told that the flush succeeded.
#[test]
fn should_refuse_a_flush_when_the_buffered_delete_cannot_be_synced() {
    let _campaign_guard = campaign_test_guard();
    // Arrange
    let mut campaign = Campaign::new(Config::default(), 0);
    campaign.recover(Stop::Clean).expect("first open");
    assert!(campaign
        .write(0, 1, false, Durability::Sync)
        .expect("synced put"));
    assert!(campaign
        .write(0, 1, true, Durability::Buffered)
        .expect("buffered delete"));
    let fault = campaign.inject(Fault {
        op: FaultOp::Sync,
        path: cntryl_midge_durability::selection::local::segment_path(1).0,
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let result = campaign.flush(0);
    let sync_failed = campaign.fired(fault);
    campaign.lose_power_with(|_| 0);
    let recovered = campaign.recover(Stop::PowerLoss);

    // Assert
    assert!(sync_failed, "the flush never reached the WAL barrier");
    assert!(result.is_err(), "failed WAL sync was acknowledged");
    recovered.expect("recover the previous selection");
    assert!(campaign.served(&(DEFAULT.to_string(), vec![1])));
}

/// An unlogged deletion may have no WAL record at all. A buffered deletion
/// must reach a barrier before its flush. Neither may be resurrected by
/// replaying the earlier put after compaction.
#[test]
fn should_not_resurrect_flushed_delete_when_power_loss_drops_its_wal_record() {
    let _campaign_guard = campaign_test_guard();
    for durability in [Durability::BestEffort, Durability::Buffered] {
        // Arrange
        let mut campaign = Campaign::new(Config::default(), 0);
        campaign.recover(Stop::Clean).expect("first open");
        assert!(campaign
            .write(0, 1, false, Durability::Sync)
            .expect("synced put"));
        assert!(campaign.write(0, 1, true, durability).expect("delete"));
        campaign.flush(0).expect("flush the delete");
        assert!(campaign
            .write(0, 2, false, Durability::Buffered)
            .expect("unselected tail"));
        campaign.lose_power_with(|_| 0);
        campaign
            .recover(Stop::PowerLoss)
            .expect("recover the flush");
        let resurrected = campaign.served(&(DEFAULT.to_string(), vec![1]));
        let tail = campaign.served(&(DEFAULT.to_string(), vec![2]));

        // Act
        campaign.apply(&Op::Compact, &[]).expect("compact");
        let after_compaction = campaign.apply(&Op::ProcessCrash, &[]);

        // Assert
        assert!(!resurrected, "recovery resurrected a flushed deletion");
        assert!(!tail, "recovery served the unselected tail");
        assert!(
            after_compaction.is_ok(),
            "flushed delete resurrected after compaction: {after_compaction:?}"
        );
        assert!(!campaign.served(&(DEFAULT.to_string(), vec![1])));
    }
}

#[test]
fn should_recover_a_cache_synced_commit_when_power_loss_precedes_its_upload() {
    let _campaign_guard = campaign_test_guard();
    // Arrange
    let mut campaign = Campaign::new(Config::cloud(Mode::ProviderCloud), 0);
    campaign.recover(Stop::Clean).expect("first open");
    assert!(campaign
        .write(0, 1, false, Durability::CacheSynced)
        .expect("cache-synced commit"));

    // Act
    campaign.lose_power_with(|_| 0);
    campaign
        .recover(Stop::PowerLoss)
        .expect("recover with original cache");

    // Assert
    assert!(
        campaign.served(&(DEFAULT.to_string(), vec![1])),
        "lost a commit that the cache had synced"
    );
}

#[test]
fn should_find_no_violation_when_provider_writes_survive_takeovers() {
    let _campaign_guard = campaign_test_guard();
    // Arrange
    let workloads = control_seeds(16);
    let config = Config::cloud(Mode::ProviderCloud);

    // Act
    let finding = campaign(Profile::CloudControl, workloads, 24, config);

    // Assert
    assert_clean("provider-control", finding);
}

/// A fresh cache must start above every sequence the old writer reserved,
/// including a flushed family frontier inside the reservation (seed 15).
#[test]
fn should_keep_strict_put_when_a_fresh_cache_takes_over_after_a_flush() {
    let _campaign_guard = campaign_test_guard();
    // Arrange: a restart moves the sequence past its predecessor's
    // reservation, then a flush records the family's frontier there.
    let config = Config::cloud(Mode::ProviderCloud);
    let workload = [
        Op::Delete {
            family: 0,
            key: 4,
            durability: Durability::Sync,
        },
        Op::PowerLoss {
            seed: 10_350_570_903_621_081_399,
        },
        Op::Flush { family: 0 },
        Op::FreshCache,
        Op::Put {
            family: 0,
            key: 1,
            durability: Durability::Sync,
        },
        Op::PowerLoss {
            seed: 14_639_653_375_325_880_093,
        },
    ];

    // Act: the cache that wrote the put recovers it after a power loss.
    let finding = Campaign::run(0, &workload, config)
        .err()
        .map(|finding| *finding);

    // Assert
    assert_clean("fresh-cache-below-frontier", finding);
}

#[test]
fn should_find_no_violation_when_simulated_cloud_writes_survive_crashes() {
    let _campaign_guard = campaign_test_guard();
    // Arrange
    let workloads = control_seeds(16);
    let config = Config::cloud(Mode::SimulatedCloud);

    // Act
    let finding = campaign(Profile::CloudControl, workloads, 24, config);

    // Assert
    assert_clean("simulated-cloud-control", finding);
}

/// Formerly the detection of `out-of-order-publication` (#841): the catalog
/// published later segments past one whose uploads failed, so a takeover
/// recovered later writes without earlier ones. Publication now waits for a
/// contiguous run, and failed uploads keep retrying.
#[test]
fn should_keep_earlier_writes_when_a_segment_exhausts_its_upload_attempts() {
    let _campaign_guard = campaign_test_guard();
    // Arrange: segment 1's first three upload attempts fail, and segments
    // seal every two asynchronous writes, so later segments upload past it.
    // A successful clean shutdown promises every acknowledged write before
    // a fresh-cache takeover, including the segment whose uploads fail.
    let config = Config {
        store_faults: StoreFaults::FailSegment {
            segment: 1,
            attempts: 3,
        },
        ..Config::cloud(Mode::ProviderCloud)
    };
    let mut campaign = Campaign::new(config, 0);
    campaign
        .recover(Stop::Clean)
        .expect("open provider campaign");
    for key in 0..KEYS {
        assert!(
            campaign
                .write(0, key, false, Durability::Buffered)
                .expect("buffered admission"),
            "every seeded buffered write must be acknowledged"
        );
    }

    // Act
    campaign
        .apply(&Op::CleanRestart, &[])
        .expect("shutdown must publish every ACK");
    let recovered = campaign.apply(&Op::FreshCache, &[]);

    // Assert
    assert_eq!(campaign.failed_segment_uploads(1), 3);
    assert!(
        recovered.is_ok(),
        "published writes must survive takeover: {recovered:?}"
    );
}

#[test]
fn should_find_no_violation_when_cloud_uploads_fail() {
    let _campaign_guard = campaign_test_guard();
    // Arrange: WAL and SST uploads and deletes fail before or after their
    // effect, lose their answer or land late.
    let workloads = control_seeds(16);
    let config = Config {
        store_faults: StoreFaults::Seeded,
        ..Config::cloud(Mode::ProviderCloud)
    };

    // Act
    let finding = campaign(Profile::CloudFaults, workloads, 12, config);

    // Assert
    assert_clean("cloud-faults", finding);
}
