//! A seal whose disk work runs beside appends to the next segment (#1566).
use super::super::{
    cache::{append_one, append_to},
    Arc, FsLeaderStore, LeaseClock, WRITER,
};
use super::{
    journal, local, recovered, CrashDevice, Fault, FaultEffect, FaultError, FaultOp,
    ResourceBudget, DATABASE,
};
use crate::wal::traits::{SelectedWalPrefix, WalWriter};
use cntryl_midge_core::common::{MidgeError, MidgeResult, DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT};
use crossbeam::channel::{unbounded, Receiver, Sender};
use std::time::Duration;

const BARRIER: &str = "midge::wal::before_physical_sync";
const SEGMENTS_DURABLE: &str = "midge::wal::after_replacement_writer";
const ROOT_REPLACE: &str = "midge::selection::before_root_replace";
const WATCHDOG: Duration = Duration::from_secs(10);

/// Stops the helper each time it reaches a failpoint.
struct Hold {
    point: &'static str,
    entered: Receiver<()>,
    pass: Option<Sender<()>>,
}

impl Hold {
    fn at(point: &'static str) -> Self {
        let (report, entered) = unbounded();
        let (pass, held) = unbounded::<()>();
        fail::cfg_callback(point, move || {
            let _ = report.send(());
            let _ = held.recv_timeout(WATCHDOG);
        })
        .unwrap();
        Self {
            point,
            entered,
            pass: Some(pass),
        }
    }

    /// Wait for the `nth` arrival, and let the earlier ones pass.
    fn reach(&self, nth: usize) {
        for arrival in 1..=nth {
            self.entered.recv_timeout(WATCHDOG).unwrap();
            if arrival < nth {
                self.pass.as_ref().unwrap().send(()).unwrap();
            }
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.pass = None;
        fail::remove(self.point);
    }
}

fn writer(device: &CrashDevice) -> Arc<dyn WalWriter> {
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let (writer, _) = journal(device).into_writer_with_catalog(memory).unwrap();
    writer.into()
}

/// Select one row, leave a second one buffered, and start the seal.
fn seal_with_a_buffered_row(
    writer: &dyn WalWriter,
) -> (SelectedWalPrefix, Receiver<MidgeResult<SelectedWalPrefix>>) {
    append_one(writer, 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    append_one(writer, 4);
    let selected = writer.selected_prefix().unwrap();
    (
        selected,
        writer.submit_overlapped_seal(selected, TIMEOUT).unwrap(),
    )
}

fn rows_after_power_loss(device: &CrashDevice, seed: Option<u64>) -> Vec<u64> {
    let image = device.fork();
    match seed {
        Some(seed) => image.power_loss(seed),
        None => image.power_loss_with(|_| 0),
    }
    recovered(&image).1
}

#[test]
fn should_recover_the_old_selection_when_power_fails_at_any_step_of_a_seal() {
    for (point, nth) in [
        (BARRIER, 1),
        (BARRIER, 2),
        (SEGMENTS_DURABLE, 1),
        (ROOT_REPLACE, 1),
    ] {
        // Arrange
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let device = CrashDevice::new();
        let writer = writer(&device);
        append_one(writer.as_ref(), 1);
        writer.sync_with_timeout(TIMEOUT).unwrap();
        append_one(writer.as_ref(), 4);
        let selected = writer.selected_prefix().unwrap();
        let hold = Hold::at(point);

        // Act: append to the next segment while the seal is held.
        let sealing = writer.submit_overlapped_seal(selected, TIMEOUT).unwrap();
        hold.reach(nth);
        append_to(writer.as_ref(), selected.segment_id + 1, 0, 7).unwrap();
        let during: Vec<_> = std::iter::once(None)
            .chain((0..16).map(Some))
            .map(|seed| rows_after_power_loss(&device, seed))
            .collect();
        let reported = writer.selected_prefix().unwrap();
        drop(hold);
        let sealed = sealing.recv_timeout(WATCHDOG).unwrap().unwrap();
        let after_seal = rows_after_power_loss(&device, None);
        writer.claim_overlapped_sync();
        writer.sync_with_timeout(TIMEOUT).unwrap();

        // Assert
        for rows in during {
            assert_eq!(rows, [2], "{point} {nth}");
        }
        assert_eq!(reported, selected);
        assert_eq!(sealed.segment_id, selected.segment_id + 1);
        assert_eq!(sealed.through, 6);
        assert_eq!(after_seal, [2, 5]);
        assert_eq!(rows_after_power_loss(&device, None), [2, 5, 8]);
    }
}

#[test]
fn should_fence_the_writer_when_a_seal_fails_after_later_appends() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let writer = writer(&device);
    let hold = Hold::at(BARRIER);
    append_one(writer.as_ref(), 1);
    let selected = writer.selected_prefix().unwrap();
    fail::cfg(SEGMENTS_DURABLE, "return").unwrap();

    // Act
    let sealing = writer.submit_overlapped_seal(selected, TIMEOUT).unwrap();
    hold.reach(1);
    append_to(writer.as_ref(), selected.segment_id + 1, 0, 4).unwrap();
    drop(hold);
    let sealed = sealing.recv_timeout(WATCHDOG).unwrap();
    fail::remove(SEGMENTS_DURABLE);
    let later = writer.submit_overlapped_seal(selected, TIMEOUT);

    // Assert
    assert!(sealed.is_err(), "{sealed:?}");
    assert!(
        !later.is_ok_and(|reply| matches!(reply.recv_timeout(WATCHDOG), Ok(Ok(_)))),
        "a fenced writer sealed again"
    );
    assert!(rows_after_power_loss(&device, None).is_empty());
}

#[test]
fn should_select_nothing_when_the_lease_is_lost_during_a_seal() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let writer = writer(&device);
    let fs = Arc::new(device.fs());
    let lease = FsLeaderStore::new(fs.clone(), LeaseClock::default());
    let hold = Hold::at(SEGMENTS_DURABLE);
    let (_, sealing) = seal_with_a_buffered_row(writer.as_ref());
    hold.reach(1);
    let before = local::read(fs.as_ref(), DATABASE).unwrap();

    // Act
    lease
        .release_if_owner(&hex::encode(WRITER), before.epoch)
        .unwrap();
    drop(hold);
    let sealed = sealing.recv_timeout(WATCHDOG).unwrap();

    // Assert
    assert!(
        matches!(
            sealed,
            Err(MidgeError::Fenced(_) | MidgeError::OutcomeUnknown(_))
        ),
        "{sealed:?}"
    );
    assert_eq!(local::read(fs.as_ref(), DATABASE).unwrap(), before);
    assert_eq!(rows_after_power_loss(&device, None), [2]);
}

#[test]
fn should_not_sync_the_old_segment_when_root_already_covers_it() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let writer = writer(&device);
    append_one(writer.as_ref(), 1);
    writer.sync_with_timeout(TIMEOUT).unwrap();
    let selected = writer.selected_prefix().unwrap();
    let fault = device.inject(Fault {
        op: FaultOp::Sync,
        path: local::segment_path(selected.segment_id).0,
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let sealed = writer
        .submit_overlapped_seal(selected, TIMEOUT)
        .unwrap()
        .recv_timeout(WATCHDOG)
        .unwrap()
        .unwrap();

    // Assert
    assert!(!device.fired(fault));
    assert_eq!(sealed.through, selected.through);
    assert_eq!(rows_after_power_loss(&device, None), [2]);
}

#[test]
fn should_report_the_next_segment_once_a_seal_is_submitted() {
    // Arrange: creating the next segment takes a while.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let device = CrashDevice::new();
    let writer = writer(&device);
    append_one(writer.as_ref(), 1);
    let selected = writer.selected_prefix().unwrap();
    let old_position = writer.current_pos();
    fail::cfg("midge::wal::before_replacement_writer", "sleep(100)").unwrap();

    // Act: the caller checks its next append against this position.
    let sealing = writer.submit_overlapped_seal(selected, TIMEOUT).unwrap();
    let (position, records) = (writer.current_pos(), writer.tail().record_count);
    let sealed = sealing.recv_timeout(WATCHDOG).unwrap().unwrap();
    fail::remove("midge::wal::before_replacement_writer");

    // Assert
    assert_ne!(position, old_position);
    assert_eq!((position, records), (sealed.end_offset, 0));
}
