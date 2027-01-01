//! Submitted commits while a step of theirs is held open.
use crate::spill_fixture::default_cf;
use cntryl_midge::{
    CommitHandle, Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions,
    WriteStallReason,
};
use std::path::Path;
use std::time::{Duration, Instant};

/// Long enough that only a hang ends it.
const HANG_LIMIT: Duration = Duration::from_mins(1);
/// Expires while the upload is still held, however slow the machine is.
const SHORT_WAIT: Duration = Duration::from_millis(20);
const UPLOAD: &str = "midge::cloud::before_wal_upload";

fn open(path: &Path) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::cloud_simulated(path, "bucket", "commit-handle")
            .background_compaction_for_testing(false)
            .runtime_response_timeout_for_testing(HANG_LIMIT)
            .storage_io_timeout_for_testing(Duration::from_secs(30))
            .build()?,
    )
}

/// Holds every WAL upload until released, and reports each one. The hold ends
/// by itself after `HANG_LIMIT` in all, so a `submit` that blocks on an upload
/// fails its test instead of sitting out the hold of each upload in turn.
struct Uploads {
    expires: Instant,
    entered: crossbeam::channel::Receiver<()>,
    release: Option<crossbeam::channel::Sender<()>>,
}

impl Uploads {
    fn hold() -> Self {
        let (entered_tx, entered) = crossbeam::channel::unbounded();
        let (release, resume) = crossbeam::channel::bounded::<()>(0);
        let expires = Instant::now() + HANG_LIMIT;
        fail::cfg_callback(UPLOAD, move || {
            let _ = entered_tx.send(());
            // Returns once the sender is dropped.
            let _ = resume.recv_deadline(expires);
        })
        .expect("hold uploads");
        Self {
            expires,
            entered,
            release: Some(release),
        }
    }

    fn wait_for_one(&self) {
        self.entered.recv_timeout(HANG_LIMIT).expect("upload");
    }

    /// Fails if anything sat out the hold, which no submission may do.
    fn assert_held(&self) {
        assert!(
            Instant::now() < self.expires,
            "a submit blocked on an upload"
        );
    }

    fn release(&mut self) {
        self.assert_held();
        self.release = None;
    }
}

fn submit(engine: &Engine, key: u32) -> MidgeResult<CommitHandle> {
    let mut tx = engine.begin_tx(default_cf(engine).id(), TransactionMode::ReadWrite)?;
    tx.put(key.to_be_bytes().to_vec(), b"value".to_vec(), None)?;
    tx.submit(WriteOptions::strict())
}

fn answer(handle: &mut CommitHandle) -> MidgeResult<u64> {
    handle.wait(HANG_LIMIT).expect("commit answered")
}

#[test]
fn should_share_uploads_when_one_thread_submits_many_strict_commits() -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let mut uploads = Uploads::hold();

    // Act: every submission returns while the first upload is still held.
    let mut handles = vec![submit(&engine, 0)?];
    uploads.wait_for_one();
    for key in 1..32 {
        handles.push(submit(&engine, key)?);
    }
    let open_handles = handles
        .iter_mut()
        .filter_map(CommitHandle::try_result)
        .count();
    uploads.release();
    let sequences = handles
        .iter_mut()
        .map(answer)
        .collect::<MidgeResult<Vec<_>>>()?;

    // Assert
    assert_eq!(open_handles, 0);
    assert!(
        sequences.is_sorted_by(|left, right| left < right),
        "{sequences:?}"
    );
    let later_uploads = uploads.entered.try_iter().count();
    assert!(
        later_uploads <= 3,
        "{later_uploads} more uploads for 31 commits"
    );
    fail::remove(UPLOAD);
    engine.shutdown(HANG_LIMIT)?;
    drop(scenario);
    Ok(())
}

#[test]
fn should_finish_the_upload_when_the_handle_is_never_polled_or_dropped() -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let mut uploads = Uploads::hold();

    // Act
    let unpolled = submit(&engine, 0)?;
    drop(submit(&engine, 1)?);

    // Assert: the upload starts and settles with nobody asking.
    uploads.wait_for_one();
    uploads.release();
    let mut tx = engine.begin_tx(default_cf(&engine).id(), TransactionMode::ReadWrite)?;
    tx.put(b"last".to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::strict())?;
    fail::remove(UPLOAD);
    engine.shutdown(HANG_LIMIT)?;
    drop(unpolled);
    drop(scenario);
    Ok(())
}

#[test]
fn should_return_the_result_later_when_a_wait_times_out() -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let mut uploads = Uploads::hold();
    let mut handle = submit(&engine, 0)?;
    uploads.wait_for_one();

    // Act
    let timed_out = handle.wait(SHORT_WAIT);
    uploads.release();
    let sequence = answer(&mut handle)?;

    // Assert: the same answer stays, and the writer was not fenced.
    assert!(timed_out.is_none(), "{timed_out:?}");
    assert_eq!(handle.try_result().expect("answered")?, sequence);
    let mut next = submit(&engine, 1)?;
    assert!(answer(&mut next)? > sequence);
    fail::remove(UPLOAD);
    engine.shutdown(HANG_LIMIT)?;
    drop(scenario);
    Ok(())
}

#[test]
fn should_report_an_unknown_outcome_when_the_upload_fails_after_application() -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    fail::cfg("midge::cloud::refuse_seal_request", "return").expect("refuse the seal");

    // Act
    let answered = answer(&mut submit(&engine, 7)?);

    // Assert
    assert!(
        matches!(answered, Err(MidgeError::OutcomeUnknown(_))),
        "{answered:?}"
    );
    let read = engine.begin_tx(default_cf(&engine).id(), TransactionMode::ReadOnly)?;
    assert!(read.get(&7_u32.to_be_bytes())?.is_some(), "it was applied");
    drop(read);
    fail::remove("midge::cloud::refuse_seal_request");
    engine.shutdown(HANG_LIMIT)?;
    drop(scenario);
    Ok(())
}

#[test]
fn should_answer_every_handle_when_the_engine_shuts_down_during_an_upload() -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let mut uploads = Uploads::hold();
    let mut handles = (0..4)
        .map(|key| submit(&engine, key))
        .collect::<MidgeResult<Vec<_>>>()?;
    uploads.wait_for_one();

    // Act
    let busy = engine.shutdown(HANG_LIMIT);
    uploads.release();
    let answers = handles.iter_mut().map(answer).collect::<Vec<_>>();

    // Assert
    assert!(matches!(busy, Err(MidgeError::Busy(_))), "{busy:?}");
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
    fail::remove(UPLOAD);
    engine.shutdown(HANG_LIMIT)?;
    drop(scenario);
    Ok(())
}

#[test]
fn should_refuse_a_submission_when_too_many_commits_are_in_flight() -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let mut uploads = Uploads::hold();

    // Act
    let mut handles = Vec::new();
    let refused = loop {
        match submit(&engine, u32::try_from(handles.len()).expect("small")) {
            Ok(handle) => handles.push(handle),
            Err(error) => break error,
        }
        uploads.assert_held();
        assert!(
            handles.len() <= 4096,
            "nothing bounds the commits in flight"
        );
    };
    uploads.release();

    // Assert
    match refused {
        MidgeError::WriteStall(stall) => assert_eq!(stall.reason(), WriteStallReason::QueueFull),
        other => panic!("unexpected refusal: {other:?}"),
    }
    assert!(!handles.is_empty());
    for handle in &mut handles {
        answer(handle)?;
    }
    let mut next = submit(&engine, 0)?;
    answer(&mut next)?;
    fail::remove(UPLOAD);
    engine.shutdown(HANG_LIMIT)?;
    drop(scenario);
    Ok(())
}

#[test]
fn should_settle_at_application_when_a_strict_commit_still_uploads() -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let mut uploads = Uploads::hold();
    let mut handle = submit(&engine, 7)?;
    uploads.wait_for_one();

    // Act
    let settled = engine.settle_commits(default_cf(&engine).id(), HANG_LIMIT)?;
    let read = engine.begin_tx(default_cf(&engine).id(), TransactionMode::ReadOnly)?;
    let visible = read.get(&7_u32.to_be_bytes())?.is_some();
    drop(read);

    // Assert
    assert!(settled);
    assert!(visible);
    assert!(handle.try_result().is_none(), "answered before the upload");
    uploads.release();
    answer(&mut handle)?;
    fail::remove(UPLOAD);
    engine.shutdown(HANG_LIMIT)?;
    drop(scenario);
    Ok(())
}

#[test]
fn should_keep_submission_order_when_an_earlier_commit_is_still_checking() -> MidgeResult<()> {
    // Arrange: a published table makes the assertion check leave the loop.
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .runtime_response_timeout_for_testing(HANG_LIMIT)
            .build()?,
    )?;
    let family = default_cf(&engine);
    let other = engine.create_column_family("other")?;
    let mut seed = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    seed.put(b"seed".to_vec(), b"value".to_vec(), None)?;
    seed.commit(WriteOptions::strict())?;
    engine.flush_cf(&family)?;
    let (entered_tx, entered) = crossbeam::channel::unbounded();
    let (release, resume) = crossbeam::channel::bounded::<()>(0);
    fail::cfg_callback("midge::validation::before_snapshot_reads", move || {
        let _ = entered_tx.send(());
        let _ = resume.recv_timeout(HANG_LIMIT);
    })
    .expect("hold the check");
    let mut checked = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    checked.assert_value(b"seed".to_vec(), Some(b"value".to_vec()))?;
    checked.put(b"last".to_vec(), b"first".to_vec(), None)?;
    let mut plain = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    plain.put(b"last".to_vec(), b"second".to_vec(), None)?;
    let mut unrelated = engine.begin_tx(other.id(), TransactionMode::ReadWrite)?;
    unrelated.put(b"last".to_vec(), b"elsewhere".to_vec(), None)?;

    // Act
    let mut checked = checked.submit(WriteOptions::strict())?;
    entered.recv_timeout(HANG_LIMIT).expect("check held");
    let mut plain = plain.submit(WriteOptions::strict())?;
    // Another family does not wait for the held check.
    answer(&mut unrelated.submit(WriteOptions::strict())?)?;
    let overtook = plain.wait(SHORT_WAIT);
    drop(release);
    let first = answer(&mut checked)?;
    let second = answer(&mut plain)?;

    // Assert
    assert!(overtook.is_none(), "{overtook:?}");
    assert!(first < second);
    let read = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"last")?.expect("row").as_ref(), b"second");
    drop(read);
    fail::remove("midge::validation::before_snapshot_reads");
    engine.shutdown(HANG_LIMIT)?;
    drop(scenario);
    Ok(())
}
