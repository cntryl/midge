use super::{batch, point_frames, remote_view_with_backend, Dialect, Fixture, NoIdleMemory};
use cntryl_midge_core::common::{
    resource_budget::ResourceBudget, MidgeError, MidgeResult, OperationDeadline,
};
use cntryl_midge_core::io::traits::{ChargedRead, ReadObserver};
use cntryl_midge_core::types::KeyState;
use cntryl_midge_storage::cloud::{
    CloudBackend, CloudCallback, CloudDeleteCapability, CloudError, CloudEvent,
    CloudHeadCapability, CloudListCapability, CloudReadCapability, CloudRequestOptions,
    CloudStorage, CloudWriteCapability, ObjectMetadata,
};
use cntryl_midge_storage::{StorageBackend, StorageErrorKind, StoragePrecondition, StorageRequest};
use cntryl_midge_table::sst::read_memory::{IdleReadMemory, ReadMemory, ReadShare};
use std::ops::Range;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

const WATCHDOG: Duration = Duration::from_secs(5);

struct DeferredRange {
    key: String,
    extent: Range<u64>,
    expected: ObjectMetadata,
    request: CloudRequestOptions,
    reply: CloudCallback,
}

impl DeferredRange {
    fn native_response(&self, provider: &dyn CloudBackend) -> CloudEvent {
        let (send, event) = mpsc::channel();
        provider.submit_get_range_with_request(
            &self.key,
            self.extent.clone(),
            self.expected.clone(),
            self.request.clone(),
            send,
        );
        event.recv_timeout(WATCHDOG).expect("provider reply")
    }

    fn complete(self, provider: &dyn CloudBackend) {
        let _ = self.reply.send(self.native_response(provider));
    }

    fn fail(self, error: CloudError) {
        self.reply
            .send(CloudEvent::GetRange {
                key: self.key,
                start: self.extent.start,
                end: Some(self.extent.end),
                result: Err(error),
            })
            .expect("receiver of the failed range");
    }
}

struct DeferredProvider {
    inner: Arc<dyn CloudBackend>,
    extents: Mutex<Vec<Range<u64>>>,
    submitted: mpsc::Sender<DeferredRange>,
}

impl CloudReadCapability for DeferredProvider {
    fn supports_native_range_submission(&self) -> bool {
        true
    }

    cntryl_midge_storage::forward_cloud_backend!(
        inner; submit_get, submit_get_with_metadata, submit_get_range
    );

    fn submit_get_range_with_request(
        &self,
        key: &str,
        extent: Range<u64>,
        expected: ObjectMetadata,
        request: CloudRequestOptions,
        reply: CloudCallback,
    ) {
        if self.extents.lock().unwrap().contains(&extent) {
            self.submitted
                .send(DeferredRange {
                    key: key.into(),
                    extent,
                    expected,
                    request,
                    reply,
                })
                .expect("test receives the submitted range");
        } else {
            self.inner
                .submit_get_range_with_request(key, extent, expected, request, reply);
        }
    }
}

impl CloudHeadCapability for DeferredProvider {
    cntryl_midge_storage::forward_cloud_backend!(inner; submit_head);
}

impl CloudWriteCapability for DeferredProvider {
    cntryl_midge_storage::forward_cloud_backend!(inner; submit_put);
}

impl CloudDeleteCapability for DeferredProvider {
    cntryl_midge_storage::unsupported_cloud_backend!(submit_delete);
}

impl CloudListCapability for DeferredProvider {
    cntryl_midge_storage::unsupported_cloud_backend!(submit_list);
}

impl CloudBackend for DeferredProvider {}

fn deferred_provider(fixture: &Fixture) -> (Arc<DeferredProvider>, mpsc::Receiver<DeferredRange>) {
    let (submitted, requests) = mpsc::channel();
    let provider = Arc::new(DeferredProvider {
        inner: fixture.backend(),
        extents: Mutex::default(),
        submitted,
    });
    (provider, requests)
}

#[test]
fn should_submit_the_second_scattered_frame_before_the_first_reply() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let budget = ResourceBudget::new(4 * 1024 * 1024);
    let (provider, requests) = deferred_provider(&fixture);
    let view = remote_view_with_backend(&fixture, provider.clone());
    let reader = view.reader(budget.clone().into())?.without_cache();
    let frames = point_frames(&reader);
    let first = frames[0].offset..frames[0].offset + frames[0].size;
    let second = frames[2].offset..frames[2].offset + frames[2].size;
    assert!(first.end < second.start, "the data frames must be disjoint");
    *provider.extents.lock().unwrap() = vec![first.clone(), second.clone()];

    // Act
    let (overlapped, values) = std::thread::scope(|scope| {
        let read = scope.spawn(|| batch(&reader, &[0, 6]));
        let held = requests.recv_timeout(WATCHDOG).expect("first data GET");
        assert_eq!(held.extent, first);
        let overlapped = if let Ok(other) = requests.recv_timeout(Duration::from_secs(1)) {
            assert_eq!(other.extent, second);
            other.complete(provider.inner.as_ref());
            held.complete(provider.inner.as_ref());
            true
        } else {
            held.complete(provider.inner.as_ref());
            let other = requests.recv_timeout(WATCHDOG).expect("second data GET");
            assert_eq!(other.extent, second);
            other.complete(provider.inner.as_ref());
            false
        };
        (overlapped, read.join().expect("batch worker"))
    });

    // Assert
    let values = values?;
    assert_eq!(values.len(), 2);
    assert!(values.iter().all(
        |state| matches!(state, KeyState::Value(bytes, 1, ..) if bytes.as_ref() == [1; 1024])
    ));
    assert!(overlapped, "the second GET waited for the first reply");
    drop((values, reader));
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn should_use_validated_cached_frame_when_its_paired_read_failed() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let budget = ResourceBudget::new(4 * 1024 * 1024);
    let (provider, requests) = deferred_provider(&fixture);
    let view = remote_view_with_backend(&fixture, provider.clone());
    let reader = view.reader(budget.clone().into())?;
    let frames = point_frames(&reader);
    let first = frames[0].offset..frames[0].offset + frames[0].size;
    let second = frames[2].offset..frames[2].offset + frames[2].size;
    assert!(first.end < second.start);
    *provider.extents.lock().unwrap() = vec![first.clone(), second.clone()];
    let initial_decodes = reader.read_counts().1;

    // Act
    let result = std::thread::scope(|scope| {
        let lookup = scope.spawn(|| batch(&reader, &[0, 6]));
        let held = requests.recv_timeout(WATCHDOG).expect("first data GET");
        let failed = requests.recv_timeout(WATCHDOG).expect("paired data GET");
        assert_eq!(held.extent, first);
        assert_eq!(failed.extent, second);
        failed.fail(CloudError::Transport("injected paired GET failure".into()));
        provider
            .extents
            .lock()
            .unwrap()
            .retain(|extent| extent != &second);

        // The held first reply keeps the batch from demanding the second
        // frame until a separate lookup validates and caches it.
        let key = 6_u32.to_be_bytes();
        let (state, cover) = reader.raw_state_at(&key, 1).expect("warm the data page");
        assert!(matches!(
            state,
            KeyState::Value(bytes, 1, ..) if bytes.as_ref() == [1; 1024]
        ));
        assert!(cover.is_none());
        assert_eq!(reader.read_counts().1, initial_decodes + 1);
        assert_eq!(reader.raw_state_at(&key, 1).unwrap().1, None);
        assert_eq!(reader.read_counts().1, initial_decodes + 1);

        held.complete(provider.inner.as_ref());
        lookup.join().unwrap()
    });

    // Assert
    let values = result.expect("the validated cached frame must satisfy the batch");
    assert_eq!(values.len(), 2);
    assert!(values.iter().all(
        |state| matches!(state, KeyState::Value(bytes, 1, ..) if bytes.as_ref() == [1; 1024])
    ));
    assert_eq!(reader.read_counts().1, initial_decodes + 2);
    drop((values, reader));
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn should_withhold_batch_when_the_second_paired_response_is_invalid() -> MidgeResult<()> {
    for corrupt_payload in [true, false] {
        // Arrange
        let fixture = Fixture::new(Dialect::GcsXml);
        let budget = ResourceBudget::new(4 * 1024 * 1024);
        let (provider, requests) = deferred_provider(&fixture);
        let view = remote_view_with_backend(&fixture, provider.clone());
        let reader = view.reader(budget.clone().into())?.without_cache();
        let frames = point_frames(&reader);
        let first = frames[0].offset..frames[0].offset + frames[0].size;
        let second = frames[2].offset..frames[2].offset + frames[2].size;
        assert!(first.end < second.start);
        *provider.extents.lock().unwrap() = vec![first.clone(), second.clone()];
        let opened = budget.used();

        // Act
        let result = std::thread::scope(|scope| {
            let read = scope.spawn(|| {
                reader.try_batch_raw_states(
                    &[&0_u32.to_be_bytes(), &6_u32.to_be_bytes()],
                    1,
                    |_, _, _, _| {
                        panic!("an invalid paired frame exposed a partial batch");
                    },
                )
            });
            let good = requests.recv_timeout(WATCHDOG).expect("first data GET");
            let bad = requests.recv_timeout(WATCHDOG).expect("second data GET");
            assert_eq!(good.extent, first);
            assert_eq!(bad.extent, second);
            let mut response = bad.native_response(provider.inner.as_ref());
            let CloudEvent::GetRange {
                start,
                result: Ok(bytes),
                ..
            } = &mut response
            else {
                panic!("expected a valid native range response before injection");
            };
            if corrupt_payload {
                *bytes.last_mut().unwrap() ^= 1;
            } else {
                *start += 1;
            }
            bad.reply.send(response).unwrap();
            good.complete(provider.inner.as_ref());
            read.join().unwrap()
        });

        // Assert
        if corrupt_payload {
            assert!(matches!(result, Err(MidgeError::Corruption(_))));
        } else {
            assert!(matches!(
                result,
                Err(MidgeError::Io(error))
                    if error.to_string().contains("cloud range-pair response changed key or extent")
            ));
        }
        assert!(matches!(
            requests.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        assert_eq!(budget.used(), opened);
    }
    Ok(())
}

#[test]
fn should_read_scattered_frames_individually_when_pair_charge_is_denied() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let pool = ResourceBudget::new(4 * 1024 * 1024);
    let share = pool.child(2 * 1024 * 1024);
    let idle: Arc<dyn IdleReadMemory> = Arc::new(NoIdleMemory);
    let memory = ReadMemory::new(
        ReadShare::Data,
        share.clone(),
        pool.clone(),
        None,
        Arc::downgrade(&idle),
    );
    let (provider, requests) = deferred_provider(&fixture);
    let view = remote_view_with_backend(&fixture, provider.clone());
    let reader = view.reader(memory)?.without_cache();
    let frames = point_frames(&reader);
    let first = frames[0].offset..frames[0].offset + frames[0].size;
    let second = frames[2].offset..frames[2].offset + frames[2].size;
    assert!(first.end < second.start);
    let pair_charge = usize::try_from(frames[0].size + frames[2].size).unwrap();
    let available_bytes = pair_charge - 1;
    let pressure = share.reserve(
        share.limit() - share.used() - available_bytes,
        "concurrent cache pin",
    )?;
    let opened = pool.used();
    *provider.extents.lock().unwrap() = vec![first.clone(), second.clone()];

    // Act
    let values = std::thread::scope(|scope| {
        let read = scope.spawn(|| batch(&reader, &[0, 6]));
        let held = requests
            .recv_timeout(WATCHDOG)
            .expect("first exact data GET");
        assert_eq!(held.extent, first);
        assert!(matches!(
            requests.recv_timeout(Duration::from_secs(1)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        held.complete(provider.inner.as_ref());
        let following = requests
            .recv_timeout(WATCHDOG)
            .expect("second exact data GET");
        assert_eq!(following.extent, second);
        following.complete(provider.inner.as_ref());
        read.join().unwrap()
    })?;

    // Assert
    assert_eq!(values.len(), 2);
    assert!(values.iter().all(
        |state| matches!(state, KeyState::Value(bytes, 1, ..) if bytes.as_ref() == [1; 1024])
    ));
    drop(values);
    assert_eq!(pool.used(), opened);
    drop((pressure, reader));
    assert_eq!(pool.used(), 0);
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum RangeObservation {
    Started,
    Completed { bytes: u64, failed: bool },
}

#[derive(Default)]
struct Observer(Mutex<Vec<RangeObservation>>);

impl ReadObserver for Observer {
    fn remote_range_started(&self) {
        self.0.lock().unwrap().push(RangeObservation::Started);
    }

    fn remote_range_completed(&self, bytes: u64, _: Duration, failed: bool) {
        self.0
            .lock()
            .unwrap()
            .push(RangeObservation::Completed { bytes, failed });
    }
}

#[test]
fn should_keep_only_the_late_range_charge_when_a_paired_read_expires() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let key = "test/range-pair";
    let body = b"abcdefgh";
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .insert(fixture.dialect.path(key), (body.to_vec(), 1));
    let (provider, requests) = deferred_provider(&fixture);
    *provider.extents.lock().unwrap() = vec![0..1, 4..6];
    let storage = CloudStorage::new(provider.clone(), "db".into());
    let budget = ResourceBudget::new(3);
    let charges = || -> MidgeResult<[ChargedRead; 2]> {
        Ok([
            ChargedRead {
                offset: 0,
                len: 1,
                reservation: Arc::new(budget.reserve(1, "first test range")?),
            },
            ChargedRead {
                offset: 4,
                len: 2,
                reservation: Arc::new(budget.reserve(2, "second test range")?),
            },
        ])
    };
    let request = |timeout| {
        let expected = ObjectMetadata::with_generation(8, "\"1\"".into(), "1");
        StorageRequest::new(key, OperationDeadline::from_budget(timeout), WATCHDOG)
            .with_precondition(StoragePrecondition::IfMatch(expected))
    };
    let observer = Observer::default();
    let reads = charges()?;

    // Act
    let (held, late, [first, second]) = std::thread::scope(|scope| {
        let loading = scope.spawn(|| {
            storage
                .read_range_pair_request(request(Duration::from_secs(1)), reads, Some(&observer))
                .expect("native paired range")
        });
        let held = requests.recv_timeout(WATCHDOG).expect("first queued range");
        let following = requests
            .recv_timeout(WATCHDOG)
            .expect("second queued range");
        assert_eq!(held.extent, 0..1);
        assert_eq!(following.extent, 4..6);
        assert_eq!(
            *observer.0.lock().unwrap(),
            [RangeObservation::Started, RangeObservation::Started]
        );
        let late = held.native_response(provider.inner.as_ref());
        following.complete(provider.inner.as_ref());
        (held, late, loading.join().unwrap())
    });

    // Assert
    assert_eq!(first.unwrap_err().kind(), StorageErrorKind::Timeout);
    assert_eq!(second.unwrap(), b"ef");
    assert_eq!(
        *observer.0.lock().unwrap(),
        [
            RangeObservation::Started,
            RangeObservation::Started,
            RangeObservation::Completed {
                bytes: 2,
                failed: false
            },
            RangeObservation::Completed {
                bytes: 0,
                failed: true
            },
        ]
    );
    assert_eq!(
        budget.used(),
        1,
        "only the late provider still owns a charge"
    );
    assert!(matches!(&late, CloudEvent::GetRange { result: Ok(bytes), .. } if bytes == b"a"));
    assert!(held.reply.send(late).is_err());
    drop(held);
    assert_eq!(budget.used(), 0);

    let never_started = Observer::default();
    let [first, second] = storage
        .read_range_pair_request(request(Duration::ZERO), charges()?, Some(&never_started))
        .expect("known native provider");
    assert_eq!(first.unwrap_err().kind(), StorageErrorKind::Timeout);
    assert_eq!(second.unwrap_err().kind(), StorageErrorKind::Timeout);
    assert!(never_started.0.lock().unwrap().is_empty());
    assert!(matches!(
        requests.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    assert_eq!(budget.used(), 0);
    Ok(())
}
