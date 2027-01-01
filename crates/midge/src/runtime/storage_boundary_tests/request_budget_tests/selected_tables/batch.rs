use super::super::RangeTrace;
use super::*;
use crate::{
    CloudProviderConfig, CloudStorageLocation, Engine, OpenOptions, TransactionMode, WriteOptions,
};
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::simulation::clock::SimulatedClock;
use cntryl_midge_durability::selection::table::RemoteView;
use cntryl_midge_storage::cloud::CloudBackend;
use cntryl_midge_storage::remote_block_cache::RemoteBlockCache;
use cntryl_midge_table::sst::read_memory::{IdleReadMemory, ReadMemory, ReadShare};
use cntryl_midge_table::sst::types::BlockHandle;
use cntryl_midge_table::sst::v12::{Boundary, Reader};
use rand::{rngs::StdRng, RngExt, SeedableRng};

mod deferred;

fn remote_view(fixture: &Fixture) -> RemoteView {
    remote_view_with_backend(fixture, fixture.backend())
}

fn remote_view_with_backend(fixture: &Fixture, backend: Arc<dyn CloudBackend>) -> RemoteView {
    let fs = candidate(fixture);
    let cloud = Arc::new(CloudStorage::new(backend, "db".into()));
    let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
    let budget = ResourceBudget::new(4 * 1024 * 1024);
    let selected = ID
        .verify(fs.as_ref(), budget.clone().into())
        .unwrap()
        .bind_remote(&cloud, &deadline, &budget.into())
        .unwrap();
    selected.remote_view(fs, cloud, &deadline).unwrap()
}

fn point_frames(reader: &Reader<'_>) -> Vec<BlockHandle> {
    let mut frames = Vec::new();
    reader
        .visit_index(|entry| {
            if matches!(entry.boundary, Boundary::Point { .. }) {
                frames.push(entry.handle());
            }
            Ok(frames.len() < 4)
        })
        .unwrap();
    assert_eq!(frames.len(), 4);
    frames
}

fn batch(reader: &Reader<'_>, keys: &[u32]) -> MidgeResult<Vec<KeyState>> {
    let keys: Vec<_> = keys.iter().map(|n| n.to_be_bytes()).collect();
    let keys: Vec<_> = keys.iter().map(<[u8; 4]>::as_slice).collect();
    let mut states = Vec::new();
    assert!(reader.try_batch_raw_states(&keys, 1, |_, state, cover, _| {
        assert!(cover.is_none());
        states.push(state);
        Ok(())
    })?);
    Ok(states)
}

#[test]
fn should_share_cold_frame_reads_when_keys_overlap_or_request_adjacent_frames() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let budget = ResourceBudget::new(4 * 1024 * 1024);
    let view = remote_view(&fixture);
    let reader = view.reader(budget.clone().into())?.without_cache();
    let frames = point_frames(&reader);
    assert_eq!(frames[0].offset + frames[0].size, frames[1].offset);
    let opened = budget.used();

    for (keys, extents, decodes) in [
        (&[0, 1, 2][..], vec![(frames[0].offset, frames[0].size)], 1),
        (
            &[0, 1, 3][..],
            vec![(frames[0].offset, frames[0].size + frames[1].size)],
            2,
        ),
        (
            &[0, 1, 6][..],
            vec![
                (frames[0].offset, frames[0].size),
                (frames[2].offset, frames[2].size),
            ],
            2,
        ),
    ] {
        fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());
        let before = reader.read_counts().1;

        // Act
        let result = batch(&reader, keys)?;

        // Assert
        assert!(result.iter().all(
            |state| matches!(state, KeyState::Value(bytes, 1, ..) if bytes.as_ref() == [1; 1024])
        ));
        let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
        let mut requests: Vec<_> = trace
            .transfers
            .iter()
            .map(|read| (read.start, read.requested_bytes))
            .collect();
        requests.sort_unstable();
        assert_eq!(requests, extents);
        assert_eq!(reader.read_counts().1 - before, decodes);
        assert!(
            budget.used() > opened,
            "returned bytes retained their page charges"
        );
        drop(result);
        assert_eq!(budget.used(), opened);
    }
    drop(reader);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn should_use_warm_containing_cache_entry_when_scattered_batch_has_a_cold_frame() -> MidgeResult<()>
{
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let cache_fs = Arc::new(cntryl_midge_core::io::RealFs::new(fixture.directory.path()).unwrap());
    let cache = Arc::new(RemoteBlockCache::open(cache_fs, 4 * 1024 * 1024).unwrap());
    let budget = ResourceBudget::new(4 * 1024 * 1024);
    let view = remote_view(&fixture).with_block_cache(cache);
    let reader = view.reader(budget.clone().into())?.without_cache();
    let frames = point_frames(&reader);
    let opened = budget.used();
    fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());
    drop(batch(&reader, &[0, 3])?);
    let warmup = fixture.state.lock().unwrap().range_trace.take().unwrap();
    assert_eq!(warmup.transfers.len(), 1);
    assert_eq!(warmup.transfers[0].start, frames[0].offset);
    assert_eq!(
        warmup.transfers[0].requested_bytes,
        frames[0].size + frames[1].size,
    );
    fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());

    // Act
    let values = batch(&reader, &[0, 6])?;

    // Assert
    assert_eq!(values.len(), 2);
    assert!(values.iter().all(
        |state| matches!(state, KeyState::Value(bytes, 1, ..) if bytes.as_ref() == [1; 1024])
    ));
    let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
    assert_eq!(trace.transfers.len(), 1);
    assert_eq!(trace.transfers[0].start, frames[2].offset);
    assert_eq!(trace.transfers[0].requested_bytes, frames[2].size);
    drop(values);
    assert_eq!(budget.used(), opened);
    drop(reader);
    assert_eq!(budget.used(), 0);
    Ok(())
}

struct NoIdleMemory;

impl IdleReadMemory for NoIdleMemory {
    fn idle_bytes(&self, _: ReadShare) -> usize {
        0
    }
    fn evict(&self, _: ReadShare) -> Option<usize> {
        None
    }
}

#[test]
fn should_keep_decoding_shared_frames_once_when_the_batch_window_cannot_be_admitted(
) -> MidgeResult<()> {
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
    let view = remote_view(&fixture);
    let reader = view.reader(memory)?.without_cache();
    let frames = point_frames(&reader);
    let held = share.reserve(share.limit() - share.used() - 2048, "concurrent cache pin")?;
    let opened = pool.used();
    fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());

    // Act
    let states = batch(&reader, &[0, 1, 3])?;

    // Assert
    assert_eq!(states.len(), 3);
    let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
    let requests: Vec<_> = trace
        .transfers
        .iter()
        .map(|read| (read.start, read.requested_bytes))
        .collect();
    assert_eq!(
        requests,
        [
            (frames[0].offset, frames[0].size),
            (frames[1].offset, frames[1].size)
        ]
    );
    assert_eq!(reader.read_counts().1, 2);
    drop(states);
    assert_eq!(pool.used(), opened);
    let routing_pressure = share.reserve(share.limit() - share.used(), "concurrent routing")?;
    assert!(!reader.try_batch_raw_states(
        &[&0_u32.to_be_bytes(), &1_u32.to_be_bytes()],
        1,
        |_, _, _, _| { panic!("a declined batch delivered a result") }
    )?);
    assert_eq!(reader.read_counts().1, 2);
    assert!(matches!(
        reader.raw_state_at(&0_u32.to_be_bytes(), 1)?.0,
        KeyState::Value(..)
    ));
    drop((routing_pressure, held, reader));
    assert_eq!(pool.used(), 0);
    Ok(())
}

#[test]
fn should_fail_the_whole_batch_when_the_shared_get_fails_or_a_frame_is_corrupt() {
    for failure in ["rejected", "generation", "crc"] {
        // Arrange
        let fixture = Fixture::new(Dialect::GcsXml);
        let budget = ResourceBudget::new(4 * 1024 * 1024);
        let view = remote_view(&fixture);
        let reader = view.reader(budget.clone().into()).unwrap().without_cache();
        let frames = point_frames(&reader);
        let opened = budget.used();
        let path = fixture.dialect.path(&ID.remote_key());
        {
            let mut state = fixture.state.lock().unwrap();
            state.range_trace = Some(RangeTrace {
                reject_next: failure == "rejected",
                ..RangeTrace::default()
            });
            let (bytes, generation) = state.objects.get_mut(&path).unwrap();
            match failure {
                "generation" => *generation += 1,
                "crc" => {
                    bytes[usize::try_from(frames[1].offset + frames[1].size - 1).unwrap()] ^= 1;
                }
                _ => (),
            }
        }

        // Act
        let result = batch(&reader, &[0, 1, 3]);

        // Assert
        assert!(
            matches!(result, Err(MidgeError::Corruption(_))),
            "{failure}: {result:?}"
        );
        let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
        assert_eq!(
            trace.transfers.len(),
            1,
            "the failed window must not be retried as exact reads"
        );
        assert_eq!(
            trace.transfers[0].requested_bytes,
            frames[0].size + frames[1].size
        );
        assert_eq!(trace.transfers[0].failed, failure != "crc");
        assert_eq!(budget.used(), opened);
    }
}

fn cloud_engine(fixture: &Fixture, clock: SimulatedClock) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::cloud(
            fixture.directory.path(),
            CloudStorageLocation::new(
                CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                "db/",
            ),
        )
        .object_store_for_testing(fixture.backend())
        .background_compaction(false)
        .lease_clock_for_testing(Arc::new(clock))
        .build()?,
    )
}

fn flush_points(engine: &Engine, keys: &[u8], version: u8) -> MidgeResult<()> {
    let cf = engine.get_column_family("default").unwrap();
    let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    let mut rng = StdRng::seed_from_u64(u64::from(version));
    for &key in keys {
        let mut value = vec![0; crate::config::SST_BLOCK_SIZE + 1];
        rng.fill(value.as_mut_slice());
        value[0] = version;
        tx.put(vec![key], value, None)?;
    }
    tx.commit(WriteOptions::cloud_strict())?;
    engine.flush_cf(&cf)
}

fn sst_paths(fixture: &Fixture) -> Vec<String> {
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .keys()
        .filter(|key| std::path::Path::new(key).extension() == Some(std::ffi::OsStr::new("sst")))
        .cloned()
        .collect()
}

#[test]
fn should_skip_a_decided_keys_frame_when_another_key_needs_the_older_table() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let engine = cloud_engine(&fixture, SimulatedClock::new())?;
    flush_points(&engine, b"abcdef", 1)?;
    let [older]: [String; 1] = sst_paths(&fixture).try_into().unwrap();
    flush_points(&engine, b"af", 2)?;
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());

    // Act
    let values = tx.batch_get(&[b"a", b"d"])?;

    // Assert: `a` is the obsolete first frame in the old object. `d` must
    // still touch that object and read its exact, later data frame.
    let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
    let older_reads: Vec<_> = trace
        .transfers
        .iter()
        .filter(|read| read.path == older)
        .collect();
    assert_eq!(older_reads.len(), 1);
    assert!(older_reads[0].start > 0);
    assert_eq!(values[0].as_ref().unwrap()[0], 2);
    assert_eq!(values[1].as_ref().unwrap()[0], 1);
    assert_eq!(values, vec![tx.get(b"a")?, tx.get(b"d")?]);
    Ok(())
}

#[test]
fn should_withhold_the_whole_batch_when_the_lease_expires_during_a_shared_get() -> MidgeResult<()> {
    for reject in [false, true] {
        // Arrange
        let fixture = Fixture::new(Dialect::GcsXml);
        let clock = SimulatedClock::new();
        let engine = cloud_engine(&fixture, clock.clone())?;
        flush_points(&engine, b"abcdef", 3)?;
        let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
        fixture.state.lock().unwrap().range_trace = Some(RangeTrace {
            reject_next: reject,
            before_reply: Some(Box::new(move || clock.advance(Duration::from_hours(1)))),
            ..RangeTrace::default()
        });

        // Act
        let result = tx.batch_get(&[b"a", b"b"]);

        // Assert
        assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
        assert!(matches!(tx.batch_get(&[]), Err(MidgeError::Fenced(_))));
        let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
        assert_eq!(trace.transfers.len(), 1);
        assert_eq!(trace.transfers[0].start, 0);
        assert!(trace.transfers[0].requested_bytes > 2 * crate::config::SST_BLOCK_SIZE as u64);
        assert_eq!(trace.transfers[0].failed, reject);
    }
    Ok(())
}

#[test]
fn should_leave_a_suffix_unread_when_a_bounded_batch_fills() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let engine = cloud_engine(&fixture, SimulatedClock::new())?;
    flush_points(&engine, b"abcdef", 1)?;
    let [first_table]: [String; 1] = sst_paths(&fixture).try_into().unwrap();
    flush_points(&engine, b"ghijkl", 2)?;
    let second_table = sst_paths(&fixture)
        .into_iter()
        .find(|path| *path != first_table)
        .unwrap();
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());

    // Act
    let limit = crate::config::SST_BLOCK_SIZE + 1;
    let prefix = tx.batch_get_bounded(&[b"a", b"g"], limit)?;
    let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();

    // Assert
    assert_eq!(prefix.len(), 1);
    let value = prefix[0].as_ref().unwrap();
    assert_eq!(value.len(), limit);
    assert_eq!(value[0], 1);
    assert!(trace.transfers.iter().any(|read| read.path == first_table));
    assert!(trace.transfers.iter().all(|read| read.path != second_table));

    fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());
    let suffix = tx.get(b"g")?.unwrap();
    let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
    assert_eq!(suffix[0], 2);
    assert!(trace.transfers.iter().any(|read| read.path == second_table));
    Ok(())
}

#[test]
fn should_combine_provider_reads_when_a_bounded_batch_reads_neighbouring_keys() -> MidgeResult<()> {
    // Arrange: every row fills a page of its own, and each read starts cold.
    let keys: Vec<u8> = (0..30).collect();
    let cold_read = |bounded: bool| -> MidgeResult<_> {
        let fixture = Fixture::new(Dialect::GcsXml);
        let engine = cloud_engine(&fixture, SimulatedClock::new())?;
        flush_points(&engine, &keys, 1)?;
        let keys: Vec<_> = keys.chunks(1).collect();
        let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
        fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());
        let values = if bounded {
            tx.batch_get_bounded(&keys, usize::MAX)?
        } else {
            tx.batch_get(&keys)?
        };
        let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
        Ok((values, trace.transfers.len()))
    };

    // Act
    let (expected, whole) = cold_read(false)?;
    let (values, bounded) = cold_read(true)?;

    // Assert: groups of 1, 4 and 16 rows come before the last one.
    assert_eq!(values, expected);
    assert!(whole < 10, "{whole} requests for the whole batch");
    assert!(bounded <= whole + 3, "{bounded} against {whole} requests");
    Ok(())
}

#[test]
fn should_read_no_row_past_the_limit_when_values_have_one_size() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let engine = cloud_engine(&fixture, SimulatedClock::new())?;
    flush_points(&engine, b"abcdefgh", 1)?;
    let keys: Vec<_> = b"abcdefgh".chunks(1).collect();
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;

    // Act
    let prefix = tx.batch_get_bounded(&keys, 5 * (crate::config::SST_BLOCK_SIZE + 1))?;

    // Assert: the row after the prefix still has to come from the provider.
    assert_eq!(prefix.len(), 5);
    fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());
    assert!(tx.get(b"f")?.is_some());
    let trace = fixture.state.lock().unwrap().range_trace.take().unwrap();
    assert_eq!(trace.transfers.len(), 1);
    Ok(())
}

#[test]
fn should_return_the_prefix_when_a_damaged_row_lies_past_the_limit() -> MidgeResult<()> {
    // Arrange: after a tiny first value, the next group reaches past `b`.
    let fixture = Fixture::new(Dialect::GcsXml);
    let engine = cloud_engine(&fixture, SimulatedClock::new())?;
    let cf = engine.get_column_family("default").unwrap();
    let mut writer = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    writer.put(b"a".to_vec(), vec![1], None)?;
    writer.put(b"b".to_vec(), vec![2; 100], None)?;
    writer.commit(WriteOptions::cloud_strict())?;
    engine.flush_cf(&cf)?;
    let intact = sst_paths(&fixture);
    flush_points(&engine, b"c", 3)?;
    let damaged = sst_paths(&fixture)
        .into_iter()
        .find(|path| !intact.contains(path))
        .unwrap();
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .get_mut(&damaged)
        .unwrap()
        .0[1000] ^= 1;
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    let keys: [&[u8]; 3] = [b"a", b"b", b"c"];

    // Act
    let prefix = tx.batch_get_bounded(&keys, 101)?;
    let rest = tx.batch_get_bounded(&keys[2..], 101);

    // Assert
    assert_eq!(prefix, [Some(vec![1].into()), Some(vec![2; 100].into())]);
    assert!(matches!(rest, Err(MidgeError::Corruption(_))), "{rest:?}");
    Ok(())
}

#[test]
fn should_withhold_a_bounded_batch_when_its_first_fetch_loses_authority() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let clock = SimulatedClock::new();
    let engine = cloud_engine(&fixture, clock.clone())?;
    flush_points(&engine, b"abcdef", 3)?;
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    fixture.state.lock().unwrap().range_trace = Some(RangeTrace {
        before_reply: Some(Box::new(move || clock.advance(Duration::from_hours(1)))),
        ..RangeTrace::default()
    });

    // Act
    let result = tx.batch_get_bounded(&[b"a", b"b"], 1);

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    assert!(matches!(
        tx.batch_get_bounded(&[], 1),
        Err(MidgeError::Fenced(_))
    ));
    Ok(())
}

/// Four neighbouring data pages of one remote table behind a local disk cache,
/// read without the memory cache so only the disk cache can spare a request.
struct PagesOnDisk {
    fixture: Fixture,
    view: RemoteView,
}

/// A key in each of the first three data pages.
const PAGE_KEYS: [u32; 3] = [0, 3, 6];

impl PagesOnDisk {
    fn new() -> Self {
        let fixture = Fixture::new(Dialect::GcsXml);
        let cache_fs =
            Arc::new(cntryl_midge_core::io::RealFs::new(fixture.directory.path()).unwrap());
        let cache = Arc::new(RemoteBlockCache::open(cache_fs, 4 * 1024 * 1024).unwrap());
        let view = remote_view(&fixture).with_block_cache(cache);
        Self { fixture, view }
    }

    fn reader(&self) -> Reader<'_> {
        self.view
            .reader(ResourceBudget::new(4 * 1024 * 1024).into())
            .unwrap()
            .without_cache()
    }

    fn cache_one_at_a_time(reader: &Reader<'_>, keys: &[u32]) {
        for key in keys {
            reader.raw_state_at(&key.to_be_bytes(), 1).unwrap();
        }
    }

    /// The `(offset, bytes)` of each provider range request `read` makes.
    fn requests<T>(&self, read: impl FnOnce() -> T) -> (T, Vec<(u64, u64)>) {
        self.fixture.state.lock().unwrap().range_trace = Some(RangeTrace::default());
        let result = read();
        let trace = self.fixture.state.lock().unwrap().range_trace.take();
        let requests = trace
            .unwrap()
            .transfers
            .iter()
            .map(|read| (read.start, read.requested_bytes))
            .collect();
        (result, requests)
    }
}

fn assert_page_rows(states: &[KeyState]) {
    assert_eq!(states.len(), PAGE_KEYS.len());
    assert!(states.iter().all(
        |state| matches!(state, KeyState::Value(bytes, 1, ..) if bytes.as_ref() == [1; 1024])
    ));
}

#[test]
fn should_make_no_provider_request_when_a_batch_covers_pages_cached_one_at_a_time(
) -> MidgeResult<()> {
    // Arrange
    let pages = PagesOnDisk::new();
    let reader = pages.reader();
    PagesOnDisk::cache_one_at_a_time(&reader, &PAGE_KEYS);

    // Act
    let (states, requests) = pages.requests(|| batch(&reader, &PAGE_KEYS));

    // Assert
    assert_page_rows(&states?);
    assert_eq!(requests, []);
    Ok(())
}

#[test]
fn should_download_the_range_when_one_neighbouring_entry_is_missing() -> MidgeResult<()> {
    // Arrange: the middle page was never read.
    let pages = PagesOnDisk::new();
    let reader = pages.reader();
    let frames = point_frames(&reader);
    PagesOnDisk::cache_one_at_a_time(&reader, &[PAGE_KEYS[0], PAGE_KEYS[2]]);

    // Act
    let (states, requests) = pages.requests(|| batch(&reader, &PAGE_KEYS));

    // Assert
    assert_page_rows(&states?);
    let whole = frames[..3].iter().map(|frame| frame.size).sum();
    assert_eq!(requests, [(frames[0].offset, whole)]);
    Ok(())
}

#[test]
fn should_fall_back_to_the_provider_when_a_joined_entry_is_corrupt() -> MidgeResult<()> {
    // Arrange: damage the middle page's entry on local disk.
    let pages = PagesOnDisk::new();
    let reader = pages.reader();
    let frames = point_frames(&reader);
    PagesOnDisk::cache_one_at_a_time(&reader, &PAGE_KEYS);
    let suffix = format!("-{:016x}-{:x}.blk", frames[1].offset, frames[1].size);
    let entry = std::fs::read_dir(pages.fixture.directory.path().join("sst-cache"))?
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_str().unwrap().ends_with(&suffix))
        .unwrap();
    let mut bytes = std::fs::read(&entry)?;
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&entry, bytes)?;

    // Act
    let (states, requests) = pages.requests(|| batch(&reader, &PAGE_KEYS));

    // Assert
    assert_page_rows(&states?);
    let whole = frames[..3].iter().map(|frame| frame.size).sum();
    assert_eq!(requests, [(frames[0].offset, whole)]);
    Ok(())
}
