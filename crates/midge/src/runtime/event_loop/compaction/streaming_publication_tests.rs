//! Corrupt streaming uploads must fail before compaction reaches manifest authority.

use super::EventLoop;
use crate::runtime::{ResponseRouter, RuntimeConfig, RuntimeState};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::types::EntryType;
use cntryl_midge_storage::cloud::{
    CloudBackend, CloudCallback, CloudEvent, CloudHeadCapability, CloudReadCapability,
    CloudStorage, CloudWriteCapability, MockCloudBackend,
};
use cntryl_midge_storage::{StorageFileUpload, StorageWriteReceipt};
use cntryl_midge_table::sst::{FsSstFactoryIo, SstFactory as _};
use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

const LARGE_VALUE_BYTES: usize = 32 * 1024;
const LARGE_ROW_COUNT: usize = 350;
const UPLOAD_WAIT: Duration = Duration::from_mins(2);
const SETTLE_WAIT: Duration = Duration::from_mins(2);

struct CorruptingMultipartBackend {
    inner: MockCloudBackend,
    corrupted_parts: AtomicUsize,
    uploaded: parking_lot::Mutex<Vec<(String, usize)>>,
    output_read_opens: Arc<AtomicUsize>,
    output_read_opens_before_upload: AtomicUsize,
    corrupt_uploaded_part: std::sync::atomic::AtomicBool,
    mutate_local_output_before_upload: std::sync::atomic::AtomicBool,
    output_fs: parking_lot::Mutex<Option<Arc<CompactionOutputReadCountingFs>>>,
    local_output_mutations: AtomicUsize,
    held_delete: parking_lot::Mutex<Option<mpsc::Receiver<()>>>,
}

impl CorruptingMultipartBackend {
    fn new(output_read_opens: Arc<AtomicUsize>) -> Self {
        Self {
            inner: MockCloudBackend::new(),
            corrupted_parts: AtomicUsize::new(0),
            uploaded: parking_lot::Mutex::new(Vec::new()),
            output_read_opens,
            output_read_opens_before_upload: AtomicUsize::new(0),
            corrupt_uploaded_part: std::sync::atomic::AtomicBool::new(true),
            mutate_local_output_before_upload: std::sync::atomic::AtomicBool::new(false),
            output_fs: parking_lot::Mutex::new(None),
            local_output_mutations: AtomicUsize::new(0),
            held_delete: parking_lot::Mutex::new(None),
        }
    }

    fn upload_unaltered(&self) {
        self.corrupt_uploaded_part.store(false, Ordering::Release);
    }

    /// The next delete waits until the returned sender is used.
    fn hold_next_delete(&self) -> mpsc::Sender<()> {
        let (release, held) = mpsc::channel();
        *self.held_delete.lock() = Some(held);
        release
    }

    fn holds(&self, key: &str) -> bool {
        let (tx, rx) = mpsc::channel();
        self.inner.submit_head(key, tx);
        matches!(
            rx.recv().expect("HEAD completion"),
            CloudEvent::Head { result: Ok(_), .. }
        )
    }

    fn mutate_local_output_before_upload(&self) {
        self.corrupt_uploaded_part.store(false, Ordering::Release);
        self.mutate_local_output_before_upload
            .store(true, Ordering::Release);
    }

    fn mutate_local_output_if_requested(&self) {
        if !self
            .mutate_local_output_before_upload
            .swap(false, Ordering::AcqRel)
        {
            return;
        }
        let fs = self
            .output_fs
            .lock()
            .as_ref()
            .cloned()
            .expect("test backend has the compaction output filesystem");
        fs.mutate_latest_output()
            .expect("mutate finalized local SST before provider upload");
        self.local_output_mutations.fetch_add(1, Ordering::AcqRel);
    }
}

struct CompactionOutputReadCountingFs {
    inner: Arc<dyn cntryl_midge_core::io::Fs>,
    output_paths: parking_lot::Mutex<HashSet<String>>,
    read_opens: Arc<AtomicUsize>,
}

impl CompactionOutputReadCountingFs {
    fn reset(&self) {
        self.output_paths.lock().clear();
        self.read_opens.store(0, Ordering::Release);
    }

    fn record_read_open(&self, path: &cntryl_midge_core::io::FsPath) {
        if self.output_paths.lock().contains(&path.0) {
            self.read_opens.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn is_sst_path(path: &cntryl_midge_core::io::FsPath) -> bool {
        Path::new(&path.0)
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("sst"))
    }

    fn mutate_latest_output(&self) -> cntryl_midge_core::io::FsResult<()> {
        let output_path = self
            .output_paths
            .lock()
            .iter()
            .next()
            .cloned()
            .ok_or_else(|| {
                cntryl_midge_core::io::FsError::Io("no finalized compaction output".into())
            })?;
        let mut file = self.inner.open(
            &cntryl_midge_core::io::FsPath::new(output_path),
            cntryl_midge_core::io::OpenOptions {
                mode: cntryl_midge_core::io::OpenMode::ReadWrite,
                create: false,
                create_new: false,
                truncate: false,
            },
        )?;
        let first_byte = file.read_at(0, 1)?[0] ^ 1;
        file.write_at(0, crate::Bytes::from(vec![first_byte]))?;
        file.sync(cntryl_midge_core::io::Durability::Durable)
    }
}

impl cntryl_midge_core::io::ReadFs for CompactionOutputReadCountingFs {
    fn open_read(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::ReadFile + '_>> {
        self.record_read_open(path);
        self.inner.open_read(path)
    }

    fn exists(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<bool> {
        self.inner.exists(path)
    }

    fn metadata(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<cntryl_midge_core::io::traits::Metadata> {
        self.inner.metadata(path)
    }

    fn list_dir(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Vec<cntryl_midge_core::io::traits::DirEntry>> {
        self.inner.list_dir(path)
    }
}

impl cntryl_midge_core::io::Fs for CompactionOutputReadCountingFs {
    fn persistent_handle_capability(
        &self,
    ) -> Option<&dyn cntryl_midge_core::io::PersistentHandleFs> {
        Some(self)
    }

    fn host_addressing(&self) -> Option<cntryl_midge_core::io::HostAddressing<'_>> {
        self.inner.host_addressing()
    }

    fn open(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        options: cntryl_midge_core::io::OpenOptions,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::File + '_>> {
        if options.mode == cntryl_midge_core::io::OpenMode::ReadOnly {
            self.record_read_open(path);
        } else if Self::is_sst_path(path) && (options.create || options.create_new) {
            self.output_paths.lock().insert(path.0.clone());
        }
        self.inner.open(path, options)
    }

    fn remove_file(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.remove_file(path)
    }

    fn create_dir_all(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.create_dir_all(path)
    }

    fn remove_dir_all(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.remove_dir_all(path)
    }

    fn sync_dir(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        durability: cntryl_midge_core::io::Durability,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.sync_dir(path, durability)
    }

    fn rename_atomic(
        &self,
        from: &cntryl_midge_core::io::FsPath,
        to: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.rename_atomic(from, to)?;
        if Self::is_sst_path(to) {
            self.output_paths.lock().insert(to.0.clone());
        }
        Ok(())
    }
}

impl cntryl_midge_core::io::PersistentHandleFs for CompactionOutputReadCountingFs {
    fn open_persistent(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        options: cntryl_midge_core::io::OpenOptions,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::File>> {
        if options.mode == cntryl_midge_core::io::OpenMode::ReadOnly {
            self.record_read_open(path);
        } else if Self::is_sst_path(path) && (options.create || options.create_new) {
            self.output_paths.lock().insert(path.0.clone());
        }
        cntryl_midge_core::io::open_persistent_handle(self.inner.as_ref(), path, options)
    }
}

impl CloudReadCapability for CorruptingMultipartBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner;
        submit_get, submit_get_with_metadata, submit_get_range, submit_get_range_with_identity);
}

impl CloudWriteCapability for CorruptingMultipartBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_put);

    fn supports_file_upload(&self) -> bool {
        true
    }

    fn write_file_with_receipt(
        &self,
        key: &str,
        source: StorageFileUpload,
        options: cntryl_midge_storage::cloud::CloudRequestOptions,
        callback: CloudCallback,
    ) {
        use cntryl_midge_storage::cloud::CloudError;
        self.mutate_local_output_if_requested();

        self.output_read_opens_before_upload.store(
            self.output_read_opens.load(Ordering::Acquire),
            Ordering::Release,
        );

        let Ok(capacity) = usize::try_from(source.size) else {
            let _ = callback.send(CloudEvent::PutReceipt {
                key: key.into(),
                result: Err(CloudError::Protocol("test upload exceeds usize".into())),
            });
            return;
        };
        let mut bytes = Vec::with_capacity(capacity);
        let mut offset = 0_u64;
        let mut part_ordinal = 0_usize;
        let mut part_was_corrupted = false;
        while offset < source.size {
            let end = offset
                .saturating_add(source.part_size as u64)
                .min(source.size);
            let mut part = match source.file.read_at(offset, end - offset) {
                Ok(part) if part.len() as u64 == end - offset => part.to_vec(),
                Ok(_) => {
                    let _ = callback.send(CloudEvent::PutReceipt {
                        key: key.into(),
                        result: Err(CloudError::Protocol("short multipart source read".into())),
                    });
                    return;
                }
                Err(error) => {
                    let _ = callback.send(CloudEvent::PutReceipt {
                        key: key.into(),
                        result: Err(CloudError::Protocol(error.to_string())),
                    });
                    return;
                }
            };
            if part_ordinal == 0 && self.corrupt_uploaded_part.load(Ordering::Acquire) {
                part[0] ^= 1;
                part_was_corrupted = true;
                self.corrupted_parts.fetch_add(1, Ordering::AcqRel);
            }
            bytes.extend_from_slice(&part);
            offset = end;
            part_ordinal += 1;
        }
        let checksum = crc32c::crc32c(&bytes);
        let altered = part_was_corrupted || self.local_output_mutations.load(Ordering::Acquire) > 0;
        assert_eq!(
            checksum != source.content_crc32c,
            altered,
            "only an altered multipart body differs from the finalized local SST"
        );
        let uploaded_size = bytes.len();
        self.uploaded.lock().push((key.to_string(), uploaded_size));

        let (tx, rx) = mpsc::channel();
        self.inner.submit_put_with_reservation(
            key,
            bytes,
            options.headers_with_deadline(),
            options.reservation,
            tx,
        );
        if !matches!(
            rx.recv_timeout(UPLOAD_WAIT),
            Ok(CloudEvent::Put { result: Ok(()), .. })
        ) {
            let _ = callback.send(CloudEvent::PutReceipt {
                key: key.into(),
                result: Err(CloudError::Protocol("mock part upload failed".into())),
            });
            return;
        }

        let (tx, rx) = mpsc::channel();
        self.inner.submit_head(key, tx);
        let metadata = match rx.recv_timeout(UPLOAD_WAIT) {
            Ok(CloudEvent::Head {
                result: Ok(metadata),
                ..
            }) => metadata,
            event => {
                let _ = callback.send(CloudEvent::PutReceipt {
                    key: key.into(),
                    result: Err(CloudError::Protocol(format!(
                        "mock uploaded object has no identity: {event:?}"
                    ))),
                });
                return;
            }
        };
        let _ = callback.send(CloudEvent::PutReceipt {
            key: key.into(),
            result: Ok(Some(StorageWriteReceipt {
                metadata,
                content_crc32c: checksum,
            })),
        });
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for CorruptingMultipartBackend {
    fn submit_delete(&self, key: &str, headers: Vec<(String, String)>, callback: CloudCallback) {
        let held = self.held_delete.lock().take();
        if let Some(release) = held {
            release
                .recv_timeout(SETTLE_WAIT)
                .expect("the held delete is released");
        }
        self.inner.submit_delete(key, headers, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudListCapability for CorruptingMultipartBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl CloudHeadCapability for CorruptingMultipartBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}

impl CloudBackend for CorruptingMultipartBackend {}

fn add_l0_input(
    event_loop: &mut EventLoop,
    factory: &FsSstFactoryIo,
    generation: u64,
    start: usize,
    count: usize,
    value: &[u8],
) -> MidgeResult<cntryl_midge_durability::metadata::FileMeta> {
    let name = cntryl_midge_core::cloud_layout::file_name(0, 0, generation);
    let mut writer = factory.create()?;
    for ordinal in start..start + count {
        let key = format!("part-{ordinal:04}");
        writer.add_sorted_with_meta(
            key.as_bytes(),
            Some(value),
            generation,
            EntryType::Put,
            None,
        )?;
    }
    let finalized = writer
        .finish_to_path_with_summary(Path::new(&name))?
        .expect("sorted SST finalization summary");
    let summary = finalized.summary.expect("SST key and sequence summary");
    let metadata = cntryl_midge_durability::metadata::FileMeta {
        name,
        cf_id: 0,
        level: 0,
        sst_seq: generation,
        size_bytes: finalized.size_bytes,
        content_crc32c: Some(finalized.content_crc32c),
        smallest_key: Some(summary.smallest_key),
        largest_key: Some(summary.largest_key),
        smallest_seq: Some(summary.smallest_seq),
        largest_seq: Some(summary.largest_seq),
        key_bounds_complete: true,
        ..Default::default()
    };
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .push(metadata.clone());
    Ok(metadata)
}

fn manifest_names(manifest: &cntryl_midge_durability::metadata::Manifest) -> Vec<String> {
    let mut names = manifest
        .files
        .iter()
        .map(|file| file.name.clone())
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn event_loop_with_corrupting_storage(
    path: &Path,
    backend: &Arc<CorruptingMultipartBackend>,
) -> MidgeResult<(EventLoop, Arc<CompactionOutputReadCountingFs>)> {
    let cloud_backend: Arc<dyn cntryl_midge_storage::cloud::CloudBackend> = backend.clone();
    let cloud = Arc::new(CloudStorage::new(cloud_backend, String::new()));
    let hybrid = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::new(128 * 1024 * 1024),
    ));
    let mut state = RuntimeState::new(path.to_path_buf(), false);
    let counting_fs = Arc::new(CompactionOutputReadCountingFs {
        inner: Arc::clone(&state.fs),
        output_paths: parking_lot::Mutex::new(HashSet::new()),
        read_opens: Arc::clone(&backend.output_read_opens),
    });
    *backend.output_fs.lock() = Some(Arc::clone(&counting_fs));
    state.fs = counting_fs.clone();
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&state.fs, path)?;
    cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
        &state.fs,
        &state.manifest,
    )
    .map_err(MidgeError::Internal)?;
    let (wake_tx, _wake_rx) = crossbeam::channel::unbounded();
    let event_loop = EventLoop::new(
        state,
        false,
        Arc::new(ResponseRouter::new()),
        RuntimeConfig {
            background_compaction: false,
            compaction_concurrency: 1,
            compaction_memory_limit: 128 * 1024 * 1024,
            target_sst_size: 64 * 1024 * 1024,
            hybrid_storage: Some(hybrid),
            ..RuntimeConfig::default()
        },
        crate::runtime::event_loop::FlushWorkerMode::Background(wake_tx),
    )?;
    Ok((event_loop, counting_fs))
}

fn add_large_inputs_and_plan(
    event_loop: &mut EventLoop,
    hybrid: &cntryl_midge_storage::HybridStorage,
) -> MidgeResult<(Vec<String>, crate::compaction::CompactionPlan)> {
    let factory = FsSstFactoryIo::new(
        cntryl_midge_core::io::subdirectory(Arc::clone(&event_loop.state.fs), "sst"),
        64 * 1024,
    )
    .with_compression_policy(cntryl_midge_core::codec::CompressionPolicy::Fixed(
        cntryl_midge_core::codec::CompressionAlgo::None,
    ));
    let value = vec![0x5a; LARGE_VALUE_BYTES];
    let first = add_l0_input(event_loop, &factory, 1, 0, LARGE_ROW_COUNT, &value)?;
    let duplicate = add_l0_input(event_loop, &factory, 2, 0, 1, &value)?;
    event_loop.state.sequence = 2;
    event_loop.state.applied_sequence = 2;
    let initial_names = manifest_names(&event_loop.state.manifest);
    cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
        &event_loop.state.fs,
        &event_loop.state.manifest,
    )
    .map_err(MidgeError::Internal)?;

    let mut actor = crate::runtime::actors::CompactionActor::new_with_config(
        Arc::new(factory),
        crate::compaction::LeveledCompactionConfig::default(),
    );
    actor.set_l0_file_count_threshold(2);
    actor.set_execution_limits(64 * 1024 * 1024, 128 * 1024 * 1024);
    actor.configure_concurrency(1)?;
    actor.configure_work_target(Some(hybrid));
    event_loop.actors.compaction_actor = actor;
    let plan = event_loop
        .actors
        .compaction_actor
        .check_manual_compaction(&event_loop.state)?
        .expect("two L0 inputs create a manual compaction plan");
    assert_eq!(plan.input_files.len(), 2);
    assert!(plan.input_files.contains(&first.name));
    assert!(plan.input_files.contains(&duplicate.name));
    Ok((initial_names, plan))
}

fn wait_for_compaction_failure(event_loop: &mut EventLoop, failures_before: u64) {
    let deadline = Instant::now() + SETTLE_WAIT;
    while event_loop.state.diagnostics.counters().compaction_failures == failures_before {
        event_loop.background_progress(Some(&crossbeam::channel::never()));
        assert!(
            Instant::now() < deadline,
            "corrupt multipart publication must settle as a compaction failure"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn should_keep_compaction_manifest_unchanged_when_streaming_upload_corrupts_a_part(
) -> MidgeResult<()> {
    // Arrange: the merge output exceeds two multipart chunks, forcing the real
    // streaming SST publication path through the injected mock provider.
    let directory = tempfile::tempdir()?;
    let output_read_opens = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(CorruptingMultipartBackend::new(Arc::clone(
        &output_read_opens,
    )));
    let (mut event_loop, counting_fs) =
        event_loop_with_corrupting_storage(directory.path(), &backend)?;
    let hybrid = event_loop
        .actors
        .cloud_coordinator
        .hybrid_storage
        .clone()
        .expect("injected hybrid storage");
    let (initial_names, plan) = add_large_inputs_and_plan(&mut event_loop, hybrid.as_ref())?;
    counting_fs.reset();

    // Act: corrupt an actual uploaded part and return the checksum of the
    // corrupted body. The storage receipt therefore disagrees with the
    // finalized local SST identity and cannot become an output proof.
    let failures_before = event_loop.state.diagnostics.counters().compaction_failures;
    event_loop.launch_compaction(plan)?;
    wait_for_compaction_failure(&mut event_loop, failures_before);

    // Assert: the failed output has no manifest authority, while original SSTs
    // remain the complete persisted authority and source of recovery.
    assert_eq!(backend.corrupted_parts.load(Ordering::Acquire), 1);
    assert_eq!(
        backend
            .output_read_opens_before_upload
            .load(Ordering::Acquire),
        1,
        "cloud publication should open the finalized output once for upload, with no metadata reread"
    );
    let uploaded = backend.uploaded.lock();
    assert_eq!(uploaded.len(), 1);
    assert!(uploaded[0].1 > 2 * cntryl_midge_storage::FILE_UPLOAD_PART_BYTES);
    drop(uploaded);
    assert_eq!(manifest_names(&event_loop.state.manifest), initial_names);
    assert!(event_loop.state.intent_log.is_empty());
    let persisted =
        cntryl_midge_durability::metadata::ManifestPersistence::load(&event_loop.state.db_path)
            .map_err(MidgeError::Internal)?;
    assert_eq!(manifest_names(&persisted), initial_names);
    assert!(event_loop
        .state
        .manifest
        .files
        .iter()
        .all(|file| initial_names.contains(&file.name)));
    assert_eq!(
        event_loop.state.diagnostics.counters().compaction_failures,
        failures_before + 1
    );
    Ok(())
}

#[test]
fn should_reject_completed_sst_mutated_before_streaming_upload() -> MidgeResult<()> {
    // Arrange: mutate the finalized local output after its identity was
    // computed but before the provider starts reading it.
    let directory = tempfile::tempdir()?;
    let output_read_opens = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(CorruptingMultipartBackend::new(Arc::clone(
        &output_read_opens,
    )));
    backend.mutate_local_output_before_upload();
    let (mut event_loop, counting_fs) =
        event_loop_with_corrupting_storage(directory.path(), &backend)?;
    let hybrid = event_loop
        .actors
        .cloud_coordinator
        .hybrid_storage
        .clone()
        .expect("injected hybrid storage");
    let (initial_names, plan) = add_large_inputs_and_plan(&mut event_loop, hybrid.as_ref())?;
    counting_fs.reset();

    // Act: the provider streams the modified local bytes and returns their
    // matching receipt, which must disagree with the finalized writer identity.
    let failures_before = event_loop.state.diagnostics.counters().compaction_failures;
    event_loop.launch_compaction(plan)?;
    wait_for_compaction_failure(&mut event_loop, failures_before);

    // Assert: the mutated output never becomes authoritative.
    assert_eq!(
        backend
            .output_read_opens_before_upload
            .load(Ordering::Acquire),
        1
    );
    assert_eq!(backend.local_output_mutations.load(Ordering::Acquire), 1);
    assert_eq!(backend.corrupted_parts.load(Ordering::Acquire), 0);
    let uploaded = backend.uploaded.lock();
    assert_eq!(uploaded.len(), 1);
    assert!(uploaded[0].1 > 2 * cntryl_midge_storage::FILE_UPLOAD_PART_BYTES);
    drop(uploaded);
    assert_eq!(manifest_names(&event_loop.state.manifest), initial_names);
    let persisted =
        cntryl_midge_durability::metadata::ManifestPersistence::load(&event_loop.state.db_path)
            .map_err(MidgeError::Internal)?;
    assert_eq!(manifest_names(&persisted), initial_names);
    assert!(event_loop.state.intent_log.is_empty());
    Ok(())
}

fn local_sst_names(directory: &Path) -> MidgeResult<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(directory.join("sst"))? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    Ok(names)
}

/// A cloud engine whose caller has expired just before the finished rewrite,
/// already in the store, is handled.
struct ExpiredRewrite {
    event_loop: EventLoop,
    backend: Arc<CorruptingMultipartBackend>,
    hybrid: Arc<cntryl_midge_storage::HybridStorage>,
    completion: crate::runtime::RuntimeMsg,
    uploaded: String,
    initial_names: Vec<String>,
    committed_before: u64,
    _caller: crossbeam::channel::Receiver<crate::runtime::RuntimeResponse>,
}

impl ExpiredRewrite {
    fn new(directory: &Path) -> MidgeResult<Self> {
        let backend = Arc::new(CorruptingMultipartBackend::new(Arc::default()));
        backend.upload_unaltered();
        let (mut event_loop, _fs) = event_loop_with_corrupting_storage(directory, &backend)?;
        let hybrid = event_loop.actors.cloud_coordinator.hybrid_storage.clone();
        let hybrid = hybrid.expect("injected hybrid storage");
        let (initial_names, plan) = add_large_inputs_and_plan(&mut event_loop, hybrid.as_ref())?;
        let committed_before = hybrid.budget_snapshot().total_committed_bytes;
        let (completed_tx, completed_rx) = crossbeam::channel::unbounded();
        event_loop.pipeline.worker_msg_tx = Some(completed_tx);
        let request_id = 93_024;
        let caller = event_loop.routing.router.register(request_id, "compact");
        event_loop.state.pending_compaction_waits.insert(
            request_id,
            cntryl_midge_core::common::OperationDeadline::unbounded(),
        );
        event_loop.launch_compaction(plan)?;
        let completion = completed_rx
            .recv_timeout(SETTLE_WAIT)
            .expect("finished rewrite");
        crate::runtime::event_loop::tests::wait_for_owned_compaction_ticket(
            &event_loop,
            std::time::Instant::now() + SETTLE_WAIT,
        );
        let uploaded = backend.uploaded.lock()[0].0.clone();
        assert!(backend.holds(&uploaded));
        assert_ne!(local_sst_names(directory)?, initial_names);
        let actor = &mut event_loop.actors.compaction_actor;
        actor.expire_manual_deadline_for_test();
        Ok(Self {
            event_loop,
            backend,
            hybrid,
            completion,
            uploaded,
            initial_names,
            committed_before,
            _caller: caller,
        })
    }
}

#[test]
fn should_delete_uploaded_outputs_when_the_caller_expires_before_publication() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut expired = ExpiredRewrite::new(directory.path())?;
    let event_loop = &mut expired.event_loop;

    // Act
    event_loop.process_one(expired.completion, &crossbeam::channel::never());
    event_loop.actors.gc_actor.shutdown_workers();

    // Assert
    let names = expired.initial_names;
    assert_eq!(manifest_names(&event_loop.state.manifest), names);
    assert_eq!(local_sst_names(directory.path())?, names);
    assert!(!expired.backend.holds(&expired.uploaded));
    let committed = expired.hybrid.budget_snapshot().total_committed_bytes;
    assert_eq!(committed, expired.committed_before);
    Ok(())
}

#[test]
fn should_wait_for_the_delete_of_an_expired_output_when_workers_shut_down() -> MidgeResult<()> {
    // Arrange: the store does not answer the delete yet.
    let directory = tempfile::tempdir()?;
    let mut expired = ExpiredRewrite::new(directory.path())?;
    let release = expired.backend.hold_next_delete();
    let event_loop = &mut expired.event_loop;

    // Act
    event_loop.process_one(expired.completion, &crossbeam::channel::never());
    let settled_while_held = event_loop.actors.gc_actor.cloud_deletes_settled();
    release.send(()).expect("the delete is still held");
    event_loop.actors.gc_actor.shutdown_workers();

    // Assert: the actor owned the worker, so shutdown waited for it.
    assert!(!settled_while_held);
    assert!(!expired.backend.holds(&expired.uploaded));
    Ok(())
}
