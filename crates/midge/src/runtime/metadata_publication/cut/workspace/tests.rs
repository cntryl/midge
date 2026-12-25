use super::*;
use crate::runtime::{CapturedMetadataCut, IntentLogEntry};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{Fs, FsPath, MockFs, OpenMode, OpenOptions};
use cntryl_midge_durability::metadata::Manifest;

struct AdmissionFixture {
    _directory: tempfile::TempDir,
    fs: Arc<dyn Fs>,
    lock: MetadataPublicationLock,
    memory: ResourceBudget,
}

#[derive(serde::Serialize)]
struct FirstEdit<'a> {
    sequence: u64,
    previous_checksum: u32,
    keep: usize,
    append: &'a [IntentLogEntry],
}

fn fixture(snapshot: &[u8], intents: &[IntentLogEntry]) -> AdmissionFixture {
    let directory = tempfile::tempdir().unwrap();
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())
        .unwrap();
    std::fs::write(directory.path().join(files::MANIFEST_SNAPSHOT), snapshot).unwrap();
    if !intents.is_empty() {
        let bytes = cntryl_midge_durability::metadata::codec::encode(
            cntryl_midge_durability::metadata::codec::INTENT,
            &FirstEdit {
                sequence: 1,
                previous_checksum: 0,
                keep: 0,
                append: intents,
            },
        )
        .unwrap();
        // Include decoder-accepted shapes with invalid SST names: admission
        // must precede the later semantic validator as well as allocation.
        std::fs::write(directory.path().join(files::INTENT_LOG), bytes).unwrap();
    }
    let encoded = files::CLOUD_MIRRORED
        .iter()
        .map(|name| {
            fs.metadata(&FsPath::new(*name))
                .map_or(0, |metadata| usize::try_from(metadata.len).unwrap())
        })
        .sum::<usize>();
    let memory = ResourceBudget::new(encoded * 16 + 4096);
    let lock = MetadataPublicationLock::default();
    lock.configure_capture_memory(memory.clone());
    AdmissionFixture {
        _directory: directory,
        fs,
        lock,
        memory,
    }
}

fn capture(fixture: &AdmissionFixture) -> MidgeResult<Arc<CapturedMetadataCut>> {
    fixture.lock.capture_control_cut(
        &fixture.fs,
        1,
        &OperationDeadline::from_budget(std::time::Duration::from_secs(5)),
    )
}

fn assert_refused_without_losing_source(
    fixture: &AdmissionFixture,
    name: &str,
    before: &[u8],
    result: MidgeResult<Arc<CapturedMetadataCut>>,
) {
    let Err(error) = result else {
        panic!("dense typed decode must require independent admission")
    };
    assert!(
        matches!(error, MidgeError::ResourceLimit(message) if message.contains("typed workspace"))
    );
    assert_eq!(fixture.lock.pending_captures(), 0);
    assert_eq!(fixture.memory.used(), 0);
    assert_eq!(
        cntryl_midge_core::io::read_all(fixture.fs.as_ref(), &FsPath::new(name)).unwrap(),
        before
    );
}

#[test]
fn should_refuse_dense_file_slots_before_allocating_an_unadmitted_manifest() {
    // Arrange: Serde accepts compact positional FileMeta structures before
    // semantic SST-name validation. Their real typed slots exceed 16x wire.
    let mut raw = serde_json::to_value(Manifest::default()).unwrap();
    raw["files"] = serde_json::json!(vec![serde_json::json!(["", 0, 0]); 8192]);
    let encoded = cntryl_midge_durability::metadata::codec::encode(
        cntryl_midge_durability::metadata::codec::MANIFEST,
        &raw,
    )
    .unwrap();
    let decoded: Manifest = cntryl_midge_durability::metadata::codec::decode(
        cntryl_midge_durability::metadata::codec::MANIFEST,
        &encoded,
    )
    .unwrap();
    let actual_slots = decoded.files.capacity()
        * std::mem::size_of::<cntryl_midge_durability::metadata::FileMeta>();
    assert!(decoded.validate_persisted().is_err());
    drop(decoded);
    let fixture = fixture(&encoded, &[]);
    assert!(actual_slots > fixture.memory.limit());

    // Act
    let result = capture(&fixture);

    // Assert: refuse before typed decode and retain the original source.
    assert_refused_without_losing_source(&fixture, files::MANIFEST_SNAPSHOT, &encoded, result);
}

#[test]
fn should_refuse_dense_name_descriptors_before_allocating_unadmitted_intents() {
    // Arrange: empty names still own String descriptors in the typed Vec.
    let snapshot = cntryl_midge_durability::metadata::codec::encode(
        cntryl_midge_durability::metadata::codec::MANIFEST,
        &Manifest::default(),
    )
    .unwrap();
    let fixture = fixture(
        &snapshot,
        &[IntentLogEntry::CompactionPlanned {
            input_files: vec![String::new(); 8192],
            output_level: 1,
        }],
    );
    assert!(8192 * std::mem::size_of::<String>() > fixture.memory.limit());
    let original =
        cntryl_midge_core::io::read_all(fixture.fs.as_ref(), &FsPath::new(files::INTENT_LOG))
            .unwrap();

    // Act
    let result = capture(&fixture);

    // Assert
    assert_refused_without_losing_source(&fixture, files::INTENT_LOG, &original, result);
}

#[test]
fn should_admit_dense_scalar_intents_without_charging_publication_witnesses() {
    // Arrange: scalar records expand to the real enum size but create no
    // publication boundary, compact witness, or normalization buffer.
    let snapshot = cntryl_midge_durability::metadata::codec::encode(
        cntryl_midge_durability::metadata::codec::MANIFEST,
        &Manifest::default(),
    )
    .unwrap();
    let intents = (1..=3000)
        .map(|seqno| IntentLogEntry::SeqnoAllocated { seqno, cf_id: 0 })
        .collect::<Vec<_>>();
    let fixture = fixture(&snapshot, &intents);
    let memory = fixture.memory.clone();

    // Act
    let cut = capture(&fixture).unwrap();

    // Assert: the original minimum configured pool still makes progress.
    assert!(cut.terminal_witnesses().is_none());
    assert_eq!(fixture.lock.pending_captures(), 1);
    assert!(memory.used() <= memory.limit());
    drop(cut);
    drop(fixture);
    assert_eq!(memory.used(), 0);
}

/// Snapshot bytes of `count` ordinary SSTs whose key bounds have `key` bytes.
fn ordinary_snapshot(count: u64, key: usize) -> Vec<u8> {
    let files = (1..=count)
        .map(|seq| {
            serde_json::json!({
                "name": cntryl_midge_core::cloud_layout::file_name(0, 3, seq),
                "level": 3, "size_bytes": 134_217_728_u64, "content_crc32c": 3_123_456_789_u32,
                "cf_id": 0, "sst_seq": seq,
                "smallest_key": "61".repeat(key), "largest_key": "62".repeat(key),
                "smallest_seq": seq * 1000, "largest_seq": seq * 1000 + 999,
                "key_bounds_complete": true, "sublevel": 0,
            })
        })
        .collect::<Vec<_>>();
    let mut raw = serde_json::to_value(Manifest::default()).unwrap();
    raw["files"] = serde_json::Value::Array(files);
    cntryl_midge_durability::metadata::codec::encode(
        cntryl_midge_durability::metadata::codec::MANIFEST,
        &raw,
    )
    .unwrap()
}

/// Selects the sizes that were already supported by the former fixed bound.
fn established_workspace(format: u32, encoded: usize) -> usize {
    encoded * if format == 10 { 32 } else { 16 } + 4096
}

fn ordinary_bodies(format: u32, count: u64, key: usize) -> BTreeMap<String, Vec<u8>> {
    BTreeMap::from([
        (
            files::FORMAT.to_string(),
            format!("midge-format-version={format}\n").into_bytes(),
        ),
        (
            files::MANIFEST_SNAPSHOT.to_string(),
            ordinary_snapshot(count, key),
        ),
    ])
}

fn ordinary_format10_bodies(count: u64, key: usize) -> MidgeResult<BTreeMap<String, Vec<u8>>> {
    let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
    let snapshot = ordinary_snapshot(count, key);
    cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority::initialize(
        Arc::clone(&fs),
        "ordinary-format-10",
        &snapshot,
        b"[]",
    )?;
    fs.open(
        &FsPath::new(files::FORMAT),
        OpenOptions {
            mode: OpenMode::ReadWrite,
            create: true,
            create_new: true,
            truncate: false,
        },
    )
    .map_err(cntryl_midge_core::io::FsError::into_midge)?
    .append(bytes::Bytes::from_static(b"midge-format-version=10\n"))
    .map_err(cntryl_midge_core::io::FsError::into_midge)?;
    let mut paths =
        cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority::selected_relative_paths_from(
            fs.as_ref(),
        )?;
    paths.push(files::FORMAT.to_string());
    paths.sort();
    paths
        .into_iter()
        .map(|path| {
            let bytes = cntryl_midge_core::io::read_all(fs.as_ref(), &FsPath::new(&path))
                .map_err(cntryl_midge_core::io::FsError::into_midge)?;
            Ok((path, bytes.to_vec()))
        })
        .collect()
}

fn ordinary_admission_bodies(format: u32, count: u64, key: usize) -> BTreeMap<String, Vec<u8>> {
    if format == 10 {
        ordinary_format10_bodies(count, key).unwrap()
    } else {
        ordinary_bodies(format, count, key)
    }
}

fn admit(lock: &MetadataPublicationLock, bodies: &BTreeMap<String, Vec<u8>>) -> MidgeResult<()> {
    let encoded = bodies.values().map(Vec::len).sum::<usize>();
    let mut memory = lock.reserve_metadata_body_memory(u64::try_from(encoded).unwrap())?;
    lock.ensure_capture_workspace(&mut memory, bodies, &OperationDeadline::unbounded())
}

const THIRTY_TWO_MIB_METADATA_POOL: usize = 6_710_886;

#[test]
fn should_admit_format9_long_bounds_when_exact_workspace_fits_32_mib() {
    // Arrange
    let bodies = ordinary_bodies(9, 51, 4092);
    let lock = MetadataPublicationLock::default();
    lock.configure_capture_memory(ResourceBudget::new(THIRTY_TWO_MIB_METADATA_POOL));

    // Act
    let admitted = admit(&lock, &bodies);

    // Assert
    assert!(admitted.is_ok(), "{admitted:?}");
}

#[test]
fn should_admit_format10_long_bounds_when_exact_workspace_fits_32_mib() -> MidgeResult<()> {
    // Arrange
    let bodies = ordinary_format10_bodies(51, 4092)?;
    let lock = MetadataPublicationLock::default();
    lock.configure_capture_memory(ResourceBudget::new(THIRTY_TWO_MIB_METADATA_POOL));

    // Act
    let admitted = admit(&lock, &bodies);

    // Assert
    assert!(admitted.is_ok(), "{admitted:?}");
    Ok(())
}

#[test]
fn should_admit_ordinary_metadata_when_the_pool_has_a_supported_size() {
    // Arrange
    let mut admitted = 0;
    let mut refused = Vec::new();
    for (key, counts) in [
        (
            24_usize,
            &[1000_u64, 2000, 4000, 6000, 8000, 12000, 16000, 24000, 32000][..],
        ),
        (
            1024,
            &[100, 200, 300, 400, 600, 800, 1200, 1600, 2400, 3200][..],
        ),
    ] {
        for (format, count) in [9, 10]
            .into_iter()
            .flat_map(|format| counts.iter().map(move |count| (format, *count)))
        {
            let bodies = ordinary_admission_bodies(format, count, key);
            let encoded = bodies.values().map(Vec::len).sum::<usize>();
            for pool in [51_usize << 20, 64 << 20, 256 << 20] {
                if established_workspace(format, encoded) > pool {
                    continue;
                }
                let lock = MetadataPublicationLock::default();
                lock.configure_capture_memory(ResourceBudget::new(pool));

                // Act
                match admit(&lock, &bodies) {
                    Ok(()) => admitted += 1,
                    Err(error) => refused.push(format!(
                        "pool={}MiB format={format} key={key} ssts={count} encoded={encoded}: {error}",
                        pool >> 20
                    )),
                }
            }
        }
    }

    // Assert
    assert!(refused.is_empty(), "{}", refused.join("\n"));
    assert!(admitted > 60, "{admitted} admitted sizes");
}

#[test]
fn should_warn_once_when_metadata_needs_more_than_half_of_the_pool() {
    // Arrange
    let log = tempfile::tempfile().unwrap();
    let writer = log.try_clone().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.try_clone().unwrap())
        .finish();
    let lock = MetadataPublicationLock::default();
    lock.configure_capture_memory(ResourceBudget::new(64 << 20));
    let warnings = || {
        use std::io::{Read, Seek};
        let mut log = &log;
        let mut text = String::new();
        log.rewind().unwrap();
        log.read_to_string(&mut text).unwrap();
        text.matches("more than half of its memory pool").count()
    };

    // Act
    let observed = cntryl_midge_core::telemetry::capture::with_subscriber(subscriber, || {
        [(10, 100), (10, 500), (10, 500), (9, 100), (10, 500)].map(|(format, count)| {
            admit(&lock, &ordinary_admission_bodies(format, count, 4092)).unwrap();
            warnings()
        })
    });

    // Assert: a quarter of the pool is no concern, and a warning is not
    // repeated until the need has fallen below half of the pool.
    assert_eq!(observed, [0, 1, 1, 1, 2]);
}
