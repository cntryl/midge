//! Real writer output retained as the decoder corpus and compatibility cut.
use cntryl_midge_core::codec::{CompressionAlgo, CompressionPolicy};
use cntryl_midge_core::common::{DeadlineScope, MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::io::{real::test_root, Fs};
use cntryl_midge_core::types::EntryType;
use cntryl_midge_durability::metadata::{self, Manifest, ManifestEdit, ManifestPersistence};
use cntryl_midge_table::sst::fs::{finish_writer_to_path, SstFileIo};
use cntryl_midge_table::sst::traits::DynSstWriter;
use cntryl_midge_table::sst::{FsSstFactoryIo, SstFactory};
use std::path::Path;
use std::sync::Arc;

fn seed_root() -> Option<std::path::PathBuf> {
    std::env::var_os("MIDGE_SST_V5_FIXTURE_DIR").map(Into::into)
}

fn retain_seed(target: &str, name: &str, bytes: &[u8]) {
    if let Some(root) = seed_root() {
        let directory = root.join("corpus").join(target);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(name), bytes).unwrap();
    } else {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fuzz/corpus")
            .join(target)
            .join(name);
        assert_eq!(
            std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display())),
            bytes
        );
    }
}

fn add_seed_entries(writer: &mut dyn DynSstWriter, seed: u64) -> MidgeResult<()> {
    let entries = if seed == 7 { 2 } else { 64 + seed * 7 };
    for index in 0..entries {
        let mut key = if seed == 7 {
            vec![b'p'; 70_000]
        } else {
            Vec::new()
        };
        key.extend_from_slice(format!("seed/{seed}/row/{index:04}").as_bytes());
        if seed == 0 && index == 0 {
            key.clear();
        }
        let deleted = seed == 3 && index % 3 == 0;
        let value = vec![u8::try_from(seed).unwrap(); usize::try_from((seed + 1) * 13).unwrap()];
        writer.add_sorted_with_meta(
            &key,
            (!deleted).then_some(value.as_slice()),
            1000 + index,
            if deleted {
                EntryType::Delete
            } else if seed == 5 {
                EntryType::Insert
            } else {
                EntryType::Put
            },
            (seed == 2).then_some(u64::MAX),
        )?;
        if seed == 4 && index == 16 {
            for sequence in (900..=999).rev() {
                writer.add_sorted_with_meta(
                    &key,
                    Some(b"older-version"),
                    sequence,
                    EntryType::Put,
                    None,
                )?;
            }
        }
    }
    writer.add_range_tombstone(b"zrange/start", b"zrange/stop", seed + 1)
}

fn retain_real_sst_blocks(reader: &SstFileIo, seed: u64) -> MidgeResult<()> {
    let name = format!("real-v5-{seed}");
    let blocks = reader.decoder_fixture_blocks()?;
    retain_seed("sst_data_block_decode", &name, &blocks.data);
    retain_seed("sst_index_decode", &name, &blocks.index);
    retain_seed("sst_filter_decode", &name, &blocks.block_bloom);
    retain_seed(
        "sst_block_decode",
        &format!("{name}-ranges"),
        &blocks.range_tombstones,
    );
    retain_seed(
        "sst_block_decode",
        &format!("{name}-footer"),
        &blocks.footer,
    );
    Ok(())
}

fn retain_real_journal(seed: u64, input: &[u8]) -> MidgeResult<()> {
    let name = format!("real-v9-{seed}-0");
    if seed_root().is_some() {
        retain_seed("manifest_journal_replay", &name, input);
        return Ok(());
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fuzz/corpus/manifest_journal_replay")
        .join(name);
    let expected = std::fs::read(path)?;
    assert_eq!(input.first(), Some(&0));
    assert_eq!(expected.first(), Some(&0));
    let scope = DeadlineScope::new(OperationDeadline::unbounded());
    // Sync timestamps vary. Strict production replay validates both frame
    // CRCs and durable marker cuts before comparing exact edit identities.
    let actual = metadata::journal::replay_identified_edits_from_bytes(&input[1..], 0, &scope)?;
    let expected =
        metadata::journal::replay_identified_edits_from_bytes(&expected[1..], 0, &scope)?;
    assert_eq!(actual.len(), 1);
    assert_eq!(actual[0].0, 1);
    assert_eq!(
        serde_json::to_value(actual).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
    Ok(())
}

fn retain_real_metadata(directory: &Path, fs: &Arc<dyn Fs>, seed: u64) -> MidgeResult<()> {
    let mut manifest = Manifest::default();
    manifest.next_sst_seqs.insert(0, seed + 2);
    ManifestPersistence::save_with_fs(fs, &manifest).map_err(MidgeError::Internal)?;
    metadata::append_edit(
        directory,
        &ManifestEdit::BumpNextSstSeq {
            cf_id: 0,
            next_seq: 200 + seed,
        },
    )?;
    for (selector, file) in [(0, "manifest.journal"), (1, "manifest.snapshot.json")] {
        let mut input = vec![selector];
        input.extend_from_slice(&std::fs::read(directory.join(file)).unwrap());
        if selector == 0 {
            retain_real_journal(seed, &input)?;
        } else {
            retain_seed(
                "manifest_journal_replay",
                &format!("real-v9-{seed}-{selector}"),
                &input,
            );
        }
    }
    Ok(())
}

#[test]
fn should_match_eight_real_file_seeds_per_persisted_decoder() -> MidgeResult<()> {
    // Arrange: each seed is a real sorted writer publication followed
    // by production footer, checksum, index, filter and data decoding.
    for seed in 0..8 {
        let directory = tempfile::tempdir()?;
        let fs = test_root(directory.path());
        let factory = FsSstFactoryIo::new(fs.clone(), 64 * 1024)
            .with_compression_policy(CompressionPolicy::Fixed(CompressionAlgo::None));
        let mut writer = factory.create()?;
        add_seed_entries(writer.as_mut(), seed)?;
        // Act: publish the writer's exact bytes through the production format.
        finish_writer_to_path(writer, &directory.path().join("seed.sst"))?;
        let reader = SstFileIo::open("seed.sst", fs.clone())?;
        // Assert: checked-in corpora equal these exact decoded production cuts.
        retain_real_sst_blocks(&reader, seed)?;
        retain_real_metadata(directory.path(), &fs, seed)?;
    }
    Ok(())
}

fn write_v5_fixture(directory: &Path) -> MidgeResult<()> {
    let fs = test_root(directory);
    std::fs::create_dir_all(directory.join("sst"))?;
    metadata::ensure_or_create_format_marker(&fs, directory)?;
    let factory = FsSstFactoryIo::new(fs.clone(), 64 * 1024)
        .with_compression_policy(CompressionPolicy::Fixed(CompressionAlgo::Lz4));
    let mut writer = factory.create()?;
    writer.add_sorted_with_meta(
        b"fixture/alpha",
        Some(b"value-alpha"),
        2,
        EntryType::Put,
        None,
    )?;
    writer.add_sorted_with_meta(b"fixture/empty", Some(b""), 3, EntryType::Put, None)?;
    writer.add_sorted_with_meta(
        b"fixture/structured",
        Some(&b"account=0042|region=east|state=stable|".repeat(128)),
        4,
        EntryType::Put,
        None,
    )?;
    let name = "000000_00_00000000000000000001.sst";
    let finalized = writer
        .finish_to_path_with_summary(&directory.join("sst").join(name))?
        .unwrap();
    let summary = finalized.summary.unwrap();
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/compatibility/v9_populated_v4_sst_db/manifest.snapshot.json");
    let mut manifest: Manifest =
        metadata::codec::decode(metadata::codec::MANIFEST, &std::fs::read(source)?)?;
    let file = &mut manifest.files[0];
    file.size_bytes = finalized.size_bytes;
    file.content_crc32c = Some(finalized.content_crc32c);
    file.smallest_key = Some(summary.smallest_key);
    file.largest_key = Some(summary.largest_key);
    file.smallest_seq = Some(summary.smallest_seq);
    file.largest_seq = Some(summary.largest_seq);
    file.earliest_expiration_millis = summary.earliest_expiration_millis;
    ManifestPersistence::save_with_fs(&fs, &manifest).map_err(MidgeError::Internal)?;
    cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save_with_fs(
        &fs,
        &[],
    )
    .map_err(MidgeError::Internal)?;
    crate::engine::startup::lost_wal::create_empty_wal_for_test(&fs);
    // The fixture writers accept only an unclaimed directory. Mark the
    // finished cut as the legacy database that both paths must refuse.
    std::fs::write(directory.join("FORMAT"), "midge-format-version=9\n")?;
    Ok(())
}

#[test]
fn should_preserve_the_legacy_decoder_corpus_when_refusing_format_nine() -> MidgeResult<()> {
    // Arrange
    let temporary = tempfile::tempdir()?;
    let directory = seed_root().map_or_else(
        || temporary.path().to_path_buf(),
        |root| root.join("compatibility/v9_populated_v5_sst_db"),
    );
    std::fs::create_dir_all(&directory)?;
    write_v5_fixture(&directory)?;
    let before = fixture_image(&directory)?;

    // Act
    let report = crate::StorageVerifier::verify_path(&directory);
    let open = crate::Engine::open(crate::OpenOptions::local(&directory).build()?);

    // Assert: neither path can import, migrate, or rewrite the legacy cut.
    assert!(matches!(report, Err(MidgeError::CompatibilityError(_))));
    assert!(matches!(open, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(fixture_image(&directory)?, before);
    assert_eq!(
        metadata::codec::encode(metadata::codec::MANIFEST, &Manifest::default())?,
        include_bytes!("../../../tests/fixtures/compatibility/v9_empty_db/manifest.snapshot.json")
    );
    if seed_root().is_none() {
        let expected = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/compatibility/v9_populated_v5_sst_db");
        for file in [
            "FORMAT",
            "manifest.snapshot.json",
            "sst/000000_00_00000000000000000001.sst",
        ] {
            assert_eq!(
                std::fs::read(directory.join(file))?,
                std::fs::read(expected.join(file))?
            );
        }
    }
    Ok(())
}

fn fixture_image(
    root: &Path,
) -> std::io::Result<std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>> {
    let mut pending = vec![root.to_path_buf()];
    let mut image = std::collections::BTreeMap::new();
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory)? {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path.clone());
                image.insert(path, Vec::new());
            } else {
                image.insert(path.clone(), std::fs::read(path)?);
            }
        }
    }
    Ok(image)
}
