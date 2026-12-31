//! Concurrent cold opens through the reader slots of one selected family.
use super::*;
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{Fs, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_durability::selection::table::TableId;
use cntryl_midge_table::sst::v12::{Builder, Point};
use std::sync::mpsc;
use std::time::Duration;

const THREADS: usize = 8;

struct Family {
    readers: Arc<Readers>,
    names: Vec<String>,
    pool: ResourceBudget,
    memory: ReadMemory,
    _directory: tempfile::TempDir,
}

/// `count` verified tables with pinned handles and no open reader.
fn cold_family(count: u8, pool_bytes: usize) -> Family {
    let directory = tempfile::tempdir().unwrap();
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).unwrap());
    let readers = Arc::new(Readers::new(usize::from(count)));
    let setup: ReadMemory = ResourceBudget::new(1024 * 1024).into();
    let names = (0..count)
        .map(|index| {
            let id = TableId {
                database: [1; 16],
                table: [index + 1; 16],
                family: 0,
            };
            let mut bytes = Vec::new();
            Builder {
                table: id.table,
                family: id.family,
                page_bytes: 4096,
                compression: CompressionPolicy::None,
            }
            .write(
                &mut bytes,
                (0..96_u32).map(|row| Point {
                    key: row.to_be_bytes().to_vec(),
                    sequence: 1,
                    value: Some(vec![index; 1024]),
                    expiration: None,
                    op_type: EntryType::Put,
                }),
                &[],
            )
            .unwrap();
            std::fs::write(directory.path().join(id.name()), bytes).unwrap();
            let verified = id.verify(fs.as_ref(), setup.clone()).unwrap();
            let pin = verified.pin_local(fs.as_ref(), &setup).unwrap();
            readers.retain(id.name(), pin);
            id.name()
        })
        .collect();
    let pool = ResourceBudget::new(pool_bytes);
    let idle: Arc<dyn IdleReadMemory> = readers.clone();
    let memory = ReadMemory::new(
        ReadShare::Metadata,
        pool.clone(),
        pool.clone(),
        None,
        Arc::downgrade(&idle),
    );
    Family {
        readers,
        names,
        pool,
        memory,
        _directory: directory,
    }
}

/// Every thread looks up one row per table it is given. A thread that never
/// reports is a deadlock. Returns the refusals.
fn read_concurrently(family: &Family, tables: impl Fn(usize) -> Vec<usize>) -> Vec<String> {
    let barrier = Arc::new(std::sync::Barrier::new(THREADS));
    let (sender, receiver) = mpsc::channel();
    let threads = (0..THREADS)
        .map(|thread| {
            let names = tables(thread)
                .into_iter()
                .map(|index| (index, family.names[index].clone()))
                .collect::<Vec<_>>();
            let readers = Arc::clone(&family.readers);
            let memory = family.memory.clone();
            let barrier = Arc::clone(&barrier);
            let sender = sender.clone();
            std::thread::spawn(move || {
                let diagnostics = crate::diagnostics::RuntimeDiagnostics::default();
                barrier.wait();
                let mut refused = Vec::new();
                for (index, name) in names {
                    let found = readers
                        .get(&name, &memory, &diagnostics)
                        .and_then(|reader| reader.get(&7_u32.to_be_bytes(), u64::MAX, 0));
                    match found {
                        Ok(KeyState::Value(value, ..)) if usize::from(value[0]) == index => {}
                        Ok(other) => refused.push(format!("{name}: wrong row {other:?}")),
                        Err(error) => refused.push(format!("{name}: {error}")),
                    }
                }
                sender.send(refused).unwrap();
            })
        })
        .collect::<Vec<_>>();
    let refused = (0..THREADS)
        .flat_map(|_| {
            receiver
                .recv_timeout(Duration::from_secs(30))
                .expect("a cold open did not finish")
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    refused
}

#[test]
fn should_open_one_cold_table_when_many_threads_request_it_at_once() {
    for _ in 0..50 {
        // Arrange
        let family = cold_family(1, 8 * 1024 * 1024);

        // Act
        let refused = read_concurrently(&family, |_| vec![0]);

        // Assert
        assert!(refused.is_empty(), "{refused:?}");
        let Family { readers, pool, .. } = family;
        drop(readers);
        assert_eq!(pool.used(), 0);
    }
}

#[test]
fn should_open_unrelated_cold_tables_when_concurrent_opens_evict_idle_readers() {
    // Arrange: far more tables than the pool can keep open at once.
    let family = cold_family(64, 2 * 1024 * 1024);

    // Act
    let refused = read_concurrently(&family, |thread| {
        (0..4 * 64 / THREADS)
            .map(|step| (thread + step * THREADS) % 64)
            .collect()
    });

    // Assert: idle readers were always there to evict, so no open may fail.
    assert!(
        refused.is_empty(),
        "{} opens failed; first: {:?}",
        refused.len(),
        refused.first()
    );
    assert!(family.pool.peak() <= family.pool.limit());
    let Family { readers, pool, .. } = family;
    drop(readers);
    assert_eq!(pool.used(), 0);
}
