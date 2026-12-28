use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsPath, ReadFs};
use cntryl_midge_core::simulation::crash_fs::CrashDevice;
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_storage::cloud::{CloudStorage, CloudWriteCapability};
use cntryl_midge_storage::object_store::{Operation, SimulatedObjectStore};
use cntryl_midge_storage::remote_block_cache::RemoteBlockCache;
use cntryl_midge_storage::remote_sst::RemoteSstFs;
use cntryl_midge_table::sst::v6::{Builder, Point, Reader};
use std::sync::{mpsc, Arc};
use std::time::Duration;

const TABLE: [u8; 16] = [5; 16];
const OBJECT: &str = "db/sst/test.sst";

fn table(count: u32, value: u8) -> Vec<u8> {
    let mut bytes = Vec::new();
    let rows = (0..count).map(|n| Point {
        key: (2 * n).to_be_bytes().to_vec(),
        sequence: 7,
        value: Some(vec![value; 1024]),
        expiration: None,
        op_type: EntryType::Put,
    });
    Builder {
        table: TABLE,
        family: 2,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
    .write(&mut bytes, rows, &[])
    .unwrap();
    bytes
}

fn upload(store: &SimulatedObjectStore, bytes: Vec<u8>) {
    let (tx, rx) = mpsc::channel();
    store.submit_put(OBJECT, bytes.clone(), vec![], tx);
    rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert_eq!(store.object(OBJECT), Some(bytes));
}

fn remote(store: &SimulatedObjectStore, cached: bool) -> RemoteSstFs {
    let cloud = Arc::new(CloudStorage::new(Arc::new(store.process()), "db".into()));
    let device = CrashDevice::new();
    let fs = RemoteSstFs::new(Arc::new(device.fs()), cloud, Duration::from_secs(1));
    if cached {
        let cache = RemoteBlockCache::open(Arc::new(device.fs()), 4 * 1024 * 1024).unwrap();
        fs.with_block_cache(Arc::new(cache))
    } else {
        fs
    }
}

#[test]
fn should_bound_provider_reads_when_querying_a_cold_selected_table_with_either_cache_policy() {
    for cached in [false, true] {
        for (rows, negative_limit) in [(8, 1), (2048, 2)] {
            // Arrange
            let store = SimulatedObjectStore::eager();
            upload(&store, table(rows, 5));
            let fs = remote(&store, cached);
            let memory = ResourceBudget::new(512 * 1024);
            let file = fs.open_read(&FsPath::new("test.sst")).unwrap();
            let reader = Reader::open(file, TABLE, 2, memory.clone().into()).unwrap();
            let reader = if cached {
                reader
            } else {
                reader.without_cache()
            };

            // Act
            let absent = reader.get(&1u32.to_be_bytes(), 7, 0).unwrap();
            let cold = store.request_counts();
            let hit = reader.get(&0u32.to_be_bytes(), 7, 0).unwrap();
            let after_hit = store.request_counts();

            // Assert
            assert_eq!(absent, KeyState::Absent);
            assert!(matches!(&hit,KeyState::Value(value,7,None,_) if value[0] == 5));
            assert_eq!(after_hit[&Operation::Head], 1);
            assert!(!after_hit.contains_key(&Operation::Get));
            assert!(cold[&Operation::RangeRead] <= negative_limit, "{cold:?}");
            let hit_limit = if rows == 8 {
                1
            } else if cached {
                3
            } else {
                4
            };
            assert!(
                after_hit[&Operation::RangeRead] <= hit_limit,
                "{after_hit:?}"
            );
            drop((hit, reader));
            assert_eq!(memory.used(), 0);
        }
    }
}

#[test]
fn should_reject_a_new_object_version_between_the_tail_and_the_first_data_page() {
    for cached in [false, true] {
        // Arrange
        let store = SimulatedObjectStore::eager();
        let original = table(2048, 5);
        let replacement = table(2048, 6);
        assert_eq!(original.len(), replacement.len());
        upload(&store, original);
        let fs = remote(&store, cached);
        let file = fs.open_read(&FsPath::new("test.sst")).unwrap();
        let memory = ResourceBudget::new(512 * 1024);
        let reader = Reader::open(file, TABLE, 2, memory.clone().into()).unwrap();

        // Act
        upload(&store, replacement);
        let result = reader.get(&0u32.to_be_bytes(), 7, 0);

        // Assert
        assert!(result.is_err());
        drop(reader);
        assert_eq!(memory.used(), 0);
    }
}
