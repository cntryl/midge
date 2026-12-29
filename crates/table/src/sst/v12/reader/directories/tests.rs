use super::*;
use crate::sst::v12::directory::{self, Child, Fence};
use crate::sst::v12::{decode_frame, encode_frame, BlockHandle, CompressionPolicy};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use parking_lot::RwLock;

fn directory(depth: u32, ordinal: u32, child: Child, memory: &ReadMemory) -> Arc<Directory> {
    let rows = [(
        Fence::Point {
            upper: b"route".to_vec(),
            sequence: 7,
            bloom: Vec::new(),
            continues: false,
        },
        child,
    )];
    let frame = encode_frame(
        Kind::PointIndex,
        ordinal,
        &directory::encode(depth, &rows).unwrap(),
        &CompressionPolicy::None,
    )
    .unwrap();
    let page = decode_frame(&frame, Kind::PointIndex, Some(ordinal), memory).unwrap();
    Arc::new(Directory::parse(&page, 8192, true).unwrap())
}

fn child(ordinal: u32, offset: u64) -> Child {
    Child {
        ordinal,
        handle: BlockHandle::new(offset, 64),
    }
}

fn insert_root(cache: &mut DirectoryCache, target: Child, memory: &ReadMemory) {
    let mut root = directory(1, 3, target, memory);
    Arc::get_mut(&mut root)
        .unwrap()
        .prepare_point_search(memory, 64 * 1024);
    cache.insert_root(POINT_ROOT, root);
}

#[test]
fn should_require_exact_child_identity_and_depth_when_the_route_is_cached() {
    // Arrange
    let pool = ResourceBudget::new(1024 * 1024);
    let memory = pool.clone().into();
    let mut cache = DirectoryCache::new(pool.limit());
    let target = child(2, 128);
    insert_root(&mut cache, target, &memory);
    let mut other = directory(0, 2, child(1, 0), &memory);
    let wrong_extent = Reader::child_key(child(2, 256), Kind::PointIndex);
    cache.insert(wrong_extent, &mut other, &memory, true);
    let mut wrong_depth = directory(1, 2, child(1, 0), &memory);

    // Act and assert: the wrong extent misses and a cached wrong depth fails.
    assert!(matches!(
        cache.point_route(b"route", 7),
        CachedPointRoute::Unavailable
    ));
    cache.insert(
        Reader::child_key(target, Kind::PointIndex),
        &mut wrong_depth,
        &memory,
        true,
    );
    assert!(matches!(
        cache.point_route(b"route", 7),
        CachedPointRoute::DepthMismatch
    ));
}

#[test]
fn should_keep_only_the_selected_leaf_charged_when_another_reader_evicts_the_cache() {
    // Arrange
    let pool = ResourceBudget::new(1024 * 1024);
    let memory = pool.clone().into();
    let mut cache = DirectoryCache::new(pool.limit());
    let target = child(2, 128);
    insert_root(&mut cache, target, &memory);
    let mut leaf = directory(0, 2, child(1, 0), &memory);
    cache.insert(
        Reader::child_key(target, Kind::PointIndex),
        &mut leaf,
        &memory,
        true,
    );
    drop(leaf);
    let cache = RwLock::new(cache);
    let route = cache.read().point_route(b"route", 7);

    // Act
    std::thread::scope(|scope| {
        scope
            .spawn(|| assert!(cache.write().evict_all()))
            .join()
            .unwrap();
    });

    // Assert
    let CachedPointRoute::Leaf {
        directory,
        index,
        blocks,
    } = route
    else {
        panic!("the short point route must be resident");
    };
    assert_eq!(blocks, 2);
    assert_eq!(cache.read().retained_bytes(), 0);
    assert_eq!(pool.used(), directory.retained_len());
    let record = directory.cached_point(index).unwrap().record;
    assert_eq!(record.child.ordinal, 1);
    drop(directory);
    assert_eq!(pool.used(), 0);
}
