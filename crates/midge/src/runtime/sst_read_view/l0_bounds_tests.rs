use super::*;
use crate::runtime::read_snapshot::table_fixture::{tables_consulted, Database, Row};
use cntryl_midge_core::common::MidgeResult;

fn put<'a>(key: &'a [u8], value: &'a [u8], sequence: u64) -> Row<'a> {
    (key, Some(value), sequence, None)
}

#[test]
fn should_consult_only_relevant_l0_file_when_inventory_is_large() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    for index in 0..128_u64 {
        let key = format!("key-{index:03}").into_bytes();
        database.publish(0, &[put(&key, b"value", index + 1)], &[]);
    }
    let snapshot = database.snapshot();

    // Act
    let value = snapshot.get(b"key-064", u64::MAX)?;

    // Assert
    assert_eq!(value.as_deref(), Some(b"value".as_slice()));
    assert_eq!(tables_consulted(&snapshot), 1);
    Ok(())
}

#[test]
fn should_keep_uncertain_l0_bounds_in_newest_first_fallback_order() {
    // Arrange
    let mut files = Vec::new();
    for (index, (complete, minimum, maximum)) in [
        (false, Some(b"x".to_vec()), Some(b"z".to_vec())),
        (true, None, Some(b"z".to_vec())),
        (true, Some(b"z".to_vec()), Some(b"a".to_vec())),
    ]
    .into_iter()
    .enumerate()
    {
        files.push(FileMeta {
            name: format!("uncertain-{index}.sst"),
            sst_seq: index as u64,
            smallest_key: minimum,
            largest_key: maximum,
            key_bounds_complete: complete,
            ..FileMeta::default()
        });
    }
    let view = SstReadView::new(0, files);
    // Act
    let candidates = view.point_candidates(b"m");
    // Assert
    assert_eq!(
        candidates
            .iter()
            .map(|file| file.name.as_str())
            .collect::<Vec<_>>(),
        ["uncertain-2.sst", "uncertain-1.sst", "uncertain-0.sst"]
    );
}

#[test]
fn should_preserve_range_tombstones_when_l0_file_endpoints_are_inclusive() -> MidgeResult<()> {
    // Arrange
    let mut database = Database::new();
    database.publish(
        0,
        &[
            put(b"a", b"visible", 1),
            put(b"m", b"visible", 1),
            put(b"z", b"visible", 1),
        ],
        &[],
    );
    database.publish(0, &[], &[(b"a", b"z", 2)]);
    let snapshot = database.snapshot();

    // Act
    let outside = snapshot.get(b"zz", u64::MAX)?;
    let outside_work = tables_consulted(&snapshot);
    let start = snapshot.get(b"a", u64::MAX)?;
    let middle = snapshot.get(b"m", u64::MAX)?;
    let end = snapshot.get(b"z", u64::MAX)?;

    // Assert
    assert!(outside.is_none());
    assert_eq!(outside_work, 0);
    assert!(start.is_none());
    assert!(middle.is_none());
    assert_eq!(end.as_deref(), Some(b"visible".as_slice()));
    Ok(())
}
