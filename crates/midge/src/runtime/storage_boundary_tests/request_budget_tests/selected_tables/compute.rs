use super::{
    control, stage_table, Arc, CloudStorage, CompressionPolicy, Dialect, EntryType, Fixture, Fs,
    MidgeError, OperationDeadline, Point, ResourceBudget, SkipListMemtable, TableId, ID,
};
use cntryl_midge_core::common::{MidgeResult, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_durability::selection::{local::TableFactory, remote::CloudSelection};
use cntryl_midge_table::sst::{v6::TAIL_BYTES, SstFactory};
use std::path::Path;

const INPUT: TableId = TableId { family: 0, ..ID };

fn selected_input(
    fixture: &Fixture,
    deadline: &OperationDeadline,
) -> MidgeResult<(Arc<CloudSelection>, Arc<dyn Fs>)> {
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (store, mut genesis) = control(cloud.clone());
    genesis.sequence_limit = 256;
    let mut writer = store.initialize([3; 16], genesis, deadline)?;
    let source = SkipListMemtable::new();
    // Keep the first point page outside the reader's tail and leave a valid
    // local file in place. Neither may hide a changed remote generation.
    let rows = (0..128_u32).map(|n| {
        let key = n.to_be_bytes().to_vec();
        let value = vec![1; 1024];
        let sequence = u64::from(n) + 1;
        source
            .put_with_seq(key.clone(), value.clone(), sequence, None)
            .unwrap();
        Point {
            key,
            value: Some(value),
            op_type: EntryType::Put,
            sequence,
            expiration: None,
        }
    });
    let local = stage_table(fixture, INPUT, rows);
    let memory = ResourceBudget::new(1024 * 1024);
    let output = INPUT
        .verify_flush(local.as_ref(), &source, 129, &memory)?
        .bind_remote(local.clone(), cloud, deadline, &memory)?;
    writer.prepare_flush([6; 16], output, deadline)?;
    writer.commit_intent([6; 16], [7; 16], deadline)?;
    let selected = writer.read_selection()?;
    writer.release(deadline)?;
    fixture.state.lock().unwrap().requests.clear();
    Ok((selected, local))
}

#[test]
fn should_charge_one_cloud_pin_when_compaction_cursors_share_an_input() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let (selected, local) = selected_input(&fixture, &deadline)?;
    let factory = TableFactory::from_cloud_selection(
        &selected,
        local,
        0,
        4096,
        CompressionPolicy::None,
        deadline,
    )?;
    let name = INPUT.name();
    let path = Path::new(&name);
    let pin = selected
        .catalog()
        .tables()
        .next()
        .unwrap()
        .1
        .remote_pin_bytes();
    let budget = ResourceBudget::new(1024 * 1024);

    // Act
    let denied = factory.open_compaction_cursors(path, ResourceBudget::new(pin - 1));
    let denied_requests = fixture.state.lock().unwrap().requests.len();
    let mut input = factory.open_compaction_cursors(path, budget.clone())?;
    let first = input.versions.next().unwrap()?;
    drop(input.versions);
    let retained = budget.used();
    drop(input.ranges);

    // Assert
    assert!(matches!(denied, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(denied_requests, 0);
    assert_eq!(first.key, 0_u32.to_be_bytes());
    assert_eq!(first.seq, 1);
    assert!(retained >= TAIL_BYTES + pin);
    assert_eq!(budget.used(), 0);
    let requests = &fixture.state.lock().unwrap().requests;
    assert_eq!(
        requests
            .iter()
            .filter(|(method, _)| method == "HEAD")
            .count(),
        1
    );
    Ok(())
}

#[test]
fn should_reject_a_local_copy_when_the_cloud_compaction_generation_changes() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let (selected, local) = selected_input(&fixture, &deadline)?;
    let factory = TableFactory::from_cloud_selection(
        &selected,
        local,
        0,
        4096,
        CompressionPolicy::None,
        deadline,
    )?;
    let budget = ResourceBudget::new(1024 * 1024);
    let name = INPUT.name();
    let path = Path::new(&name);
    let mut input = factory.open_compaction_cursors(path, budget.clone())?;
    let key = fixture.dialect.path(&INPUT.remote_key());

    // Act
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .get_mut(&key)
        .unwrap()
        .1 += 1;
    let changed = input.versions.next();
    drop(input);
    let reopened = factory.open_compaction_cursors(path, budget.clone());

    // Assert
    assert!(matches!(changed, Some(Err(_))));
    assert!(matches!(reopened, Err(MidgeError::Corruption(_))));
    assert_eq!(budget.used(), 0);
    Ok(())
}
