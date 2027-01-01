//! The block size that the options report is the block size flush writes.
use super::*;

fn put_noise(engine: &Engine, family: u32) {
    let mut noise = 7u64;
    let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite).unwrap();
    for index in 0..1000u32 {
        let value: Vec<u8> = (0..128)
            .flat_map(|_| {
                noise = noise
                    .wrapping_mul(0x5851_F42D_4C95_7F2D)
                    .wrapping_add(0x1405_7B7E_F767_814F);
                noise.rotate_left(32).to_le_bytes()
            })
            .collect();
        tx.put(index.to_be_bytes().to_vec(), value, None).unwrap();
    }
    tx.commit(WriteOptions::strict()).unwrap();
}

#[test]
fn should_write_the_configured_block_size_when_the_goal_changes() {
    for goal in [
        crate::Goal::Latency,
        crate::Goal::Throughput,
        crate::Goal::Economy,
    ] {
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let options = OpenOptions::local(directory.path())
            .goal(goal)
            .background_compaction_for_testing(false)
            .build()
            .unwrap();
        let block_size = u64::try_from(crate::config::SST_BLOCK_SIZE).unwrap();
        let engine = Engine::open(options).unwrap();
        let cf = engine.get_column_family("default").unwrap();
        put_noise(&engine, cf.id());

        // Act
        engine.flush_cf(&cf).unwrap();

        // Assert: a full scan reads each block once.
        let before = engine.runtime_handle.diagnostics.snapshot();
        let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
        let rows = tx.scan(&Query::new()).unwrap().try_collect().unwrap();
        let after = engine.runtime_handle.diagnostics.snapshot();
        let blocks = after.data_blocks_read - before.data_blocks_read;
        let bytes: usize = rows
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        let average = u64::try_from(bytes).unwrap() / blocks;
        assert!(
            (block_size / 2..=block_size * 2).contains(&average),
            "{goal:?}: {blocks} blocks of {average} bytes instead of {block_size}"
        );
    }
}
