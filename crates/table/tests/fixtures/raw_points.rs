//! V12 reader for the matched raw point workloads.
#[path = "raw_point_rows.rs"]
pub mod raw_point_rows;

use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{FsPath, ReadFs, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_table::sst::v12;
use raw_point_rows::{HitProbe, Rows, READ_BUDGET_BYTES, SNAPSHOT};

const PATH: &str = "raw-points.sst";
const TABLE: [u8; 16] = [6; 16];

pub fn write(rows: &Rows, page_bytes: usize) -> (tempfile::TempDir, RealFs) {
    let directory = tempfile::tempdir().expect("point-only SST directory");
    let fs = RealFs::new(directory.path()).expect("open SST directory");
    let mut file =
        std::fs::File::create(directory.path().join(PATH)).expect("create point-only SST");
    let points = rows.written().map(|(key, sequence, value)| v12::Point {
        key: key.to_vec(),
        sequence,
        value: Some(value.to_vec()),
        op_type: EntryType::Put,
        expiration: None,
    });
    v12::Builder {
        table: TABLE,
        family: 0,
        page_bytes,
        compression: cntryl_midge_core::codec::CompressionPolicy::default(),
    }
    .write(&mut file, points, &[])
    .expect("write point-only SST");
    (directory, fs)
}

pub fn open(fs: &RealFs) -> v12::Reader<'_> {
    let file = fs.open_read(&FsPath::new(PATH)).expect("open raw points");
    v12::Reader::open(
        file,
        TABLE,
        0,
        ResourceBudget::new(READ_BUDGET_BYTES).into(),
    )
    .expect("open point-only SST")
}

pub fn lookup(reader: &v12::Reader<'_>, key: &[u8]) -> (KeyState, u64) {
    let (state, _, blocks) = reader.raw_state_at_with_stats(key, SNAPSHOT).unwrap();
    (state, blocks)
}

pub fn check_cold_hit(
    reader: &v12::Reader<'_>,
    probe: &HitProbe,
    result: &(KeyState, u64),
    before: (u64, u64, u64),
) -> (u64, u64) {
    probe.check(result);
    assert_eq!((before.1, before.2), (0, 0), "reader must start cold");
    let after = reader.read_counts();
    assert_eq!(after.1 - before.1, 1, "cold hit must decode one data page");
    assert!(after.2 > before.2);
    let warm = lookup(reader, &probe.key);
    probe.check(&warm);
    assert_eq!(
        reader.read_counts(),
        after,
        "data and routing must stay resident"
    );
    (after.2 - before.2, after.0 - before.0)
}
