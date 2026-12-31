//! Locate point frames through the selected FORMAT 12 catalog and V12 index.
use cntryl_midge::MidgeResult;
use cntryl_midge_core::{common::resource_budget::ResourceBudget, io::RealFs};
use cntryl_midge_durability::selection::{local, Catalog};
use cntryl_midge_table::sst::v12::{
    Boundary, Footer, Kind, FOOTER_SIZE, FRAME_OVERHEAD, TAIL_BYTES,
};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub(super) struct Table {
    pub path: PathBuf,
    pub bytes: Vec<u8>,
    pub footer: Footer,
    points: Vec<usize>,
}

impl Table {
    pub fn uses(&self, algorithm: cntryl_midge_core::codec::CompressionAlgo) -> bool {
        // The checked frame header places the codec after both extents and kind.
        self.points
            .iter()
            .any(|offset| self.bytes[offset + 9] == algorithm.to_u8())
    }
}

pub(super) fn tables(path: &Path) -> MidgeResult<Vec<Table>> {
    let fs = RealFs::open_existing(path).map_err(cntryl_midge_core::io::FsError::into_midge)?;
    let root = local::salvage_wal(&fs, |event| {
        assert!(matches!(event, local::WalEvidence::Record(_)));
        Ok(())
    })?;
    let catalog = Catalog::read(&fs, &root)?;
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let mut result = Vec::new();
    for (_, table) in catalog.tables() {
        let reader = table.open_local(&fs, memory.clone().into())?;
        reader.verify()?;
        let path = path.join(table.id().name());
        let bytes = std::fs::read(&path)?;
        let footer = Footer::decode(
            &bytes[bytes.len() - FOOTER_SIZE..],
            table.length(),
            table.id().table,
        )?;
        let mut points = Vec::new();
        reader.visit_index(|entry| {
            if matches!(entry.boundary, Boundary::Point { .. }) {
                let offset = usize::try_from(entry.handle().offset).expect("bounded test file");
                assert_eq!(bytes[offset + 8], Kind::Points as u8);
                points.push(offset);
            }
            Ok(true)
        })?;
        result.push(Table {
            path,
            bytes,
            footer,
            points,
        });
    }
    Ok(result)
}

pub(super) fn single(path: &Path) -> MidgeResult<Table> {
    let mut live = tables(path)?;
    assert_eq!(live.len(), 1, "one flushed table must be selected");
    Ok(live.pop().unwrap())
}

pub(super) fn corrupt_point_page(path: &Path, page: usize) -> MidgeResult<()> {
    let table = single(path)?;
    let frame = table.points[page];
    assert!(
        frame < table.bytes.len().saturating_sub(TAIL_BYTES),
        "the point frame must be outside the reader's already pinned tail"
    );
    let payload = frame + FRAME_OVERHEAD - size_of::<u32>();
    let mut file = std::fs::OpenOptions::new().write(true).open(table.path)?;
    file.seek(SeekFrom::Start(payload as u64))?;
    file.write_all(&[table.bytes[payload] ^ 1])?;
    file.sync_all()?;
    Ok(())
}

pub(super) fn seeded_bytes(size: usize, seed: u32) -> Vec<u8> {
    let mut state = seed;
    (0..size)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            u8::try_from(state >> 24).expect("shifted state fits u8")
        })
        .collect()
}
