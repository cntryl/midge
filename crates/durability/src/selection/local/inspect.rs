//! Inspection reads the selected cut without taking a writer lease. Return
//! counters only after checking the complete cut and re-reading ROOT.
use super::{
    history, invalid, read, Catalog, FsError, FsPath, MidgeError, MidgeResult, Namespace, ReadFs,
    Root, ROOT, STAGED_ROOT,
};
use crate::selection::{
    table::VerifiedTable,
    wal::{RawRecord, SalvageReport, Transaction},
    Identity, Prefix,
};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::{DeadlineScope, OperationDeadline};
use cntryl_midge_core::io::scope_read_fs;
use cntryl_midge_core::io::stream::FileReader;
use cntryl_midge_core::types::{KeyState, RangeTombstone};
use cntryl_midge_table::sst::v12::{Properties, Reader};

#[derive(Debug, Default)]
pub struct Inspection {
    pub generation: u64,
    pub live_tables: usize,
    pub verified_tables: usize,
    pub table_bytes: u64,
    pub data_pages: u64,
    pub pending_intents: usize,
    pub orphan_tables: usize,
    pub wal_boundary: Option<u64>,
    pub wal_records: u64,
    pub wal_bytes: u64,
}

impl Inspection {
    pub(in crate::selection) fn for_catalog(root: &Root, catalog: &Catalog) -> Self {
        Self {
            generation: root.generation,
            live_tables: catalog.tables().count(),
            pending_intents: catalog.pending_count(),
            ..Self::default()
        }
    }

    pub(in crate::selection) fn table(&mut self, properties: &Properties) {
        self.verified_tables += 1;
        self.table_bytes = self.table_bytes.saturating_add(properties.file_bytes);
        self.data_pages += u64::from(properties.data_pages);
    }

    pub(in crate::selection) fn record(
        &mut self,
        txn: Transaction,
        row: &crate::wal::encoding::TxnBatchRecord,
    ) {
        self.wal_boundary = Some(txn.commit);
        self.wal_records += 1;
        let bytes = row.key.len()
            + row.value.as_ref().map_or(0, bytes::Bytes::len)
            + row.range_end.as_ref().map_or(0, bytes::Bytes::len);
        self.wal_bytes = self.wal_bytes.saturating_add(bytes as u64);
    }
}

/// Local files outside the live and prepared selections. Retired tables can
/// remain pinned by readers and do not indicate unexpected storage contents.
#[derive(Default)]
pub struct TableResidue {
    pub obsolete: Vec<String>,
    pub unaccounted: usize,
}

impl Catalog {
    /// List existing obsolete tables without treating a listing as authority.
    ///
    /// # Errors
    /// Propagates a failed directory listing.
    pub fn table_residue(&self, fs: &dyn ReadFs) -> MidgeResult<TableResidue> {
        let mut names: std::collections::BTreeSet<_> = fs
            .list_dir(&FsPath::new("."))
            .map_err(FsError::into_midge)?
            .into_iter()
            .filter(|entry| {
                !entry.is_dir
                    && std::path::Path::new(&entry.name)
                        .extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
            })
            .map(|entry| entry.name)
            .collect();
        for table in self.selected_tables() {
            names.remove(&table.id().name());
        }
        let retired = self
            .retired_tables()
            .filter(|table| names.contains(&table.id().name()))
            .count();
        Ok(TableResidue {
            unaccounted: names.len().saturating_sub(retired),
            obsolete: names.into_iter().collect(),
        })
    }
}

fn selection(fs: &dyn ReadFs) -> MidgeResult<Option<(Namespace, Root)>> {
    let Some(namespace) = Namespace::read_local(fs)? else {
        for name in [ROOT, STAGED_ROOT] {
            if fs.exists(&FsPath::new(name)).map_err(FsError::into_midge)? {
                return Err(invalid("missing namespace for local ROOT"));
            }
        }
        return Ok(None);
    };
    let database = namespace.local_database()?;
    let root = read(fs, database)?;
    if root.remote_ancestor.is_some() {
        return Err(invalid("private cache in local inspection"));
    }
    Ok(Some((namespace, root)))
}

/// Bind the candidate to the exact local creation claim and selected history.
///
/// # Errors
/// Rejects missing, mismatched, malformed or changing selections.
pub fn handoff_identity(fs: &dyn ReadFs) -> MidgeResult<crate::selection::Fingerprint> {
    let (namespace, root) = selection(fs)?.ok_or_else(|| invalid("missing handoff selection"))?;
    let mut bytes = namespace.encode().to_vec();
    bytes.extend_from_slice(&root.encode()?);
    recheck(fs, namespace, &root)?;
    Ok(crate::selection::digest(&bytes))
}

fn recheck(fs: &dyn ReadFs, namespace: Namespace, root: &Root) -> MidgeResult<()> {
    if Namespace::read_local(fs)? != Some(namespace) || read(fs, root.database)? != *root {
        return Err(MidgeError::Fenced(
            "selection changed during inspection".into(),
        ));
    }
    Ok(())
}

fn verified_reader<'a>(
    fs: &'a dyn ReadFs,
    table: &VerifiedTable,
    memory: &ResourceBudget,
) -> MidgeResult<(Reader<'a>, Properties)> {
    let reader = table.open_local(fs, memory.clone().into())?.without_cache();
    reader.verify()?;
    let properties = reader.properties()?;
    if properties.max_sequence != table.max_sequence {
        return Err(invalid(
            "selected table sequence differs from verified contents",
        ));
    }
    Ok((reader, properties))
}

/// Inspect one local FORMAT 12 selection. A missing namespace and no
/// selector evidence leave format admission to the caller.
///
/// # Errors
/// Refuses caches, backup prefixes, damaged or incomplete selections,
/// a changed selection, failed reads and insufficient table memory.
pub fn inspect(fs: &dyn ReadFs, memory: &ResourceBudget) -> MidgeResult<Option<Inspection>> {
    let Some((namespace, root)) = selection(fs)? else {
        return Ok(None);
    };
    inspect_cut(fs, memory, namespace, &root).map(Some)
}

impl super::LocalSelection {
    /// Verify the exact local selection captured at a runtime barrier.
    ///
    /// # Errors
    /// Refuses a changed selection, corrupt storage, expired deadline or
    /// insufficient memory. A scheduled WAL sync can advance ROOT while
    /// the barrier is active, so check both before and after inspection.
    pub fn inspect(
        &self,
        memory: &ResourceBudget,
        deadline: OperationDeadline,
    ) -> MidgeResult<Inspection> {
        let fs = scope_read_fs(self.fs.clone(), DeadlineScope::new(deadline));
        let (namespace, _) = selection(fs.as_ref())?
            .filter(|(_, root)| root == self.root())
            .ok_or_else(|| MidgeError::Fenced("selection changed before inspection".into()))?;
        inspect_cut(fs.as_ref(), memory, namespace, self.root())
    }
}

fn inspect_cut(
    fs: &dyn ReadFs,
    memory: &ResourceBudget,
    namespace: Namespace,
    root: &Root,
) -> MidgeResult<Inspection> {
    let catalog = Catalog::read_metadata(fs, root)?;
    let mut report = Inspection::for_catalog(root, &catalog);
    for table in catalog.selected_tables() {
        let (_, properties) = verified_reader(fs, table, memory)?;
        report.table(&properties);
    }
    history::verify_with(fs, root, &catalog, |txn, row| {
        report.record(txn, &row);
    })?;
    report.orphan_tables = catalog.table_residue(fs)?.unaccounted;
    recheck(fs, namespace, root)?;
    Ok(report)
}

/// Raw evidence carries no claim about visibility, expiry or family lifetime.
pub enum WalEvidence {
    Record(RawRecord),
    Omitted {
        database: Identity,
        selected: Prefix,
        bytes: std::ops::Range<u64>,
        reason: MidgeError,
    },
}

/// Export only selected WAL segments, including transactions covered by
/// later flushes. Skip a damaged segment's suffix at a transaction boundary.
/// A subsequent segment must independently match its selected predecessor.
///
/// # Errors
/// Discard all output on failure. Rejects an untrusted selection, a damaged
/// history index, a changed input during export, or a storage or sink error.
pub fn salvage_wal(
    fs: &dyn ReadFs,
    mut export: impl FnMut(WalEvidence) -> MidgeResult<()>,
) -> MidgeResult<Root> {
    let (namespace, root) = selection(fs)?.ok_or_else(|| {
        MidgeError::CompatibilityError("WAL salvage requires a local FORMAT 12 selection".into())
    })?;
    history::visit_prefixes(fs, &root, |selected, previous| {
        let path = super::segment_path(selected.segment);
        let mut started = false;
        let result = super::required_file(fs, &path).and_then(|file| {
            let mut source = FileReader::new(file).map_err(MidgeError::Io)?;
            root.salvage_prefix(&mut source, selected, previous, |record| {
                started = true;
                export(WalEvidence::Record(record))
            })
        });
        let report = match result {
            // No record can be identified if the file or header is missing.
            // Once delivery starts, a second-pass or sink error is fatal.
            Err(error @ MidgeError::Corruption(_)) if !started => SalvageReport {
                omitted: 0..selected.end,
                damage: Some(error),
            },
            other => other?,
        };
        if let Some(reason) = report.damage {
            export(WalEvidence::Omitted {
                database: root.database,
                selected,
                bytes: report.omitted,
                reason,
            })?;
        }
        Ok(())
    })?;
    recheck(fs, namespace, &root)?;
    Ok(root)
}

/// Physical table evidence has no transaction boundaries or visibility claim.
/// A damaged table is omitted from byte zero through its full selected length.
pub enum TableEvidence<'a> {
    Point { key: &'a [u8], state: KeyState },
    Range(&'a RangeTombstone),
    Omitted(MidgeError),
}

/// Export the manifest's live tables at the same cut as [`salvage_wal`].
/// Exclude prepared, retired and unselected outputs. Before exporting any
/// member of a table, check its digest, point and range pages, and metadata
/// on the same handle. A damaged deletion can never leave a partial table.
///
/// # Errors
/// Discard the stream on a selection change, invalid catalog, failed second
/// read, storage or sink failure, or insufficient memory.
pub fn salvage_tables(
    fs: &dyn ReadFs,
    expected: &Root,
    memory: &ResourceBudget,
    mut export: impl FnMut(&VerifiedTable, TableEvidence<'_>) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let (namespace, root) = selection(fs)?
        .filter(|(_, root)| root == expected)
        .ok_or_else(|| MidgeError::Fenced("selection changed before table salvage".into()))?;
    let catalog = Catalog::read_metadata(fs, &root)?;
    for (_, table) in catalog.tables() {
        let reader = match verified_reader(fs, table, memory) {
            Ok((reader, _)) => reader,
            Err(error @ MidgeError::Corruption(_)) => {
                export(table, TableEvidence::Omitted(error))?;
                continue;
            }
            Err(error) => return Err(error),
        };
        reader.visit_points(false, |key, state| {
            export(table, TableEvidence::Point { key, state })?;
            Ok(true)
        })?;
        reader.visit_ranges(false, |range| {
            export(table, TableEvidence::Range(range))?;
            Ok(true)
        })?;
    }
    recheck(fs, namespace, &root)
}
