//! An offline inspection never acquires a writer lease. Its counters are
//! returned only after checking the entire selected cut and re-reading ROOT.
use super::{
    history, invalid, read, Catalog, FsError, FsPath, MidgeError, MidgeResult, Namespace, ReadFs,
    Root, ROOT, STAGED_ROOT,
};
use crate::selection::{
    wal::{RawRecord, SalvageReport},
    Identity, Prefix,
};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::stream::FileReader;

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

// Listings can reveal unaccounted residue, never the set to verify. Include
// retired files still pinned by readers without requiring that they exist.
fn orphan_tables(fs: &dyn ReadFs, catalog: &Catalog) -> MidgeResult<usize> {
    let mut files = fs
        .list_dir(&FsPath::new("."))
        .map_err(FsError::into_midge)?;
    files.retain(|entry| {
        !entry.is_dir
            && std::path::Path::new(&entry.name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
    });
    files.sort_unstable_by(|left, right| left.name.cmp(&right.name));
    let accounted = catalog
        .retained_tables()
        .filter(|table| {
            let name = table.id().name();
            files
                .binary_search_by(|entry| entry.name.cmp(&name))
                .is_ok()
        })
        .count();
    Ok(files.len().saturating_sub(accounted))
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

fn recheck(fs: &dyn ReadFs, namespace: Namespace, root: &Root) -> MidgeResult<()> {
    if Namespace::read_local(fs)? != Some(namespace) || read(fs, root.database)? != *root {
        return Err(MidgeError::Fenced(
            "selection changed during inspection".into(),
        ));
    }
    Ok(())
}

/// Inspect one local FORMAT 11 selection. A missing namespace and no
/// selector evidence leave format admission to the caller.
///
/// # Errors
/// Refuses caches, backup prefixes, damaged or incomplete selections,
/// a changed selection, failed reads and insufficient table memory.
pub fn inspect(fs: &dyn ReadFs, memory: &ResourceBudget) -> MidgeResult<Option<Inspection>> {
    let Some((namespace, root)) = selection(fs)? else {
        return Ok(None);
    };
    let catalog = Catalog::read_metadata(fs, &root)?;
    let mut report = Inspection {
        generation: root.generation,
        live_tables: catalog.tables().count(),
        pending_intents: catalog.pending_count(),
        ..Inspection::default()
    };
    for table in catalog.selected_tables() {
        let reader = table.open_local(fs, memory.clone().into())?.without_cache();
        reader.verify()?;
        let properties = reader.properties()?;
        if properties.max_sequence != table.max_sequence {
            return Err(invalid(
                "selected table sequence differs from verified contents",
            ));
        }
        report.verified_tables += 1;
        report.table_bytes = report.table_bytes.saturating_add(properties.file_bytes);
        report.data_pages += u64::from(properties.data_pages);
    }
    history::verify_with(fs, &root, &catalog, |txn, row| {
        report.wal_boundary = Some(txn.commit);
        report.wal_records += 1;
        let bytes = row.key.len()
            + row.value.as_ref().map_or(0, bytes::Bytes::len)
            + row.range_end.as_ref().map_or(0, bytes::Bytes::len);
        report.wal_bytes = report.wal_bytes.saturating_add(bytes as u64);
    })?;
    report.orphan_tables = orphan_tables(fs, &catalog)?;
    recheck(fs, namespace, &root)?;
    Ok(Some(report))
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
        MidgeError::CompatibilityError("WAL salvage requires a local FORMAT 11 selection".into())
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
