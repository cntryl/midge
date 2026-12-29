//! Immutable WAL history. Each rotation replaces only the bounded head page
//! or links a new head. A reader resolves at most fourteen pages beside the
//! manifest and intent references. Listings play no part in recovery.

use super::{
    invalid,
    local::{new_file, read, segment_path},
    namespace::Namespace,
    Identity, Root,
};
use crate::selection::{
    wal::{self, Link, Summary, Transaction},
    wire, Kind, Prefix, Reference, MAX_CONTROL_BYTES, MAX_ROOT_BYTES,
};
use crate::wal::encoding::TxnBatchRecord;
use crate::wal::frame::WAL_MAX_RECORD_LEN;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{stream::FileReader, Durability};
use cntryl_midge_core::io::{Fs, FsError, FsPath, ReadFs};
use serde::{Deserialize, Serialize};

pub(super) mod cloud;

mod private;
pub(super) use private::PrivateHistory;

const MAGIC: [u8; 8] = *b"MDGEWH11";
const MAX_PAGES: u8 = 14;

#[must_use]
pub fn history_path(id: Identity) -> FsPath {
    FsPath::new(format!("HISTORY-{}", hex::encode(id)))
}

#[derive(Serialize, Deserialize)]
struct Sealed {
    end: u64,
    summary: Summary,
    version: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Page {
    database: Identity,
    id: Identity,
    depth: u8,
    previous: Option<Reference>,
    entries: Vec<Sealed>,
}

impl Page {
    fn read(fs: &dyn ReadFs, root: &Root, reference: &Reference) -> MidgeResult<Self> {
        reference.validate(Kind::WalHistory, false)?;
        let path = history_path(reference.id);
        let file = super::local::required_file(fs, &path)?;
        if reference.length > MAX_ROOT_BYTES as u64
            || file.len().map_err(FsError::into_midge)? != reference.length
        {
            return Err(invalid("WAL history extent"));
        }
        let bytes = file
            .read_at(0, reference.length)
            .map_err(FsError::into_midge)?;
        reference.verify(&bytes, None)?;
        let page: Self = wire::decode(MAGIC, &bytes)?;
        page.validate(root, reference)?;
        Ok(page)
    }

    fn validate(&self, root: &Root, reference: &Reference) -> MidgeResult<()> {
        if self.database != root.database
            || self.id != reference.id
            || self.entries.is_empty()
            || !(1..=MAX_PAGES).contains(&self.depth)
            || (self.depth == 1) != self.previous.is_none()
            || self
                .entries
                .iter()
                .any(|entry| entry.version.is_some() != root.active.is_none())
        {
            return Err(invalid("WAL history page identity or depth"));
        }
        Ok(())
    }

    fn append(mut self, entry: Sealed, old: Option<Reference>) -> MidgeResult<Vec<u8>> {
        self.entries.push(entry);
        if let Ok(bytes) = wire::encode(MAGIC, &self) {
            return Ok(bytes);
        }
        if self.entries.len() == 1 || self.depth == MAX_PAGES {
            return Err(invalid("WAL history requires a checkpoint"));
        }
        self.depth += 1;
        self.previous = old;
        let newest = self.entries.pop().ok_or_else(|| invalid("empty history"))?;
        self.entries = vec![newest];
        wire::encode(MAGIC, &self)
    }
}

pub(super) fn extend(
    fs: &dyn Fs,
    root: &Root,
    id: Identity,
    end: u64,
    summary: Summary,
    budget: Option<&mut PrivateHistory>,
) -> MidgeResult<Reference> {
    let mut page = match &root.wal {
        Some(reference) => Page::read(fs, root, reference)?,
        None => Page {
            database: root.database,
            id,
            depth: 1,
            previous: None,
            entries: Vec::new(),
        },
    };
    page.id = id;
    let bytes = page.append(
        Sealed {
            end,
            summary,
            version: None,
        },
        root.wal.clone(),
    )?;
    let reference = store_page(fs, id, bytes, budget)?;
    let mut candidate = root.clone();
    candidate.wal = Some(reference.clone());
    check_extent(fs, &candidate)?;
    Ok(reference)
}

fn store_page(
    fs: &dyn Fs,
    id: Identity,
    bytes: Vec<u8>,
    mut budget: Option<&mut PrivateHistory>,
) -> MidgeResult<Reference> {
    let charge = budget
        .as_deref_mut()
        .map(|tracker| tracker.admit(bytes.len()))
        .transpose()?;
    let reference = Reference::from_bytes(Kind::WalHistory, id, &bytes, None);
    let mut file = new_file(fs, &history_path(id))?;
    file.write_at(0, bytes.into())
        .map_err(FsError::into_midge)?;
    file.sync(Durability::Durable)
        .map_err(FsError::into_midge)?;
    if let (Some(tracker), Some(charge)) = (budget, charge) {
        tracker.record(reference.clone(), charge);
    }
    Ok(reference)
}

pub(super) fn check_extent(fs: &dyn ReadFs, root: &Root) -> MidgeResult<()> {
    pages(fs, root).map(drop)
}

pub(super) fn check_flush(
    fs: &dyn ReadFs,
    root: &Root,
    catalog: &super::Catalog,
    flush: &super::table::FrozenFlush<'_>,
) -> MidgeResult<()> {
    let chain = pages(fs, root)?;
    walk(fs, root, &chain, |txn, row| flush.check(catalog, txn, &row)).map(drop)
}

fn pages(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Vec<Page>> {
    load_pages(root, |reference| Page::read(fs, root, reference))
}

fn load_pages(
    root: &Root,
    mut load: impl FnMut(&Reference) -> MidgeResult<Page>,
) -> MidgeResult<Vec<Page>> {
    let mut pages = Vec::<Page>::new();
    let mut next = root.wal.clone();
    let mut extent = root.manifest.length + root.intents.length;
    while let Some(reference) = next {
        if reference.length > MAX_CONTROL_BYTES - extent || pages.len() >= usize::from(MAX_PAGES) {
            return Err(invalid("WAL history exceeds recovery budget"));
        }
        extent += reference.length;
        let mut page = load(&reference)?;
        if pages
            .last()
            .is_some_and(|newer| newer.depth != page.depth + 1)
        {
            return Err(invalid("broken WAL history links"));
        }
        next = page.previous.take();
        pages.push(page);
    }
    pages.reverse();
    Ok(pages)
}

pub(super) fn inventory(
    fs: &dyn ReadFs,
    root: &Root,
    mut visit: impl FnMut(FsPath, u64) -> MidgeResult<()>,
) -> MidgeResult<()> {
    for page in pages(fs, root)? {
        let path = history_path(page.id);
        let size = fs.metadata(&path).map_err(FsError::into_midge)?.len;
        visit(path, size)?;
        for entry in page.entries {
            visit(segment_path(entry.summary.link.segment), entry.end)?;
        }
    }
    let active = root.active.ok_or_else(|| invalid("missing local prefix"))?;
    visit(segment_path(active.segment), active.end)
}

pub(super) fn anchor(root: &Root) -> Option<Link> {
    (root.retired != 0).then_some(Link {
        segment: root.retired,
        digest: root.anchor,
        last_sequence: root.anchor_sequence,
    })
}

pub(super) fn sealed_segment(
    fs: &dyn ReadFs,
    root: &Root,
    segment: u64,
) -> MidgeResult<(Prefix, Option<Link>)> {
    let mut previous = anchor(root);
    for entry in pages(fs, root)?.into_iter().flat_map(|page| page.entries) {
        let link = entry.summary.link;
        if link.segment == segment {
            let prefix = Prefix {
                segment,
                end: entry.end,
                digest: link.digest,
            };
            return Ok((prefix, previous));
        }
        previous = Some(link);
    }
    Err(invalid("segment is absent from sealed history"))
}

// A salvage pass can still check the next segment's header against its
// selected predecessor if a previous segment is missing or damaged.
pub(super) fn visit_prefixes(
    fs: &dyn ReadFs,
    root: &Root,
    mut visit: impl FnMut(Prefix, Option<Link>) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let active = root.active.ok_or_else(|| invalid("missing active WAL"))?;
    let mut previous = anchor(root);
    for entry in pages(fs, root)?.into_iter().flat_map(|page| page.entries) {
        let link = entry.summary.link;
        if entry.end == 0
            || link.digest == [0; 32]
            || link.segment <= previous.map_or(0, |p| p.segment)
            || link.segment >= active.segment
            || link.last_sequence < previous.map_or(0, |p| p.last_sequence)
            || link.last_sequence > root.sequence_limit
        {
            return Err(invalid("invalid selected WAL link"));
        }
        let prefix = Prefix {
            segment: link.segment,
            digest: link.digest,
            end: entry.end,
        };
        visit(prefix, previous)?;
        previous = Some(link);
    }
    visit(active, previous)
}

fn walk(
    fs: &dyn ReadFs,
    root: &Root,
    pages: &[Page],
    mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    walk_segments(fs, root, pages, WAL_MAX_RECORD_LEN, |_, txn, row| {
        visit(txn, row)
    })
}

fn walk_segments(
    fs: &dyn ReadFs,
    root: &Root,
    pages: &[Page],
    max_frame_bytes: usize,
    mut visit: impl FnMut(u64, Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    let mut previous = anchor(root);
    let mut scan = |prefix: Prefix| {
        let path = segment_path(prefix.segment);
        let file = super::local::required_file(fs, &path)?;
        let mut source = FileReader::new(file).map_err(MidgeError::Io)?;
        let result = wal::scan_stream(
            &mut source,
            root,
            prefix,
            previous,
            max_frame_bytes,
            |txn, row| visit(prefix.segment, txn, row),
        )?;
        previous = Some(result.link);
        Ok::<_, MidgeError>(result)
    };
    for entry in pages.iter().flat_map(|page| &page.entries) {
        let link = entry.summary.link;
        let prefix = Prefix {
            segment: link.segment,
            digest: link.digest,
            end: entry.end,
        };
        if scan(prefix)? != entry.summary {
            return Err(invalid("sealed WAL summary or family maxima"));
        }
    }
    scan(root.active.ok_or_else(|| invalid("missing active WAL"))?)
}

pub(super) fn cache_suffix(
    fs: &dyn ReadFs,
    root: &Root,
    remote_tip: Option<Link>,
    catalog: &super::Catalog,
    mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<()> {
    verify_cache_suffix(fs, root, remote_tip, catalog, |txn, row, replay| {
        if replay {
            visit(txn, row)?;
        }
        Ok(())
    })?;
    Ok(())
}

// Inspect every selected transaction after the exact remote overlap. A
// later flush only changes replay eligibility, never membership in the WAL.
pub(super) fn verify_cache_suffix(
    fs: &dyn ReadFs,
    root: &Root,
    remote_tip: Option<Link>,
    catalog: &super::Catalog,
    visit: impl FnMut(Transaction, TxnBatchRecord, bool) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    verify_bounded_suffix(fs, root, remote_tip, catalog, WAL_MAX_RECORD_LEN, visit)
}

pub(super) fn verify_bounded_suffix(
    fs: &dyn ReadFs,
    root: &Root,
    remote_tip: Option<Link>,
    catalog: &super::Catalog,
    max_frame_bytes: usize,
    mut visit: impl FnMut(Transaction, TxnBatchRecord, bool) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    let pages = pages(fs, root)?;
    let covered = remote_tip.map_or(0, |link| link.segment);
    let last = walk_segments(fs, root, &pages, max_frame_bytes, |segment, txn, row| {
        if segment > covered {
            visit(txn, row, catalog.needs_replay(txn)?)?;
        }
        Ok(())
    })?;
    let matches = anchor(root) == remote_tip
        || Some(last.link) == remote_tip
        || pages
            .iter()
            .flat_map(|page| &page.entries)
            .any(|entry| Some(entry.summary.link) == remote_tip);
    if !matches {
        return Err(invalid("private WAL diverges from selected remote history"));
    }
    Ok(last)
}

/// Called after proving exact overlap, with the previous writer fenced by
/// expiry. Freeze only the selected byte extent of the last active file.
pub(super) fn unpublished_prefixes(
    fs: &dyn ReadFs,
    root: &Root,
    remote_tip: Option<Link>,
    mut visit: impl FnMut(Prefix) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let covered = remote_tip.map_or(0, |link| link.segment);
    for entry in pages(fs, root)?.into_iter().flat_map(|page| page.entries) {
        let link = entry.summary.link;
        if link.segment > covered {
            visit(Prefix {
                segment: link.segment,
                end: entry.end,
                digest: link.digest,
            })?;
        }
    }
    let active = root.active.ok_or_else(|| invalid("missing private WAL"))?;
    if active.segment > covered {
        visit(active)?;
    }
    Ok(())
}

pub(super) fn verify(
    fs: &dyn ReadFs,
    root: &Root,
    catalog: &super::Catalog,
) -> MidgeResult<Summary> {
    verify_with(fs, root, catalog, |_, _| {})
}

// Count all selected operations, including rows covered by a later flush.
// The caller discards its counters on any failure of the complete walk.
pub(super) fn verify_with(
    fs: &dyn ReadFs,
    root: &Root,
    catalog: &super::Catalog,
    mut observe: impl FnMut(Transaction, TxnBatchRecord),
) -> MidgeResult<Summary> {
    let chain = pages(fs, root)?;
    walk(fs, root, &chain, |txn, row| {
        catalog.needs_replay(txn)?;
        observe(txn, row);
        Ok(())
    })
}

pub(super) struct Checkpoint {
    anchor: Link,
    suffix: Vec<Page>,
}

/// A cache may trim only up to the exact sealed link selected remotely.
/// In particular a matching segment ID alone does not prove overlap.
pub(super) fn shared_prefix(
    fs: &dyn ReadFs,
    root: &Root,
    tip: Option<Link>,
) -> MidgeResult<Option<Checkpoint>> {
    if anchor(root) == tip {
        return Ok(None);
    }
    let tip = tip.ok_or_else(|| invalid("remote WAL precedes the private anchor"))?;
    let mut suffix = pages(fs, root)?;
    let mut found = false;
    for page in &mut suffix {
        if let Some(index) = page
            .entries
            .iter()
            .position(|entry| entry.summary.link == tip)
        {
            page.entries.drain(..=index);
            found = true;
            break;
        }
        page.entries.clear();
    }
    if !found {
        return Err(invalid(
            "remote WAL tip is absent from sealed cache history",
        ));
    }
    suffix.retain(|page| !page.entries.is_empty());
    Ok(Some(Checkpoint {
        anchor: tip,
        suffix,
    }))
}

pub(super) fn checkpoint(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Option<Checkpoint>> {
    let catalog = super::Catalog::read(fs, root)?;
    let suffix = pages(fs, root)?;
    walk(fs, root, &suffix, |txn, _| {
        catalog.needs_replay(txn).map(|_| ())
    })?;
    covered(&catalog, suffix)
}

fn covered(catalog: &super::Catalog, mut suffix: Vec<Page>) -> MidgeResult<Option<Checkpoint>> {
    let mut anchor = None;
    for page in &mut suffix {
        let mut count = 0;
        for entry in &page.entries {
            if !catalog.covers(&entry.summary.maxima)? {
                break;
            }
            count += 1;
            anchor = Some(entry.summary.link);
        }
        page.entries.drain(..count);
        if !page.entries.is_empty() {
            break;
        }
    }
    suffix.retain(|page| !page.entries.is_empty());
    Ok(anchor.map(|anchor| Checkpoint { anchor, suffix }))
}

impl Checkpoint {
    fn rewrite(
        mut self,
        candidate: &mut Root,
        mut store: impl FnMut(Identity, Vec<u8>) -> MidgeResult<Reference>,
    ) -> MidgeResult<()> {
        candidate.retired = self.anchor.segment;
        candidate.anchor = self.anchor.digest;
        candidate.anchor_sequence = self.anchor.last_sequence;
        candidate.wal = None;
        for (index, page) in self.suffix.iter_mut().enumerate() {
            page.previous = candidate.wal.take();
            page.depth = u8::try_from(index + 1).map_err(|_| invalid("history depth"))?;
            let seed = [candidate.publication, page.id].concat();
            page.id
                .copy_from_slice(&crate::selection::digest(&seed)[..16]);
            candidate.wal = Some(store(page.id, wire::encode(MAGIC, page)?)?);
        }
        Ok(())
    }

    pub(super) fn stage(
        self,
        fs: &dyn Fs,
        candidate: &mut Root,
        mut budget: Option<&mut PrivateHistory>,
    ) -> MidgeResult<()> {
        self.rewrite(candidate, |id, bytes| {
            store_page(fs, id, bytes, budget.as_deref_mut())
        })?;
        fs.sync_dir(&FsPath::new("."), Durability::Durable)
            .map_err(FsError::into_midge)?;
        check_extent(fs, candidate)
    }
}

/// Verify every sealed segment and the active prefix before replaying the
/// first row. Callers discard staged recovery if the second pass fails.
///
/// # Errors
/// Fails closed on broken references, gaps, incorrect maxima or corruption.
pub fn replay(
    fs: &dyn ReadFs,
    database: Identity,
    mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Root> {
    let root = read(fs, database)?;
    if !Namespace::read_local(fs)?.is_some_and(|n| n.matches_local(database, false)) {
        return Err(invalid("wrong journal namespace"));
    }
    let catalog = super::Catalog::read(fs, &root)?;
    let chain = pages(fs, &root)?;
    walk(fs, &root, &chain, |txn, _| {
        catalog.needs_replay(txn).map(|_| ())
    })?;
    walk(fs, &root, &chain, |txn, record| {
        if catalog.needs_replay(txn)? {
            visit(txn, record)?;
        }
        Ok(())
    })?;
    Ok(root)
}
