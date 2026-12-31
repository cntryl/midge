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

mod verified;
pub(super) use verified::VerifiedSegments;

const MAGIC: [u8; 8] = *b"MDGEWH12";
const MAX_PAGES: u8 = 14;

/// Flush the oldest families once the history reaches this many pages.
const PRESSURE_PAGES: u8 = 4;
/// Stop sealing for convenience here. The remaining pages are for takeover,
/// which must always be able to link the segment of the previous writer.
const SEAL_PAGES: u8 = 12;
/// Unit tests fill the entire history. Production pages are bounded only by
/// their encoded size.
const PAGE_ENTRIES: usize = if cfg!(test) { 8 } else { MAX_ROOT_BYTES };

#[must_use]
pub fn history_path(id: Identity) -> FsPath {
    FsPath::new(format!(
        "{}{}",
        cntryl_midge_core::CloudObjectLayout::HISTORY_PREFIX,
        hex::encode(id)
    ))
}

#[derive(Serialize, Deserialize)]
struct Sealed {
    end: u64,
    link: Link,
    version: Option<String>,
}

impl Sealed {
    fn prefix(&self) -> Prefix {
        Prefix {
            segment: self.link.segment,
            digest: self.link.digest,
            end: self.end,
        }
    }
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
        if self.entries.len() <= PAGE_ENTRIES {
            if let Ok(bytes) = wire::encode(MAGIC, &self) {
                return Ok(bytes);
            }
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
    link: Link,
    budget: Option<&mut PrivateHistory>,
) -> MidgeResult<(Reference, u8)> {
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
            link,
            version: None,
        },
        root.wal.clone(),
    )?;
    let depth = wire::decode::<Page>(MAGIC, &bytes)?.depth;
    let reference = store_page(fs, id, bytes, budget)?;
    let mut candidate = root.clone();
    candidate.wal = Some(reference.clone());
    check_extent(fs, &candidate)?;
    Ok((reference, depth))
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
    verified: &mut VerifiedSegments,
) -> MidgeResult<FlushRetirement> {
    cntryl_midge_core::failpoints::fail_point!("midge::selection::before_flush_wal_check");
    let chain = pages(fs, root)?;
    // A large immutable can outlive a transient memory peak, and some
    // configurations deliberately cap flush scratch. Preserve the existing
    // exact check when the optional index cannot fit. Both paths run on the
    // flush worker during normal ingestion.
    let rows = match super::table::FlushRows::new(flush) {
        Ok(rows) => Some(rows),
        Err(MidgeError::ResourceLimit(_)) => None,
        Err(error) => return Err(error),
    };
    let (family, through) = (flush.id().family, flush.through());
    let frontier = catalog.family_frontier(family)?;
    let check = |txn, row: TxnBatchRecord| {
        catalog.needs_replay(txn)?;
        match &rows {
            Some(rows) => rows.check(catalog, txn, &row),
            None => flush.check(catalog, txn, &row),
        }
    };
    verified.retire(root.retired);
    let mut retirement = FlushRetirement::default();
    let mut previous = anchor(root);
    for entry in sealed_entries(&chain) {
        if let Some(known) = verified.covered(entry.link, family, frontier) {
            retirement.observe(known.clone(), catalog, family, through)?;
        } else {
            let summary = scan_segment(fs, root, entry.prefix(), previous, check)?;
            if summary.link != entry.link {
                return Err(invalid("sealed WAL link"));
            }
            verified.retain(&summary);
            retirement.observe(summary, catalog, family, through)?;
        }
        previous = Some(entry.link);
    }
    let active = root.active.ok_or_else(|| invalid("missing active WAL"))?;
    scan_segment(fs, root, active, previous, check)?;
    Ok(retirement)
}

fn sealed_entries(pages: &[Page]) -> impl Iterator<Item = &Sealed> {
    pages.iter().flat_map(|page| &page.entries)
}

fn scan_segment(
    fs: &dyn ReadFs,
    root: &Root,
    prefix: Prefix,
    previous: Option<Link>,
    visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    let file = super::local::required_file(fs, &segment_path(prefix.segment))?;
    wal::scan_stream(
        &mut FileReader::new(file).map_err(MidgeError::Io)?,
        root,
        prefix,
        previous,
        WAL_MAX_RECORD_LEN,
        visit,
    )
}

fn pages(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Vec<Page>> {
    load_pages(root, |reference| Page::read(fs, root, reference))
}

/// The selected page chain, newest first.
pub(super) fn page_references(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Vec<Reference>> {
    let mut references = Vec::new();
    load_pages(root, |reference| {
        references.push(reference.clone());
        Page::read(fs, root, reference)
    })?;
    Ok(references)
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
            visit(segment_path(entry.link.segment), entry.end)?;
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
        let link = entry.link;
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
        let link = entry.link;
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
        let link = entry.link;
        let prefix = Prefix {
            segment: link.segment,
            digest: link.digest,
            end: entry.end,
        };
        if scan(prefix)?.link != link {
            return Err(invalid("sealed WAL link"));
        }
    }
    scan(root.active.ok_or_else(|| invalid("missing active WAL"))?)
}

/// Coverage of the sealed prefix at the captured catalog cut. Later WAL
/// extensions are never retired based on this receipt.
#[derive(Default)]
pub(super) struct FlushRetirement {
    through: Option<Link>,
    blocker: Option<Summary>,
}

impl FlushRetirement {
    fn observe(
        &mut self,
        sealed: Summary,
        catalog: &super::Catalog,
        family: u32,
        through: u64,
    ) -> MidgeResult<()> {
        if self.blocker.is_none() {
            if catalog
                .first_uncovered_with_flush(&sealed.maxima, Some((family, through)))?
                .is_some()
            {
                self.blocker = Some(sealed);
            } else {
                self.through = Some(sealed.link);
            }
        }
        Ok(())
    }

    pub(super) fn checkpoint(
        &self,
        fs: &dyn ReadFs,
        root: &Root,
        retained: &mut Retained,
    ) -> MidgeResult<Option<Checkpoint>> {
        let checkpoint = self
            .through
            .map(|through| shared_prefix(fs, root, Some(through)))
            .transpose()?
            .flatten();
        retained.oldest.clone_from(&self.blocker);
        Ok(checkpoint)
    }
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
            .any(|entry| Some(entry.link) == remote_tip);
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
        let link = entry.link;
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
        if let Some(index) = page.entries.iter().position(|entry| entry.link == tip) {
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

/// Known shape of the selected history. The writer has to flush families
/// before the pages run out, starting with the one that blocks retirement.
#[derive(Default)]
pub(super) struct Retained {
    pages: u8,
    /// The oldest retained segment and the last commit of each of its
    /// families. Later checkpoints only compare it until all are flushed.
    oldest: Option<Summary>,
}

impl Retained {
    pub(super) fn read(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Self> {
        let pages = match &root.wal {
            Some(reference) => Page::read(fs, root, reference)?.depth,
            None => 0,
        };
        Ok(Self {
            pages,
            oldest: None,
        })
    }

    pub(super) fn resize(&mut self, pages: u8) {
        self.pages = pages;
    }

    pub(super) fn admit_seal(&self) -> MidgeResult<()> {
        if self.pages >= SEAL_PAGES {
            return Err(MidgeError::Busy(
                "flush the oldest families before sealing another WAL segment".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn pressure(
        &self,
        catalog: &super::Catalog,
    ) -> MidgeResult<crate::wal::traits::HistoryPressure> {
        let flush = self.pages >= PRESSURE_PAGES;
        let blocker = match &self.oldest {
            Some(oldest) if flush => catalog.first_uncovered(&oldest.maxima)?,
            _ => None,
        };
        Ok(crate::wal::traits::HistoryPressure {
            flush,
            full: self.pages >= SEAL_PAGES,
            blocker,
        })
    }
}

/// Only a fully verified segment can retire. Stop at the first one with an
/// uncovered family, so that the cost does not follow the retained suffix.
pub(super) fn checkpoint(
    fs: &dyn ReadFs,
    root: &Root,
    catalog: &super::Catalog,
    retained: &mut Retained,
) -> MidgeResult<Option<Checkpoint>> {
    let mut previous = anchor(root);
    covered(pages(fs, root)?, |entry| {
        let summary = match retained
            .oldest
            .take()
            .filter(|known| known.link == entry.link)
        {
            Some(known) => known,
            None => scan_entry(fs, root, entry, previous, catalog)?,
        };
        previous = Some(entry.link);
        let covered = catalog.covers(&summary.maxima)?;
        if !covered {
            retained.oldest = Some(summary);
        }
        Ok(covered)
    })
}

fn scan_entry(
    fs: &dyn ReadFs,
    root: &Root,
    entry: &Sealed,
    previous: Option<Link>,
    catalog: &super::Catalog,
) -> MidgeResult<Summary> {
    let summary = scan_segment(fs, root, entry.prefix(), previous, |txn, _| {
        catalog.needs_replay(txn).map(drop)
    })?;
    if summary.link != entry.link {
        return Err(invalid("sealed WAL link"));
    }
    Ok(summary)
}

fn covered(
    mut suffix: Vec<Page>,
    mut is_covered: impl FnMut(&Sealed) -> MidgeResult<bool>,
) -> MidgeResult<Option<Checkpoint>> {
    let mut anchor = None;
    for page in &mut suffix {
        let mut count = 0;
        for entry in &page.entries {
            if !is_covered(entry)? {
                break;
            }
            count += 1;
            anchor = Some(entry.link);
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
    ) -> MidgeResult<u8> {
        let depth = u8::try_from(self.suffix.len()).map_err(|_| invalid("history depth"))?;
        self.rewrite(candidate, |id, bytes| {
            store_page(fs, id, bytes, budget.as_deref_mut())
        })?;
        fs.sync_dir(&FsPath::new("."), Durability::Durable)
            .map_err(FsError::into_midge)?;
        check_extent(fs, candidate)?;
        Ok(depth)
    }
}

/// Verify every sealed segment and the active prefix before replaying the
/// first row. Callers discard staged recovery if the second pass fails.
///
/// # Errors
/// Fails closed on broken references, gaps, incorrect links or corruption.
pub fn replay(
    fs: &dyn ReadFs,
    database: Identity,
    visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Root> {
    replay_with_frontier(fs, database, visit).map(|(root, _)| root)
}

// The verified link includes the retired anchor and transactions that are
// no longer replayed because their family was flushed or dropped.
pub(super) fn replay_with_frontier(
    fs: &dyn ReadFs,
    database: Identity,
    mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<(Root, u64)> {
    let root = read(fs, database)?;
    if !Namespace::read_local(fs)?.is_some_and(|n| n.matches_local(database, false)) {
        return Err(invalid("wrong journal namespace"));
    }
    let catalog = super::Catalog::read(fs, &root)?;
    let chain = pages(fs, &root)?;
    walk(fs, &root, &chain, |txn, _| {
        catalog.needs_replay(txn).map(|_| ())
    })?;
    let verified = walk(fs, &root, &chain, |txn, record| {
        if catalog.needs_replay(txn)? {
            visit(txn, record)?;
        }
        Ok(())
    })?;
    Ok((root, verified.link.last_sequence))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_hold_hundreds_of_segments_when_every_page_field_is_at_its_maximum() {
        // Arrange
        let reference = Reference::from_bytes(Kind::WalHistory, [255; 16], b"page", None);
        let entry = || Sealed {
            end: u64::MAX,
            link: Link {
                segment: u64::MAX,
                last_sequence: u64::MAX,
                digest: [255; 32],
            },
            version: None,
        };
        let page = |count: usize| Page {
            database: [255; 16],
            id: [255; 16],
            depth: MAX_PAGES,
            previous: Some(reference.clone()),
            entries: std::iter::repeat_with(entry).take(count).collect(),
        };

        // Act
        let fits = wire::encode(MAGIC, &page(200));

        // Assert
        assert!(fits.is_ok());
    }
}
