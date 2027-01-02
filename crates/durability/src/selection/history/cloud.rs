//! A sealed segment is immutable. The head of its history page chain is
//! the only membership proof. A completed upload by itself is invisible.
use super::{
    invalid, load_pages, wal, Kind, Link, MidgeResult, Page, Prefix, Reference, Root, Sealed,
    Summary, Transaction, TxnBatchRecord, MAGIC, MAX_CONTROL_BYTES, MAX_ROOT_BYTES,
};
use crate::selection::{objects, Catalog};
use crate::wal::frame::WAL_MAX_RECORD_LEN;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::telemetry::recovery_progress::WorkProgress;
use cntryl_midge_storage::cloud::{BlockingCloud, ObjectMetadata};
use std::io::{self, BufReader, Read};
use std::sync::Arc;

const WINDOW: usize = 64 * 1024;

/// A startup WAL read window covered by the caller's decoding reservation.
#[derive(Clone)]
pub struct WalReadWindow {
    bytes: usize,
    reservation: Arc<ResourceReservation>,
}

impl WalReadWindow {
    /// Largest contiguous range used during startup WAL replay.
    pub const MAX_BYTES: usize = 4 * 1024 * 1024;

    /// # Errors
    /// Rejects a window without enough reserved space for the reader and transport.
    pub fn new(bytes: usize, reservation: ResourceReservation) -> MidgeResult<Self> {
        if !(1..=Self::MAX_BYTES).contains(&bytes) || reservation.bytes() / 4 < bytes {
            return Err(cntryl_midge_core::MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "cloud WAL read window exceeds its reservation".into(),
            ));
        }
        Ok(Self {
            bytes,
            reservation: Arc::new(reservation),
        })
    }
}

#[derive(Clone, Copy)]
struct ScanLimits<'a> {
    max_frame_bytes: usize,
    window: Option<&'a WalReadWindow>,
}

impl ScanLimits<'_> {
    const DEFAULT: Self = Self {
        max_frame_bytes: WAL_MAX_RECORD_LEN,
        window: None,
    };
}

pub(in crate::selection) fn key(prefix: Prefix) -> String {
    format!(
        "{}{:020}-{}",
        cntryl_midge_core::CloudObjectLayout::WAL_PREFIX,
        prefix.segment,
        hex::encode(prefix.digest)
    )
}

struct RemoteSegment<'a, 'b> {
    cloud: &'a BlockingCloud<'b>,
    key: String,
    identity: ObjectMetadata,
    offset: u64,
    window: usize,
    progress: WorkProgress,
    /// What a failed request reported. The reader's own error hides the class
    /// that tells lost data from a transport failure.
    failed: Option<cntryl_midge_core::MidgeError>,
}

impl RemoteSegment<'_, '_> {
    fn fetch(&self, end: u64) -> MidgeResult<Vec<u8>> {
        let range = self.offset..end;
        let bytes = self
            .cloud
            .get_identity_slice(&self.key, range, self.identity.clone())?
            .ok_or_else(|| invalid("selected segment disappeared"))?;
        if bytes.len() as u64 != end - self.offset {
            return Err(invalid("invalid segment slice length"));
        }
        Ok(bytes)
    }
}

impl Read for RemoteSegment<'_, '_> {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        let count = dst.len().min(self.window) as u64;
        let end = self.offset.saturating_add(count).min(self.identity.size);
        if end == self.offset {
            return Ok(0);
        }
        let bytes = self.fetch(end).map_err(|error| {
            let message = io::Error::other(error.to_string());
            self.failed = Some(error);
            message
        })?;
        dst[..bytes.len()].copy_from_slice(&bytes);
        self.offset = end;
        self.progress.completed(bytes.len() as u64, 0);
        Ok(bytes.len())
    }
}

fn read_page(io: &BlockingCloud<'_>, root: &Root, reference: &Reference) -> MidgeResult<Page> {
    read_source_page(io, root, reference, objects::CopySource::Selected)
}

fn read_source_page(
    io: &BlockingCloud<'_>,
    root: &Root,
    reference: &Reference,
    binding: objects::CopySource,
) -> MidgeResult<Page> {
    reference.validate(Kind::WalHistory, true)?;
    if reference.length > MAX_ROOT_BYTES as u64 {
        return Err(invalid("remote WAL history extent"));
    }
    let page: Page = binding.load(io, reference, MAGIC)?;
    page.validate(root, reference)?;
    Ok(page)
}

pub(in crate::selection) fn identity(
    io: &BlockingCloud<'_>,
    prefix: Prefix,
) -> MidgeResult<ObjectMetadata> {
    let head = io
        .range_identity(&key(prefix))?
        .ok_or_else(|| invalid("missing sealed WAL"))?;
    if head.size != prefix.end || prefix.end == 0 {
        return Err(invalid("changed sealed WAL length"));
    }
    Ok(head)
}

fn scan(
    io: &BlockingCloud<'_>,
    root: &Root,
    prefix: Prefix,
    previous: Option<Link>,
    head: ObjectMetadata,
    limits: ScanLimits<'_>,
    visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Summary> {
    let read = limits
        .window
        .map(|window| io.clone().with_reservation(window.reservation.clone()));
    let window = limits
        .window
        .map_or(WINDOW, |window| window.bytes)
        .min(usize::try_from(head.size).unwrap_or(usize::MAX));
    let mut source = RemoteSegment {
        cloud: read.as_ref().unwrap_or(io),
        key: key(prefix),
        identity: head,
        offset: 0,
        window,
        progress: WorkProgress::new("remote_read"),
        failed: None,
    };
    let scanned = wal::scan_stream(
        &mut BufReader::with_capacity(window, &mut source),
        root,
        prefix,
        previous,
        limits.max_frame_bytes,
        visit,
    );
    // `Internal` is a provider failure without a class. As an I/O error it
    // stays temporary for the caller.
    let failed = source.failed.take();
    if let Some(error) =
        failed.filter(|error| !matches!(error, cntryl_midge_core::MidgeError::Internal(_)))
    {
        return Err(error);
    }
    let summary = scanned?;
    source.progress.finish();
    Ok(summary)
}

pub(in crate::selection) struct UploadProof {
    pub summary: Summary,
    pub version: String,
    // Replay verifies strict sequence ordering across the segment. The first
    // transaction in each family is the only one needed to check a lower bound.
    pub first: std::collections::BTreeMap<u32, Transaction>,
}

pub(in crate::selection) fn verify_upload(
    io: &BlockingCloud<'_>,
    root: &Root,
    prefix: Prefix,
    previous: Option<Link>,
    floor: u64,
) -> MidgeResult<UploadProof> {
    let head = identity(io, prefix)?;
    let version = objects::version(&head)?;
    prove(version, floor, |visit| {
        scan(io, root, prefix, previous, head, ScanLimits::DEFAULT, visit)
    })
}

/// Prove a segment from the bytes that the caller has just uploaded and the
/// provider has confirmed it holds, without downloading them again.
pub(in crate::selection) fn prove_uploaded(
    io: &BlockingCloud<'_>,
    root: &Root,
    prefix: Prefix,
    previous: Option<Link>,
    floor: u64,
    mut bytes: &[u8],
) -> MidgeResult<UploadProof> {
    let version = objects::version(&identity(io, prefix)?)?;
    prove(version, floor, |visit| {
        wal::scan_stream(
            &mut bytes,
            root,
            prefix,
            previous,
            ScanLimits::DEFAULT.max_frame_bytes,
            visit,
        )
    })
}

type Visit<'a> = &'a mut dyn FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>;

fn prove(
    version: String,
    floor: u64,
    scan: impl FnOnce(Visit<'_>) -> MidgeResult<Summary>,
) -> MidgeResult<UploadProof> {
    let mut first = std::collections::BTreeMap::new();
    let summary = scan(&mut |txn, _| {
        if txn.begin <= floor {
            return Err(invalid("WAL uses a sequence reserved by an earlier writer"));
        }
        first.entry(txn.family).or_insert(txn);
        Ok(())
    })?;
    Ok(UploadProof {
        summary,
        version,
        first,
    })
}

/// The pages that one edit uploaded, the whole chain that it selects, and
/// pages of the chain before it that may have dropped out.
pub(in crate::selection) struct Pages {
    pub previous: Vec<Reference>,
    pub stored: Vec<(Reference, ObjectMetadata)>,
    pub chain: Vec<Reference>,
}

/// The head page that this writer stored, with the chain it verified. It saves
/// reading them again while the candidate still names that exact page.
pub(in crate::selection) struct Head {
    page: Page,
    /// Newest first; the first entry names `page`.
    chain: Vec<Reference>,
}

/// Link a sealed segment into the candidate's chain. `head` is consumed, and
/// the returned one describes the new chain: keep it only once the candidate
/// is known to be selected.
pub(in crate::selection) fn extend(
    io: &BlockingCloud<'_>,
    head: Option<Head>,
    candidate: &mut Root,
    prefix: Prefix,
    link: Link,
    version: String,
) -> MidgeResult<(Pages, Head)> {
    if objects::version(&identity(io, prefix)?)? != version {
        return Err(invalid("staged WAL changed before publication"));
    }
    let id = candidate.publication;
    let known = head.filter(|head| head.chain.first() == candidate.wal.as_ref());
    let (known, older) = known.map(|head| (head.page, head.chain)).unzip();
    let mut page = match (known, &candidate.wal) {
        (Some(page), _) => page,
        (None, Some(old)) => read_page(io, candidate, old)?,
        (None, None) => Page {
            database: candidate.database,
            id,
            depth: 1,
            previous: None,
            entries: vec![],
        },
    };
    let depth = page.depth;
    page.id = id;
    let entry = Sealed {
        end: prefix.end,
        link,
        version: Some(version),
    };
    let bytes = page.append(entry, candidate.wal.clone())?;
    let previous = candidate.wal.clone().into_iter().collect();
    let (reference, head) = objects::store_with_identity(io, Kind::WalHistory, id, &bytes)?;
    candidate.wal = Some(reference.clone());
    candidate.validate()?;
    let chain = match older {
        // A new depth links the old head; otherwise the new page replaces it.
        Some(older) => {
            let replaced = usize::from(page.depth == depth);
            let chain: Vec<_> = std::iter::once(reference.clone())
                .chain(older.into_iter().skip(replaced))
                .collect();
            check_budget(candidate, &chain)?;
            chain
        }
        None => check_extent(io, candidate)?,
    };
    let pages = Pages {
        previous,
        stored: vec![(reference, head)],
        chain: chain.clone(),
    };
    Ok((pages, Head { page, chain }))
}

/// The size limit of [`load_pages`], for a chain that is already verified.
fn check_budget(root: &Root, chain: &[Reference]) -> MidgeResult<()> {
    let fixed = root.manifest.length + root.intents.length;
    let extent = chain.iter().fold(fixed, |sum, page| sum + page.length);
    if extent > MAX_CONTROL_BYTES {
        return Err(invalid("WAL history exceeds recovery budget"));
    }
    Ok(())
}

/// The newest sealed link, without reading any segment body.
pub(in crate::selection) fn tip(io: &BlockingCloud<'_>, root: &Root) -> MidgeResult<Option<Link>> {
    let pages = load_pages(root, |reference| read_page(io, root, reference))?;
    Ok(pages
        .last()
        .and_then(|page| page.entries.last())
        .map(|entry| entry.link)
        .or_else(|| super::anchor(root)))
}

/// Check the whole page chain and return it, newest first.
pub(in crate::selection) fn check_extent(
    io: &BlockingCloud<'_>,
    root: &Root,
) -> MidgeResult<Vec<Reference>> {
    let mut references = Vec::new();
    load_pages(root, |reference| {
        references.push(reference.clone());
        read_page(io, root, reference)
    })?;
    Ok(references)
}

pub(in crate::selection) fn copy_to(
    copy: &objects::CopyObjects<'_>,
    root: &mut Root,
) -> MidgeResult<Option<Link>> {
    let pages = load_pages(root, |reference| {
        read_source_page(&copy.source, root, reference, copy.binding)
    })?;
    let tip = pages
        .last()
        .and_then(|page| page.entries.last())
        .map(|entry| entry.link)
        .or_else(|| super::anchor(root));
    root.wal = None;
    for mut page in pages {
        for entry in &mut page.entries {
            let link = entry.link;
            let prefix = Prefix {
                segment: link.segment,
                digest: link.digest,
                end: entry.end,
            };
            let from = identity(&copy.source, prefix)?;
            if copy.binding.requires_original_versions()
                && entry.version.as_ref() != Some(&objects::version(&from)?)
            {
                return Err(invalid("backup WAL version changed"));
            }
            copy.body(&key(prefix), from, prefix.digest)?;
            entry.version = Some(objects::version(&identity(&copy.target, prefix)?)?);
        }
        page.previous = root.wal.take();
        let bytes = super::wire::encode(MAGIC, &page)?;
        root.wal = Some(objects::store(
            &copy.target,
            Kind::WalHistory,
            page.id,
            &bytes,
        )?);
    }
    Ok(tip)
}

fn entry_identity(io: &BlockingCloud<'_>, entry: &Sealed) -> MidgeResult<ObjectMetadata> {
    let head = identity(io, entry.prefix())?;
    if entry.version.as_ref() != Some(&objects::version(&head)?) {
        return Err(invalid("changed sealed WAL version"));
    }
    Ok(head)
}

pub(in crate::selection) fn retire(
    io: &BlockingCloud<'_>,
    candidate: &mut Root,
    catalog: &Catalog,
    staged: &mut Vec<Reference>,
    mut prepare: impl FnMut(Prefix, &ObjectMetadata) -> MidgeResult<()>,
) -> MidgeResult<Option<Pages>> {
    let (pages, chain) = load_chain(io, candidate)?;
    let mut previous = super::anchor(candidate);
    // An uncovered member keeps the entire suffix authoritative, even if
    // later members are individually covered. Do not download any of them.
    let checkpoint = super::covered(pages, |entry| {
        let head = entry_identity(io, entry)?;
        let summary = scan(
            io,
            candidate,
            entry.prefix(),
            previous,
            head.clone(),
            ScanLimits::DEFAULT,
            |txn, _| catalog.needs_replay(txn).map(drop),
        )?;
        if summary.link != entry.link {
            return Err(invalid("selected cloud WAL link"));
        }
        previous = Some(entry.link);
        let covered = catalog.covers(&summary.maxima)?;
        if covered {
            prepare(entry.prefix(), &head)?;
        }
        Ok(covered)
    })?;
    write_checkpoint(io, candidate, checkpoint, chain, staged)
}

fn load_chain(io: &BlockingCloud<'_>, root: &Root) -> MidgeResult<(Vec<Page>, Vec<Reference>)> {
    let mut chain = Vec::new();
    let pages = load_pages(root, |reference| {
        chain.push(reference.clone());
        read_page(io, root, reference)
    })?;
    Ok((pages, chain))
}

/// Adds each page to `staged` as soon as it exists, so the caller can delete
/// them all if the edit is refused.
fn write_checkpoint(
    io: &BlockingCloud<'_>,
    candidate: &mut Root,
    checkpoint: Option<super::Checkpoint>,
    previous: Vec<Reference>,
    staged: &mut Vec<Reference>,
) -> MidgeResult<Option<Pages>> {
    let Some(checkpoint) = checkpoint else {
        return Ok(None);
    };
    let mut stored = Vec::new();
    checkpoint.rewrite(candidate, |id, bytes| {
        let page = objects::store_with_identity(io, Kind::WalHistory, id, &bytes)?;
        stored.push(page.clone());
        staged.push(page.0.clone());
        Ok(page.0)
    })?;
    let chain = check_extent(io, candidate)?;
    Ok(Some(Pages {
        previous,
        stored,
        chain,
    }))
}

/// Body verification belongs to the flush worker. Settlement can retire only
/// the matching prefix of the current history, even if a seal added a suffix.
pub(in crate::selection) struct CheckedWal {
    segments: Vec<(Prefix, Summary, ObjectMetadata)>,
    _charge: ResourceReservation,
}

impl CheckedWal {
    /// Read the segments that can hold a row at or below `through`, or below
    /// any live family's frontier. Later ones stay unread, so `retire` keeps them.
    /// `local` can supply a checked copy of a segment, which saves its download.
    /// The remote object must still be the selected version.
    pub(in crate::selection) fn read<R: Read>(
        io: &BlockingCloud<'_>,
        root: &Root,
        catalog: &Catalog,
        through: u64,
        budget: &ResourceBudget,
        local: impl Fn(Prefix) -> Option<R>,
        mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<Self> {
        let pages = load_pages(root, |reference| read_page(io, root, reference))?;
        let window = (budget.limit() / 32).clamp(WINDOW, 1024 * 1024);
        let read_window = budget
            .reserve(4 * window, "cloud flush WAL read window")
            .ok()
            .map(|charge| WalReadWindow::new(window, charge))
            .transpose()?;
        let limits = ScanLimits {
            window: read_window.as_ref(),
            ..ScanLimits::DEFAULT
        };
        let mut previous = super::anchor(root);
        let mut charge = budget.reserve(0, "checked cloud flush WAL")?;
        let mut segments = Vec::new();
        // Another family may be flushed further than this cut, and its
        // coverage can then retire segments above `through`.
        let cut = catalog.families().try_fold(through, |cut, (family, _)| {
            catalog
                .family_frontier(family)
                .map(|frontier| cut.max(frontier))
        })?;
        for entry in pages.iter().flat_map(|page| &page.entries) {
            // Sequences rise across segments and no transaction spans two, so
            // a segment after one that reaches the cut starts above it.
            if previous.is_some_and(|link| link.last_sequence >= cut) {
                break;
            }
            let head = entry_identity(io, entry)?;
            let prefix = entry.prefix();
            let uncovered = |txn, row| {
                if catalog.needs_replay(txn)? {
                    visit(txn, row)?;
                }
                Ok(())
            };
            let summary = if let Some(copy) = local(prefix) {
                let mut source = BufReader::with_capacity(WINDOW, copy);
                let frame = limits.max_frame_bytes;
                wal::scan_stream(&mut source, root, prefix, previous, frame, uncovered)?
            } else {
                scan(io, root, prefix, previous, head.clone(), limits, uncovered)?
            };
            if summary.link != entry.link {
                return Err(invalid("selected cloud WAL link"));
            }
            // Include spare vector and map capacity and owned identity strings.
            let bytes = 2 * size_of::<(Prefix, Summary, ObjectMetadata)>()
                + summary.maxima.len().saturating_mul(64)
                + head.etag.capacity()
                + head
                    .generation
                    .as_ref()
                    .map_or(0, |generation| generation.id().len());
            charge.resize(
                charge.bytes().saturating_add(bytes),
                "checked cloud flush WAL",
            )?;
            segments.push((prefix, summary, head));
            previous = Some(entry.link);
        }
        Ok(Self {
            segments,
            _charge: charge,
        })
    }

    pub(in crate::selection) fn retire(
        &self,
        io: &BlockingCloud<'_>,
        candidate: &mut Root,
        catalog: &Catalog,
        staged: &mut Vec<Reference>,
        mut prepare: impl FnMut(Prefix, &ObjectMetadata) -> MidgeResult<()>,
    ) -> MidgeResult<Option<Pages>> {
        let (pages, chain) = load_chain(io, candidate)?;
        let checkpoint = super::covered(pages, |entry| {
            let prefix = entry.prefix();
            let Ok(slot) = self
                .segments
                .binary_search_by_key(&prefix.segment, |(prefix, _, _)| prefix.segment)
            else {
                return Ok(false);
            };
            let (checked, summary, head) = &self.segments[slot];
            if *checked != prefix
                || summary.link != entry.link
                || entry.version.as_ref() != Some(&objects::version(head)?)
                || !catalog.covers(&summary.maxima)?
            {
                return Ok(false);
            }
            prepare(prefix, head)?;
            Ok(true)
        })?;
        write_checkpoint(io, candidate, checkpoint, chain, staged)
    }
}

pub(in crate::selection) fn walk(
    io: &BlockingCloud<'_>,
    root: &Root,
    catalog: &Catalog,
    mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
) -> MidgeResult<Option<Link>> {
    verify_with(io, root, catalog, |txn, row, age| {
        if age.is_some() {
            visit(txn, row)?;
        }
        Ok(())
    })
}

/// Each uncovered row carries the number of sealed members from its own
/// segment through the selected tip. Covered rows are still verified.
pub(in crate::selection) fn verify_with(
    io: &BlockingCloud<'_>,
    root: &Root,
    catalog: &Catalog,
    visit: impl FnMut(Transaction, TxnBatchRecord, Option<u64>) -> MidgeResult<()>,
) -> MidgeResult<Option<Link>> {
    verify_bounded(io, root, catalog, WAL_MAX_RECORD_LEN, None, visit)
}

pub(in crate::selection) fn verify_bounded(
    io: &BlockingCloud<'_>,
    root: &Root,
    catalog: &Catalog,
    max_frame_bytes: usize,
    window: Option<&WalReadWindow>,
    visit: impl FnMut(Transaction, TxnBatchRecord, Option<u64>) -> MidgeResult<()>,
) -> MidgeResult<Option<Link>> {
    let pages = load_pages(root, |reference| read_page(io, root, reference))?;
    verify_pages(
        io,
        root,
        catalog,
        &pages,
        ScanLimits {
            max_frame_bytes,
            window,
        },
        visit,
    )
}

fn verify_pages(
    io: &BlockingCloud<'_>,
    root: &Root,
    catalog: &Catalog,
    pages: &[Page],
    limits: ScanLimits<'_>,
    mut visit: impl FnMut(Transaction, TxnBatchRecord, Option<u64>) -> MidgeResult<()>,
) -> MidgeResult<Option<Link>> {
    let mut previous = super::anchor(root);
    let mut remaining: u64 = pages.iter().map(|page| page.entries.len() as u64).sum();
    for entry in pages.iter().flat_map(|page| &page.entries) {
        let head = entry_identity(io, entry)?;
        let actual = scan(
            io,
            root,
            entry.prefix(),
            previous,
            head,
            limits,
            |txn, row| visit(txn, row, catalog.needs_replay(txn)?.then_some(remaining)),
        )?;
        if actual.link != entry.link {
            return Err(invalid("selected cloud WAL link"));
        }
        previous = Some(entry.link);
        remaining -= 1;
    }
    Ok(previous)
}
