//! Failed FORMAT 10 publications must never use up the fixed upload slots.

use super::*;
use crate::runtime::hybrid_persistence::format10_admission::{
    AdmissionPhase, AdmissionRecord, Format10AdmissionStore, FORMAT10_ADMISSION_SLOT_COUNT,
};
use cntryl_midge_durability::lease::LeaderRecord;
use cntryl_midge_storage::cloud::{BlockingCloud, CloudError};
use cntryl_midge_storage::StoragePrecondition;

/// Loses one upload per publication: the last file never reaches the store,
/// and the writer gets no positive reply for it.
struct LostUploads {
    inner: MockCloudBackend,
    lose: AtomicBool,
    lost: Mutex<Vec<(String, Vec<u8>)>>,
    /// Writes under this prefix fail for good.
    refused: Mutex<Option<String>>,
}

impl CloudReadCapability for LostUploads {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get, submit_get_with_metadata, submit_get_range, submit_get_range_with_identity);
}
impl CloudWriteCapability for LostUploads {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: CloudCallback,
    ) {
        if self.lose.load(Ordering::Acquire)
            && key.starts_with("metadata/generations/")
            && key.ends_with(files::CLOUD_CUT_PROOF)
        {
            self.lost.lock().unwrap().push((key.into(), data));
            let _ = callback.send(CloudEvent::Put {
                key: key.into(),
                result: Err(CloudError::Timeout("no reply from the store".into())),
            });
            return;
        }
        let refused = self.refused.lock().unwrap().clone();
        if refused.is_some_and(|prefix| key.starts_with(&prefix)) {
            let _ = callback.send(CloudEvent::Put {
                key: key.into(),
                result: Err(CloudError::Protocol("write refused".into())),
            });
            return;
        }
        self.inner.submit_put(key, data, headers, callback);
    }
}
impl cntryl_midge_storage::cloud::CloudDeleteCapability for LostUploads {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}
impl cntryl_midge_storage::cloud::CloudListCapability for LostUploads {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}
impl cntryl_midge_storage::cloud::CloudHeadCapability for LostUploads {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}
impl CloudBackend for LostUploads {}

type Switch = (
    String,
    u64,
    Option<CloudMetadataGeneration>,
    CloudMetadataGeneration,
);

/// Loses pointer switches: the caller learns nothing, and the test decides
/// whether a lost one still lands later.
struct LostSwitches {
    inner: Arc<dyn LeaderStore>,
    lose: AtomicBool,
    lost: Mutex<Vec<Switch>>,
}

impl LostSwitches {
    fn land(&self, (holder, epoch, previous, generation): Switch) -> Result<(), LeaseError> {
        self.inner.publish_committed_metadata(
            &holder,
            epoch,
            previous.as_ref(),
            generation,
            Duration::from_secs(5),
        )
    }
}

impl LeaderStore for LostSwitches {
    fn acquire_leadership(&self, holder: &str) -> Result<LeaderRecord, LeaseError> {
        self.inner.acquire_leadership(holder)
    }
    fn read_current(&self) -> Result<Option<LeaderRecord>, LeaseError> {
        self.inner.read_current()
    }
    fn read_committed_metadata(&self, timeout: Duration) -> Result<CloudMetadataHead, LeaseError> {
        self.inner.read_committed_metadata(timeout)
    }
    fn publish_committed_metadata(
        &self,
        holder: &str,
        epoch: u64,
        previous: Option<&CloudMetadataGeneration>,
        generation: CloudMetadataGeneration,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        if self.lose.load(Ordering::Acquire) {
            self.lost
                .lock()
                .unwrap()
                .push((holder.into(), epoch, previous.cloned(), generation));
            return Err(LeaseError::Indeterminate("no reply from the store".into()));
        }
        self.inner
            .publish_committed_metadata(holder, epoch, previous, generation, timeout)
    }
}

struct Outage {
    fixture: Fixture,
    uploads: Arc<LostUploads>,
    switches: Arc<LostSwitches>,
}

impl Outage {
    /// A FORMAT 10 database with one selected publication.
    fn new() -> MidgeResult<Self> {
        let uploads = Arc::new(LostUploads {
            inner: MockCloudBackend::new(),
            lose: AtomicBool::new(false),
            lost: Mutex::new(Vec::new()),
            refused: Mutex::new(None),
        });
        let mut fixture = Fixture::new(CloudStorage::new(uploads.clone(), String::new()));
        let switches = Arc::new(LostSwitches {
            inner: Arc::clone(&fixture.store),
            lose: AtomicBool::new(false),
            lost: Mutex::new(Vec::new()),
        });
        fixture.store = switches.clone();
        let manifest = cntryl_midge_durability::metadata::codec::encode(
            cntryl_midge_durability::metadata::codec::MANIFEST,
            &Manifest::default(),
        )?;
        cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority::initialize(
            Arc::clone(&fixture.fs),
            "outage-generation",
            &manifest,
            b"[]",
        )?;
        cntryl_midge_core::io::staging::stage_bytes_typed(
            &fixture.fs,
            &FsPath::new("FORMAT.tmp"),
            &FsPath::new(files::FORMAT),
            b"midge-format-version=10\n",
            || Ok(()),
        )?;
        fixture.mirror(&fixture.cut())?;
        Ok(Self {
            fixture,
            uploads,
            switches,
        })
    }

    fn slots(&self) -> Vec<AdmissionRecord> {
        let deadline = OperationDeadline::unbounded();
        Format10AdmissionStore::new(&self.fixture.cloud, &deadline)
            .list_slots()
            .unwrap()
            .into_iter()
            .flatten()
            .collect()
    }

    /// More failed publications than there are slots.
    fn fail_publications(&self, lose: &AtomicBool) {
        lose.store(true, Ordering::Release);
        for _ in 0..=FORMAT10_ADMISSION_SLOT_COUNT {
            assert!(self.fixture.mirror(&self.fixture.cut()).is_err());
        }
        lose.store(false, Ordering::Release);
    }

    /// Startup and compaction publish without a captured cut.
    fn publish_without_cut(&self, next_seq: u64) -> MidgeResult<()> {
        ManifestStore::new_with_format(
            Arc::clone(&self.fixture.fs),
            cntryl_midge_durability::metadata::accounting::Owner::new(),
            cntryl_midge_durability::metadata::accounting::Medium::MemoryOnly,
            10,
        )
        .append(&ManifestEdit::BumpNextSstSeq { cf_id: 0, next_seq })?;
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        super::super::super::mirror_control_metadata_within(
            CloudMetadataMirrorContext {
                cloud: &self.fixture.cloud,
                fs: self.fixture.fs.as_ref(),
                publication_lock: &self.fixture.lock,
                lock_wait_budget: Duration::from_secs(5),
                deadline: &deadline,
                authority: super::super::super::CloudMetadataMirrorAuthority {
                    store: self.fixture.store.as_ref(),
                    holder_id: "writer",
                    writer_epoch: 1,
                },
            },
            |_| Ok(()),
        )
    }

    /// The selected files are all present and match their pointer.
    fn assert_selected(&self, cut: &CapturedMetadataCut) {
        self.fixture.lock.lock().cached = None;
        let (generation, bodies) = self.fixture.selected_bodies();
        let proof = generation
            .objects
            .iter()
            .find(|object| object.file_name == files::CLOUD_CUT_PROOF)
            .expect("selected publication has a cut proof");
        let bytes = self
            .object(&proof.object_key)
            .expect("selected cut proof is present");
        let proof = crate::runtime::MetadataCutProof::decode_cloud_body(&bytes, &bodies).unwrap();
        assert!(proof.covers(&cut.proof));
    }

    fn object(&self, key: &str) -> Option<Vec<u8>> {
        BlockingCloud::new(&self.fixture.cloud, &OperationDeadline::unbounded())
            .get_optional(key)
            .unwrap()
    }
}

#[test]
fn should_publish_again_when_failed_uploads_outnumber_the_slots() -> MidgeResult<()> {
    // Arrange
    let outage = Outage::new()?;
    outage.fail_publications(&outage.uploads.lose);
    let cut = outage.fixture.cut();

    // Act
    let published = outage.fixture.mirror(&cut);

    // Assert
    assert!(published.is_ok(), "{published:?}; {:?}", outage.slots());
    outage.assert_selected(&cut);
    Ok(())
}

#[test]
fn should_publish_when_a_new_writer_inherits_failed_uploads() -> MidgeResult<()> {
    // Arrange: the earlier writer left every free slot with a failed upload.
    let mut outage = Outage::new()?;
    outage.uploads.lose.store(true, Ordering::Release);
    let deadline = OperationDeadline::unbounded();
    let slots = Format10AdmissionStore::new(&outage.fixture.cloud, &deadline);
    while slots.list_slots()?.iter().any(Option::is_none) {
        let publication_id = uuid::Uuid::new_v4();
        let mut objects = outage.fixture.selected_bodies().0.objects;
        for object in &mut objects {
            object.object_key =
                format!("metadata/generations/{publication_id}/{}", object.file_name);
        }
        slots.reserve(publication_id, 1, &objects)?;
    }
    outage.uploads.lose.store(false, Ordering::Release);
    let epoch = outage
        .fixture
        .store
        .acquire_leadership("successor")
        .unwrap()
        .epoch;
    outage.fixture.lock = MetadataPublicationLock::default();
    let cut = outage.fixture.cut_for_epoch(epoch);

    // Act
    let published = outage
        .fixture
        .mirror_as(&cut, "successor", epoch, Duration::from_secs(5));

    // Assert
    assert!(published.is_ok(), "{published:?}; {:?}", outage.slots());
    outage.assert_selected(&cut);
    Ok(())
}

#[test]
fn should_refuse_a_late_upload_when_its_slot_was_released() -> MidgeResult<()> {
    // Arrange
    let outage = Outage::new()?;
    outage.uploads.lose.store(true, Ordering::Release);
    assert!(outage.fixture.mirror(&outage.fixture.cut()).is_err());
    outage.uploads.lose.store(false, Ordering::Release);
    let failed = outage
        .slots()
        .into_iter()
        .find(|record| record.phase == AdmissionPhase::Pending)
        .expect("the failed upload keeps its slot");
    let (key, body) = outage.uploads.lost.lock().unwrap().remove(0);
    outage.fixture.mirror(&outage.fixture.cut())?;
    let released = outage
        .slots()
        .iter()
        .all(|record| record.publication_id != failed.publication_id);

    // Act: the lost request reaches the store after all.
    let late = BlockingCloud::new(&outage.fixture.cloud, &OperationDeadline::unbounded())
        .put_with_precondition(&key, body.clone(), &StoragePrecondition::IfAbsent);

    // Assert
    assert!(released, "{:?}", outage.slots());
    assert!(late.is_err(), "a late upload took effect");
    let kept: usize = failed
        .objects
        .iter()
        .filter_map(|object| outage.object(&object.object_key))
        .map(|bytes| bytes.len())
        .sum();
    assert!(
        kept < 32 * failed.objects.len(),
        "released files still hold {kept} bytes"
    );
    Ok(())
}

#[test]
fn should_publish_again_when_unknown_pointer_switches_outnumber_the_slots() -> MidgeResult<()> {
    // Arrange
    let outage = Outage::new()?;
    outage.fail_publications(&outage.switches.lose);
    let cut = outage.fixture.cut();

    // Act
    let published = outage.fixture.mirror(&cut);

    // Assert
    assert!(published.is_ok(), "{published:?}; {:?}", outage.slots());
    outage.assert_selected(&cut);
    Ok(())
}

#[test]
fn should_keep_selected_files_when_a_lost_pointer_switch_lands_late() -> MidgeResult<()> {
    // Arrange: the switch got no reply, and has not taken effect yet.
    let outage = Outage::new()?;
    let first = outage.fixture.cut();
    outage.switches.lose.store(true, Ordering::Release);
    assert!(outage.fixture.mirror(&first).is_err());
    let lost = outage.switches.lost.lock().unwrap().remove(0);

    // Act: the next publication also gets no reply. Then the first switch
    // takes effect, and replies work again.
    let unanswered = outage.fixture.mirror(&outage.fixture.cut());
    outage.switches.land(lost.clone()).unwrap();
    outage.assert_selected(&first);
    outage.switches.lose.store(false, Ordering::Release);
    let newest = outage.fixture.cut();
    outage.fixture.mirror(&newest)?;
    let repeated = outage.switches.land(lost);

    // Assert
    assert!(unanswered.is_err());
    assert!(repeated.is_err(), "an old switch rolled the pointer back");
    outage.assert_selected(&newest);
    Ok(())
}

#[test]
fn should_mirror_control_metadata_again_when_unknown_switches_outnumber_the_slots(
) -> MidgeResult<()> {
    // Arrange
    let outage = Outage::new()?;
    outage.switches.lose.store(true, Ordering::Release);
    for next_seq in 11..=14 {
        assert!(outage.publish_without_cut(next_seq).is_err());
    }
    outage.switches.lose.store(false, Ordering::Release);

    // Act
    let published = outage.publish_without_cut(15);

    // Assert
    assert!(published.is_ok(), "{published:?}; {:?}", outage.slots());
    outage.fixture.selected_bodies();
    Ok(())
}

#[test]
fn should_release_a_slot_that_was_marked_uploaded_after_its_files_were_blocked() -> MidgeResult<()>
{
    // Arrange: a new writer blocked the files of an earlier one, which then
    // still managed to mark its slot as uploaded.
    let mut outage = Outage::new()?;
    outage.uploads.lose.store(true, Ordering::Release);
    assert!(outage.fixture.mirror(&outage.fixture.cut()).is_err());
    outage.uploads.lose.store(false, Ordering::Release);
    let deadline = OperationDeadline::unbounded();
    let slots = Format10AdmissionStore::new(&outage.fixture.cloud, &deadline);
    let stale = outage
        .slots()
        .into_iter()
        .find(|record| record.phase == AdmissionPhase::Pending)
        .expect("the failed upload keeps its slot");
    let io = BlockingCloud::new(&outage.fixture.cloud, &deadline);
    for object in &stale.objects {
        io.put_with_headers(&object.object_key, Vec::new(), Vec::new())?;
    }
    slots.mark_uploaded(stale.publication_id, &stale.objects)?;
    let epoch = outage
        .fixture
        .store
        .acquire_leadership("successor")
        .unwrap()
        .epoch;
    outage.fixture.lock = MetadataPublicationLock::default();
    let cut = outage.fixture.cut_for_epoch(epoch);

    // Act
    outage
        .fixture
        .mirror_as(&cut, "successor", epoch, Duration::from_secs(5))?;

    // Assert
    outage.assert_selected(&cut);
    assert!(outage
        .slots()
        .iter()
        .all(|record| record.publication_id != stale.publication_id));
    Ok(())
}

#[test]
fn should_keep_files_when_an_unanswered_switch_could_still_select_them() -> MidgeResult<()> {
    // Arrange
    let outage = Outage::new()?;
    let covered = outage.fixture.cut();
    outage.fixture.mirror(&covered)?;
    outage.switches.lose.store(true, Ordering::Release);
    assert!(outage.publish_without_cut(11).is_err());
    outage.switches.lose.store(false, Ordering::Release);
    let lost = outage.switches.lost.lock().unwrap().remove(0);
    let staged = lost.3.clone();

    // Act: nothing new to publish, so this turn only cleans up. The lost
    // switch takes effect afterwards.
    outage.fixture.lock.lock().retention.interval = Duration::ZERO;
    outage.fixture.mirror(&covered)?;
    outage.switches.land(lost).unwrap();

    // Assert
    let (selected, _) = outage.fixture.selected_bodies();
    assert_eq!(selected, staged);
    Ok(())
}

#[test]
fn should_keep_every_unanswered_stage_when_several_switches_get_no_reply() -> MidgeResult<()> {
    // Arrange: the first of three unanswered switches is still on its way.
    let outage = Outage::new()?;
    outage.switches.lose.store(true, Ordering::Release);
    assert!(outage.fixture.mirror(&outage.fixture.cut()).is_err());
    let lost = outage.switches.lost.lock().unwrap()[0].clone();
    let staged = lost.3.clone();
    assert!(outage.fixture.mirror(&outage.fixture.cut()).is_err());
    assert!(outage.fixture.mirror(&outage.fixture.cut()).is_err());

    // Act
    outage.switches.land(lost).unwrap();

    // Assert
    outage.fixture.lock.lock().cached = None;
    let (selected, _) = outage.fixture.selected_bodies();
    assert_eq!(selected, staged);
    Ok(())
}

#[test]
fn should_publish_through_a_free_slot_when_an_old_one_cannot_be_released() -> MidgeResult<()> {
    // Arrange: a failed upload holds one slot, and its keys cannot be written.
    let outage = Outage::new()?;
    outage.uploads.lose.store(true, Ordering::Release);
    assert!(outage.fixture.mirror(&outage.fixture.cut()).is_err());
    outage.uploads.lose.store(false, Ordering::Release);
    let stuck = |record: &AdmissionRecord| record.phase == AdmissionPhase::Pending;
    let failed = outage.slots().into_iter().find(stuck).expect("failed slot");
    *outage.uploads.refused.lock().unwrap() =
        Some(format!("metadata/generations/{}/", failed.publication_id));
    let cut = outage.fixture.cut();

    // Act: publish while the old slot is stuck, and again once it is not.
    let published = outage.fixture.mirror(&cut);
    let kept = outage.slots().iter().any(stuck);
    *outage.uploads.refused.lock().unwrap() = None;
    let later = outage.fixture.mirror(&outage.fixture.cut());

    // Assert
    assert!(published.is_ok(), "{published:?}");
    assert!(
        kept,
        "a slot was released although its uploads could still land"
    );
    assert!(later.is_ok(), "{later:?}");
    assert!(!outage.slots().iter().any(stuck));
    Ok(())
}
