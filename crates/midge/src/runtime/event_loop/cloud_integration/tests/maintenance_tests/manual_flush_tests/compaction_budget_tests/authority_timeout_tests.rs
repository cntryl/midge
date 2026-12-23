//! A real metadata CAS can commit before its successful response arrives late.
//!
//! This uses genuine seeded SST rows and the conditional mock provider. It
//! proves accepted publication ownership and same-path metadata/intent
//! recovery, not public transaction acknowledgements or native cancellation.

use super::*;
use std::collections::BTreeSet;

struct RetainedEvidence {
    local_files: BTreeSet<String>,
    has_intent: bool,
    durable_intents: MidgeResult<Vec<cntryl_midge_durability::metadata::intent::IntentLogEntry>>,
    waits_in_manifest_phase: bool,
    rows: MidgeResult<Vec<(Bytes, KeyState)>>,
    cas: Vec<CasEvidence>,
}

struct RecoveryInputs {
    db_path: PathBuf,
    cloud: Arc<CloudStorage>,
    authority: Arc<dyn cntryl_midge_durability::lease::LeaderStore>,
    remote: Arc<dyn cntryl_midge_storage::StorageBackend>,
    inputs: Vec<(String, Vec<u8>)>,
    outputs: Vec<String>,
}

impl RecoveryInputs {
    fn capture(fixture: &BudgetFixture) -> Self {
        Self {
            db_path: fixture.el.state.db_path.clone(),
            cloud: Arc::clone(&fixture.cloud),
            authority: fixture.lease.get_leader_store().expect("actual authority"),
            remote: fixture
                .el
                .actors
                .cloud_coordinator
                .hybrid_storage
                .as_ref()
                .expect("actual remote SST store")
                .remote_sst_backend(),
            inputs: fixture.inputs.clone(),
            outputs: fixture.outputs.clone(),
        }
    }

    fn recover_same_path(&self) -> MidgeResult<()> {
        crate::runtime::cloud_startup::CloudStartupRecovery::hydrate_cloud_metadata(
            &self.cloud,
            self.authority.as_ref(),
            &cntryl_midge_core::io::real::test_root(&self.db_path),
            &self.db_path,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        )?;
        let root = cntryl_midge_core::io::real::test_root(&self.db_path);
        let history = crate::runtime::wal_history::WalHistory::open(
            cntryl_midge_core::io::subdirectory(
                Arc::clone(&root),
                cntryl_midge_durability::wal::WAL_DIR,
            ),
            1,
            0,
        )?;
        let mut recovered = RuntimeState::recover(
            &self.db_path,
            false,
            root,
            cntryl_midge_durability::RecoveryPolicy::Strict,
            crate::runtime::state::RecoveryWal::Deferred(history),
            None,
            None,
        )?;
        let recovered_names = manifest_names(&recovered.manifest);
        let before_replay = recovered.intent_log.clone();
        let remote_fs: Arc<dyn cntryl_midge_core::io::Fs> =
            Arc::new(cntryl_midge_storage::remote_sst::RemoteSstFs::new(
                Arc::new(
                    cntryl_midge_core::io::RealFs::new(&self.db_path)
                        .map_err(FsError::into_midge)?,
                ),
                Arc::clone(&self.remote),
                PROVIDER_CAP,
            ));
        recovered.recovery_sst_fs = Some(Arc::clone(&remote_fs));
        recovered.replay_intent_log()?;
        let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(remote_fs, 4096);
        let mut rows = Vec::new();
        for name in &self.outputs {
            rows.extend(
                factory
                    .open(&Path::new("sst").join(name))?
                    .scan_range_raw_state(None, None)?,
            );
        }

        assert_eq!(recovered_names, self.outputs.iter().cloned().collect());
        assert_matching_intent(&before_replay, &self.inputs, &self.outputs);
        assert!(recovered.intent_log.is_empty());
        assert!(
            cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy_typed(
                &recovered.fs,
                cntryl_midge_durability::RecoveryPolicy::Strict,
            )?
            .is_empty()
        );
        assert_one_exact_fixture_row(Ok(rows));
        for (name, bytes) in &self.inputs {
            assert_eq!(
                std::fs::read(self.db_path.join("cloud_store/sst").join(name))?,
                *bytes,
                "same-path local intent repair does not remove remote inputs"
            );
        }
        Ok(())
    }
}

fn manifest_names(manifest: &cntryl_midge_durability::metadata::Manifest) -> BTreeSet<String> {
    manifest
        .files
        .iter()
        .map(|file| file.name.clone())
        .collect()
}

fn begin_held_manifest_phase(
    fixture: &mut BudgetFixture,
    started: Instant,
) -> MidgeResult<PhaseEvidence> {
    let completion = fixture
        .el
        .publication
        .compaction_publish_result_rx
        .recv_timeout(FIXTURE_WAIT)
        .unwrap_or_else(|error| panic!(
            "genuine OutputDurable completion: {error:?}; {}; publisher={}, mirror={}, cuts={}; writes={:?}",
            describe_settle_state(&fixture.el),
            fixture.el.actors.compaction_publish_actor.is_inflight(),
            fixture.el.actors.cloud_coordinator.metadata_mirror.is_running(),
            fixture.el.publication.metadata_publication_lock.pending_captures(),
            fixture.backend.inner.get_uploads(),
        ));
    let evidence = PhaseEvidence {
        phase: completion.phase,
        completed_at: Instant::now(),
        error: completion.result.as_ref().err().map(MidgeError::replay),
    };
    if evidence.phase != CompactionPublishPhase::OutputDurable
        || evidence.error.is_some()
        || evidence.completed_at >= started + CALLER_BUDGET
    {
        fixture.stop()?;
        return Err(MidgeError::Internal(format!(
            "invalid held-CAS prerequisite: {evidence:?}"
        )));
    }
    fixture
        .backend
        .arm_cas(started + CALLER_BUDGET + Duration::from_millis(500));
    CompactionCoordinator::handle_publication_completion(&mut fixture.el, completion);
    crate::runtime::event_loop::tests::admit_deferred_publication(&mut fixture.el);
    Ok(evidence)
}

fn capture_retained_evidence(fixture: &BudgetFixture) -> RetainedEvidence {
    let names = fixture
        .inputs
        .iter()
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();
    RetainedEvidence {
        local_files: manifest_names(&fixture.el.state.manifest),
        has_intent: fixture
            .el
            .state
            .has_compaction_publication_intent(&names, &fixture.outputs),
        durable_intents: cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy_typed(
            &fixture.el.state.fs,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        ),
        waits_in_manifest_phase: !fixture.el.actors.compaction_publish_actor.is_inflight()
            && fixture
                .el
                .publication
                .compaction_publish_result_rx
                .is_empty()
            && fixture
                .el
                .publication
                .compaction_publication
                .get()
                .is_some_and(|pending| {
                    pending.waiting_phase() == Some(CompactionPublishPhase::ManifestPublished)
                }),
        rows: fixture.exact_output_rows(),
        cas: fixture.backend.cas_writes.lock().unwrap().clone(),
    }
}

fn assert_retained_remote_bytes(
    recovery: &RecoveryInputs,
    outputs: &[(String, Vec<u8>)],
) -> MidgeResult<()> {
    for (name, expected) in recovery.inputs.iter().chain(outputs) {
        assert_eq!(
            std::fs::read(recovery.db_path.join("cloud_store/sst").join(name))?,
            *expected,
            "both exact remote generations survive owned worker joins"
        );
    }
    Ok(())
}

fn assert_matching_intent(
    intents: &[cntryl_midge_durability::metadata::intent::IntentLogEntry],
    inputs: &[(String, Vec<u8>)],
    outputs: &[String],
) {
    let input_names = inputs
        .iter()
        .map(|(name, _)| name.clone())
        .collect::<BTreeSet<_>>();
    assert!(intents.iter().any(|intent| matches!(
        intent,
        cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
            phase: cntryl_midge_durability::metadata::intent::PublicationPhase::ManifestPublished,
            cf_id: 0,
            removed,
            added,
        } if removed.iter().cloned().collect::<BTreeSet<_>>() == input_names
            && added.iter().map(|file| file.name.clone()).collect::<BTreeSet<_>>()
                == outputs.iter().cloned().collect()
    )));
}

fn descriptor_generation(bytes: &[u8]) -> cntryl_midge_durability::lease::CloudMetadataGeneration {
    let pointer: serde_json::Value = cntryl_midge_durability::metadata::codec::decode(4, bytes)
        .expect("actual bounded binary metadata pointer");
    serde_json::from_value::<Option<cntryl_midge_durability::lease::CloudMetadataGeneration>>(
        pointer["committed"].clone(),
    )
    .expect("actual committed generation")
    .expect("actual committed metadata pointer")
}

fn assert_committed_cas(
    writes: &[CasEvidence],
    started: Instant,
    recovery: &RecoveryInputs,
) -> MidgeResult<()> {
    assert_eq!(
        writes.len(),
        1,
        "one actual held conditional CAS: {writes:?}"
    );
    let write = &writes[0];
    assert_eq!(write.key, "metadata/committed-pointer.v1");
    assert_ne!(write.condition, "");
    assert_eq!(write.condition, write.before_etag);
    assert_ne!(write.before_etag, write.after_etag);
    assert_ne!(write.before, write.after);
    assert!(write.committed_at < started + CALLER_BUDGET);
    assert!(write.forwarded_at >= started + CALLER_BUDGET + Duration::from_millis(500));
    assert_eq!(
        write.lease_before, write.lease_after,
        "metadata publication leaves every exact lease byte unchanged"
    );
    let before: serde_json::Value =
        cntryl_midge_durability::metadata::codec::decode(4, &write.before)?;
    let after: serde_json::Value =
        cntryl_midge_durability::metadata::codec::decode(4, &write.after)?;
    for field in ["writer_epoch", "holder_id", "owner_token"] {
        assert_eq!(before[field], after[field]);
    }
    let before = descriptor_generation(&write.before);
    let after = descriptor_generation(&write.after);
    assert_ne!(before, after, "the real CAS switched the metadata pointer");
    let actual = recovery
        .authority
        .read_committed_metadata(PROVIDER_CAP)
        .map_err(|error| error.into_validation_error("late CAS readback"))?;
    assert_eq!(
        actual,
        cntryl_midge_durability::lease::CloudMetadataHead::Committed(after.clone())
    );
    let scope =
        cntryl_midge_core::common::DeadlineScope::new(OperationDeadline::from_budget(FIXTURE_WAIT));
    for generation in [&before, &after] {
        crate::runtime::cloud_startup::CloudStartupRecovery::read_committed_cloud_metadata_within(
            &recovery.cloud,
            generation,
            &scope,
        )?;
    }
    Ok(())
}

#[test]
fn should_retain_both_generations_when_committed_metadata_cas_response_exceeds_manual_deadline(
) -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: all setup precedes the immutable actual manual-caller origin.
        let mut fixture = BudgetFixture::new()?;
        let (started, response) = fixture.start_manual();
        fixture.complete_actual_compute();
        let output_bytes = fixture
            .outputs
            .iter()
            .map(|name| {
                Ok((
                    name.clone(),
                    std::fs::read(remote_sst_path_for_test(&fixture.el, name))?,
                ))
            })
            .collect::<MidgeResult<Vec<_>>>()?;

        // Act: arm only before the real ManifestPublished task is submitted.
        let first = begin_held_manifest_phase(&mut fixture, started)?;
        let second = fixture.complete_actual_phase(None);
        let outcome = fixture.drive_manual_response(&response);
        let evidence = capture_retained_evidence(&fixture);
        let committed = fixture.committed_manifest();
        let recovery = RecoveryInputs::capture(&fixture);
        fixture.stop()?;
        drop(fixture);

        // Assert: genuine committed authority, retained bytes, joined ownership.
        assert_eq!(first.phase, CompactionPublishPhase::OutputDurable);
        assert!(first.error.is_none() && first.completed_at < started + CALLER_BUDGET);
        assert_eq!(second.phase, CompactionPublishPhase::ManifestPublished);
        assert!(
            matches!(second.error, Some(MidgeError::Timeout(_))),
            "actual phase: {second:?}"
        );
        assert!(
            matches!(
                outcome,
                Ok(RuntimeResponse::Error {
                    request_id: MANUAL_REQUEST,
                    error: MidgeError::Timeout(_),
                })
            ),
            "actual manual route: {outcome:?}"
        );
        assert!(
            evidence.waits_in_manifest_phase,
            "an unproven manifest phase must not advance to the intent clear"
        );
        assert_retained_remote_bytes(&recovery, &output_bytes)?;
        assert!(evidence.has_intent);
        assert_matching_intent(
            &evidence.durable_intents?,
            &recovery.inputs,
            &recovery.outputs,
        );
        assert_one_exact_fixture_row(evidence.rows);
        let expected = recovery.outputs.iter().cloned().collect::<BTreeSet<_>>();
        assert_eq!(evidence.local_files, expected);
        assert_eq!(manifest_names(&committed?), expected);
        assert_committed_cas(&evidence.cas, started, &recovery)?;
        recovery.recover_same_path()?;
        Ok(())
    })
}
