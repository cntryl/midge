use super::cloud_io::BlockingCloudIo;
use super::{CloudSstRecoveryProof, CloudStartupRecovery};
use crate::runtime::RuntimeState;
use cntryl_midge_core::common::{DeadlineScope, MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::io::FsError;
use cntryl_midge_durability::RecoveryPolicy;
use std::path::Path;
use std::sync::Arc;

mod metadata;
mod sst_proof;

fn preserve_timeout(error: MidgeError, context: &str) -> MidgeError {
    match error {
        error @ (MidgeError::Timeout(_)
        | MidgeError::Fenced(_)
        | MidgeError::LeaseIndeterminate(_)) => error,
        error => MidgeError::RecoveryFailed(format!("{context}: {error}")),
    }
}

#[cfg(test)]
mod tests;

/// Why an authoritative cloud SST failed validation during recovery.
enum SstLoss {
    /// The object is missing or does not match the manifest: it is gone for good.
    Definitive(MidgeError),
    /// The check itself failed (timeout, I/O, permissions), so nothing is known
    /// about the object.
    Indeterminate(MidgeError),
}

/// What salvage recovery does with one manifest SST after validating it.
enum SstDisposition {
    Retain,
    /// Dropped because the object is definitively lost; the drop is made durable.
    DropDefinitive,
    /// Retained because the validation check did not establish object loss.
    RetainIndeterminate,
}

impl CloudStartupRecovery {
    pub(crate) fn cleanup_non_authoritative_compaction_outputs(
        state: &mut RuntimeState,
        storage: &cntryl_midge_storage::HybridStorage,
        candidates: &[cntryl_midge_durability::metadata::intent::FileMeta],
    ) -> MidgeResult<std::collections::BTreeSet<String>> {
        let mut cleaned = std::collections::BTreeSet::new();
        for file_meta in candidates {
            state.check_startup_scope("remote compaction cleanup")?;
            let key = cntryl_midge_core::cloud_layout::object_key(&file_meta.name);
            let deadline = state.startup_scope.as_ref().map_or_else(
                || OperationDeadline::from_budget(storage.storage_io_timeout()),
                DeadlineScope::deadline,
            );
            let metadata = storage
                .remote_range_metadata_optional_within(&key, &deadline)
                .map_err(|error| {
                    preserve_timeout(error, "failed to prove remote compaction cleanup candidate")
                })?;
            if let Some(metadata) = metadata {
                let pinned = Arc::new(
                    cntryl_midge_storage::remote_sst::RemoteSstFs::for_object(
                        Arc::clone(&state.fs),
                        storage.remote_sst_backend(),
                        key.clone(),
                        metadata.clone(),
                        storage.storage_io_timeout(),
                    )
                    .with_deadline(deadline),
                );
                let pinned: Arc<dyn cntryl_midge_core::io::Fs> = pinned;
                let pinned = state.startup_scope.as_ref().map_or_else(
                    || Arc::clone(&pinned),
                    |scope| cntryl_midge_core::io::scope_fs(Arc::clone(&pinned), scope.clone()),
                );
                let pinned = cntryl_midge_core::telemetry::recovery_progress::observe_reads(pinned);
                RuntimeState::validate_sst_fs_proof(pinned, file_meta)?;
                // The intent proves this name is non-authoritative and the
                // remote checksum proves its publication. Discard its local
                // cache before deleting that remote proof, even if the cache
                // is corrupt. A durable directory barrier prevents a crash
                // from resurrecting corrupt local bytes after remote cleanup.
                let local_path = cntryl_midge_core::io::FsPath::new(key.clone());
                match state.fs.remove_file(&local_path) {
                    Ok(()) => state
                        .fs
                        .sync_dir(
                            &cntryl_midge_core::io::FsPath::new(
                                cntryl_midge_table::sst::fs::SST_DIR,
                            ),
                            cntryl_midge_core::io::Durability::Durable,
                        )
                        .map_err(FsError::into_midge)?,
                    Err(cntryl_midge_core::io::FsError::NotFound(_)) => {}
                    Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
                    Err(error) => {
                        return Err(MidgeError::RecoveryFailed(format!(
                            "failed to remove proven non-authoritative local compaction output '{}': {error}",
                            file_meta.name
                        )));
                    }
                }
                storage
                    .delete_remote_object_by_identity_blocking_within(&key, &metadata, &deadline)
                    .map_err(|error| {
                        preserve_timeout(
                            error,
                            "failed to conditionally delete remote compaction cleanup candidate",
                        )
                    })?;
            }
            state.check_startup_scope("remote compaction cleanup completion")?;
            cleaned.insert(file_meta.name.clone());
        }
        Ok(cleaned)
    }

    #[cfg(test)]
    pub(crate) fn hydrate_cloud_metadata(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        leader_store: &dyn cntryl_midge_durability::lease::LeaderStore,
        root: &Arc<dyn cntryl_midge_core::io::Fs>,
        db_path: &Path,
        recovery_policy: RecoveryPolicy,
    ) -> MidgeResult<()> {
        Self::hydrate_cloud_metadata_within(
            cloud,
            leader_store,
            root,
            db_path,
            recovery_policy,
            cntryl_midge_durability::lease::SharedGenerationId::NONE,
            &DeadlineScope::new(OperationDeadline::unbounded()),
        )
        .map(|_| ())
    }

    fn validate_uncommitted_cloud_metadata(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        staging_fs: &dyn cntryl_midge_core::io::Fs,
        retired_by: cntryl_midge_durability::lease::SharedGenerationId,
        scope: &DeadlineScope,
    ) -> MidgeResult<()> {
        Self::reject_legacy_cloud_metadata_without_generation_within(cloud, scope)?;
        for file_name in cntryl_midge_durability::metadata::files::CLOUD_MIRRORED
            .iter()
            .copied()
            .chain(std::iter::once(
                cntryl_midge_durability::metadata::files::MANIFEST,
            ))
        {
            if staging_fs
                .exists(&cntryl_midge_core::io::traits::FsPath::new(file_name))
                .map_err(FsError::into_midge)?
            {
                return Err(MidgeError::RecoveryFailed(format!(
                    "local metadata '{file_name}' exists without a committed cloud generation"
                )));
            }
        }
        if retired_by != cntryl_midge_durability::lease::SharedGenerationId::NONE {
            return Err(MidgeError::RecoveryFailed(
                "retired cloud WAL has no committed shared metadata generation".into(),
            ));
        }
        Ok(())
    }

    /// Stage the committed cloud metadata generation into `root`. `db_path`
    /// only names the database in errors.
    #[cfg(test)]
    pub(crate) fn hydrate_cloud_metadata_within(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        leader_store: &dyn cntryl_midge_durability::lease::LeaderStore,
        root: &Arc<dyn cntryl_midge_core::io::Fs>,
        db_path: &Path,
        _recovery_policy: RecoveryPolicy,
        retired_by: cntryl_midge_durability::lease::SharedGenerationId,
        scope: &DeadlineScope,
    ) -> MidgeResult<Option<cntryl_midge_durability::lease::SharedGenerationId>> {
        Self::hydrate_cloud_metadata_prepared(
            cloud,
            leader_store,
            root,
            db_path,
            None,
            retired_by,
            scope,
        )
    }

    pub(crate) fn hydrate_cloud_metadata_prepared(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        leader_store: &dyn cntryl_midge_durability::lease::LeaderStore,
        root: &Arc<dyn cntryl_midge_core::io::Fs>,
        db_path: &Path,
        prepared: Option<&crate::runtime::prepared_recovery::PreparedRecovery>,
        retired_by: cntryl_midge_durability::lease::SharedGenerationId,
        scope: &DeadlineScope,
    ) -> MidgeResult<Option<cntryl_midge_durability::lease::SharedGenerationId>> {
        scope.check("cloud metadata hydration")?;
        let staging_fs = cntryl_midge_core::io::scope_fs(Arc::clone(root), scope.clone());
        let head = leader_store
            .read_committed_metadata(scope.clamp(cloud.callback_timeout()))
            .map_err(|error| {
                preserve_timeout(
                    error.into(),
                    "failed to read cloud metadata authority from lease",
                )
            })?;
        let generation = match head {
            cntryl_midge_durability::lease::CloudMetadataHead::MissingLease => {
                return Err(MidgeError::RecoveryFailed(
                    "cloud metadata lease disappeared after acquisition".into(),
                ));
            }
            cntryl_midge_durability::lease::CloudMetadataHead::Uncommitted => {
                Self::validate_uncommitted_cloud_metadata(
                    cloud,
                    staging_fs.as_ref(),
                    retired_by,
                    scope,
                )?;
                return Ok(None);
            }
            cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) => generation,
        };
        if generation.id < retired_by {
            return Err(MidgeError::RecoveryFailed(format!(
                "hydrated shared metadata generation {} is older than WAL retirement generation {}",
                generation.id.get(),
                retired_by.get()
            )));
        }
        let hydrated_id = generation.id;
        let fetched;
        let metadata_objects = match prepared {
            Some(crate::runtime::prepared_recovery::PreparedRecovery::Cloud {
                generation: staged,
                bodies,
                versions,
                #[cfg(feature = "internal-testing")]
                metadata_reused,
                ..
            }) if staged == &generation
                && Self::prepared_metadata_current(cloud, versions, scope)? =>
            {
                #[cfg(feature = "internal-testing")]
                metadata_reused.store(true, std::sync::atomic::Ordering::Relaxed);
                bodies
            }
            _ => {
                fetched = Self::read_committed_cloud_metadata_within(cloud, &generation, scope)?;
                &fetched
            }
        };

        if generation.uses_format_10() {
            stage_format_10_cache(&staging_fs, metadata_objects, scope)?;
        } else {
            stage_legacy_metadata_cache(&staging_fs, metadata_objects, scope)?;
        }

        cntryl_midge_durability::metadata::validate_format_marker(staging_fs.as_ref(), db_path)
            .map_err(|error| preserve_timeout(error, "committed cloud FORMAT is invalid"))?;
        cntryl_midge_durability::metadata::ManifestPersistence::load_with_fs_and_policy_within(
            &staging_fs,
            RecoveryPolicy::Strict,
            scope,
        )
        .map_err(|error| preserve_timeout(error, "committed cloud manifest is invalid"))?;
        cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy_typed(
            &staging_fs,
            RecoveryPolicy::Strict,
        )
        .map_err(|error| preserve_timeout(error, "committed cloud intent log is invalid"))?;

        let current = leader_store
            .read_committed_metadata(scope.clamp(cloud.callback_timeout()))
            .map_err(|error| {
                preserve_timeout(
                    error.into(),
                    "failed to recheck cloud metadata authority after hydration",
                )
            })?;
        if current != cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) {
            return Err(MidgeError::RecoveryFailed(
                "cloud metadata authority changed during hydration".into(),
            ));
        }

        scope.check("cloud metadata hydration completion")?;
        Ok(Some(hydrated_id))
    }

    #[cfg(test)]
    pub(crate) fn mirror_cloud_metadata(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        root: &Arc<dyn cntryl_midge_core::io::Fs>,
        recovery_policy: RecoveryPolicy,
        authority: crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority<'_>,
        publication_lock: &crate::runtime::MetadataPublicationLock,
        validate_lease: impl FnMut(&cntryl_midge_core::common::OperationDeadline) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        let scope = DeadlineScope::new(OperationDeadline::from_budget(
            cloud.callback_timeout().saturating_mul(16),
        ));
        Self::mirror_cloud_metadata_within(
            cloud,
            root,
            recovery_policy,
            authority,
            publication_lock,
            validate_lease,
            &scope,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn mirror_cloud_metadata_within(
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        root: &Arc<dyn cntryl_midge_core::io::Fs>,
        recovery_policy: RecoveryPolicy,
        authority: crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority<'_>,
        publication_lock: &crate::runtime::MetadataPublicationLock,
        validate_lease: impl FnMut(&OperationDeadline) -> MidgeResult<()>,
        scope: &DeadlineScope,
    ) -> MidgeResult<()> {
        scope.check("cloud metadata mirror")?;
        let local_manifest = match Self::load_local_manifest_for_cloud_metadata_mirror_within(
            root, scope,
        ) {
            Ok(manifest) => manifest,
            Err(error @ MidgeError::Timeout(_)) => return Err(error),
            Err(error) if recovery_policy == RecoveryPolicy::Salvage => {
                tracing::warn!(%error, "skipping metadata mirror during salvage open because local manifest could not be loaded");
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        local_manifest.validate_persisted()?;
        let fs: Arc<dyn cntryl_midge_core::io::Fs> =
            cntryl_midge_core::io::scope_fs(Arc::clone(root), scope.clone());
        let deadline = scope.deadline();
        // Untimed startup retains the ordinary finite mirror attempt budget.
        let deadline = if deadline.is_bounded() {
            deadline
        } else {
            OperationDeadline::from_budget(cloud.callback_timeout().saturating_mul(16))
        };
        crate::runtime::hybrid_persistence::mirror_control_metadata_within(
            crate::runtime::hybrid_persistence::CloudMetadataMirrorContext {
                cloud,
                fs: fs.as_ref(),
                publication_lock,
                lock_wait_budget: scope.clamp(cloud.callback_timeout()),
                deadline: &deadline,
                authority,
            },
            validate_lease,
        )
        .map_err(|error| preserve_timeout(error, "failed to publish cloud metadata"))
    }

    /// Refuse a cloud whose WAL objects have no publication catalog: object
    /// presence is not authority.
    pub(crate) fn reject_cloud_wal_without_catalog(
        store: &dyn cntryl_midge_storage::inventory::ObjectInventory,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<()> {
        if let Some(scope) = scope {
            scope.check("cloud WAL authority inventory")?;
        }
        for key in [
            cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY,
            cntryl_midge_durability::wal::cloud_catalog::MIRROR_OBJECT_KEY,
        ] {
            if store.object_size(key, scope)?.is_some() {
                return Ok(());
            }
        }
        let untracked = store
            .keys_under(
                cntryl_midge_core::cloud_layout::CloudObjectLayout::WAL_PREFIX,
                scope,
            )?
            .into_iter()
            .find(|key| cntryl_midge_durability::wal::parse_segment_object_key(key).is_some());
        if let Some(key) = untracked {
            return Err(Self::cloud_wal_without_catalog_error(&key));
        }
        Ok(())
    }

    fn cloud_wal_without_catalog_error(key: &str) -> MidgeError {
        MidgeError::RecoveryFailed(format!(
            "epoch-scoped cloud WAL object '{key}' exists without publication catalog format v2; refusing ambiguous recovery because object presence is not authority"
        ))
    }

    /// Durably copy a local WAL file beside itself before salvage rewrites
    /// it, so the discarded bytes stay available for inspection. The caller
    /// syncs the WAL directory before cutting the original.
    pub(crate) fn retain_local_wal_copy(
        fs: &dyn cntryl_midge_core::io::Fs,
        path: &cntryl_midge_core::io::FsPath,
    ) -> MidgeResult<()> {
        let retained_path = Self::unused_retained_path(fs, path)?;
        cntryl_midge_core::io::copy_durably(fs, path, &retained_path)
            .map(|_| ())
            .map_err(|error| {
                if let FsError::Timeout(message) = error {
                    return MidgeError::Timeout(message);
                }
                MidgeError::RecoveryFailed(format!(
                    "failed to retain a copy of local WAL '{}' as '{}': {error}",
                    path.0, retained_path.0
                ))
            })
    }

    fn unused_retained_path(
        fs: &dyn cntryl_midge_core::io::Fs,
        path: &cntryl_midge_core::io::FsPath,
    ) -> MidgeResult<cntryl_midge_core::io::FsPath> {
        for suffix in 0_u32..=u32::MAX {
            let retained_path = if suffix == 0 {
                cntryl_midge_core::io::FsPath::new(format!("{}.salvage-retained", path.0))
            } else {
                cntryl_midge_core::io::FsPath::new(format!("{}.salvage-retained.{suffix}", path.0))
            };
            if !fs.exists(&retained_path).map_err(FsError::into_midge)? {
                return Ok(retained_path);
            }
        }
        Err(MidgeError::RecoveryFailed(format!(
            "could not allocate quarantine name for local WAL alias '{}'",
            path.0
        )))
    }

    /// Check every manifest SST against the object store by size alone.
    /// SST metadata and data blocks are checked when a reader requests them;
    /// ordinary startup must not scan or copy the object-store dataset.
    #[cfg(any(test, all(feature = "internal-testing", feature = "cloud-common")))]
    pub(crate) fn validate_manifest_ssts_in_store(
        state: &mut RuntimeState,
        store: &dyn cntryl_midge_storage::inventory::ObjectInventory,
    ) -> MidgeResult<()> {
        Self::validate_manifest_ssts_with_probes(state, store, 32)
    }

    pub(crate) fn validate_manifest_ssts_with_probes(
        state: &mut RuntimeState,
        store: &dyn cntryl_midge_storage::inventory::ObjectInventory,
        probes: usize,
    ) -> MidgeResult<()> {
        let files = state.manifest.files.clone();
        let scope = state.startup_scope.clone();
        let next = std::sync::atomic::AtomicUsize::new(0);
        let (completed, results) = std::sync::mpsc::sync_channel(probes);
        std::thread::scope(|workers| {
            for _ in 0..files.len().min(probes) {
                let completed = completed.clone();
                let files = &files;
                let scope = scope.as_ref();
                let next = &next;
                workers.spawn(move || loop {
                    let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(file) = files.get(index) else {
                        break;
                    };
                    let key = cntryl_midge_core::cloud_layout::object_key(&file.name);
                    let size = store.object_size(&key, scope);
                    let result = size.map_err(SstLoss::Indeterminate).and_then(|size| {
                        size.ok_or_else(|| {
                            SstLoss::Definitive(MidgeError::RecoveryFailed(format!(
                                "authoritative cloud SST '{}' is missing",
                                file.name
                            )))
                        })
                    });
                    if completed.send((file.clone(), result)).is_err() {
                        break;
                    }
                });
            }
            drop(completed);
            // Process completions as they arrive: a slow first object must
            // not hide successful progress on the remaining bounded probes.
            Self::reconcile_manifest_ssts(state, results.into_iter())
        })
    }

    /// Check every manifest SST against its authoritative object and, in
    /// salvage, durably drop the ones that are definitively lost.
    ///
    /// `object_size` reports the object's size, `Definitive` when it is known
    /// to be gone, or `Indeterminate` when the check itself failed. This is the
    /// one place that decides which manifest SSTs survive startup.
    fn reconcile_manifest_ssts(
        state: &mut RuntimeState,
        results: impl Iterator<
            Item = (
                cntryl_midge_durability::metadata::FileMeta,
                Result<u64, SstLoss>,
            ),
        >,
    ) -> MidgeResult<()> {
        let mut retained_files = Vec::with_capacity(state.manifest.files.len());
        let original_order = state
            .manifest
            .files
            .iter()
            .enumerate()
            .map(|(index, file)| (file.name.clone(), index))
            .collect::<std::collections::HashMap<_, _>>();
        let mut manifest_changed = false;
        let mut definitively_lost: Vec<String> = Vec::new();
        let mut progress =
            cntryl_midge_core::telemetry::recovery_progress::WorkProgress::new("sst_inventory");

        let expected_files = state.manifest.files.len();
        let mut completed_files = 0;
        for (file, result) in results {
            state.check_startup_scope("cloud SST inventory")?;
            let validation = result.and_then(|size| {
                Self::validate_manifest_sst_size(&file, size).map_err(SstLoss::Definitive)
            });
            state.check_startup_scope("cloud SST inventory completion")?;
            let validated = validation.is_ok();
            match Self::retain_manifest_sst_after_metadata_validation(state, &file, validation)? {
                SstDisposition::Retain | SstDisposition::RetainIndeterminate => {
                    retained_files.push(file);
                }
                SstDisposition::DropDefinitive => {
                    definitively_lost.push(file.name.clone());
                    manifest_changed = true;
                }
            }
            // A failed probe retained conservatively during salvage is not a
            // successful metadata check and must not refresh the watchdog.
            if validated {
                progress.completed_operation();
            }
            completed_files += 1;
        }
        if completed_files != expected_files {
            return Err(MidgeError::RecoveryFailed(
                "cloud SST inventory ended before every manifest object was checked".into(),
            ));
        }

        state.check_startup_scope("cloud SST inventory commit")?;
        if manifest_changed {
            retained_files.sort_by_key(|file| original_order.get(&file.name).copied());
            Self::commit_manifest_removals(state, retained_files, &definitively_lost)?;
            state.restore_sequence_floor_from_manifest();
        }

        progress.finish();
        Ok(())
    }

    fn validate_manifest_sst_size(
        file: &cntryl_midge_durability::metadata::FileMeta,
        actual_size: u64,
    ) -> MidgeResult<()> {
        if actual_size != file.size_bytes {
            return Err(MidgeError::RecoveryFailed(format!(
                "authoritative cloud SST '{}' size {actual_size} does not match manifest {}",
                file.name, file.size_bytes
            )));
        }
        Ok(())
    }

    /// Persist a salvage-mode drop of manifest SSTs.
    ///
    /// Only `definitively_lost` names are journaled and snapshotted: the object is
    /// gone or does not match the manifest, so leaving the entry would make every
    /// later persist resurrect a file that cannot be read. Indeterminate losses stay
    /// in both the running and durable manifests so a later persist cannot erase a
    /// possibly live remote SST.
    fn commit_manifest_removals(
        state: &mut RuntimeState,
        retained_files: Vec<cntryl_midge_durability::metadata::FileMeta>,
        definitively_lost: &[String],
    ) -> MidgeResult<()> {
        state.check_startup_scope("manifest salvage removals")?;
        if definitively_lost.is_empty() {
            state.manifest.replace_files(retained_files);
            state.manifest_store.save_snapshot_for(
                cntryl_midge_durability::metadata::accounting::Origin::Recovery,
                &state.manifest,
            )?;
            return Ok(());
        }
        let edits: Vec<cntryl_midge_durability::metadata::ManifestEdit> = definitively_lost
            .iter()
            .map(
                |name| cntryl_midge_durability::metadata::ManifestEdit::RemoveSst {
                    name: name.clone(),
                },
            )
            .collect();
        let edit_id = state.manifest_store.append_batch_for(
            cntryl_midge_durability::metadata::accounting::Origin::Recovery,
            &edits,
        )?;
        let mut durable = state.manifest.clone();
        durable
            .files
            .retain(|file| !definitively_lost.contains(&file.name));
        durable.note_applied_journal_edit(edit_id);
        state.manifest_store.save_snapshot_for(
            cntryl_midge_durability::metadata::accounting::Origin::Recovery,
            &durable,
        )?;
        state.manifest.replace_files(retained_files);
        state.manifest.note_applied_journal_edit(edit_id);
        Ok(())
    }

    fn retain_manifest_sst_after_metadata_validation(
        state: &mut RuntimeState,
        file: &cntryl_midge_durability::metadata::FileMeta,
        validation: Result<(), SstLoss>,
    ) -> MidgeResult<SstDisposition> {
        let Err(loss) = validation else {
            state.salvaged_local_ssts.remove(&file.name);
            return Ok(SstDisposition::Retain);
        };
        let (error, definitive) = match loss {
            SstLoss::Definitive(error) => (error, true),
            SstLoss::Indeterminate(error) => (error, false),
        };
        if matches!(error, MidgeError::Timeout(_)) {
            return Err(error);
        }
        state.check_startup_scope("cloud SST salvage decision")?;
        if state.recovery_policy() == RecoveryPolicy::Strict {
            return Err(MidgeError::RecoveryFailed(format!(
                "failed to validate authoritative cloud SST '{}': {error}",
                file.name
            )));
        }
        state.mark_opened_in_salvage_mode();
        state.mark_persistence_anomaly();
        // Salvage may retain a fully verified local copy when cloud authority
        // is unavailable. This exceptional path is deliberately conservative;
        // the normal inventory path never reads local or remote SST bodies.
        let retain = Self::retain_verified_local_sst(state, file)?;
        if retain {
            state.salvaged_local_ssts.insert(file.name.clone());
        } else {
            state.salvaged_local_ssts.remove(&file.name);
        }
        tracing::warn!(
            %error,
            sst_name = %file.name,
            retained_local_copy = retain,
            "authoritative cloud SST metadata validation failed during salvage"
        );
        Ok(match (retain, definitive) {
            (true, _) => SstDisposition::Retain,
            (false, true) => SstDisposition::DropDefinitive,
            (false, false) => SstDisposition::RetainIndeterminate,
        })
    }

    pub(crate) fn retain_verified_local_sst(
        state: &RuntimeState,
        file: &cntryl_midge_durability::metadata::FileMeta,
    ) -> MidgeResult<bool> {
        state.check_startup_scope("local salvage SST proof")?;
        let retained = Self::local_sst_file_matches_manifest_within(
            &state.fs,
            &cntryl_midge_table::sst::fs::sst_key(&file.name),
            file,
            state.startup_scope.as_ref(),
        )?;
        state.check_startup_scope("local salvage SST proof")?;
        Ok(retained)
    }

    pub(crate) fn ensure_named_sst_cache_from_cloud_storage(
        state: &mut RuntimeState,
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        sst_proofs: impl IntoIterator<Item = CloudSstRecoveryProof>,
    ) -> MidgeResult<()> {
        if state.recovery_sst_fs.is_some() {
            // Intent replay verifies only the publication outputs it needs
            // through immutable, checksummed ranges. It must not stage the
            // complete output set on the ephemeral disk first.
            return Ok(());
        }
        let staging_fs = state.fs.clone();

        for proof in sst_proofs {
            state.check_startup_scope("intent SST restoration")?;
            Self::recover_named_sst_from_cloud(state, cloud, &staging_fs, &proof)?;
        }

        Ok(())
    }

    fn recover_named_sst_from_cloud(
        state: &mut RuntimeState,
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        staging_fs: &Arc<dyn cntryl_midge_core::io::traits::Fs>,
        proof: &CloudSstRecoveryProof,
    ) -> MidgeResult<()> {
        let sst_name = proof.name.clone();
        let cloud_key = cntryl_midge_core::cloud_layout::object_key(&sst_name);
        if Self::local_sst_file_matches_proof_within(
            &state.fs,
            &cntryl_midge_table::sst::fs::sst_key(&sst_name),
            &sst_name,
            proof.expected_size_bytes,
            proof.expected_crc32c,
            state.startup_scope.as_ref(),
        )? {
            return Self::validate_named_sst_against_cloud(
                state, cloud, &cloud_key, &sst_name, proof,
            );
        }
        Self::restore_named_sst_from_cloud(state, cloud, staging_fs, &cloud_key, &sst_name, proof)
    }

    fn validate_named_sst_against_cloud(
        state: &mut RuntimeState,
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        cloud_key: &str,
        sst_name: &str,
        proof: &CloudSstRecoveryProof,
    ) -> MidgeResult<()> {
        state.check_startup_scope("cloud intent SST proof")?;
        let io = state.startup_scope.as_ref().map_or_else(
            || BlockingCloudIo::new(cloud),
            |scope| BlockingCloudIo::within(cloud, scope),
        );
        match io.object_proof_optional(cloud_key) {
            Ok(Some(cloud_proof)) => {
                if let Err(error) = Self::validate_sst_bytes_against_proof(
                    sst_name,
                    &cloud_proof.bytes,
                    proof.expected_size_bytes,
                    proof.expected_crc32c,
                ) {
                    if state.recovery_policy() == RecoveryPolicy::Strict {
                        return Err(error);
                    }
                    state.mark_opened_in_salvage_mode();
                    state.mark_persistence_anomaly();
                    tracing::warn!(%error, sst_name = %sst_name, "skipping cloud SST staging during salvage validation");
                }
            }
            Ok(None) => Self::note_missing_named_sst(state, sst_name)?,
            Err(error @ MidgeError::Timeout(_)) => return Err(error),
            Err(error) if state.recovery_policy() == RecoveryPolicy::Salvage => {
                state.mark_opened_in_salvage_mode();
                state.mark_persistence_anomaly();
                tracing::warn!(%error, sst_name = %sst_name, "skipping cloud SST staging during salvage validation");
            }
            Err(error) => {
                return Err(MidgeError::RecoveryFailed(format!(
                    "failed to validate cloud SST '{sst_name}': {error}"
                )));
            }
        }
        Ok(())
    }

    fn restore_named_sst_from_cloud(
        state: &mut RuntimeState,
        cloud: &cntryl_midge_storage::cloud::CloudStorage,
        staging_fs: &Arc<dyn cntryl_midge_core::io::traits::Fs>,
        cloud_key: &str,
        sst_name: &str,
        proof: &CloudSstRecoveryProof,
    ) -> MidgeResult<()> {
        state.check_startup_scope("cloud intent SST restoration")?;
        let io = state.startup_scope.as_ref().map_or_else(
            || BlockingCloudIo::new(cloud),
            |scope| BlockingCloudIo::within(cloud, scope),
        );
        let cloud_proof = match io.object_proof_optional(cloud_key) {
            Ok(Some(proof)) => proof,
            Ok(None) => return Self::note_missing_named_sst(state, sst_name),
            Err(error @ MidgeError::Timeout(_)) => return Err(error),
            Err(error) if state.recovery_policy() == RecoveryPolicy::Salvage => {
                state.mark_opened_in_salvage_mode();
                state.mark_persistence_anomaly();
                tracing::warn!(%error, sst_name = %sst_name, "skipping cloud SST staging during salvage");
                return Ok(());
            }
            Err(error) => {
                return Err(MidgeError::RecoveryFailed(format!(
                    "failed to restore cloud SST '{sst_name}': {error}"
                )));
            }
        };

        if let Err(error) = Self::validate_sst_bytes_against_proof(
            sst_name,
            &cloud_proof.bytes,
            proof.expected_size_bytes,
            proof.expected_crc32c,
        ) {
            if state.recovery_policy() == RecoveryPolicy::Strict {
                return Err(error);
            }
            state.mark_opened_in_salvage_mode();
            state.mark_persistence_anomaly();
            tracing::warn!(%error, sst_name = %sst_name, "skipping cloud SST staging during salvage proof validation");
            return Ok(());
        }

        state.check_startup_scope("cloud intent SST staging")?;
        Self::stage_sst_bytes(staging_fs, sst_name, &cloud_proof.bytes)?;
        let staged_path = cntryl_midge_core::io::FsPath::new(
            cntryl_midge_core::cloud_layout::object_key(sst_name),
        );
        if let Err(error) =
            cntryl_midge_table::sst::fs::SstFileIo::open(&staged_path.0, Arc::clone(staging_fs))
        {
            if matches!(error, MidgeError::Timeout(_)) {
                return Err(error);
            }
            state.check_startup_scope("cloud intent SST staged validation")?;
            if state.recovery_policy() == RecoveryPolicy::Strict {
                return Err(MidgeError::RecoveryFailed(format!(
                    "restored cloud SST '{sst_name}' is invalid: {error}"
                )));
            }
            state.mark_opened_in_salvage_mode();
            state.mark_persistence_anomaly();
            // Intent replay revalidates every SST before publishing it, so a
            // discard that fails only leaks the invalid bytes.
            if let Err(discard_error) = staging_fs.remove_file(&staged_path) {
                tracing::warn!(
                    sst_name = %sst_name,
                    error = %discard_error,
                    "could not discard invalid cloud SST during salvage staging; leaving it for inspection"
                );
            }
            tracing::warn!(
                sst_name = %sst_name,
                error = %error,
                "discarding invalid cloud SST during salvage staging"
            );
        }
        Ok(())
    }

    fn note_missing_named_sst(state: &mut RuntimeState, sst_name: &str) -> MidgeResult<()> {
        if state.recovery_policy() == RecoveryPolicy::Strict {
            return Err(MidgeError::RecoveryFailed(format!(
                "authoritative cloud SST '{sst_name}' is missing"
            )));
        }
        state.mark_opened_in_salvage_mode();
        state.mark_persistence_anomaly();
        tracing::warn!(
            sst_name = %sst_name,
            "skipping cloud SST staging because authoritative object is missing"
        );
        Ok(())
    }

    fn stage_sst_bytes(
        staging_fs: &Arc<dyn cntryl_midge_core::io::traits::Fs>,
        sst_name: &str,
        data: &[u8],
    ) -> MidgeResult<()> {
        let temp_path = cntryl_midge_core::io::traits::FsPath::new(
            cntryl_midge_core::cloud_layout::temp_object_key(sst_name),
        );
        let target_path = cntryl_midge_core::io::traits::FsPath::new(
            cntryl_midge_core::cloud_layout::object_key(sst_name),
        );
        cntryl_midge_core::io::staging::stage_bytes_typed(
            staging_fs,
            &temp_path,
            &target_path,
            data,
            || Ok(()),
        )
    }

    pub(crate) fn cloud_recovery_sst_proofs_for_intent_replay(
        state: &RuntimeState,
    ) -> Vec<CloudSstRecoveryProof> {
        let mut proofs = std::collections::BTreeMap::<String, CloudSstRecoveryProof>::new();
        for intent in &state.intent_log {
            match intent {
                // Its object may be gone, and replay does not need it.
                cntryl_midge_durability::metadata::intent::IntentLogEntry::FlushPublish {
                    cf_id,
                    sequence,
                    file_meta,
                    ..
                } if state.flushed_file_was_replaced(*cf_id, *sequence, &file_meta.name) => {}
                cntryl_midge_durability::metadata::intent::IntentLogEntry::FlushPublish {
                    file_meta,
                    ..
                }
                | cntryl_midge_durability::metadata::intent::IntentLogEntry::SstAdded {
                    file_meta,
                } => {
                    proofs
                        .entry(file_meta.name.clone())
                        .and_modify(|proof| {
                            proof.merge_from(&CloudSstRecoveryProof::from_runtime(file_meta));
                        })
                        .or_insert_with(|| CloudSstRecoveryProof::from_runtime(file_meta));
                }
                cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                    added,
                    ..
                }
                | cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionApplied {
                    added,
                    ..
                } => {
                    for file_meta in added {
                        proofs
                            .entry(file_meta.name.clone())
                            .and_modify(|proof| {
                                proof.merge_from(&CloudSstRecoveryProof::from_runtime(file_meta));
                            })
                            .or_insert_with(|| CloudSstRecoveryProof::from_runtime(file_meta));
                    }
                }
                _ => {}
            }
        }
        // Only interrupted publication outputs need full proof validation for
        // intent replay. Merge manifest proof fields for those same files;
        // unrelated immutable SSTs stay remote and are opened on demand.
        for file in &state.manifest.files {
            if let Some(proof) = proofs.get_mut(&file.name) {
                let mut manifest_proof = CloudSstRecoveryProof::from_manifest(file);
                manifest_proof.merge_from(proof);
                *proof = manifest_proof;
            }
        }
        proofs.into_values().collect()
    }
}

fn stage_legacy_metadata_cache(
    fs: &Arc<dyn cntryl_midge_core::io::Fs>,
    objects: &std::collections::BTreeMap<String, Vec<u8>>,
    scope: &DeadlineScope,
) -> MidgeResult<()> {
    let mut removed = false;
    for path in cntryl_midge_durability::metadata::files::CLOUD_MIRRORED {
        scope.check("cloud metadata staging")?;
        if let Some(bytes) = objects.get(*path) {
            stage_cache_file(fs, path, bytes, scope)?;
        } else {
            match fs.remove_file(&cntryl_midge_core::io::FsPath::new(*path)) {
                Ok(()) => removed = true,
                Err(FsError::NotFound(_)) => {}
                Err(error) => return Err(error.into_midge()),
            }
        }
    }
    if removed {
        fs.sync_dir(
            &cntryl_midge_core::io::FsPath::new(""),
            cntryl_midge_core::io::Durability::Durable,
        )
        .map_err(FsError::into_midge)?;
    }
    Ok(())
}

fn stage_format_10_cache(
    fs: &Arc<dyn cntryl_midge_core::io::Fs>,
    objects: &std::collections::BTreeMap<String, Vec<u8>>,
    scope: &DeadlineScope,
) -> MidgeResult<()> {
    use cntryl_midge_durability::metadata::files::FORMAT;
    use cntryl_midge_durability::metadata::local_authority::{sync_directory_chain, HEAD_PATH};
    for (path, bytes) in objects {
        if path == FORMAT || path == HEAD_PATH {
            continue;
        }
        scope.check("cloud FORMAT 10 body hydration")?;
        let (directory, _) = path.rsplit_once('/').ok_or_else(|| {
            MidgeError::Corruption("cloud FORMAT 10 body has no parent directory".into())
        })?;
        fs.create_dir_all(&cntryl_midge_core::io::FsPath::new(directory))
            .map_err(FsError::into_midge)?;
        sync_directory_chain(fs.as_ref(), directory)?;
        stage_cache_file(fs, path, bytes, scope)?;
    }
    // Selected bodies and their directories become durable before the cache
    // HEAD can refer to them. The remote pointer remains the authority if
    // either selector write to the derived cache is interrupted.
    for path in [HEAD_PATH, FORMAT] {
        let bytes = objects
            .get(path)
            .ok_or_else(|| MidgeError::Corruption(format!("cloud metadata lacks '{path}'")))?;
        stage_cache_file(fs, path, bytes, scope)?;
    }
    Ok(())
}

fn stage_cache_file(
    fs: &Arc<dyn cntryl_midge_core::io::Fs>,
    path: &str,
    bytes: &[u8],
    scope: &DeadlineScope,
) -> MidgeResult<()> {
    cntryl_midge_core::io::staging::stage_bytes_typed(
        fs,
        &cntryl_midge_core::io::FsPath::new(format!("{path}.tmp")),
        &cntryl_midge_core::io::FsPath::new(path),
        bytes,
        || scope.check("cloud metadata staged rename"),
    )
}
