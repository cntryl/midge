//! Authority captured by each submitted WAL request.

use crate::lease::{ActiveWriterEffect, WriterEffectGroup, WriterEffectTicket};
use crate::wal::traits::WriteAuthority;
use crate::wal::writer_effect::{with_writer_effect, WriterEffectError};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::sync::Arc;
use std::time::Duration;

#[doc(hidden)]
pub trait WriterGroupAuthority: Send + Sync {
    /// Admit an operation under this exact authority.
    ///
    /// # Errors
    /// Returns an ownership or admission deadline failure.
    fn begin_group(&self, timeout: Duration) -> MidgeResult<WriterEffectGroup>;
    /// Execute a physical substep of a previously activated child.
    ///
    /// # Errors
    /// Returns an identity, validity, scope or filesystem fence failure.
    fn run_active(
        &self,
        active: &ActiveWriterEffect,
        timeout: Duration,
        operation: &mut dyn FnMut(),
    ) -> MidgeResult<()>;
}

#[doc(hidden)]
pub trait WriterAuthority: Send + Sync {
    /// Execute the legacy per-effect authority boundary.
    ///
    /// # Errors
    /// Returns the authority failure before or after the callback.
    fn run(&self, operation: &mut dyn FnMut()) -> MidgeResult<()>;
    fn groups(&self) -> Option<&dyn WriterGroupAuthority> {
        None
    }
}

impl<F> WriterAuthority for F
where
    F: Fn(&mut dyn FnMut()) -> MidgeResult<()> + Send + Sync,
{
    fn run(&self, operation: &mut dyn FnMut()) -> MidgeResult<()> {
        self(operation)
    }
}

pub(crate) struct PendingWriterEffect {
    authority: Option<WriteAuthority>,
    ticket: Option<WriterEffectTicket>,
    timeout: Duration,
}

pub(crate) struct ActiveRequestEffect {
    authority: Option<WriteAuthority>,
    active: Option<ActiveWriterEffect>,
    timeout: Duration,
}

impl PendingWriterEffect {
    pub(crate) fn admit(
        authority: Option<WriteAuthority>,
        explicit_group: Option<&WriterEffectGroup>,
        timeout: Duration,
    ) -> MidgeResult<(Self, Option<WriterEffectGroup>)> {
        let groups = authority.as_ref().and_then(|authority| authority.groups());
        let root = match (groups, explicit_group) {
            (Some(groups), None) => Some(groups.begin_group(timeout)?),
            (None, Some(_)) => {
                return Err(MidgeError::Internal(
                    "WAL authority has no native writer groups".into(),
                ))
            }
            _ => None,
        };
        let ticket = explicit_group
            .or(root.as_ref())
            .map(|group| group.reserve_ticket(timeout))
            .transpose()
            .map_err(|error| error.into_writer_effect_error("WAL request admission"))?;
        Ok((
            Self {
                authority,
                ticket,
                timeout,
            },
            root,
        ))
    }

    pub(crate) fn same_authority(&self, other: &Self) -> bool {
        match (&self.authority, &other.authority) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }

    pub(crate) fn activate(self) -> MidgeResult<ActiveRequestEffect> {
        let active = self
            .ticket
            .map(WriterEffectTicket::activate)
            .transpose()
            .map_err(|error| error.into_writer_effect_error("WAL request activation"))?;
        Ok(ActiveRequestEffect {
            authority: self.authority,
            active,
            timeout: self.timeout,
        })
    }
}

impl ActiveRequestEffect {
    pub(crate) fn validate(&self) -> Result<(), WriterEffectError> {
        if self.active.is_some() {
            self.run(|| ()).map_err(|error| WriterEffectError {
                error: error.error,
                started: false,
            })
        } else {
            Ok(())
        }
    }
    pub(crate) fn run<T>(&self, operation: impl FnOnce() -> T) -> Result<T, WriterEffectError> {
        with_writer_effect(
            |run| match (&self.authority, &self.active) {
                (Some(authority), Some(active)) => authority
                    .groups()
                    .ok_or_else(|| {
                        MidgeError::Internal(
                            "native WAL request lost its authority capability".into(),
                        )
                    })?
                    .run_active(active, self.timeout, run),
                (Some(authority), None) => authority.run(run),
                (None, None) => {
                    run();
                    Ok(())
                }
                (None, Some(_)) => Err(MidgeError::Internal(
                    "native WAL request has no authority".into(),
                )),
            },
            operation,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::{fs_leader_store::FsLeaderStore, LeaderStore, LeaseClock};
    use cntryl_midge_core::io::MockFs;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const TIMEOUT: Duration = Duration::from_secs(2);

    struct NativeAuthority {
        store: Arc<dyn LeaderStore>,
        epoch: u64,
        begin_calls: AtomicUsize,
    }

    impl WriterAuthority for NativeAuthority {
        fn run(&self, operation: &mut dyn FnMut()) -> MidgeResult<()> {
            self.store
                .with_writer_epoch("writer", self.epoch, TIMEOUT, operation)
                .map_err(|error| error.into_writer_effect_error("test WAL authority"))
        }

        fn groups(&self) -> Option<&dyn WriterGroupAuthority> {
            Some(self)
        }
    }

    impl WriterGroupAuthority for NativeAuthority {
        fn begin_group(&self, timeout: Duration) -> MidgeResult<WriterEffectGroup> {
            self.begin_calls.fetch_add(1, Ordering::SeqCst);
            self.store
                .writer_effect_groups()
                .expect("filesystem leader store supports writer groups")
                .begin_group("writer", self.epoch, timeout)
                .map_err(|error| error.into_writer_effect_error("test WAL group"))
        }

        fn run_active(
            &self,
            active: &ActiveWriterEffect,
            timeout: Duration,
            operation: &mut dyn FnMut(),
        ) -> MidgeResult<()> {
            self.store
                .writer_effect_groups()
                .expect("filesystem leader store supports writer groups")
                .run_active("writer", self.epoch, active, timeout, operation)
                .map_err(|error| error.into_writer_effect_error("test WAL effect"))
        }
    }

    fn native_authority() -> (Arc<dyn LeaderStore>, Arc<NativeAuthority>) {
        let store: Arc<dyn LeaderStore> = Arc::new(FsLeaderStore::new(
            Arc::new(MockFs::new()),
            LeaseClock::default(),
        ));
        let epoch = store.acquire_leadership("writer").unwrap().epoch;
        let authority = Arc::new(NativeAuthority {
            store: Arc::clone(&store),
            epoch,
            begin_calls: AtomicUsize::new(0),
        });
        (store, authority)
    }

    fn legacy_authority() -> WriteAuthority {
        Arc::new(|operation: &mut dyn FnMut()| {
            operation();
            Ok(())
        })
    }

    #[test]
    fn should_run_effect_directly_when_authority_and_group_are_absent() {
        // Arrange
        let (pending, root) = PendingWriterEffect::admit(None, None, TIMEOUT).unwrap();
        let active = pending.activate().unwrap();
        let mut effects = 0;

        // Act
        let result = active.run(|| effects += 1);

        // Assert
        assert!(root.is_none());
        assert!(result.is_ok());
        assert_eq!(effects, 1);
    }

    #[test]
    fn should_dispatch_effect_through_legacy_authority_without_a_native_group() {
        // Arrange
        let (pending, root) =
            PendingWriterEffect::admit(Some(legacy_authority()), None, TIMEOUT).unwrap();
        let active = pending.activate().unwrap();
        let mut effects = 0;

        // Act
        let result = active.run(|| effects += 1);

        // Assert
        assert!(root.is_none());
        assert!(result.is_ok());
        assert_eq!(effects, 1);
    }

    #[test]
    fn should_run_native_effect_with_an_automatically_created_group() {
        // Arrange
        let (_store, native) = native_authority();
        let authority: WriteAuthority = native.clone();
        let (pending, root) = PendingWriterEffect::admit(Some(authority), None, TIMEOUT).unwrap();
        let active = pending.activate().unwrap();
        let mut effects = 0;

        // Act
        let validation = active.validate();
        let result = active.run(|| effects += 1);

        // Assert
        assert!(root.is_some());
        assert!(validation.is_ok());
        assert!(result.is_ok());
        assert_eq!(effects, 1);
        assert_eq!(native.begin_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn should_reserve_in_explicit_group_without_creating_another_native_root() {
        // Arrange
        let (store, native) = native_authority();
        let explicit = store
            .writer_effect_groups()
            .unwrap()
            .begin_group("writer", native.epoch, TIMEOUT)
            .unwrap();
        let authority: WriteAuthority = native.clone();

        // Act
        let (pending, root) =
            PendingWriterEffect::admit(Some(authority), Some(&explicit), TIMEOUT).unwrap();
        let active = pending.activate().unwrap();
        let mut effects = 0;
        let result = active.run(|| effects += 1);

        // Assert
        assert!(root.is_none());
        assert!(result.is_ok());
        assert_eq!(effects, 1);
        assert_eq!(native.begin_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn should_reject_explicit_group_when_authority_has_no_native_group_capability() {
        // Arrange
        let (store, native) = native_authority();
        let explicit = store
            .writer_effect_groups()
            .unwrap()
            .begin_group("writer", native.epoch, TIMEOUT)
            .unwrap();

        // Act
        let result = PendingWriterEffect::admit(Some(legacy_authority()), Some(&explicit), TIMEOUT);

        // Assert
        assert!(matches!(result, Err(MidgeError::Internal(_))));
    }

    #[test]
    fn should_compare_pending_authorities_by_shared_identity() {
        // Arrange
        let shared = legacy_authority();
        let first = PendingWriterEffect {
            authority: Some(Arc::clone(&shared)),
            ticket: None,
            timeout: TIMEOUT,
        };
        let clone = PendingWriterEffect {
            authority: Some(shared),
            ticket: None,
            timeout: TIMEOUT,
        };
        let different = PendingWriterEffect {
            authority: Some(legacy_authority()),
            ticket: None,
            timeout: TIMEOUT,
        };
        let absent = PendingWriterEffect {
            authority: None,
            ticket: None,
            timeout: TIMEOUT,
        };

        // Act
        let shared_matches = first.same_authority(&clone);
        let different_matches = first.same_authority(&different);
        let absent_matches = first.same_authority(&absent);
        let absent_matches_absent = absent.same_authority(&PendingWriterEffect {
            authority: None,
            ticket: None,
            timeout: TIMEOUT,
        });

        // Assert
        assert!(shared_matches);
        assert!(!different_matches);
        assert!(!absent_matches);
        assert!(absent_matches_absent);
    }
}
