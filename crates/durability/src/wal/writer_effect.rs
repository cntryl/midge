//! Capture a result from one storage effect admitted by a writer authority.

use cntryl_midge_core::common::{MidgeError, MidgeResult};

pub struct WriterEffectError {
    pub error: MidgeError,
    /// A failed authority check proves no effect only before admission.
    pub(crate) started: bool,
}

pub fn with_writer_effect<T>(
    authority: impl FnOnce(&mut dyn FnMut()) -> MidgeResult<()>,
    operation: impl FnOnce() -> T,
) -> Result<T, WriterEffectError> {
    let mut operation = Some(operation);
    let mut result = None;
    let status = authority(&mut || {
        if let Some(operation) = operation.take() {
            result = Some(operation());
        }
    });
    status.map_err(|error| WriterEffectError {
        error,
        started: result.is_some(),
    })?;
    result.ok_or_else(|| WriterEffectError {
        error: MidgeError::Internal(
            "writer authority completed without running its storage effect".into(),
        ),
        started: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn should_preserve_authority_refusal_without_running_effect() {
        // Arrange
        let effects = AtomicUsize::new(0);

        // Act
        let result = with_writer_effect(
            |_| Err(MidgeError::Fenced("stale writer".into())),
            || effects.fetch_add(1, Ordering::SeqCst),
        );

        // Assert
        let error = result.expect_err("authority refused before the effect");
        assert!(matches!(error.error, MidgeError::Fenced(_)));
        assert!(!error.started);
        assert_eq!(effects.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn should_mark_effect_started_when_authority_fails_after_effect() {
        // Arrange
        let effects = AtomicUsize::new(0);

        // Act
        let result = with_writer_effect(
            |run| {
                run();
                Err(MidgeError::Fenced("lease changed after write".into()))
            },
            || effects.fetch_add(1, Ordering::SeqCst),
        );

        // Assert
        let error = result.expect_err("authority failed after the effect");
        assert!(matches!(error.error, MidgeError::Fenced(_)));
        assert!(error.started);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn should_run_effect_once_when_authority_invokes_callback_repeatedly() {
        // Arrange
        let effects = AtomicUsize::new(0);

        // Act
        let result = with_writer_effect(
            |run| {
                run();
                run();
                Ok(())
            },
            || {
                effects.fetch_add(1, Ordering::SeqCst);
                42
            },
        );

        // Assert
        let Ok(value) = result else {
            panic!("authority granted the effect");
        };
        assert_eq!(value, 42);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn should_reject_successful_authority_without_effect_callback() {
        // Arrange
        let effects = AtomicUsize::new(0);

        // Act
        let result = with_writer_effect(|_| Ok(()), || effects.fetch_add(1, Ordering::SeqCst));

        // Assert
        let error = result.expect_err("authority skipped the effect callback");
        assert!(matches!(error.error, MidgeError::Internal(_)));
        assert!(!error.started);
        assert_eq!(effects.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn should_mark_started_for_none_result_before_authority_failure() {
        // Arrange
        let effects = AtomicUsize::new(0);

        // Act
        let result = with_writer_effect::<Option<()>>(
            |run| {
                run();
                Err(MidgeError::Fenced("lease changed after effect".into()))
            },
            || {
                effects.fetch_add(1, Ordering::SeqCst);
                None
            },
        );

        // Assert
        let error = result.expect_err("authority failed after a None-valued effect");
        assert!(matches!(error.error, MidgeError::Fenced(_)));
        assert!(error.started);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
    }
}
