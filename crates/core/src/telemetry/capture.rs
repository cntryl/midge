//! Scoped `tracing` subscribers for tests that check what was recorded.

use std::sync::OnceLock;
use tracing::subscriber::NoSubscriber;
use tracing::Dispatch;

/// Run `operation` with `subscriber` as this thread's default.
///
/// `tracing` caches whether a callsite is enabled when a thread first reaches
/// it. It asks every live subscriber, unless only one is alive: then it asks
/// the default of that thread alone. A parallel test without a subscriber
/// could therefore switch off a callsite that this one records. A second
/// subscriber, alive for the whole process, rules that out.
pub fn with_subscriber<T>(subscriber: impl Into<Dispatch>, operation: impl FnOnce() -> T) -> T {
    static SECOND: OnceLock<Dispatch> = OnceLock::new();
    SECOND.get_or_init(|| Dispatch::new(NoSubscriber::new()));
    tracing::dispatcher::with_default(&subscriber.into(), operation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct EventCounter(Arc<AtomicUsize>);

    impl tracing::Subscriber for EventCounter {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.target() == "midge::capture_test"
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, _: &tracing::Event<'_>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn should_record_an_event_when_a_thread_without_a_subscriber_reaches_it_first() {
        // Arrange
        fn emit() {
            tracing::info!(target: "midge::capture_test", "observed");
        }
        let events = Arc::new(AtomicUsize::new(0));

        // Act
        with_subscriber(EventCounter(Arc::clone(&events)), || {
            std::thread::spawn(emit).join().expect("other thread");
            emit();
        });

        // Assert
        assert_eq!(events.load(Ordering::SeqCst), 1);
    }
}
