//! Caller span capture for work that crosses to the runtime event loop.

/// The caller's current `tracing` span, captured when work is queued to the
/// runtime so background work it triggers (a flush, a compaction) can link
/// back to it.
///
/// Without the `otel` feature this is a zero-sized type and capturing is free.
/// With it, capturing is one thread-local read, and nothing is retained when
/// the caller has no enabled span.
#[derive(Debug, Clone, Default)]
#[cfg_attr(not(feature = "otel"), derive(Copy))]
pub struct CallerSpan {
    #[cfg(feature = "otel")]
    span: Option<tracing::Span>,
    #[cfg(feature = "otel")]
    family: Option<crate::types::ColumnFamilyId>,
}

impl CallerSpan {
    /// Capture the current span of the calling thread.
    #[must_use]
    pub fn capture() -> Self {
        #[cfg(feature = "otel")]
        return Self::from_span(tracing::Span::current());
        #[cfg(not(feature = "otel"))]
        Self::default()
    }

    /// Capture the caller of a request scoped to one column family.
    #[must_use]
    pub fn capture_for_family(family: crate::types::ColumnFamilyId) -> Self {
        #[cfg(feature = "otel")]
        {
            let mut caller = Self::capture();
            caller.family = Some(family);
            caller
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = family;
            Self::default()
        }
    }

    /// Carry a span whose completion triggers another operation.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn from_span(span: tracing::Span) -> Self {
        Self {
            span: (!span.is_disabled()).then_some(span),
            family: None,
        }
    }

    /// The family of the originating request, when supplied by the caller.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn family(&self) -> Option<crate::types::ColumnFamilyId> {
        self.family
    }

    /// Create a background span on the caller's subscriber and link it to
    /// the captured span. Scoped subscribers can export spans from workers
    /// that do not have a thread-local subscriber of their own.
    pub fn linked_span(&self, create_span: impl FnOnce() -> tracing::Span) -> tracing::Span {
        #[cfg(feature = "otel")]
        if let Some(caller) = &self.span {
            return self.in_scope(|| {
                let span = create_span();
                span.follows_from(caller);
                span
            });
        }
        create_span()
    }

    /// Run work under the captured subscriber and span.
    #[cfg(feature = "otel")]
    pub fn in_scope<T>(&self, work: impl FnOnce() -> T) -> T {
        if let Some(caller) = &self.span {
            if let Some(dispatch) = caller.with_subscriber(|(_, dispatch)| dispatch.clone()) {
                return tracing::dispatcher::with_default(&dispatch, || caller.in_scope(work));
            }
        }
        work()
    }

    /// Whether a caller span was captured.
    #[must_use]
    pub fn is_captured(&self) -> bool {
        #[cfg(feature = "otel")]
        {
            self.span.is_some()
        }
        #[cfg(not(feature = "otel"))]
        {
            false
        }
    }
}

#[cfg(feature = "otel")]
impl Drop for CallerSpan {
    fn drop(&mut self) {
        if let Some(span) = self.span.take() {
            // The tracing registry may close the parent through the ambient
            // dispatcher. Keep that dispatcher correct when closing on a worker.
            if let Some(dispatch) = span.with_subscriber(|(_, dispatch)| dispatch.clone()) {
                tracing::dispatcher::with_default(&dispatch, || drop(span));
            }
        }
    }
}
