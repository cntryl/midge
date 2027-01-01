//! Caller span capture for work that crosses to the runtime event loop.

#[cfg(feature = "otel")]
use opentelemetry::trace::{SpanContext, TraceContextExt};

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
    held: Held,
    #[cfg(feature = "otel")]
    family: Option<crate::types::ColumnFamilyId>,
    /// The span's OpenTelemetry identity, for links that outlive the span.
    /// Boxed to keep the runtime messages that carry a caller small.
    #[cfg(feature = "otel")]
    context: Option<Box<SpanContext>>,
}

/// A live caller holds its span; a retained origin holds only the subscriber.
#[cfg(feature = "otel")]
#[derive(Debug, Clone, Default)]
enum Held {
    #[default]
    Nothing,
    Span(tracing::Span),
    Subscriber(tracing::Dispatch),
}

impl CallerSpan {
    /// Capture the current span of the calling thread.
    #[must_use]
    pub fn capture() -> Self {
        #[cfg(feature = "otel")]
        {
            let mut caller = Self::from_span(tracing::Span::current());
            if caller.span().is_some() {
                // The host's bridge attaches an entered span's context. Without
                // one there is nothing valid to read, and uploads get no link.
                let context = opentelemetry::Context::map_current(|current| {
                    current.span().span_context().clone()
                });
                caller.context = context.is_valid().then(|| Box::new(context));
            }
            caller
        }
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
            held: if span.is_disabled() {
                Held::Nothing
            } else {
                Held::Span(span)
            },
            family: None,
            context: None,
        }
    }

    /// The family of the originating request, when supplied by the caller.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn family(&self) -> Option<crate::types::ColumnFamilyId> {
        self.family
    }

    #[cfg(feature = "otel")]
    fn span(&self) -> Option<&tracing::Span> {
        match &self.held {
            Held::Span(span) => Some(span),
            Held::Nothing | Held::Subscriber(_) => None,
        }
    }

    /// The subscriber of the held span, or the one an upload origin kept.
    #[cfg(feature = "otel")]
    fn subscriber(&self) -> Option<tracing::Dispatch> {
        match &self.held {
            Held::Nothing => None,
            Held::Span(span) => span.with_subscriber(|(_, dispatch)| dispatch.clone()),
            Held::Subscriber(dispatch) => Some(dispatch.clone()),
        }
    }

    /// What a WAL upload or a later flush keeps of this caller: its
    /// subscriber and span context. It holds no span, so the caller's span
    /// closes and reaches the host's exporter without waiting for either. The
    /// family is not kept.
    #[must_use]
    pub fn upload_origin(&self) -> Self {
        #[cfg(feature = "otel")]
        return Self {
            held: self.subscriber().map_or(Held::Nothing, Held::Subscriber),
            family: None,
            context: self.context.clone(),
        };
        #[cfg(not(feature = "otel"))]
        Self::default()
    }

    /// Whether this is an upload origin of a caller with an enabled span.
    #[must_use]
    pub fn is_upload_origin(&self) -> bool {
        #[cfg(feature = "otel")]
        {
            matches!(self.held, Held::Subscriber(_))
        }
        #[cfg(not(feature = "otel"))]
        {
            false
        }
    }

    /// Create a background span on the caller's subscriber and link it to
    /// the captured span, or to its context when only that was kept. Scoped
    /// subscribers can export spans from workers that do not have a
    /// thread-local subscriber of their own.
    ///
    /// The caller's span is not entered, because entering it again would
    /// move its exported end time.
    pub fn linked_span(&self, create_span: impl FnOnce() -> tracing::Span) -> tracing::Span {
        #[cfg(feature = "otel")]
        if self.is_captured() {
            let subscriber = self.subscriber();
            return on_subscriber(subscriber.as_ref(), || {
                let span = create_span();
                match self.span() {
                    Some(caller) => {
                        span.follows_from(caller);
                    }
                    None => add_links(&span, self.context.as_deref()),
                }
                span
            });
        }
        create_span()
    }

    /// Run work under the captured subscriber and span.
    #[cfg(feature = "otel")]
    pub fn in_scope<T>(&self, work: impl FnOnce() -> T) -> T {
        if let Some(caller) = self.span() {
            if let Some(dispatch) = self.subscriber() {
                return tracing::dispatcher::with_default(&dispatch, || caller.in_scope(work));
            }
        }
        work()
    }

    /// Whether a caller span was captured, and is still held or was kept as a
    /// retained origin.
    #[must_use]
    pub fn is_captured(&self) -> bool {
        #[cfg(feature = "otel")]
        {
            !matches!(self.held, Held::Nothing)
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
        if let Held::Span(span) = std::mem::take(&mut self.held) {
            // The tracing registry may close the parent through the ambient
            // dispatcher. Keep that dispatcher correct when closing on a worker.
            if let Some(dispatch) = span.with_subscriber(|(_, dispatch)| dispatch.clone()) {
                tracing::dispatcher::with_default(&dispatch, || drop(span));
            }
        }
    }
}

/// Run `work` with `subscriber` as the default.
#[cfg(feature = "otel")]
fn on_subscriber<T>(subscriber: Option<&tracing::Dispatch>, work: impl FnOnce() -> T) -> T {
    match subscriber {
        Some(dispatch) => tracing::dispatcher::with_default(dispatch, work),
        None => work(),
    }
}

/// Link `span` to each of `contexts`, through the context a subscriber's
/// bridge attaches on entry. Without that context there are no links.
#[cfg(feature = "otel")]
fn add_links<'a>(span: &tracing::Span, contexts: impl IntoIterator<Item = &'a SpanContext>) {
    if span.is_disabled() {
        return;
    }
    span.in_scope(|| {
        opentelemetry::Context::map_current(|current| {
            for context in contexts {
                current.span().add_link(context.clone(), Vec::new());
            }
        });
    });
}

/// Most commits one WAL segment links its upload to. It matches the default
/// link limit of the OpenTelemetry SDK, which drops any further links.
pub const MAX_LINKED_COMMITS_PER_SEGMENT: usize = 128;

/// Most commit links one engine retains, over all segments still owed to the
/// cloud, so that a cloud outage cannot grow them without bound.
pub const MAX_RETAINED_COMMIT_LINKS: usize = 1024;

/// The number of commit links one engine currently retains.
#[derive(Debug, Clone, Default)]
pub struct RetainedLinks {
    #[cfg(feature = "otel")]
    count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

/// The traced commits whose records one WAL segment holds, so the span of its
/// upload can link to them. It holds no commit span.
///
/// Without the `otel` feature this holds nothing.
#[derive(Debug, Default)]
pub struct CommitLinks {
    #[cfg(feature = "otel")]
    contexts: Vec<SpanContext>,
    #[cfg(feature = "otel")]
    commits: u64,
    /// The subscriber of the first commit that had a span context, which the
    /// upload span goes to.
    #[cfg(feature = "otel")]
    subscriber: Option<tracing::Dispatch>,
    #[cfg(feature = "otel")]
    retained: RetainedLinks,
}

impl CommitLinks {
    /// An empty list counted against `retained`.
    #[must_use]
    pub fn new(retained: &RetainedLinks) -> Self {
        #[cfg(feature = "otel")]
        return Self {
            contexts: Vec::new(),
            commits: 0,
            subscriber: None,
            retained: retained.clone(),
        };
        #[cfg(not(feature = "otel"))]
        {
            let _ = retained;
            Self::default()
        }
    }

    /// Count the commit of an upload origin, and keep its span context while
    /// both bounds allow.
    pub fn add(&mut self, origin: CallerSpan) {
        #[cfg(feature = "otel")]
        if origin.is_upload_origin() {
            use std::sync::atomic::Ordering;
            let mut origin = origin;
            self.commits = self.commits.saturating_add(1);
            if let Some(context) = origin.context.take() {
                // A subscriber without a context may not export spans at all,
                // and would keep the upload span from the one that does.
                if self.subscriber.is_none() {
                    self.subscriber = origin.subscriber();
                }
                // One thread adds; drops elsewhere only lower the count.
                if self.contexts.len() < MAX_LINKED_COMMITS_PER_SEGMENT
                    && self.retained.count.load(Ordering::Relaxed) < MAX_RETAINED_COMMIT_LINKS
                {
                    self.retained.count.fetch_add(1, Ordering::Relaxed);
                    self.contexts.push(*context);
                }
            }
        }
        #[cfg(not(feature = "otel"))]
        let _ = origin;
    }

    /// Create the span of work that covers these commits, linked to each of
    /// the retained ones, and record how many it covers in
    /// `midge.cloud.commits`, which the span must declare.
    ///
    /// The span is created on the subscriber of the first commit that had a
    /// span context. It is created on the calling thread's instead when no
    /// commit had one, or when that subscriber filters the span out. The links
    /// are added through the context a subscriber's bridge attaches on entry.
    pub fn linked_span(&self, create_span: impl Fn() -> tracing::Span) -> tracing::Span {
        #[cfg(feature = "otel")]
        if self.commits > 0 {
            let create_linked = || {
                let span = create_span();
                span.record("midge.cloud.commits", super::spans::number(self.commits));
                add_links(&span, &self.contexts);
                span
            };
            let span = on_subscriber(self.subscriber.as_ref(), create_linked);
            return if span.is_disabled() {
                create_linked()
            } else {
                span
            };
        }
        create_span()
    }
}

#[cfg(feature = "otel")]
impl Drop for CommitLinks {
    fn drop(&mut self) {
        self.retained
            .count
            .fetch_sub(self.contexts.len(), std::sync::atomic::Ordering::Relaxed);
    }
}
