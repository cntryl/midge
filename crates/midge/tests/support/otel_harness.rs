// Host-side OpenTelemetry fixtures for the `otel` instrumentation tests: an
// in-memory span exporter behind a `tracing-opentelemetry` layer, an in-memory
// metric reader behind a meter provider, and a layer that records every
// `tracing` event's fields. They stand in for what an embedding host owns;
// the library under test only ever sees a `Meter` and the ambient subscriber.
//
// Included with `#[path]` by the `otel_*` integration tests, so this file
// carries no inner doc comment.

use opentelemetry::metrics::Meter;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use tracing_subscriber::layer::SubscriberExt;

/// One exported metric data point, flattened for assertions.
#[derive(Debug, Clone)]
pub struct Point {
    pub name: String,
    pub attributes: BTreeMap<String, String>,
    /// A sum or gauge value, or a histogram's sum.
    pub value: f64,
    /// A histogram's sample count; zero for sums and gauges.
    pub count: u64,
}

impl Point {
    pub fn has(&self, key: &str, value: &str) -> bool {
        self.attributes
            .get(key)
            .is_some_and(|actual| actual == value)
    }
}

/// A meter provider whose exports are readable in memory.
pub struct MetricsHost {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
}

impl MetricsHost {
    pub fn new() -> Self {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        Self { provider, exporter }
    }

    pub fn provider(&self) -> SdkMeterProvider {
        self.provider.clone()
    }

    pub fn meter(&self) -> Meter {
        use opentelemetry::metrics::MeterProvider as _;
        self.provider.meter("host-supplied")
    }

    /// Collect now and return every data point the reader saw.
    pub fn collect(&self) -> Vec<Point> {
        self.exporter.reset();
        self.provider.force_flush().expect("flush meter provider");
        let mut points = Vec::new();
        for resource in self
            .exporter
            .get_finished_metrics()
            .expect("finished metrics")
        {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    flatten(metric.name(), metric.data(), &mut points);
                }
            }
        }
        points
    }

    pub fn points(&self, name: &str) -> Vec<Point> {
        self.collect()
            .into_iter()
            .filter(|point| point.name == name)
            .collect()
    }
}

fn attributes<'a>(attributes: impl Iterator<Item = &'a KeyValue>) -> BTreeMap<String, String> {
    attributes
        .map(|kv| (kv.key.to_string(), kv.value.to_string()))
        .collect()
}

#[allow(clippy::cast_precision_loss)]
fn flatten(name: &str, data: &AggregatedMetrics, points: &mut Vec<Point>) {
    let mut push = |attrs, value: f64, count: u64| {
        points.push(Point {
            name: name.to_string(),
            attributes: attrs,
            value,
            count,
        });
    };
    match data {
        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
            for point in sum.data_points() {
                push(attributes(point.attributes()), point.value() as f64, 0);
            }
        }
        AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
            for point in gauge.data_points() {
                push(attributes(point.attributes()), point.value() as f64, 0);
            }
        }
        AggregatedMetrics::U64(MetricData::Histogram(histogram)) => {
            for point in histogram.data_points() {
                push(
                    attributes(point.attributes()),
                    point.sum() as f64,
                    point.count(),
                );
            }
        }
        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
            for point in histogram.data_points() {
                push(attributes(point.attributes()), point.sum(), point.count());
            }
        }
        other => panic!("unexpected aggregation for {name}: {other:?}"),
    }
}

/// Every `tracing` event's fields, as text.
#[derive(Clone, Default)]
pub struct EventLog(Arc<Mutex<Vec<String>>>);

impl EventLog {
    pub fn lines(&self) -> Vec<String> {
        self.0.lock().expect("event log").clone()
    }
}

struct FieldText(String);

impl tracing::field::Visit for FieldText {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EventLog {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut fields = FieldText(String::new());
        event.record(&mut fields);
        self.0.lock().expect("event log").push(fields.0);
    }
}

/// A tracer provider whose spans are readable in memory, wired to `tracing`
/// through the same layer a host would install.
pub struct TraceHost {
    provider: SdkTracerProvider,
    exporter: InMemorySpanExporter,
    pub events: EventLog,
}

impl TraceHost {
    pub fn new() -> (Self, tracing::Dispatch) {
        Self::taking(|_| true)
    }

    /// A host whose subscriber takes only the spans and events `filter` names.
    pub fn taking(
        filter: impl Fn(&tracing::Metadata<'_>) -> bool + Send + Sync + 'static,
    ) -> (Self, tracing::Dispatch) {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let events = EventLog::default();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_subscriber::filter::filter_fn(filter))
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("host")))
            .with(events.clone());
        let host = Self {
            provider,
            exporter,
            events,
        };
        (host, tracing::Dispatch::new(subscriber))
    }

    pub fn install() -> Self {
        let (host, dispatch) = Self::new();
        tracing::dispatcher::set_global_default(dispatch)
            .expect("the test host owns the global subscriber");
        host
    }

    pub fn finished(&self) -> Vec<SpanData> {
        self.provider.force_flush().expect("flush tracer provider");
        self.exporter.get_finished_spans().expect("finished spans")
    }
}

/// A span attribute by name, as text.
pub fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
}
