//! Options a stream is given and can't honour. It has to say so: a caller who asked for the v2
//! transport, or for request metrics, and silently got neither would have no way to tell.

use tokio::sync::mpsc;
use tracing::field::Field;
use tracing::field::Visit;
use tracing::span;
use tracing::Event;
use tracing::Level;
use tracing::Metadata;
use tracing::Subscriber;

use super::*;
use crate::consumer::ConsumerResult;
use crate::write_stream::OutboundMessage;
use crate::write_stream::ResponseStream;

/// Collects the warnings logged on the thread it is the subscriber of.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl Warnings {
    /// Runs `build` and returns what it built, with the warnings it logged on the way.
    fn during<T>(build: impl FnOnce() -> T) -> (T, Vec<String>) {
        let warnings = Warnings::default();
        let built = tracing::subscriber::with_default(warnings.clone(), build);
        let logged = warnings.0.lock().clone();
        (built, logged)
    }
}

impl Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() == Level::WARN
    }

    fn new_span(&self, _attributes: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().push(message.0);
    }

    fn enter(&self, _span: &span::Id) {}

    fn exit(&self, _span: &span::Id) {}
}

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

fn mentioning<'a>(warnings: &'a [String], words: &[&str]) -> Vec<&'a String> {
    warnings
        .iter()
        .filter(|warning| words.iter().all(|word| warning.contains(word)))
        .collect()
}

#[derive(Debug)]
struct DiscardingConsumer;

impl WriteRequestConsumer for DiscardingConsumer {
    fn consume(&self, _request: &WriteRequestNominal) -> ConsumerResult<()> {
        Ok(())
    }
}

/// The server of a stream that is never given a point: a call is only opened for data.
struct NeverOpened;

impl StreamConnector for NeverOpened {
    fn open(&self, _requests: mpsc::Receiver<OutboundMessage>) -> ResponseStream {
        unreachable!("a stream without points opens no call")
    }
}

fn dataset_rid() -> ResourceIdentifier {
    ResourceIdentifier::new("ri.catalog.main.dataset.00000000-0000-0000-0000-000000000000").unwrap()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

fn v2_stream(runtime: &tokio::runtime::Runtime, opts: NominalStreamOpts) -> NominalDatasetStream {
    NominalDatasetStream::new_with_stream_connector(
        Arc::new(NeverOpened),
        &dataset_rid(),
        runtime.handle(),
        Vec::new(),
        opts.with_transport(Transport::V2Grpc),
    )
}

#[test]
fn new_with_consumer_warns_that_it_ignores_the_v2_transport() {
    let (stream, warnings) = Warnings::during(|| {
        NominalDatasetStream::new_with_consumer(
            DiscardingConsumer,
            NominalStreamOpts::default().with_transport(Transport::V2Grpc),
        )
    });

    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(
        mentioning(&warnings, &["v2-grpc", "new_with_consumer", "ignored"]).len(),
        1,
        "{warnings:?}"
    );
    // It says so because it is true: this is a v1 stream.
    assert_eq!(stream.write_stream_metrics(), None);
}

#[test]
fn new_with_consumer_is_quiet_about_the_v1_transport() {
    let (_stream, warnings) = Warnings::during(|| {
        NominalDatasetStream::new_with_consumer(DiscardingConsumer, NominalStreamOpts::default())
    });

    assert_eq!(warnings, Vec::<String>::new());
}

#[rstest::rstest]
#[case::track_metrics(NominalStreamOpts::default().with_track_metrics(true))]
#[case::additional_metric_channels(
    NominalStreamOpts::default().with_additional_metric_channels(["cpu"])
)]
#[case::both(
    NominalStreamOpts::default()
        .with_track_metrics(true)
        .with_additional_metric_channels(["cpu"])
)]
fn a_v2_stream_warns_that_it_ignores_request_metrics(#[case] opts: NominalStreamOpts) {
    let runtime = runtime();

    let (stream, warnings) = Warnings::during(|| v2_stream(&runtime, opts));

    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(
        mentioning(&warnings, &["track_metrics", "v2-grpc", "ignored"]).len(),
        1,
        "{warnings:?}"
    );
    assert!(stream.write_stream_metrics().is_some());
}

#[test]
fn a_v2_stream_is_quiet_when_no_request_metrics_were_asked_for() {
    let runtime = runtime();

    let (_stream, warnings) =
        Warnings::during(|| v2_stream(&runtime, NominalStreamOpts::default()));

    assert_eq!(warnings, Vec::<String>::new());
}

/// The same through the builder, which is where a caller sets `track_metrics`.
#[test]
fn the_builder_warns_once_that_v2_ignores_track_metrics() {
    let runtime = runtime();
    let builder = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            BearerToken::new("unused").unwrap(),
            dataset_rid(),
            runtime.handle().clone(),
        )
        .with_options(
            NominalStreamOpts::default()
                .with_transport(Transport::V2Grpc)
                .with_track_metrics(true)
                // Nothing connects until there is data, and nothing listens here if it does.
                .with_base_api_url("http://127.0.0.1:9/api"),
        );

    let (stream, warnings) = Warnings::during(|| builder.try_build());

    stream.expect("a core-only v2 stream");
    assert_eq!(
        mentioning(&warnings, &["track_metrics", "v2-grpc", "ignored"]).len(),
        1,
        "{warnings:?}"
    );
}
