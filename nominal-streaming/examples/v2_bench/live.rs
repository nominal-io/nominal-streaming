//! Experiment 3, the live functional suite, and what every live mode shares: the environment,
//! the stream, the listener that counts, and the supervisor that waits for a run to be answered.
//!
//! Where this differs from the reference harness, because the client differs:
//!
//! - **No `flush()`.** The reference ends a run with `stream.flush()`, which sends what is
//!   buffered at once and returns when everything is answered. This client has no such call, and
//!   its metrics can't be read once the stream is dropped. So a run ends when the metrics show
//!   that every point pushed has been accepted, dropped or refused, polled every millisecond,
//!   and the stream is dropped after that, which then returns at once. What is still in the
//!   write buffer when the producers stop is sent at the batch thread's next wake-up, so the
//!   drain can be up to one `max_request_delay` longer than a `flush()` would make it.
//! - **A deadline.** A run that is not answered in full within `--max-run-secs` is printed as
//!   far as it is known, marked INCOMPLETE, and the process exits with status 3.
//! - **A channel that changes type.** `type-flapping` pushes one channel as ints, then doubles,
//!   then strings. The stream panics ("mismatched types") when a channel gets a second type
//!   while its buffer still holds the first, so the producer waits until everything pushed so
//!   far is answered before it pushes a channel with another type. The `settles` it needed and
//!   the time they took are reported.
//! - **v1-http is measured.** The reference printed the points generated and an estimate of
//!   the request size for v1. Here the listener counts the points and the encoded bytes of the
//!   requests the server accepted, so `bytes_ack` is the uncompressed size of what was sent.

use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use nominal_streaming::listener::NominalStreamListener;
use nominal_streaming::listener::WriteStreamEvent;
use nominal_streaming::prelude::*;
use nominal_streaming::stream::NominalDatasetStreamBuilder;
use nominal_streaming::write_stream::WriteStreamCompression;
use prost::Message;

use crate::args::Args;
use crate::args::LIVE_BYTE_BUDGET_MIB;
use crate::args::LIVE_REQUEST_DELAY_MS;
use crate::args::LIVE_TINY_CHUNKS_REQUEST_DELAY_MS;
use crate::checksum::entries_checksum;
use crate::count_points;
use crate::csv::decimal;
use crate::csv::Row;
use crate::csv::Sink;
use crate::generate_entries;
use crate::offline::points_in;
use crate::offline::type_of;
use crate::selected_profiles;
use crate::Profile;
use crate::EXIT_INCOMPLETE;

const MIB: f64 = 1024.0 * 1024.0;
/// How often a run's counters are read.
const POLL: Duration = Duration::from_millis(1);
/// How long after the last point is resolved the final counters are read. A chunk's points,
/// its bytes and the listener's event are not updated in one step, and the run is over as soon
/// as the points are.
const TRAILING: Duration = Duration::from_millis(20);
/// Distinct error texts kept per run.
const MAX_ERROR_TEXTS: usize = 20;

/// Where the live modes send, from the environment.
pub struct LiveEnv {
    pub token: BearerToken,
    pub dataset_rid: ResourceIdentifier,
    pub api_url: String,
}

impl std::fmt::Debug for LiveEnv {
    // The token and the dataset are never printed.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveEnv")
            .field("api_url", &self.api_url)
            .finish_non_exhaustive()
    }
}

/// Reads `NOMINAL_API_URL`, `NOMINAL_TOKEN` and `NOMINAL_DATASET_RID` through `get`.
///
/// All three are required. The reference falls back to the production API when
/// `NOMINAL_API_URL` is not set; this harness refuses to run. No error names a value.
pub fn live_env(get: &dyn Fn(&str) -> Option<String>) -> Result<LiveEnv, String> {
    let var = |name: &str| {
        get(name)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let Some(api_url) = var("NOMINAL_API_URL") else {
        return Err(
            "NOMINAL_API_URL is not set. --live and --sweep need it set explicitly: this \
             harness never falls back to the production API."
                .to_string(),
        );
    };
    let token = var("NOMINAL_TOKEN")
        .ok_or_else(|| "NOMINAL_TOKEN must be set for --live and --sweep".to_string())?;
    let token = BearerToken::new(&token)
        .map_err(|_| "NOMINAL_TOKEN is not a valid bearer token".to_string())?;
    let dataset_rid = var("NOMINAL_DATASET_RID")
        .ok_or_else(|| "NOMINAL_DATASET_RID must be set for --live and --sweep".to_string())?;
    let dataset_rid = ResourceIdentifier::new(&dataset_rid)
        .map_err(|_| "NOMINAL_DATASET_RID is not a valid resource identifier".to_string())?;
    Ok(LiveEnv {
        token,
        dataset_rid,
        api_url,
    })
}

pub fn runtime() -> Result<tokio::runtime::Runtime, String> {
    // As in the reference.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("can't start the tokio runtime: {e}"))
}

/// The options of one stream, in the reference's terms.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamConfig {
    pub transport: Transport,
    pub compression: WriteStreamCompression,
    /// K: `with_pool_size` there, `with_streams` here.
    pub pool_size: usize,
    /// W: `with_max_in_flight_per_stream` there, `with_max_in_flight_messages` here, where a
    /// schema declaration counts as a message too.
    pub window: usize,
    /// S: `with_max_chunk_bytes` there, `with_target_chunk_bytes` here.
    pub chunk_bytes: usize,
    /// `with_global_byte_budget` there, `with_max_in_flight_bytes` here, where it covers built
    /// chunks that are not answered yet, and not the write buffer.
    pub byte_budget: usize,
    pub max_request_delay: Duration,
    /// `max_points_per_record`: the capacity of the one write buffer.
    pub buffer_points: usize,
}

impl StreamConfig {
    /// The `mode` column of the reference's tables.
    pub fn mode_name(&self) -> &'static str {
        match (self.transport, self.compression) {
            (Transport::V2Grpc, WriteStreamCompression::Gzip) => "v2-gzip",
            (Transport::V2Grpc, WriteStreamCompression::Zstd) => "v2-zstd",
            (Transport::V2Grpc, _) => "v2-none",
            _ => "v1-http",
        }
    }

    pub fn compression_name(&self) -> &'static str {
        match self.compression {
            WriteStreamCompression::Gzip => "gzip",
            WriteStreamCompression::Zstd => "zstd",
            _ => "none",
        }
    }

    pub fn opts(&self, api_url: &str) -> NominalStreamOpts {
        let write_stream = WriteStreamOpts::default()
            .with_streams(self.pool_size)
            .with_max_in_flight_messages(self.window)
            .with_target_chunk_bytes(self.chunk_bytes)
            .with_max_in_flight_bytes(self.byte_budget)
            .with_compression(self.compression);
        NominalStreamOpts::default()
            .with_base_api_url(api_url.to_string())
            .with_transport(self.transport)
            .with_write_stream_opts(write_stream)
            .with_max_request_delay(self.max_request_delay)
            .with_max_points_per_record(self.buffer_points)
    }

    pub fn describe(&self) -> String {
        format!(
            "{} K={} W={} S={} budget={} MiB max_request_delay={} ms write buffer={} points",
            self.mode_name(),
            self.pool_size,
            self.window,
            self.chunk_bytes,
            self.byte_budget / (1024 * 1024),
            self.max_request_delay.as_millis(),
            self.buffer_points,
        )
    }

    /// Builds the stream with the real builder, as an application would.
    pub fn build(
        &self,
        env: &LiveEnv,
        runtime: &tokio::runtime::Runtime,
        tracker: &Arc<Tracker>,
        log: Option<&str>,
    ) -> Result<NominalDatasetStream, String> {
        let listener: Arc<dyn NominalStreamListener> = tracker.clone();
        let builder = NominalDatasetStreamBuilder::new()
            .stream_to_core(
                env.token.clone(),
                env.dataset_rid.clone(),
                runtime.handle().clone(),
            )
            .with_options(self.opts(&env.api_url))
            .add_listener(listener);
        #[cfg(feature = "logging")]
        let builder = match log {
            Some(directive) => builder.enable_logging_with_directive(directive),
            None => builder,
        };
        #[cfg(not(feature = "logging"))]
        if log.is_some() {
            eprintln!("warning: --log needs the crate's logging feature, which this build lacks");
        }
        let stream = builder.try_build().map_err(|e| e.to_string())?;
        if self.transport == Transport::V2Grpc && stream.write_stream_metrics().is_none() {
            // Without this check a build that ignores the option would be measured as v2.
            return Err(
                "--transport v2-grpc was asked for, but the stream has no v2 metrics".to_string(),
            );
        }
        Ok(stream)
    }
}

fn request_points(request: &WriteRequestNominal) -> u64 {
    request
        .series
        .iter()
        .filter_map(|series| series.points.as_ref()?.points_type.as_ref())
        .map(|points| points_in(points) as u64)
        .sum()
}

/// The listener of a run: it counts what the transport reports, and keeps the error texts.
#[derive(Debug, Default)]
pub struct Tracker {
    /// v1: requests the server accepted, and their points and encoded bytes.
    v1_ok_requests: AtomicU64,
    v1_ok_points: AtomicU64,
    v1_ok_bytes: AtomicU64,
    /// v1: requests that failed, and their points.
    v1_errors: AtomicU64,
    v1_failed_points: AtomicU64,
    /// v2: `StreamError` events.
    stream_errors: AtomicU64,
    /// v2: `PointsDropped` events, and the points they report.
    drop_events: AtomicU64,
    dropped_points: AtomicU64,
    /// Each distinct error text, with how often it was seen.
    texts: Mutex<Vec<(String, u64)>>,
}

impl Tracker {
    /// Every error reported: the reference's `errs` column.
    pub fn total_events(&self) -> u64 {
        self.v1_errors.load(Relaxed)
            + self.stream_errors.load(Relaxed)
            + self.drop_events.load(Relaxed)
    }

    pub fn stream_errors(&self) -> u64 {
        self.stream_errors.load(Relaxed)
    }

    /// The distinct error texts, as `<count>x <text>`.
    pub fn texts(&self) -> Vec<String> {
        self.texts
            .lock()
            .unwrap()
            .iter()
            .map(|(text, count)| format!("{count}x {text}"))
            .collect()
    }

    fn record(&self, text: String) {
        let mut texts = self.texts.lock().unwrap();
        if let Some((_, count)) = texts.iter_mut().find(|(seen, _)| *seen == text) {
            *count += 1;
        } else if texts.len() < MAX_ERROR_TEXTS {
            texts.push((text, 1));
        }
    }
}

impl NominalStreamListener for Tracker {
    // In both v1 callbacks the points are counted last: they are what ends a run, and the
    // supervisor reads the other counters as soon as it sees them.
    fn on_error(&self, error: &dyn std::error::Error, request: &WriteRequestNominal) {
        let points = request_points(request);
        self.record(format!("v1: {error}"));
        self.v1_errors.fetch_add(1, Relaxed);
        self.v1_failed_points.fetch_add(points, Relaxed);
    }

    fn on_success(&self, request: &WriteRequestNominal) {
        let points = request_points(request);
        let bytes = request.encoded_len() as u64;
        self.v1_ok_bytes.fetch_add(bytes, Relaxed);
        self.v1_ok_requests.fetch_add(1, Relaxed);
        self.v1_ok_points.fetch_add(points, Relaxed);
    }

    fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
        match event {
            WriteStreamEvent::PointsDropped { error, channels } => {
                let points: usize = channels.iter().map(|(_, points)| points).sum();
                self.drop_events.fetch_add(1, Relaxed);
                self.dropped_points.fetch_add(points as u64, Relaxed);
                self.record(format!("v2 points dropped: {error}"));
            }
            WriteStreamEvent::StreamError { error, .. } => {
                self.stream_errors.fetch_add(1, Relaxed);
                self.record(format!("v2 stream error: {error}"));
            }
            other => self.record(format!("v2 event: {other:?}")),
        }
    }
}

/// The counters of a run at one moment: the transport's own metrics for v2, the listener's for
/// v1.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Counts {
    pub points_acked: u64,
    pub bytes_acked: u64,
    pub messages_acked: u64,
    pub messages_sent: u64,
    /// Points dropped after their chunk was built: `dropped_points`.
    pub points_dropped: u64,
    /// Points the client refused before sending: `client_rejected_points`.
    pub points_refused: u64,
    pub messages_rejected: u64,
    pub messages_replayed: u64,
    pub reconnects: u64,
    pub stream_errors: u64,
    pub p50: Option<Duration>,
    pub p99: Option<Duration>,
}

impl Counts {
    /// Points the transport is done with, one way or another.
    pub fn resolved(&self) -> u64 {
        self.points_acked + self.points_dropped + self.points_refused
    }

    /// The reference's `rej` column: its `points_rejected` covered both kinds.
    pub fn rejected(&self) -> u64 {
        self.points_dropped + self.points_refused
    }
}

pub fn sample(stream: &NominalDatasetStream, tracker: &Tracker) -> Counts {
    match stream.write_stream_metrics() {
        Some(m) => Counts {
            points_acked: m.points_acked,
            bytes_acked: m.bytes_acked,
            messages_acked: m.messages_acked,
            messages_sent: m.messages_sent,
            points_dropped: m.dropped_points,
            points_refused: m.client_rejected_points,
            messages_rejected: m.rejected_messages,
            messages_replayed: m.replayed_messages,
            reconnects: m.reconnects,
            stream_errors: m.stream_errors,
            p50: m.ack_latency_p50,
            p99: m.ack_latency_p99,
        },
        None => Counts {
            points_acked: tracker.v1_ok_points.load(Relaxed),
            bytes_acked: tracker.v1_ok_bytes.load(Relaxed),
            messages_acked: tracker.v1_ok_requests.load(Relaxed),
            messages_sent: tracker.v1_ok_requests.load(Relaxed) + tracker.v1_errors.load(Relaxed),
            points_dropped: tracker.v1_failed_points.load(Relaxed),
            messages_rejected: tracker.v1_errors.load(Relaxed),
            ..Counts::default()
        },
    }
}

/// What the producer threads of a run share with its supervisor.
#[derive(Debug)]
pub struct Shared {
    /// Points the stream has taken: counted when `enqueue` returns.
    pub pushed: AtomicU64,
    /// Producer threads that have not returned.
    pub active: AtomicUsize,
    pub stop: AtomicBool,
    pub settles: AtomicU64,
    pub settle_ns: AtomicU64,
}

impl Shared {
    pub fn new(producers: usize) -> Arc<Self> {
        Arc::new(Self {
            pushed: AtomicU64::new(0),
            active: AtomicUsize::new(producers),
            stop: AtomicBool::new(false),
            settles: AtomicU64::new(0),
            settle_ns: AtomicU64::new(0),
        })
    }
}

/// How a run ended.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    /// Every point pushed was accepted, dropped or refused before the deadline.
    pub complete: bool,
    pub pushed: u64,
    /// Producers still inside `enqueue` or a settle when the run ended. Zero when complete.
    pub producers_blocked: usize,
    pub counts: Counts,
    /// From the start of the run until it was answered in full, or until the deadline.
    pub wall: Duration,
    /// From the start of the run until the last producer returned.
    pub produce: Option<Duration>,
    /// The steady-state window: its length, and the counters at its start and its end.
    pub window: Option<(Duration, Counts, Counts)>,
    pub settles: u64,
    pub settle: Duration,
}

impl Outcome {
    pub fn drain(&self) -> Option<Duration> {
        self.produce
            .map(|produce| self.wall.saturating_sub(produce))
    }

    pub fn unresolved(&self) -> u64 {
        self.pushed.saturating_sub(self.counts.resolved())
    }

    /// Accepted points per second over the whole run, drain included: the reference's `pts/s`.
    pub fn pts_per_sec(&self) -> f64 {
        self.counts.points_acked as f64 / self.wall.as_secs_f64().max(1e-9)
    }

    pub fn mib_per_sec(&self) -> f64 {
        self.counts.bytes_acked as f64 / MIB / self.wall.as_secs_f64().max(1e-9)
    }

    pub fn bytes_per_point(&self) -> f64 {
        self.counts.bytes_acked as f64 / self.counts.points_acked.max(1) as f64
    }

    pub fn avg_chunk_bytes(&self) -> f64 {
        self.counts.bytes_acked as f64 / self.counts.messages_acked.max(1) as f64
    }

    pub fn window_rates(&self) -> Option<WindowRates> {
        let (length, start, end) = self.window.as_ref()?;
        let secs = length.as_secs_f64().max(1e-9);
        let points = end.points_acked - start.points_acked;
        let bytes = end.bytes_acked - start.bytes_acked;
        let messages = end.messages_acked - start.messages_acked;
        Some(WindowRates {
            secs,
            points,
            pts_per_sec: points as f64 / secs,
            mib_per_sec: bytes as f64 / MIB / secs,
            avg_chunk_bytes: bytes as f64 / messages.max(1) as f64,
            p50: end.p50,
            p99: end.p99,
        })
    }

    pub fn status(&self) -> &'static str {
        if !self.complete {
            "INCOMPLETE"
        } else if self.counts.rejected() > 0 {
            "rejected"
        } else {
            "ok"
        }
    }
}

/// The steady-state window of a run with a warm-up.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowRates {
    pub secs: f64,
    pub points: u64,
    pub pts_per_sec: f64,
    pub mib_per_sec: f64,
    pub avg_chunk_bytes: f64,
    /// The percentiles at the end of the window. They cover every chunk since the stream was
    /// built, the warm-up included: the transport's histogram can't be reset.
    pub p50: Option<Duration>,
    pub p99: Option<Duration>,
}

/// Watches a run until every point pushed is resolved and no producer is left, or `deadline`.
///
/// `window` is a warm-up and a length, both from `start`: the counters are noted at the end of
/// the warm-up and again a length later.
pub fn supervise(
    stream: &NominalDatasetStream,
    tracker: &Tracker,
    shared: &Shared,
    start: Instant,
    deadline: Instant,
    window: Option<(Duration, Duration)>,
) -> Outcome {
    let mut produce = None;
    let mut window_start: Option<(Duration, Counts)> = None;
    let mut window_end: Option<(Duration, Counts)> = None;
    loop {
        let now = Instant::now();
        let elapsed = now - start;
        let counts = sample(stream, tracker);
        if let Some((warmup, length)) = window {
            if window_start.is_none() && elapsed >= warmup {
                window_start = Some((elapsed, counts));
            }
            if window_end.is_none() && elapsed >= warmup + length {
                window_end = Some((elapsed, counts));
            }
        }
        let active = shared.active.load(Relaxed);
        if active == 0 && produce.is_none() {
            produce = Some(elapsed);
        }
        // Read after `active`: once no producer is left, `pushed` no longer changes.
        let pushed = shared.pushed.load(Relaxed);
        let complete = active == 0 && counts.resolved() >= pushed;
        if complete || now >= deadline {
            let counts = if complete {
                // The time is taken above. The counters that trail the points are read here.
                thread::sleep(TRAILING);
                sample(stream, tracker)
            } else {
                shared.stop.store(true, Relaxed);
                counts
            };
            return Outcome {
                complete,
                pushed,
                producers_blocked: active,
                counts,
                wall: elapsed,
                produce,
                window: match (window_start, window_end) {
                    (Some((from, start)), Some((to, end))) => Some((to - from, start, end)),
                    _ => None,
                },
                settles: shared.settles.load(Relaxed),
                settle: Duration::from_nanos(shared.settle_ns.load(Relaxed)),
            };
        }
        thread::sleep(POLL);
    }
}

/// Drops the stream of a run that was answered in full, and says how long the drop took, or
/// `None` if it had not returned a second after `deadline`.
pub fn drop_stream(stream: Arc<NominalDatasetStream>, deadline: Instant) -> Option<Duration> {
    let (done, wait) = mpsc::channel();
    let started = Instant::now();
    thread::spawn(move || {
        drop(stream);
        let _ = done.send(());
    });
    let patience = deadline.saturating_duration_since(started) + Duration::from_secs(1);
    wait.recv_timeout(patience).ok().map(|()| started.elapsed())
}

/// Prints what is known of a run that did not finish, and ends the process: its producers may
/// be blocked in `enqueue`, and dropping its stream would wait without a limit.
pub fn exit_incomplete(what: &str, outcome: &Outcome, tracker: &Tracker, max_run: Duration) -> ! {
    println!(
        "  !! INCOMPLETE ({what}): after {:.1} s (--max-run-secs {}), {} of {} points pushed are \
         not answered: {} accepted, {} dropped, {} refused before sending; {} producer(s) still \
         blocked; {} reconnects, {} stream errors",
        outcome.wall.as_secs_f64(),
        max_run.as_secs(),
        outcome.unresolved(),
        outcome.pushed,
        outcome.counts.points_acked,
        outcome.counts.points_dropped,
        outcome.counts.points_refused,
        outcome.producers_blocked,
        outcome.counts.reconnects,
        outcome.counts.stream_errors,
    );
    print_errors(what, tracker);
    std::process::exit(EXIT_INCOMPLETE);
}

pub fn print_errors(what: &str, tracker: &Tracker) {
    for text in tracker.texts() {
        println!("  !! error ({what}): {text}");
    }
}

fn millis(duration: Option<Duration>) -> Option<f64> {
    duration.map(|d| d.as_secs_f64() * 1000.0)
}

/// `1.2` for a latency, `-` for none.
pub fn millis_cell(duration: Option<Duration>) -> String {
    millis(duration).map_or_else(|| "-".to_string(), |ms| format!("{ms:.1}"))
}

/// The CSV row of a live run: the stream's configuration and everything measured. The caller
/// adds what describes its workload.
pub fn outcome_row(
    args: &Args,
    mode: &str,
    key: String,
    config: &StreamConfig,
    outcome: &Outcome,
    tracker: &Tracker,
) -> Row {
    let mut row = Row::default();
    row.set("label", &args.label)
        .set("mode", mode)
        .set("key", key)
        .set("status", outcome.status())
        .set("seed", args.seed)
        .set("transport", config.transport.as_str())
        .set("compression", config.compression_name())
        .set("pool_size", config.pool_size)
        .set("window", config.window)
        .set("chunk_bytes", config.chunk_bytes)
        .set("byte_budget_bytes", config.byte_budget)
        .set("max_request_delay_ms", config.max_request_delay.as_millis())
        .set("max_points_per_record", config.buffer_points)
        .set("max_run_secs", args.max_run_secs)
        .set("points_pushed", outcome.pushed)
        .set("points_acked", outcome.counts.points_acked)
        .set("points_dropped", outcome.counts.points_dropped)
        .set("points_refused_before_send", outcome.counts.points_refused)
        .set("points_rejected_total", outcome.counts.rejected())
        .set("points_unresolved", outcome.unresolved())
        .set("bytes_acked", outcome.counts.bytes_acked)
        .set("bytes_per_point", decimal(outcome.bytes_per_point(), 3))
        .set("messages_sent", outcome.counts.messages_sent)
        .set("messages_acked", outcome.counts.messages_acked)
        .set("messages_rejected", outcome.counts.messages_rejected)
        .set("messages_replayed", outcome.counts.messages_replayed)
        .set("reconnects", outcome.counts.reconnects)
        .set(
            "stream_errors",
            outcome.counts.stream_errors.max(tracker.stream_errors()),
        )
        .set("listener_events", tracker.total_events())
        .set_some(
            "ack_p50_ms",
            millis(outcome.counts.p50).map(|ms| decimal(ms, 2)),
        )
        .set_some(
            "ack_p99_ms",
            millis(outcome.counts.p99).map(|ms| decimal(ms, 2)),
        )
        .set("wall_secs", decimal(outcome.wall.as_secs_f64(), 4))
        .set_some(
            "produce_secs",
            outcome.produce.map(|d| decimal(d.as_secs_f64(), 4)),
        )
        .set_some(
            "drain_secs",
            outcome.drain().map(|d| decimal(d.as_secs_f64(), 4)),
        )
        .set("settle_secs", decimal(outcome.settle.as_secs_f64(), 4))
        .set("settles", outcome.settles)
        .set("pts_per_sec", decimal(outcome.pts_per_sec(), 1))
        .set("mib_per_sec", decimal(outcome.mib_per_sec(), 3))
        .set("avg_chunk_bytes", decimal(outcome.avg_chunk_bytes(), 1))
        .set("errors", tracker.texts().join(" | "));
    if let Some(window) = outcome.window_rates() {
        row.set("window_secs", decimal(window.secs, 4))
            .set("window_points_acked", window.points)
            .set("window_pts_per_sec", decimal(window.pts_per_sec, 1))
            .set("window_mib_per_sec", decimal(window.mib_per_sec, 3))
            .set("window_avg_chunk_bytes", decimal(window.avg_chunk_bytes, 1));
    }
    row
}

/// The stream of a single-shot run of `profile`, from the flags.
pub fn single_shot_config(args: &Args, profile: Profile) -> StreamConfig {
    // As in the reference's `run_live_one`.
    let default_delay_ms = if matches!(profile, Profile::TinyChunks) {
        LIVE_TINY_CHUNKS_REQUEST_DELAY_MS
    } else {
        LIVE_REQUEST_DELAY_MS
    };
    StreamConfig {
        transport: args.transport,
        compression: args.compression,
        pool_size: args.pool_size,
        window: args.window,
        chunk_bytes: args.chunk_bytes,
        byte_budget: args.byte_budget_bytes(LIVE_BYTE_BUDGET_MIB),
        max_request_delay: args.max_request_delay(default_delay_ms),
        buffer_points: args.buffer_points(args.pool_size),
    }
}

/// Pushes `entries` in order, as the reference does, except that it waits for the stream to be
/// done with everything pushed so far before it pushes a channel with a type other than the one
/// it last pushed it with.
fn push_entries(
    stream: &NominalDatasetStream,
    tracker: &Tracker,
    shared: &Shared,
    entries: Vec<(ChannelDescriptor, PointsType)>,
) {
    let mut types: HashMap<ChannelDescriptor, u8> = HashMap::new();
    for (descriptor, points) in entries {
        let count = points_in(&points) as u64;
        let point_type = type_of(&points);
        if types
            .get(&descriptor)
            .is_some_and(|seen| *seen != point_type)
        {
            let settling = Instant::now();
            let pushed = shared.pushed.load(Relaxed);
            while sample(stream, tracker).resolved() < pushed {
                if shared.stop.load(Relaxed) {
                    return;
                }
                thread::sleep(POLL);
            }
            shared.settles.fetch_add(1, Relaxed);
            shared
                .settle_ns
                .fetch_add(settling.elapsed().as_nanos() as u64, Relaxed);
            types.clear();
        }
        types.insert(descriptor.clone(), point_type);
        stream.enqueue(&descriptor, points);
        shared.pushed.fetch_add(count, Relaxed);
    }
}

fn print_header() {
    // The reference's columns, then this harness's own.
    println!(
        "{:<22} {:<7} {:>8} {:>8} {:>10} {:>8} {:>7} {:>9} {:>5} {:>4} {:>7} {:>7} {:>4}  {:>8} {:>7} {:>7} {:>7} {:>7} status",
        "profile",
        "mode",
        "acked",
        "rej",
        "bytes_ack",
        "B/pt",
        "MiB/s",
        "pts/s",
        "chnk",
        "rcnn",
        "p50ms",
        "p99ms",
        "errs",
        "pushed",
        "drop",
        "cli",
        "wall_s",
        "settles"
    );
}

fn print_row(profile: Profile, config: &StreamConfig, outcome: &Outcome, tracker: &Tracker) {
    let counts = &outcome.counts;
    let v2 = config.transport == Transport::V2Grpc;
    println!(
        "{:<22} {:<7} {:>8} {:>8} {:>10} {:>8.2} {:>7.2} {:>9.0} {:>5} {:>4} {:>7} {:>7} {:>4}  {:>8} {:>7} {:>7} {:>7.2} {:>7} {}",
        profile.name(),
        config.mode_name(),
        counts.points_acked,
        counts.rejected(),
        counts.bytes_acked,
        outcome.bytes_per_point(),
        outcome.mib_per_sec(),
        outcome.pts_per_sec(),
        counts.messages_acked,
        if v2 { counts.reconnects.to_string() } else { "-".to_string() },
        millis_cell(counts.p50),
        millis_cell(counts.p99),
        tracker.total_events(),
        outcome.pushed,
        counts.points_dropped,
        counts.points_refused,
        outcome.wall.as_secs_f64(),
        outcome.settles,
        outcome.status(),
    );
}

/// One single-shot run. Returns whether it was clean: everything pushed was accepted and
/// nothing was reported.
fn run_one(
    args: &Args,
    env: &LiveEnv,
    runtime: &tokio::runtime::Runtime,
    csv: &Sink,
    profile: Profile,
) -> Result<bool, String> {
    let config = single_shot_config(args, profile);
    let entries = generate_entries(profile, args.points, args.seed);
    let generated = count_points(&entries);
    let checksum = entries_checksum(&entries);
    let tracker = Arc::new(Tracker::default());

    // As in the reference, the clock starts before the stream is built.
    let start = Instant::now();
    let deadline = start + args.max_run();
    let stream = Arc::new(config.build(env, runtime, &tracker, args.log.as_deref())?);
    let shared = Shared::new(1);
    let producer = {
        let (stream, tracker, shared) = (stream.clone(), tracker.clone(), shared.clone());
        thread::spawn(move || {
            push_entries(&stream, &tracker, &shared, entries);
            shared.active.fetch_sub(1, Relaxed);
        })
    };
    let outcome = supervise(&stream, &tracker, &shared, start, deadline, None);

    print_row(profile, &config, &outcome, &tracker);
    let mut row = outcome_row(
        args,
        "live",
        format!(
            "live/{}/{}/k={}/w={}/s={}/points={}/seed={}",
            profile.name(),
            config.mode_name(),
            config.pool_size,
            config.window,
            config.chunk_bytes,
            args.points,
            args.seed
        ),
        &config,
        &outcome,
        &tracker,
    );
    row.set("profile", profile.name())
        .set("points_requested", args.points)
        .set("points", generated)
        .set("checksum", format!("{checksum:016x}"));
    csv.write(&row)?;
    if !outcome.complete {
        exit_incomplete(profile.name(), &outcome, &tracker, args.max_run());
    }
    print_errors(profile.name(), &tracker);
    if outcome.pushed != generated as u64 {
        println!(
            "  !! {}: {} points generated but {} pushed",
            profile.name(),
            generated,
            outcome.pushed
        );
    }

    producer
        .join()
        .map_err(|_| "the producer thread panicked".to_string())?;
    if drop_stream(stream, deadline).is_none() {
        println!(
            "  !! INCOMPLETE ({}): everything was answered, but dropping the stream did not return",
            profile.name()
        );
        std::process::exit(EXIT_INCOMPLETE);
    }
    Ok(outcome.counts.points_acked == generated as u64
        && outcome.counts.rejected() == 0
        && tracker.total_events() == 0)
}

pub fn run(args: &Args, env: &LiveEnv, csv: &Sink) -> Result<ExitCode, String> {
    // Declared before any stream, which must be dropped first.
    let runtime = runtime()?;
    let profiles = selected_profiles(&args.profile);
    println!(
        "experiment 3: live single-shot runs to {}, --points {} --seed {}, --max-run-secs {}",
        env.api_url, args.points, args.seed, args.max_run_secs
    );
    if let Some(first) = profiles.first() {
        println!("stream: {}", single_shot_config(args, *first).describe());
    }
    println!(
        "rej = drop + cli: points dropped after their chunk was built, and points the client \
         refused before sending. Rates are accepted points and bytes over wall_s, which runs \
         from before the stream is built until everything pushed is answered."
    );
    println!();
    print_header();
    let mut clean = 0;
    for &profile in &profiles {
        if run_one(args, env, &runtime, csv, profile)? {
            clean += 1;
        }
    }
    println!();
    println!(
        "{clean} of {} profiles clean (everything accepted, nothing reported)",
        profiles.len()
    );
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_of<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name| {
            vars.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        }
    }

    const RID: &str = "ri.catalog.main.dataset.11111111-2222-3333-4444-555555555555";

    fn args(flags: &[&str]) -> Args {
        match crate::args::parse(flags.iter().map(|flag| flag.to_string())) {
            Ok(crate::args::Command::Run(args)) => *args,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_single_shot_stream_is_the_references() {
        let args = args(&["--live"]);
        let config = single_shot_config(&args, Profile::NoisySignals);
        assert_eq!(config.mode_name(), "v2-none");
        assert_eq!(config.pool_size, 4);
        assert_eq!(config.window, 4);
        assert_eq!(config.chunk_bytes, 4 * 1024 * 1024);
        assert_eq!(config.byte_budget, 64 * 1024 * 1024);
        assert_eq!(config.max_request_delay, Duration::from_millis(100));
        assert_eq!(config.buffer_points, 250_000);
        // `tiny-chunks` flushes every millisecond, as in the reference.
        let tiny = single_shot_config(&args, Profile::TinyChunks);
        assert_eq!(tiny.max_request_delay, Duration::from_millis(1));

        let args = self::args(&[
            "--live",
            "--compression",
            "zstd",
            "--pool-size",
            "8",
            "--max-request-delay-ms",
            "7",
        ]);
        let config = single_shot_config(&args, Profile::TinyChunks);
        assert_eq!(config.mode_name(), "v2-zstd");
        assert_eq!(config.compression_name(), "zstd");
        assert_eq!(config.max_request_delay, Duration::from_millis(7));
        let v1 = single_shot_config(
            &self::args(&["--live", "--transport", "v1-http"]),
            Profile::BestCase,
        );
        assert_eq!(v1.mode_name(), "v1-http");
    }

    #[test]
    fn the_listener_counts_v1_requests_with_their_points_and_bytes() {
        let entries = generate_entries(Profile::BestCase, 1_000, 42);
        let request = crate::to_v1_request(&entries);
        let tracker = Tracker::default();
        tracker.on_success(&request);
        tracker.on_success(&request);
        assert_eq!(tracker.v1_ok_requests.load(Relaxed), 2);
        assert_eq!(tracker.v1_ok_points.load(Relaxed), 2_000);
        assert_eq!(
            tracker.v1_ok_bytes.load(Relaxed),
            2 * request.encoded_len() as u64
        );
        assert_eq!(tracker.total_events(), 0);
        assert!(tracker.texts().is_empty());

        let error = std::io::Error::other("connection refused");
        tracker.on_error(&error, &request);
        tracker.on_error(&error, &request);
        assert_eq!(tracker.v1_failed_points.load(Relaxed), 2_000);
        assert_eq!(tracker.total_events(), 2);
        assert_eq!(tracker.texts(), ["2x v1: connection refused"]);
    }

    #[test]
    fn the_listener_counts_v2_events_and_keeps_each_text_once() {
        use nominal_streaming::write_stream::WriteStreamError;

        let tracker = Tracker::default();
        let rejected = WriteStreamError::Rejected("code=8 RESOURCE_EXHAUSTED".to_string());
        let channels = [
            (ChannelDescriptor::new("a"), 240),
            (ChannelDescriptor::new("b"), 11),
        ];
        for _ in 0..2 {
            tracker.on_write_stream_event(&WriteStreamEvent::PointsDropped {
                error: &rejected,
                channels: &channels,
            });
        }
        tracker.on_write_stream_event(&WriteStreamEvent::StreamError {
            stream_index: 3,
            error: &rejected,
        });
        assert_eq!(tracker.total_events(), 3);
        assert_eq!(tracker.stream_errors(), 1);
        assert_eq!(tracker.dropped_points.load(Relaxed), 502);
        let texts = tracker.texts();
        assert_eq!(texts.len(), 2, "{texts:?}");
        assert!(texts[0].starts_with("2x v2 points dropped: the server rejected a chunk"));
        assert!(texts[0].contains("RESOURCE_EXHAUSTED"));
        assert!(texts[1].starts_with("1x v2 stream error: "));

        // No more than `MAX_ERROR_TEXTS` distinct texts are kept, and every event is counted.
        for i in 0..100 {
            let error = WriteStreamError::Rejected(format!("reason {i}"));
            tracker.on_write_stream_event(&WriteStreamEvent::StreamError {
                stream_index: 0,
                error: &error,
            });
        }
        assert_eq!(tracker.texts().len(), MAX_ERROR_TEXTS);
        assert_eq!(tracker.total_events(), 103);
    }

    fn counts(points: u64, bytes: u64, messages: u64) -> Counts {
        Counts {
            points_acked: points,
            bytes_acked: bytes,
            messages_acked: messages,
            ..Counts::default()
        }
    }

    fn outcome() -> Outcome {
        Outcome {
            complete: true,
            pushed: 1_000_000,
            producers_blocked: 0,
            counts: Counts {
                points_dropped: 300,
                points_refused: 200,
                p50: Some(Duration::from_micros(123_400)),
                ..counts(999_500, 20 << 20, 10)
            },
            wall: Duration::from_secs(8),
            produce: Some(Duration::from_secs(7)),
            window: Some((
                Duration::from_secs(5),
                counts(200_000, 4 << 20, 2),
                counts(700_000, 14 << 20, 7),
            )),
            settles: 2,
            settle: Duration::from_millis(250),
        }
    }

    #[test]
    fn rates_are_over_the_run_and_over_the_window() {
        let outcome = outcome();
        assert_eq!(outcome.counts.resolved(), 1_000_000);
        assert_eq!(outcome.counts.rejected(), 500);
        assert_eq!(outcome.unresolved(), 0);
        assert_eq!(outcome.status(), "rejected");
        assert_eq!(outcome.drain(), Some(Duration::from_secs(1)));
        // The whole run, drain included: the reference's rate.
        assert_eq!(outcome.pts_per_sec(), 999_500.0 / 8.0);
        assert_eq!(outcome.mib_per_sec(), 2.5);
        assert_eq!(outcome.avg_chunk_bytes(), (2 << 20) as f64);
        // The window: the difference of the counters at its ends.
        let window = outcome.window_rates().unwrap();
        assert_eq!(window.points, 500_000);
        assert_eq!(window.pts_per_sec, 100_000.0);
        assert_eq!(window.mib_per_sec, 2.0);
        assert_eq!(window.avg_chunk_bytes, (2 << 20) as f64);

        let clean = Outcome {
            counts: counts(1_000_000, 1, 1),
            ..outcome.clone()
        };
        assert_eq!(clean.status(), "ok");
        let incomplete = Outcome {
            complete: false,
            counts: counts(400_000, 1, 1),
            window: None,
            ..outcome
        };
        assert_eq!(incomplete.status(), "INCOMPLETE");
        assert_eq!(incomplete.unresolved(), 600_000);
        assert!(incomplete.window_rates().is_none());
    }

    #[test]
    fn a_live_row_has_the_configuration_and_everything_measured() {
        let args = args(&["--live", "--label", "ours", "--max-run-secs", "30"]);
        let config = single_shot_config(&args, Profile::NoisySignals);
        let tracker = Tracker::default();
        let row = outcome_row(
            &args,
            "live",
            "a-key".to_string(),
            &config,
            &outcome(),
            &tracker,
        );
        for (column, value) in [
            ("label", "ours"),
            ("mode", "live"),
            ("key", "a-key"),
            ("status", "rejected"),
            ("transport", "v2-grpc"),
            ("compression", "none"),
            ("pool_size", "4"),
            ("window", "4"),
            ("chunk_bytes", "4194304"),
            ("byte_budget_bytes", "67108864"),
            ("max_request_delay_ms", "100"),
            ("max_points_per_record", "250000"),
            ("max_run_secs", "30"),
            ("points_pushed", "1000000"),
            ("points_acked", "999500"),
            ("points_dropped", "300"),
            ("points_refused_before_send", "200"),
            ("points_rejected_total", "500"),
            ("points_unresolved", "0"),
            ("messages_acked", "10"),
            ("ack_p50_ms", "123.40"),
            ("wall_secs", "8.0000"),
            ("produce_secs", "7.0000"),
            ("drain_secs", "1.0000"),
            ("settles", "2"),
            ("pts_per_sec", "124937.5"),
            ("mib_per_sec", "2.500"),
            ("window_secs", "5.0000"),
            ("window_points_acked", "500000"),
            ("window_pts_per_sec", "100000.0"),
            ("window_mib_per_sec", "2.000"),
        ] {
            assert_eq!(row.get(column), Some(value), "{column}");
        }
        // No latency, no cell.
        assert_eq!(row.get("ack_p99_ms"), None);
        assert_eq!(millis_cell(None), "-");
        assert_eq!(millis_cell(Some(Duration::from_micros(1_300))), "1.3");
    }

    #[test]
    fn live_modes_refuse_to_run_without_an_explicit_api_url() {
        let error = live_env(&env_of(&[
            ("NOMINAL_TOKEN", "not-a-real-token"),
            ("NOMINAL_DATASET_RID", RID),
        ]))
        .unwrap_err();
        assert!(error.contains("NOMINAL_API_URL is not set"), "{error}");
        assert!(error.contains("never falls back to the production API"));

        // Set but empty is not set.
        let error = live_env(&env_of(&[
            ("NOMINAL_API_URL", "  "),
            ("NOMINAL_TOKEN", "not-a-real-token"),
            ("NOMINAL_DATASET_RID", RID),
        ]))
        .unwrap_err();
        assert!(error.contains("NOMINAL_API_URL is not set"), "{error}");
    }

    #[test]
    fn the_environment_is_read_and_never_echoed() {
        let env = live_env(&env_of(&[
            ("NOMINAL_API_URL", "http://127.0.0.1:9"),
            ("NOMINAL_TOKEN", "not-a-real-token"),
            ("NOMINAL_DATASET_RID", RID),
        ]))
        .unwrap();
        assert_eq!(env.api_url, "http://127.0.0.1:9");
        let debug = format!("{env:?}");
        assert!(!debug.contains("not-a-real-token"), "{debug}");
        assert!(!debug.contains(RID), "{debug}");

        let error = live_env(&env_of(&[
            ("NOMINAL_API_URL", "http://127.0.0.1:9"),
            ("NOMINAL_DATASET_RID", RID),
        ]))
        .unwrap_err();
        assert!(error.contains("NOMINAL_TOKEN must be set"), "{error}");

        let error = live_env(&env_of(&[
            ("NOMINAL_API_URL", "http://127.0.0.1:9"),
            ("NOMINAL_TOKEN", "not-a-real-token"),
            ("NOMINAL_DATASET_RID", "not a rid"),
        ]))
        .unwrap_err();
        assert!(
            error.contains("NOMINAL_DATASET_RID is not a valid"),
            "{error}"
        );
        assert!(!error.contains("not a rid"), "{error}");
    }
}
