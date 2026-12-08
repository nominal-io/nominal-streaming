//! What a run reports: the listener that counts what the stream delivered, a row a second, the
//! CSV file, and the summary.

use std::error::Error;
use std::fs::File;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use nominal_streaming::api::tonic::io::nominal::scout::api::proto::Series;
use nominal_streaming::listener::NominalStreamListener;
use nominal_streaming::listener::WriteStreamEvent;
use nominal_streaming::prelude::*;
use nominal_streaming::write_stream::WriteStreamMetricsSnapshot;
use prost::Message;

use crate::args::Config;
use crate::args::Target;
use crate::load::WorkerStats;
use crate::load::BLOCKED_AFTER;
use crate::load::BLOCKED_PER_POINT;
use crate::load::MAX_LAG;
use crate::profiles::Plan;

const INTERVAL: Duration = Duration::from_secs(1);
/// The last row covers whatever time is left, unless that is too short to work out a rate.
const SHORTEST_ROW: Duration = Duration::from_millis(10);
const MAX_DISTINCT_ERRORS: usize = 8;
const MAX_ERROR_CHARS: usize = 240;

const CSV_HEADER: &str = "elapsed_s,phase,points_pushed,pushed_per_s,target_per_s,\
    points_delivered,delivered_per_s,bytes_delivered,delivered_bytes_per_s,points_lost,\
    backlog_points,push_blocked_ms,push_blocked_calls,push_longest_ms,push_time_share,\
    generate_time_share,schedule_forgiven_ms,cpu_percent,rss_bytes,v1_requests,\
    v1_failed_requests,v2_points_sent,v2_bytes_sent,v2_messages_sent,v2_messages_acked,\
    v2_in_flight_messages,v2_in_flight_bytes,v2_ack_latency_p50_ms,v2_ack_latency_p99_ms,\
    v2_reconnects,v2_stream_errors,v2_replayed_messages,v2_rejected_messages,v2_dropped_points,\
    v2_client_rejected_points";

/// Counts what the stream did with the requests it built. On the v1 transport this is the only
/// view of delivery there is: a request the consumer took counts as delivered, a failed one as
/// lost. The v2 transport reports its own counters, and only its errors come through here.
#[derive(Debug, Default)]
pub struct Listener {
    delivered_points: AtomicU64,
    delivered_bytes: AtomicU64,
    delivered_requests: AtomicU64,
    failed_points: AtomicU64,
    failed_requests: AtomicU64,
    /// The first few distinct error messages, with how often each was seen.
    errors: Mutex<Vec<(String, u64)>>,
}

impl Listener {
    pub fn errors(&self) -> Vec<(String, u64)> {
        self.errors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn note(&self, message: String) {
        let message: String = message.chars().take(MAX_ERROR_CHARS).collect();
        let mut errors = self.errors.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, count)) = errors.iter_mut().find(|(seen, _)| *seen == message) {
            *count += 1;
        } else if errors.len() < MAX_DISTINCT_ERRORS {
            errors.push((message, 1));
        }
    }
}

impl NominalStreamListener for Listener {
    fn on_error(&self, error: &dyn Error, request: &WriteRequestNominal) {
        self.failed_points.fetch_add(points_in(request), Relaxed);
        self.failed_requests.fetch_add(1, Relaxed);
        self.note(format!("request failed: {error}"));
    }

    fn on_success(&self, request: &WriteRequestNominal) {
        self.delivered_points.fetch_add(points_in(request), Relaxed);
        // The size of the request as protobuf, before the v1 transport compresses it.
        self.delivered_bytes
            .fetch_add(request.encoded_len() as u64, Relaxed);
        self.delivered_requests.fetch_add(1, Relaxed);
    }

    fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
        match event {
            WriteStreamEvent::PointsDropped { error, .. } => {
                self.note(format!("points dropped: {error}"))
            }
            WriteStreamEvent::StreamError { error, .. } => {
                self.note(format!("stream error: {error}"))
            }
            _ => {}
        }
    }
}

fn points_in(request: &WriteRequestNominal) -> u64 {
    let points = |series: &Series| -> Option<usize> {
        match series.points.as_ref()?.points_type.as_ref()? {
            PointsType::DoublePoints(points) => Some(points.points.len()),
            PointsType::StringPoints(points) => Some(points.points.len()),
            PointsType::IntegerPoints(points) => Some(points.points.len()),
            PointsType::Uint64Points(points) => Some(points.points.len()),
            PointsType::StructPoints(points) => Some(points.points.len()),
            PointsType::ArrayPoints(points) => match points.array_type.as_ref()? {
                ArrayType::DoubleArrayPoints(points) => Some(points.points.len()),
                ArrayType::StringArrayPoints(points) => Some(points.points.len()),
            },
        }
    };
    request
        .series
        .iter()
        .map(|series| points(series).unwrap_or(0) as u64)
        .sum()
}

/// What the run was doing in the time a row covers, shown on each row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    /// Pushing.
    Run = 0,
    /// Paused before a type change, until the stream has sent what it holds.
    Settle = 1,
    /// Pushing is over. Waiting for the last points to be answered.
    Drain = 2,
}

impl Phase {
    pub fn store(self, shared: &AtomicU8) {
        shared.store(self as u8, Relaxed);
    }

    fn load(shared: &AtomicU8) -> Self {
        match shared.load(Relaxed) {
            0 => Phase::Run,
            1 => Phase::Settle,
            _ => Phase::Drain,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Phase::Run => "run",
            Phase::Settle => "settle",
            Phase::Drain => "drain",
        }
    }
}

/// Every counter at one moment. Counters are totals since the start of the run.
#[derive(Debug, Clone, Default)]
pub struct Sample {
    /// Time since the run started.
    pub at: Duration,
    pub pushed: u64,
    pub push_ns: u64,
    pub generate_ns: u64,
    pub blocked_ns: u64,
    pub blocked_calls: u64,
    pub forgiven_ns: u64,
    /// Points the target took: in requests that succeeded on v1, acknowledged on v2.
    pub delivered: u64,
    /// Their encoded size, before compression.
    pub delivered_bytes: u64,
    /// Points that will not arrive: in failed requests on v1, dropped or refused on v2.
    pub lost: u64,
    /// v1 only.
    pub requests: u64,
    pub failed_requests: u64,
    /// v2 only.
    pub v2: Option<WriteStreamMetricsSnapshot>,
}

impl Sample {
    /// Points pushed that have no answer yet: in a writer, buffered, queued or in flight.
    pub fn backlog(&self) -> u64 {
        self.pushed.saturating_sub(self.delivered + self.lost)
    }
}

/// Reads the counters of a run.
pub struct Sampler<'a> {
    pub stream: &'a NominalDatasetStream,
    pub workers: &'a [WorkerStats],
    pub listener: &'a Listener,
    pub started: Instant,
}

impl Sampler<'_> {
    pub fn sample(&self) -> Sample {
        let total = |counter: fn(&WorkerStats) -> &AtomicU64| -> u64 {
            self.workers
                .iter()
                .map(|worker| counter(worker).load(Relaxed))
                .sum()
        };
        // Pushed is read first, so a point is never counted as delivered before it is counted
        // as pushed.
        let pushed = total(|worker| &worker.points);
        let listener = self.listener;
        let v2 = self.stream.write_stream_metrics();
        let (delivered, delivered_bytes, lost) = match &v2 {
            Some(v2) => (
                v2.points_acked,
                v2.bytes_acked,
                v2.dropped_points + v2.client_rejected_points,
            ),
            None => (
                listener.delivered_points.load(Relaxed),
                listener.delivered_bytes.load(Relaxed),
                listener.failed_points.load(Relaxed),
            ),
        };
        Sample {
            at: self.started.elapsed(),
            pushed,
            push_ns: total(|worker| &worker.push_ns),
            generate_ns: total(|worker| &worker.generate_ns),
            blocked_ns: total(|worker| &worker.blocked_ns),
            blocked_calls: total(|worker| &worker.blocked_calls),
            forgiven_ns: total(|worker| &worker.forgiven_ns),
            delivered,
            delivered_bytes,
            lost,
            requests: listener.delivered_requests.load(Relaxed),
            failed_requests: listener.failed_requests.load(Relaxed),
            v2,
        }
    }

    /// Waits until every point pushed so far has been delivered or lost. Call it when nothing
    /// is pushing. Returns how long it took, and false if it gave up at `timeout`.
    pub fn wait_until_answered(&self, timeout: Option<Duration>) -> (Duration, bool) {
        let start = Instant::now();
        loop {
            let answered = self.sample().backlog() == 0;
            let waited = start.elapsed();
            if answered || timeout.is_some_and(|timeout| waited >= timeout) {
                return (waited, answered);
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

/// CPU time used and memory held by this process.
#[derive(Debug, Clone, Copy, PartialEq)]
struct ProcessUsage {
    cpu: Duration,
    rss_bytes: u64,
}

/// Reads `/proc` on Linux and asks `ps` on other Unix systems. `None` where neither works.
fn process_usage() -> Option<ProcessUsage> {
    if cfg!(target_os = "linux") {
        let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        Some(ProcessUsage {
            cpu: parse_proc_stat(&stat)?,
            rss_bytes: parse_proc_status(&status)?,
        })
    } else if cfg!(unix) {
        let pid = std::process::id().to_string();
        let output = Command::new("ps")
            .args(["-o", "time=", "-o", "rss=", "-p", &pid])
            .output()
            .ok()?;
        parse_ps(std::str::from_utf8(&output.stdout).ok()?)
    } else {
        None
    }
}

/// CPU time from `/proc/<pid>/stat`: fields 14 and 15, user and system time in clock ticks.
/// The command name, field 2, may hold spaces, so fields are counted from its closing
/// parenthesis. Linux reports 100 ticks a second on every common configuration.
fn parse_proc_stat(stat: &str) -> Option<Duration> {
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    let user: u64 = fields.nth(11)?.parse().ok()?;
    let system: u64 = fields.next()?.parse().ok()?;
    Some(Duration::from_millis((user + system) * 10))
}

/// Resident memory from the `VmRSS` line of `/proc/<pid>/status`, which is in kB.
fn parse_proc_status(status: &str) -> Option<u64> {
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kilobytes: u64 = line.split_whitespace().next()?.parse().ok()?;
    Some(kilobytes * 1024)
}

/// The output of `ps -o time= -o rss=`: CPU time as `[days-][hours:]minutes:seconds`, and
/// resident memory in KiB.
fn parse_ps(output: &str) -> Option<ProcessUsage> {
    let mut fields = output.split_whitespace();
    let time = fields.next()?;
    let (days, clock) = match time.split_once('-') {
        Some((days, clock)) => (days.parse::<f64>().ok()?, clock),
        None => (0.0, time),
    };
    let mut seconds = 0.0;
    for part in clock.split(':') {
        seconds = seconds * 60.0 + part.parse::<f64>().ok()?;
    }
    let kibibytes: u64 = fields.next()?.parse().ok()?;
    Some(ProcessUsage {
        cpu: Duration::try_from_secs_f64(days * 86_400.0 + seconds).ok()?,
        rss_bytes: kibibytes * 1024,
    })
}

/// The largest values the reporter saw, for the summary. It looks once a second, so a peak
/// between two looks is missed.
#[derive(Debug, Default)]
pub struct Peaks {
    pub backlog: u64,
    pub in_flight_messages: u64,
    pub in_flight_bytes: u64,
    pub longest_push: Duration,
    pub rss_bytes: Option<u64>,
    /// CPU time used between the reporter's first and last look, and the time between them.
    pub cpu: Option<(Duration, Duration)>,
}

pub fn create_csv(path: &Path) -> Result<BufWriter<File>, String> {
    let mut csv = File::create(path)
        .map(BufWriter::new)
        .map_err(|e| format!("can't create {}: {e}", path.display()))?;
    writeln!(csv, "{CSV_HEADER}").map_err(|e| format!("can't write {}: {e}", path.display()))?;
    Ok(csv)
}

/// Prints a row a second until told to stop.
pub struct Reporter<'a> {
    pub sampler: &'a Sampler<'a>,
    pub phase: &'a AtomicU8,
    pub target_rate: Option<f64>,
    pub csv: Option<BufWriter<File>>,
}

impl Reporter<'_> {
    /// Runs until `stop` is dropped, then prints a last row.
    pub fn run(mut self, stop: Receiver<()>) -> Peaks {
        let mut peaks = Peaks::default();
        let mut previous = Sample::default();
        let first_usage = process_usage().map(|usage| (Instant::now(), usage));
        let mut previous_usage = first_usage;
        for tick in 1u32.. {
            let next = self.sampler.started + INTERVAL * tick;
            let wait = next.saturating_duration_since(Instant::now());
            let stopping = !matches!(stop.recv_timeout(wait), Err(RecvTimeoutError::Timeout));

            let sample = self.sampler.sample();
            let usage = process_usage().map(|usage| (Instant::now(), usage));
            let longest_push = Duration::from_nanos(
                self.sampler
                    .workers
                    .iter()
                    .map(|worker| worker.longest_push_ns.swap(0, Relaxed))
                    .max()
                    .unwrap_or(0),
            );
            peaks.backlog = peaks.backlog.max(sample.backlog());
            peaks.longest_push = peaks.longest_push.max(longest_push);
            if let Some(v2) = &sample.v2 {
                peaks.in_flight_messages = peaks.in_flight_messages.max(v2.in_flight_messages);
                peaks.in_flight_bytes = peaks.in_flight_bytes.max(v2.in_flight_bytes);
            }
            if let Some((at, usage)) = usage {
                peaks.rss_bytes = peaks.rss_bytes.max(Some(usage.rss_bytes));
                peaks.cpu = first_usage
                    .map(|(first_at, first)| (usage.cpu.saturating_sub(first.cpu), at - first_at));
            }

            if !stopping || sample.at.saturating_sub(previous.at) >= SHORTEST_ROW {
                let row = Row {
                    // A row in which points were pushed is a row of the run, even if the run
                    // had paused or ended by the time the row was sampled.
                    phase: match sample.pushed > previous.pushed {
                        true => Phase::Run,
                        false => Phase::load(self.phase),
                    },
                    seconds: sample.at.saturating_sub(previous.at).as_secs_f64(),
                    workers: self.sampler.workers.len(),
                    target_rate: self.target_rate,
                    previous: &previous,
                    sample: &sample,
                    longest_push,
                    cpu_percent: previous_usage.zip(usage).and_then(
                        |((then, before), (now, after))| {
                            let elapsed = now.saturating_duration_since(then).as_secs_f64();
                            (elapsed > 0.0).then(|| {
                                after.cpu.saturating_sub(before.cpu).as_secs_f64() / elapsed * 100.0
                            })
                        },
                    ),
                    rss_bytes: usage.map(|(_, usage)| usage.rss_bytes),
                };
                println!("{}", row.text());
                if let Some(csv) = &mut self.csv {
                    // Flushed row by row, so a run that is interrupted keeps what it measured.
                    if let Err(e) = writeln!(csv, "{}", row.csv()).and_then(|()| csv.flush()) {
                        eprintln!("warning: stopped writing the CSV file: {e}");
                        self.csv = None;
                    }
                }
                previous = sample;
                previous_usage = usage;
            }
            if stopping {
                break;
            }
        }
        peaks
    }
}

/// One report row: the counters now, and what changed since the previous row.
struct Row<'a> {
    phase: Phase,
    /// The time this row covers.
    seconds: f64,
    workers: usize,
    target_rate: Option<f64>,
    previous: &'a Sample,
    sample: &'a Sample,
    longest_push: Duration,
    cpu_percent: Option<f64>,
    rss_bytes: Option<u64>,
}

impl Row<'_> {
    fn per_second(&self, counter: fn(&Sample) -> u64) -> f64 {
        counter(self.sample).saturating_sub(counter(self.previous)) as f64 / self.seconds
    }

    /// The share of the writer threads' time that went into `counter`, which is in nanoseconds.
    fn share(&self, counter: fn(&Sample) -> u64) -> f64 {
        self.per_second(counter) / 1e9 / self.workers as f64
    }

    fn blocked_ms(&self) -> f64 {
        (self.sample.blocked_ns - self.previous.blocked_ns) as f64 / 1e6
    }

    fn text(&self) -> String {
        let sample = self.sample;
        let pushed_per_s = self.per_second(|s| s.pushed);
        let of_target = match self.target_rate {
            Some(target) if self.phase == Phase::Run => {
                format!(" ({:.1}%)", pushed_per_s / target * 100.0)
            }
            _ => String::new(),
        };
        let delivered = if sample.v2.is_some() {
            "acked"
        } else {
            "delivered"
        };
        let mut text = format!(
            "[{:>6.1}s {:<6}] pushed {} at {}/s{of_target} | push blocked {:.0} ms, {:.1}% busy | \
             {delivered} {}/s {}/s, backlog {}, lost {}",
            sample.at.as_secs_f64(),
            self.phase.name(),
            group(sample.pushed),
            group_f(pushed_per_s),
            self.blocked_ms(),
            self.share(|s| s.push_ns) * 100.0,
            group_f(self.per_second(|s| s.delivered)),
            bytes(self.per_second(|s| s.delivered_bytes) as u64),
            group(sample.backlog()),
            group(sample.lost),
        );
        if let (Some(cpu), Some(rss)) = (self.cpu_percent, self.rss_bytes) {
            text.push_str(&format!(" | cpu {cpu:.0}%, rss {}", bytes(rss)));
        }
        if let Some(v2) = &sample.v2 {
            // `in_flight_messages` counts schema declarations as well as chunks. The other
            // message counters count chunks only, and `rejected_messages` counts every chunk
            // the transport dropped, whatever the reason.
            text.push_str(&format!(
                "\n{:16}v2 in flight {} msgs, budget held {} | ack p50 {} p99 {} | reconnects {}, \
                 stream errors {}, replayed {} chunks | dropped {} chunks ({} pts), refused \
                 before sending {} pts",
                "",
                v2.in_flight_messages,
                bytes(v2.in_flight_bytes),
                latency(v2.ack_latency_p50),
                latency(v2.ack_latency_p99),
                v2.reconnects,
                v2.stream_errors,
                v2.replayed_messages,
                v2.rejected_messages,
                group(v2.dropped_points),
                group(v2.client_rejected_points),
            ));
        }
        text
    }

    fn csv(&self) -> String {
        let sample = self.sample;
        let optional = |value: Option<String>| value.unwrap_or_default();
        let millis = |latency: Option<Duration>| {
            optional(latency.map(|latency| format!("{:.3}", latency.as_secs_f64() * 1e3)))
        };
        let v1 = |value: u64| optional(sample.v2.is_none().then(|| value.to_string()));
        let v2 = |counter: fn(&WriteStreamMetricsSnapshot) -> u64| {
            optional(sample.v2.as_ref().map(|v2| counter(v2).to_string()))
        };
        [
            format!("{:.3}", sample.at.as_secs_f64()),
            self.phase.name().to_string(),
            sample.pushed.to_string(),
            format!("{:.1}", self.per_second(|s| s.pushed)),
            optional(self.target_rate.map(|rate| format!("{rate:.1}"))),
            sample.delivered.to_string(),
            format!("{:.1}", self.per_second(|s| s.delivered)),
            sample.delivered_bytes.to_string(),
            format!("{:.1}", self.per_second(|s| s.delivered_bytes)),
            sample.lost.to_string(),
            sample.backlog().to_string(),
            format!("{:.3}", self.blocked_ms()),
            (sample.blocked_calls - self.previous.blocked_calls).to_string(),
            format!("{:.3}", self.longest_push.as_secs_f64() * 1e3),
            format!("{:.4}", self.share(|s| s.push_ns)),
            format!("{:.4}", self.share(|s| s.generate_ns)),
            format!(
                "{:.3}",
                (sample.forgiven_ns - self.previous.forgiven_ns) as f64 / 1e6
            ),
            optional(self.cpu_percent.map(|cpu| format!("{cpu:.1}"))),
            optional(self.rss_bytes.map(|rss| rss.to_string())),
            v1(sample.requests),
            v1(sample.failed_requests),
            v2(|m| m.points_sent),
            v2(|m| m.bytes_sent),
            v2(|m| m.messages_sent),
            v2(|m| m.messages_acked),
            v2(|m| m.in_flight_messages),
            v2(|m| m.in_flight_bytes),
            millis(sample.v2.as_ref().and_then(|m| m.ack_latency_p50)),
            millis(sample.v2.as_ref().and_then(|m| m.ack_latency_p99)),
            v2(|m| m.reconnects),
            v2(|m| m.stream_errors),
            v2(|m| m.replayed_messages),
            v2(|m| m.rejected_messages),
            v2(|m| m.dropped_points),
            v2(|m| m.client_rejected_points),
        ]
        .join(",")
    }
}

/// `1234567` as `1,234,567`.
fn group(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn group_f(n: f64) -> String {
    group(n.round() as u64)
}

fn bytes(n: u64) -> String {
    const KIB: f64 = 1024.0;
    let n = n as f64;
    if n < KIB {
        format!("{n:.0} B")
    } else if n < KIB * KIB {
        format!("{:.1} KiB", n / KIB)
    } else if n < KIB * KIB * KIB {
        format!("{:.2} MiB", n / (KIB * KIB))
    } else {
        format!("{:.2} GiB", n / (KIB * KIB * KIB))
    }
}

/// The largest acknowledgement latency the library reports: 2^32 microseconds, about 71
/// minutes.
///
/// The last bucket of its histogram is open-ended, so this value stands for every latency from
/// that bucket's start (31/32 of it, about 69 minutes) upwards, and is not an upper bound.
const ACK_LATENCY_CEILING: Duration = Duration::from_micros(1 << 32);

/// An acknowledgement latency. The library reports the upper bound of a histogram bucket,
/// except for the last bucket: see [`ACK_LATENCY_CEILING`].
fn latency(latency: Option<Duration>) -> String {
    match latency {
        Some(latency) if latency >= ACK_LATENCY_CEILING => {
            let start = ACK_LATENCY_CEILING.as_secs_f64() * 31.0 / 32.0;
            format!(">={:.0} min", (start / 60.0).floor())
        }
        Some(latency) => format!("<={:.1} ms", latency.as_secs_f64() * 1e3),
        None => "-".to_string(),
    }
}

fn percent(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        0.0
    } else {
        part as f64 / whole as f64 * 100.0
    }
}

fn utc(timestamp_ns: i64) -> String {
    chrono::DateTime::from_timestamp_nanos(timestamp_ns)
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Prints the settings of the run, so its output says what was measured.
pub fn print_config(config: &Config, plan: &Plan, workers: usize) {
    let opts = &config.opts;
    println!(
        "write_stream_bench: nominal-streaming {} on {}/{}, {}",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH,
        chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    );
    println!("  arguments   {}", config.command_line);
    if let Some(note) = &config.note {
        println!("  note        {note}");
    }
    match &config.target {
        Target::Core { dataset_rid, .. } => println!(
            "  target      core: dataset {dataset_rid} at {}, {} runtime threads",
            opts.base_api_url, config.runtime_threads
        ),
        Target::File(path) => println!("  target      file: {}", path.display()),
        Target::Discard => println!("  target      discard: requests are built and dropped"),
    }
    if opts.transport == Transport::V2Grpc {
        let ws = &opts.write_stream;
        println!(
            "  transport   v2-grpc: {} streams, {} messages in flight per stream, {} chunks, \
             {} budget, compression {}",
            ws.streams,
            ws.max_in_flight_messages,
            bytes(ws.target_chunk_bytes as u64),
            bytes(ws.max_in_flight_bytes as u64),
            format!("{:?}", ws.compression).to_lowercase(),
        );
        println!(
            "              liveness timeout {:?}, reconnect backoff {:?} to {:?}, connect \
             timeout {:?}",
            ws.liveness_timeout,
            ws.reconnect_backoff_initial,
            ws.reconnect_backoff_max,
            ws.connect_timeout,
        );
    } else {
        println!(
            "  transport   v1-http: {} dispatchers, {} buffered requests",
            opts.request_dispatcher_tasks, opts.max_buffered_requests
        );
    }
    println!(
        "  buffering   at most {} points per record, at most {:?} request delay",
        group(opts.max_points_per_record as u64),
        opts.max_request_delay
    );
    println!(
        "  load        profile {}, {} channel{}, {} points per round, seed {}, {workers} writer \
         thread{}",
        config.profile.name,
        group(plan.channels.len() as u64),
        if plan.channels.len() == 1 { "" } else { "s" },
        if plan.points_per_round.fract() == 0.0 {
            group_f(plan.points_per_round)
        } else {
            format!("{:.2}", plan.points_per_round)
        },
        config.seed,
        if workers == 1 { "" } else { "s" },
    );
    match config.rate {
        Some(rate) => println!(
            "              {} points/s, so a round every {:.3} ms",
            group_f(rate),
            plan.round_ns / 1e6
        ),
        None => println!("              as fast as push() allows"),
    }
    let stops: Vec<String> = [
        config.duration.map(|duration| format!("{duration:?}")),
        config
            .points
            .map(|points| format!("{} points", group(points))),
    ]
    .into_iter()
    .flatten()
    .collect();
    println!("              stops after {}", stops.join(" or "));
    println!(
        "              timestamps start at {} and advance {:.3} ms per round",
        utc(config.start_ns),
        plan.round_ns / 1e6
    );
    if plan.flaps {
        println!(
            "  flapping    channels change type every {} rounds, {}",
            group(config.flap_every),
            if config.settle {
                "after the stream has sent what it holds"
            } else {
                "without waiting (--no-settle)"
            }
        );
    }
    if plan.churning > 0 {
        match plan.churn_limit {
            0 => println!(
                "  churn       {} channels, each replaced after every turn, without bound",
                plan.churning
            ),
            limit => println!(
                "  churn       {} channels, each cycling through {} tag values: {} distinct \
                 channels",
                plan.churning,
                group(limit),
                group(limit * plan.churning as u64)
            ),
        }
    }
    if config.extreme_epochs {
        println!("  timestamps  one irregular timestamp in 10,000 is in 1970 or 2200");
    }
    if let Some(hint) = config.profile.hint {
        println!("  hint        {hint}");
    }
    println!();
}

/// Everything the summary needs.
pub struct Summary<'a> {
    pub config: &'a Config,
    pub workers: usize,
    /// From the first push until the last writer was flushed.
    pub pushing: Duration,
    /// How much of that was spent paused for type changes, and how many there were.
    pub settling: Duration,
    pub type_changes: u64,
    /// The counters when pushing stopped, and after the drain.
    pub at_stop: Sample,
    pub at_end: Sample,
    pub drain: Duration,
    /// False if the drain gave up at `--drain-timeout`.
    pub drained: bool,
    /// How long dropping the stream took. `None` if it wasn't dropped.
    pub dropping: Option<Duration>,
    pub checksum: u64,
    pub peaks: Peaks,
    pub errors: Vec<(String, u64)>,
}

impl Summary<'_> {
    pub fn print(&self) {
        let (stop, end) = (&self.at_stop, &self.at_end);
        // The pauses before type changes are not time the load was offered in.
        let pushing = self.pushing.saturating_sub(self.settling).as_secs_f64();
        let until_stop = self.pushing.as_secs_f64();
        let pushed_per_s = end.pushed as f64 / pushing;
        let delivered_per_s = stop.delivered as f64 / until_stop;
        let delivered = if end.v2.is_some() {
            "acked"
        } else {
            "delivered"
        };
        let of_target = self.config.rate.map_or(String::new(), |target| {
            format!(
                ", {:.1}% of the {}/s asked for",
                pushed_per_s / target * 100.0,
                group_f(target)
            )
        });
        let writer_time = (pushing * 1e9 * self.workers as f64).max(1.0);
        let blocked = Duration::from_nanos(end.blocked_ns);

        println!("\n== summary ==");
        println!(
            "pushed      {} points in {pushing:.2} s: {}/s{of_target}",
            group(end.pushed),
            group_f(pushed_per_s),
        );
        println!("            data checksum {:016x}", self.checksum);
        if self.type_changes > 0 {
            println!(
                "            not counting {:.2} s paused before {} type change{}, for the stream \
                 to send what it held",
                self.settling.as_secs_f64(),
                self.type_changes,
                if self.type_changes == 1 { "" } else { "s" },
            );
        }
        if end.forgiven_ns > 0 {
            println!(
                "            gave up {:.2} s of schedule, when more than {MAX_LAG:?} behind",
                end.forgiven_ns as f64 / 1e9
            );
        }
        println!(
            "push()      {:.1}% of writer-thread time in writer calls, {:.1}% generating",
            end.push_ns as f64 / writer_time * 100.0,
            end.generate_ns as f64 / writer_time * 100.0,
        );
        println!(
            "            {} calls blocked (over {BLOCKED_AFTER:?} plus {BLOCKED_PER_POINT:?} per \
             point), {:.3} s in total; the longest call took {:.2} ms",
            group(end.blocked_calls),
            blocked.as_secs_f64(),
            self.peaks.longest_push.as_secs_f64() * 1e3,
        );
        println!(
            "{delivered:<12}{} points, {:.2}% of those pushed; {}, {:.1} B/point",
            group(end.delivered),
            percent(end.delivered, end.pushed),
            bytes(end.delivered_bytes),
            end.delivered_bytes as f64 / end.delivered.max(1) as f64,
        );
        println!(
            "            {}/s while pushing, {}/s counting the drain",
            group_f(delivered_per_s),
            group_f(end.delivered as f64 / (until_stop + self.drain.as_secs_f64())),
        );
        println!(
            "            backlog {} points when pushing stopped, {} at most",
            group(stop.backlog()),
            group(self.peaks.backlog.max(stop.backlog())),
        );
        println!("lost        {}", self.lost());
        match (self.drained, self.dropping) {
            (true, Some(dropping)) => println!(
                "drain       {:.3} s until every point had an answer, then drop took {:.3} s",
                self.drain.as_secs_f64(),
                dropping.as_secs_f64()
            ),
            _ => println!(
                "drain       GAVE UP after {:.3} s with {} points unanswered; the stream was \
                 not dropped",
                self.drain.as_secs_f64(),
                group(end.backlog())
            ),
        }
        match &end.v2 {
            None => println!(
                "v1          {} requests answered, {} failed; {:.0} points and {} per request",
                group(end.requests),
                group(end.failed_requests),
                end.delivered as f64 / end.requests.max(1) as f64,
                bytes(end.delivered_bytes / end.requests.max(1)),
            ),
            Some(v2) => {
                println!(
                    "v2          {} chunks acked, {} per chunk; ack latency p50 {}, p99 {}, from \
                     a chunk's latest send",
                    group(v2.messages_acked),
                    bytes(v2.bytes_acked / v2.messages_acked.max(1)),
                    latency(v2.ack_latency_p50),
                    latency(v2.ack_latency_p99),
                );
                println!(
                    "            at most {} messages unanswered at once (chunks and schema \
                     declarations), and {} of the {} byte budget held",
                    self.peaks.in_flight_messages,
                    bytes(self.peaks.in_flight_bytes),
                    bytes(self.config.opts.write_stream.max_in_flight_bytes as u64),
                );
                println!(
                    "            {} reconnects, routine ones included; {} stream errors; {} \
                     chunks sent again",
                    v2.reconnects, v2.stream_errors, v2.replayed_messages
                );
            }
        }
        match (self.peaks.cpu, self.peaks.rss_bytes) {
            (Some((cpu, over)), Some(rss)) if !over.is_zero() => println!(
                "process     cpu {:.0}% of one core on average, rss {} at most",
                cpu.as_secs_f64() / over.as_secs_f64() * 100.0,
                bytes(rss)
            ),
            _ => println!("process     cpu and memory were not measured"),
        }
        for (message, count) in &self.errors {
            println!("error       {count} x {message}");
        }

        println!("\nanswers");
        println!(
            "  rate sustained   pushed {}/s{of_target}; {}/s {delivered} while pushing",
            group_f(pushed_per_s),
            group_f(delivered_per_s),
        );
        println!(
            "                   {} points were still held when pushing stopped: {:.2} s of data \
             at that rate",
            group(stop.backlog()),
            stop.backlog() as f64 / pushed_per_s.max(1.0),
        );
        if end.blocked_calls == 0 {
            println!(
                "  push() blocking  no: no writer call took over {BLOCKED_AFTER:?} plus \
                 {BLOCKED_PER_POINT:?} per point"
            );
        } else {
            println!(
                "  push() blocking  yes: {} writer calls took over {BLOCKED_AFTER:?} plus \
                 {BLOCKED_PER_POINT:?} per point, {:.3} s in total, {:.1}% of writer-thread time",
                group(end.blocked_calls),
                blocked.as_secs_f64(),
                end.blocked_ns as f64 / writer_time * 100.0,
            );
        }
        if end.lost == 0 && self.drained {
            println!("  dropped          nothing: every point pushed was {delivered}");
        } else {
            println!("  dropped          {}", self.lost());
        }
    }

    /// What was lost, in words.
    fn lost(&self) -> String {
        let end = &self.at_end;
        let mut parts = Vec::new();
        match &end.v2 {
            Some(v2) => {
                // `rejected_messages` is every chunk the transport built and then dropped: the
                // server rejected it or a schema it uses, a stream ended on it, or its stream's
                // task stopped. The listener's error lines say which.
                if v2.dropped_points > 0 {
                    parts.push(format!(
                        "{} points in {} chunks the transport dropped",
                        group(v2.dropped_points),
                        group(v2.rejected_messages)
                    ));
                }
                if v2.client_rejected_points > 0 {
                    parts.push(format!(
                        "{} points the client refused before sending (a limit, no room for \
                         their schema, or a schema the server refused for good)",
                        group(v2.client_rejected_points)
                    ));
                }
            }
            None if end.lost > 0 => parts.push(format!(
                "{} points in {} failed requests",
                group(end.lost),
                group(end.failed_requests)
            )),
            None => {}
        }
        if !self.drained {
            parts.push(format!(
                "{} points had no answer when the drain gave up",
                group(end.backlog())
            ));
        }
        if parts.is_empty() {
            return "0 points".to_string();
        }
        format!(
            "{} ({:.2}% of those pushed)",
            parts.join("; "),
            percent(end.lost + end.backlog(), end.pushed)
        )
    }
}

#[cfg(test)]
mod tests {
    use nominal_streaming::api::tonic::io::nominal::scout::api::proto::Points;

    use super::*;

    #[test]
    fn numbers_are_grouped() {
        assert_eq!(group(0), "0");
        assert_eq!(group(999), "999");
        assert_eq!(group(1_000), "1,000");
        assert_eq!(group(1_234_567), "1,234,567");
        assert_eq!(bytes(512), "512 B");
        assert_eq!(bytes(1_536), "1.5 KiB");
        assert_eq!(bytes(64 << 20), "64.00 MiB");
    }

    #[test]
    fn process_usage_is_parsed() {
        // Field 2, the command name, holds a space and a parenthesis.
        let stat = "4242 (bench (x) y) S 1 4242 4242 0 -1 4194304 1500 0 0 0 250 50 0 0 20 0 9 0 \
                    100 1000000 2000 18446744073709551615";
        assert_eq!(parse_proc_stat(stat), Some(Duration::from_secs(3)));
        let status = "Name:\tbench\nVmPeak:\t  90000 kB\nVmRSS:\t   51200 kB\nThreads:\t9\n";
        assert_eq!(parse_proc_status(status), Some(51_200 * 1024));

        let usage = |cpu, rss_bytes| Some(ProcessUsage { cpu, rss_bytes });
        assert_eq!(
            parse_ps("  0:01.25   3552\n"),
            usage(Duration::from_millis(1_250), 3_552 * 1024)
        );
        assert_eq!(
            parse_ps("01:02:03 100"),
            usage(Duration::from_secs(3_723), 102_400)
        );
        assert_eq!(
            parse_ps("2-00:00:01 1"),
            usage(Duration::from_secs(172_801), 1_024)
        );
        assert_eq!(parse_ps(""), None);
        assert_eq!(parse_ps("garbage 12"), None);
    }

    #[test]
    fn this_process_can_be_measured() {
        if cfg!(unix) {
            let usage = process_usage().expect("ps or /proc should work on Unix");
            assert!(usage.rss_bytes > 0);
        }
    }

    #[test]
    fn a_row_reports_what_changed_since_the_previous_one() {
        let previous = Sample {
            at: Duration::from_secs(1),
            pushed: 1_000,
            delivered: 900,
            push_ns: 100_000_000,
            ..Sample::default()
        };
        let sample = Sample {
            at: Duration::from_secs(3),
            pushed: 5_000,
            delivered: 4_500,
            delivered_bytes: 90_000,
            lost: 100,
            push_ns: 500_000_000,
            blocked_ns: 30_000_000,
            blocked_calls: 2,
            requests: 7,
            ..Sample::default()
        };
        let row = Row {
            phase: Phase::Run,
            seconds: 2.0,
            workers: 2,
            target_rate: Some(2_500.0),
            previous: &previous,
            sample: &sample,
            longest_push: Duration::from_millis(20),
            cpu_percent: Some(50.0),
            rss_bytes: Some(1 << 20),
        };
        assert_eq!(sample.backlog(), 400);
        let csv = row.csv();
        let fields: Vec<&str> = csv.split(',').collect();
        let columns: Vec<&str> = CSV_HEADER.split(',').collect();
        assert_eq!(fields.len(), columns.len());
        let field = |name: &str| fields[columns.iter().position(|c| *c == name).unwrap()];
        assert_eq!(field("elapsed_s"), "3.000");
        assert_eq!(field("phase"), "run");
        assert_eq!(field("pushed_per_s"), "2000.0");
        assert_eq!(field("target_per_s"), "2500.0");
        assert_eq!(field("delivered_per_s"), "1800.0");
        assert_eq!(field("points_lost"), "100");
        assert_eq!(field("backlog_points"), "400");
        assert_eq!(field("push_blocked_ms"), "30.000");
        assert_eq!(field("push_blocked_calls"), "2");
        assert_eq!(field("push_longest_ms"), "20.000");
        // 400 ms of pushing in 2 s across 2 writers.
        assert_eq!(field("push_time_share"), "0.1000");
        assert_eq!(field("v1_requests"), "7");
        assert_eq!(field("v2_in_flight_messages"), "");

        let text = row.text();
        assert!(text.contains("pushed 5,000 at 2,000/s (80.0%)"), "{text}");
        assert!(text.contains("delivered 1,800/s"), "{text}");
        assert!(!text.contains("v2"), "{text}");
    }

    #[test]
    fn a_v2_row_fills_the_v2_columns() {
        let previous = Sample::default();
        let sample = Sample {
            at: Duration::from_secs(1),
            pushed: 10,
            v2: Some(WriteStreamMetricsSnapshot::default()),
            ..Sample::default()
        };
        let row = Row {
            phase: Phase::Drain,
            seconds: 1.0,
            workers: 1,
            target_rate: None,
            previous: &previous,
            sample: &sample,
            longest_push: Duration::ZERO,
            cpu_percent: None,
            rss_bytes: None,
        };
        let csv = row.csv();
        assert_eq!(csv.split(',').count(), CSV_HEADER.split(',').count());
        assert!(csv.ends_with(",0,0,,,0,0,0,0,0,0"), "{csv}");
        assert!(row.text().contains("v2 in flight 0 msgs"));
        assert!(row.text().contains("acked 0/s"));
    }

    #[test]
    fn a_v2_row_names_what_each_counter_counts() {
        let mut v2 = WriteStreamMetricsSnapshot::default();
        v2.in_flight_messages = 3;
        v2.in_flight_bytes = 2_048;
        v2.reconnects = 5;
        v2.stream_errors = 4;
        v2.replayed_messages = 6;
        v2.rejected_messages = 2;
        v2.dropped_points = 30;
        v2.client_rejected_points = 7;
        v2.ack_latency_p50 = Some(Duration::from_micros(1 << 10));
        v2.ack_latency_p99 = Some(Duration::from_micros(1 << 32));
        let previous = Sample::default();
        let sample = Sample {
            at: Duration::from_secs(1),
            pushed: 100,
            lost: 37,
            v2: Some(v2),
            ..Sample::default()
        };
        let row = Row {
            phase: Phase::Run,
            seconds: 1.0,
            workers: 1,
            target_rate: None,
            previous: &previous,
            sample: &sample,
            longest_push: Duration::ZERO,
            cpu_percent: None,
            rss_bytes: None,
        };
        let text = row.text();
        assert!(
            text.contains("v2 in flight 3 msgs, budget held 2.0 KiB"),
            "{text}"
        );
        assert!(text.contains("ack p50 <=1.0 ms p99 >=69 min"), "{text}");
        assert!(
            text.contains("reconnects 5, stream errors 4, replayed 6 chunks"),
            "{text}"
        );
        assert!(
            text.contains("dropped 2 chunks (30 pts), refused before sending 7 pts"),
            "{text}"
        );
        assert!(text.contains("backlog 63, lost 37"), "{text}");
    }

    #[test]
    fn the_last_latency_bucket_is_not_shown_as_an_upper_bound() {
        assert_eq!(latency(None), "-");
        assert_eq!(
            latency(Some(Duration::from_micros(1 << 24))),
            "<=16777.2 ms"
        );
        assert_eq!(latency(Some(ACK_LATENCY_CEILING)), ">=69 min");
    }

    #[test]
    fn the_listener_counts_points_and_keeps_the_first_errors() {
        let listener = Listener::default();
        let request = WriteRequestNominal {
            series: vec![Series {
                channel: None,
                tags: Default::default(),
                points: Some(Points {
                    points_type: Some(PointsType::DoublePoints(DoublePoints {
                        points: vec![DoublePoint::default(); 3],
                    })),
                }),
            }],
            session_name: None,
        };
        listener.on_success(&request);
        listener.on_success(&request);
        let error = std::io::Error::other("connection refused");
        for _ in 0..3 {
            listener.on_error(&error, &request);
        }
        assert_eq!(listener.delivered_points.load(Relaxed), 6);
        assert_eq!(listener.delivered_requests.load(Relaxed), 2);
        assert!(listener.delivered_bytes.load(Relaxed) > 0);
        assert_eq!(listener.failed_points.load(Relaxed), 9);
        assert_eq!(
            listener.errors(),
            [("request failed: connection refused".to_string(), 3)]
        );
    }
}
