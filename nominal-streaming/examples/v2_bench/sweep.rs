//! Experiments 4 and 5: the live rate, pool and steady-state sweeps.
//!
//! `--sweep rate|pool|both|zstd` are the reference's sweeps, step for step: the same labels,
//! pool sizes, chunk sizes, windows and codecs, one producer, the reference's noisy double
//! batches over `--channels` untagged channels, `--batch-size` points an enqueue,
//! `max_request_delay` 50 ms and a 128 MiB byte budget. A step produces for `--step-secs` and
//! its rate is the points accepted over the producing time plus the drain, as in the reference.
//!
//! `--sweep steady` is experiment 5. **It is not in the reference harness at 37abb40**: it is
//! built from the readout's description. K=16 and zstd, `max_request_delay` 100 ms, a 256 MiB
//! budget, the producers and the rows of the readout, a warm-up of 2 s and then a window of
//! `--step-secs` in which the rate, the bytes and the chunk size are measured from the
//! difference of the counters at its two ends. The drain is not in the window. What is assumed:
//!
//! - With P producers, producer `p` pushes the channels `c` with `c % P == p`, each going
//!   round its own channels as the reference's one producer goes round all of them, and a
//!   target rate is split evenly between the producers.
//! - The percentiles are those at the end of the window. They cover every chunk since the
//!   stream was built, the warm-up included: the transport's histogram can't be reset.
//!
//! `--sweep custom` runs one step with the stream and the load given by the flags.
//!
//! See `live.rs` for how a step ends without `flush()`, and for the deadline.
//!
//! One difference in the client matters to these numbers. The reference has a write buffer per
//! stream, each flushed at `max_points_per_record` (250,000) points or S bytes. This client has
//! one write buffer of `max_points_per_record` points for the whole pool, and every flush is
//! split over the K streams, so a chunk holds about 250,000 / K points whatever S is.
//! `--buffer-mode per-stream` makes the buffer K times as large, which is the closest this
//! client comes to the reference's buffering.

use std::process::ExitCode;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use nominal_streaming::prelude::*;
use nominal_streaming::types::IntoPoints;
use nominal_streaming::write_stream::WriteStreamCompression;

use crate::args::Args;
use crate::args::Mode;
use crate::args::SweepMode;
use crate::args::STEADY_BYTE_BUDGET_MIB;
use crate::args::STEADY_REQUEST_DELAY_MS;
use crate::args::STEADY_WARMUP_SECS;
use crate::args::SWEEP_BYTE_BUDGET_MIB;
use crate::args::SWEEP_REQUEST_DELAY_MS;
use crate::checksum::entries_checksum;
use crate::csv::Sink;
use crate::live;
use crate::live::LiveEnv;
use crate::live::Outcome;
use crate::live::Shared;
use crate::live::StreamConfig;
use crate::live::Tracker;
use crate::sweep_templates;
use crate::BASE_EPOCH_SECS;
use crate::EXIT_INCOMPLETE;
use crate::EXIT_SWEEP_STOPPED;

const M: usize = 1024 * 1024;

/// One step of a sweep.
#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    /// Which of the reference's sweeps it belongs to, for "Stopping <group> sweep".
    pub group: &'static str,
    pub label: String,
    /// Points per second offered by all producers together. `None` is uncapped.
    pub target: Option<u64>,
    pub producers: usize,
    pub warmup: Duration,
    pub produce: Duration,
    pub config: StreamConfig,
}

use WriteStreamCompression::Gzip;
use WriteStreamCompression::None as Uncompressed;
use WriteStreamCompression::Zstd;

/// The reference's pool sweep: label, K, S, W, codec.
const POOL_STEPS: &[(&str, usize, usize, usize, WriteStreamCompression)] = &[
    ("K=1  S=4M  W=4 none", 1, 4 * M, 4, Uncompressed),
    ("K=2  S=4M  W=4 none", 2, 4 * M, 4, Uncompressed),
    ("K=4  S=4M  W=4 none", 4, 4 * M, 4, Uncompressed),
    ("K=8  S=4M  W=4 none", 8, 4 * M, 4, Uncompressed),
    ("K=16 S=4M  W=4 none", 16, 4 * M, 4, Uncompressed),
    ("K=4  S=1M  W=4 none", 4, M, 4, Uncompressed),
    ("K=4  S=16M W=4 none", 4, 16 * M, 4, Uncompressed),
    ("K=8  S=16M W=4 none", 8, 16 * M, 4, Uncompressed),
    ("K=4  S=4M  W=4 gzip", 4, 4 * M, 4, Gzip),
    ("K=8  S=4M  W=4 gzip", 8, 4 * M, 4, Gzip),
    ("K=4  S=4M  W=4 zstd", 4, 4 * M, 4, Zstd),
    ("K=8  S=4M  W=4 zstd", 8, 4 * M, 4, Zstd),
];

/// The reference's zstd sweep.
const ZSTD_STEPS: &[(&str, usize, usize, usize, WriteStreamCompression)] = &[
    ("K=1  S=4M  W=4 zstd", 1, 4 * M, 4, Zstd),
    ("K=2  S=4M  W=4 zstd", 2, 4 * M, 4, Zstd),
    ("K=4  S=4M  W=4 zstd", 4, 4 * M, 4, Zstd),
    ("K=8  S=4M  W=4 zstd", 8, 4 * M, 4, Zstd),
    ("K=16 S=4M  W=4 zstd", 16, 4 * M, 4, Zstd),
    ("K=4  S=1M  W=4 zstd", 4, M, 4, Zstd),
];

/// The reference's rate sweep, at K=4, S=4M, W=4, uncompressed.
const RATE_TARGETS: [Option<u64>; 6] = [
    Some(25_000),
    Some(100_000),
    Some(250_000),
    Some(500_000),
    Some(1_000_000),
    None,
];

/// The rows of the readout's experiment 5, all at K=16 with zstd: producers, S, W, target.
const STEADY_STEPS: &[(usize, usize, usize, Option<u64>)] = &[
    (4, 4 * M, 2, Some(6_000_000)),
    (4, 4 * M, 2, Some(10_000_000)),
    (4, 4 * M, 2, Some(15_000_000)),
    (4, 4 * M, 2, Some(20_000_000)),
    (4, M, 1, None),
    (4, 2 * M, 1, None),
    (4, 4 * M, 1, None),
    (4, M, 2, None),
    (4, 2 * M, 2, None),
    (4, 4 * M, 2, None),
    (4, 2 * M, 4, None),
    (4, 4 * M, 4, None),
    (1, 4 * M, 4, None),
];
const STEADY_POOL_SIZE: usize = 16;

/// The steps of `--sweep <mode>`.
pub fn steps(args: &Args, mode: SweepMode) -> Vec<Step> {
    let produce = Duration::from_secs(args.step_secs);
    // The reference's sweeps: 128 MiB, 50 ms, one producer, no warm-up, unless a flag says
    // otherwise.
    let reference = |group: &'static str,
                     label: String,
                     target: Option<u64>,
                     pool_size: usize,
                     chunk_bytes: usize,
                     window: usize,
                     compression: WriteStreamCompression| Step {
        group,
        label,
        target,
        producers: args.producers.unwrap_or(1),
        warmup: Duration::from_secs(args.warmup_secs.unwrap_or(0)),
        produce,
        config: StreamConfig {
            transport: Transport::V2Grpc,
            compression,
            pool_size,
            window,
            chunk_bytes,
            byte_budget: args.byte_budget_bytes(SWEEP_BYTE_BUDGET_MIB),
            max_request_delay: args.max_request_delay(SWEEP_REQUEST_DELAY_MS),
            buffer_points: args.buffer_points(pool_size),
        },
    };
    let rate = || {
        RATE_TARGETS.iter().map(|target| {
            let label = match target {
                Some(t) => format!("K=4 S=4M none @{t}"),
                None => "K=4 S=4M none uncapped".to_string(),
            };
            reference("rate", label, *target, 4, 4 * M, 4, Uncompressed)
        })
    };
    let table =
        |group: &'static str,
         rows: &'static [(&'static str, usize, usize, usize, WriteStreamCompression)]| {
            rows.iter()
                .map(move |&(label, k, s, w, codec)| (group, label.to_string(), k, s, w, codec))
        };
    match mode {
        SweepMode::Rate => rate().collect(),
        SweepMode::Pool => table("pool", POOL_STEPS)
            .map(|(g, l, k, s, w, c)| reference(g, l, None, k, s, w, c))
            .collect(),
        SweepMode::Both => rate()
            .chain(
                table("pool", POOL_STEPS)
                    .map(|(g, l, k, s, w, c)| reference(g, l, None, k, s, w, c)),
            )
            .collect(),
        SweepMode::Zstd => table("zstd", ZSTD_STEPS)
            .map(|(g, l, k, s, w, c)| reference(g, l, None, k, s, w, c))
            .collect(),
        SweepMode::Steady => STEADY_STEPS
            .iter()
            .map(|&(producers, chunk_bytes, window, target)| Step {
                group: "steady",
                label: format!(
                    "P={producers} K={STEADY_POOL_SIZE} S={}M W={window} zstd",
                    chunk_bytes / M
                ),
                target,
                producers,
                warmup: Duration::from_secs(args.warmup_secs.unwrap_or(STEADY_WARMUP_SECS)),
                produce,
                config: StreamConfig {
                    transport: Transport::V2Grpc,
                    compression: Zstd,
                    pool_size: STEADY_POOL_SIZE,
                    window,
                    chunk_bytes,
                    byte_budget: args.byte_budget_bytes(STEADY_BYTE_BUDGET_MIB),
                    max_request_delay: args.max_request_delay(STEADY_REQUEST_DELAY_MS),
                    buffer_points: args.buffer_points(STEADY_POOL_SIZE),
                },
            })
            .collect(),
        SweepMode::Custom => {
            let config = StreamConfig {
                transport: args.transport,
                compression: args.compression,
                pool_size: args.pool_size,
                window: args.window,
                chunk_bytes: args.chunk_bytes,
                byte_budget: args.byte_budget_bytes(SWEEP_BYTE_BUDGET_MIB),
                max_request_delay: args.max_request_delay(SWEEP_REQUEST_DELAY_MS),
                buffer_points: args.buffer_points(args.pool_size),
            };
            let producers = args.producers.unwrap_or(1);
            vec![Step {
                group: "custom",
                label: format!(
                    "P={producers} K={} S={} W={} {}",
                    config.pool_size,
                    size_label(config.chunk_bytes),
                    config.window,
                    config.mode_name(),
                ),
                target: args.target_rate,
                producers,
                warmup: Duration::from_secs(args.warmup_secs.unwrap_or(0)),
                produce,
                config,
            }]
        }
    }
}

fn size_label(bytes: usize) -> String {
    if bytes.is_multiple_of(M) {
        format!("{}M", bytes / M)
    } else {
        format!("{bytes}B")
    }
}

fn target_label(target: Option<u64>) -> String {
    // As the reference prints it.
    target.map_or_else(|| "uncapped".to_string(), |v| format!("{v}"))
}

/// The channels producer `producer` of `producers` pushes.
pub fn channels_of(producer: usize, producers: usize, channels: usize) -> Vec<usize> {
    (0..channels)
        .filter(|c| c % producers == producer)
        .collect()
}

/// The reference's producer loop, for one producer's share of the channels and of the target.
#[allow(clippy::too_many_arguments)]
fn produce(
    stream: &NominalDatasetStream,
    tracker: &Tracker,
    shared: &Shared,
    descriptors: &[ChannelDescriptor],
    templates: &[Vec<DoublePoint>],
    my_channels: &[usize],
    target_pts_per_sec: Option<f64>,
    start: Instant,
    step_dur: Duration,
) {
    let mut sent_pts: u64 = 0;
    let mut iter: u64 = 0;
    while start.elapsed() < step_dur {
        let ch = my_channels[(iter as usize) % my_channels.len()];
        let base_sec = BASE_EPOCH_SECS + 100_000 + (iter as i64) * 10;
        let mut pts = templates[ch].clone();
        for (idx, p) in pts.iter_mut().enumerate() {
            p.timestamp = Some(Timestamp {
                seconds: base_sec + (idx as i64) / 1000,
                nanos: ((idx % 1000) * 1_000_000) as i32,
            });
        }
        let batch = pts.len() as u64;
        stream.enqueue(&descriptors[ch], pts.into_points());
        sent_pts += batch;
        shared.pushed.fetch_add(batch, Relaxed);
        iter += 1;

        if let Some(target) = target_pts_per_sec {
            let desired_elapsed = Duration::from_secs_f64(sent_pts as f64 / target);
            if let Some(sleep_for) = desired_elapsed.checked_sub(start.elapsed()) {
                if sleep_for >= Duration::from_millis(1) {
                    thread::sleep(sleep_for);
                }
            }
        }
        if tracker.total_events() > 0 || shared.stop.load(Relaxed) {
            break;
        }
    }
}

fn print_header() {
    // The reference's columns, then this harness's own.
    println!(
        "{:<26} {:>9} {:>10} {:>6} {:>7} {:>7} {:>10} {:>6} {:>4} {:>7} {:>7} {:>4}  {:>8} {:>11} {:>6} {:>6} {:>7} {:>7} status",
        "step",
        "target",
        "acked",
        "rej",
        "B/pt",
        "MiB/s",
        "pts/s",
        "chnk",
        "rcnn",
        "p50ms",
        "p99ms",
        "errs",
        "avg_KiB",
        "pushed",
        "drop",
        "cli",
        "prod_s",
        "drain_s"
    );
}

fn print_row(step: &Step, outcome: &Outcome, tracker: &Tracker) {
    let counts = &outcome.counts;
    // With a warm-up the rate, the bytes, the chunk size and the percentiles are the window's.
    let window = outcome.window_rates();
    let (mib_per_sec, pts_per_sec, avg_chunk, p50, p99) = match &window {
        Some(w) => (
            w.mib_per_sec,
            w.pts_per_sec,
            w.avg_chunk_bytes,
            w.p50,
            w.p99,
        ),
        None => (
            outcome.mib_per_sec(),
            outcome.pts_per_sec(),
            outcome.avg_chunk_bytes(),
            counts.p50,
            counts.p99,
        ),
    };
    println!(
        "{:<26} {:>9} {:>10} {:>6} {:>7.2} {:>7.2} {:>10.0} {:>6} {:>4} {:>7} {:>7} {:>4}  {:>8.1} {:>11} {:>6} {:>6} {:>7} {:>7} {}",
        step.label,
        target_label(step.target),
        counts.points_acked,
        counts.rejected(),
        outcome.bytes_per_point(),
        mib_per_sec,
        pts_per_sec,
        counts.messages_acked,
        counts.reconnects,
        live::millis_cell(p50),
        live::millis_cell(p99),
        tracker.total_events(),
        avg_chunk / 1024.0,
        outcome.pushed,
        counts.points_dropped,
        counts.points_refused,
        outcome
            .produce
            .map_or_else(|| "-".to_string(), |d| format!("{:.2}", d.as_secs_f64())),
        outcome
            .drain()
            .map_or_else(|| "-".to_string(), |d| format!("{:.2}", d.as_secs_f64())),
        if outcome.complete && !step.warmup.is_zero() && window.is_none() {
            // The producers stopped before the window was over.
            "no-window"
        } else {
            outcome.status()
        },
    );
}

/// Runs one step. Returns whether it saw a rejection or an error, which ends the sweep.
#[allow(clippy::too_many_arguments)]
fn run_step(
    args: &Args,
    env: &LiveEnv,
    runtime: &tokio::runtime::Runtime,
    csv: &Sink,
    mode: SweepMode,
    step: &Step,
    descriptors: &Arc<Vec<ChannelDescriptor>>,
    templates: &Arc<Vec<Vec<DoublePoint>>>,
    checksum: u64,
) -> Result<bool, String> {
    let tracker = Arc::new(Tracker::default());
    let run_start = Instant::now();
    let deadline = run_start + args.max_run();
    let stream = Arc::new(
        step.config
            .build(env, runtime, &tracker, args.log.as_deref())?,
    );

    let producers = step.producers.clamp(1, descriptors.len());
    let shared = Shared::new(producers);
    let step_dur = step.warmup + step.produce;
    // As in the reference, the clock of a step starts once the stream is built.
    let start = Instant::now();
    let threads: Vec<_> = (0..producers)
        .map(|producer| {
            let (stream, tracker, shared) = (stream.clone(), tracker.clone(), shared.clone());
            let (descriptors, templates) = (descriptors.clone(), templates.clone());
            let my_channels = channels_of(producer, producers, descriptors.len());
            let target = step.target.map(|t| t as f64 / producers as f64);
            thread::spawn(move || {
                produce(
                    &stream,
                    &tracker,
                    &shared,
                    &descriptors,
                    &templates,
                    &my_channels,
                    target,
                    start,
                    step_dur,
                );
                shared.active.fetch_sub(1, Relaxed);
            })
        })
        .collect();
    let window = (!step.warmup.is_zero()).then_some((step.warmup, step.produce));
    let outcome = live::supervise(&stream, &tracker, &shared, start, deadline, window);

    print_row(step, &outcome, &tracker);
    let mut row = live::outcome_row(
        args,
        &format!("sweep-{}", mode.name()),
        format!(
            "sweep-{}/{}/target={}/producers={}/channels={}/batch={}/warmup={}/step={}/seed={}",
            mode.name(),
            step.label.split_whitespace().collect::<Vec<_>>().join("_"),
            target_label(step.target),
            producers,
            descriptors.len(),
            args.batch_size,
            step.warmup.as_secs(),
            step.produce.as_secs(),
            args.seed,
        ),
        &step.config,
        &outcome,
        &tracker,
    );
    row.set("workload", &step.label)
        .set("checksum", format!("{checksum:016x}"))
        .set("producers", producers)
        .set("channels", descriptors.len())
        .set("batch_size", args.batch_size)
        .set("target_pts_per_sec", target_label(step.target))
        .set("warmup_secs", step.warmup.as_secs())
        .set("step_secs", step.produce.as_secs());
    csv.write(&row)?;
    if !outcome.complete {
        live::exit_incomplete(&step.label, &outcome, &tracker, args.max_run());
    }
    live::print_errors(&step.label, &tracker);

    for thread in threads {
        thread
            .join()
            .map_err(|_| "a producer thread panicked".to_string())?;
    }
    if live::drop_stream(stream, deadline).is_none() {
        println!(
            "  !! INCOMPLETE ({}): everything was answered, but dropping the stream did not return",
            step.label
        );
        std::process::exit(EXIT_INCOMPLETE);
    }
    // The reference's `had_nack`.
    Ok(outcome.counts.rejected() > 0
        || outcome.counts.messages_rejected > 0
        || tracker.total_events() > 0)
}

pub fn run(args: &Args, env: &LiveEnv, csv: &Sink) -> Result<ExitCode, String> {
    let Mode::Sweep(mode) = args.mode else {
        return Err("not a sweep".to_string());
    };
    // Declared before any stream, which must be dropped first.
    let runtime = live::runtime()?;
    let steps = steps(args, mode);

    // Generated ahead, as in the reference, so the generator is not in the offered rate.
    let (descriptors, templates) = sweep_templates(args.seed, args.channels, args.batch_size);
    let checksum = entries_checksum(
        &descriptors
            .iter()
            .cloned()
            .zip(templates.iter().cloned().map(IntoPoints::into_points))
            .collect::<Vec<_>>(),
    );
    let (descriptors, templates) = (Arc::new(descriptors), Arc::new(templates));

    println!(
        "sweep {} to {}: {} untagged noisy double channels, {} points per enqueue, --seed {} \
         (templates checksum {checksum:016x}), --max-run-secs {}",
        mode.name(),
        env.api_url,
        args.channels,
        args.batch_size,
        args.seed,
        args.max_run_secs,
    );
    if let Some(first) = steps.first() {
        println!(
            "each step: {} producer(s) unless its label says otherwise, {} s warm-up, {} s \
             measured, budget {} MiB, max_request_delay {} ms, write buffer {} points at K={}",
            first.producers,
            first.warmup.as_secs(),
            first.produce.as_secs(),
            first.config.byte_budget / M,
            first.config.max_request_delay.as_millis(),
            first.config.buffer_points,
            first.config.pool_size,
        );
        if first.warmup.is_zero() {
            println!(
                "MiB/s and pts/s: accepted over the producing time plus the drain, as in the \
                 reference. p50ms and p99ms: every chunk of the step."
            );
        } else {
            println!(
                "MiB/s, pts/s and avg_KiB: the steady-state window after the warm-up, from the \
                 difference of the counters at its ends; the drain is not in it. p50ms and \
                 p99ms: at the end of the window, over every chunk since the stream was built."
            );
        }
    }
    println!(
        "rej = drop + cli: points dropped after their chunk was built, and points the client \
         refused before sending."
    );
    println!();
    print_header();
    for step in &steps {
        let had_nack = run_step(
            args,
            env,
            &runtime,
            csv,
            mode,
            step,
            &descriptors,
            &templates,
            checksum,
        )?;
        if had_nack {
            println!("Stopping {} sweep on first nack/error.", step.group);
            return Ok(ExitCode::from(EXIT_SWEEP_STOPPED));
        }
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::Command;

    fn args(flags: &[&str]) -> Args {
        match crate::args::parse(flags.iter().map(|flag| flag.to_string())) {
            Ok(Command::Run(args)) => *args,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_reference_sweeps_have_the_reference_steps() {
        let args = args(&["--sweep", "both", "--channels", "64"]);
        let both = steps(&args, SweepMode::Both);
        assert_eq!(both.len(), 6 + 12);
        assert_eq!(both[0].label, "K=4 S=4M none @25000");
        assert_eq!(both[0].target, Some(25_000));
        assert_eq!(both[5].label, "K=4 S=4M none uncapped");
        assert_eq!(both[5].target, None);
        assert_eq!(both[6].label, "K=1  S=4M  W=4 none");
        assert_eq!(both[17].label, "K=8  S=4M  W=4 zstd");
        for step in &both {
            assert_eq!(step.producers, 1);
            assert_eq!(step.warmup, Duration::ZERO);
            assert_eq!(step.produce, Duration::from_secs(5));
            assert_eq!(step.config.transport, Transport::V2Grpc);
            assert_eq!(step.config.window, 4);
            assert_eq!(step.config.byte_budget, 128 * M);
            assert_eq!(step.config.max_request_delay, Duration::from_millis(50));
            assert_eq!(step.config.buffer_points, 250_000);
        }
        assert_eq!(steps(&args, SweepMode::Rate), both[..6]);
        assert_eq!(steps(&args, SweepMode::Pool), both[6..]);

        let zstd = steps(&args, SweepMode::Zstd);
        let pools: Vec<usize> = zstd.iter().map(|s| s.config.pool_size).collect();
        assert_eq!(pools, [1, 2, 4, 8, 16, 4]);
        assert_eq!(zstd[5].config.chunk_bytes, M);
        assert!(zstd.iter().all(|s| s.config.compression == Zstd));
        assert!(zstd.iter().all(|s| s.target.is_none() && s.group == "zstd"));
    }

    #[test]
    fn the_steady_sweep_has_the_rows_of_the_readout() {
        let steady = steps(&args(&["--sweep", "steady"]), SweepMode::Steady);
        assert_eq!(steady.len(), 13);
        let targets: Vec<Option<u64>> = steady.iter().take(5).map(|s| s.target).collect();
        assert_eq!(
            targets,
            [
                Some(6_000_000),
                Some(10_000_000),
                Some(15_000_000),
                Some(20_000_000),
                None
            ]
        );
        assert_eq!(steady[0].label, "P=4 K=16 S=4M W=2 zstd");
        assert_eq!(steady[12].label, "P=1 K=16 S=4M W=4 zstd");
        assert_eq!(steady[12].producers, 1);
        for step in &steady {
            assert_eq!(step.config.pool_size, 16);
            assert_eq!(step.config.compression, Zstd);
            assert_eq!(step.config.byte_budget, 256 * M);
            assert_eq!(step.config.max_request_delay, Duration::from_millis(100));
            assert_eq!(step.warmup, Duration::from_secs(2));
            assert_eq!(step.produce, Duration::from_secs(5));
        }
        assert!(steady[..12].iter().all(|s| s.producers == 4));
    }

    #[test]
    fn a_custom_step_takes_everything_from_the_flags() {
        let args = args(&[
            "--sweep",
            "custom",
            "--pool-size",
            "8",
            "--window",
            "2",
            "--chunk-bytes",
            "2097152",
            "--compression",
            "gzip",
            "--producers",
            "3",
            "--warmup-secs",
            "1",
            "--step-secs",
            "2",
            "--target-rate",
            "1000000",
            "--buffer-mode",
            "per-stream",
        ]);
        let custom = steps(&args, SweepMode::Custom);
        assert_eq!(custom.len(), 1);
        assert_eq!(custom[0].label, "P=3 K=8 S=2M W=2 v2-gzip");
        assert_eq!(custom[0].target, Some(1_000_000));
        assert_eq!(custom[0].warmup, Duration::from_secs(1));
        assert_eq!(custom[0].produce, Duration::from_secs(2));
        assert_eq!(custom[0].config.buffer_points, 2_000_000);
    }

    #[test]
    fn producers_share_the_channels_between_them() {
        assert_eq!(channels_of(0, 1, 4), [0, 1, 2, 3]);
        assert_eq!(channels_of(1, 4, 8), [1, 5]);
        let mut all: Vec<usize> = (0..4).flat_map(|p| channels_of(p, 4, 64)).collect();
        all.sort_unstable();
        assert_eq!(all, (0..64).collect::<Vec<_>>());
        assert_eq!(target_label(None), "uncapped");
        assert_eq!(target_label(Some(6_000_000)), "6000000");
    }
}
