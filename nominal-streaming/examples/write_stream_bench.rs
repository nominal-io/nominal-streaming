//! Measure what a stream sustains.
//!
//! This replays synthetic data through the writers at a controlled rate, over the v1 HTTP or the
//! v2 gRPC transport, and reports the rate, how long `push()` blocked, and what was delivered,
//! lost or still waiting. It needs no server to try: this writes ten seconds of the `realistic`
//! profile to an Avro file.
//!
//! ```sh
//! cargo run --release --example write_stream_bench -- --target file:/tmp/bench.avro
//! ```
//!
//! With `--target core` it streams to the dataset in `NOMINAL_DATASET_RID`, with the token in
//! `NOMINAL_TOKEN`, at the API in `NOMINAL_BASE_URL`. `--help` lists every option and
//! `--list-profiles` describes the data profiles.
//!
//! The same arguments and `--seed` generate the same points. To push the same number of them,
//! pass `--points` instead of `--duration`; the summary then prints the same data checksum.

#[path = "write_stream_bench/args.rs"]
mod args;
#[path = "write_stream_bench/load.rs"]
mod load;
#[path = "write_stream_bench/profiles.rs"]
mod profiles;
#[path = "write_stream_bench/report.rs"]
mod report;
#[path = "write_stream_bench/rng.rs"]
mod rng;

use std::process::ExitCode;
use std::sync::atomic::AtomicU8;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use nominal_streaming::consumer::ConsumerResult;
use nominal_streaming::consumer::ListeningWriteRequestConsumer;
use nominal_streaming::consumer::WriteRequestConsumer;
use nominal_streaming::listener::NominalStreamListener;
use nominal_streaming::prelude::*;
use nominal_streaming::stream::NominalDatasetStreamBuilder;

use crate::args::Command;
use crate::args::Config;
use crate::args::Target;
use crate::load::Stopped;
use crate::load::Worker;
use crate::load::WorkerStats;
use crate::profiles::Ctx;
use crate::profiles::Plan;
use crate::report::Listener;
use crate::report::Phase;
use crate::report::Reporter;
use crate::report::Sampler;
use crate::report::Summary;

/// The exit status when the arguments are wrong.
const EXIT_USAGE: u8 = 2;
/// The exit status when the drain gave up at `--drain-timeout`.
const EXIT_INCOMPLETE: u8 = 3;
/// The exit status after a panic, which is the one Rust itself uses.
const EXIT_PANIC: i32 = 101;

fn main() -> ExitCode {
    match args::parse(std::env::args().skip(1), &|name| std::env::var(name).ok()) {
        Ok(Command::Help) => print!("{}", args::help()),
        Ok(Command::ListProfiles) => print!("{}", args::list_profiles()),
        Ok(Command::Run(config)) => match run(&config) {
            Ok(code) => return code,
            Err(message) => {
                eprintln!("error: {message}");
                return ExitCode::FAILURE;
            }
        },
        Err(message) => {
            eprintln!("error: {message}\nRun with --help for the options.");
            return ExitCode::from(EXIT_USAGE);
        }
    }
    ExitCode::SUCCESS
}

fn run(config: &Config) -> Result<ExitCode, String> {
    exit_on_panic();

    // Declared before the stream, which must be dropped first.
    let runtime = match config.target {
        Target::Core { .. } => Some(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .worker_threads(config.runtime_threads)
                .thread_name("bench_tokio")
                .build()
                .map_err(|e| format!("can't start the tokio runtime: {e}"))?,
        ),
        Target::File(_) | Target::Discard => None,
    };
    let listener = Arc::new(Listener::default());
    let stream = build_stream(config, runtime.as_ref(), &listener)?;
    if config.opts.transport == Transport::V2Grpc && stream.write_stream_metrics().is_none() {
        // Without this check a build that ignores the option would be measured as if it were v2.
        return Err(
            "--transport v2-grpc was asked for, but the stream has no v2 metrics: this build of \
             nominal-streaming doesn't send over the v2 transport"
                .to_string(),
        );
    }

    let ctx = Ctx {
        seed: config.seed,
        start_ns: config.start_ns,
        flap_every: config.flap_every,
        max_schemas: config.max_schemas,
        extreme_epochs: config.extreme_epochs,
    };
    let plan = Plan::new(config.profile, &ctx, config.channels, config.rate);
    // Changing a channel's type is only safe once the stream holds none of its points.
    let settles = plan.flaps && config.settle;
    report::print_config(config, &plan, config.writers.min(plan.channels.len()));
    let csv = config.csv.as_deref().map(report::create_csv).transpose()?;
    let mut workers = load::deal(plan, config.writers, config.rate, config.points);
    let stats: Vec<WorkerStats> = workers.iter().map(|_| WorkerStats::default()).collect();

    let phase = AtomicU8::new(0);
    Phase::Run.store(&phase);
    let started = Instant::now();
    let deadline = config.duration.map(|duration| started + duration);
    let sampler = Sampler {
        stream: &stream,
        workers: &stats,
        listener: &listener,
        started,
    };
    let reporter = Reporter {
        sampler: &sampler,
        phase: &phase,
        target_rate: config.rate,
        csv,
    };

    let mut summary = thread::scope(|scope| {
        let (stop_reporter, stop) = mpsc::channel();
        let reporter = scope.spawn(move || reporter.run(stop));

        let mut settling = Duration::ZERO;
        let mut type_changes = 0;
        let mut answered = true;
        let mut until_round = if settles { config.flap_every } else { u64::MAX };
        loop {
            let stopped = push_rounds(&stream, &mut workers, &stats, until_round, deadline);
            if stopped.iter().all(|stopped| *stopped == Stopped::Finished) {
                break;
            }
            // The next round changes the type of some channels. The writers are flushed, so
            // wait for the stream to send everything before going on.
            Phase::Settle.store(&phase);
            let (waited, done) = sampler.wait_until_answered(config.drain_timeout);
            settling += waited;
            if !done {
                answered = false;
                break;
            }
            type_changes += 1;
            until_round += config.flap_every;
            Phase::Run.store(&phase);
        }
        let pushing = started.elapsed();
        let at_stop = sampler.sample();

        Phase::Drain.store(&phase);
        let (drain, drained) = match answered {
            true => sampler.wait_until_answered(config.drain_timeout),
            false => (Duration::ZERO, false),
        };
        let at_end = sampler.sample();
        drop(stop_reporter);
        let peaks = reporter.join().expect("the reporter thread panicked");

        Summary {
            config,
            workers: workers.len(),
            pushing,
            settling,
            type_changes,
            at_stop,
            at_end,
            drain,
            drained,
            dropping: None,
            checksum: Plan::checksum(workers.iter().flat_map(Worker::channels)),
            peaks,
            errors: listener.errors(),
        }
    });

    if !summary.drained {
        // Dropping the stream would wait for the same answers, without a limit.
        summary.print();
        std::process::exit(EXIT_INCOMPLETE.into());
    }
    let dropping = Instant::now();
    drop(stream);
    summary.dropping = Some(dropping.elapsed());
    summary.print();
    Ok(ExitCode::SUCCESS)
}

/// Runs every worker on its own thread until `until_round`, the end of its quota or `deadline`.
/// The workers' writers are flushed by the time it returns.
fn push_rounds(
    stream: &NominalDatasetStream,
    workers: &mut [Worker],
    stats: &[WorkerStats],
    until_round: u64,
    deadline: Option<Instant>,
) -> Vec<Stopped> {
    thread::scope(|scope| {
        let threads: Vec<_> = workers
            .iter_mut()
            .zip(stats)
            .map(|(worker, stats)| {
                scope.spawn(move || worker.run(stream, stats, until_round, deadline))
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().expect("a writer thread panicked"))
            .collect()
    })
}

fn build_stream(
    config: &Config,
    runtime: Option<&tokio::runtime::Runtime>,
    listener: &Arc<Listener>,
) -> Result<NominalDatasetStream, String> {
    let listener: Arc<dyn NominalStreamListener> = listener.clone();
    let builder = NominalDatasetStreamBuilder::new()
        .with_options(config.opts.clone())
        .add_listener(Arc::clone(&listener));
    #[cfg(feature = "logging")]
    let builder = match &config.log {
        Some(directive) => builder.enable_logging_with_directive(directive),
        None => builder,
    };
    #[cfg(not(feature = "logging"))]
    if config.log.is_some() {
        eprintln!("warning: --log needs the crate's logging feature, which this build lacks");
    }
    let builder = match (&config.target, runtime) {
        (Target::Core { token, dataset_rid }, Some(runtime)) => {
            builder.stream_to_core(token.clone(), dataset_rid.clone(), runtime.handle().clone())
        }
        (Target::Core { .. }, None) => return Err("--target core needs a runtime".to_string()),
        (Target::File(path), _) => builder.stream_to_file(path),
        (Target::Discard, _) => {
            return Ok(NominalDatasetStream::new_with_consumer(
                ListeningWriteRequestConsumer::new(Discard, vec![listener]),
                config.opts.clone(),
            ));
        }
    };
    builder.try_build().map_err(|e| e.to_string())
}

/// Takes every request and does nothing with it.
#[derive(Debug)]
struct Discard;

impl WriteRequestConsumer for Discard {
    fn consume(&self, _request: &WriteRequestNominal) -> ConsumerResult<()> {
        Ok(())
    }
}

/// Makes a panic on any thread end the process.
///
/// Without this, a panic on a writer thread leaves the run hanging: a dropped stream waits for
/// every point it was promised, and the panicking thread had promised points it never handed
/// over.
fn exit_on_panic() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        eprintln!(
            "error: a thread panicked, so the run can't finish. A \"mismatched types\" panic \
             means a channel was pushed with a second type while the stream still held points \
             of the first: see --no-settle."
        );
        std::process::exit(EXIT_PANIC);
    }));
}
