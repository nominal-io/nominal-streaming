//! The experiment harness of the v2 `WriteStream` transport: the port of the reference harness
//! (`examples/v2_bench.rs` on `feat/v2-writestream-pass1`, commit 37abb40) to this branch's
//! client, so that one set of experiments runs on both and compares row by row.
//!
//! The workloads are the reference's, byte for byte (`v2_bench/reference_workload.rs`), and the
//! flags it has keep their names and defaults. `--help` lists every flag.
//!
//! The five experiments, with the configurations of the reference's readout:
//!
//! 1. Offline wire size (no server). With `--pool-size 1` every flush is one chunk, as the
//!    reference's hand-built chunk is; the default of 4 is what the live suite runs:
//!    `cargo run --release -p nominal-streaming --example v2_bench -- --profile all --points 50000 --seed 42`
//!    `cargo run --release -p nominal-streaming --example v2_bench -- --profile all --points 50000 --seed 42 --pool-size 1`
//! 2. Offline sweep of 200 series with 10 tags each (no server; not in the reference harness,
//!    rebuilt from its readout, see `v2_bench/tag_sweep.rs`):
//!    `cargo run --release -p nominal-streaming --example v2_bench -- --tag-sweep --pool-size 1`
//! 3. Live functional suite, a dev build, one run per profile and per codec:
//!    `cargo run -p nominal-streaming --example v2_bench -- --live --transport v2-grpc --compression none --profile all --points 50000 --seed 42 --pool-size 4 --window 4 --chunk-bytes 4194304`
//!    and the same with `--compression gzip`, `--compression zstd`, and `--transport v1-http`.
//! 4. Live pool sweep, a dev build, 5 s of producing and the drain counted in the rate. `pool`
//!    and `zstd` are the reference's own step lists; a cell of the readout's table that neither
//!    has is one `custom` step:
//!    `cargo run -p nominal-streaming --example v2_bench -- --sweep pool --channels 64`
//!    `cargo run -p nominal-streaming --example v2_bench -- --sweep zstd --channels 64`
//!    `cargo run -p nominal-streaming --example v2_bench -- --sweep custom --channels 64 --pool-size 16 --window 4 --chunk-bytes 4194304 --compression gzip`
//! 5. Live steady state, a release build, 2 s of warm-up and then a 5 s window that excludes the
//!    drain (not in the reference harness, rebuilt from its readout):
//!    `cargo run --release -p nominal-streaming --example v2_bench -- --sweep steady --channels 64`
//!
//! The live modes read `NOMINAL_TOKEN`, `NOMINAL_DATASET_RID` and `NOMINAL_API_URL`, and refuse
//! to run unless all three are set: unlike the reference, this harness never falls back to the
//! production API. `v2_bench/run_all.sh <output-dir>` runs the five in order, with a CSV per
//! experiment and a log per run, and stops at the first run that fails.
//!
//! Add `--csv <path> --label <branch>` to any of them for one CSV row per run. Every mode writes
//! the same columns, so rows of all of them can go in one file.

#[path = "v2_bench/args.rs"]
mod args;
#[path = "v2_bench/checksum.rs"]
mod checksum;
#[path = "v2_bench/csv.rs"]
mod csv;
#[path = "v2_bench/live.rs"]
mod live;
#[path = "v2_bench/offline.rs"]
mod offline;
#[path = "v2_bench/sweep.rs"]
mod sweep;
#[path = "v2_bench/tag_sweep.rs"]
mod tag_sweep;

use std::process::ExitCode;

use nominal_api::tonic::io::nominal::scout::api::proto::Channel;
use nominal_api::tonic::io::nominal::scout::api::proto::Points;
use nominal_api::tonic::io::nominal::scout::api::proto::Series;
use nominal_api::tonic::nominal::channel_writer::v2::channel_data;
use nominal_api::tonic::nominal::channel_writer::v2::values;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelData;
use nominal_api::tonic::nominal::channel_writer::v2::DoubleArray;
use nominal_api::tonic::nominal::channel_writer::v2::DoubleArrays;
use nominal_api::tonic::nominal::channel_writer::v2::Doubles;
use nominal_api::tonic::nominal::channel_writer::v2::Ints;
use nominal_api::tonic::nominal::channel_writer::v2::PointData;
use nominal_api::tonic::nominal::channel_writer::v2::StringArray;
use nominal_api::tonic::nominal::channel_writer::v2::StringArrays;
use nominal_api::tonic::nominal::channel_writer::v2::Strings;
use nominal_api::tonic::nominal::channel_writer::v2::Structs;
use nominal_api::tonic::nominal::channel_writer::v2::Values;
use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_api::tonic::nominal::domains::v1::axis_values;
use nominal_api::tonic::nominal::domains::v1::AxisValues;
use nominal_api::tonic::nominal::domains::v1::TimeAxisValues;
use nominal_streaming::prelude::*;
use nominal_streaming::types::IntoPoints;

use crate::args::Command;
use crate::args::Mode;

// `ZSTD_LEVEL`, `BASE_EPOCH_SECS`, `SeededRng`, `Profile`, `ALL_PROFILES`, `generate_entries`,
// `to_v1_request`, `to_v2_chunk` and `count_points`, exactly as the reference has them.
include!("v2_bench/reference_workload.rs");

/// The exit status when the arguments or the environment are wrong.
const EXIT_USAGE: u8 = 2;
/// The exit status when a live run was not answered in full within `--max-run-secs`.
pub const EXIT_INCOMPLETE: i32 = 3;
/// The exit status when a sweep stopped at a step with rejections or errors.
pub const EXIT_SWEEP_STOPPED: u8 = 4;
/// The exit status after a panic, which is the one Rust itself uses.
const EXIT_PANIC: i32 = 101;

/// The noisy double batches of the reference's `--sweep`: one template of `batch_size` points
/// for each of `channels` untagged channels.
///
/// The body is lines 863-883 of the reference harness, unchanged.
fn sweep_templates(
    seed: u64,
    channels: usize,
    batch_size: usize,
) -> (Vec<ChannelDescriptor>, Vec<Vec<DoublePoint>>) {
    let mut rng = SeededRng::new(seed);
    let mut channel_descs = Vec::with_capacity(channels);
    let mut templates: Vec<Vec<DoublePoint>> = Vec::with_capacity(channels);
    for c in 0..channels {
        channel_descs.push(ChannelDescriptor::new(format!("sweep_noisy_{c}")));
        let mut walk = 1000.0_f64 + c as f64;
        let mut pts = Vec::with_capacity(batch_size);
        for i in 0..batch_size {
            walk += (rng.next_f64_unit() - 0.5) * 0.01;
            let noisy_bits = (walk.to_bits() & !0x0000_000f_ffff_ffff)
                | (rng.next_u64() & 0x0000_000f_ffff_ffff);
            pts.push(DoublePoint {
                timestamp: Some(Timestamp {
                    seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                    nanos: ((i % 1000) * 1_000_000) as i32,
                }),
                value: f64::from_bits(noisy_bits),
            });
        }
        templates.push(pts);
    }
    (channel_descs, templates)
}

/// The profiles `--profile` names: one, or all of them in the reference's order.
fn selected_profiles(profile: &str) -> Vec<Profile> {
    if profile == "all" {
        ALL_PROFILES.to_vec()
    } else {
        // `args::parse` has already refused a name that is not a profile.
        Profile::parse(profile).into_iter().collect()
    }
}

fn main() -> ExitCode {
    let args = match args::parse(std::env::args().skip(1)) {
        Ok(Command::Help) => {
            print!("{}", args::help());
            return ExitCode::SUCCESS;
        }
        Ok(Command::Run(args)) => *args,
        Err(message) => {
            eprintln!("error: {message}\nRun with --help for the options.");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let csv = csv::Sink::new(args.csv.clone());
    // Before anything runs: a step that was measured must not be lost to a file it can't go in.
    if let Err(message) = csv.check() {
        eprintln!("error: --csv {message}");
        return ExitCode::from(EXIT_USAGE);
    }
    let result = match args.mode {
        Mode::Offline => offline::run(&args, &csv).map(|()| ExitCode::SUCCESS),
        Mode::TagSweep => tag_sweep::run(&args, &csv).map(|()| ExitCode::SUCCESS),
        Mode::Live | Mode::Sweep(_) => {
            // Before anything else: no environment, no run.
            let env = match live::live_env(&|name| std::env::var(name).ok()) {
                Ok(env) => env,
                Err(message) => {
                    eprintln!("error: {message}");
                    return ExitCode::from(EXIT_USAGE);
                }
            };
            exit_on_panic();
            match args.mode {
                Mode::Live => live::run(&args, &env, &csv),
                _ => sweep::run(&args, &env, &csv),
            }
        }
    };
    match result {
        Ok(code) => code,
        Err(message) => {
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}

/// Makes a panic on any thread end the process.
///
/// Without this, a panic on a producer thread leaves the run hanging: the stream waits for
/// every point it was promised, and the panicking thread had promised points it never handed
/// over.
fn exit_on_panic() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        eprintln!("error: a thread panicked, so the run can't finish");
        std::process::exit(EXIT_PANIC);
    }));
}
