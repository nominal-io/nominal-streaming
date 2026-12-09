//! The command line.
//!
//! The flags of the reference harness keep their names and defaults, so one command runs on both
//! branches: `--profile`, `--points`, `--seed`, `--live`, `--transport`, `--pool-size`,
//! `--window`, `--chunk-bytes`, `--compression`, `--sweep`, `--step-secs`, `--batch-size` and
//! `--channels`. The rest are this harness's own.
//!
//! Unlike the reference, a flag that is unknown or has a value that does not parse is an error
//! instead of being ignored: a mistyped flag must not quietly measure the default.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use nominal_streaming::write_stream::Transport;
use nominal_streaming::write_stream::WriteStreamCompression;

use crate::Profile;

const MIB: usize = 1024 * 1024;

/// The defaults of the reference's `V2StreamOpts`, which this harness sets explicitly because
/// `WriteStreamOpts::default()` differs (its chunk target is 1 MiB).
pub const DEFAULT_POOL_SIZE: usize = 4;
pub const DEFAULT_WINDOW: usize = 4;
pub const DEFAULT_CHUNK_BYTES: usize = 4 * MIB;
/// `V2StreamOpts::default().global_byte_budget`, which `--live` runs with in the reference.
pub const LIVE_BYTE_BUDGET_MIB: usize = 64;
/// Hard-coded in the reference's `run_sweep`.
pub const SWEEP_BYTE_BUDGET_MIB: usize = 128;
/// From the readout of experiment 5.
pub const STEADY_BYTE_BUDGET_MIB: usize = 256;
/// `run_live_one` in the reference: 100 ms, and 1 ms for the `tiny-chunks` profile.
pub const LIVE_REQUEST_DELAY_MS: u64 = 100;
pub const LIVE_TINY_CHUNKS_REQUEST_DELAY_MS: u64 = 1;
/// Hard-coded in the reference's `run_sweep`.
pub const SWEEP_REQUEST_DELAY_MS: u64 = 50;
/// From the readout of experiment 5.
pub const STEADY_REQUEST_DELAY_MS: u64 = 100;
pub const STEADY_WARMUP_SECS: u64 = 2;
/// `NominalStreamOpts::default().max_points_per_record` on both branches. Neither harness sets it.
pub const DEFAULT_MAX_POINTS_PER_RECORD: usize = 250_000;
pub const DEFAULT_MAX_RUN_SECS: u64 = 120;

const VALUE_FLAGS: &[&str] = &[
    "profile",
    "points",
    "seed",
    "transport",
    "pool-size",
    "window",
    "chunk-bytes",
    "compression",
    "sweep",
    "step-secs",
    "batch-size",
    "channels",
    "byte-budget-mib",
    "max-request-delay-ms",
    "max-points-per-record",
    "buffer-mode",
    "max-run-secs",
    "warmup-secs",
    "producers",
    "target-rate",
    "csv",
    "label",
    "log",
];
const SWITCHES: &[&str] = &["live", "tag-sweep", "help"];

/// Which of the reference's sweeps to run, or one of the two this harness adds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SweepMode {
    /// The reference's rate sweep: K=4, S=4M, W=4, uncompressed, at six offered rates.
    Rate,
    /// The reference's pool, chunk-size and codec sweep, uncapped.
    Pool,
    /// `Rate`, then `Pool`. The reference's default.
    Both,
    /// The reference's zstd pool sweep, uncapped.
    Zstd,
    /// Experiment 5: K=16, zstd, a warm-up and then a steady-state window. Not in the reference
    /// harness at 37abb40; built from its readout.
    Steady,
    /// One step with the configuration given on the command line.
    Custom,
}

impl SweepMode {
    pub fn name(self) -> &'static str {
        match self {
            SweepMode::Rate => "rate",
            SweepMode::Pool => "pool",
            SweepMode::Both => "both",
            SweepMode::Zstd => "zstd",
            SweepMode::Steady => "steady",
            SweepMode::Custom => "custom",
        }
    }

    fn parse(name: &str) -> Result<Self, String> {
        [
            SweepMode::Rate,
            SweepMode::Pool,
            SweepMode::Both,
            SweepMode::Zstd,
            SweepMode::Steady,
            SweepMode::Custom,
        ]
        .into_iter()
        .find(|mode| mode.name() == name)
        .ok_or_else(|| {
            format!("unknown --sweep {name:?}; use rate, pool, both, zstd, steady or custom")
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Experiment 1.
    Offline,
    /// Experiment 2.
    TagSweep,
    /// Experiment 3.
    Live,
    /// Experiments 4 and 5.
    Sweep(SweepMode),
}

/// How `--max-points-per-record` becomes the capacity of the stream's one write buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferMode {
    /// The value as given. The same number as the reference, but there it is the trigger of
    /// each of the K per-stream buffers, and here it is the whole buffer.
    Total,
    /// The value times the pool size: as many points buffered in total as the reference's K
    /// buffers hold between them.
    PerStream,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Args {
    pub mode: Mode,
    /// A profile's name, or `all`.
    pub profile: String,
    pub points: usize,
    pub seed: u64,
    pub transport: Transport,
    pub compression: WriteStreamCompression,
    pub pool_size: usize,
    pub window: usize,
    pub chunk_bytes: usize,
    /// `None` for the default of the mode.
    pub byte_budget_mib: Option<usize>,
    /// `None` for the default of the mode.
    pub max_request_delay_ms: Option<u64>,
    pub max_points_per_record: usize,
    pub buffer_mode: BufferMode,
    pub max_run_secs: u64,
    pub step_secs: u64,
    /// `None` for the default of the sweep mode.
    pub warmup_secs: Option<u64>,
    pub batch_size: usize,
    pub channels: usize,
    /// `None` for the default of the sweep mode.
    pub producers: Option<usize>,
    /// Points per second for `--sweep custom`. `None` is uncapped.
    pub target_rate: Option<u64>,
    pub csv: Option<PathBuf>,
    pub label: String,
    pub log: Option<String>,
}

impl Args {
    /// The capacity of the write buffer for a pool of `pool_size` streams.
    pub fn buffer_points(&self, pool_size: usize) -> usize {
        match self.buffer_mode {
            BufferMode::Total => self.max_points_per_record,
            BufferMode::PerStream => self.max_points_per_record.saturating_mul(pool_size),
        }
    }

    pub fn byte_budget_bytes(&self, default_mib: usize) -> usize {
        self.byte_budget_mib
            .unwrap_or(default_mib)
            .saturating_mul(MIB)
    }

    pub fn max_request_delay(&self, default_ms: u64) -> Duration {
        Duration::from_millis(self.max_request_delay_ms.unwrap_or(default_ms))
    }

    pub fn max_run(&self) -> Duration {
        Duration::from_secs(self.max_run_secs)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    Help,
    Run(Box<Args>),
}

pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Command, String> {
    let mut values: HashMap<&'static str, String> = HashMap::new();
    let mut switches: Vec<&'static str> = Vec::new();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let Some(name) = arg.strip_prefix("--") else {
            return Err(format!("unexpected argument {arg:?}"));
        };
        if let Some(switch) = SWITCHES.iter().find(|switch| **switch == name) {
            switches.push(switch);
        } else if let Some(flag) = VALUE_FLAGS.iter().find(|flag| **flag == name) {
            let value = args
                .next()
                .ok_or_else(|| format!("--{name} needs a value"))?;
            if values.insert(flag, value).is_some() {
                return Err(format!("--{name} is given twice"));
            }
        } else {
            return Err(format!("unknown flag --{name}"));
        }
    }
    if switches.contains(&"help") {
        return Ok(Command::Help);
    }

    let sweep = values
        .get("sweep")
        .map(|s| SweepMode::parse(s))
        .transpose()?;
    let live = switches.contains(&"live");
    let tag_sweep = switches.contains(&"tag-sweep");
    let mode = match (sweep, live, tag_sweep) {
        (None, false, false) => Mode::Offline,
        (None, false, true) => Mode::TagSweep,
        (None, true, false) => Mode::Live,
        (Some(sweep), false, false) => Mode::Sweep(sweep),
        _ => return Err("choose one of --live, --sweep and --tag-sweep".to_string()),
    };

    let profile = values
        .get("profile")
        .cloned()
        .unwrap_or_else(|| "all".to_string());
    if profile != "all" && Profile::parse(&profile).is_none() {
        return Err(format!("unknown profile {profile:?}; see --help"));
    }

    let transport = match values.get("transport") {
        None => Transport::V2Grpc,
        Some(name) => name
            .parse::<Transport>()
            .map_err(|_| format!("unknown --transport {name:?}; use v1-http or v2-grpc"))?,
    };
    let compression = match values.get("compression").map(String::as_str) {
        None | Some("none") => WriteStreamCompression::None,
        Some("gzip") => WriteStreamCompression::Gzip,
        Some("zstd") => WriteStreamCompression::Zstd,
        Some(other) => {
            return Err(format!(
                "unknown --compression {other:?}; use none, gzip, or zstd"
            ))
        }
    };
    let buffer_mode = match values.get("buffer-mode").map(String::as_str) {
        None | Some("total") => BufferMode::Total,
        Some("per-stream") => BufferMode::PerStream,
        Some(other) => {
            return Err(format!(
                "unknown --buffer-mode {other:?}; use total or per-stream"
            ))
        }
    };
    let target_rate = match values.get("target-rate").map(String::as_str) {
        None | Some("uncapped") => None,
        Some(rate) => Some(positive(rate, "target-rate")?),
    };
    // A flag that a sweep would ignore is a mistake, and must not quietly measure the default.
    if values.contains_key("target-rate") && mode != Mode::Sweep(SweepMode::Custom) {
        return Err(
            "--target-rate is for --sweep custom; the other sweeps have their own targets"
                .to_string(),
        );
    }
    if values.contains_key("producers") && mode == Mode::Sweep(SweepMode::Steady) {
        return Err(
            "--sweep steady sets the producers of each row; use --sweep custom for another number"
                .to_string(),
        );
    }
    if let Mode::Sweep(sweep) = mode {
        if sweep != SweepMode::Custom {
            for flag in [
                "transport",
                "compression",
                "pool-size",
                "window",
                "chunk-bytes",
            ] {
                if values.contains_key(flag) {
                    return Err(format!(
                        "--{flag} is set by each step of --sweep {}; use --sweep custom to choose it",
                        sweep.name()
                    ));
                }
            }
        }
    }

    let number = |name: &'static str, default: u64| -> Result<u64, String> {
        values
            .get(name)
            .map_or(Ok(default), |value| integer(value, name))
    };
    let at_least_one = |name: &'static str, default: u64| -> Result<usize, String> {
        values
            .get(name)
            .map_or(Ok(default), |value| positive(value, name))
            .map(|value| value as usize)
    };
    let optional = |name: &'static str| -> Result<Option<u64>, String> {
        values
            .get(name)
            .map(|value| integer(value, name))
            .transpose()
    };

    Ok(Command::Run(Box::new(Args {
        mode,
        profile,
        points: number("points", 50_000)? as usize,
        seed: number("seed", 42)?,
        transport,
        compression,
        pool_size: at_least_one("pool-size", DEFAULT_POOL_SIZE as u64)?,
        window: at_least_one("window", DEFAULT_WINDOW as u64)?,
        chunk_bytes: at_least_one("chunk-bytes", DEFAULT_CHUNK_BYTES as u64)?,
        byte_budget_mib: values
            .get("byte-budget-mib")
            .map(|value| positive(value, "byte-budget-mib").map(|mib| mib as usize))
            .transpose()?,
        max_request_delay_ms: values
            .get("max-request-delay-ms")
            .map(|value| positive(value, "max-request-delay-ms"))
            .transpose()?,
        max_points_per_record: at_least_one(
            "max-points-per-record",
            DEFAULT_MAX_POINTS_PER_RECORD as u64,
        )?,
        buffer_mode,
        max_run_secs: at_least_one("max-run-secs", DEFAULT_MAX_RUN_SECS)? as u64,
        step_secs: at_least_one("step-secs", 5)? as u64,
        warmup_secs: optional("warmup-secs")?,
        batch_size: at_least_one("batch-size", 5_000)?,
        channels: at_least_one("channels", 8)?,
        producers: values
            .get("producers")
            .map(|value| positive(value, "producers").map(|n| n as usize))
            .transpose()?,
        target_rate,
        csv: values.get("csv").map(PathBuf::from),
        label: values
            .get("label")
            .cloned()
            .unwrap_or_else(|| "unlabelled".to_string()),
        log: values.get("log").cloned(),
    })))
}

fn integer(value: &str, name: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .map_err(|_| format!("--{name} {value:?} is not a whole number"))
}

fn positive(value: &str, name: &str) -> Result<u64, String> {
    match integer(value, name)? {
        0 => Err(format!("--{name} must be greater than zero")),
        value => Ok(value),
    }
}

pub fn help() -> String {
    let profiles: Vec<&str> = crate::ALL_PROFILES.iter().map(|p| p.name()).collect();
    format!(
        "\
The experiment harness of the v2 WriteStream transport. See the top of examples/v2_bench.rs for
the five experiments and their commands.

MODES (default: the offline wire-size table, experiment 1)
    --tag-sweep                  experiment 2: the offline 10-tags-per-series sweep
    --live                       experiment 3: one live single-shot run per profile
    --sweep <mode>               experiments 4 and 5, live: rate, pool, both, zstd (as in the
                                 reference), steady (experiment 5) or custom (one step)

WORKLOAD
    --profile <name|all>         [default: all] one of: {profiles}
    --points <n>                 [default: 50000]
    --seed <n>                   [default: 42]

STREAM (--live, --sweep custom; --pool-size and --chunk-bytes also shape the offline builder)
    --transport <v1-http|v2-grpc>  [default: v2-grpc]
    --compression <none|gzip|zstd> [default: none]
    --pool-size <K>              streams in the pool [default: {DEFAULT_POOL_SIZE}]
    --window <W>                 max_in_flight_messages per stream [default: {DEFAULT_WINDOW}]
    --chunk-bytes <S>            target_chunk_bytes [default: {DEFAULT_CHUNK_BYTES}]
    --byte-budget-mib <n>        max_in_flight_bytes [default: {LIVE_BYTE_BUDGET_MIB} for --live, \
{SWEEP_BYTE_BUDGET_MIB} for --sweep, {STEADY_BYTE_BUDGET_MIB} for --sweep steady]
    --max-request-delay-ms <n>   [default: {LIVE_REQUEST_DELAY_MS} for --live \
({LIVE_TINY_CHUNKS_REQUEST_DELAY_MS} for tiny-chunks), {SWEEP_REQUEST_DELAY_MS} for --sweep, \
{STEADY_REQUEST_DELAY_MS} for --sweep steady]
    --max-points-per-record <n>  capacity of the write buffer [default: \
{DEFAULT_MAX_POINTS_PER_RECORD}]
    --buffer-mode <total|per-stream>
                                 per-stream multiplies --max-points-per-record by the pool size
                                 [default: total]

SWEEPS
    --step-secs <n>              seconds of producing per step, after the warm-up [default: 5]
    --batch-size <n>             points per enqueue [default: 5000]
    --channels <n>               untagged noisy double channels [default: 8]
    --producers <n>              producer threads [default: 1; --sweep steady sets it per row]
    --warmup-secs <n>            producing before the measured window; with a warm-up the rate
                                 is that of the window and excludes the drain
                                 [default: 0; {STEADY_WARMUP_SECS} for --sweep steady]
    --target-rate <pts/s|uncapped>
                                 --sweep custom only [default: uncapped]

SAFETY AND OUTPUT
    --max-run-secs <n>           a live run that has not been answered in full by then is
                                 reported INCOMPLETE and the process exits with status 3
                                 [default: {DEFAULT_MAX_RUN_SECS}]
    --csv <path>                 append one row per run
    --label <text>               written to every CSV row, for example the branch name
    --log <directive>            enable the crate's logging, for example `info`
    --help                       print this

ENVIRONMENT (--live and --sweep)
    NOMINAL_TOKEN, NOMINAL_DATASET_RID, NOMINAL_API_URL. All three are required: this harness
    never falls back to the production API.

EXIT STATUS
    0 every run finished; 1 a run could not start; 2 bad arguments or environment;
    3 a run was INCOMPLETE; 4 a sweep stopped early on a rejection or an error
",
        profiles = profiles.join(", "),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str]) -> Result<Args, String> {
        match parse(args.iter().map(|arg| arg.to_string()))? {
            Command::Run(args) => Ok(*args),
            Command::Help => Err("help".to_string()),
        }
    }

    #[test]
    fn defaults_are_the_reference_harness_defaults() {
        let args = run(&[]).unwrap();
        assert_eq!(args.mode, Mode::Offline);
        assert_eq!(args.profile, "all");
        assert_eq!(args.points, 50_000);
        assert_eq!(args.seed, 42);
        assert_eq!(args.transport, Transport::V2Grpc);
        assert_eq!(args.compression, WriteStreamCompression::None);
        // `V2StreamOpts::default()` on the reference branch.
        assert_eq!(args.pool_size, 4);
        assert_eq!(args.window, 4);
        assert_eq!(args.chunk_bytes, 4 * 1024 * 1024);
        assert_eq!(args.byte_budget_bytes(LIVE_BYTE_BUDGET_MIB), 64 << 20);
        // `run_sweep` on the reference branch.
        assert_eq!(args.step_secs, 5);
        assert_eq!(args.batch_size, 5_000);
        assert_eq!(args.channels, 8);
        assert_eq!(args.byte_budget_bytes(SWEEP_BYTE_BUDGET_MIB), 128 << 20);
        assert_eq!(
            args.max_request_delay(SWEEP_REQUEST_DELAY_MS),
            Duration::from_millis(50)
        );
        assert_eq!(args.max_run_secs, 120);
        assert_eq!(args.buffer_points(16), 250_000);
        assert_eq!(args.csv, None);
    }

    #[test]
    fn the_reference_commands_parse() {
        let args = run(&[
            "--live",
            "--transport",
            "v2-grpc",
            "--profile",
            "noisy-signals",
            "--points",
            "100000",
            "--pool-size",
            "8",
            "--window",
            "2",
            "--chunk-bytes",
            "1048576",
            "--compression",
            "zstd",
        ])
        .unwrap();
        assert_eq!(args.mode, Mode::Live);
        assert_eq!(args.profile, "noisy-signals");
        assert_eq!(args.points, 100_000);
        assert_eq!(args.pool_size, 8);
        assert_eq!(args.window, 2);
        assert_eq!(args.chunk_bytes, 1 << 20);
        assert_eq!(args.compression, WriteStreamCompression::Zstd);

        let args = run(&["--live", "--transport", "v1-http"]).unwrap();
        assert_eq!(args.transport, Transport::V1Http);

        let args = run(&["--sweep", "pool", "--channels", "64", "--step-secs", "3"]).unwrap();
        assert_eq!(args.mode, Mode::Sweep(SweepMode::Pool));
        assert_eq!(args.channels, 64);
        assert_eq!(args.step_secs, 3);
        for mode in ["rate", "pool", "both", "zstd", "steady", "custom"] {
            let args = run(&["--sweep", mode]).unwrap();
            assert!(matches!(args.mode, Mode::Sweep(sweep) if sweep.name() == mode));
        }
    }

    #[test]
    fn this_harness_own_flags_parse() {
        let args = run(&[
            "--sweep",
            "custom",
            "--producers",
            "4",
            "--warmup-secs",
            "2",
            "--target-rate",
            "6000000",
            "--byte-budget-mib",
            "256",
            "--max-request-delay-ms",
            "100",
            "--max-points-per-record",
            "100000",
            "--buffer-mode",
            "per-stream",
            "--max-run-secs",
            "5",
            "--csv",
            "out.csv",
            "--label",
            "feat/v2-grpc-write-stream",
        ])
        .unwrap();
        assert_eq!(args.producers, Some(4));
        assert_eq!(args.warmup_secs, Some(2));
        assert_eq!(args.target_rate, Some(6_000_000));
        assert_eq!(args.byte_budget_bytes(SWEEP_BYTE_BUDGET_MIB), 256 << 20);
        assert_eq!(
            args.max_request_delay(SWEEP_REQUEST_DELAY_MS),
            Duration::from_millis(100)
        );
        assert_eq!(args.buffer_points(16), 1_600_000);
        assert_eq!(args.max_run(), Duration::from_secs(5));
        assert_eq!(args.csv, Some(PathBuf::from("out.csv")));
        assert_eq!(args.label, "feat/v2-grpc-write-stream");

        assert_eq!(run(&["--tag-sweep"]).unwrap().mode, Mode::TagSweep);
        let uncapped = run(&["--sweep", "custom", "--target-rate", "uncapped"]).unwrap();
        assert_eq!(uncapped.target_rate, None);
        assert_eq!(
            parse(["--help".to_string()]),
            Ok(Command::Help),
            "--help wins over everything else"
        );
    }

    #[test]
    fn mistakes_are_errors_and_not_defaults() {
        for (args, expected) in [
            (&["--pionts", "5"][..], "unknown flag --pionts"),
            (&["--points"][..], "--points needs a value"),
            (&["--points", "many"][..], "not a whole number"),
            (&["--points", "1", "--points", "2"][..], "given twice"),
            (&["--pool-size", "0"][..], "greater than zero"),
            (&["--max-run-secs", "0"][..], "greater than zero"),
            (&["--profile", "nosuch"][..], "unknown profile"),
            (&["--transport", "grpc"][..], "unknown --transport"),
            (&["--compression", "lz4"][..], "unknown --compression"),
            (&["--sweep", "everything"][..], "unknown --sweep"),
            (&["--sweep"][..], "--sweep needs a value"),
            (&["--buffer-mode", "big"][..], "unknown --buffer-mode"),
            (&["--live", "--sweep", "rate"][..], "choose one of"),
            (&["--live", "--tag-sweep"][..], "choose one of"),
            (
                &["--sweep", "pool", "--target-rate", "5"][..],
                "is for --sweep custom",
            ),
            (
                &["--live", "--target-rate", "5"][..],
                "is for --sweep custom",
            ),
            (
                &["--sweep", "steady", "--producers", "2"][..],
                "sets the producers of each row",
            ),
            (
                &["--sweep", "zstd", "--pool-size", "8"][..],
                "is set by each step of --sweep zstd",
            ),
            (
                &["--sweep", "steady", "--compression", "gzip"][..],
                "is set by each step of --sweep steady",
            ),
            (&["live"][..], "unexpected argument"),
        ] {
            let error = run(args).unwrap_err();
            assert!(error.contains(expected), "{args:?} gave {error:?}");
        }
    }

    #[test]
    fn help_names_every_flag() {
        let help = help();
        for flag in VALUE_FLAGS.iter().chain(SWITCHES) {
            assert!(
                help.contains(&format!("--{flag}")),
                "--{flag} is not in --help"
            );
        }
        for profile in crate::ALL_PROFILES {
            assert!(help.contains(profile.name()));
        }
    }
}
