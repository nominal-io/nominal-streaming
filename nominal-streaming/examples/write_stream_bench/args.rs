//! Command-line arguments: parsing, defaults and `--help`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;
use std::time::UNIX_EPOCH;

use nominal_streaming::prelude::*;
use nominal_streaming::write_stream::WriteStreamCompression;

use crate::profiles;
use crate::profiles::Profile;

const DEFAULT_PROFILE: &str = "realistic";
const DEFAULT_DURATION: Duration = Duration::from_secs(10);
const DEFAULT_FLAP_EVERY: u64 = 200;
/// `channel-churn` stays at half of a v2 stream's 1000 schemas unless told otherwise.
const DEFAULT_SCHEMAS_PER_STREAM: u64 = 500;
const DEFAULT_RUNTIME_THREADS: usize = 4;
/// The year 2200. Later start times would leave little room before `i64` nanoseconds run out.
const MAX_START_SECONDS: i64 = 7_258_118_400;

/// Flags that take a value.
const VALUE_FLAGS: [&str; 28] = [
    "--target",
    "--dataset-rid",
    "--base-url",
    "--transport",
    "--streams",
    "--window",
    "--chunk-bytes",
    "--budget-bytes",
    "--compression",
    "--max-points-per-record",
    "--max-request-delay-ms",
    "--max-buffered-requests",
    "--dispatchers",
    "--runtime-threads",
    "--profile",
    "--channels",
    "--rate",
    "--duration",
    "--points",
    "--seed",
    "--writers",
    "--start-time",
    "--flap-every",
    "--max-schemas",
    "--csv",
    "--note",
    "--log",
    "--drain-timeout",
];
/// Flags that don't.
const SWITCHES: [&str; 2] = ["--no-settle", "--extreme-epochs"];

pub enum Target {
    Core {
        token: BearerToken,
        dataset_rid: ResourceIdentifier,
    },
    File(PathBuf),
    Discard,
}

/// A run, with every default filled in.
pub struct Config {
    pub target: Target,
    /// Includes the transport and its options.
    pub opts: NominalStreamOpts,
    pub runtime_threads: usize,
    pub profile: &'static Profile,
    pub channels: usize,
    /// Points per second across all channels. `None` pushes as fast as `push()` allows.
    pub rate: Option<f64>,
    pub duration: Option<Duration>,
    pub points: Option<u64>,
    pub seed: u64,
    pub writers: usize,
    pub start_ns: i64,
    pub flap_every: u64,
    pub settle: bool,
    pub max_schemas: u64,
    pub extreme_epochs: bool,
    pub drain_timeout: Option<Duration>,
    pub csv: Option<PathBuf>,
    pub log: Option<String>,
    pub note: Option<String>,
    /// The arguments as given, to print with the configuration. The token is never among them.
    pub command_line: String,
}

pub enum Command {
    Run(Box<Config>),
    Help,
    ListProfiles,
}

/// Parses the arguments after the program name. `env` looks up an environment variable.
pub fn parse(
    args: impl IntoIterator<Item = String>,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Command, String> {
    let args: Vec<String> = args.into_iter().collect();
    let mut given = Given {
        command_line: args.join(" "),
        ..Given::default()
    };
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_string())),
            None => (arg.as_str(), None),
        };
        if flag == "-h" || flag == "--help" {
            return Ok(Command::Help);
        } else if flag == "--list-profiles" {
            return Ok(Command::ListProfiles);
        } else if let Some(switch) = SWITCHES.iter().find(|switch| **switch == flag) {
            given.switches.push(*switch);
        } else if let Some(name) = VALUE_FLAGS.iter().find(|name| **name == flag) {
            let value = inline
                .or_else(|| args.next())
                .ok_or_else(|| format!("{flag} needs a value"))?;
            given.values.insert(*name, value);
        } else {
            return Err(format!("unknown argument {arg:?}"));
        }
    }
    given
        .into_config(env)
        .map(|config| Command::Run(Box::new(config)))
}

/// The flags as text, before defaults.
#[derive(Default)]
struct Given {
    values: HashMap<&'static str, String>,
    switches: Vec<&'static str>,
    command_line: String,
}

impl Given {
    fn text(&self, flag: &str) -> Option<&str> {
        self.values.get(flag).map(String::as_str)
    }

    /// A whole number, with the suffixes [`parse_count`] takes.
    fn count(&self, flag: &str) -> Result<Option<u64>, String> {
        self.text(flag)
            .map(|text| {
                parse_count(text).ok_or_else(|| format!("{flag}: {text:?} is not a whole number"))
            })
            .transpose()
    }

    fn at_least_one(&self, flag: &str) -> Result<Option<usize>, String> {
        match self.count(flag)? {
            Some(0) => Err(format!("{flag} must be at least 1")),
            count => Ok(count.map(|count| count as usize)),
        }
    }

    fn seconds(&self, flag: &str) -> Result<Option<Duration>, String> {
        self.text(flag)
            .map(|text| match text.parse::<f64>() {
                Ok(seconds) if seconds > 0.0 && seconds.is_finite() => {
                    Ok(Duration::from_secs_f64(seconds))
                }
                _ => Err(format!(
                    "{flag}: {text:?} is not a positive number of seconds"
                )),
            })
            .transpose()
    }

    fn into_config(self, env: &dyn Fn(&str) -> Option<String>) -> Result<Config, String> {
        let transport = match self.text("--transport") {
            Some(name) => name.parse::<Transport>().map_err(|e| e.to_string())?,
            None => Transport::default(),
        };
        let target = self.target(env)?;
        if transport == Transport::V2Grpc && !matches!(target, Target::Core { .. }) {
            return Err(
                "--transport v2-grpc needs --target core: the v2 transport has no file output \
                 and no file fallback yet. Use --transport v1-http to write a file."
                    .to_string(),
            );
        }

        let mut write_stream = WriteStreamOpts::default();
        if let Some(streams) = self.at_least_one("--streams")? {
            write_stream = write_stream.with_streams(streams);
        }
        if let Some(window) = self.at_least_one("--window")? {
            write_stream = write_stream.with_max_in_flight_messages(window);
        }
        if let Some(bytes) = self.at_least_one("--chunk-bytes")? {
            write_stream = write_stream.with_target_chunk_bytes(bytes);
        }
        if let Some(bytes) = self.at_least_one("--budget-bytes")? {
            write_stream = write_stream.with_max_in_flight_bytes(bytes);
        }
        match self.text("--compression") {
            None | Some("none") => {}
            Some("gzip") => {
                write_stream = write_stream.with_compression(WriteStreamCompression::Gzip)
            }
            Some("zstd") => {
                write_stream = write_stream.with_compression(WriteStreamCompression::Zstd)
            }
            Some(other) => {
                return Err(format!(
                    "--compression: {other:?} is not none, gzip or zstd"
                ))
            }
        }
        let max_schemas = match self.count("--max-schemas")? {
            Some(max_schemas) => max_schemas,
            None => DEFAULT_SCHEMAS_PER_STREAM * write_stream.streams as u64,
        };

        let mut opts = NominalStreamOpts::default()
            .with_transport(transport)
            .with_write_stream_opts(write_stream);
        if let Some(points) = self.at_least_one("--max-points-per-record")? {
            opts = opts.with_max_points_per_record(points);
        }
        if let Some(millis) = self.count("--max-request-delay-ms")? {
            opts = opts.with_max_request_delay(Duration::from_millis(millis));
        }
        if let Some(requests) = self.count("--max-buffered-requests")? {
            opts = opts.with_max_buffered_requests(requests as usize);
        }
        if let Some(dispatchers) = self.at_least_one("--dispatchers")? {
            opts = opts.with_request_dispatcher_tasks(dispatchers);
        }
        let base_url = self
            .text("--base-url")
            .map(str::to_string)
            .or_else(|| env("NOMINAL_BASE_URL"))
            .or_else(|| env("NOMINAL_API_URL"));
        if let Some(base_url) = base_url {
            opts = opts.with_base_api_url(base_url);
        }

        let profile = self.text("--profile").unwrap_or(DEFAULT_PROFILE);
        let profile = profiles::find(profile).ok_or_else(|| {
            format!("unknown profile {profile:?}; --list-profiles prints the choices")
        })?;
        let rate = match self.text("--rate") {
            None => Some(profile.default_rate),
            Some("max") => None,
            Some(text) => match parse_count(text) {
                Some(0) => None,
                Some(rate) => Some(rate as f64),
                None => return Err(format!("--rate: {text:?} is not a number or max")),
            },
        };
        let points = self.at_least_one("--points")?.map(|points| points as u64);
        let duration = match self.seconds("--duration")? {
            None if points.is_none() => Some(DEFAULT_DURATION),
            duration => duration,
        };
        // Whole seconds, so regular timestamps stay round numbers.
        let start_seconds: i64 = match self.text("--start-time") {
            None | Some("now") => UNIX_EPOCH.elapsed().map_or(0, |now| now.as_secs() as i64),
            Some(text) => text
                .parse()
                .ok()
                .filter(|seconds| (1..=MAX_START_SECONDS).contains(seconds))
                .ok_or_else(|| format!("--start-time: {text:?} is not now or Unix seconds"))?,
        };

        Ok(Config {
            target,
            opts,
            runtime_threads: self
                .at_least_one("--runtime-threads")?
                .unwrap_or(DEFAULT_RUNTIME_THREADS),
            profile,
            channels: self
                .at_least_one("--channels")?
                .unwrap_or(profile.default_channels),
            rate,
            duration,
            points,
            seed: match self.text("--seed") {
                Some(text) => text
                    .parse()
                    .map_err(|_| format!("--seed: {text:?} is not an unsigned 64-bit number"))?,
                None => 1,
            },
            writers: self.at_least_one("--writers")?.unwrap_or(1),
            start_ns: start_seconds * 1_000_000_000,
            flap_every: self
                .at_least_one("--flap-every")?
                .map_or(DEFAULT_FLAP_EVERY, |rounds| rounds as u64),
            settle: !self.switches.contains(&"--no-settle"),
            max_schemas,
            extreme_epochs: self.switches.contains(&"--extreme-epochs"),
            drain_timeout: self.seconds("--drain-timeout")?,
            csv: self.text("--csv").map(PathBuf::from),
            log: self.text("--log").map(str::to_string),
            note: self.text("--note").map(str::to_string),
            command_line: self.command_line,
        })
    }

    fn target(&self, env: &dyn Fn(&str) -> Option<String>) -> Result<Target, String> {
        match self.text("--target") {
            None => Err("--target is required: core, file:<path> or discard".to_string()),
            Some("discard") => Ok(Target::Discard),
            Some("core") => {
                let token = env("NOMINAL_TOKEN").ok_or(
                    "--target core reads the token from the NOMINAL_TOKEN environment variable, \
                     which is not set",
                )?;
                let dataset_rid = self
                    .text("--dataset-rid")
                    .map(str::to_string)
                    .or_else(|| env("NOMINAL_DATASET_RID"))
                    .ok_or("--target core needs --dataset-rid or NOMINAL_DATASET_RID")?;
                Ok(Target::Core {
                    // The error isn't shown: it could repeat the token.
                    token: BearerToken::new(&token)
                        .map_err(|_| "NOMINAL_TOKEN is not a valid bearer token")?,
                    dataset_rid: ResourceIdentifier::new(&dataset_rid)
                        .map_err(|e| format!("dataset RID {dataset_rid:?} is not valid: {e}"))?,
                })
            }
            Some(other) => match other.strip_prefix("file:") {
                Some(path) if !path.is_empty() => Ok(Target::File(PathBuf::from(path))),
                _ => Err(format!(
                    "--target: {other:?} is not core, file:<path> or discard"
                )),
            },
        }
    }
}

/// Parses a count such as `250000`, `250_000`, `250k`, `2M`, `1.5M` or `4MiB`.
pub fn parse_count(text: &str) -> Option<u64> {
    let text = text.replace('_', "");
    let number = text.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let multiplier: u64 = match &text[number.len()..] {
        "" => 1,
        "k" | "K" => 1_000,
        "m" | "M" => 1_000_000,
        "g" | "G" => 1_000_000_000,
        "Ki" | "KiB" => 1 << 10,
        "Mi" | "MiB" => 1 << 20,
        "Gi" | "GiB" => 1 << 30,
        _ => return None,
    };
    if let Ok(whole) = number.parse::<u64>() {
        return whole.checked_mul(multiplier);
    }
    // A fraction is fine as long as the result is whole: 1.5M, 0.5MiB.
    let count = number.parse::<f64>().ok()? * multiplier as f64;
    ((0.0..=u64::MAX as f64).contains(&count) && count.fract() == 0.0).then_some(count as u64)
}

/// A byte count the way the flags take it: `4MiB` when it is whole mebibytes.
fn mebibytes(bytes: usize) -> String {
    const MIB: usize = 1 << 20;
    if bytes.is_multiple_of(MIB) {
        format!("{}MiB", bytes / MIB)
    } else {
        bytes.to_string()
    }
}

pub fn list_profiles() -> String {
    let mut out = String::new();
    for profile in &profiles::PROFILES {
        out.push_str(&format!("{:<22}{}\n", profile.name, profile.summary));
    }
    out
}

pub fn help() -> String {
    let opts = NominalStreamOpts::default();
    let ws = &opts.write_stream;
    format!(
        "\
Replays synthetic data through the nominal-streaming writers at a controlled rate, over either
transport, and reports what was sustained.

USAGE
    cargo run --release --example write_stream_bench -- --target <target> [options]

TARGET
    --target core                Stream to Nominal Core. The token is read from NOMINAL_TOKEN.
    --target file:<path>         Write an Avro file. Needs no server. v1-http only.
    --target discard             Build requests and throw them away. No I/O, so it measures the
                                 generator and the client's own buffering. v1-http only.
    --dataset-rid <rid>          Dataset to write to [env: NOMINAL_DATASET_RID]
    --base-url <url>             API base URL [env: NOMINAL_BASE_URL]
                                 [default: {base_url}]

TRANSPORT
    --transport <name>           v1-http or v2-grpc [default: {transport}]
    --max-points-per-record <n>  Points buffered before a flush is forced [default: {max_points}]
    --max-request-delay-ms <ms>  Longest a point waits for a fuller batch [default: {delay_ms}].
                                 On v2-grpc use 250 or more: every flush sends at least one
                                 chunk per gRPC stream, and a flush every {delay_ms} ms is more
                                 often than the server is expected to answer, which keeps the
                                 window full whatever the rate.
  v1-http only
    --dispatchers <n>            Requests sent at once [default: {dispatchers}]
    --max-buffered-requests <n>  Requests that may wait for a dispatcher [default: {buffered}]
  v2-grpc only
    --streams <K>                gRPC streams in the pool, 1 to 64. A channel is pinned to one of
                                 them by a hash, and each holds at most 1,000 schemas (channel +
                                 tags + type), so use at least schemas / 850 [default: {streams}]
    --window <W>                 Messages sent and unanswered per stream, schema declarations
                                 included [default: {window}]
    --chunk-bytes <S>            Size a chunk is closed before it would pass. Every flush also
                                 closes its chunks, so they are often smaller [default: {chunk}]
    --budget-bytes <B>           Encoded chunk bytes built and not yet answered before the
                                 stream takes no more, and push() waits [default: {budget}]
    --compression <codec>        none, gzip or zstd [default: none]
  --target core only
    --runtime-threads <n>        Tokio worker threads [default: {runtime_threads}]

LOAD
    --profile <name>             The data to push; --list-profiles describes each
                                 [default: {profile}]
    --channels <N>               Channels [default: set by the profile]
    --rate <points/s>            Total across all channels. 0 or max pushes as fast as push()
                                 allows [default: set by the profile]
    --duration <secs>            Stop pushing after this long [default: {duration} unless
                                 --points is given]
    --points <n>                 Stop after this many points. With this, the same arguments and
                                 seed push the same points, and print the same data checksum.
    --seed <u64>                 Seed of the generator [default: 1]
    --writers <threads>          Threads that push. Channels are dealt out among them [default: 1]
    --start-time <unix secs>     Timestamp of the first point [default: now]
    --flap-every <rounds>        type-flapping: points per channel between type changes
                                 [default: {flap_every}]
    --no-settle                  type-flapping: change type without first waiting for the stream
                                 to send what it holds. The stream's buffer panics when one
                                 channel has two types in it, so expect this to end the run.
    --max-schemas <n>            channel-churn: distinct channels over the run, 0 for no bound
                                 [default: {schemas} per v2 stream]
    --extreme-epochs             irregular-timestamps: add points stamped 1970 and 2200

OUTPUT
    --csv <path>                 Also write the report rows to a CSV file
    --note <text>                Printed with the configuration. Use it for what this tool can't
                                 see: server settings, the network, the dataset.
    --log <directive>            Print the library's log, for example warn or debug
    --drain-timeout <secs>       Stop waiting for points to be acknowledged after this long, and
                                 exit with status 3 [default: wait without limit, as dropping a
                                 stream does]. It covers the waits after the last push and
                                 before a type change, not a push() that blocks: on v2-grpc a
                                 server that stops answering holds the writers for as long as it
                                 does, past --duration, and the rows keep showing it.
    --list-profiles              Describe the profiles
    -h, --help                   Print this

Numbers take _ separators and the suffixes k, M, G, KiB, MiB and GiB: --rate 2M --chunk-bytes 4MiB.

WHAT IS REPORTED
    One row a second, and a summary at the end. A row is marked run if points were pushed in
    its second, settle if the run was paused before a type change, and drain after the last push.
    pushed        Points handed to the writers, and the rate against --rate. If the generator
                  falls more than a second behind, it restarts its schedule instead of bursting
                  to catch up, and the summary says how much time it gave up.
    push blocked  Time in writer calls that took over 1 ms (plus 1 us per point, for a
                  push of many points), and the share of the writer threads' time spent in
                  writer calls at all.
    delivered     Points the target took: requests answered or written on v1-http, points
                  acknowledged on v2-grpc. Backlog is what was pushed and has no answer yet.
    lost          Points in failed v1 requests, or dropped or refused on v2-grpc.
    v2            From the stream's own counters (write_stream_metrics):
                  in flight      Messages sent and unanswered now, schema declarations included.
                  budget held    Bytes of --budget-bytes in use now.
                  ack p50, p99   Time from a chunk's latest send to its acceptance, over the
                                 whole run. Each is the upper edge of a histogram bucket, at
                                 most 1/16 above the true value; 69 minutes and above is one
                                 bucket, shown as >=69 min (4294967.296 in the CSV). Time a
                                 chunk waited to be sent, or to be sent again, is not in it.
                  reconnects     gRPC streams opened after a stream's first, routine ones
                                 included.
                  stream errors  gRPC streams that ended abnormally. A routine end isn't one.
                  replayed       Chunks sent again on a new gRPC stream. If the server had
                                 written one before the stream ended, its points are duplicated.
                  dropped        Chunks the transport built and then dropped, and their points:
                                 the server rejected the chunk or a schema it uses, a stream
                                 ended on it, or its stream's task stopped. A chunk rejected
                                 for the token is kept and sent again, so it isn't one.
                  refused        Points the client dropped before sending: a value or channel
                                 over a limit, a missing or out-of-range timestamp, no room
                                 for the channel's schema, or a schema the server has refused
                                 for good.
    cpu, rss      Of this process: from /proc on Linux and from ps elsewhere.
    drain         After the last push: how long until every point had an answer, then how long
                  dropping the stream took.
    In the CSV, counters are totals since the start, and the *_per_s, push_* and cpu columns
    cover the time since the previous row.

EXIT STATUS
    0    The run finished. Points may still have been lost: the summary says.
    1    The stream or the CSV file couldn't be set up.
    2    The arguments were wrong.
    3    Points were still unanswered at --drain-timeout.
    101  A thread panicked.

RECORD WITH EACH RUN
    The configuration printed at the start covers the client. Server settings change what a run
    measures and the tool can't see them, so put them in --note: ingest feature flags, the
    Kafka linger, the number of channel-writer pods.
    For a v1 baseline to compare v2-grpc against, the measurement plan uses
    --dispatchers 12 --max-request-delay-ms 250.

EXAMPLES
    # No server: the realistic profile at 100,000 points/s into a file
    write_stream_bench --target file:/tmp/bench.avro --rate 100k

    # The v1 baseline, then v2 on the same data
    write_stream_bench --target core --transport v1-http --dispatchers 12 \\
        --max-request-delay-ms 250 --rate 500k --duration 900 --csv v1.csv
    write_stream_bench --target core --transport v2-grpc --streams 8 --window 4 \\
        --max-request-delay-ms 250 --rate 500k --duration 900 --csv v2.csv
",
        base_url = opts.base_api_url,
        transport = opts.transport,
        max_points = opts.max_points_per_record,
        delay_ms = opts.max_request_delay.as_millis(),
        dispatchers = opts.request_dispatcher_tasks,
        buffered = opts.max_buffered_requests,
        streams = ws.streams,
        window = ws.max_in_flight_messages,
        chunk = mebibytes(ws.target_chunk_bytes),
        budget = mebibytes(ws.max_in_flight_bytes),
        runtime_threads = DEFAULT_RUNTIME_THREADS,
        profile = DEFAULT_PROFILE,
        duration = DEFAULT_DURATION.as_secs(),
        flap_every = DEFAULT_FLAP_EVERY,
        schemas = DEFAULT_SCHEMAS_PER_STREAM,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_args(args: &[&str], env: &[(&str, &str)]) -> Result<Config, String> {
        let env = |name: &str| {
            env.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        };
        match parse(args.iter().map(|arg| arg.to_string()), &env)? {
            Command::Run(config) => Ok(*config),
            _ => Err("not a run".to_string()),
        }
    }

    #[test]
    fn counts_take_separators_and_suffixes() {
        assert_eq!(parse_count("250_000"), Some(250_000));
        assert_eq!(parse_count("250k"), Some(250_000));
        assert_eq!(parse_count("2M"), Some(2_000_000));
        assert_eq!(parse_count("1.5M"), Some(1_500_000));
        assert_eq!(parse_count("4MiB"), Some(4 << 20));
        assert_eq!(parse_count("0.5Ki"), Some(512));
        assert_eq!(parse_count("18446744073709551615"), Some(u64::MAX));
        assert_eq!(parse_count("1.5"), None);
        assert_eq!(parse_count("-1"), None);
        assert_eq!(parse_count("12parsecs"), None);
        assert_eq!(parse_count(""), None);
    }

    #[test]
    fn a_file_target_needs_no_environment() {
        let config = parse_args(&["--target", "file:/tmp/out.avro"], &[]).unwrap();
        assert!(matches!(&config.target, Target::File(path) if path.ends_with("out.avro")));
        assert_eq!(config.opts.transport, Transport::V1Http);
        assert_eq!(config.profile.name, DEFAULT_PROFILE);
        assert_eq!(config.duration, Some(DEFAULT_DURATION));
        assert_eq!(config.rate, Some(config.profile.default_rate));
        assert!(config.settle);
    }

    #[test]
    fn flags_reach_the_stream_options() {
        let config = parse_args(
            &[
                "--target=core",
                "--transport=v2-grpc",
                "--streams",
                "8",
                "--window=2",
                "--chunk-bytes",
                "4MiB",
                "--budget-bytes=256MiB",
                "--compression",
                "gzip",
                "--max-points-per-record",
                "50k",
                "--max-request-delay-ms",
                "0",
                "--dispatchers",
                "12",
                "--rate",
                "max",
                "--points",
                "1M",
                "--no-settle",
            ],
            &[
                ("NOMINAL_TOKEN", "token"),
                ("NOMINAL_DATASET_RID", "ri.catalog.main.dataset.abc"),
                ("NOMINAL_BASE_URL", "http://localhost:1234/api"),
            ],
        )
        .unwrap();
        assert!(matches!(config.target, Target::Core { .. }));
        assert_eq!(config.opts.transport, Transport::V2Grpc);
        assert_eq!(config.opts.write_stream.streams, 8);
        assert_eq!(config.opts.write_stream.max_in_flight_messages, 2);
        assert_eq!(config.opts.write_stream.target_chunk_bytes, 4 << 20);
        assert_eq!(config.opts.write_stream.max_in_flight_bytes, 256 << 20);
        assert_eq!(
            config.opts.write_stream.compression,
            WriteStreamCompression::Gzip
        );
        assert_eq!(config.opts.max_points_per_record, 50_000);
        assert_eq!(config.opts.max_request_delay, Duration::ZERO);
        assert_eq!(config.opts.request_dispatcher_tasks, 12);
        assert_eq!(config.opts.base_api_url, "http://localhost:1234/api");
        assert_eq!(config.rate, None);
        assert_eq!(config.points, Some(1_000_000));
        assert_eq!(config.duration, None);
        assert_eq!(config.max_schemas, 8 * DEFAULT_SCHEMAS_PER_STREAM);
        assert!(!config.settle);
    }

    #[test]
    fn v2_refuses_a_file_target() {
        for target in ["file:/tmp/out.avro", "discard"] {
            let error = parse_args(&["--target", target, "--transport", "v2-grpc"], &[])
                .err()
                .unwrap();
            assert!(error.contains("no file output"), "{error}");
        }
    }

    #[test]
    fn mistakes_are_named() {
        let error = |args: &[&str]| parse_args(args, &[]).err().unwrap();
        assert!(error(&[]).contains("--target is required"));
        assert!(error(&["--target", "core"]).contains("NOMINAL_TOKEN"));
        assert!(error(&["--target", "tape"]).contains("\"tape\""));
        assert!(error(&["--target", "discard", "--frobnicate"]).contains("--frobnicate"));
        assert!(error(&["--target", "discard", "--rate"]).contains("needs a value"));
        assert!(error(&["--target", "discard", "--profile", "x"]).contains("--list-profiles"));
        assert!(error(&["--target", "discard", "--transport", "grpc"]).contains("v2-grpc"));
        assert!(error(&["--target", "discard", "--writers", "0"]).contains("at least 1"));
        assert!(error(&["--target", "discard", "--duration", "-3"]).contains("positive"));
    }

    #[test]
    fn help_and_the_profile_list_cover_every_flag_and_profile() {
        let help = help();
        for flag in VALUE_FLAGS.iter().chain(&SWITCHES) {
            assert!(help.contains(flag), "{flag} is missing from --help");
        }
        let list = list_profiles();
        assert_eq!(list.lines().count(), profiles::PROFILES.len());
        assert!(matches!(
            parse(["--help".to_string()], &|_| None),
            Ok(Command::Help)
        ));
        assert!(matches!(
            parse(["--list-profiles".to_string()], &|_| None),
            Ok(Command::ListProfiles)
        ));
    }
}
