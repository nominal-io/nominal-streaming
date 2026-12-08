//! The data profiles: what each channel of a run produces.
//!
//! Every profile varies one dimension of the data and keeps the rest at the baseline of the
//! `realistic` profile: quantized sensor readings, regular timestamps and channels that stay.
//!
//! A channel's points depend only on the seed, the profile, the channel's index and the point's
//! index, so the same arguments give the same data whatever the thread count or timing.
//! [`Plan::checksum`] lets a run prove it.

use nominal_streaming::types::ChannelDescriptor;

use crate::rng::mix;
use crate::rng::Rng;

/// The server's cap on values in one column, and the size of a `max-chunks` push.
pub const VALUES_PER_COLUMN: u64 = 50_000;
/// The server's cap on elements in one array value.
const ARRAY_LEN: usize = 999;
/// The server caps a string value at 64 KiB. The longest generated strings stop just short of it.
const MAX_STRING_BYTES: u64 = 65_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
/// One second after the Unix epoch, and 2200-01-01T00:00:00Z. Used by `--extreme-epochs`.
const EXTREME_EPOCHS_NS: [i64; 2] = [NANOS_PER_SECOND, 7_258_118_400 * NANOS_PER_SECOND];

const QUANTITIES: [&str; 8] = [
    "pressure",
    "temperature",
    "voltage",
    "current",
    "position",
    "flow_rate",
    "rpm",
    "vibration",
];
const STATES: [&str; 5] = ["IDLE", "ARMED", "RUNNING", "COOLDOWN", "FAULT"];

/// Makes a profile's channel at an index, with names under a scope.
type Build = fn(&Ctx, &str, usize) -> Channel;

/// A named profile. `build` makes the channel at an index.
pub struct Profile {
    pub name: &'static str,
    pub summary: &'static str,
    /// Used when `--channels` and `--rate` are not given.
    pub default_channels: usize,
    pub default_rate: f64,
    /// Settings the profile is meant to be run with. Printed at the start of a run.
    pub hint: Option<&'static str>,
    build: Build,
}

pub static PROFILES: [Profile; 13] = [
    Profile {
        name: "constant",
        summary: "best case: one constant value per channel, regular timestamps, few channels",
        default_channels: 8,
        default_rate: 10_000.0,
        hint: None,
        build: constant,
    },
    Profile {
        name: "realistic",
        summary: "a plausible sensor mix in place of real data: mostly smooth quantized doubles, \
                  some integers and state strings, three sample rates",
        default_channels: 500,
        default_rate: 10_000.0,
        hint: None,
        build: realistic,
    },
    Profile {
        name: "random-doubles",
        summary: "uniform random 64-bit patterns as doubles, with NaN payloads, +/-inf and \
                  subnormals",
        default_channels: 100,
        default_rate: 10_000.0,
        hint: None,
        build: random_doubles,
    },
    Profile {
        name: "noisy-signals",
        summary: "random walks with random low mantissa bits: sign and exponent repeat, the \
                  mantissa does not",
        default_channels: 100,
        default_rate: 10_000.0,
        hint: None,
        build: noisy_signals,
    },
    Profile {
        name: "irregular-timestamps",
        summary: "nanosecond jitter, gaps, duplicate and out-of-order timestamps \
                  (--extreme-epochs adds points in 1970 and 2200)",
        default_channels: 100,
        default_rate: 10_000.0,
        hint: None,
        build: irregular_timestamps,
    },
    Profile {
        name: "high-entropy-strings",
        summary: "unique random strings from a few bytes to 65 kB, with multi-byte UTF-8",
        default_channels: 50,
        default_rate: 5_000.0,
        hint: None,
        build: high_entropy_strings,
    },
    Profile {
        name: "max-arrays",
        summary: "999-element random double arrays and string arrays",
        default_channels: 4,
        default_rate: 200.0,
        hint: None,
        build: max_arrays,
    },
    Profile {
        name: "random-structs",
        summary: "random JSON objects: random keys and nesting, so no two share a shape",
        default_channels: 20,
        default_rate: 2_000.0,
        hint: None,
        build: random_structs,
    },
    Profile {
        name: "channel-churn",
        summary: "channels that get 1-2 points, then a new random tag value (--max-schemas \
                  bounds how many)",
        default_channels: 100,
        default_rate: 2_000.0,
        hint: Some(
            "--max-schemas 0 removes the bound, which takes a v2 stream past its 1000 schemas",
        ),
        build: channel_churn,
    },
    Profile {
        name: "type-flapping",
        summary: "the same channels pushed as integers, then doubles, then strings \
                  (--flap-every)",
        default_channels: 10,
        default_rate: 2_000.0,
        hint: None,
        build: type_flapping,
    },
    Profile {
        name: "tiny-chunks",
        summary: "baseline data on one channel, for a message per point",
        default_channels: 1,
        default_rate: 500.0,
        hint: Some(
            "pair with --max-request-delay-ms 0, which flushes after every point (and keeps the \
             library's two batch threads spinning)",
        ),
        build: baseline,
    },
    Profile {
        name: "max-chunks",
        summary: "baseline data pushed 50,000 points per channel at a time, so columns are full",
        default_channels: 8,
        default_rate: 1_000_000.0,
        // With timestamps of today, a full double column is 1.0 to 1.1 MB: 50,000 points of 20
        // to 22 bytes, depending on how many bytes the timestamps' nanoseconds take (20.0
        // measured at --rate max, 21.7 at a paced rate). The client fills a chunk to at most
        // 50 MiB less 64 KiB, which is 52.4 MB, so 53 columns pass it and 56 leave a margin.
        // They have to share one gRPC stream and one flush: channels are spread over the
        // streams by hash, and a flush closes its chunks.
        hint: Some(
            "for v2-grpc chunks at the size limit (50 MiB less 64 KiB), pair with --streams 1 \
             --channels 56 --max-points-per-record 2800000 --max-request-delay-ms 1000 \
             --chunk-bytes 50MiB --rate max: each flush then holds 56 full columns for the one \
             gRPC stream, 53 to 58 MiB, and its first chunk is cut at the limit",
        ),
        build: max_chunks,
    },
    Profile {
        name: "mixed",
        summary: "the ten data profiles above interleaved across channels",
        default_channels: 100,
        default_rate: 5_000.0,
        hint: None,
        build: mixed,
    },
];

/// The profiles `mixed` interleaves, with the name each one's channels carry.
static MIXED: [(&str, Build); 10] = [
    ("constant", constant),
    ("realistic", realistic),
    ("random-doubles", random_doubles),
    ("noisy-signals", noisy_signals),
    ("irregular-timestamps", irregular_timestamps),
    ("high-entropy-strings", high_entropy_strings),
    ("max-arrays", max_arrays),
    ("random-structs", random_structs),
    ("channel-churn", channel_churn),
    ("type-flapping", type_flapping),
];

pub fn find(name: &str) -> Option<&'static Profile> {
    PROFILES.iter().find(|profile| profile.name == name)
}

/// What a profile needs to know about the run.
#[derive(Debug, Clone, Copy)]
pub struct Ctx {
    pub seed: u64,
    /// Timestamp of every channel's first point, in nanoseconds since the Unix epoch.
    pub start_ns: i64,
    /// `type-flapping`: rounds between type changes.
    pub flap_every: u64,
    /// `channel-churn`: distinct channels across the run. Zero means no bound.
    pub max_schemas: u64,
    /// `irregular-timestamps`: also emit timestamps in 1970 and 2200.
    pub extreme_epochs: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Double(f64),
    Integer(i64),
    Uint64(u64),
    Text(String),
    /// A JSON object as text.
    Struct(String),
    DoubleArray(Vec<f64>),
    TextArray(Vec<String>),
}

impl Value {
    fn fold_into(&self, sum: u64) -> u64 {
        match self {
            Value::Double(value) => fold(sum, value.to_bits()),
            Value::Integer(value) => fold(sum, *value as u64),
            Value::Uint64(value) => fold(sum, *value),
            Value::Text(text) | Value::Struct(text) => fold_bytes(sum, text.as_bytes()),
            Value::DoubleArray(values) => values
                .iter()
                .fold(sum, |sum, value| fold(sum, value.to_bits())),
            Value::TextArray(values) => values
                .iter()
                .fold(sum, |sum, text| fold_bytes(sum, text.as_bytes())),
        }
    }
}

/// One step of the data checksum: FNV-1a over 64-bit words, rotated so high bits reach low ones.
fn fold(sum: u64, word: u64) -> u64 {
    (sum ^ word)
        .wrapping_mul(0x0000_0100_0000_01B3)
        .rotate_left(29)
}

fn fold_bytes(sum: u64, bytes: &[u8]) -> u64 {
    let sum = fold(sum, bytes.len() as u64);
    bytes.chunks(8).fold(sum, |sum, chunk| {
        let mut word = [0; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        fold(sum, u64::from_le_bytes(word))
    })
}

#[derive(Debug)]
pub struct Point {
    /// Nanoseconds since the Unix epoch.
    pub timestamp_ns: i64,
    pub value: Value,
}

/// How a channel produces values. `k` is the index of the point within its channel.
#[derive(Debug)]
enum Values {
    Constant(f64),
    Sensor(Sensor),
    Counter,
    /// A uint64 that grows by a thousand per point, like a microsecond clock.
    Clock,
    /// One of a few state names, changing now and then. Holds the current one.
    State(usize),
    RandomBits,
    /// A random walk. Holds the current level.
    NoisyWalk(f64),
    EntropyText,
    DoubleArray,
    TextArray,
    Struct,
    /// An integer, a double or a string, changing every `every` rounds.
    Flap {
        every: u64,
    },
}

impl Values {
    fn next(&mut self, rng: &mut Rng, k: u64, round: u64) -> Value {
        match self {
            Values::Constant(value) => Value::Double(*value),
            Values::Sensor(sensor) => Value::Double(sensor.sample(rng, k)),
            Values::Counter => Value::Integer(k as i64),
            Values::Clock => Value::Uint64(k * 1_000),
            Values::State(current) => {
                if rng.one_in(500) {
                    *current = rng.below(STATES.len() as u64) as usize;
                }
                Value::Text(STATES[*current].to_string())
            }
            Values::RandomBits => Value::Double(random_bits(rng)),
            Values::NoisyWalk(level) => {
                *level += (rng.unit() - 0.5) * 0.02;
                // Keep the sign, the exponent and the top 20 mantissa bits of the walk, and
                // replace the low 32 mantissa bits with noise.
                const LOW_BITS: u64 = 0xFFFF_FFFF;
                let noisy = (level.to_bits() & !LOW_BITS) | (rng.next_u64() & LOW_BITS);
                Value::Double(f64::from_bits(noisy))
            }
            Values::EntropyText => Value::Text(entropy_text(rng, k)),
            Values::DoubleArray => Value::DoubleArray(
                (0..ARRAY_LEN)
                    .map(|_| rng.unit() * 2_000.0 - 1_000.0)
                    .collect(),
            ),
            Values::TextArray => {
                Value::TextArray((0..ARRAY_LEN).map(|_| word(rng, 8, 32)).collect())
            }
            Values::Struct => Value::Struct(random_struct(rng)),
            Values::Flap { every } => match (round / *every) % 3 {
                0 => Value::Integer(k as i64),
                1 => Value::Double(k as f64 + 0.5),
                _ => Value::Text(format!("v{k}")),
            },
        }
    }
}

/// A sine with a little noise, rounded to the resolution of the sensor like an ADC reading.
#[derive(Debug)]
struct Sensor {
    offset: f64,
    amplitude: f64,
    /// Points per cycle.
    cycle: f64,
    resolution: f64,
}

impl Sensor {
    fn new(rng: &mut Rng) -> Self {
        Self {
            offset: rng.unit() * 1_000.0,
            amplitude: 1.0 + rng.unit() * 99.0,
            cycle: 200.0 + rng.unit() * 20_000.0,
            resolution: [0.1, 0.01, 0.001][rng.below(3) as usize],
        }
    }

    fn sample(&self, rng: &mut Rng, k: u64) -> f64 {
        let wave = (k as f64 * std::f64::consts::TAU / self.cycle).sin();
        // Up to one step of the resolution either way.
        let noise = (rng.unit() - 0.5) * 2.0 * self.resolution;
        ((self.offset + self.amplitude * wave + noise) / self.resolution).round() * self.resolution
    }
}

/// A uniformly random bit pattern. One in sixteen is a special value, which uniform patterns
/// almost never produce.
fn random_bits(rng: &mut Rng) -> f64 {
    let bits = rng.next_u64();
    match rng.below(64) {
        0 => f64::INFINITY,
        1 => f64::NEG_INFINITY,
        // NaN with a random sign and payload: every exponent bit set, mantissa not zero.
        2 => f64::from_bits(bits | 0x7FF0_0000_0000_0001),
        // Subnormal with a random sign: no exponent bit set, mantissa not zero.
        3 => f64::from_bits((bits & 0x800F_FFFF_FFFF_FFFF) | 1),
        _ => f64::from_bits(bits),
    }
}

/// A random string of mixed-width characters. Most are short, a few approach the server's cap.
/// It starts with the point's index, which makes every string of a channel unique.
fn entropy_text(rng: &mut Rng, k: u64) -> String {
    let bytes = match rng.below(1_000) {
        0 => rng.range(48_000, MAX_STRING_BYTES),
        1..=9 => rng.range(1_025, 8_192),
        10..=99 => rng.range(65, 1_024),
        _ => rng.range(1, 64),
    } as usize;
    let mut text = format!("{k:x}:");
    loop {
        let c = random_char(rng);
        if text.len() + c.len_utf8() > bytes {
            return text;
        }
        text.push(c);
    }
}

/// A character that takes one, two, three or four bytes in UTF-8, each a quarter of the time.
fn random_char(rng: &mut Rng) -> char {
    let code = match rng.below(4) {
        0 => rng.range(0x20, 0x7E),       // printable ASCII
        1 => rng.range(0xA1, 0x24F),      // Latin with diacritics
        2 => rng.range(0x4E00, 0x9FFF),   // CJK ideographs
        _ => rng.range(0x1F300, 0x1F5FF), // pictographs
    };
    char::from_u32(code as u32).expect("none of the ranges holds a surrogate")
}

/// A random lowercase alphanumeric word of `min..=max` characters.
fn word(rng: &mut Rng, min: u64, max: u64) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    (0..rng.range(min, max))
        .map(|_| ALPHABET[rng.below(ALPHABET.len() as u64) as usize] as char)
        .collect()
}

/// A random JSON object of at most 24 fields over up to four levels.
fn random_struct(rng: &mut Rng) -> String {
    let mut budget = 24;
    serde_json::Value::Object(random_object(rng, 0, &mut budget)).to_string()
}

fn random_object(
    rng: &mut Rng,
    depth: u32,
    budget: &mut u32,
) -> serde_json::Map<String, serde_json::Value> {
    let mut object = serde_json::Map::new();
    for field in 0..rng.range(1, 6) {
        if *budget == 0 {
            break;
        }
        *budget -= 1;
        // Objects and arrays stop at the fourth level.
        let value = match rng.below(if depth < 3 { 6 } else { 4 }) {
            0 => serde_json::Value::from(rng.unit() * 1e6),
            1 => serde_json::Value::from(rng.next_u64() as i64 >> 16),
            2 => serde_json::Value::from(word(rng, 1, 16)),
            3 => serde_json::Value::from(rng.one_in(2)),
            4 => serde_json::Value::Object(random_object(rng, depth + 1, budget)),
            _ => (0..rng.range(1, 4)).map(|_| rng.unit()).collect(),
        };
        // The field's position keeps keys unique within an object.
        object.insert(format!("{}{field}", word(rng, 2, 10)), value);
    }
    object
}

/// How a channel produces timestamps.
#[derive(Debug)]
enum Times {
    /// Point `k` is `k` periods after the start.
    Regular,
    Irregular {
        /// The sum of the gaps so far.
        gap_ns: i64,
        /// The previous timestamp, for duplicates.
        last_ns: i64,
        extreme_epochs: bool,
    },
}

enum Stamp {
    /// Nanoseconds after the start time of the run.
    AfterStart(i64),
    /// Nanoseconds since the Unix epoch.
    Absolute(i64),
}

impl Times {
    fn next(&mut self, rng: &mut Rng, k: u64, period_ns: i64) -> Stamp {
        let regular = k as i64 * period_ns;
        let Times::Irregular {
            gap_ns,
            last_ns,
            extreme_epochs,
        } = self
        else {
            return Stamp::AfterStart(regular);
        };
        if *extreme_epochs && rng.one_in(10_000) {
            return Stamp::Absolute(EXTREME_EPOCHS_NS[rng.below(2) as usize]);
        }
        let stamp = match rng.below(2_000) {
            // A gap of 1 to 5 seconds, which every later point keeps.
            0 => {
                *gap_ns += rng.range(1, 5) as i64 * NANOS_PER_SECOND;
                regular + *gap_ns
            }
            // 4%: the previous timestamp again.
            1..=80 => *last_ns,
            // 5%: up to a hundred periods late.
            81..=180 => (regular + *gap_ns - rng.range(1, 100) as i64 * period_ns).max(0),
            // The rest: up to half a period early or late.
            _ => regular + *gap_ns + rng.below(period_ns as u64) as i64 - period_ns / 2,
        };
        *last_ns = stamp;
        Stamp::AfterStart(stamp)
    }
}

/// Points a channel pushes each time its turn comes.
#[derive(Debug, Clone, Copy)]
enum Burst {
    One,
    OneOrTwo,
    Fixed(u64),
}

/// A channel that is replaced after every turn: each turn gets a new value of the `unit_id` tag.
#[derive(Debug)]
struct Churn {
    seed: u64,
    next: u64,
    /// Distinct tag values before they repeat. Zero means they never do.
    limit: u64,
}

/// One channel of a run.
#[derive(Debug)]
pub struct Channel {
    /// Position in the plan.
    index: usize,
    descriptor: ChannelDescriptor,
    values: Values,
    times: Times,
    rng: Rng,
    /// The channel only pushes in rounds divisible by this, to sample it more slowly.
    every: u64,
    burst: Burst,
    churn: Option<Churn>,
    start_ns: i64,
    period_ns: i64,
    points: u64,
    checksum: u64,
}

impl Channel {
    fn new(
        ctx: &Ctx,
        scope: &str,
        quantity: &str,
        i: usize,
        values: impl FnOnce(&mut Rng) -> Values,
    ) -> Self {
        let mut rng = Rng::new(mix(ctx.seed, i as u64));
        let values = values(&mut rng);
        Self {
            index: 0,
            descriptor: ChannelDescriptor::with_tags(
                format!("bench.{scope}.{quantity}_{i:04}"),
                [("vehicle", "bench-01")],
            ),
            values,
            times: Times::Regular,
            rng,
            every: 1,
            burst: Burst::One,
            churn: None,
            start_ns: ctx.start_ns,
            period_ns: 1,
            points: 0,
            checksum: 0,
        }
    }

    pub fn descriptor(&self) -> &ChannelDescriptor {
        &self.descriptor
    }

    /// Whether to open a writer for each turn and drop it afterwards, which flushes it: the
    /// channel is about to be replaced, or the turn is a whole column.
    pub fn single_use_writer(&self) -> bool {
        self.churn.is_some() || matches!(self.burst, Burst::Fixed(_))
    }

    /// Points per round on average.
    pub fn points_per_round(&self) -> f64 {
        let burst = match self.burst {
            Burst::One => 1.0,
            Burst::OneOrTwo => 1.5,
            Burst::Fixed(points) => points as f64,
        };
        burst / self.every as f64
    }

    /// Appends this channel's points for `round` to `out`, at most `limit` of them.
    pub fn visit(&mut self, round: u64, limit: u64, out: &mut Vec<Point>) {
        if !round.is_multiple_of(self.every) || limit == 0 {
            return;
        }
        if let Some(churn) = &mut self.churn {
            let unit_id = mix(churn.seed, churn.next);
            self.checksum = fold(self.checksum, unit_id);
            self.descriptor = ChannelDescriptor::with_tags(
                self.descriptor.name.clone(),
                [
                    ("vehicle", "bench-01".to_string()),
                    ("unit_id", format!("{unit_id:016x}")),
                ],
            );
            churn.next += 1;
            if churn.next == churn.limit {
                churn.next = 0;
            }
        }
        let burst = match self.burst {
            Burst::One => 1,
            Burst::OneOrTwo => self.rng.range(1, 2),
            Burst::Fixed(points) => points,
        };
        for _ in 0..burst.min(limit) {
            let stamp = self.times.next(&mut self.rng, self.points, self.period_ns);
            let value = self.values.next(&mut self.rng, self.points, round);
            // The checksum takes timestamps relative to the start, so it doesn't depend on when
            // the run started.
            let (timestamp_ns, stamp_word) = match stamp {
                Stamp::AfterStart(offset) => (self.start_ns + offset, offset),
                Stamp::Absolute(timestamp) => (timestamp, timestamp),
            };
            self.checksum = value.fold_into(fold(self.checksum, stamp_word as u64));
            out.push(Point {
                timestamp_ns,
                value,
            });
            self.points += 1;
        }
    }
}

fn baseline(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    let quantity = QUANTITIES[i % QUANTITIES.len()];
    Channel::new(ctx, scope, quantity, i, |rng| {
        Values::Sensor(Sensor::new(rng))
    })
}

fn constant(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    Channel::new(ctx, scope, "setpoint", i, |_| Values::Constant(42.0))
}

fn realistic(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    let mut channel = match i % 20 {
        0..=15 => baseline(ctx, scope, i),
        16 | 17 => Channel::new(ctx, scope, "cycle_count", i, |_| Values::Counter),
        18 => Channel::new(ctx, scope, "uptime_us", i, |_| Values::Clock),
        _ => Channel::new(ctx, scope, "state", i, |_| Values::State(0)),
    };
    // A tenth of the channels are sampled every round, three tenths every tenth round and the
    // rest every hundredth, like a few fast sensors among much slow housekeeping.
    channel.every = match i % 10 {
        0 => 1,
        1..=3 => 10,
        _ => 100,
    };
    channel
}

fn random_doubles(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    let quantity = QUANTITIES[i % QUANTITIES.len()];
    Channel::new(ctx, scope, quantity, i, |_| Values::RandomBits)
}

fn noisy_signals(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    let quantity = QUANTITIES[i % QUANTITIES.len()];
    Channel::new(ctx, scope, quantity, i, |rng| {
        Values::NoisyWalk(100.0 + rng.unit() * 900.0)
    })
}

fn irregular_timestamps(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    let mut channel = baseline(ctx, scope, i);
    channel.times = Times::Irregular {
        gap_ns: 0,
        last_ns: 0,
        extreme_epochs: ctx.extreme_epochs,
    };
    channel
}

fn high_entropy_strings(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    Channel::new(ctx, scope, "message", i, |_| Values::EntropyText)
}

fn max_arrays(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    if i.is_multiple_of(2) {
        Channel::new(ctx, scope, "spectrum", i, |_| Values::DoubleArray)
    } else {
        Channel::new(ctx, scope, "labels", i, |_| Values::TextArray)
    }
}

fn random_structs(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    Channel::new(ctx, scope, "record", i, |_| Values::Struct)
}

fn channel_churn(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    let mut channel = baseline(ctx, scope, i);
    channel.burst = Burst::OneOrTwo;
    channel.churn = Some(Churn {
        seed: channel.rng.next_u64(),
        next: 0,
        // Set by the plan, which knows how many channels share `max_schemas`.
        limit: 0,
    });
    channel
}

fn type_flapping(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    Channel::new(ctx, scope, "value", i, |_| Values::Flap {
        every: ctx.flap_every,
    })
}

fn max_chunks(ctx: &Ctx, scope: &str, i: usize) -> Channel {
    let mut channel = baseline(ctx, scope, i);
    channel.burst = Burst::Fixed(VALUES_PER_COLUMN);
    channel
}

fn mixed(ctx: &Ctx, _scope: &str, i: usize) -> Channel {
    let which = i % MIXED.len();
    let (name, build) = MIXED[which];
    // Each interleaved profile draws from its own seed, so its channels don't repeat another's.
    let ctx = Ctx {
        seed: mix(ctx.seed, which as u64 + 1),
        ..*ctx
    };
    build(&ctx, &format!("mixed.{name}"), i / MIXED.len())
}

/// The channels of a run, in order.
#[derive(Debug)]
pub struct Plan {
    pub channels: Vec<Channel>,
    /// Points per round on average, over every channel.
    pub points_per_round: f64,
    /// Nanoseconds of data time per round.
    pub round_ns: f64,
    /// Whether any channel changes type during the run.
    pub flaps: bool,
    /// Channels that are replaced after each turn, and how many distinct ones each cycles
    /// through (zero for no bound).
    pub churning: usize,
    pub churn_limit: u64,
}

impl Plan {
    /// `rate` is the target in points per second across the whole plan. It sets how far apart
    /// timestamps are, so that data time advances at the rate the points are pushed.
    pub fn new(profile: &Profile, ctx: &Ctx, channels: usize, rate: Option<f64>) -> Self {
        let mut channels: Vec<Channel> = (0..channels)
            .map(|i| {
                let mut channel = (profile.build)(ctx, profile.name, i);
                channel.index = i;
                channel
            })
            .collect();
        let points_per_round: f64 = channels.iter().map(Channel::points_per_round).sum();
        // With no target rate, timestamps advance as if a round took a millisecond.
        let round_ns = rate.map_or(1e6, |rate| points_per_round / rate * 1e9);
        let churning = channels.iter().filter(|c| c.churn.is_some()).count();
        let churn_limit = match ctx.max_schemas {
            0 => 0,
            max_schemas => (max_schemas / churning.max(1) as u64).max(1),
        };
        for channel in &mut channels {
            channel.period_ns = ((round_ns / channel.points_per_round()).round() as i64).max(1);
            if let Some(churn) = &mut channel.churn {
                churn.limit = churn_limit;
            }
        }
        Self {
            flaps: channels
                .iter()
                .any(|c| matches!(c.values, Values::Flap { .. })),
            channels,
            points_per_round,
            round_ns,
            churning,
            churn_limit,
        }
    }

    /// A checksum of every timestamp and value the channels have generated. The order channels
    /// are given in doesn't matter.
    pub fn checksum<'a>(channels: impl IntoIterator<Item = &'a Channel>) -> u64 {
        channels.into_iter().fold(0, |sum, channel| {
            sum.wrapping_add(mix(channel.checksum ^ channel.points, channel.index as u64))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx(seed: u64) -> Ctx {
        Ctx {
            seed,
            start_ns: 1_700_000_000 * NANOS_PER_SECOND,
            flap_every: 3,
            max_schemas: 40,
            extreme_epochs: true,
        }
    }

    /// Runs `rounds` rounds of a small plan and returns its points, by channel.
    fn generate(profile: &Profile, ctx: &Ctx, rounds: u64) -> (Plan, Vec<Vec<Point>>) {
        let mut plan = Plan::new(profile, ctx, 20, Some(1_000.0));
        let limit = if profile.name == "max-chunks" {
            7
        } else {
            u64::MAX
        };
        let points = plan
            .channels
            .iter_mut()
            .map(|channel| {
                let mut points = Vec::new();
                for round in 0..rounds {
                    channel.visit(round, limit, &mut points);
                }
                points
            })
            .collect();
        (plan, points)
    }

    #[test]
    fn the_same_seed_gives_the_same_data() {
        for profile in &PROFILES {
            let (first, _) = generate(profile, &ctx(1), 12);
            let (again, _) = generate(profile, &ctx(1), 12);
            let (other, _) = generate(profile, &ctx(2), 12);
            let sum = Plan::checksum(&first.channels);
            assert_eq!(sum, Plan::checksum(&again.channels), "{}", profile.name);
            if profile.name != "constant" && profile.name != "type-flapping" {
                assert_ne!(sum, Plan::checksum(&other.channels), "{}", profile.name);
            }
        }
    }

    #[test]
    fn the_checksum_ignores_the_start_time_and_channel_order() {
        let profile = find("mixed").unwrap();
        let (mut plan, _) = generate(profile, &ctx(5), 12);
        let sum = Plan::checksum(&plan.channels);
        plan.channels.reverse();
        assert_eq!(sum, Plan::checksum(&plan.channels));

        let later = Ctx {
            start_ns: 1_800_000_000 * NANOS_PER_SECOND,
            ..ctx(5)
        };
        let (later, _) = generate(profile, &later, 12);
        assert_eq!(sum, Plan::checksum(&later.channels));
    }

    #[test]
    fn every_profile_stays_within_the_server_limits() {
        for profile in &PROFILES {
            let (_, channels) = generate(profile, &ctx(3), 300);
            for point in channels.iter().flatten() {
                assert!(point.timestamp_ns > 0, "{}", profile.name);
                match &point.value {
                    Value::Text(text) => assert!(text.len() <= MAX_STRING_BYTES as usize),
                    Value::Struct(json) => {
                        let parsed: serde_json::Value = serde_json::from_str(json).unwrap();
                        assert!(parsed.is_object());
                    }
                    Value::DoubleArray(values) => assert_eq!(values.len(), ARRAY_LEN),
                    Value::TextArray(values) => {
                        assert_eq!(values.len(), ARRAY_LEN);
                        assert!(values.iter().all(|text| text.len() <= 256));
                    }
                    Value::Double(_) | Value::Integer(_) | Value::Uint64(_) => {}
                }
            }
        }
    }

    #[test]
    fn random_doubles_include_the_special_values() {
        let mut rng = Rng::new(11);
        let values: Vec<f64> = (0..10_000).map(|_| random_bits(&mut rng)).collect();
        assert!(values.contains(&f64::INFINITY));
        assert!(values.contains(&f64::NEG_INFINITY));
        assert!(values.iter().any(|v| v.is_nan()));
        assert!(values.iter().any(|v| v.is_subnormal()));
        assert!(values.iter().any(|v| v.is_normal()));
    }

    #[test]
    fn noisy_signals_keep_sign_and_exponent() {
        let (_, channels) = generate(find("noisy-signals").unwrap(), &ctx(4), 200);
        for points in &channels {
            let bits: Vec<u64> = points
                .iter()
                .map(|point| match point.value {
                    Value::Double(value) => value.to_bits(),
                    _ => panic!("noisy-signals pushes doubles"),
                })
                .collect();
            assert!(bits.windows(2).all(|pair| pair[0] >> 52 == pair[1] >> 52));
            assert!(bits.windows(2).all(|pair| pair[0] as u32 != pair[1] as u32));
        }
    }

    #[test]
    fn irregular_timestamps_repeat_and_go_backwards() {
        let (_, channels) = generate(find("irregular-timestamps").unwrap(), &ctx(6), 2_000);
        let stamps: Vec<i64> = channels[0].iter().map(|point| point.timestamp_ns).collect();
        assert!(stamps.windows(2).any(|pair| pair[0] == pair[1]));
        assert!(stamps.windows(2).any(|pair| pair[0] > pair[1]));
        assert!(stamps.iter().any(|stamp| *stamp % 1_000 != 0));
    }

    #[test]
    fn strings_are_unique_and_multi_byte() {
        let (_, channels) = generate(find("high-entropy-strings").unwrap(), &ctx(7), 500);
        let mut texts: Vec<&str> = channels[0]
            .iter()
            .map(|point| match &point.value {
                Value::Text(text) => text.as_str(),
                _ => panic!("high-entropy-strings pushes strings"),
            })
            .collect();
        assert!(texts.iter().any(|text| !text.is_ascii()));
        assert!(texts.iter().any(|text| text.len() > 1_024));
        texts.sort_unstable();
        texts.dedup();
        assert_eq!(texts.len(), 500);
    }

    #[test]
    fn churn_replaces_the_channel_each_turn_within_its_bound() {
        let profile = find("channel-churn").unwrap();
        let mut plan = Plan::new(profile, &ctx(8), 20, None);
        assert_eq!(plan.churn_limit, 2);
        let channel = &mut plan.channels[0];
        assert!(channel.single_use_writer());
        let mut seen = Vec::new();
        let mut points = Vec::new();
        for round in 0..6 {
            channel.visit(round, u64::MAX, &mut points);
            seen.push(channel.descriptor().clone());
        }
        assert!((6..=12).contains(&points.len()));
        assert_ne!(seen[0], seen[1]);
        assert_eq!(seen[0], seen[2]);
        seen.sort();
        seen.dedup();
        assert_eq!(seen.len(), 2);
    }

    #[test]
    fn type_flapping_cycles_through_three_types() {
        let (_, channels) = generate(find("type-flapping").unwrap(), &ctx(9), 9);
        let kinds: Vec<u8> = channels[0]
            .iter()
            .map(|point| match point.value {
                Value::Integer(_) => 0,
                Value::Double(_) => 1,
                Value::Text(_) => 2,
                _ => panic!("type-flapping pushes integers, doubles and strings"),
            })
            .collect();
        assert_eq!(kinds, [0, 0, 0, 1, 1, 1, 2, 2, 2]);
    }

    #[test]
    fn realistic_channels_are_sampled_at_three_rates() {
        let (plan, channels) = generate(find("realistic").unwrap(), &ctx(10), 100);
        let counts: Vec<usize> = channels.iter().map(Vec::len).collect();
        assert_eq!(&counts[..5], [100, 10, 10, 10, 1]);
        assert!((plan.points_per_round - 2.72).abs() < 1e-9);
        // 2.72 points per round at 1000 points/s is a round every 2.72 ms.
        assert!((plan.round_ns - 2_720_000.0).abs() < 1.0);
        let stamps: Vec<i64> = channels[1].iter().map(|point| point.timestamp_ns).collect();
        assert_eq!(stamps[1] - stamps[0], 27_200_000);
    }

    #[test]
    fn max_chunks_pushes_a_full_column_per_turn() {
        let mut plan = Plan::new(find("max-chunks").unwrap(), &ctx(12), 2, None);
        let mut points = Vec::new();
        plan.channels[0].visit(0, u64::MAX, &mut points);
        assert_eq!(points.len() as u64, VALUES_PER_COLUMN);
        assert!(plan.channels[0].single_use_writer());
    }

    #[test]
    fn mixed_interleaves_every_data_profile() {
        let plan = Plan::new(find("mixed").unwrap(), &ctx(13), 20, None);
        let names: Vec<&str> = plan
            .channels
            .iter()
            .map(|channel| channel.descriptor().name.as_str())
            .collect();
        for (i, (name, _)) in MIXED.iter().enumerate() {
            assert!(names[i].starts_with(&format!("bench.mixed.{name}.")));
            assert!(names[i + MIXED.len()].ends_with("_0001"));
        }
        assert!(plan.flaps);
        assert_eq!(plan.churning, 2);
    }
}
