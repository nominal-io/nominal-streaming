//! Seeded, deterministic adversarial data generator and encoding/streaming benchmark (RFC §7.2).
//!
//! Usage:
//! - Offline encode/size/compression comparison (v1 raw + zstd-1 vs v2 columnar raw):
//!   `cargo run --release --example v2_bench -- --profile all --points 50000 --seed 42`
//! - Live end-to-end streaming run (reads `NOMINAL_TOKEN`, `NOMINAL_DATASET_RID`, optional `NOMINAL_API_URL`):
//!   `cargo run --release --example v2_bench -- --live --transport v2-grpc --profile noisy-signals --points 100000`

use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;

use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::io::nominal::scout::api::proto::array_points::ArrayType;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::io::nominal::scout::api::proto::ArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::Channel;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoints;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::Points;
use nominal_api::tonic::io::nominal::scout::api::proto::Series;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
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
use nominal_streaming::client::PRODUCTION_API_URL;
use nominal_streaming::prelude::*;
use nominal_streaming::stream::NominalDatasetStreamBuilder;
use nominal_streaming::types::IntoPoints;
use prost::Message;

const ZSTD_LEVEL: i32 = 1;
const BASE_EPOCH_SECS: i64 = 1_765_000_000;

/// Deterministic SplitMix64 PRNG so every benchmark profile is 100% reproducible.
#[derive(Clone, Debug)]
struct SeededRng {
    state: u64,
}

impl SeededRng {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn next_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper.max(1)
    }

    fn next_f64_unit(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
    }

    fn next_utf8_string(&mut self, target_bytes: usize) -> String {
        const ALPHABET: &[char] = &[
            'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', '0', '1', '2', '3', '4', '5', 'é', 'Ω', '🚀',
        ];
        let mut out = String::with_capacity(target_bytes);
        while out.len() < target_bytes {
            let ch = ALPHABET[self.next_range(ALPHABET.len())];
            if out.len() + ch.len_utf8() > target_bytes {
                out.push('x');
            } else {
                out.push(ch);
            }
        }
        out
    }
}

#[derive(Clone, Copy, Debug)]
enum Profile {
    BestCase,
    RandomDoubles,
    NoisySignals,
    IrregularTimestamps,
    HighEntropyStrings,
    MaxArrays,
    RandomStructs,
    ChannelTagChurn,
    TypeFlapping,
    TinyChunks,
    MaxChunks,
    MixedWorstCase,
}

const ALL_PROFILES: &[Profile] = &[
    Profile::BestCase,
    Profile::RandomDoubles,
    Profile::NoisySignals,
    Profile::IrregularTimestamps,
    Profile::HighEntropyStrings,
    Profile::MaxArrays,
    Profile::RandomStructs,
    Profile::ChannelTagChurn,
    Profile::TypeFlapping,
    Profile::TinyChunks,
    Profile::MaxChunks,
    Profile::MixedWorstCase,
];

impl Profile {
    fn name(self) -> &'static str {
        match self {
            Self::BestCase => "best-case",
            Self::RandomDoubles => "random-doubles",
            Self::NoisySignals => "noisy-signals",
            Self::IrregularTimestamps => "irregular-timestamps",
            Self::HighEntropyStrings => "high-entropy-strings",
            Self::MaxArrays => "max-arrays",
            Self::RandomStructs => "random-structs",
            Self::ChannelTagChurn => "channel-tag-churn",
            Self::TypeFlapping => "type-flapping",
            Self::TinyChunks => "tiny-chunks",
            Self::MaxChunks => "max-chunks",
            Self::MixedWorstCase => "mixed-worst-case",
        }
    }

    fn parse(name: &str) -> Option<Self> {
        ALL_PROFILES.iter().copied().find(|p| p.name() == name)
    }
}

fn generate_entries(
    profile: Profile,
    points: usize,
    seed: u64,
) -> Vec<(ChannelDescriptor, PointsType)> {
    let mut rng = SeededRng::new(seed);
    match profile {
        Profile::BestCase => {
            let channels = 4;
            let per_ch = (points / channels).max(1);
            (0..channels)
                .map(|c| {
                    let pts = (0..per_ch)
                        .map(|i| DoublePoint {
                            timestamp: Some(Timestamp {
                                seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                                nanos: ((i % 1000) * 1_000_000) as i32,
                            }),
                            value: 100.0 + c as f64,
                        })
                        .collect::<Vec<_>>();
                    (
                        ChannelDescriptor::new(format!("const_{c}")),
                        pts.into_points(),
                    )
                })
                .collect()
        }
        Profile::RandomDoubles => {
            let mut pts = Vec::with_capacity(points);
            for i in 0..points {
                let bits = match i % 32 {
                    0 => f64::INFINITY.to_bits(),
                    1 => f64::NEG_INFINITY.to_bits(),
                    2 => 0x7ff8_0000_0000_0001u64 | (rng.next_u64() & 0x0007_ffff_ffff_ffff),
                    3 => rng.next_u64() & 0x000f_ffff_ffff_ffff, // subnormal
                    _ => rng.next_u64(),
                };
                pts.push(DoublePoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                        nanos: ((i % 1000) * 1_000_000) as i32,
                    }),
                    value: f64::from_bits(bits),
                });
            }
            vec![(ChannelDescriptor::new("rand_f64"), pts.into_points())]
        }
        Profile::NoisySignals => {
            let mut walk = 1000.0_f64;
            let mut pts = Vec::with_capacity(points);
            for i in 0..points {
                walk += (rng.next_f64_unit() - 0.5) * 0.01;
                // Inject entropy into low 36 mantissa bits while keeping sign+exponent steady.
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
            vec![(ChannelDescriptor::new("noisy_signal"), pts.into_points())]
        }
        Profile::IrregularTimestamps => {
            let mut pts = Vec::with_capacity(points);
            let mut sec = BASE_EPOCH_SECS;
            for i in 0..points {
                let ts = match i % 10 {
                    0 => Timestamp {
                        seconds: sec,
                        nanos: 0,
                    }, // duplicate / zero nanos
                    1 => Timestamp {
                        seconds: sec - (rng.next_range(1000) as i64),
                        nanos: (rng.next_range(1_000_000_000)) as i32,
                    }, // out of order
                    2 => Timestamp {
                        seconds: 946_684_800 + (rng.next_range(100_000) as i64),
                        nanos: (rng.next_range(1_000_000_000)) as i32,
                    }, // year 2000 epoch jump
                    _ => {
                        sec += rng.next_range(60) as i64;
                        Timestamp {
                            seconds: sec,
                            nanos: (rng.next_range(1_000_000_000)) as i32,
                        }
                    }
                };
                pts.push(DoublePoint {
                    timestamp: Some(ts),
                    value: i as f64 * 0.1,
                });
            }
            vec![(ChannelDescriptor::new("irregular_ts"), pts.into_points())]
        }
        Profile::HighEntropyStrings => {
            let count = points.clamp(1, 2_000);
            let mut pts = Vec::with_capacity(count);
            for i in 0..count {
                let len = match i % 5 {
                    0 => 16,
                    1 => 128,
                    2 => 512,
                    3 => 2048,
                    _ => 8192,
                };
                pts.push(StringPoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: (rng.next_range(1_000_000_000)) as i32,
                    }),
                    value: rng.next_utf8_string(len),
                });
            }
            vec![(
                ChannelDescriptor::new("high_entropy_str"),
                pts.into_points(),
            )]
        }
        Profile::MaxArrays => {
            let count = (points / 500).clamp(1, 200);
            let mut double_arrays = Vec::with_capacity(count);
            let mut string_arrays = Vec::with_capacity(count);
            for i in 0..count {
                let ts = Some(Timestamp {
                    seconds: BASE_EPOCH_SECS + i as i64,
                    nanos: 0,
                });
                let d_vals: Vec<f64> = (0..999).map(|_| rng.next_f64_unit() * 1e6).collect();
                let s_vals: Vec<String> = (0..999).map(|_| rng.next_utf8_string(32)).collect();
                double_arrays.push(DoubleArrayPoint {
                    timestamp: ts,
                    value: d_vals,
                });
                string_arrays.push(StringArrayPoint {
                    timestamp: ts,
                    value: s_vals,
                });
            }
            vec![
                (
                    ChannelDescriptor::new("max_double_arr"),
                    double_arrays.into_points(),
                ),
                (
                    ChannelDescriptor::new("max_string_arr"),
                    string_arrays.into_points(),
                ),
            ]
        }
        Profile::RandomStructs => {
            let count = points.clamp(1, 5_000);
            let mut pts = Vec::with_capacity(count);
            for i in 0..count {
                let k1 = rng.next_utf8_string(8);
                let k2 = rng.next_utf8_string(8);
                let v = rng.next_u64();
                let json = format!(r#"{{"{k1}":{{"{k2}":{v},"idx":{i}}}}}"#);
                pts.push(StructPoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: 0,
                    }),
                    json_string: json,
                });
            }
            vec![(ChannelDescriptor::new("rand_struct"), pts.into_points())]
        }
        Profile::ChannelTagChurn => {
            let num_channels = points.clamp(1, 1_200);
            (0..num_channels)
                .map(|i| {
                    let desc = ChannelDescriptor::with_tags(
                        format!("churn_{i}"),
                        [
                            ("run", format!("r_{}", rng.next_u64() % 100_000)),
                            ("sensor", format!("s_{i}")),
                        ],
                    );
                    let pts = vec![DoublePoint {
                        timestamp: Some(Timestamp {
                            seconds: BASE_EPOCH_SECS + i as i64,
                            nanos: 0,
                        }),
                        value: i as f64,
                    }];
                    (desc, pts.into_points())
                })
                .collect()
        }
        Profile::TypeFlapping => {
            let count = (points / 3).max(1);
            let desc = ChannelDescriptor::new("flapping_channel");
            let ints: Vec<IntegerPoint> = (0..count)
                .map(|i| IntegerPoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: 1,
                    }),
                    value: i as i64,
                })
                .collect();
            let doubles: Vec<DoublePoint> = (0..count)
                .map(|i| DoublePoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: 2,
                    }),
                    value: i as f64 * 0.5,
                })
                .collect();
            let strings: Vec<StringPoint> = (0..count)
                .map(|i| StringPoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: 3,
                    }),
                    value: format!("val_{i}"),
                })
                .collect();
            vec![
                (desc.clone(), ints.into_points()),
                (desc.clone(), doubles.into_points()),
                (desc, strings.into_points()),
            ]
        }
        Profile::TinyChunks => {
            let count = points.clamp(1, 2_000);
            (0..count)
                .map(|i| {
                    (
                        ChannelDescriptor::new("tiny_ch"),
                        vec![DoublePoint {
                            timestamp: Some(Timestamp {
                                seconds: BASE_EPOCH_SECS + i as i64,
                                nanos: 0,
                            }),
                            value: i as f64,
                        }]
                        .into_points(),
                    )
                })
                .collect()
        }
        Profile::MaxChunks => {
            let channels = (points / 50_000).max(1);
            (0..channels)
                .map(|c| {
                    let pts: Vec<DoublePoint> = (0..50_000)
                        .map(|i| DoublePoint {
                            timestamp: Some(Timestamp {
                                seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                                nanos: ((i % 1000) * 1_000_000) as i32,
                            }),
                            value: (c * 50_000 + i) as f64,
                        })
                        .collect();
                    (
                        ChannelDescriptor::new(format!("max_ch_{c}")),
                        pts.into_points(),
                    )
                })
                .collect()
        }
        Profile::MixedWorstCase => {
            let sub = (points / 5).max(1);
            let mut entries = Vec::new();
            entries.extend(generate_entries(Profile::RandomDoubles, sub, seed ^ 1));
            entries.extend(generate_entries(Profile::NoisySignals, sub, seed ^ 2));
            entries.extend(generate_entries(
                Profile::IrregularTimestamps,
                sub,
                seed ^ 3,
            ));
            entries.extend(generate_entries(Profile::HighEntropyStrings, sub, seed ^ 4));
            entries.extend(generate_entries(Profile::RandomStructs, sub, seed ^ 5));
            entries
        }
    }
}

fn to_v1_request(entries: &[(ChannelDescriptor, PointsType)]) -> WriteRequestNominal {
    let series = entries
        .iter()
        .map(|(desc, pts)| Series {
            channel: Some(Channel {
                name: desc.name.clone(),
            }),
            tags: desc
                .tags
                .as_ref()
                .map(|t| t.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default(),
            points: Some(Points {
                points_type: Some(pts.clone()),
            }),
        })
        .collect();
    WriteRequestNominal {
        series,
        session_name: None,
    }
}

fn to_v2_chunk(entries: &[(ChannelDescriptor, PointsType)]) -> WriteChunk {
    let mut channels = Vec::with_capacity(entries.len());
    for (idx, (_, pts)) in entries.iter().enumerate() {
        let schema_id = (idx as u32) + 1;
        let (timestamps, values) = match pts {
            PointsType::DoublePoints(DoublePoints { points }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::Doubles(Doubles {
                    values: points.iter().map(|p| p.value).collect(),
                }),
            ),
            PointsType::StringPoints(StringPoints { points }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::Strings(Strings {
                    values: points.iter().map(|p| p.value.clone()).collect(),
                }),
            ),
            PointsType::IntegerPoints(IntegerPoints { points }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::Ints(Ints {
                    values: points.iter().map(|p| p.value).collect(),
                }),
            ),
            PointsType::StructPoints(StructPoints { points }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::Structs(Structs {
                    values: points.iter().map(|p| p.json_string.clone()).collect(),
                }),
            ),
            PointsType::ArrayPoints(ArrayPoints {
                array_type: Some(ArrayType::DoubleArrayPoints(DoubleArrayPoints { points })),
            }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::DoubleArrays(DoubleArrays {
                    arrays: points
                        .iter()
                        .map(|p| DoubleArray {
                            values: p.value.clone(),
                        })
                        .collect(),
                }),
            ),
            PointsType::ArrayPoints(ArrayPoints {
                array_type: Some(ArrayType::StringArrayPoints(StringArrayPoints { points })),
            }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::StringArrays(StringArrays {
                    arrays: points
                        .iter()
                        .map(|p| StringArray {
                            values: p.value.clone(),
                        })
                        .collect(),
                }),
            ),
            _ => continue,
        };
        channels.push(ChannelData {
            schema_id,
            data: Some(channel_data::Data::Points(PointData {
                axes: Some(AxisValues {
                    domain: Some(axis_values::Domain::Time(TimeAxisValues { timestamps })),
                }),
                values: Some(Values {
                    values: Some(values),
                }),
            })),
        });
    }
    WriteChunk { channels }
}

fn count_points(entries: &[(ChannelDescriptor, PointsType)]) -> usize {
    entries
        .iter()
        .map(|(_, pts)| match pts {
            PointsType::DoublePoints(p) => p.points.len(),
            PointsType::StringPoints(p) => p.points.len(),
            PointsType::IntegerPoints(p) => p.points.len(),
            PointsType::Uint64Points(p) => p.points.len(),
            PointsType::StructPoints(p) => p.points.len(),
            PointsType::ArrayPoints(p) => match &p.array_type {
                Some(ArrayType::DoubleArrayPoints(p)) => p.points.len(),
                Some(ArrayType::StringArrayPoints(p)) => p.points.len(),
                None => 0,
            },
        })
        .sum()
}

fn run_offline_profile(profile: Profile, points: usize, seed: u64) {
    let entries = generate_entries(profile, points, seed);
    let actual_points = count_points(&entries);

    let v1_start = Instant::now();
    let v1_req = to_v1_request(&entries);
    let v1_raw = v1_req.encode_to_vec();
    let v1_zstd = zstd::bulk::compress(&v1_raw, ZSTD_LEVEL).expect("zstd compress");
    let v1_ms = v1_start.elapsed().as_secs_f64() * 1000.0;

    let v2_start = Instant::now();
    let v2_chunk = to_v2_chunk(&entries);
    let v2_raw = v2_chunk.encode_to_vec();
    let v2_zstd = zstd::bulk::compress(&v2_raw, ZSTD_LEVEL).expect("zstd compress");
    let v2_ms = v2_start.elapsed().as_secs_f64() * 1000.0;

    let v1_ratio = v1_raw.len() as f64 / v1_zstd.len().max(1) as f64;
    let v2_ratio = v2_raw.len() as f64 / v2_zstd.len().max(1) as f64;
    let raw_saving = v2_raw.len() as f64 / v1_raw.len().max(1) as f64;

    println!(
        "{:<22} {:>8} {:>11} {:>11} {:>6.2}x {:>11} {:>11} {:>6.2}x {:>6.2}x {:>7.1} {:>7.1}",
        profile.name(),
        actual_points,
        v1_raw.len(),
        v1_zstd.len(),
        v1_ratio,
        v2_raw.len(),
        v2_zstd.len(),
        v2_ratio,
        raw_saving,
        v1_ms,
        v2_ms,
    );
}

fn run_live(
    profile: Profile,
    points: usize,
    seed: u64,
    transport: StreamTransport,
    v2_opts: V2StreamOpts,
) {
    let token = BearerToken::new(
        &std::env::var("NOMINAL_TOKEN").expect("NOMINAL_TOKEN must be set for --live"),
    )
    .expect("invalid NOMINAL_TOKEN");
    let dataset_rid = ResourceIdentifier::new(
        &std::env::var("NOMINAL_DATASET_RID").expect("NOMINAL_DATASET_RID must be set for --live"),
    )
    .expect("invalid NOMINAL_DATASET_RID");
    let api_url = std::env::var("NOMINAL_API_URL").unwrap_or_else(|_| PRODUCTION_API_URL.into());

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let entries = generate_entries(profile, points, seed);
    let actual_points = count_points(&entries);

    let opts = NominalStreamOpts::default()
        .with_base_api_url(api_url)
        .with_transport(transport)
        .with_v2_opts(v2_opts)
        .with_max_request_delay(if matches!(profile, Profile::TinyChunks) {
            Duration::from_millis(1)
        } else {
            Duration::from_millis(100)
        });

    let start = Instant::now();
    let stream = NominalDatasetStreamBuilder::new()
        .stream_to_core(token, dataset_rid, rt.handle().clone())
        .with_options(opts)
        .enable_logging()
        .build();

    for (desc, pts) in entries {
        stream.enqueue(&desc, pts);
    }
    stream.flush();
    let elapsed = start.elapsed();

    println!(
        "Live {:?} profile={} points={} elapsed={:.3}s rate={:.0} pts/s",
        transport,
        profile.name(),
        actual_points,
        elapsed.as_secs_f64(),
        actual_points as f64 / elapsed.as_secs_f64().max(1e-9),
    );
    if let Some(m) = stream.v2_metrics() {
        println!(
            "v2 metrics: sent={} acked={} rejected={} chunks_acked={} reconnects={} replayed={} p50={:?} p99={:?}",
            m.points_sent,
            m.points_acked,
            m.points_rejected,
            m.chunks_acked,
            m.reconnects,
            m.replayed_chunks,
            m.ack_latency_p50,
            m.ack_latency_p99,
        );
    }
    drop(stream);
}

fn parse_args() -> HashMap<String, String> {
    let mut map = HashMap::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if let Some(key) = arg.strip_prefix("--") {
            if key == "live" {
                map.insert("live".to_string(), "true".to_string());
            } else if let Some(val) = args.next() {
                map.insert(key.to_string(), val);
            }
        }
    }
    map
}

fn main() {
    let args = parse_args();
    let profile_arg = args.get("profile").map(String::as_str).unwrap_or("all");
    let points: usize = args
        .get("points")
        .and_then(|v| v.parse().ok())
        .unwrap_or(50_000);
    let seed: u64 = args.get("seed").and_then(|v| v.parse().ok()).unwrap_or(42);

    if args.contains_key("live") {
        let profile = Profile::parse(profile_arg).unwrap_or(Profile::NoisySignals);
        let transport = match args
            .get("transport")
            .map(String::as_str)
            .unwrap_or("v2-grpc")
        {
            "v1-http" => StreamTransport::V1Http,
            "v2-grpc" => StreamTransport::V2Grpc,
            other => panic!("unknown --transport {other:?}; use v1-http or v2-grpc"),
        };
        let mut v2_opts = V2StreamOpts::default();
        if let Some(k) = args.get("pool-size").and_then(|v| v.parse().ok()) {
            v2_opts = v2_opts.with_pool_size(k);
        }
        if let Some(w) = args.get("window").and_then(|v| v.parse().ok()) {
            v2_opts = v2_opts.with_max_in_flight_per_stream(w);
        }
        if let Some(s) = args.get("chunk-bytes").and_then(|v| v.parse().ok()) {
            v2_opts = v2_opts.with_max_chunk_bytes(s);
        }
        if let Some(c) = args.get("compression").map(String::as_str) {
            v2_opts = v2_opts.with_compression(match c {
                "gzip" => V2Compression::Gzip,
                "none" => V2Compression::None,
                other => panic!("unknown --compression {other:?}; use none or gzip"),
            });
        }
        run_live(profile, points, seed, transport, v2_opts);
        return;
    }

    println!(
        "{:<22} {:>8} {:>11} {:>11} {:>7} {:>11} {:>11} {:>7} {:>7} {:>7} {:>7}",
        "profile",
        "points",
        "v1_raw_B",
        "v1_zstd_B",
        "v1_rat",
        "v2_raw_B",
        "v2_zstd_B",
        "v2_rat",
        "v2/v1",
        "v1_ms",
        "v2_ms"
    );
    if profile_arg == "all" {
        for &profile in ALL_PROFILES {
            run_offline_profile(profile, points, seed);
        }
    } else {
        let profile = Profile::parse(profile_arg)
            .unwrap_or_else(|| panic!("unknown profile {profile_arg:?}"));
        run_offline_profile(profile, points, seed);
    }
}
