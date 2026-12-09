// The workloads of the reference harness, copied byte for byte from
// `nominal-streaming/examples/v2_bench.rs` at commit 37abb40 (branch feat/v2-writestream-pass1),
// lines 63-577: the constants, `SeededRng`, `Profile`, `generate_entries`, `to_v1_request`,
// `to_v2_chunk` (the chunk the reference builds by hand and measures offline) and `count_points`.
// Do not edit or reformat below this comment: the same `--profile`, `--points` and `--seed` must
// generate the same points on both branches, and `checksum::tests` pins that. To check the copy:
//
//   diff <(git show 37abb40:nominal-streaming/examples/v2_bench.rs | sed -n '63,577p') \
//        <(tail -n +12 nominal-streaming/examples/v2_bench/reference_workload.rs)
//
// This file is `include!`d into the example's root, so rustfmt leaves it alone.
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
