//! A checksum over generated points, to show that two builds of the harness measured the same
//! data.
//!
//! It covers everything that reaches the wire, in order: every entry's channel name and tags,
//! the type of its points, and each point's timestamp and value bytes. The hash is 64-bit FNV-1a,
//! written out here so it can't change with a Rust release or a dependency.
//!
//! This file uses nothing but the proto types and `ChannelDescriptor`, which the reference branch
//! has too. That is how the expected values in the test below were made: the file was compiled
//! into the reference harness, next to the reference's own generator.

use nominal_streaming::prelude::*;

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

struct Fnv1a(u64);

impl Fnv1a {
    fn bytes(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = (self.0 ^ u64::from(*byte)).wrapping_mul(FNV_PRIME);
        }
    }

    fn u64(&mut self, value: u64) {
        self.bytes(&value.to_le_bytes());
    }

    /// Length first, so that `["ab", "c"]` and `["a", "bc"]` differ.
    fn text(&mut self, text: &str) {
        self.u64(text.len() as u64);
        self.bytes(text.as_bytes());
    }

    fn timestamp(&mut self, timestamp: &Option<Timestamp>) {
        match timestamp {
            Some(timestamp) => {
                self.bytes(&[1]);
                self.bytes(&timestamp.seconds.to_le_bytes());
                self.bytes(&timestamp.nanos.to_le_bytes());
            }
            None => self.bytes(&[0]),
        }
    }
}

/// The checksum of `entries`, in the order given.
pub fn entries_checksum(entries: &[(ChannelDescriptor, PointsType)]) -> u64 {
    let mut hash = Fnv1a(FNV_OFFSET_BASIS);
    hash.u64(entries.len() as u64);
    for (descriptor, points) in entries {
        hash.text(&descriptor.name);
        match &descriptor.tags {
            Some(tags) => {
                hash.u64(tags.len() as u64 + 1);
                // A `BTreeMap`, so this is the order of the tag names.
                for (name, value) in tags.iter() {
                    hash.text(name);
                    hash.text(value);
                }
            }
            None => hash.u64(0),
        }
        match points {
            PointsType::DoublePoints(points) => {
                hash.bytes(&[1]);
                hash.u64(points.points.len() as u64);
                for point in &points.points {
                    hash.timestamp(&point.timestamp);
                    hash.u64(point.value.to_bits());
                }
            }
            PointsType::StringPoints(points) => {
                hash.bytes(&[2]);
                hash.u64(points.points.len() as u64);
                for point in &points.points {
                    hash.timestamp(&point.timestamp);
                    hash.text(&point.value);
                }
            }
            PointsType::IntegerPoints(points) => {
                hash.bytes(&[3]);
                hash.u64(points.points.len() as u64);
                for point in &points.points {
                    hash.timestamp(&point.timestamp);
                    hash.bytes(&point.value.to_le_bytes());
                }
            }
            PointsType::Uint64Points(points) => {
                hash.bytes(&[4]);
                hash.u64(points.points.len() as u64);
                for point in &points.points {
                    hash.timestamp(&point.timestamp);
                    hash.u64(point.value);
                }
            }
            PointsType::StructPoints(points) => {
                hash.bytes(&[5]);
                hash.u64(points.points.len() as u64);
                for point in &points.points {
                    hash.timestamp(&point.timestamp);
                    hash.text(&point.json_string);
                }
            }
            PointsType::ArrayPoints(points) => match &points.array_type {
                Some(ArrayType::DoubleArrayPoints(points)) => {
                    hash.bytes(&[6]);
                    hash.u64(points.points.len() as u64);
                    for point in &points.points {
                        hash.timestamp(&point.timestamp);
                        hash.u64(point.value.len() as u64);
                        for value in &point.value {
                            hash.u64(value.to_bits());
                        }
                    }
                }
                Some(ArrayType::StringArrayPoints(points)) => {
                    hash.bytes(&[7]);
                    hash.u64(points.points.len() as u64);
                    for point in &points.points {
                        hash.timestamp(&point.timestamp);
                        hash.u64(point.value.len() as u64);
                        for value in &point.value {
                            hash.text(value);
                        }
                    }
                }
                None => hash.bytes(&[8]),
            },
        }
    }
    hash.0
}

#[cfg(test)]
mod tests {
    use nominal_streaming::types::IntoPoints;

    use super::*;
    use crate::count_points;
    use crate::generate_entries;
    use crate::sweep_templates;
    use crate::Profile;
    use crate::ALL_PROFILES;

    /// What the reference's generator makes for `--seed 42`: the profile, the points generated
    /// and the checksum, at `--points 50000` and at `--points 1000`.
    ///
    /// The values were printed by the reference harness itself: commit 37abb40 built in a
    /// scratch copy with this file compiled in and nothing else changed but the name of its
    /// `main`, so they are the checksums of the reference's generator and not of this copy.
    const REFERENCE: &[(&str, (usize, u64), (usize, u64))] = &[
        (
            "best-case",
            (50_000, 0xfc10410fe669ded9),
            (1_000, 0x156b1506a8657f89),
        ),
        (
            "random-doubles",
            (50_000, 0x9cf0237844b3ca79),
            (1_000, 0xac118f001efb184c),
        ),
        (
            "noisy-signals",
            (50_000, 0x60149bf7db076648),
            (1_000, 0x86a29934666a7fb9),
        ),
        (
            "irregular-timestamps",
            (50_000, 0x6ca3fb72610ecdd2),
            (1_000, 0xa91976463008ec70),
        ),
        (
            "high-entropy-strings",
            (2_000, 0x418932645260b728),
            (1_000, 0xc71126dd49192221),
        ),
        (
            "max-arrays",
            (200, 0x09e209c6990f9c6c),
            (4, 0x452e58dad4fbbb5b),
        ),
        (
            "random-structs",
            (5_000, 0xb9925ee041dd8fce),
            (1_000, 0x088836ab3a65d274),
        ),
        (
            "channel-tag-churn",
            (1_200, 0xb528fec913dfc513),
            (1_000, 0x0481f7f6be45dbb4),
        ),
        (
            "type-flapping",
            (49_998, 0xb188fdeae10eb7dc),
            (999, 0x6167ac80888af141),
        ),
        (
            "tiny-chunks",
            (2_000, 0xe10b3a09e0a55765),
            (1_000, 0x6d57bf72e6843a51),
        ),
        (
            "max-chunks",
            (50_000, 0x110242fd557f20c6),
            (50_000, 0x110242fd557f20c6),
        ),
        (
            "mixed-worst-case",
            (37_000, 0x48f82cc589410ead),
            (1_000, 0xd3e34deea5c3cf8b),
        ),
    ];

    #[test]
    fn generators_match_the_reference() {
        assert_eq!(REFERENCE.len(), ALL_PROFILES.len());
        for (&profile, &(name, at_50_000, at_1_000)) in ALL_PROFILES.iter().zip(REFERENCE) {
            assert_eq!(profile.name(), name);
            for (requested, (points, checksum)) in [(50_000, at_50_000), (1_000, at_1_000)] {
                let entries = generate_entries(profile, requested, 42);
                assert_eq!(count_points(&entries), points, "{name} at {requested}");
                let actual = entries_checksum(&entries);
                assert_eq!(
                    actual, checksum,
                    "{name} at {requested}: {actual:016x} is not the reference's {checksum:016x}"
                );
            }
        }
    }

    #[test]
    fn sweep_batches_match_the_reference() {
        // The same way, from the reference's `run_sweep`: seed, batch size, channels, checksum.
        for (seed, batch_size, channels, checksum) in [
            (42, 5_000, 64, 0x1d4197367971d4f0_u64),
            (42, 5_000, 8, 0xb6087d33ceb0ecd9),
            (7, 100, 3, 0xfc5ec53084ec834c),
        ] {
            let (descriptors, templates) = sweep_templates(seed, channels, batch_size);
            let entries: Vec<(ChannelDescriptor, PointsType)> = descriptors
                .iter()
                .cloned()
                .zip(templates.iter().map(|t| t.clone().into_points()))
                .collect();
            let actual = entries_checksum(&entries);
            assert_eq!(
                actual, checksum,
                "seed {seed}, {channels} channels of {batch_size}: {actual:016x}"
            );
        }
    }

    #[test]
    fn another_seed_generates_other_points() {
        // Some profiles, such as `best-case` and `type-flapping`, have no random part.
        for name in [
            "random-doubles",
            "noisy-signals",
            "irregular-timestamps",
            "high-entropy-strings",
            "random-structs",
        ] {
            let profile = Profile::parse(name).unwrap();
            assert_ne!(
                entries_checksum(&generate_entries(profile, 1_000, 42)),
                entries_checksum(&generate_entries(profile, 1_000, 43)),
                "{}",
                profile.name()
            );
        }
    }

    fn doubles(
        name: &str,
        tags: &[(&str, &str)],
        points: &[(i64, i32, f64)],
    ) -> (ChannelDescriptor, PointsType) {
        let descriptor = if tags.is_empty() {
            ChannelDescriptor::new(name)
        } else {
            ChannelDescriptor::with_tags(name, tags.iter().copied())
        };
        let points: Vec<DoublePoint> = points
            .iter()
            .map(|&(seconds, nanos, value)| DoublePoint {
                timestamp: Some(Timestamp { seconds, nanos }),
                value,
            })
            .collect();
        (descriptor, points.into_points())
    }

    #[test]
    fn the_checksum_sees_every_part_of_an_entry() {
        let base = vec![
            doubles("a", &[("k", "v")], &[(1, 2, 3.0), (4, 5, 6.0)]),
            doubles("b", &[], &[(7, 8, 9.0)]),
        ];
        let checksum = entries_checksum(&base);
        assert_eq!(checksum, entries_checksum(&base.clone()));

        let changed: Vec<Vec<(ChannelDescriptor, PointsType)>> = vec![
            // A name, a tag's name, a tag's value, a missing tag.
            vec![
                doubles("A", &[("k", "v")], &[(1, 2, 3.0), (4, 5, 6.0)]),
                base[1].clone(),
            ],
            vec![
                doubles("a", &[("K", "v")], &[(1, 2, 3.0), (4, 5, 6.0)]),
                base[1].clone(),
            ],
            vec![
                doubles("a", &[("k", "V")], &[(1, 2, 3.0), (4, 5, 6.0)]),
                base[1].clone(),
            ],
            vec![
                doubles("a", &[], &[(1, 2, 3.0), (4, 5, 6.0)]),
                base[1].clone(),
            ],
            // Seconds, nanoseconds, a value, the sign of a zero.
            vec![
                doubles("a", &[("k", "v")], &[(0, 2, 3.0), (4, 5, 6.0)]),
                base[1].clone(),
            ],
            vec![
                doubles("a", &[("k", "v")], &[(1, 0, 3.0), (4, 5, 6.0)]),
                base[1].clone(),
            ],
            vec![
                doubles("a", &[("k", "v")], &[(1, 2, 3.5), (4, 5, 6.0)]),
                base[1].clone(),
            ],
            vec![base[0].clone(), doubles("b", &[], &[(7, 8, -9.0)])],
            // The order of the points, a point less, the order of the entries, an entry less.
            vec![
                doubles("a", &[("k", "v")], &[(4, 5, 6.0), (1, 2, 3.0)]),
                base[1].clone(),
            ],
            vec![doubles("a", &[("k", "v")], &[(1, 2, 3.0)]), base[1].clone()],
            vec![base[1].clone(), base[0].clone()],
            vec![base[0].clone()],
            // The same numbers as integers.
            vec![
                base[0].clone(),
                (
                    ChannelDescriptor::new("b"),
                    vec![IntegerPoint {
                        timestamp: Some(Timestamp {
                            seconds: 7,
                            nanos: 8,
                        }),
                        value: 9,
                    }]
                    .into_points(),
                ),
            ],
        ];
        let mut seen = vec![checksum];
        for entries in &changed {
            let other = entries_checksum(entries);
            assert!(!seen.contains(&other), "{entries:?} is not told apart");
            seen.push(other);
        }
    }
}
