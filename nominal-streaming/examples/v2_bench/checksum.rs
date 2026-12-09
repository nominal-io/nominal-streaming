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
