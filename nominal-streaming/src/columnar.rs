use conjure_object::ResourceIdentifier;
use nominal_api::tonic::{
    google::protobuf::Timestamp,
    io::nominal::scout::api::proto::{
        array_points::ArrayType, points::PointsType, Series, WriteRequestNominal,
    },
};

use crate::columnar_v2::{
    self as v2, array_points::ArrayType as ColumnarArrayType, points::Points as ColumnarPoints,
};

pub fn to_columnar_request(
    request: &WriteRequestNominal,
    data_source_rid: &ResourceIdentifier,
) -> v2::WriteBatchesRequest {
    v2::WriteBatchesRequest {
        batches: request.series.iter().map(series_to_batch).collect(),
        data_source_rid: data_source_rid.to_string(),
    }
}

fn series_to_batch(series: &Series) -> v2::RecordsBatch {
    v2::RecordsBatch {
        channel: series
            .channel
            .as_ref()
            .map(|channel| channel.name.clone())
            .unwrap_or_default(),
        tags: series
            .tags
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
        points: series
            .points
            .as_ref()
            .and_then(|points| points.points_type.as_ref())
            .map(points_type_to_columnar),
    }
}

fn columnar_timestamp(timestamp: Option<Timestamp>) -> v2::time::Timestamp {
    let timestamp = timestamp.unwrap_or_default();
    v2::time::Timestamp {
        seconds: Some(timestamp.seconds),
        nanos: Some(i64::from(timestamp.nanos)),
    }
}

fn split_columns<P, V>(
    points: &[P],
    timestamp_of: impl Fn(&P) -> Option<Timestamp>,
    value_of: impl Fn(&P) -> V,
) -> (Vec<v2::time::Timestamp>, Vec<V>) {
    points
        .iter()
        .map(|point| (columnar_timestamp(timestamp_of(point)), value_of(point)))
        .unzip()
}

fn points_type_to_columnar(points_type: &PointsType) -> v2::Points {
    let (timestamps, points) = match points_type {
        PointsType::DoublePoints(points) => {
            let (timestamps, values) =
                split_columns(&points.points, |point| point.timestamp, |point| point.value);
            (
                timestamps,
                ColumnarPoints::DoublePoints(v2::DoublePoints { points: values }),
            )
        }
        PointsType::StringPoints(points) => {
            let (timestamps, values) = split_columns(
                &points.points,
                |point| point.timestamp,
                |point| point.value.clone(),
            );
            (
                timestamps,
                ColumnarPoints::StringPoints(v2::StringPoints { points: values }),
            )
        }
        PointsType::IntegerPoints(points) => {
            let (timestamps, values) =
                split_columns(&points.points, |point| point.timestamp, |point| point.value);
            (
                timestamps,
                ColumnarPoints::IntPoints(v2::IntPoints { points: values }),
            )
        }
        PointsType::Uint64Points(points) => {
            let (timestamps, values) =
                split_columns(&points.points, |point| point.timestamp, |point| point.value);
            (
                timestamps,
                ColumnarPoints::Uint64Points(v2::Uint64Points { points: values }),
            )
        }
        PointsType::StructPoints(points) => {
            let (timestamps, values) = split_columns(
                &points.points,
                |point| point.timestamp,
                |point| point.json_string.clone(),
            );
            (
                timestamps,
                ColumnarPoints::StructPoints(v2::StructPoints { points: values }),
            )
        }
        PointsType::ArrayPoints(points) => {
            let (timestamps, array_type) = match &points.array_type {
                Some(ArrayType::DoubleArrayPoints(points)) => {
                    let (timestamps, values) = split_columns(
                        &points.points,
                        |point| point.timestamp,
                        |point| v2::DoubleArrayPoint {
                            value: point.value.clone(),
                        },
                    );
                    (
                        timestamps,
                        Some(ColumnarArrayType::DoubleArrayPoints(
                            v2::DoubleArrayPoints { points: values },
                        )),
                    )
                }
                Some(ArrayType::StringArrayPoints(points)) => {
                    let (timestamps, values) = split_columns(
                        &points.points,
                        |point| point.timestamp,
                        |point| v2::StringArrayPoint {
                            value: point.value.clone(),
                        },
                    );
                    (
                        timestamps,
                        Some(ColumnarArrayType::StringArrayPoints(
                            v2::StringArrayPoints { points: values },
                        )),
                    )
                }
                None => (Vec::new(), None),
            };
            (
                timestamps,
                ColumnarPoints::ArrayPoints(v2::ArrayPoints { array_type }),
            )
        }
    };
    v2::Points {
        timestamps,
        points: Some(points),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nominal_api::tonic::io::nominal::scout::api::proto::{
        Channel, DoublePoint, DoublePoints, Points, StringPoint, StringPoints,
    };

    use super::*;

    const DATA_SOURCE_RID: &str = "ri.catalog.gov-staging.dataset.c0lumnar";

    fn timestamp(seconds: i64, nanos: i32) -> Option<Timestamp> {
        Some(Timestamp { seconds, nanos })
    }

    fn series(name: &str, points_type: PointsType) -> Series {
        Series {
            channel: Some(Channel {
                name: name.to_string(),
            }),
            tags: HashMap::from([("source_ip".to_string(), "10.0.0.1".to_string())]),
            points: Some(Points {
                points_type: Some(points_type),
            }),
        }
    }

    fn rid() -> ResourceIdentifier {
        ResourceIdentifier::new(DATA_SOURCE_RID).unwrap()
    }

    #[test]
    fn splits_each_series_into_aligned_timestamp_and_value_columns() {
        let request = WriteRequestNominal {
            session_name: None,
            series: vec![
                series(
                    "altitude",
                    PointsType::DoublePoints(DoublePoints {
                        points: vec![
                            DoublePoint {
                                timestamp: timestamp(10, 5),
                                value: 1.5,
                            },
                            DoublePoint {
                                timestamp: timestamp(11, 0),
                                value: -2.0,
                            },
                        ],
                    }),
                ),
                series(
                    "mode",
                    PointsType::StringPoints(StringPoints {
                        points: vec![StringPoint {
                            timestamp: timestamp(12, 7),
                            value: "cruise".to_string(),
                        }],
                    }),
                ),
            ],
        };

        let columnar = to_columnar_request(&request, &rid());

        assert_eq!(columnar.data_source_rid, DATA_SOURCE_RID);
        assert_eq!(columnar.batches.len(), 2);

        let altitude = &columnar.batches[0];
        assert_eq!(altitude.channel, "altitude");
        assert_eq!(
            altitude.tags.iter().collect::<Vec<_>>(),
            request.series[0].tags.iter().collect::<Vec<_>>()
        );
        let altitude_points = altitude.points.as_ref().unwrap();
        assert_eq!(
            altitude_points.timestamps,
            vec![
                v2::time::Timestamp {
                    seconds: Some(10),
                    nanos: Some(5)
                },
                v2::time::Timestamp {
                    seconds: Some(11),
                    nanos: Some(0)
                },
            ]
        );
        assert_eq!(
            altitude_points.points,
            Some(ColumnarPoints::DoublePoints(v2::DoublePoints {
                points: vec![1.5, -2.0]
            }))
        );

        let mode_points = columnar.batches[1].points.as_ref().unwrap();
        assert_eq!(mode_points.timestamps.len(), 1);
        assert_eq!(
            mode_points.points,
            Some(ColumnarPoints::StringPoints(v2::StringPoints {
                points: vec!["cruise".to_string()]
            }))
        );
    }

    #[test]
    fn series_without_points_becomes_a_batch_without_points() {
        let request = WriteRequestNominal {
            session_name: None,
            series: vec![Series {
                channel: None,
                tags: HashMap::new(),
                points: None,
            }],
        };

        let columnar = to_columnar_request(&request, &rid());

        assert_eq!(columnar.batches.len(), 1);
        assert_eq!(columnar.batches[0].channel, "");
        assert!(columnar.batches[0].points.is_none());
    }
}
