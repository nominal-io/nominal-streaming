//! The CSV: one row per run, appended, with the configuration and everything measured.
//!
//! Every mode writes the same columns and leaves blank the ones it does not measure, so the rows
//! of one file line up and two files (one per branch, told apart by `label`) join on `key`.

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

/// Every column, in file order.
pub const COLUMNS: &[&str] = &[
    // What the row is.
    "label",
    "mode",
    "key",
    "status",
    // The workload.
    "profile",
    "workload",
    "points_requested",
    "seed",
    "points",
    "checksum",
    // The stream.
    "transport",
    "compression",
    "pool_size",
    "window",
    "chunk_bytes",
    "byte_budget_bytes",
    "max_request_delay_ms",
    "max_points_per_record",
    // The load of a sweep step.
    "producers",
    "channels",
    "batch_size",
    "target_pts_per_sec",
    "warmup_secs",
    "step_secs",
    "max_run_secs",
    // Offline sizes, in bytes.
    "v1_raw_bytes",
    "v1_zstd1_bytes",
    "v1_zstd3_bytes",
    "v2_raw_bytes",
    "v2_request_bytes",
    "v2_zstd1_bytes",
    "v2_zstd3_bytes",
    "v2_unpacked_raw_bytes",
    "v2_unpacked_zstd1_bytes",
    "v2_unpacked_zstd3_bytes",
    "ref_v2_raw_bytes",
    "ref_v2_zstd1_bytes",
    "ref_v2_zstd3_bytes",
    "v2_chunks",
    "v2_flushes",
    "v2_refused_points",
    "declare_schemas",
    "declare_messages",
    "declare_raw_bytes",
    "declare_zstd1_bytes",
    "declare_zstd3_bytes",
    "v1_ms",
    "v2_ms",
    // Live counts.
    "points_pushed",
    "points_acked",
    "points_dropped",
    "points_refused_before_send",
    "points_rejected_total",
    "points_unresolved",
    "bytes_acked",
    "bytes_per_point",
    "messages_sent",
    "messages_acked",
    "messages_rejected",
    "messages_replayed",
    "reconnects",
    "stream_errors",
    "listener_events",
    "ack_p50_ms",
    "ack_p99_ms",
    // Live times and rates over the whole run, drain included.
    "wall_secs",
    "produce_secs",
    "drain_secs",
    "settle_secs",
    "settles",
    "pts_per_sec",
    "mib_per_sec",
    "avg_chunk_bytes",
    // The steady-state window of a sweep step with a warm-up.
    "window_secs",
    "window_points_acked",
    "window_pts_per_sec",
    "window_mib_per_sec",
    "window_avg_chunk_bytes",
    "errors",
];

/// One row. Columns that are never set stay blank.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Row {
    values: BTreeMap<&'static str, String>,
}

impl Row {
    /// Sets `column`, which must be one of [`COLUMNS`].
    pub fn set(&mut self, column: &'static str, value: impl ToString) -> &mut Self {
        assert!(
            COLUMNS.contains(&column),
            "{column} is not a column of the CSV"
        );
        self.values.insert(column, value.to_string());
        self
    }

    /// Sets `column` if there is a value.
    pub fn set_some(&mut self, column: &'static str, value: Option<impl ToString>) -> &mut Self {
        if let Some(value) = value {
            self.set(column, value);
        }
        self
    }

    #[cfg(test)]
    pub fn get(&self, column: &str) -> Option<&str> {
        self.values.get(column).map(String::as_str)
    }

    pub fn line(&self) -> String {
        COLUMNS
            .iter()
            .map(|column| {
                self.values
                    .get(column)
                    .map_or_else(String::new, |v| escape(v))
            })
            .collect::<Vec<_>>()
            .join(",")
    }
}

pub fn header() -> String {
    COLUMNS.join(",")
}

/// Quotes a field that holds a comma, a quote or a line break, and puts every field on one line.
fn escape(field: &str) -> String {
    let field = field.replace(['\r', '\n'], " ");
    if field.contains([',', '"']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field
    }
}

/// Where rows go: a file to append to, or nowhere.
#[derive(Debug, Clone)]
pub struct Sink {
    path: Option<PathBuf>,
}

impl Sink {
    pub fn new(path: Option<PathBuf>) -> Self {
        Self { path }
    }

    /// Checks, before anything is measured, that rows can be appended: the file is new, empty
    /// or has this build's columns.
    pub fn check(&self) -> Result<(), String> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        match std::fs::read_to_string(path) {
            Ok(existing) => check_header(&existing),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Fail now, and not after the first run, if the file can't be created.
                OpenOptions::new()
                    .append(true)
                    .create(true)
                    .open(path)
                    .map(|_| ())
                    .map_err(|e| format!("can't create the CSV: {e}"))
            }
            Err(e) => Err(format!("can't read the CSV: {e}")),
        }
        .map_err(|e| format!("{}: {e}", path.display()))
    }

    /// Appends `row`, writing the header first if the file is new or empty.
    ///
    /// A file with another header is refused: its rows would not line up with this one's.
    pub fn write(&self, row: &Row) -> Result<(), String> {
        match &self.path {
            Some(path) => append(path, row).map_err(|e| format!("{}: {e}", path.display())),
            None => Ok(()),
        }
    }
}

fn append(path: &Path, row: &Row) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .open(path)
        .map_err(|e| format!("can't open the CSV: {e}"))?;
    let mut existing = String::new();
    file.read_to_string(&mut existing)
        .map_err(|e| format!("can't read the CSV: {e}"))?;
    check_header(&existing)?;
    let mut out = String::new();
    if existing.is_empty() {
        out.push_str(&header());
        out.push('\n');
    } else if !existing.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&row.line());
    out.push('\n');
    file.write_all(out.as_bytes())
        .map_err(|e| format!("can't write the CSV: {e}"))
}

/// Whether rows of this build can go under what the file already holds.
fn check_header(existing: &str) -> Result<(), String> {
    match existing.lines().next() {
        None => Ok(()),
        Some(first) if first == header() => Ok(()),
        Some(first) => Err(format!(
            "the file has {} columns that are not this build's {}: rows would not line up. \
             Give --csv a new path. (Every mode of one build writes the same columns; a file \
             written by another build of the harness may not have them.)",
            first.split(',').count(),
            COLUMNS.len(),
        )),
    }
}

/// A number with `digits` decimals, for a CSV cell.
pub fn decimal(value: f64, digits: usize) -> String {
    format!("{value:.digits$}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_has_every_column_in_order() {
        let mut row = Row::default();
        row.set("label", "ours")
            .set("points", 50_000)
            .set("key", "offline/best-case");
        let line = row.line();
        assert_eq!(line.split(',').count(), COLUMNS.len());
        assert!(line.starts_with("ours,,offline/best-case,,"));
        assert_eq!(row.get("points"), Some("50000"));
        assert_eq!(header().split(',').count(), COLUMNS.len());
    }

    #[test]
    fn column_names_are_unique() {
        let mut names = COLUMNS.to_vec();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), COLUMNS.len());
    }

    #[test]
    #[should_panic(expected = "is not a column")]
    fn an_unknown_column_is_a_bug() {
        Row::default().set("no_such_column", 1);
    }

    #[test]
    fn fields_are_quoted_when_they_must_be() {
        assert_eq!(escape("plain"), "plain");
        assert_eq!(escape("K=4 S=4M none"), "K=4 S=4M none");
        assert_eq!(escape("a,b"), "\"a,b\"");
        assert_eq!(escape("say \"no\""), "\"say \"\"no\"\"\"");
        assert_eq!(escape("two\nlines"), "two lines");
        let mut row = Row::default();
        row.set("errors", "1x the stream ended: UNAVAILABLE: refused, again");
        assert!(row
            .line()
            .ends_with(",\"1x the stream ended: UNAVAILABLE: refused, again\""));
    }

    #[test]
    fn rows_are_appended_under_one_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runs.csv");
        let sink = Sink::new(Some(path.clone()));
        let mut first = Row::default();
        first.set("label", "a");
        let mut second = Row::default();
        second.set("label", "b");
        sink.write(&first).unwrap();
        sink.write(&second).unwrap();

        let written = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = written.lines().collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], header());
        assert!(lines[1].starts_with("a,"));
        assert!(lines[2].starts_with("b,"));

        // No path, no file.
        Sink::new(None).write(&first).unwrap();
    }

    #[test]
    fn a_file_with_other_columns_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("other.csv");
        std::fs::write(&path, "time,value\n1,2\n").unwrap();
        let sink = Sink::new(Some(path.clone()));
        // Before anything is measured, and again at the write.
        let error = sink.check().unwrap_err();
        assert!(error.contains("Give --csv a new path"), "{error}");
        let error = sink.write(&Row::default()).unwrap_err();
        assert!(error.contains("Give --csv a new path"), "{error}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "time,value\n1,2\n");
    }

    #[test]
    fn rows_of_every_mode_go_into_one_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("all.csv");
        let sink = Sink::new(Some(path.clone()));
        // A new file passes the check, and so does the same file once it has rows.
        sink.check().unwrap();
        for mode in [
            "offline",
            "tag-sweep",
            "live",
            "sweep-pool",
            "sweep-zstd",
            "sweep-steady",
        ] {
            sink.check().unwrap();
            let mut row = Row::default();
            row.set("mode", mode);
            sink.write(&row).unwrap();
        }
        let written = std::fs::read_to_string(&path).unwrap();
        assert_eq!(written.lines().count(), 7);
        assert_eq!(written.lines().filter(|line| *line == header()).count(), 1);

        // A path that can't be created fails the check.
        let nowhere = Sink::new(Some(dir.path().join("no-such-dir").join("x.csv")));
        assert!(nowhere
            .check()
            .unwrap_err()
            .contains("can't create the CSV"));
        Sink::new(None).check().unwrap();
    }
}
