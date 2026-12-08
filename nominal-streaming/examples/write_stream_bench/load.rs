//! The load generator: worker threads that go round their channels, push each channel's points
//! through a writer, and keep to the requested rate.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use nominal_streaming::stream::NominalDatasetStream;
use nominal_streaming::stream::NominalDoubleArrayWriter;
use nominal_streaming::stream::NominalDoubleWriter;
use nominal_streaming::stream::NominalIntegerWriter;
use nominal_streaming::stream::NominalStringArrayWriter;
use nominal_streaming::stream::NominalStringWriter;
use nominal_streaming::stream::NominalStructWriter;
use nominal_streaming::stream::NominalUint64Writer;
use nominal_streaming::types::ChannelDescriptor;

use crate::profiles::Channel;
use crate::profiles::Plan;
use crate::profiles::Point;
use crate::profiles::Value;

/// A writer call counts as blocked when it takes longer than this, plus
/// [`BLOCKED_PER_POINT`] for each point it pushes.
pub const BLOCKED_AFTER: Duration = Duration::from_millis(1);
pub const BLOCKED_PER_POINT: Duration = Duration::from_micros(1);
/// A worker further behind its schedule than this gives up the time instead of catching up.
pub const MAX_LAG: Duration = Duration::from_secs(1);
/// Shorter waits aren't worth a sleep: the worker pushes on and sleeps for longer later.
const MIN_SLEEP: Duration = Duration::from_millis(1);

/// What one worker has done so far. The worker writes it and the reporter reads it.
#[derive(Debug, Default)]
#[repr(align(128))] // so that two workers' counters never share a cache line
pub struct WorkerStats {
    pub points: AtomicU64,
    /// Nanoseconds inside writer calls: `push`, and opening and flushing single-use writers.
    pub push_ns: AtomicU64,
    /// Nanoseconds generating points.
    pub generate_ns: AtomicU64,
    /// Nanoseconds inside the writer calls that counted as blocked, and how many there were.
    pub blocked_ns: AtomicU64,
    pub blocked_calls: AtomicU64,
    /// The longest writer call since the reporter last reset it.
    pub longest_push_ns: AtomicU64,
    /// Schedule time given up because the worker was more than [`MAX_LAG`] behind.
    pub forgiven_ns: AtomicU64,
}

impl WorkerStats {
    fn record(&self, points: u64, generating: Duration, pushing: Duration) {
        self.points.fetch_add(points, Relaxed);
        self.generate_ns.fetch_add(nanos(generating), Relaxed);
        self.push_ns.fetch_add(nanos(pushing), Relaxed);
        self.longest_push_ns.fetch_max(nanos(pushing), Relaxed);
        let points = u32::try_from(points).unwrap_or(u32::MAX);
        if pushing > BLOCKED_AFTER + BLOCKED_PER_POINT.saturating_mul(points) {
            self.blocked_ns.fetch_add(nanos(pushing), Relaxed);
            self.blocked_calls.fetch_add(1, Relaxed);
        }
    }
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos() as u64
}

/// Why [`Worker::run`] returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// It reached the round it was asked to stop at, and has more to push.
    AtRound,
    /// It has pushed its share of `--points`, or `--duration` is over.
    Finished,
}

/// One thread's share of the channels, and its place in them.
#[derive(Debug)]
pub struct Worker {
    channels: Vec<Channel>,
    /// This worker's share of the target rate, in points per second.
    rate: Option<f64>,
    /// This worker's share of `--points`.
    quota: u64,
    /// Rounds completed. Every worker visits each of its channels once per round.
    round: u64,
    pushed: u64,
}

/// Deals the plan's channels out to `writers` workers, with the rate and the point count split
/// by how many points each worker's channels push per round.
pub fn deal(plan: Plan, writers: usize, rate: Option<f64>, points: Option<u64>) -> Vec<Worker> {
    let writers = writers.clamp(1, plan.channels.len().max(1));
    let mut hands: Vec<Vec<Channel>> = (0..writers).map(|_| Vec::new()).collect();
    for (i, channel) in plan.channels.into_iter().enumerate() {
        hands[i % writers].push(channel);
    }
    let shares: Vec<f64> = hands
        .iter()
        .map(|hand| hand.iter().map(Channel::points_per_round).sum::<f64>() / plan.points_per_round)
        .collect();
    let quotas = match points {
        Some(points) => split(points, &shares),
        None => vec![u64::MAX; writers],
    };
    hands
        .into_iter()
        .zip(shares)
        .zip(quotas)
        .map(|((channels, share), quota)| Worker {
            channels,
            rate: rate.map(|rate| rate * share),
            quota,
            round: 0,
            pushed: 0,
        })
        .collect()
}

/// Splits `total` in proportion to `shares`, which add up to one. What rounding down leaves over
/// goes to the largest remainders, so the parts add up to `total` exactly.
fn split(total: u64, shares: &[f64]) -> Vec<u64> {
    let exact: Vec<f64> = shares.iter().map(|share| total as f64 * share).collect();
    let mut parts: Vec<u64> = exact.iter().map(|part| part.floor() as u64).collect();
    let mut by_remainder: Vec<usize> = (0..parts.len()).collect();
    by_remainder.sort_by(|&a, &b| exact[b].fract().total_cmp(&exact[a].fract()));
    let left = total.saturating_sub(parts.iter().sum());
    for &i in by_remainder.iter().cycle().take(left as usize) {
        parts[i] += 1;
    }
    parts
}

impl Worker {
    pub fn channels(&self) -> &[Channel] {
        &self.channels
    }

    /// Pushes rounds until `until_round`, the worker's quota or `deadline`, whichever is first.
    ///
    /// Its writers are dropped on return, which flushes them into the stream.
    pub fn run(
        &mut self,
        stream: &NominalDatasetStream,
        stats: &WorkerStats,
        until_round: u64,
        deadline: Option<Instant>,
    ) -> Stopped {
        let mut writers: Vec<Option<Writer<'_>>> = self.channels.iter().map(|_| None).collect();
        let mut points = Vec::new();
        // The time up to which this worker's time is accounted for.
        let mut now = Instant::now();
        // The schedule starts afresh, so a pause before this call isn't made up for.
        let mut schedule = Schedule {
            rate: self.rate,
            origin: now,
            origin_points: self.pushed,
        };
        while self.round < until_round {
            for (channel, writer) in self.channels.iter_mut().zip(&mut writers) {
                if self.pushed >= self.quota || deadline.is_some_and(|deadline| now >= deadline) {
                    return Stopped::Finished;
                }
                channel.visit(self.round, self.quota - self.pushed, &mut points);
                if points.is_empty() {
                    continue;
                }
                let count = points.len() as u64;
                let start = Instant::now();
                for point in points.drain(..) {
                    push(stream, channel.descriptor(), writer, point);
                }
                if channel.single_use_writer() {
                    *writer = None;
                }
                let end = Instant::now();
                self.pushed += count;
                stats.record(count, start - now, end - start);
                now = schedule.wait(end, self.pushed, deadline, stats);
            }
            self.round += 1;
            // A round in which no channel was due pushes nothing, so `now` can be stale.
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Stopped::Finished;
            }
        }
        Stopped::AtRound
    }
}

/// When each point is due: point `n` after the origin is due `n / rate` seconds after it.
struct Schedule {
    rate: Option<f64>,
    origin: Instant,
    origin_points: u64,
}

impl Schedule {
    /// Called at `now`, after `pushed` points. Sleeps if the next point isn't due yet, and
    /// returns the time afterwards.
    ///
    /// The schedule is absolute, so a late wake-up is made up by a shorter sleep later and the
    /// rate doesn't drift. A worker that can't keep up doesn't sleep at all.
    fn wait(
        &mut self,
        now: Instant,
        pushed: u64,
        deadline: Option<Instant>,
        stats: &WorkerStats,
    ) -> Instant {
        let Some(rate) = self.rate else {
            return now;
        };
        let due =
            self.origin + Duration::from_secs_f64((pushed - self.origin_points) as f64 / rate);
        if due >= now + MIN_SLEEP {
            // Not past the end of the run.
            let until = deadline.map_or(due, |deadline| due.min(deadline));
            thread::sleep(until.saturating_duration_since(now));
            return Instant::now();
        }
        let lag = now.saturating_duration_since(due);
        if lag > MAX_LAG {
            // Too far behind to catch up without a burst well over the rate: start again here.
            stats.forgiven_ns.fetch_add(nanos(lag), Relaxed);
            self.origin = now;
            self.origin_points = pushed;
        }
        now
    }
}

/// A writer of any of the value types.
enum Writer<'s> {
    Double(NominalDoubleWriter<'s>),
    Integer(NominalIntegerWriter<'s>),
    Uint64(NominalUint64Writer<'s>),
    Text(NominalStringWriter<'s>),
    Struct(NominalStructWriter<'s>),
    DoubleArray(NominalDoubleArrayWriter<'s>),
    TextArray(NominalStringArrayWriter<'s>),
}

impl<'s> Writer<'s> {
    /// Opens the writer that takes `value`.
    fn open(stream: &'s NominalDatasetStream, channel: ChannelDescriptor, value: &Value) -> Self {
        match value {
            Value::Double(_) => Writer::Double(stream.double_writer(channel)),
            Value::Integer(_) => Writer::Integer(stream.integer_writer(channel)),
            Value::Uint64(_) => Writer::Uint64(stream.uint64_writer(channel)),
            Value::Text(_) => Writer::Text(stream.string_writer(channel)),
            Value::Struct(_) => Writer::Struct(stream.struct_writer(channel)),
            Value::DoubleArray(_) => Writer::DoubleArray(stream.double_array_writer(channel)),
            Value::TextArray(_) => Writer::TextArray(stream.string_array_writer(channel)),
        }
    }

    /// Pushes `value`, or hands it back if this writer takes another type.
    fn push(&mut self, timestamp_ns: i64, value: Value) -> Result<(), Value> {
        match (self, value) {
            (Writer::Double(writer), Value::Double(value)) => writer.push(timestamp_ns, value),
            (Writer::Integer(writer), Value::Integer(value)) => writer.push(timestamp_ns, value),
            (Writer::Uint64(writer), Value::Uint64(value)) => writer.push(timestamp_ns, value),
            (Writer::Text(writer), Value::Text(value)) => writer.push(timestamp_ns, value),
            (Writer::Struct(writer), Value::Struct(value)) => writer.push(timestamp_ns, value),
            (Writer::DoubleArray(writer), Value::DoubleArray(value)) => {
                writer.push(timestamp_ns, value)
            }
            (Writer::TextArray(writer), Value::TextArray(value)) => {
                writer.push(timestamp_ns, value)
            }
            (_, value) => return Err(value),
        }
        Ok(())
    }
}

/// Pushes `point` through the writer in `slot`, opening one if there is none.
fn push<'s>(
    stream: &'s NominalDatasetStream,
    channel: &ChannelDescriptor,
    slot: &mut Option<Writer<'s>>,
    point: Point,
) {
    let mut value = point.value;
    loop {
        let writer = slot.get_or_insert_with(|| Writer::open(stream, channel.clone(), &value));
        match writer.push(point.timestamp_ns, value) {
            Ok(()) => return,
            // The channel changed type (type-flapping without settling). Dropping the old
            // writer flushes it, and the next turn of the loop opens one of the new type.
            Err(returned) => {
                value = returned;
                *slot = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profiles;
    use crate::profiles::Ctx;

    fn plan(profile: &str, channels: usize) -> Plan {
        let ctx = Ctx {
            seed: 1,
            start_ns: 1_700_000_000_000_000_000,
            flap_every: 10,
            max_schemas: 100,
            extreme_epochs: false,
        };
        Plan::new(profiles::find(profile).unwrap(), &ctx, channels, None)
    }

    #[test]
    fn split_adds_up_exactly() {
        assert_eq!(split(10, &[0.5, 0.5]), [5, 5]);
        assert_eq!(split(10, &[1.0 / 3.0, 1.0 / 3.0, 1.0 / 3.0]), [4, 3, 3]);
        assert_eq!(split(7, &[0.9, 0.1]), [6, 1]);
        assert_eq!(split(0, &[0.5, 0.5]), [0, 0]);
        let parts = split(1_000_003, &[0.2, 0.3, 0.1, 0.4]);
        assert_eq!(parts.iter().sum::<u64>(), 1_000_003);
    }

    #[test]
    fn dealing_shares_rate_and_points_by_weight() {
        // Realistic channels 0 and 10 push every round, the others far less often.
        let workers = deal(plan("realistic", 20), 10, Some(2_720.0), Some(27_200));
        assert_eq!(workers.len(), 10);
        assert_eq!(workers[0].channels.len(), 2);
        assert!((workers[0].rate.unwrap() - 2_000.0).abs() < 1e-6);
        assert_eq!(workers[0].quota, 20_000);
        assert_eq!(workers.iter().map(|w| w.quota).sum::<u64>(), 27_200);

        // Never more workers than channels.
        assert_eq!(deal(plan("constant", 3), 8, None, None).len(), 3);
    }

    #[test]
    fn schedule_gives_up_time_beyond_the_lag_limit() {
        let stats = WorkerStats::default();
        let origin = Instant::now();
        let mut schedule = Schedule {
            rate: Some(1_000.0),
            origin,
            origin_points: 0,
        };
        // 100 points are due after 100 ms. At 150 ms the worker is a little behind: no sleep,
        // nothing given up.
        let now = origin + Duration::from_millis(150);
        assert_eq!(schedule.wait(now, 100, None, &stats), now);
        assert_eq!(stats.forgiven_ns.load(Relaxed), 0);
        // At 2 s it is 1.9 s behind: the schedule restarts from there.
        let now = origin + Duration::from_secs(2);
        assert_eq!(schedule.wait(now, 100, None, &stats), now);
        assert_eq!(stats.forgiven_ns.load(Relaxed), 1_900_000_000);
        assert_eq!(schedule.origin, now);
        assert_eq!(schedule.origin_points, 100);
    }

    #[test]
    fn only_slow_calls_count_as_blocked() {
        let stats = WorkerStats::default();
        stats.record(1, Duration::ZERO, Duration::from_micros(900));
        stats.record(50_000, Duration::ZERO, Duration::from_millis(40));
        assert_eq!(stats.blocked_calls.load(Relaxed), 0);
        stats.record(1, Duration::ZERO, Duration::from_millis(3));
        stats.record(50_000, Duration::ZERO, Duration::from_millis(60));
        assert_eq!(stats.blocked_calls.load(Relaxed), 2);
        assert_eq!(stats.blocked_ns.load(Relaxed), 63_000_000);
        assert_eq!(stats.longest_push_ns.load(Relaxed), 60_000_000);
        assert_eq!(stats.points.load(Relaxed), 100_002);
    }
}
