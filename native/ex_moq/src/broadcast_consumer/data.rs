use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::time::Duration;

use bytes::Bytes;
use hang::moq_net;
use rustler::{LocalPid, OwnedEnv};
use serde_json::Value;
use tokio::task::yield_now;
use tokio::time::{Instant, sleep, sleep_until};

use crate::data_track::{DataKind, DataMode, DataTrackFormat, Wire, check_json};
use crate::klv;
use crate::messages::{self, PidDead, Token};

use super::TrackError;

/// The decoded bytes that one subscription can deliver at once.
const BURST: usize = 4 * 1024 * 1024;

/// The decoded bytes that it can deliver in each second after that.
const BYTES_PER_SECOND: usize = 1024 * 1024;

/// What a message costs in addition to its value, so that tiny values are not free.
const MESSAGE_COST: usize = 256;

/// How to turn the frames of a data track into values.
pub(super) struct Layout {
    pub(super) format: DataTrackFormat,
    pub(super) wire: Wire,
    /// The largest value to deliver, after decompression.
    pub(super) max_payload: usize,
}

/// Reads a data track and sends every value, decoded, with its frame timestamp.
///
/// The `moq-json` and `moq-binary` consumers are not used here: they yield neither the
/// timestamp nor the values that a newer one supersedes. Their decoders are.
///
/// All sessions share one tokio runtime, and reading a cached frame never returns the thread
/// to it. So each reader yields before each frame.
pub(super) async fn run_subscription(
    token: Token,
    pid: LocalPid,
    consumer: moq_net::track::Consumer,
    layout: Layout,
    subscription: moq_net::track::Subscription,
) -> Result<(), TrackError> {
    let patience = subscription.max_age;
    let subscriber = consumer.subscribe(subscription).await?;
    let sink = Sink::new(Mailbox {
        env: OwnedEnv::new(),
        pid,
        token,
    });

    read(subscriber, layout, sink, patience).await
}

async fn read(
    subscriber: moq_net::track::Subscriber,
    layout: Layout,
    sink: Sink<impl Output>,
    patience: Duration,
) -> Result<(), TrackError> {
    match layout.format.mode {
        DataMode::Snapshot if layout.format.is_klv() => {
            read_sets(subscriber, layout, sink, patience).await
        }
        DataMode::Snapshot => read_snapshots(subscriber, layout, sink).await,
        DataMode::Stream => read_log(subscriber, layout, sink).await,
    }
}

/// Every group restarts from a complete value, so a group that cannot be read costs only itself.
///
/// While the budget is used up, a newer value replaces the one that waits.
async fn read_snapshots(
    subscriber: moq_net::track::Subscriber,
    layout: Layout,
    mut sink: Sink<impl Output>,
) -> Result<(), TrackError> {
    let mut track = subscriber.ordered();
    let mut newest: Option<Result<Decoded, Oversized>> = None;

    loop {
        let next = tokio::select! {
            biased;
            () = sink.budget.ready(), if newest.is_some() => {
                if sink.emit(newest.take()).is_break() {
                    return Ok(());
                }
                continue;
            }
            next = track.next_group() => next,
        };
        let mut group = match next {
            Ok(Some(group)) => group,
            end => {
                let _ = sink.emit(newest);
                return Ok(end.map(|_| ())?);
            }
        };
        let mut decoder = GroupDecoder::new(&layout);

        loop {
            yield_now().await;
            let frame = tokio::select! {
                biased;
                () = sink.budget.ready(), if newest.is_some() || decoder.unprinted.is_some() => {
                    if sink.emit(decoder.document().or(newest.take())).is_break() {
                        return Ok(());
                    }
                    continue;
                }
                frame = group.read_frame() => frame,
            };
            // An error is a lost group. If the track itself failed, `next_group` reports it.
            let Ok(Some(frame)) = frame else {
                break;
            };

            let (sent, group_lost) = match decoder.apply(frame) {
                Ok(None) => continue,
                Ok(Some(value)) => {
                    newest = Some(Ok(value));
                    continue;
                }
                Err(DecodeError::Record(reason)) => (sink.drop_value(reason), false),
                Err(DecodeError::Group(reason)) => (sink.drop_value(reason), true),
            };
            if sent.is_break() {
                return Ok(());
            }
            if group_lost {
                break;
            }
        }

        newest = decoder.document().or(newest);
    }
}

/// Reads KLV. A set does not replace the one before it, so no group is skipped for being late.
async fn read_sets(
    subscriber: moq_net::track::Subscriber,
    layout: Layout,
    mut sink: Sink<impl Output>,
    patience: Duration,
) -> Result<(), TrackError> {
    let mut groups = InSequence {
        track: subscriber,
        next: 0,
        early: BTreeMap::new(),
        patience,
    };

    while let Some(mut group) = groups.next_group().await? {
        let mut decoder = GroupDecoder::new(&layout);

        loop {
            yield_now().await;
            sink.budget.ready().await;
            let Ok(Some(frame)) = group.read_frame().await else {
                break;
            };

            let (sent, group_lost) = match decoder.decode(frame) {
                Ok(value) => (sink.deliver(value), false),
                Err(DecodeError::Record(reason)) => (sink.drop_value(reason), false),
                Err(DecodeError::Group(reason)) => (sink.drop_value(reason), true),
            };
            if sent.is_break() {
                return Ok(());
            }
            if group_lost {
                break;
            }
        }
    }

    Ok(())
}

/// The groups of a track in the order of their sequence.
///
/// Each group has its own stream, and streams can overtake each other. The groups behind a gap
/// wait until the gap is filled, but not longer than `patience`. A group that arrives even
/// later is returned out of order, not skipped as `moq_net::track::Ordered` does.
struct InSequence {
    track: moq_net::track::Subscriber,
    next: u64,
    /// The groups behind a gap, with the time when the wait for that gap ends.
    /// It is `None` when `patience` is longer than the clock can count.
    early: BTreeMap<u64, (Option<Instant>, moq_net::group::Consumer)>,
    patience: Duration,
}

impl InSequence {
    async fn next_group(&mut self) -> Result<Option<moq_net::group::Consumer>, TrackError> {
        loop {
            yield_now().await;
            let first = self.early.first_key_value();
            if first.is_some_and(|(sequence, _)| *sequence <= self.next) {
                return Ok(self.take_first());
            }
            let deadline = first.and_then(|(_, (deadline, _))| *deadline);

            let received = tokio::select! {
                biased;
                received = self.track.recv_group() => received,
                () = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    return Ok(self.take_first());
                }
            };
            match received {
                Ok(Some(group)) => {
                    let deadline = Instant::now().checked_add(self.patience);
                    self.early.insert(group.sequence, (deadline, group));
                }
                end => {
                    return match self.take_first() {
                        Some(group) => Ok(Some(group)),
                        None => Ok(end?),
                    };
                }
            }
        }
    }

    fn take_first(&mut self) -> Option<moq_net::group::Consumer> {
        let (sequence, (_, group)) = self.early.pop_first()?;
        self.next = self.next.max(sequence.saturating_add(1));
        Some(group)
    }
}

/// The log is one group. A second one means that records are missing, as in `moq-json`.
///
/// A subscription that replaces a recent one can receive the same group twice.
/// The second copy continues the first, so the read position and the DEFLATE window carry over.
async fn read_log(
    mut track: moq_net::track::Subscriber,
    layout: Layout,
    mut sink: Sink<impl Output>,
) -> Result<(), TrackError> {
    let Some(mut group) = track.recv_group().await? else {
        return Ok(());
    };
    let mut decoder = GroupDecoder::new(&layout);
    let mut track_open = true;

    loop {
        yield_now().await;
        sink.budget.ready().await;
        let frame = tokio::select! {
            biased;
            frame = group.read_frame() => frame?,
            next = track.recv_group(), if track_open => match next? {
                Some(copy) => {
                    group = resume(&group, copy)?;
                    continue;
                }
                None => {
                    track_open = false;
                    continue;
                }
            },
        };

        let Some(frame) = frame else {
            if !track_open {
                return Ok(());
            }
            let Some(copy) = track.recv_group().await? else {
                return Ok(());
            };
            group = resume(&group, copy)?;
            continue;
        };

        let sent = match decoder.decode(frame) {
            Ok(value) => sink.deliver(value),
            Err(DecodeError::Record(reason)) => sink.drop_value(reason),
            Err(DecodeError::Group(reason)) => return Err(TrackError::Undecodable(reason)),
        };

        if sent.is_break() {
            return Ok(());
        }
    }
}

fn resume(
    current: &moq_net::group::Consumer,
    mut copy: moq_net::group::Consumer,
) -> Result<moq_net::group::Consumer, TrackError> {
    if copy.sequence != current.sequence {
        return Err(TrackError::Rolled);
    }
    copy.skip_to(current.index());
    Ok(copy)
}

#[derive(Debug)]
struct Decoded {
    value: Bytes,
    timestamp: Option<moq_net::Timestamp>,
    /// Why a part of the frame is missing from `value`.
    defect: Option<&'static str>,
}

#[derive(Debug)]
enum DecodeError {
    /// This value is unreadable, but the values after it are not.
    Record(String),
    /// The state shared by the rest of the group is lost.
    Group(String),
}

/// A value that is larger than `max_payload`.
#[derive(Debug, thiserror::Error)]
#[error("value exceeds {limit} bytes")]
struct Oversized {
    size: usize,
    limit: usize,
}

struct GroupDecoder {
    encoding: Encoding,
    max_payload: usize,
    /// The time of the newest frame of a document that was not printed since.
    unprinted: Option<moq_net::Timestamp>,
}

enum Encoding {
    /// A document followed by merge patches.
    Document {
        decoder: Box<moq_json::snapshot::Decoder<Value>>,
        started: bool,
    },
    /// Self-contained values that at most share a DEFLATE window.
    Values {
        flate: Option<moq_flate::Decoder>,
        kind: DataKind,
    },
    Klv {
        au_cells: bool,
    },
}

impl GroupDecoder {
    fn new(layout: &Layout) -> Self {
        let max_payload = layout.max_payload;
        let deflate = layout.format.compression.is_some();

        let encoding = match (layout.wire, layout.format.kind, layout.format.mode) {
            (Wire::Klv { au_cells }, _, _) => Encoding::Klv { au_cells },
            (Wire::Value, DataKind::Json, DataMode::Snapshot) => {
                let mut config = moq_json::snapshot::consumer::Config::default();
                config.max_size = Some(max_payload);
                config.compression = match deflate {
                    true => moq_json::Compression::Deflate,
                    false => moq_json::Compression::None,
                };
                Encoding::Document {
                    decoder: Box::new(moq_json::snapshot::Decoder::new(config)),
                    started: false,
                }
            }
            (Wire::Value, kind, _) => Encoding::Values {
                flate: deflate.then(|| moq_flate::Decoder::with_max_frame_size(max_payload as u64)),
                kind,
            },
        };

        Self {
            encoding,
            max_payload,
            unprinted: None,
        }
    }

    /// Takes in one frame of a snapshot track.
    ///
    /// A document gives no value here. To print it costs its full size, however small the patch
    /// is, so `document` does that when the value can go out.
    fn apply(&mut self, frame: moq_net::frame::Frame) -> Result<Option<Decoded>, DecodeError> {
        let Encoding::Document { decoder, started } = &mut self.encoding else {
            return self.decode(frame).map(Some);
        };
        let applied = match std::mem::replace(started, true) {
            false => decoder.snapshot(&frame.payload),
            true => decoder.delta(&frame.payload),
        };
        applied.map_err(|e| DecodeError::Group(e.to_string()))?;
        self.unprinted = Some(frame.timestamp);
        Ok(None)
    }

    /// The document, if it changed since the last call.
    fn document(&mut self) -> Option<Result<Decoded, Oversized>> {
        let timestamp = self.unprinted.take()?;
        let Encoding::Document { decoder, .. } = &self.encoding else {
            return None;
        };
        let value = Bytes::from(decoder.value()?.to_string());

        // The decoder limits the text it reads. A number can print longer than it was.
        Some(self.check_size(value).map(|value| Decoded {
            value,
            timestamp: Some(timestamp),
            defect: None,
        }))
    }

    fn decode(&mut self, frame: moq_net::frame::Frame) -> Result<Decoded, DecodeError> {
        let moq_net::frame::Frame {
            timestamp, payload, ..
        } = frame;

        let value = match &mut self.encoding {
            Encoding::Klv { au_cells } => {
                return klv::decode(payload, *au_cells, self.max_payload)
                    .map(|unit| Decoded {
                        value: unit.value,
                        timestamp: unit.timestamp,
                        defect: unit.defect,
                    })
                    .map_err(DecodeError::Record);
            }
            Encoding::Document { .. } => unreachable!("a document goes through `apply`"),
            Encoding::Values {
                flate: Some(flate), ..
            } => flate
                .frame(&payload)
                .map_err(|e| DecodeError::Group(e.to_string()))?,
            Encoding::Values { flate: None, .. } => self
                .check_size(payload)
                .map_err(|e| DecodeError::Record(e.to_string()))?,
        };

        if let Encoding::Values {
            kind: DataKind::Json,
            ..
        } = self.encoding
        {
            check_json(&value).map_err(DecodeError::Record)?;
        }

        Ok(Decoded {
            value,
            timestamp: Some(timestamp),
            defect: None,
        })
    }

    fn check_size(&self, value: Bytes) -> Result<Bytes, Oversized> {
        match value.len() > self.max_payload {
            true => Err(Oversized {
                size: value.len(),
                limit: self.max_payload,
            }),
            false => Ok(value),
        }
    }
}

/// Where the values of a subscription go.
trait Output {
    fn value(&mut self, value: &[u8], timestamp_ns: Option<u64>) -> ControlFlow<()>;
    fn dropped(&mut self, reason: String) -> ControlFlow<()>;
}

struct Mailbox {
    env: OwnedEnv,
    pid: LocalPid,
    token: Token,
}

impl Output for Mailbox {
    fn value(&mut self, value: &[u8], timestamp_ns: Option<u64>) -> ControlFlow<()> {
        flow(messages::send_value(
            &mut self.env,
            self.pid,
            self.token,
            value,
            timestamp_ns,
        ))
    }

    fn dropped(&mut self, reason: String) -> ControlFlow<()> {
        flow(messages::send_data_dropped(
            &mut self.env,
            self.pid,
            self.token,
            reason,
        ))
    }
}

fn flow(sent: Result<(), PidDead>) -> ControlFlow<()> {
    match sent {
        Ok(()) => ControlFlow::Continue(()),
        Err(PidDead) => ControlFlow::Break(()),
    }
}

/// Limits the decoded bytes that go out. A few bytes on the wire can decode to a large value,
/// and the mailbox of a slow process has no limit of its own.
struct Budget {
    /// When the complete burst is available again. The later this is, the less is left.
    full_at: Instant,
}

impl Budget {
    fn new() -> Self {
        Self {
            full_at: Instant::now(),
        }
    }

    /// Resolves when the next value can go out, whatever its size is.
    async fn ready(&self) {
        let debt = self.full_at.saturating_duration_since(Instant::now());
        let wait = debt.saturating_sub(Self::refill_time(BURST));
        if !wait.is_zero() {
            sleep(wait).await;
        }
    }

    fn charge(&mut self, bytes: usize) {
        self.full_at = self.full_at.max(Instant::now()) + Self::refill_time(bytes);
    }

    fn refill_time(bytes: usize) -> Duration {
        Duration::from_secs_f64(bytes as f64 / BYTES_PER_SECOND as f64)
    }
}

struct Sink<O> {
    output: O,
    budget: Budget,
    /// Set from the first discarded value to the next good one, so a hostile publisher
    /// cannot turn every bad frame into a message.
    dropping: bool,
}

impl<O: Output> Sink<O> {
    fn new(output: O) -> Self {
        Self {
            output,
            budget: Budget::new(),
            dropping: false,
        }
    }

    /// Sends the value that waited, if there is one.
    fn emit(&mut self, waiting: Option<Result<Decoded, Oversized>>) -> ControlFlow<()> {
        match waiting {
            Some(Ok(value)) => self.deliver(value),
            Some(Err(oversized)) => {
                self.budget.charge(oversized.size);
                self.drop_value(oversized.to_string())
            }
            None => ControlFlow::Continue(()),
        }
    }

    fn deliver(&mut self, decoded: Decoded) -> ControlFlow<()> {
        let Ok(timestamp_ns) = decoded
            .timestamp
            .map(|timestamp| u64::try_from(timestamp.as_nanos()))
            .transpose()
        else {
            return self.drop_value("timestamp does not fit in 64 bits".to_owned());
        };

        match decoded.defect {
            Some(defect) => self.drop_value(defect.to_owned())?,
            None => self.dropping = false,
        }
        self.budget.charge(decoded.value.len() + MESSAGE_COST);
        self.output.value(&decoded.value, timestamp_ns)
    }

    fn drop_value(&mut self, reason: String) -> ControlFlow<()> {
        match std::mem::replace(&mut self.dropping, true) {
            true => ControlFlow::Continue(()),
            false => self.output.dropped(reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use hang::moq_net::track::{Position, Producer, Subscriber, Subscription};

    use super::*;
    use crate::data_track::DataCompression;

    const LIMIT: usize = 1024;
    const PATIENCE: Duration = Duration::from_millis(200);
    const LARGE: usize = 256 * 1024;

    #[derive(Debug, PartialEq)]
    enum Event {
        Value(String, Option<u64>),
        Dropped,
    }

    use Event::{Dropped, Value as Sent};

    impl Output for &mut Vec<Event> {
        fn value(&mut self, value: &[u8], timestamp_ns: Option<u64>) -> ControlFlow<()> {
            let text = String::from_utf8_lossy(value).into_owned();
            self.push(Sent(text, timestamp_ns));
            ControlFlow::Continue(())
        }

        fn dropped(&mut self, _reason: String) -> ControlFlow<()> {
            self.push(Dropped);
            ControlFlow::Continue(())
        }
    }

    fn layout(kind: DataKind, mode: DataMode, compression: Option<DataCompression>) -> Layout {
        Layout {
            format: DataTrackFormat {
                kind,
                mode,
                compression,
                content_type: None,
                extra: "{}".to_owned(),
            },
            wire: Wire::Value,
            max_payload: LIMIT,
        }
    }

    fn klv(au_cells: bool) -> Layout {
        let mut layout = layout(DataKind::Binary, DataMode::Snapshot, None);
        layout.format.content_type = Some("application/smpte336m".to_owned());
        layout.wire = Wire::Klv { au_cells };
        layout
    }

    fn track() -> (Producer, Subscriber) {
        let track = moq_net::broadcast::Info::new()
            .produce()
            .create_track("t", hang::container::track_info(0))
            .unwrap();
        let subscriber = track.subscribe(
            Subscription::default()
                .with_start(Some(Position::group(0)))
                .with_max_age(Duration::from_secs(60)),
        );
        (track, subscriber)
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// Reads a finished track that holds `groups`. The time of each frame is its index in the
    /// group, in microseconds.
    fn read<P: AsRef<[u8]>>(
        layout: Layout,
        groups: &[Vec<P>],
    ) -> (Vec<Event>, Result<(), TrackError>) {
        let at = |index| moq_net::Timestamp::from_micros(index).unwrap();
        read_at(layout, groups, at)
    }

    fn read_at<P: AsRef<[u8]>>(
        layout: Layout,
        groups: &[Vec<P>],
        at: impl Fn(u64) -> moq_net::Timestamp,
    ) -> (Vec<Event>, Result<(), TrackError>) {
        let (track, subscriber) = track();
        for frames in groups {
            let mut group = track.append_group().unwrap();
            for (index, frame) in frames.iter().enumerate() {
                let payload = Bytes::copy_from_slice(frame.as_ref());
                group.write_frame(at(index as u64), payload).unwrap();
            }
            group.finish().unwrap();
        }
        track.finish().unwrap();

        let mut events = Vec::new();
        let sink = Sink::new(&mut events);
        let result = runtime().block_on(super::read(subscriber, layout, sink, PATIENCE));
        (events, result)
    }

    fn sent(value: &str, timestamp_us: u64) -> Event {
        Sent(value.to_owned(), Some(timestamp_us * 1000))
    }

    fn deflated(values: &[&str]) -> Vec<Bytes> {
        let mut encoder = moq_flate::Encoder::new();
        values.iter().map(|v| encoder.frame(v.as_bytes())).collect()
    }

    #[test]
    fn a_large_value_in_a_plain_log_is_lost_alone() {
        for kind in [DataKind::Json, DataKind::Binary] {
            let large = "1".repeat(LIMIT + 1);
            let log = vec!["1", &large, &large, "2", &large, "3"];
            let (events, result) = read(layout(kind, DataMode::Stream, None), &[log]);
            assert!(result.is_ok());
            assert_eq!(
                events,
                [sent("1", 0), Dropped, sent("2", 3), Dropped, sent("3", 5)]
            );
        }
    }

    #[test]
    fn a_large_value_in_a_deflate_log_ends_the_track() {
        let log = deflated(&["1", &"1".repeat(LIMIT + 1), "2"]);
        let deflate = Some(DataCompression::Deflate);
        let (events, result) = read(layout(DataKind::Binary, DataMode::Stream, deflate), &[log]);
        assert_eq!(events, [sent("1", 0)]);
        assert!(matches!(result, Err(TrackError::Undecodable(_))));
    }

    #[test]
    fn a_decompression_bomb_in_a_snapshot_costs_its_group() {
        let bomb = deflated(&[&"0".repeat(40 * 1024 * 1024)]);
        let deflate = Some(DataCompression::Deflate);
        for kind in [DataKind::Json, DataKind::Binary] {
            let groups = [bomb.clone(), deflated(&["2"])];
            let (events, result) = read(layout(kind, DataMode::Snapshot, deflate), &groups);
            assert!(result.is_ok());
            assert_eq!(events, [Dropped, sent("2", 0)]);
        }
    }

    #[test]
    fn json_that_a_stock_reader_refuses_is_dropped() {
        let deep = "[".repeat(200) + &"]".repeat(200);
        for bad in [deep.as_str(), "1e999", "{nope", ""] {
            let log = vec!["1", bad, "2"];
            let (events, result) = read(layout(DataKind::Json, DataMode::Stream, None), &[log]);
            assert!(result.is_ok());
            assert_eq!(events, [sent("1", 0), Dropped, sent("2", 2)]);

            let groups = [vec!["1"], vec![bad, "{}"], vec!["2"]];
            let (events, result) = read(layout(DataKind::Json, DataMode::Snapshot, None), &groups);
            assert!(result.is_ok());
            assert_eq!(events, [sent("1", 0), Dropped, sent("2", 0)]);
        }
    }

    #[test]
    fn json_snapshots_apply_merge_patches() {
        let group = vec![r#"{"a":1,"b":1}"#, r#"{"a":2}"#, r#"{"b":null}"#];
        let (events, _) = read(layout(DataKind::Json, DataMode::Snapshot, None), &[group]);
        assert_eq!(
            events,
            [
                sent(r#"{"a":1,"b":1}"#, 0),
                sent(r#"{"a":2,"b":1}"#, 1),
                sent(r#"{"a":2}"#, 2)
            ]
        );
    }

    #[test]
    fn a_document_that_prints_over_the_limit_is_dropped() {
        let numbers = format!("[{}]", vec!["9e9"; 200].join(","));
        assert!(numbers.len() < LIMIT);
        let groups = [vec![numbers.as_str()], vec!["1"]];
        let (events, _) = read(layout(DataKind::Json, DataMode::Snapshot, None), &groups);
        assert_eq!(events, [Dropped, sent("1", 0)]);
    }

    #[test]
    fn a_second_group_ends_a_log() {
        let groups = [vec!["1"], vec!["2"]];
        let (_, result) = read(layout(DataKind::Binary, DataMode::Stream, None), &groups);
        assert!(matches!(result, Err(TrackError::Rolled)));
    }

    #[test]
    fn a_time_over_64_bits_of_nanoseconds_drops_the_value() {
        let last = u64::MAX / 1000;
        let at = |index| moq_net::Timestamp::from_micros(last + index).unwrap();
        let log = [vec!["1", "2"]];
        let binary = layout(DataKind::Binary, DataMode::Stream, None);
        let (events, result) = read_at(binary, &log, at);
        assert!(result.is_ok());
        assert_eq!(events, [sent("1", last), Dropped]);
    }

    #[test]
    fn klv_time_comes_from_the_payload_and_a_run_of_defects_is_reported_once() {
        let good = [&[5][..], &[0, 0, 0xdf, 0, 1], b"a"].concat();
        let untimed = [&[0][..], &[0, 0, 0xdf, 0, 1], b"b"].concat();
        let partial = [&good[..], &[0xff]].concat();
        let oversized = [&[5][..], &[1; LIMIT + 1]].concat();

        let frames = vec![
            good.clone(),
            untimed,
            partial.clone(),
            partial,
            oversized,
            vec![],
            good,
        ];
        let (events, result) = read(klv(true), &[frames]);

        assert!(result.is_ok());
        let value = || sent("a", 5);
        let untimed = Sent("b".to_owned(), None);
        assert_eq!(
            events,
            [value(), untimed, Dropped, value(), value(), value()]
        );
    }
    #[test]
    fn a_document_keeps_the_digits_of_a_number() {
        let numbers = "[0.0039000000000000003,0.0048000000000000004]";
        let groups = [vec![numbers]];
        let (events, _) = read(layout(DataKind::Json, DataMode::Snapshot, None), &groups);
        assert_eq!(events, [sent(numbers, 0)]);
    }

    struct Discard;

    impl Output for Discard {
        fn value(&mut self, _value: &[u8], _timestamp_ns: Option<u64>) -> ControlFlow<()> {
            ControlFlow::Continue(())
        }

        fn dropped(&mut self, _reason: String) -> ControlFlow<()> {
            ControlFlow::Continue(())
        }
    }

    #[test]
    fn a_cached_group_does_not_hold_the_thread() {
        const FRAMES: u64 = 1000;

        for layout in [
            layout(DataKind::Json, DataMode::Snapshot, None),
            layout(DataKind::Json, DataMode::Stream, None),
            klv(false),
        ] {
            let (track, subscriber) = track();
            let mut group = track.append_group().unwrap();
            for _ in 0..FRAMES {
                group
                    .write_frame(moq_net::Timestamp::ZERO, Bytes::from_static(b"{}"))
                    .unwrap();
            }
            group.finish().unwrap();
            track.finish().unwrap();

            let turns = runtime().block_on(async {
                let sink = Sink::new(Discard);
                let reader = tokio::spawn(super::read(subscriber, layout, sink, PATIENCE));
                let mut turns = 0;
                while !reader.is_finished() {
                    yield_now().await;
                    turns += 1;
                }
                turns
            });
            assert!(turns >= FRAMES, "{turns} turns for {FRAMES} frames");
        }
    }

    fn size_of(events: &[Event]) -> usize {
        let size = |event: &Event| match event {
            Sent(value, _) => value.len(),
            Dropped => 0,
        };
        events.iter().map(size).sum()
    }

    #[test]
    fn small_patches_cannot_multiply_a_large_document() {
        let text = "x".repeat(LARGE - 100);
        let mut group = vec![format!(r#"{{"d":"{text}"}}"#)];
        group.extend((1..=1000).map(|n| format!(r#"{{"n":{n}}}"#)));

        let large = Layout {
            max_payload: LARGE,
            ..layout(DataKind::Json, DataMode::Snapshot, None)
        };
        let (events, result) = read(large, &[group]);

        assert!(result.is_ok());
        assert!(size_of(&events) < 2 * BURST);
        let newest = sent(&format!(r#"{{"d":"{text}","n":1000}}"#), 1000);
        assert!(events.last() == Some(&newest));
    }

    #[test]
    fn a_log_over_the_budget_waits_and_stays_complete() {
        let value = "0".repeat(LARGE);
        let log = deflated(&vec![value.as_str(); BURST / LARGE + 3]);
        let large = Layout {
            max_payload: LARGE,
            ..layout(
                DataKind::Binary,
                DataMode::Stream,
                Some(DataCompression::Deflate),
            )
        };

        let started = Instant::now();
        let (events, result) = read(large, &[log]);

        assert!(result.is_ok());
        assert_eq!(size_of(&events), BURST + 3 * LARGE);
        assert!(started.elapsed() >= Budget::refill_time(2 * LARGE));
    }

    #[test]
    fn tiny_values_are_not_free() {
        let groups = vec![vec!["1"; 8000]; 6];
        let (mut events, result) =
            read(layout(DataKind::Binary, DataMode::Snapshot, None), &groups);
        assert!(result.is_ok());
        assert!(events.len() < 30_000, "{} values", events.len());
        assert_eq!(events.pop(), Some(sent("1", 7999)));
    }

    /// Reads a KLV track whose groups become visible in `order`, with `pause` after each one.
    fn read_overtaken(layout: Layout, order: &[u64], pause: Duration) -> Vec<Event> {
        let (track, subscriber) = track();
        let mut events = Vec::new();
        let sink = Sink::new(&mut events);

        runtime().block_on(async {
            let write = async {
                for &sequence in order {
                    let info = moq_net::group::Info { sequence };
                    let mut group = track.create_group(info).unwrap();
                    let value = Bytes::from(format!("\0{sequence}"));
                    group.write_frame(moq_net::Timestamp::ZERO, value).unwrap();
                    group.finish().unwrap();
                    sleep(pause).await;
                }
                track.finish().unwrap();
            };
            let read = super::read(subscriber, layout, sink, PATIENCE);
            let (result, ()) = tokio::join!(read, write);
            assert!(result.is_ok());
        });
        events
    }

    #[test]
    fn klv_that_was_overtaken_is_not_lost() {
        let order = [0, 2, 1, 5, 3, 4];
        let pause = Duration::from_millis(5);

        let sets = [0, 1, 2, 3, 4, 5].map(|n| Sent(n.to_string(), None));
        assert_eq!(read_overtaken(klv(false), &order, pause), sets);

        let mut binary = klv(false);
        binary.wire = Wire::Value;
        let sets = [0, 1, 2, 3, 4, 5].map(|n| sent(&format!("\0{n}"), 0));
        assert_eq!(read_overtaken(binary, &order, pause), sets);
    }

    #[test]
    fn a_missing_klv_group_delays_the_next_ones_for_a_limited_time() {
        let sets = [0, 2, 3, 1].map(|n| Sent(n.to_string(), None));
        let pause = PATIENCE * 2 / 3;
        assert_eq!(read_overtaken(klv(false), &[0, 2, 3, 1], pause), sets);
    }

    const PAUSE: Duration = Duration::from_millis(20);

    /// Opens a group that holds one frame. The time of the frame is `sequence`, in microseconds.
    fn open_group(
        track: &Producer,
        sequence: u64,
        value: &'static str,
    ) -> moq_net::group::Producer {
        let info = moq_net::group::Info { sequence };
        let mut group = track.create_group(info).unwrap();
        let at = moq_net::Timestamp::from_micros(sequence).unwrap();
        group.write_frame(at, Bytes::from(value)).unwrap();
        group
    }

    /// Reads a track while `write` fills it.
    fn read_live(layout: Layout, write: impl AsyncFnOnce(Producer)) -> Vec<Event> {
        let (track, subscriber) = track();
        let mut events = Vec::new();
        let sink = Sink::new(&mut events);

        runtime().block_on(async {
            let read = super::read(subscriber, layout, sink, PATIENCE);
            let (result, ()) = tokio::join!(read, write(track));
            assert!(result.is_ok());
        });
        events
    }

    #[test]
    fn a_newer_snapshot_does_not_wait_for_an_open_group() {
        let snapshots = layout(DataKind::Json, DataMode::Snapshot, None);
        let events = read_live(snapshots, async |track| {
            let mut stalled = open_group(&track, 0, "0");
            sleep(PAUSE).await;
            open_group(&track, 1, "1").finish().unwrap();
            sleep(PAUSE).await;

            let late = moq_net::Timestamp::from_micros(2).unwrap();
            stalled.write_frame(late, Bytes::from("2")).unwrap();
            stalled.finish().unwrap();
            track.finish().unwrap();
        });
        assert_eq!(events, [sent("0", 0), sent("1", 1)]);
    }

    #[test]
    fn a_failed_patch_does_not_lose_the_document_before_it() {
        let filler = format!(r#""{}""#, "x".repeat(LARGE - 100));
        let good = r#"{"good":true}"#;
        let mut groups = vec![vec![filler.as_str()]; BURST / LARGE + 2];
        groups.push(vec![good, "{nope"]);

        let large = Layout {
            max_payload: LARGE,
            ..layout(DataKind::Json, DataMode::Snapshot, None)
        };
        let (events, result) = read(large, &groups);
        assert!(result.is_ok());
        assert!(events.contains(&sent(good, 0)));
    }

    #[test]
    fn rejected_values_are_not_free() {
        let unterminated = format!("\"{}", "x".repeat(LARGE - 1));
        let log = deflated(&vec![unterminated.as_str(); BURST / LARGE + 3]);
        let large = Layout {
            max_payload: LARGE,
            ..layout(
                DataKind::Json,
                DataMode::Stream,
                Some(DataCompression::Deflate),
            )
        };

        let started = Instant::now();
        let (events, result) = read(large, &[log]);

        assert!(result.is_ok());
        assert_eq!(events, [Dropped]);
        assert!(started.elapsed() >= Budget::refill_time(2 * LARGE));
    }

    #[test]
    #[ignore = "prints a measurement, run it with --release"]
    fn the_cost_of_superseded_documents() {
        const COUNT: u32 = 30;
        const MAX_DOCUMENT: usize = 4 * 1024 * 1024;

        let document = format!("[{}0]", "0,".repeat(MAX_DOCUMENT / 2 - 8));
        let group = deflated(&[&document]);
        let wire = group[0].len();
        let snapshots = Layout {
            max_payload: MAX_DOCUMENT,
            ..layout(
                DataKind::Json,
                DataMode::Snapshot,
                Some(DataCompression::Deflate),
            )
        };

        let started = Instant::now();
        let (events, _) = read(snapshots, &vec![group; COUNT as usize]);
        let each = started.elapsed() / COUNT;
        println!(
            "{wire} bytes on the wire cost {each:?}, {} of {COUNT} documents delivered",
            events.len()
        );
    }

    #[test]
    fn a_lost_klv_group_is_reported() {
        let events = read_live(klv(false), async |track| {
            open_group(&track, 0, "\0a").finish().unwrap();
            let info = moq_net::group::Info { sequence: 1 };
            let lost = track.create_group(info).unwrap();
            sleep(PAUSE).await;
            lost.abort(moq_net::Error::Cancel).unwrap();
            open_group(&track, 2, "\0c").finish().unwrap();
            track.finish().unwrap();
        });
        let set = |value: &str| Sent(value.to_owned(), None);
        assert_eq!(events, [set("a"), Dropped, set("c")]);
    }

    #[test]
    fn a_klv_group_that_is_created_again_is_delivered_once() {
        let events = read_live(klv(false), async |track| {
            let first = open_group(&track, 0, "\0a");
            sleep(PAUSE).await;
            first.abort(moq_net::Error::Cancel).unwrap();
            open_group(&track, 0, "\0a").finish().unwrap();
            open_group(&track, 1, "\0b").finish().unwrap();
            track.finish().unwrap();
        });
        assert_eq!(events, ["a", "b"].map(|set| Sent(set.to_owned(), None)));
    }
}
