// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The producer of one topic, sans IO: its registration, sequence ids, batches and entries
//! (docs/5-segment-engine.md §2).
//!
//! A [`SegmentProducer`] is a producer on one topic, as Java's v4 `ProducerImpl` is under the V5 producer. The layer
//! above gives it its messages, and feeds it the outcome of each registration, what the broker pushes for it, and the
//! passing of time. It hands back [`Action`]s: connect, write a frame, close, finish a send. What it reports through
//! its event methods, an [`Outcome`], is for the layer above to act on.
//!
//! - **Registration.** It registers once created, and again, with backoff, after its connection goes. A first
//!   registration that keeps failing with errors worth retrying gives up after the operation timeout. One that gives
//!   up, or that the broker refuses for good, fails the messages it holds, and a later message tries again. A Shared
//!   producer with nothing to send registers again with its next message. The classic producer's registers again as
//!   Java v4's does instead ([`ProducerOptions::classic_reconnects`]).
//! - **A refused message**, as while the broker unloads the topic, makes it register again too, and write everything
//!   again. Its connection stays, for those who share it, and until it registers again, receipts for what it wrote
//!   before the refusal still count.
//! - **Sequence ids.** A message gets its sequence id when it goes into a batch, once the producer is registered, and
//!   keeps it, and its entry's bytes, when the entry is written again after a reconnect. They start after the
//!   configured initial id, or, without one, after the broker's last id for the producer's name.
//! - **Every entry is a batch**, stamped with the range of its messages' entry-bucket hashes (*key-shared* §3). It
//!   has one open batch per entry bucket; they close together, on the maximum messages, bytes or delay of
//!   [`Batching`], as Java's `EntryBucketBatchContainer` does. Without batching, each message is an entry of its own.
//!   An entry's payload is compressed whole with the producer's codec ([`compression`]), once it is larger than
//!   [`ProducerOptions::compression_min_size`]. The classic producer's entries are Java v4's instead
//!   ([`ProducerOptions::classic_entries`]).
//! - **Receipts** complete the entries in order, matched against the oldest one written: a receipt for an earlier
//!   sequence id is late, and one for a later id means the two sides disagree, so the connection closes and the
//!   producer writes everything again.
//! - **A terminated topic** ends it: it takes nothing more, and hands back the messages it holds, for the layer above
//!   to send elsewhere or fail ([`Outcome::Terminated`]).
//! - **Close** waits for what the broker already has (a broker answers `CommandCloseProducer` once its pending
//!   writes are done) and fails, with [`SendError::AlreadyClosed`], the messages it still holds.

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use buffa::{Message, SizeCache};
use bytes::{BufMut, Bytes, BytesMut};

use crate::backoff::{Backoff, Jitter, last_try};
use crate::compression;
use crate::connection::ConnectionError;
use crate::hash::KeyHash;
use crate::layout::LayoutError;
use crate::message_id::EntryId;
use crate::proto::base_command::Type;
use crate::proto::{
    BaseCommand, CommandProducer, CommandProducerSuccess, CommandSend, CommandSendError, CommandSendReceipt,
    CompressionType, KeyValue, MessageMetadata, ProducerAccessMode, Schema, ServerError, SingleMessageMetadata,
};

const RECONNECT_BACKOFF: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(60));

/// The producer's configuration.
#[derive(Debug, Clone)]
pub struct ProducerOptions {
    /// The name the application gave the producer; without one, each broker picks one. The scalable producer names
    /// its segments' producers `<name>-seg-<id>`.
    pub name: Option<String>,
    pub access_mode: ProducerAccessMode,
    /// How long a message may wait to be stored; `None` for no limit. The scalable producer times its messages itself,
    /// from the send. The classic producer's [`SegmentProducer`]s time them: from when they get a message, or from
    /// their first registration if that comes later, as Java v4's do.
    pub send_timeout: Option<Duration>,
    /// The sequence id before the first message's: the first is this plus one.
    pub initial_sequence_id: Option<i64>,
    /// The producer's properties, sent on registration.
    pub properties: Vec<(String, String)>,
    /// The schema declared on registration; `None` for raw bytes.
    pub schema: Option<Schema>,
    /// How long the first registration of a segment's producer may keep failing with errors worth retrying.
    pub operation_timeout: Duration,
    /// How messages are grouped into entries; `None` puts each message in an entry of its own.
    pub batching: Option<Batching>,
    /// The codec an entry's payload is compressed with; one this build has ([`compression::supports`]).
    pub compression: CompressionType,
    /// The size, in bytes, that an entry's payload must exceed to be compressed: Java v4's
    /// `compressionMinMsgBodySize`, 4 KiB in the classic producer. `apache-pulsar`'s is 0: every payload is.
    pub compression_min_size: usize,
    /// Whether the entries are Java v4's, for the classic producer (docs/9-classic-api.md §6.1): an entry of one
    /// message is the message alone, not a batch of one, and no entry is stamped with its entry-bucket range.
    pub classic_entries: bool,
    /// Whether it registers again as Java v4's producer does, for the classic producer: once its backoff is over,
    /// whether it has messages to send or not, and, once registered, after the broker refuses it too, but for a fence
    /// or a deleted topic. Its messages wait for it, within their send timeout, which it times itself, unless the
    /// refusal is for a backlog quota, which fails them.
    pub classic_reconnects: bool,
}

/// How each segment's producer groups messages into entries (docs/5-segment-engine.md §2), as Java's
/// `BatchingPolicy` configures it.
///
/// A segment has one open batch per entry bucket, and they close together, as in Java's `EntryBucketBatchContainer`:
/// when the messages in them reach `max_messages` or their payloads `max_bytes`, or `max_delay` after the first went
/// in. That bounds the wait batching adds to a message, as Java's `BatchingPolicy` documents it; Java's timer counts
/// from the last batch sent, so a batch can wait a little longer there. Their entries then go out in the order of
/// their sequence ids, each entry's being its highest message's: the broker drops an entry whose sequence id isn't
/// above the last one it took from the producer, as a duplicate.
///
/// A message that would take the open batches over `max_bytes` closes them first, so a message too large for the
/// broker goes alone, and fails alone. A message with a delivery time or replication clusters, which are its
/// entry's, goes in an entry of its own, after the open batches, as Java's does with a delivery time; so does one
/// whose sequence id is at or below the last one given, which the broker may drop as a duplicate, with its entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Batching {
    /// The most messages a segment's open batches hold together; 0 for no limit.
    pub max_messages: usize,
    /// The most payload bytes they hold together, and at most the broker's largest message, which 0 stands for.
    pub max_bytes: usize,
    /// How long the first message in them waits for others.
    pub max_delay: Duration,
}

/// A message to publish.
#[derive(Debug, Clone, Default)]
pub struct OutgoingMessage {
    pub key: Option<String>,
    pub payload: Bytes,
    pub properties: Vec<(String, String)>,
    /// Milliseconds since the epoch.
    pub event_time: Option<u64>,
    /// A sequence id set by the application, instead of the segment producer's next one.
    pub sequence_id: Option<u64>,
    /// When the message may be delivered, in milliseconds since the epoch.
    pub deliver_at: Option<i64>,
    /// The clusters to replicate to, instead of the namespace's.
    pub replicate_to: Option<Vec<String>>,
}

/// Identifies one send, in call order.
pub type SendId = u64;

/// Why a send, a registration or the producer failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SendError {
    #[error("the producer is closed")]
    AlreadyClosed,
    #[error("the message was not stored within the send timeout")]
    Timeout,
    /// It timed out after a failure the client retried: the last one.
    #[error("the message was not stored within the send timeout: {0}")]
    TimedOutRetrying(String),
    #[error("{0}")]
    Routing(#[from] LayoutError),
    #[error("the message is {size} bytes, more than the broker's limit of {limit}")]
    TooLarge { size: usize, limit: usize },
    #[error("broker error {error:?}: {message}")]
    Server { error: ServerError, message: String },
    /// Registering a segment's producer kept failing with errors worth retrying.
    #[error("{0}")]
    Unavailable(String),
    /// The connection that a segment's producer has won't do ([`RegisterError::Connection`]).
    #[error(transparent)]
    Connection(ConnectionError),
    /// A classic producer's router picked a partition its topic doesn't have.
    #[error("the message router picked partition {partition}, of {partitions}")]
    InvalidPartition { partition: u32, partitions: u32 },
}

/// Why registering a segment's producer or consumer failed, as the driver saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegisterError {
    /// The broker refused it.
    Server { error: ServerError, message: String },
    /// The connection won't do, and wouldn't the next time: the broker has as many as it takes, wants another client
    /// certificate, or lacks what the request needs. A first registration fails with that. A later one is tried again,
    /// as after any lost connection.
    Connection(ConnectionError),
    /// No connection, or no answer: worth retrying.
    Unavailable(String),
}

/// A message on its way: its send, the message, and its publish time, the wall clock at the send, in milliseconds
/// since the epoch.
#[derive(Debug)]
pub struct Queued {
    pub send: SendId,
    pub message: OutgoingMessage,
    pub publish_time: u64,
}

/// What the producer asks of its driver, and the sends it finishes.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// Look up the topic, connect, register a producer id, and send [`SegmentProducer::register_command`]. Report
    /// with [`SegmentProducer::on_registered`] or [`SegmentProducer::on_register_failed`].
    Connect { generation: u64 },
    /// Write a `CommandSend` on the producer's connection. Boxed: a `BaseCommand` holds every command inline.
    Send { command: Box<BaseCommand>, metadata: Box<MessageMetadata>, payload: Bytes },
    /// Close the producer with `CommandCloseProducer`, then call [`SegmentProducer::on_closed`].
    CloseProducer { generation: u64 },
    /// The broker and the producer disagree on what was sent: close the connection, so that the producer registers
    /// again and writes its messages again.
    Disconnect { generation: u64 },
    /// A send is over: its message is stored, at its position in the topic, whose partition is for the layer above
    /// to set, or it failed.
    Done { send: SendId, result: Result<EntryId, SendError> },
}

/// What an event did to the producer that the layer above acts on.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Nothing,
    /// It registered: its messages go out.
    Registered,
    /// An entry completed: its messages are done.
    Completed,
    /// Registering failed for good: the messages it held failed with the error.
    Refused(SendError),
    /// Its topic is terminated: it takes nothing more, and the messages it holds are for
    /// [`SegmentProducer::take_all`].
    Terminated(SendError),
    /// Its close is complete. Unless it was closed with [`SegmentProducer::close`], which failed them, the messages
    /// it still holds are for [`SegmentProducer::take_all`].
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Link {
    /// Not registered, and not trying; `retry_at` when waiting for the backoff.
    Idle {
        retry_at: Option<Instant>,
    },
    Connecting {
        generation: u64,
    },
    Ready {
        generation: u64,
        producer_id: u64,
    },
    /// The broker refused a message: nothing more is written on this registration, and it registers again at
    /// `retry_at`. Until then the broker may still have it, to close, and confirm what it took.
    Stale {
        generation: u64,
        retry_at: Instant,
    },
    /// Our `CommandCloseProducer` is out.
    Closing {
        generation: u64,
    },
    /// The topic was terminated: nothing more goes to it.
    Gone,
    Closed,
}

/// A message waiting for the producer to register: it gets its sequence id once it is.
#[derive(Debug)]
struct Waiting {
    queued: Queued,
    deadline: Option<Instant>,
    /// A flush covers it: the batch it goes into closes at once.
    flushed: bool,
}

/// A message in an open batch.
#[derive(Debug)]
struct Batched {
    queued: Queued,
    sequence: u64,
    /// Its entry-bucket hash: 0 without a key.
    hash: u16,
    deadline: Option<Instant>,
}

/// The producer's open batches, one per entry bucket, which close together (see [`Batching`]).
#[derive(Debug, Default)]
struct Batches {
    /// Each bucket's messages, in call order.
    buckets: BTreeMap<usize, Vec<Batched>>,
    messages: usize,
    bytes: usize,
    /// When they close: the maximum delay after their first message.
    close_at: Option<Instant>,
}

impl Batching {
    /// The most payload bytes the open batches hold, on a connection that takes messages up to `max_message_size`:
    /// no more than that, so that only a message too large on its own, or the metadata of many, can take an entry
    /// past it.
    fn byte_limit(&self, max_message_size: usize) -> usize {
        match self.max_bytes {
            0 => max_message_size,
            max => max.min(max_message_size),
        }
    }
}

impl Batches {
    fn is_empty(&self) -> bool {
        self.messages == 0
    }

    /// Whether a message with a payload of `size` bytes can join them. They are never full by count: they close as
    /// they get there.
    fn fits(&self, size: usize, batching: &Batching, max_message_size: usize) -> bool {
        self.bytes + size <= batching.byte_limit(max_message_size)
    }

    fn full(&self, batching: &Batching, max_message_size: usize) -> bool {
        let bytes = self.bytes >= batching.byte_limit(max_message_size);
        bytes || (batching.max_messages > 0 && self.messages >= batching.max_messages)
    }

    fn add(&mut self, bucket: usize, message: Batched, size: usize) {
        self.buckets.entry(bucket).or_default().push(message);
        self.messages += 1;
        self.bytes += size;
    }

    /// Drops the messages of the sends up to `last`.
    fn expire(&mut self, last: SendId) {
        for batch in self.buckets.values_mut() {
            batch.retain(|b| {
                let keep = b.queued.send > last;
                if !keep {
                    self.messages -= 1;
                    self.bytes -= b.queued.message.payload.len();
                }
                keep
            });
        }
        self.buckets.retain(|_, batch| !batch.is_empty());
        if self.is_empty() {
            self.close_at = None;
        }
    }

    fn messages(self) -> impl Iterator<Item = Queued> {
        self.buckets.into_values().flatten().map(|b| b.queued)
    }
}

/// An entry: a closed batch, written once the producer is registered, and again, unchanged, after a reconnect.
#[derive(Debug)]
struct Entry {
    /// Its messages, in batch order, kept until the broker stores them, so that they can go elsewhere if it doesn't.
    messages: Vec<Queued>,
    /// Its sequence id: its messages' highest, as Java gives an entry-bucket batch.
    sequence: u64,
    metadata: MessageMetadata,
    payload: Bytes,
    /// Whether it was written on the current registration, so a receipt or an error may come for it.
    sent: bool,
    /// Its messages' earliest deadline.
    deadline: Option<Instant>,
}

/// See the module documentation.
#[derive(Debug)]
pub struct SegmentProducer {
    options: ProducerOptions,
    topic: String,
    /// The start hashes of its entry buckets 1..N-1; a batch holds one bucket's messages.
    bucket_splits: Vec<u16>,
    link: Link,
    /// The generation of the next registration.
    next_generation: u64,
    /// Registration attempts so far: `CommandProducer.epoch`.
    attempts: u64,
    topic_epoch: Option<u64>,
    /// The name the broker confirmed.
    name: Option<String>,
    schema_version: Option<Vec<u8>>,
    max_message_size: usize,
    next_sequence: u64,
    last_published: i64,
    /// The highest sequence id given to a message.
    last_pushed: i64,
    registered_once: bool,
    /// Why its last registration failed, until one succeeds.
    registration_failure: Option<String>,
    /// When the first registration stops retrying.
    first_deadline: Instant,
    backoff: Backoff,
    jitter: Jitter,
    /// When to try to register at the latest, once: for the first registration, as its time is up; once its
    /// registration is gone, so that what is sent as it goes can still make its send timeout.
    last_try: Option<Instant>,
    /// Its messages, oldest first: entries, then the open batches, then those waiting for a registration.
    entries: VecDeque<Entry>,
    batches: Batches,
    waiting: VecDeque<Waiting>,
    /// It was closed ([`SegmentProducer::close`]).
    closing: bool,
    /// It was let go of ([`SegmentProducer::abandon`]).
    abandoned: bool,
    actions: VecDeque<Action>,
}

impl SegmentProducer {
    /// A producer on `topic`, registering now. `bucket_splits` are the start hashes of the topic's entry buckets after
    /// the first: an entry holds one bucket's messages.
    pub fn new(options: ProducerOptions, topic: String, bucket_splits: Vec<u16>, now: Instant) -> Self {
        let (last_published, next_sequence) = match options.initial_sequence_id {
            Some(initial) => (initial, next_after(initial)),
            None => (-1, 0),
        };
        let first_deadline = now + options.operation_timeout;
        let mut producer = Self {
            options,
            topic,
            bucket_splits,
            link: Link::Idle { retry_at: None },
            next_generation: 0,
            attempts: 0,
            topic_epoch: None,
            name: None,
            schema_version: None,
            max_message_size: usize::MAX,
            next_sequence,
            last_published,
            last_pushed: last_published,
            registered_once: false,
            registration_failure: None,
            first_deadline,
            backoff: Backoff::new(RECONNECT_BACKOFF.0, RECONNECT_BACKOFF.1),
            jitter: Jitter::new(),
            last_try: Some(first_deadline),
            entries: VecDeque::new(),
            batches: Batches::default(),
            waiting: VecDeque::new(),
            closing: false,
            abandoned: false,
            actions: VecDeque::new(),
        };
        producer.connect();
        producer
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The name the broker confirmed, once it registered the producer: the one given, or one it picked.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Registers under `name`, which the broker confirmed for another producer, before its registration goes out: the
    /// partitions of a classic producer share their first one's, as Java's `overrideProducerName` has them. Only a name
    /// the application gave counts as its own (`user_provided_producer_name`).
    pub fn register_as(&mut self, name: String) {
        self.name = Some(name);
    }

    /// The highest sequence id the broker confirmed, or the initial one.
    pub fn last_sequence_id(&self) -> i64 {
        self.last_published
    }

    /// Why its last registration failed, unless one succeeded since.
    pub fn registration_failure(&self) -> Option<&str> {
        self.registration_failure.as_deref()
    }

    /// Whether it holds no message: none in an entry, an open batch, or waiting for a registration.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.batches.is_empty() && self.waiting.is_empty()
    }

    /// Whether its topic is terminated: it takes nothing more.
    pub fn is_gone(&self) -> bool {
        self.link == Link::Gone
    }

    /// Whether its `CommandCloseProducer` is out.
    pub fn is_closing(&self) -> bool {
        matches!(self.link, Link::Closing { .. })
    }

    /// Whether it has no registration, whether done, under way or closing.
    pub fn is_detached(&self) -> bool {
        matches!(self.link, Link::Idle { .. } | Link::Gone | Link::Closed)
    }

    /// The `CommandProducer` registering the producer as `producer_id`; the driver sets the request id.
    pub fn register_command(&self, producer_id: u64) -> BaseCommand {
        let metadata: Vec<KeyValue> = self.options.properties.iter().map(|(k, v)| key_value(k, v)).collect();
        let producer = CommandProducer {
            topic: self.topic.clone(),
            producer_id,
            producer_name: self.options.name.clone().or_else(|| self.name.clone()),
            user_provided_producer_name: Some(self.options.name.is_some()),
            encrypted: Some(false),
            metadata,
            schema: self.options.schema.clone().into(),
            epoch: Some(self.attempts.saturating_sub(1)),
            producer_access_mode: Some(self.options.access_mode),
            topic_epoch: self.topic_epoch,
            txn_enabled: Some(false),
            ..Default::default()
        };
        BaseCommand { r#type: Type::PRODUCER.into(), producer: producer.into(), ..Default::default() }
    }

    /// Registers again, if it isn't and isn't waiting to: after a registration that failed for good, or a reconnect
    /// that waited for something to send.
    pub fn wake(&mut self) {
        if matches!(self.link, Link::Idle { retry_at: None }) {
            self.connect();
        }
    }

    /// Queues a message. `flushed` when a flush covers it already: the batch it goes into then closes at once.
    pub fn push(&mut self, queued: Queued, flushed: bool, now: Instant) {
        let deadline = self.message_timeout().filter(|_| self.registered_once).map(|timeout| now + timeout);
        self.waiting.push_back(Waiting { queued, deadline, flushed });
        self.write(now);
    }

    /// Lets no message it holds wait out the batching delay: the open batches close and are written, and the
    /// messages waiting for a registration close theirs once they are in them.
    pub fn flush(&mut self) {
        for waiting in &mut self.waiting {
            waiting.flushed = true;
        }
        self.close_batches();
        self.write_entries();
    }

    /// The broker registered the producer. `max_message_size` is the connection's.
    pub fn on_registered(
        &mut self,
        generation: u64,
        producer_id: u64,
        success: &CommandProducerSuccess,
        max_message_size: usize,
        now: Instant,
    ) -> Outcome {
        if self.link != (Link::Connecting { generation }) {
            return Outcome::Nothing;
        }
        if self.closing || self.abandoned {
            // Too late: close it unused.
            self.link = Link::Closing { generation };
            self.actions.push_back(Action::CloseProducer { generation });
            return Outcome::Nothing;
        }
        self.link = Link::Ready { generation, producer_id };
        self.name = Some(success.producer_name.clone());
        self.schema_version = success.schema_version.clone().filter(|v| !v.is_empty());
        // The broker leaves it out for a producer that it still has, which comes back after a refused message.
        self.topic_epoch = success.topic_epoch.or(self.topic_epoch);
        self.max_message_size = max_message_size;
        self.registered_once = true;
        self.registration_failure = None;
        self.backoff.reset();
        // A fresh producer takes the broker's last sequence id, as Java's does, unless one was configured.
        if self.next_sequence == 0 && self.options.initial_sequence_id.is_none() {
            let last = success.last_sequence_id.unwrap_or(-1);
            self.last_published = last;
            self.last_pushed = self.last_pushed.max(last);
            self.next_sequence = next_after(last);
        }
        // The messages that got into a batch got their deadlines then.
        if let Some(timeout) = self.message_timeout() {
            for waiting in &mut self.waiting {
                waiting.deadline.get_or_insert(now + timeout);
            }
        }
        self.write(now);
        Outcome::Registered
    }

    /// Registering the producer failed.
    pub fn on_register_failed(&mut self, generation: u64, error: RegisterError, now: Instant) -> Outcome {
        if self.link != (Link::Connecting { generation }) {
            return Outcome::Nothing;
        }
        self.registration_failure = Some(match &error {
            RegisterError::Server { error, message } => format!("{error:?}: {message}"),
            RegisterError::Connection(error) => error.to_string(),
            RegisterError::Unavailable(reason) => reason.clone(),
        });
        let error = match error {
            RegisterError::Server { error: ServerError::TopicTerminatedError, message } => {
                return self.terminate(SendError::Server { error: ServerError::TopicTerminatedError, message });
            }
            // Credentials refused as a registered producer registers again: retried, as the lost connection was, so
            // that its messages wait, within their send timeout, for a provider with fresh ones. A first registration
            // fails with them, as a lookup does.
            RegisterError::Server { error: ServerError::AuthenticationError, .. } if self.registered_once => {
                self.retry_later(now);
                return Outcome::Nothing;
            }
            // A classic producer keeps trying, as Java v4's does, but for a fence or a deleted topic. Its messages
            // wait, unless the refusal is for a backlog quota.
            RegisterError::Server { error, message }
                if self.registered_once
                    && self.options.classic_reconnects
                    && !matches!(error, ServerError::ProducerFenced | ServerError::TopicNotFound) =>
            {
                if error == ServerError::ProducerBlockedQuotaExceededException {
                    for queued in self.take_all() {
                        self.fail(queued.send, SendError::Server { error, message: message.clone() });
                    }
                }
                self.retry_later(now);
                return Outcome::Nothing;
            }
            RegisterError::Server { error, message } if !retriable(error) => SendError::Server { error, message },
            RegisterError::Server { error, message } => {
                if self.registered_once || now < self.first_deadline {
                    self.retry_later(now);
                    return Outcome::Nothing;
                }
                SendError::Unavailable(format!("{error:?}: {message}"))
            }
            RegisterError::Connection(error) => {
                if self.registered_once {
                    self.retry_later(now);
                    return Outcome::Nothing;
                }
                SendError::Connection(error)
            }
            RegisterError::Unavailable(reason) => {
                if self.registered_once || now < self.first_deadline {
                    self.retry_later(now);
                    return Outcome::Nothing;
                }
                SendError::Unavailable(reason)
            }
        };
        // Refused for good: its messages fail, and a later message tries again.
        self.link = Link::Idle { retry_at: None };
        for queued in self.take_all() {
            self.fail(queued.send, error.clone());
        }
        Outcome::Refused(error)
    }

    /// A `CommandSendReceipt` for the producer.
    pub fn on_receipt(&mut self, generation: u64, receipt: &CommandSendReceipt) -> Outcome {
        if !self.is_current(generation) {
            return Outcome::Nothing;
        }
        let Some(head) = self.entries.front().filter(|e| e.sent) else { return Outcome::Nothing };
        if receipt.sequence_id < head.sequence {
            // For an entry that timed out already.
            return Outcome::Nothing;
        }
        if receipt.sequence_id > head.sequence {
            // One the broker took after a message it refused is written again with that one.
            if !matches!(self.link, Link::Stale { .. }) {
                self.actions.push_back(Action::Disconnect { generation });
            }
            return Outcome::Nothing;
        }
        let head = self.entries.pop_front().unwrap();
        let highest = receipt.highest_sequence_id.map(|h| h as i64).unwrap_or(-1);
        self.last_published = self.last_published.max(receipt.sequence_id as i64).max(highest);
        // An entry that isn't a batch, a classic producer's lone message, gives its message no batch index.
        let batch_size = head.metadata.num_messages_in_batch.unwrap_or(0);
        for (batch_index, queued) in (0..).zip(head.messages) {
            let entry = receipt.message_id.as_option().map_or(EntryId::EARLIEST, |id| EntryId {
                ledger_id: id.ledgerId as i64,
                entry_id: id.entryId as i64,
                partition: -1,
                batch_index: if batch_size == 0 { -1 } else { batch_index },
                batch_size,
            });
            self.actions.push_back(Action::Done { send: queued.send, result: Ok(entry) });
        }
        Outcome::Completed
    }

    /// A `CommandSendError` for the producer.
    pub fn on_send_error(&mut self, generation: u64, error: &CommandSendError, now: Instant) -> Outcome {
        if !self.is_current(generation) {
            return Outcome::Nothing;
        }
        let head_sequence = self.entries.front().filter(|e| e.sent).map(|e| e.sequence);
        match error.error {
            ServerError::TopicTerminatedError => {
                self.terminate(SendError::Server { error: error.error, message: error.message.clone() })
            }
            ServerError::NotAllowedError if head_sequence == Some(error.sequence_id) => {
                let head = self.entries.pop_front().unwrap();
                for queued in head.messages {
                    self.fail(queued.send, SendError::Server { error: error.error, message: error.message.clone() });
                }
                Outcome::Completed
            }
            ServerError::NotAllowedError => Outcome::Nothing,
            // A checksum error, or anything else: register again and write everything again, as Java does.
            _ => {
                if matches!(self.link, Link::Ready { .. }) {
                    let retry_at = self.lost(now);
                    self.link = Link::Stale { generation, retry_at };
                }
                Outcome::Nothing
            }
        }
    }

    /// The producer lost its connection, or the broker closed it (`CommandCloseProducer`).
    pub fn on_disconnected(&mut self, generation: u64, now: Instant) -> Outcome {
        match self.link {
            Link::Closing { generation: g } if g == generation => self.on_closed(generation),
            // A registration in progress fails instead.
            Link::Ready { generation: g, .. } if g == generation => {
                self.link = Link::Idle { retry_at: Some(self.lost(now)) };
                Outcome::Nothing
            }
            Link::Stale { generation: g, retry_at } if g == generation => {
                self.link = Link::Idle { retry_at: Some(retry_at) };
                Outcome::Nothing
            }
            _ => Outcome::Nothing,
        }
    }

    /// Our `CommandCloseProducer` was answered, or its connection closed.
    pub fn on_closed(&mut self, generation: u64) -> Outcome {
        if self.link != (Link::Closing { generation }) {
            return Outcome::Nothing;
        }
        self.link = Link::Closed;
        // The broker answers once its pending writes are done: what is left was not stored.
        if self.closing {
            for queued in self.take_all() {
                self.fail(queued.send, SendError::AlreadyClosed);
            }
        }
        Outcome::Closed
    }

    /// Starts closing: the messages never written fail now, and its registration closes once the broker has answered
    /// what it was sent ([`Outcome::Closed`]).
    pub fn close(&mut self) {
        self.closing = true;
        let failed: Vec<Queued> = match self.link {
            // The entries it wrote wait for their receipts or the close's answer.
            Link::Ready { generation, .. } | Link::Stale { generation, .. } => self.close_registration(generation),
            // A registration still running is closed when it completes (`on_registered`).
            Link::Connecting { .. } => self.take_all(),
            // Let go of already (`abandon`), which took what was never written: its entries wait for their receipts
            // or the close's answer, as a ready producer's do.
            Link::Closing { .. } => Vec::new(),
            Link::Idle { .. } | Link::Gone | Link::Closed => {
                self.link = Link::Closed;
                self.take_all()
            }
        };
        for queued in failed {
            self.fail(queued.send, SendError::AlreadyClosed);
        }
    }

    /// Lets it go, as when its topic leaves the layout: its registration closes once the broker has answered what it
    /// was sent ([`Outcome::Closed`]), and one under way closes unused once it completes. Returns the messages that
    /// were never written; those written come back with the close.
    pub fn abandon(&mut self) -> Vec<Queued> {
        self.abandoned = true;
        match self.link {
            Link::Ready { generation, .. } | Link::Stale { generation, .. } => self.close_registration(generation),
            Link::Connecting { .. } => self.take_all(),
            Link::Idle { .. } => {
                self.link = Link::Closed;
                self.take_all()
            }
            Link::Gone | Link::Closing { .. } | Link::Closed => Vec::new(),
        }
    }

    /// Closes its registration, and returns the messages that were never written.
    fn close_registration(&mut self, generation: u64) -> Vec<Queued> {
        self.link = Link::Closing { generation };
        self.actions.push_back(Action::CloseProducer { generation });
        let written = self.entries.partition_point(|entry| entry.sent);
        let mut unwritten: Vec<Queued> = self.entries.drain(written..).flat_map(|entry| entry.messages).collect();
        unwritten.extend(std::mem::take(&mut self.batches).messages());
        unwritten.extend(self.waiting.drain(..).map(|w| w.queued));
        unwritten
    }

    /// Lets go of the messages of the sends up to `last`, which the layer above timed out. An entry goes once all of
    /// its messages are timed out, and it is the oldest: until then it can still be stored, whole.
    pub fn expire(&mut self, last: SendId) {
        // The oldest are at the front, and going there moves no other message, however many wait behind.
        let late = |queued: &Queued| queued.send <= last;
        while self.entries.pop_front_if(|entry| entry.messages.iter().all(late)).is_some() {}
        while self.waiting.pop_front_if(|w| late(&w.queued)).is_some() {}
        // But for a message routed again, which can wait behind newer ones.
        if self.waiting.iter().any(|w| late(&w.queued)) {
            self.waiting.retain(|w| !late(&w.queued));
        }
        self.batches.expire(last);
    }

    /// Takes every message it holds, in call order.
    pub fn take_all(&mut self) -> Vec<Queued> {
        let mut messages: Vec<Queued> = self.entries.drain(..).flat_map(|e| e.messages).collect();
        messages.extend(std::mem::take(&mut self.batches).messages());
        messages.extend(self.waiting.drain(..).map(|w| w.queued));
        // Its entries go out in sequence order, which isn't call order across buckets.
        messages.sort_unstable_by_key(|queued| queued.send);
        messages
    }

    /// When [`SegmentProducer::handle_timeout`] must be called next.
    pub fn poll_timeout(&self) -> Option<Instant> {
        let retry = match self.link {
            Link::Idle { retry_at } => retry_at,
            Link::Stale { retry_at, .. } => Some(retry_at),
            _ => None,
        };
        // Deadlines grow in the queue's order: the oldest of the entries, and of the waiting messages, is first. The
        // open batches close before their messages' deadlines, unless the delay is the longer.
        let entry = self.entries.front().and_then(|e| e.deadline);
        let waiting = self.waiting.front().and_then(|w| w.deadline);
        [retry, entry, waiting, self.batches.close_at].into_iter().flatten().min()
    }

    /// Lets time pass: registers again once the backoff is over, closes the open batches once their delay is, and
    /// fails the messages past their send timeout.
    pub fn handle_timeout(&mut self, now: Instant) {
        let shared = self.options.access_mode == ProducerAccessMode::Shared;
        let idle = self.is_empty() && shared && !self.options.classic_reconnects;
        match self.link {
            // Nothing to send: connect again when something is.
            Link::Idle { retry_at: Some(at) } if at <= now && idle => self.link = Link::Idle { retry_at: None },
            Link::Idle { retry_at: Some(at) } | Link::Stale { retry_at: at, .. } if at <= now => self.connect(),
            _ => {}
        }
        if self.batches.close_at.is_some_and(|at| at <= now) {
            self.close_batches();
        }
        // An entry fails whole: its messages are stored together or not at all.
        let mut expired = Vec::new();
        while self.entries.front().is_some_and(|e| e.deadline.is_some_and(|d| d <= now)) {
            expired.extend(self.entries.pop_front().unwrap().messages.into_iter().map(|q| q.send));
        }
        while self.waiting.front().is_some_and(|w| w.deadline.is_some_and(|d| d <= now)) {
            expired.push(self.waiting.pop_front().unwrap().queued.send);
        }
        for send in expired {
            self.fail(send, SendError::Timeout);
        }
        self.write_entries();
    }

    pub fn poll_action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }

    /// Whether events from registration `generation` still apply: it is the current one, the one closing, or the one
    /// that a refused message ended.
    fn is_current(&self, generation: u64) -> bool {
        match self.link {
            Link::Ready { generation: g, .. } | Link::Stale { generation: g, .. } | Link::Closing { generation: g } => {
                g == generation
            }
            _ => false,
        }
    }

    /// The send timeout, if it times its messages: the scalable producer times them itself.
    fn message_timeout(&self) -> Option<Duration> {
        self.options.send_timeout.filter(|_| self.options.classic_reconnects)
    }

    fn connect(&mut self) {
        let generation = self.next_generation;
        self.next_generation += 1;
        self.attempts += 1;
        self.link = Link::Connecting { generation };
        self.actions.push_back(Action::Connect { generation });
        // What it wrote before is written again.
        for entry in &mut self.entries {
            entry.sent = false;
        }
    }

    fn retry_later(&mut self, now: Instant) {
        self.link = Link::Idle { retry_at: Some(self.next_try(now)) };
    }

    /// Its registration is gone, or a refused message ended it: when to register again.
    fn lost(&mut self, now: Instant) -> Instant {
        let random = self.jitter.next();
        self.last_try = self.options.send_timeout.map(|timeout| now + last_try(timeout, random));
        self.next_try(now)
    }

    /// When to register again: once the backoff's next delay is over, or at the last try, if that comes first, as
    /// Java's backoff has it (its mandatory stop).
    fn next_try(&mut self, now: Instant) -> Instant {
        let retry_at = now + self.backoff.next_delay(self.jitter.next());
        self.last_try.filter(|&last| now < last).map_or(retry_at, |last| retry_at.min(last))
    }

    /// The topic is terminated: the producer takes nothing more.
    fn terminate(&mut self, error: SendError) -> Outcome {
        self.link = Link::Gone;
        Outcome::Terminated(error)
    }

    /// Once the producer is registered: puts the messages waiting for it into batches, and writes the entries not
    /// written on the registration yet.
    fn write(&mut self, now: Instant) {
        if !matches!(self.link, Link::Ready { .. }) {
            return;
        }
        // Messages a flush covers close their batches, once all of them joined.
        let flushed = self.waiting.front().is_some_and(|w| w.flushed);
        while let Some(waiting) = self.waiting.pop_front() {
            self.batch(waiting, now);
        }
        if flushed {
            self.close_batches();
        }
        self.write_entries();
    }

    /// Gives a message its sequence id and puts it in its bucket's batch. The open batches close before it when it
    /// can't join them, and after it when they are full or it goes alone (see [`Batching`]).
    fn batch(&mut self, waiting: Waiting, now: Instant) {
        let message = &waiting.queued.message;
        let sequence = match message.sequence_id {
            Some(sequence) => sequence,
            None => {
                let sequence = self.next_sequence;
                self.next_sequence += 1;
                sequence
            }
        };
        let duplicate = sequence as i64 <= self.last_pushed;
        self.last_pushed = self.last_pushed.max(sequence as i64);
        let alone = duplicate || message.deliver_at.is_some() || message.replicate_to.is_some();
        let batching = self.options.batching.filter(|_| !alone);
        let hash = message.key.as_ref().map_or(0, |key| KeyHash::of(key.as_bytes()).bucket_hash());
        let bucket = self.bucket_splits.iter().take_while(|&&split| split <= hash).count();
        let size = message.payload.len();
        if !batching.is_some_and(|b| self.batches.fits(size, &b, self.max_message_size)) {
            self.close_batches();
        }
        let batched = Batched { queued: waiting.queued, sequence, hash, deadline: waiting.deadline };
        self.batches.add(bucket, batched, size);
        match batching.filter(|b| !self.batches.full(b, self.max_message_size)) {
            Some(b) => {
                self.batches.close_at.get_or_insert(now + b.max_delay);
            }
            None => self.close_batches(),
        }
    }

    /// Closes the open batches, each into an entry. The entries go in the order of their sequence ids: the broker
    /// takes a producer's entries only in increasing sequence order.
    fn close_batches(&mut self) {
        let mut batches: Vec<Vec<Batched>> = std::mem::take(&mut self.batches).buckets.into_values().collect();
        batches.sort_by_key(|batch| batch.iter().map(|b| b.sequence).max());
        for batch in batches {
            self.close_entry(batch);
        }
    }

    /// Encodes a closed batch as an entry, at the end of the queue, or fails its messages if the broker can't take
    /// it.
    fn close_entry(&mut self, batch: Vec<Batched>) {
        let name = self.name.as_deref().unwrap_or_default();
        let classic = self.options.classic_entries;
        let (mut metadata, payload) = encode_entry(name, self.schema_version.as_deref(), &batch, classic);
        let compress = payload.len() > self.options.compression_min_size;
        let codec = if compress { self.options.compression } else { CompressionType::NONE };
        if codec != CompressionType::NONE {
            metadata.compression = Some(codec);
            metadata.uncompressed_size = Some(payload.len() as u32);
        }
        // The broker's limit is on what it stores: the payload as compressed.
        let payload = compression::compress(codec, payload);
        let size = payload.len() + metadata.encoded_len() as usize;
        if size > self.max_message_size {
            let limit = self.max_message_size;
            for b in batch {
                self.fail(b.queued.send, SendError::TooLarge { size, limit });
            }
            return;
        }
        let deadline = batch.iter().filter_map(|b| b.deadline).min();
        let messages = batch.into_iter().map(|b| b.queued).collect();
        let entry = Entry { messages, sequence: metadata.sequence_id, metadata, payload, sent: false, deadline };
        self.entries.push_back(entry);
    }

    /// Writes, in order, the entries not written on the current registration: the last ones in the queue.
    fn write_entries(&mut self) {
        let Link::Ready { producer_id, .. } = self.link else { return };
        let written = self.entries.len() - self.entries.iter().rev().take_while(|e| !e.sent).count();
        for entry in self.entries.range_mut(written..) {
            let messages = entry.messages.len() as i32;
            let send = CommandSend {
                producer_id,
                sequence_id: entry.sequence,
                highest_sequence_id: Some(entry.sequence),
                num_messages: (messages > 1).then_some(messages),
                ..Default::default()
            };
            let command = BaseCommand { r#type: Type::SEND.into(), send: send.into(), ..Default::default() };
            let (command, metadata) = (Box::new(command), Box::new(entry.metadata.clone()));
            self.actions.push_back(Action::Send { command, metadata, payload: entry.payload.clone() });
            entry.sent = true;
        }
    }

    fn fail(&mut self, send: SendId, error: SendError) {
        self.actions.push_back(Action::Done { send, result: Err(error) });
    }
}

/// Whether a broker's refusal, of a producer, of a consumer or of a lookup, is worth another try: it can pass.
pub fn retriable(error: ServerError) -> bool {
    matches!(
        error,
        ServerError::ServiceNotReady
            | ServerError::TooManyRequests
            | ServerError::MetadataError
            | ServerError::PersistenceError
            | ServerError::UnknownError
            | ServerError::ProducerBlockedQuotaExceededError
    )
}

/// The sequence id after `last`, the last one used: 0 after none (-1). A `u64`, as on the wire, so the id after
/// `i64::MAX` doesn't overflow.
fn next_after(last: i64) -> u64 {
    u64::try_from(last).map_or(0, |last| last + 1)
}

fn key_value(key: &str, value: &str) -> KeyValue {
    KeyValue { key: key.to_string(), value: value.to_string(), ..Default::default() }
}

/// Encodes a batch as one entry (docs/5-segment-engine.md §2): the entry's metadata, which takes its first message's
/// key, publish time, delivery time and replication clusters, as Java's batch container does, with the entry's
/// sequence id, its messages' highest, and, unless `classic`, a stamp of the range of their entry-bucket hashes; and
/// the batch payload, each message with its own metadata. A `classic` entry of one message is that message alone, as
/// Java v4's batch container writes it: the message's metadata and its payload.
fn encode_entry(
    producer_name: &str,
    schema_version: Option<&[u8]>,
    batch: &[Batched],
    classic: bool,
) -> (MessageMetadata, Bytes) {
    let first = &batch[0].queued;
    if classic && batch.len() == 1 {
        let message = &first.message;
        let metadata = MessageMetadata {
            producer_name: producer_name.to_string(),
            sequence_id: batch[0].sequence,
            publish_time: first.publish_time,
            properties: message.properties.iter().map(|(k, v)| key_value(k, v)).collect(),
            partition_key: message.key.clone(),
            partition_key_b64_encoded: message.key.as_ref().map(|_| false),
            replicate_to: message.replicate_to.clone().unwrap_or_default(),
            schema_version: schema_version.map(<[u8]>::to_vec),
            event_time: message.event_time,
            deliver_at_time: message.deliver_at,
            ..Default::default()
        };
        return (metadata, message.payload.clone());
    }
    let sequence = batch.iter().map(|b| b.sequence).max().unwrap_or_default();
    let stamp =
        (!classic).then(|| batch.iter().fold((u16::MAX, 0), |(min, max), b| (min.min(b.hash), max.max(b.hash))));
    let metadata = MessageMetadata {
        producer_name: producer_name.to_string(),
        sequence_id: sequence,
        publish_time: first.publish_time,
        partition_key: first.message.key.clone(),
        partition_key_b64_encoded: first.message.key.as_ref().map(|_| false),
        replicate_to: first.message.replicate_to.clone().unwrap_or_default(),
        num_messages_in_batch: Some(batch.len() as i32),
        schema_version: schema_version.map(<[u8]>::to_vec),
        deliver_at_time: first.message.deliver_at,
        highest_sequence_id: Some(sequence),
        entry_hash_min: stamp.map(|(min, _)| u32::from(min)),
        entry_hash_max: stamp.map(|(_, max)| u32::from(max)),
        ..Default::default()
    };
    let size = batch.iter().map(|b| 16 + b.queued.message.payload.len()).sum();
    let mut payload = BytesMut::with_capacity(size);
    for batched in batch {
        let message = &batched.queued.message;
        let single = SingleMessageMetadata {
            properties: message.properties.iter().map(|(k, v)| key_value(k, v)).collect(),
            partition_key: message.key.clone(),
            partition_key_b64_encoded: message.key.as_ref().map(|_| false),
            payload_size: message.payload.len() as i32,
            event_time: message.event_time,
            sequence_id: Some(batched.sequence),
            ..Default::default()
        };
        let mut cache = SizeCache::new();
        payload.put_u32(single.compute_size(&mut cache));
        single.write_to(&mut cache, &mut payload);
        payload.put_slice(&message.payload);
    }
    (metadata, payload.freeze())
}
