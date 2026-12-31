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

//! The consumer of one segment, sans IO: its subscription, flow control, acknowledgments and redeliveries
//! (docs/5-segment-engine.md §3).
//!
//! A [`SegmentConsumer`] is a subscription's consumer on one segment topic, as Java's v4 `ConsumerImpl` is under the
//! V5 consumers. The driver registers it on a connection and feeds it the outcome, the entries and commands the
//! broker pushes, and the passing of time; the application takes its messages and acknowledges them. It hands back
//! [`Action`]s: connect, send a command, close.
//!
//! - **Flow control.** Once subscribed, it grants the broker the receiver queue size in permits, then grants more,
//!   in one `CommandFlow`, each time the application has taken half as many messages. A message it leaves out
//!   (a duplicate, compacted out, or in an entry it can't read) counts as taken. Those the broker says are acknowledged
//!   already, in a batch it delivers again, don't: it counts no permit for them. A consumer held back
//!   ([`SegmentConsumer::hold`]) grants its first permits only once released, however often it subscribes before: as
//!   Java v4's consumer of a partition waits for the partitioned consumer it belongs to.
//! - **Acknowledgments** are grouped: those made within the ack group time go out in one `CommandAck`, or at once
//!   when the group reaches its maximum size. A batch is acknowledged whole once every message of it is. Until then,
//!   with batch-index acks, an ack of it names the messages left, the only ones the broker delivers again: if it keeps
//!   track of them, which 4.0's doesn't by default. Acks are fire and forget: nothing waits for the broker.
//! - **Duplicates.** A message that the broker delivers again while its ack still waits to go out, or at or before the
//!   last cumulative ack, is dropped.
//! - **Cumulative acks** acknowledge every message up to a position. On an Exclusive or Failover subscription one
//!   `CommandAck` carries it; at a message of a batch not acknowledged whole, without batch-index acks, it goes up to
//!   the entry before. A `Key_Shared` subscription by entry bucket forbids them: the consumer acknowledges one by one
//!   every message it gave the application up to the one at the position, in the order it gave them (*key-shared* §4).
//! - **`Key_Shared`** subscriptions take keys by entry bucket, the V5 consumers' way, or by key, Java v4's: the broker
//!   splits the key hashes over the consumers, or each consumer takes the hash ranges it names ([`KeyShared`]). A
//!   classic reader can name such ranges too, on its Exclusive subscription: the broker leaves out the other keys.
//! - **Failover.** The broker tells each consumer whether it is the active one. The consumer passes that on
//!   ([`SegmentConsumer::on_active_consumer_change`]) and keeps nothing of it.
//! - **Draining.** Once paused, the consumer gives the application nothing more, and [`SegmentConsumer::is_settled`]
//!   tells when the application has acknowledged everything it was given. It never acknowledges anything itself. The
//!   Stream consumer drains a segment before it lets go of it (*key-shared* §4).
//! - **Negative acks** wait out the negative ack delay, then go out together as one
//!   `CommandRedeliverUnacknowledgedMessages` per thousand entries. A batch comes back whole, as in Java: the consumer
//!   drops what the application hasn't taken of it yet.
//! - **The ack timeout**, if there is one, asks in the same way for the entries the application took and didn't
//!   acknowledge in time. Java's tracks the messages the same way: by entry, from the first message of it taken.
//! - **Asking for everything again.** An Exclusive or Failover subscription is delivered in order, so asking for an entry
//!   again asks for every message not acknowledged, as [`SegmentConsumer::redeliver_unacknowledged`] does on any. The
//!   consumer drops the messages it has in, and starts a new epoch, which the broker puts on the messages it delivers
//!   from then on. One of an earlier epoch was on its way already: it comes again, so it is dropped.
//! - **Non-persistent topics** keep no message to deliver again, and give each one the id `0:0`. There, as in Java, acks
//!   and the ack timeout do nothing, nor do negative acks here.
//! - **Reconnecting.** After a connection loss it drops the messages the application hasn't taken, since the broker
//!   delivers them again, and subscribes again with backoff. The acks made meanwhile go out before the new permits. The
//!   negative acks and the ack timeouts still waiting are dropped: the broker delivers their messages again at once.
//! - **Seeking** moves the subscription for all its consumers: after a message, or to a publish time
//!   ([`SegmentConsumer::seek`]). The broker closes the consumers it delivers to, moves the subscription, then answers,
//!   and they subscribe again. Until the answer, the acks wait. If the broker answers the new subscribe first, so do its
//!   permits. Once the subscription moved, the consumer forgets the messages it has in and the acks waiting, which are
//!   from before. The broker starts again at the entry of the message, so the consumer leaves out that message and those
//!   before it in its batch, or only those before it ([`ConsumerOptions::start_inclusive`]): they count as taken, and
//!   aren't acknowledged. As in Java, only the consumer that seeks does: another one of the subscription takes them.
//! - **Unsubscribing** removes the subscription, which the broker lets its last consumer do, and closes the consumer.
//! - **The end of the topic.** The broker sends `CommandReachedEndOfTopic` to the consumers of a terminated segment
//!   once their subscription has acknowledged everything there. [`SegmentConsumer::is_drained`] then tells the layer
//!   above that it can let the segment go.
//! - **Readers.** A reader ([`SegmentConsumer::reader`]) has a subscription that isn't durable, so it keeps its own
//!   position: where it starts, then the last message the application took. Each subscribe starts after it, as Java's
//!   v4 reader does. The broker sends the entry of the start position again, and the reader leaves out what it read
//!   already ([`reached`]). A reader that starts at the latest position waits, without permits, until the layer above
//!   tells it the segment's last message id ([`SegmentConsumer::resolve`]): a checkpoint taken before its first
//!   message then names that message, not the moving latest.
//! - **Classic readers**, Java v4's ([`ConsumerOptions::reader_start`]), have such a subscription too, but they seek,
//!   and the layer above acknowledges what they give, so the broker can tell how far they are. They start after a
//!   message or at it ([`ConsumerOptions::start_inclusive`]), and leave out only what comes before that in its own
//!   entry, whatever was acknowledged: a message of a lower id is a new one, as on a topic that moved to another
//!   cluster. Or they start some time back, which the broker counts each time that a subscribe says so. Only the broker
//!   knows where that leads, where the latest position is, or that of a publish time. A classic reader that starts or
//!   seeks there asks it first ([`Action::Locate`]), then waits for the messages: if it has to subscribe again before
//!   the first one, it goes on from the same place. The broker's answer to a seek to a publish time can come before it
//!   closes the reader's consumer: the reader waits for that too, and asks once it has subscribed again.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::ack_timeout::AckTimeout;
use crate::backoff::{Backoff, Jitter};
use crate::entry::{self, ReceivedMessage};
use crate::frame::PayloadSection;
use crate::message_id::EntryId;
use crate::producer::{RegisterError, retriable};
use crate::proto::base_command::Type;
use crate::proto::command_ack::{AckType, ValidationError};
use crate::proto::command_subscribe::{InitialPosition, SubType};
use crate::proto::{
    BaseCommand, CommandAck, CommandFlow, CommandMessage, CommandRedeliverUnacknowledgedMessages, CommandSeek,
    CommandSubscribe, IntRange, KeySharedMeta, KeySharedMode, KeyValue, MessageIdData, Schema, ServerError,
};

/// How many entries one `CommandRedeliverUnacknowledgedMessages` names at most, as in Java.
const REDELIVER_CHUNK: usize = 1000;

/// How many batches acknowledged only in part the consumer keeps track of at most: as many as the messages the broker
/// leaves unacknowledged on a consumer, by default.
const MAX_PARTIAL_BATCHES: usize = 50_000;

/// How long a negative ack waits at least, as in Java.
const MIN_NEGATIVE_ACK_DELAY: Duration = Duration::from_millis(100);

const RECONNECT_BACKOFF: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(60));

/// A consumer's configuration. The defaults are Java's.
#[derive(Debug, Clone)]
pub struct ConsumerOptions {
    pub subscription: String,
    pub sub_type: SubType,
    /// The name the broker knows the consumer by; without one, the broker picks it.
    pub consumer_name: Option<String>,
    /// Where a new subscription starts.
    pub initial_position: InitialPosition,
    /// Whether the subscription reads the topic as compaction left it: the last message of each key, up to where
    /// compaction got, then every message. The broker allows it only on Exclusive and Failover subscriptions.
    pub read_compacted: bool,
    /// How many messages the broker may push ahead of the application.
    pub receiver_queue_size: u32,
    /// How long acks wait to go out together.
    pub ack_group_time: Duration,
    /// How many acks go out at once, whatever the time.
    pub max_ack_group_size: usize,
    /// Whether the broker hears of the messages acknowledged in a batch not acknowledged whole yet. It then delivers
    /// only the others again, if it keeps track of them: 4.0's doesn't by default, and ignores such an ack.
    pub batch_index_acks: bool,
    /// How long a negatively acknowledged message waits before the broker is asked to deliver it again: 100 ms at
    /// least.
    pub negative_ack_delay: Duration,
    /// How long the application has to acknowledge a message it took before the broker is asked to deliver it again.
    /// Zero for as long as it wants.
    pub ack_timeout: Duration,
    /// How often the consumer looks for messages past the ack timeout, which can thus come that much later. The ack
    /// timeout itself, if that is shorter.
    pub ack_timeout_tick: Duration,
    pub priority_level: Option<i32>,
    /// The subscription's properties, set when it is created.
    pub subscription_properties: Vec<(String, String)>,
    /// The consumer's properties.
    pub properties: Vec<(String, String)>,
    /// The schema declared on subscribing; `None` for raw bytes.
    pub schema: Option<Schema>,
    /// How long the first subscribe may keep failing with errors worth retrying, a seek wait for the consumer to
    /// subscribe, and a classic consumer take to get its last message ids.
    pub operation_timeout: Duration,
    /// Whether the next message after a seek to a message is that one, rather than the one after it, and so the first
    /// one of a classic reader that starts at a message: Java v4's `startMessageIdInclusive`, for the classic consumer.
    pub start_inclusive: bool,
    /// For a classic reader, where it starts. Its subscription isn't durable: it lasts as long as the consumer.
    pub reader_start: Option<ReaderStart>,
    /// For a `Key_Shared` subscription, how the consumer takes its share of the keys. For a classic reader, on an
    /// Exclusive one, [`KeyShared::Sticky`] names the keys that it reads.
    pub key_shared: KeyShared,
    /// For a `Key_Shared` subscription by key, whether the broker may give a consumer the messages of a key that came
    /// to it before the consumer that had the key acknowledged that key's earlier messages, as Java v4's
    /// `KeySharedPolicy.setAllowOutOfOrderDelivery` lets it.
    pub allow_out_of_order_delivery: bool,
    /// Whether the broker may create the topic for the consumer, as its namespace's policies say. Without it, a topic
    /// that doesn't exist refuses the consumer, as those that Java v4's consumer finds by their names.
    pub create_topic: bool,
    /// Whether it subscribes again as Java v4's consumer does, for the classic consumer: once it subscribed, it keeps
    /// trying whatever the broker refuses it with, such as `ConsumerBusy` while the broker still holds its former
    /// connection, unless the topic is gone. Without it, an error not worth retrying closes the consumer, and the layer
    /// above subscribes again.
    pub classic_reconnects: bool,
}

/// Where a classic reader starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderStart {
    /// After a message, or at it ([`ConsumerOptions::start_inclusive`]). [`EntryId::EARLIEST`] is before the first
    /// message of the topic, [`EntryId::LATEST`] after the last one.
    Message(EntryId),
    /// At the first message published this long before the broker takes the reader, or since: Java v4's
    /// `startMessageFromRollbackDuration`.
    Ago { seconds: u64 },
}

/// How a `Key_Shared` subscription's consumer takes its share of the keys. Every consumer of a subscription takes them
/// the same way: the broker refuses one that doesn't.
#[derive(Debug, Clone, Default)]
pub enum KeyShared {
    /// The broker splits the key hashes over the subscription's consumers, again each time one comes or goes: Java
    /// v4's default.
    #[default]
    AutoSplit,
    /// The consumer takes the keys whose hash is in its ranges, which no other consumer of the subscription may share.
    Sticky(StickyRanges),
    /// By entry bucket, the V5 consumers' way (*key-shared* §4): the segment's entry-bucket boundaries, declared as
    /// STICKY hash ranges with entry-bucket dispatch.
    Buckets(Vec<IntRange>),
}

/// The hash ranges a sticky `Key_Shared` consumer takes, as Java v4's `KeySharedPolicy.stickyHashRange()` names them:
/// inclusive, within the key hashes `0..=65535`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StickyRanges(Vec<RangeInclusive<u16>>);

impl StickyRanges {
    /// The ranges, checked as Java v4's `KeySharedPolicySticky.validate` checks them, and its `Range` each one: at
    /// least one range, none empty, no two sharing a hash.
    pub fn new(ranges: Vec<RangeInclusive<u16>>) -> Result<Self, InvalidRanges> {
        if ranges.is_empty() {
            return Err(InvalidRanges::None);
        }
        if let Some(empty) = ranges.iter().find(|range| range.is_empty()) {
            return Err(InvalidRanges::Empty(empty.clone()));
        }
        let mut sorted: Vec<&RangeInclusive<u16>> = ranges.iter().collect();
        sorted.sort_by_key(|range| *range.start());
        if let Some(pair) = sorted.windows(2).find(|pair| pair[1].start() <= pair[0].end()) {
            return Err(InvalidRanges::Overlapping(pair[0].clone(), pair[1].clone()));
        }
        Ok(Self(ranges))
    }

    pub fn ranges(&self) -> &[RangeInclusive<u16>] {
        &self.0
    }
}

/// Why [`StickyRanges::new`] refuses ranges.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRanges {
    #[error("sticky Key_Shared ranges must not be empty")]
    None,
    #[error("the range {0:?} ends before it starts")]
    Empty(RangeInclusive<u16>),
    #[error("the ranges {0:?} and {1:?} overlap")]
    Overlapping(RangeInclusive<u16>, RangeInclusive<u16>),
}

impl Default for ConsumerOptions {
    fn default() -> Self {
        Self {
            subscription: String::new(),
            sub_type: SubType::Shared,
            consumer_name: None,
            initial_position: InitialPosition::Latest,
            read_compacted: false,
            receiver_queue_size: 1000,
            ack_group_time: Duration::from_millis(100),
            max_ack_group_size: 1000,
            batch_index_acks: true,
            negative_ack_delay: Duration::from_secs(60),
            ack_timeout: Duration::ZERO,
            ack_timeout_tick: Duration::from_secs(1),
            priority_level: None,
            subscription_properties: Vec::new(),
            properties: Vec::new(),
            schema: None,
            operation_timeout: Duration::from_secs(30),
            start_inclusive: false,
            reader_start: None,
            key_shared: KeyShared::AutoSplit,
            allow_out_of_order_delivery: false,
            create_topic: true,
            classic_reconnects: false,
        }
    }
}

/// What the consumer asks of its driver.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// Look up the segment's topic, connect, register a consumer id, and send
    /// [`SegmentConsumer::subscribe_command`]. Report with `on_subscribed` or `on_subscribe_failed`.
    Connect { generation: u64 },
    /// Send a command that has no response on the consumer's connection: a flow, an ack or a redelivery request.
    Send(Box<BaseCommand>),
    /// Close the consumer on the broker with `CommandCloseConsumer`, then report with `on_closed`.
    CloseConsumer { generation: u64 },
    /// Send a seek on the connection of the subscription of `generation`, with a request id of the driver's. Report how it
    /// went with `on_sought`, after all that came before the answer on the connection: the messages that come after are
    /// those that follow the seek. If the connection goes first, report that, then the seek as
    /// [`RegisterError::Unavailable`].
    Seek { generation: u64, command: Box<BaseCommand> },
    /// Ask where the subscription of `generation` is, with `CommandGetLastMessageId`, whose answer has its mark-delete
    /// position. Report that with `on_located`. If the connection goes first, only report that.
    Locate { generation: u64 },
    /// Send `CommandUnsubscribe` for the subscription of `generation`, and report it done with `on_unsubscribed`. If it
    /// fails, only the application needs to know: the consumer goes on as it was.
    Unsubscribe { generation: u64 },
    /// How the first subscribe went.
    Subscribed(Result<(), RegisterError>),
    /// How a seek went.
    Sought(Result<(), SeekError>),
    /// The consumer is closed: by the application, or because its segment can't be subscribed to any more.
    Closed,
}

/// Where a seek moves the subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeekTo {
    /// After a message, as in Java v4: the next one that the consumer takes follows it, or is the message itself
    /// ([`ConsumerOptions::start_inclusive`]). [`EntryId::EARLIEST`] is before the first message of the topic,
    /// [`EntryId::LATEST`] after the last one.
    Message(EntryId),
    /// To the first message published at this time or after it, in milliseconds since the Unix epoch.
    PublishTime(u64),
}

impl SeekTo {
    /// Where a reader starts that subscribes after the seek. The broker keeps its place for it, wherever it asks to
    /// start. If it lost that of a publish time, the reader starts from the first message, to miss none.
    fn start(&self) -> EntryId {
        match self {
            SeekTo::Message(id) => *id,
            SeekTo::PublishTime(_) => EntryId::EARLIEST,
        }
    }

    /// Whether only the broker knows where it leads.
    fn is_for_the_broker_to_tell(&self) -> bool {
        matches!(self, SeekTo::PublishTime(_)) || *self == SeekTo::Message(EntryId::LATEST)
    }
}

/// Why a seek failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeekError {
    /// The consumer is closed, or it closed before the broker answered.
    Closed,
    /// Another seek is under way.
    InProgress,
    /// The consumer didn't subscribe within the operation timeout: the seek never went out, or a classic reader
    /// couldn't learn where it led.
    Timeout,
    /// The broker refused it, or didn't answer: then the subscription may have moved or not.
    Failed(RegisterError),
    /// A classic consumer doesn't have the topic of the message named.
    NotOwned(NotOwned),
}

/// Why a classic consumer refuses a message's id, to acknowledge or to seek to: it can't tell which of its topics the
/// message is of, or has none such.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NotOwned {
    /// The id names no topic, and the consumer is on several, or on one that is partitioned.
    #[error("the message id names no topic, as it must for a consumer on several topics, or on a partitioned one")]
    Unnamed,
    /// The id names this topic, which is neither one of the consumer's nor a partition of one.
    #[error("the message id names {0}, which the consumer gets no messages from")]
    Topic(String),
}

/// Why a classic consumer couldn't tell its last message ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LastMessageIdsError {
    /// The consumer is closed, or a partition's consumer is.
    Closed,
    /// The broker didn't give them all within the operation timeout.
    Timeout,
    /// The broker refused one, or the connection went before its answer.
    Failed(RegisterError),
}

/// Why an unsubscribe failed: [`SegmentConsumer::unsubscribe`] asked the broker nothing, or the broker refused it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnsubscribeError {
    Closed,
    /// The consumer lost its connection, and hasn't subscribed again yet.
    NotSubscribed,
    /// The broker refused it, or didn't answer: the consumer goes on as it was. Its driver reports that, not
    /// [`SegmentConsumer::unsubscribe`].
    Failed(RegisterError),
}

/// A seek under way.
#[derive(Debug, Clone, Copy)]
enum Seek {
    /// For the consumer to subscribe, until `deadline`.
    Waiting { to: SeekTo, deadline: Instant },
    /// For the broker's answer, on the subscription of `generation`.
    Sent { to: SeekTo, generation: u64, deadline: Instant },
    /// For the broker to close a classic reader's consumer, if it didn't yet, and for the reader to subscribe again and
    /// learn where the broker moved it, until `deadline`.
    Moved { to: SeekTo, deadline: Instant },
}

/// Whether a consumer's first permits wait for [`SegmentConsumer::release`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// They don't, or no longer.
    Off,
    /// They do.
    On,
    /// They do, and the subscription of `generation` started without them.
    Withheld { generation: u64 },
}

/// The consumer's registration on a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Link {
    /// Not subscribed, and waiting for the backoff before trying again.
    Idle {
        retry_at: Instant,
    },
    Connecting {
        generation: u64,
    },
    /// A classic reader subscribed, and waits to learn its place before it starts.
    Locating {
        generation: u64,
        consumer_id: u64,
    },
    Ready {
        generation: u64,
        consumer_id: u64,
    },
    /// Closed while subscribing: the subscription is closed when it completes.
    Abandoned {
        generation: u64,
    },
    /// Our `CommandCloseConsumer` is out.
    Closing {
        generation: u64,
    },
    Closed,
}

/// Where a classic reader is on its topic.
#[derive(Debug, Clone, Copy)]
struct Place {
    /// Where its next subscription starts: at the last message taken, or where the reader starts, which is
    /// [`EntryId::LATEST`] until the broker tells where that is.
    at: EntryId,
    /// Whether it started at the latest position, or sought it last, and took nothing since.
    at_latest: bool,
    /// How many seconds back the reader starts, until the broker tells where that leads. Meanwhile, `at` is the
    /// earliest position.
    ago: Option<u64>,
}

impl Place {
    fn new(at: EntryId) -> Self {
        Self { at, at_latest: at == EntryId::LATEST, ago: None }
    }

    fn start(start: ReaderStart) -> Self {
        match start {
            ReaderStart::Message(id) => Self::new(id),
            ReaderStart::Ago { seconds } => Self { ago: Some(seconds), ..Self::new(EntryId::EARLIEST) },
        }
    }

    /// Whether only the broker knows where it is.
    fn is_for_the_broker_to_tell(&self) -> bool {
        self.at == EntryId::LATEST || self.ago.is_some()
    }
}

/// An entry, by ledger and entry id.
pub(crate) type EntryKey = (i64, i64);

fn entry_key(id: &EntryId) -> EntryKey {
    (id.ledger_id, id.entry_id)
}

/// See the module documentation.
#[derive(Debug)]
pub struct SegmentConsumer {
    options: ConsumerOptions,
    segment_id: i64,
    topic: Arc<str>,
    /// Whether the topic keeps its messages, and gives each entry an id.
    persistent: bool,
    link: Link,
    generation: u64,
    subscribed_once: bool,
    first_deadline: Instant,
    backoff: Backoff,
    jitter: Jitter,
    /// Messages received and not taken by the application yet.
    incoming: VecDeque<ReceivedMessage>,
    /// Messages taken, or left out, since the last permits went out.
    taken: u32,
    /// Whether its first permits wait for [`SegmentConsumer::release`].
    hold: Hold,
    /// Acks waiting to go out: of whole entries, and of a part of a batch, whatever `unacked` doesn't have of it.
    acks: BTreeSet<EntryKey>,
    batch_acks: BTreeSet<EntryKey>,
    /// What is left to acknowledge of the batches that the application acknowledged, or was given, only in part,
    /// whether the ack of that part is out or not. Once nothing is, the batch is acknowledged whole. Losing track of one
    /// is safe, since the broker may then deliver it again: past [`MAX_PARTIAL_BATCHES`], the first ones go.
    unacked: BTreeMap<EntryKey, AckSet>,
    /// The cumulative ack waiting to go out.
    cumulative: Option<EntryId>,
    /// The last cumulative ack that went out on this registration: one at or before it adds nothing. The next
    /// registration forgets it, since the broker may deliver again what it covered.
    cumulative_sent: Option<EntryId>,
    ack_deadline: Option<Instant>,
    /// Negatively acknowledged entries, and when to ask for them again.
    nacks: BTreeMap<EntryKey, Instant>,
    ack_timeout: AckTimeout,
    /// How many times everything was asked for again, on an Exclusive or Failover subscription.
    epoch: u64,
    /// On a `Key_Shared` subscription by entry bucket, the messages given to the application and not acknowledged
    /// yet, in the order given, which a redelivery takes out of the segment's order. A message given again keeps its
    /// place.
    given: VecDeque<EntryId>,
    /// The same messages, to look them up.
    given_ids: BTreeSet<EntryId>,
    /// On the others, the last message given to the application, and the highest position it acknowledged
    /// cumulatively.
    last_given: Option<EntryId>,
    acked_up_to: Option<EntryId>,
    /// Draining: the application gets nothing more.
    paused: bool,
    end_of_topic: bool,
    seek: Option<Seek>,
    /// The message after which the last seek starts, or the classic reader's next subscription, if they start after
    /// one: what its entry has up to it is left out.
    start_after: Option<EntryId>,
    /// A classic reader's place.
    place: Option<Place>,
    /// A reader's position: the last message taken, or where it starts. `None` for a durable subscription, and for a
    /// classic reader's.
    position: Option<EntryId>,
    /// Why it gave up: a subscribe that failed for good.
    failure: Option<RegisterError>,
    closed: bool,
    actions: VecDeque<Action>,
}

impl SegmentConsumer {
    /// A consumer of segment `segment_id`, whose topic is `topic`, subscribing now.
    pub fn new(options: ConsumerOptions, segment_id: i64, topic: String, now: Instant) -> Self {
        let first_deadline = now + options.operation_timeout;
        let persistent = !topic.starts_with("non-persistent://");
        let ack_timeout = if persistent { options.ack_timeout } else { Duration::ZERO };
        let mut consumer = Self {
            ack_timeout: AckTimeout::new(ack_timeout, options.ack_timeout_tick, now),
            options,
            segment_id,
            topic: topic.into(),
            persistent,
            link: Link::Connecting { generation: 1 },
            generation: 1,
            subscribed_once: false,
            first_deadline,
            backoff: Backoff::new(RECONNECT_BACKOFF.0, RECONNECT_BACKOFF.1),
            jitter: Jitter::new(),
            incoming: VecDeque::new(),
            taken: 0,
            hold: Hold::Off,
            acks: BTreeSet::new(),
            batch_acks: BTreeSet::new(),
            unacked: BTreeMap::new(),
            cumulative: None,
            cumulative_sent: None,
            ack_deadline: None,
            nacks: BTreeMap::new(),
            epoch: 0,
            given: VecDeque::new(),
            given_ids: BTreeSet::new(),
            last_given: None,
            acked_up_to: None,
            paused: false,
            end_of_topic: false,
            seek: None,
            start_after: None,
            place: None,
            position: None,
            failure: None,
            closed: false,
            actions: VecDeque::new(),
        };
        if let Some(start) = consumer.options.reader_start {
            let place = Place::start(start);
            consumer.place = Some(place);
            consumer.start_after = consumer.last_left_out(place.at);
        }
        consumer.actions.push_back(Action::Connect { generation: 1 });
        consumer
    }

    /// A reader of segment `segment_id`, subscribing now, that starts after `start`: [`EntryId::EARLIEST`],
    /// [`EntryId::LATEST`] (see [`SegmentConsumer::resolve`]), or a message's id. Its subscription is not durable,
    /// and its name is the options' subscription.
    pub fn reader(options: ConsumerOptions, segment_id: i64, topic: String, start: EntryId, now: Instant) -> Self {
        let mut reader = Self::new(options, segment_id, topic, now);
        reader.position = Some(start);
        reader
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// A reader's position: the last message taken, or where it starts.
    pub fn position(&self) -> Option<EntryId> {
        self.position
    }

    /// Whether a classic reader has messages to take after its place, if the topic's last one is `last`.
    pub fn is_behind(&self, last: &EntryId) -> bool {
        let after = self.place.is_some_and(|place| entry_key(last) >= entry_key(&place.at));
        // The last id of a topic without messages is -1:-1.
        last.entry_id >= 0 && after && !self.is_left_out(last)
    }

    /// Whether a classic reader is at the latest position and starts at a message, not after it: then the topic's last
    /// message is the next one, as in Java v4, if the application asks whether there is one before it takes any.
    pub fn starts_with_the_last_message(&self) -> bool {
        self.options.start_inclusive && self.place.is_some_and(|place| place.at_latest)
    }

    /// The generation of its subscription, while it is subscribed.
    pub fn subscription(&self) -> Option<u64> {
        match self.link {
            Link::Ready { generation, .. } | Link::Locating { generation, .. } => Some(generation),
            _ => None,
        }
    }

    /// Why it gave up, if it did: the error of a subscribe that failed for good.
    pub fn failure(&self) -> Option<&RegisterError> {
        self.failure.as_ref()
    }

    /// The `CommandSubscribe` to register the consumer with, as `consumer_id`. The driver sets its request id.
    pub fn subscribe_command(&self, consumer_id: u64) -> BaseCommand {
        let key_values = |pairs: &[(String, String)]| -> Vec<KeyValue> {
            pairs
                .iter()
                .map(|(key, value)| KeyValue { key: key.clone(), value: value.clone(), ..Default::default() })
                .collect()
        };
        // The broker may have moved a classic reader already where a seek leads, before it answered.
        let place = self.place.map(|place| match self.seek {
            Some(Seek::Sent { to, .. } | Seek::Moved { to, .. }) => Place::new(to.start()),
            _ => place,
        });
        let start = self.position.or(place.map(|place| place.at));
        // A classic reader names its key ranges as it subscribes, though its subscription is Exclusive, as Java v4's
        // does.
        let names_keys =
            self.options.sub_type == SubType::Key_Shared || matches!(self.options.key_shared, KeyShared::Sticky(_));
        let subscribe = CommandSubscribe {
            topic: self.topic.to_string(),
            subscription: self.options.subscription.clone(),
            subType: self.options.sub_type,
            consumer_id,
            consumer_name: self.options.consumer_name.clone(),
            priority_level: self.options.priority_level,
            metadata: key_values(&self.options.properties),
            schema: self.options.schema.clone().into(),
            initialPosition: Some(self.options.initial_position),
            read_compacted: self.options.read_compacted.then_some(true),
            subscription_properties: key_values(&self.options.subscription_properties),
            keySharedMeta: names_keys.then(|| self.key_shared_meta()).into(),
            // A reader's subscription lasts as long as its consumer, and starts after its position.
            durable: start.map(|_| false),
            start_message_id: start.map(|start| start.to_proto()).into(),
            start_message_rollback_duration_sec: place.and_then(|place| place.ago),
            force_topic_creation: (!self.options.create_topic).then_some(false),
            consumer_epoch: Some(self.epoch),
            ..Default::default()
        };
        BaseCommand { r#type: Type::SUBSCRIBE.into(), subscribe: subscribe.into(), ..Default::default() }
    }

    /// How a `Key_Shared` consumer takes its keys, as Java v4 declares its `KeySharedPolicy`, or by entry bucket.
    fn key_shared_meta(&self) -> KeySharedMeta {
        let by_key = KeySharedMeta {
            keySharedMode: KeySharedMode::AUTO_SPLIT,
            allowOutOfOrderDelivery: Some(self.options.allow_out_of_order_delivery),
            ..Default::default()
        };
        match &self.options.key_shared {
            KeyShared::AutoSplit => by_key,
            KeyShared::Sticky(sticky) => KeySharedMeta {
                keySharedMode: KeySharedMode::STICKY,
                hashRanges: sticky.0.iter().map(int_range).collect(),
                ..by_key
            },
            KeyShared::Buckets(ranges) => KeySharedMeta {
                keySharedMode: KeySharedMode::STICKY,
                hashRanges: ranges.clone(),
                entryBucketDispatch: Some(true),
                ..Default::default()
            },
        }
    }

    /// The broker registered the consumer of `generation` as `consumer_id`.
    pub fn on_subscribed(&mut self, generation: u64, consumer_id: u64) {
        if self.link == (Link::Abandoned { generation }) {
            // Closed meanwhile: close the subscription unused.
            self.link = Link::Closing { generation };
            self.actions.push_back(Action::CloseConsumer { generation });
            return;
        }
        if self.link != (Link::Connecting { generation }) {
            return;
        }
        self.link = Link::Ready { generation, consumer_id };
        self.backoff.reset();
        self.cumulative_sent = None;
        // A reader at the latest position waits for where that is, and a consumer whose seek is out for whether the
        // subscription moved.
        if self.position != Some(EntryId::LATEST) && !self.is_seek_out() {
            self.locate_or_start(generation, consumer_id);
        }
    }

    /// A reader at the latest position learns where that is, from the segment's last message id asked on its
    /// subscription of `generation`, and starts reading after it. The messages the broker sends from before that
    /// position, published while the reader subscribed, are left out.
    pub fn resolve(&mut self, generation: u64, position: EntryId) {
        let Link::Ready { generation: current, consumer_id } = self.link else { return };
        if current == generation && self.position == Some(EntryId::LATEST) {
            self.position = Some(position);
            self.start(generation, consumer_id);
        }
    }

    /// Starts on the subscription of `generation`: at once, unless a classic reader has to learn its place first. A
    /// non-persistent topic has no places.
    fn locate_or_start(&mut self, generation: u64, consumer_id: u64) {
        let unknown = self.persistent && self.place.is_some_and(|place| place.is_for_the_broker_to_tell());
        if unknown || matches!(self.seek, Some(Seek::Moved { .. })) {
            self.link = Link::Locating { generation, consumer_id };
            self.actions.push_back(Action::Locate { generation });
        } else {
            self.start(generation, consumer_id);
        }
    }

    /// The subscription of `generation`, a classic reader's, is at `position`: every message up to there counts as
    /// acknowledged. The reader's place is the entry after it, and it starts. If the broker didn't tell, it starts all
    /// the same, and asks again the next time it subscribes. But a seek fails then: the reader may be anywhere.
    pub fn on_located(&mut self, generation: u64, position: Result<EntryId, RegisterError>) {
        let Link::Locating { generation: current, consumer_id } = self.link else { return };
        if current != generation {
            return;
        }
        self.link = Link::Ready { generation, consumer_id };
        let sought = matches!(self.seek, Some(Seek::Moved { .. }));
        if let Some(Seek::Moved { to, .. }) = self.seek {
            self.seek = None;
            self.moved(to);
        }
        if let (Some(place), Ok(position)) = (&mut self.place, &position) {
            place.at = EntryId { entry_id: position.entry_id + 1, ..*position };
            place.ago = None;
        }
        self.start(generation, consumer_id);
        if sought {
            self.actions.push_back(Action::Sought(position.map(drop).map_err(SeekError::Failed)));
        }
    }

    /// Completes the first subscribe, grants the broker its permits on the subscription of `generation`, unless they
    /// are held back, and sends the seek waiting for that, if any.
    fn start(&mut self, generation: u64, consumer_id: u64) {
        if !std::mem::replace(&mut self.subscribed_once, true) {
            self.actions.push_back(Action::Subscribed(Ok(())));
        }
        // The acks made while subscribing go first, as in Java. The broker delivers again all that they leave: nothing
        // waits to be asked for.
        self.flush_acks();
        self.nacks.clear();
        self.ack_timeout.clear();
        self.taken = 0;
        if self.hold == Hold::Off {
            self.send(flow(consumer_id, self.options.receiver_queue_size));
        } else {
            self.hold = Hold::Withheld { generation };
        }
        self.send_seek();
    }

    /// Subscribing the consumer of `generation` failed. Errors worth retrying are retried with backoff: for as long
    /// as the operation timeout the first time, and without end after that. Any other error closes the consumer, but
    /// see [`ConsumerOptions::classic_reconnects`].
    pub fn on_subscribe_failed(&mut self, generation: u64, error: RegisterError, now: Instant) {
        if self.link == (Link::Abandoned { generation }) {
            self.link = Link::Closed;
            return;
        }
        if self.link != (Link::Connecting { generation }) {
            return;
        }
        let worth_retrying = match &error {
            RegisterError::Server { error, .. } if self.subscribed_once && self.options.classic_reconnects => {
                *error != ServerError::TopicNotFound
            }
            RegisterError::Server { error, .. } => retriable(*error),
            RegisterError::Connection(_) => self.subscribed_once,
            RegisterError::Unavailable(_) => true,
        };
        if worth_retrying && (self.subscribed_once || now < self.first_deadline) {
            return self.retry_later(now);
        }
        self.link = Link::Closed;
        self.failure = Some(error.clone());
        if !self.subscribed_once {
            self.actions.push_back(Action::Subscribed(Err(error)));
        }
        self.finish_close();
    }

    /// An entry the broker pushed for the consumer of `generation`.
    pub fn on_message(&mut self, generation: u64, message: &CommandMessage, section: &PayloadSection) {
        let Link::Ready { generation: current, consumer_id } = self.link else { return };
        if current != generation {
            return;
        }
        match entry::decode(self.segment_id, &self.topic, message, section) {
            Ok(decoded) => {
                self.taken += decoded.skipped;
                if message.consumer_epoch.is_some_and(|epoch| epoch < self.epoch) {
                    // On its way since before everything was asked for again.
                    self.taken += decoded.messages.len() as u32;
                } else {
                    self.receive(decoded.messages);
                }
            }
            Err(error) => {
                // A corrupt entry is dropped with the reason; one this client can't read stays unacknowledged.
                if let Some(validation) = error.validation_error() {
                    let key = entry_key(&EntryId::from_proto(&message.message_id));
                    self.send(ack(consumer_id, vec![entry_id(key)], Some(validation)));
                }
                self.taken += 1;
            }
        }
        self.grant_permits();
    }

    /// Queues the messages of an entry for the application, less those a reader read before it subscribed, those up to
    /// the message a seek or a classic reader started after, and the duplicates of messages acknowledged already. They
    /// count as taken.
    fn receive(&mut self, messages: Vec<ReceivedMessage>) {
        let Some(EntryId { batch_size, .. }) = messages.first().map(|message| message.id.entry) else { return };
        let key = entry_key(&messages[0].id.entry);
        let whole = self.acks.contains(&key);
        let part = if self.batch_acks.contains(&key) { self.unacked.get(&key) } else { None };
        let queued = self.incoming.len();
        for message in messages {
            let id = &message.id.entry;
            let read = self.position.is_some_and(|position| reached(&position, id)) || self.is_left_out(id);
            let acknowledged = whole
                || self.is_covered(id)
                || part.zip(index_in_batch(id)).is_some_and(|(left, index)| !left.contains(index));
            if read || acknowledged {
                self.taken += 1;
            } else {
                self.incoming.push_back(message);
            }
        }
        // What is queued is what there is to acknowledge, whatever was acknowledged of the batch before. A reader
        // acknowledges none.
        let given = self.incoming.range(queued..);
        if given.len() == batch_size as usize {
            self.unacked.remove(&key);
        } else if given.len() > 0 && batch_size > 1 && self.position.is_none() {
            let mut left = AckSet::none(batch_size);
            given.filter_map(|message| index_in_batch(&message.id.entry)).for_each(|index| left.insert(index));
            *self.left_of(key, batch_size) = left;
        }
    }

    /// Whether a message is left out: it is in the entry that the last seek, or a classic reader's subscription,
    /// started after, and not after that.
    fn is_left_out(&self, id: &EntryId) -> bool {
        self.start_after.is_some_and(|start| entry_key(&start) == entry_key(id) && reached(&start, id))
    }

    /// The last message to leave out, of its entry, for the next message to follow `id`, or to be the one at `id`
    /// ([`ConsumerOptions::start_inclusive`]): the one before it in its batch then. A non-persistent topic gives every
    /// message the same id.
    fn last_left_out(&self, id: EntryId) -> Option<EntryId> {
        if !self.persistent {
            return None;
        }
        if !self.options.start_inclusive {
            return Some(id);
        }
        (id.batch_index > 0).then(|| EntryId { batch_index: id.batch_index - 1, ..id })
    }

    /// The broker says, for the consumer of `generation`, whether it is the active consumer of its Failover
    /// subscription. Returns what it says if that is the consumer's current subscription, subscribed or still
    /// subscribing: a broker tells a consumer that joins without changing the active one before it answers the
    /// subscribe. The consumer keeps nothing of it. The layer above passes it on, as Java v4's consumer passes it to
    /// its `ConsumerEventListener`, each time, the same news again too.
    pub fn on_active_consumer_change(&self, generation: u64, active: bool) -> Option<bool> {
        let current = match self.link {
            Link::Connecting { generation } | Link::Ready { generation, .. } => generation,
            _ => return None,
        };
        (current == generation).then_some(active)
    }

    /// The broker says the segment's topic is terminated and the subscription has acknowledged everything there.
    pub fn on_reached_end_of_topic(&mut self, generation: u64) {
        if matches!(self.link, Link::Ready { generation: current, .. } if current == generation) {
            self.end_of_topic = true;
        }
    }

    /// The consumer of `generation` lost its connection, or the broker closed it.
    pub fn on_disconnected(&mut self, generation: u64, now: Instant) {
        match self.link {
            Link::Ready { generation: current, .. } | Link::Locating { generation: current, .. }
                if current == generation =>
            {
                // The broker delivers them again.
                self.incoming.clear();
                self.retry_later(now);
            }
            Link::Closing { generation: current } | Link::Abandoned { generation: current }
                if current == generation =>
            {
                self.on_closed(generation);
            }
            _ => {}
        }
    }

    /// Our `CommandCloseConsumer` for `generation` was answered, or its connection closed.
    pub fn on_closed(&mut self, generation: u64) {
        if matches!(self.link, Link::Closing { generation: current } | Link::Abandoned { generation: current } if current == generation)
        {
            self.link = Link::Closed;
            self.finish_close();
        }
    }

    /// The next message for the application, if one is in and the consumer isn't paused.
    pub fn next_message(&mut self) -> Option<ReceivedMessage> {
        if self.paused {
            return None;
        }
        let message = self.incoming.pop_front()?;
        if let Some(position) = &mut self.position {
            *position = message.id.entry;
        }
        if self.persistent
            && let Some(place) = &mut self.place
        {
            *place = Place::new(message.id.entry);
            self.start_after = Some(message.id.entry);
        }
        self.ack_timeout.hold(entry_key(&message.id.entry));
        self.taken += 1;
        self.grant_permits();
        if self.by_bucket() {
            if self.given_ids.insert(message.id.entry) {
                self.given.push_back(message.id.entry);
            }
        } else {
            self.last_given = Some(message.id.entry);
        }
        Some(message)
    }

    /// How many messages are in, waiting for the application: none while paused.
    pub fn available(&self) -> usize {
        if self.paused { 0 } else { self.incoming.len() }
    }

    /// Acknowledges a message this consumer delivered.
    pub fn acknowledge(&mut self, id: &EntryId, now: Instant) {
        if !self.persistent {
            return;
        }
        if self.given_ids.remove(id) {
            self.given.retain(|given| given != id);
        }
        self.record_ack(id);
        self.group_acks(now);
    }

    /// Acknowledges every message up to and including `position` (*client-behavior* §6). On an Exclusive or Failover
    /// subscription, one cumulative ack carries it, unless one at or after it went out already on this registration. A
    /// classic reader's goes out in any case.
    ///
    /// A `Key_Shared` subscription by entry bucket forbids cumulative acks: every message given to the application up
    /// to the one at `position`, in the order given, is acknowledged on its own (*key-shared* §4). Not by position, as
    /// the spec says: a redelivery, such as the messages of a member that crashed, can come after messages further on
    /// in the segment. By position, an ack of the redelivered message would leave those given before it, which a drain
    /// then waits for in vain, and an ack of one of those would cover a redelivered message the application took later.
    ///
    /// Not for a Shared subscription, nor a `Key_Shared` one by key, where Java v4 refuses cumulative acks.
    pub fn acknowledge_cumulative(&mut self, position: &EntryId, now: Instant) {
        if !self.persistent {
            return;
        }
        if self.by_bucket() {
            if self.given_ids.contains(position) {
                while let Some(id) = self.given.pop_front() {
                    self.given_ids.remove(&id);
                    self.record_ack(&id);
                    if id == *position {
                        break;
                    }
                }
                self.group_acks(now);
            }
            return;
        }
        self.acked_up_to = self.acked_up_to.max(Some(*position));
        if self.is_covered(position) {
            return;
        }
        // What the ack covers: the whole entry, but for the messages left in its batch.
        let mut ack = EntryId { batch_index: -1, batch_size: 0, ..*position };
        if let Some(index) = index_in_batch(position) {
            let left = self.left_of(entry_key(position), position.batch_size);
            left.remove_up_to(index);
            if !left.is_empty() {
                if self.options.batch_index_acks {
                    ack = *position;
                } else {
                    ack.entry_id -= 1;
                }
            }
        }
        // The first entry it doesn't cover whole.
        let next = (ack.ledger_id, if ack.batch_index < 0 { ack.entry_id.saturating_add(1) } else { ack.entry_id });
        self.unacked.extract_if(..next, |_, _| true).for_each(drop);
        self.nacks.extract_if(..next, |_, _| true).for_each(drop);
        self.ack_timeout.release_before(next);
        if !self.is_covered(&ack) {
            self.cumulative = Some(ack);
            self.group_acks(now);
        }
    }

    /// Whether a cumulative ack waiting to go out, or the last one out on this registration, covers `id`. Never for a
    /// classic reader, whose place tells what it read: a message of a lower id is a new one.
    fn is_covered(&self, id: &EntryId) -> bool {
        self.place.is_none() && self.cumulative.or(self.cumulative_sent).is_some_and(|ack| covers(&ack, id))
    }

    /// Asks for a message again after the negative ack delay. The broker delivers its whole entry again, and on an
    /// Exclusive or Failover subscription every message not acknowledged. Another negative ack of the same entry
    /// doesn't start the delay again.
    pub fn negative_acknowledge(&mut self, id: &EntryId, now: Instant) {
        if !self.persistent {
            return;
        }
        let key = entry_key(id);
        self.ack_timeout.release(&key);
        self.nacks.entry(key).or_insert(now + self.options.negative_ack_delay.max(MIN_NEGATIVE_ACK_DELAY));
    }

    /// Asks the broker to deliver again every message not acknowledged, as Java v4's
    /// `redeliverUnacknowledgedMessages()`: on an Exclusive or Failover subscription in order, from the first one. The
    /// messages in are dropped, and so are the negative acks and the ack timeouts waiting, since all of them come again.
    /// While it isn't subscribed it does nothing: the broker delivers them again on its own once it is.
    pub fn redeliver_unacknowledged(&mut self) {
        let Link::Ready { consumer_id, .. } = self.link else { return };
        if !self.persistent {
            return;
        }
        // The broker doesn't deliver again what it knows to be acknowledged.
        self.flush_acks();
        self.taken += self.incoming.len() as u32;
        self.incoming.clear();
        self.nacks.clear();
        self.ack_timeout.clear();
        let epoch = self.in_order().then(|| {
            self.epoch += 1;
            self.epoch
        });
        self.send(redeliver(consumer_id, Vec::new(), epoch));
        self.grant_permits();
    }

    /// Asks the broker to deliver entries again, as [`SegmentConsumer::redeliver_unacknowledged`] does everything.
    fn redeliver_entries(&mut self, entries: BTreeSet<EntryKey>) {
        let Link::Ready { consumer_id, .. } = self.link else { return };
        if entries.is_empty() {
            return;
        }
        if self.in_order() {
            return self.redeliver_unacknowledged();
        }
        self.flush_acks();
        for key in &entries {
            self.nacks.remove(key);
            self.ack_timeout.release(key);
        }
        let queued = self.incoming.len();
        self.incoming.retain(|message| !entries.contains(&entry_key(&message.id.entry)));
        self.taken += (queued - self.incoming.len()) as u32;
        let ids: Vec<MessageIdData> = entries.into_iter().map(entry_id).collect();
        for chunk in ids.chunks(REDELIVER_CHUNK) {
            self.send(redeliver(consumer_id, chunk.to_vec(), None));
        }
        self.grant_permits();
    }

    /// Moves the subscription, as Java v4's `seek` does. [`Action::Sought`] tells how it went, unless it is refused here:
    /// the consumer is closed, or another seek is under way. If the consumer isn't subscribed, the seek waits until it is,
    /// for the operation timeout at most. A classic reader seeks too, and is done once it knows its new place.
    ///
    /// For the classic consumer and reader: neither a V5 reader's position nor what a V5 consumer drains follows it.
    pub fn seek(&mut self, to: SeekTo, now: Instant) -> Result<(), SeekError> {
        if matches!(self.link, Link::Abandoned { .. } | Link::Closing { .. } | Link::Closed) {
            return Err(SeekError::Closed);
        }
        if self.seek.is_some() {
            return Err(SeekError::InProgress);
        }
        self.seek = Some(Seek::Waiting { to, deadline: now + self.options.operation_timeout });
        self.send_seek();
        Ok(())
    }

    /// Sends the seek waiting, if there is one and the consumer is subscribed.
    fn send_seek(&mut self) {
        if let (Some(Seek::Waiting { to, deadline }), Link::Ready { generation, consumer_id }) = (self.seek, self.link)
        {
            self.seek = Some(Seek::Sent { to, generation, deadline });
            self.actions.push_back(Action::Seek { generation, command: Box::new(seek(consumer_id, &to)) });
        }
    }

    /// Whether a seek went out that the broker hasn't answered.
    fn is_seek_out(&self) -> bool {
        matches!(self.seek, Some(Seek::Sent { .. }))
    }

    /// How the seek sent on the subscription of `generation` went.
    pub fn on_sought(&mut self, generation: u64, result: Result<(), RegisterError>) {
        let Some(Seek::Sent { to, generation: sent, deadline }) = self.seek else { return };
        if sent != generation {
            return;
        }
        if result.is_ok() && self.persistent && self.place.is_some() && to.is_for_the_broker_to_tell() {
            self.seek = Some(Seek::Moved { to, deadline });
            // Subscribed again before the answer came. If it is on the same subscription still, the answer overtook the
            // close of its consumer, which is to come.
            if let Link::Ready { generation: current, consumer_id } = self.link
                && current != generation
            {
                self.locate_or_start(current, consumer_id);
            }
            return;
        }
        self.seek = None;
        if result.is_ok() {
            self.moved(to);
        }
        match self.link {
            // Still subscribed: the broker refused it, closed only the active consumer of a Failover subscription, which
            // this one isn't, or did nothing, on a non-persistent topic.
            Link::Ready { generation: current, .. } if current == generation => {
                if result.is_ok() {
                    // What it has in may be from after the seek, if it became the active consumer before the answer. It
                    // can't tell, so it asks for everything again.
                    self.taken += self.incoming.len() as u32;
                    self.incoming.clear();
                    self.redeliver_unacknowledged();
                    self.grant_permits();
                } else {
                    self.flush_acks();
                }
            }
            // Subscribed again before the answer came.
            Link::Ready { generation: current, consumer_id } => self.locate_or_start(current, consumer_id),
            _ => {}
        }
        self.actions.push_back(Action::Sought(result.map_err(SeekError::Failed)));
    }

    /// The broker moved the subscription: it delivers from the new position on, whatever was acknowledged before.
    fn moved(&mut self, to: SeekTo) {
        self.acks.clear();
        self.batch_acks.clear();
        self.unacked.clear();
        self.cumulative = None;
        self.cumulative_sent = None;
        self.end_of_topic = false;
        self.start_after = match to {
            SeekTo::Message(id) => self.last_left_out(id),
            SeekTo::PublishTime(_) => None,
        };
        self.place = self.place.map(|_| Place::new(to.start()));
    }

    /// Removes the subscription, as Java v4's `unsubscribe` does. The broker refuses it unless this is the subscription's
    /// last consumer. Once it is done, the consumer is closed.
    pub fn unsubscribe(&mut self) -> Result<(), UnsubscribeError> {
        match self.link {
            Link::Ready { generation, .. } | Link::Locating { generation, .. } => {
                self.actions.push_back(Action::Unsubscribe { generation });
                Ok(())
            }
            Link::Idle { .. } | Link::Connecting { .. } => Err(UnsubscribeError::NotSubscribed),
            Link::Abandoned { .. } | Link::Closing { .. } | Link::Closed => Err(UnsubscribeError::Closed),
        }
    }

    /// The broker removed the subscription that the consumer of `generation` had, and the consumer with it.
    pub fn on_unsubscribed(&mut self, generation: u64) {
        if self.subscription() == Some(generation) {
            self.link = Link::Closed;
        }
        // Even if it lost that subscription meanwhile: subscribing again would create another.
        self.close();
    }

    /// Whether the segment is done for this consumer: its topic is terminated, the subscription acknowledged
    /// everything there, and this consumer has nothing left to deliver or to acknowledge.
    pub fn is_drained(&self) -> bool {
        self.end_of_topic && self.incoming.is_empty() && !self.acks_waiting()
    }

    /// Stops giving the application messages, to drain the consumer before it closes: the messages in stay for the
    /// broker to deliver again once it does. For good.
    pub fn pause(&mut self) {
        self.paused = true;
    }

    /// Holds back its first permits until [`SegmentConsumer::release`]: it subscribes, and asks for no message.
    pub fn hold(&mut self) {
        self.hold = Hold::On;
    }

    /// Grants the broker the first permits held back: at once if its subscription started without them, else as it
    /// starts. Again, it does nothing.
    pub fn release(&mut self) {
        let hold = std::mem::replace(&mut self.hold, Hold::Off);
        if let (Hold::Withheld { generation }, Link::Ready { generation: current, consumer_id }) = (hold, self.link)
            && generation == current
        {
            self.send(flow(consumer_id, self.options.receiver_queue_size));
        }
    }

    /// Whether the application acknowledged every message it was given: each one on a `Key_Shared` subscription by
    /// entry bucket, the last one, cumulatively, on the others.
    pub fn is_settled(&self) -> bool {
        self.given.is_empty() && self.last_given <= self.acked_up_to
    }

    /// Whether the broker delivers the subscription in order, to one consumer at a time.
    fn in_order(&self) -> bool {
        matches!(self.options.sub_type, SubType::Exclusive | SubType::Failover)
    }

    /// Whether it is a `Key_Shared` consumer by entry bucket, which keeps what it gave the application in order.
    fn by_bucket(&self) -> bool {
        self.options.sub_type == SubType::Key_Shared && matches!(self.options.key_shared, KeyShared::Buckets(_))
    }

    /// Whether the consumer is closed, or closing: by the application, or as it gave up.
    pub fn is_closed(&self) -> bool {
        matches!(self.link, Link::Abandoned { .. } | Link::Closing { .. } | Link::Closed)
    }

    /// Whether the consumer is closed and nothing of it is left on a connection: no subscribe or close in flight.
    /// [`Action::Closed`] can come before that: a consumer closed while subscribing still closes the subscription
    /// once the subscribe completes.
    pub fn is_finished(&self) -> bool {
        self.link == Link::Closed
    }

    /// Closes the consumer: its acks go out first, unless a seek is out. The messages not taken yet, and the negative acks
    /// and ack timeouts still waiting, are dropped: the broker delivers those messages again. Can be called again.
    pub fn close(&mut self) {
        self.incoming.clear();
        self.nacks.clear();
        self.ack_timeout.clear();
        match self.link {
            Link::Ready { generation, .. } | Link::Locating { generation, .. } => {
                self.flush_acks();
                self.link = Link::Closing { generation };
                self.actions.push_back(Action::CloseConsumer { generation });
            }
            Link::Connecting { generation } => {
                self.link = Link::Abandoned { generation };
                self.finish_close();
            }
            Link::Idle { .. } | Link::Closed => {
                self.link = Link::Closed;
                self.finish_close();
            }
            Link::Abandoned { .. } | Link::Closing { .. } => {}
        }
    }

    /// When the consumer next has something to do: send its acks, ask for messages negatively acknowledged or past
    /// their ack timeout, subscribe again, or give up on a seek.
    pub fn poll_timeout(&self) -> Option<Instant> {
        let retry = match self.link {
            Link::Idle { retry_at } => Some(retry_at),
            _ => None,
        };
        let nack = self.nacks.values().min().copied();
        let seek = match self.seek {
            Some(Seek::Waiting { deadline, .. } | Seek::Moved { deadline, .. }) => Some(deadline),
            _ => None,
        };
        [retry, self.ack_deadline, nack, self.ack_timeout.next_tick(), seek].into_iter().flatten().min()
    }

    pub fn handle_timeout(&mut self, now: Instant) {
        if self.ack_deadline.is_some_and(|deadline| deadline <= now) {
            self.flush_acks();
        }
        let mut due = self.ack_timeout.expire(now);
        due.extend(self.nacks.extract_if(.., |_, at| *at <= now).map(|(key, _)| key));
        self.redeliver_entries(due);
        if let Some(Seek::Waiting { to, deadline } | Seek::Moved { to, deadline }) = self.seek
            && deadline <= now
        {
            if matches!(self.seek.take(), Some(Seek::Moved { .. })) {
                self.moved(to);
            }
            self.actions.push_back(Action::Sought(Err(SeekError::Timeout)));
        }
        if let Link::Idle { retry_at } = self.link
            && retry_at <= now
        {
            self.generation += 1;
            self.link = Link::Connecting { generation: self.generation };
            self.actions.push_back(Action::Connect { generation: self.generation });
        }
    }

    pub fn poll_action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }

    fn retry_later(&mut self, now: Instant) {
        // The broker may have lost the place that a seek moved a classic reader to: it seeks again. Not if it was
        // subscribed until now: this is the close that the answer overtook, and the broker keeps its place.
        if let Some(Seek::Moved { to, deadline }) = self.seek
            && !matches!(self.link, Link::Ready { .. })
        {
            self.seek = Some(Seek::Waiting { to, deadline });
        }
        let retry_at = now + self.backoff.next_delay(self.jitter.next());
        // The first subscribe is tried once more as its time is up.
        let last_try = Some(self.first_deadline).filter(|&last| !self.subscribed_once && now < last);
        self.link = Link::Idle { retry_at: last_try.map_or(retry_at, |last| retry_at.min(last)) };
    }

    fn finish_close(&mut self) {
        if self.seek.take().is_some() {
            self.actions.push_back(Action::Sought(Err(SeekError::Closed)));
        }
        if !std::mem::replace(&mut self.closed, true) {
            self.actions.push_back(Action::Closed);
        }
    }

    /// Grants the broker more permits once half the receiver queue was taken.
    fn grant_permits(&mut self) {
        let Link::Ready { consumer_id, .. } = self.link else { return };
        if self.taken >= (self.options.receiver_queue_size / 2).max(1) {
            let permits = std::mem::take(&mut self.taken);
            self.send(flow(consumer_id, permits));
        }
    }

    /// Takes note of an individual ack: of a whole entry, or of one message of a batch, which is the whole entry once no
    /// other is left. Nothing asks for an entry again once it is acknowledged whole.
    fn record_ack(&mut self, id: &EntryId) {
        let key = entry_key(id);
        if let Some(index) = index_in_batch(id) {
            let left = self.left_of(key, id.batch_size);
            left.remove(index);
            if !left.is_empty() {
                if self.options.batch_index_acks {
                    self.batch_acks.insert(key);
                }
                return;
            }
        }
        self.unacked.remove(&key);
        self.batch_acks.remove(&key);
        self.nacks.remove(&key);
        self.ack_timeout.release(&key);
        self.acks.insert(key);
    }

    /// What is left to acknowledge of a batch, to change it: all of it, if nothing is known of it.
    fn left_of(&mut self, key: EntryKey, batch_size: i32) -> &mut AckSet {
        if self.unacked.len() >= MAX_PARTIAL_BATCHES && !self.unacked.contains_key(&key) {
            self.unacked.pop_first();
        }
        self.unacked.entry(key).or_insert_with(|| AckSet::all(batch_size))
    }

    fn acks_waiting(&self) -> bool {
        !self.acks.is_empty() || !self.batch_acks.is_empty() || self.cumulative.is_some()
    }

    /// Sends the acks waiting, if any, at once if the group is full or there is no grouping, else at the ack group
    /// time.
    fn group_acks(&mut self, now: Instant) {
        if self.options.ack_group_time.is_zero()
            || self.acks.len() + self.batch_acks.len() >= self.options.max_ack_group_size
        {
            self.flush_acks();
        } else if self.acks_waiting() {
            self.ack_deadline.get_or_insert(now + self.options.ack_group_time);
        }
    }

    /// Sends the acks waiting, when subscribed and no seek is out; otherwise they wait for that. After a seek that the
    /// broker did and didn't answer yet, they would acknowledge messages it delivers again.
    fn flush_acks(&mut self) {
        self.ack_deadline = None;
        let Link::Ready { consumer_id, .. } = self.link else { return };
        if self.is_seek_out() {
            return;
        }
        if let Some(position) = self.cumulative.take() {
            self.cumulative_sent = Some(position);
            self.send(cumulative_ack(consumer_id, &position));
        }
        // Whole entries first, then batch indexes, as Java writes them. A batch not tracked any more is under the
        // cumulative ack, or too old to matter.
        let part = |key| Some(MessageIdData { ack_set: self.unacked.get(&key)?.words(), ..entry_id(key) });
        let parts = std::mem::take(&mut self.batch_acks).into_iter().filter_map(part);
        let ids: Vec<MessageIdData> = std::mem::take(&mut self.acks).into_iter().map(entry_id).chain(parts).collect();
        if !ids.is_empty() {
            self.send(ack(consumer_id, ids, None));
        }
    }

    fn send(&mut self, command: BaseCommand) {
        self.actions.push_back(Action::Send(Box::new(command)));
    }
}

/// Whether a reader at `position` read `id` already: `id` is in an earlier entry, or in the same entry and not after
/// `position`. As in Java's v4 consumer, a message of a batch compares by its index, and a message that isn't in a
/// batch is its whole entry.
pub fn reached(position: &EntryId, id: &EntryId) -> bool {
    match (id.ledger_id, id.entry_id).cmp(&(position.ledger_id, position.entry_id)) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Equal => id.batch_index < 0 || id.batch_index <= position.batch_index,
        std::cmp::Ordering::Greater => false,
    }
}

/// Whether a cumulative ack at `ack` covers the message `id`, as Java's `LastCumulativeAck` compares them: one at a whole
/// entry covers every message of it, and one at a message of a batch those up to it.
fn covers(ack: &EntryId, id: &EntryId) -> bool {
    let index = |id: &EntryId| if id.batch_index < 0 { i32::MAX } else { id.batch_index };
    (entry_key(id), index(id)) <= (entry_key(ack), index(ack))
}

/// A message's index in its batch, or `None` if it is a whole entry: in no batch, or alone in one.
fn index_in_batch(id: &EntryId) -> Option<usize> {
    (id.batch_size > 1).then_some(id.batch_index)?.try_into().ok()
}

/// The messages left to acknowledge in a batch, laid out as an ack's `ack_set`: a Java `BitSet`, in 64-bit words, with a
/// bit set for each of them. Like a `BitSet`, it takes an index past its end for one not in it.
#[derive(Debug)]
struct AckSet(Vec<u64>);

impl AckSet {
    fn none(batch_size: i32) -> Self {
        Self(vec![0; (batch_size as usize).div_ceil(64)])
    }

    fn all(batch_size: i32) -> Self {
        let word = |from: i32| u64::MAX >> (64 - (batch_size - from).min(64));
        Self((0..batch_size).step_by(64).map(word).collect())
    }

    fn insert(&mut self, index: usize) {
        self.0[index / 64] |= 1 << (index % 64);
    }

    fn remove(&mut self, index: usize) {
        if let Some(word) = self.0.get_mut(index / 64) {
            *word &= !(1 << (index % 64));
        }
    }

    fn remove_up_to(&mut self, index: usize) {
        self.remove_before(index + 1);
    }

    fn remove_before(&mut self, index: usize) {
        for (word, from) in self.0.iter_mut().zip((0..).step_by(64)) {
            *word &= u64::MAX.unbounded_shl(index.saturating_sub(from) as u32);
        }
    }

    fn contains(&self, index: usize) -> bool {
        self.0.get(index / 64).is_some_and(|word| word >> (index % 64) & 1 == 1)
    }

    fn is_empty(&self) -> bool {
        self.0.iter().all(|word| *word == 0)
    }

    fn words(&self) -> Vec<i64> {
        self.0.iter().map(|word| *word as i64).collect()
    }
}

fn entry_id((ledger, entry): EntryKey) -> MessageIdData {
    MessageIdData { ledgerId: ledger as u64, entryId: entry as u64, ..Default::default() }
}

fn int_range(range: &RangeInclusive<u16>) -> IntRange {
    IntRange { start: (*range.start()).into(), end: (*range.end()).into(), ..Default::default() }
}

fn flow(consumer_id: u64, permits: u32) -> BaseCommand {
    let flow = CommandFlow { consumer_id, messagePermits: permits, ..Default::default() };
    BaseCommand { r#type: Type::FLOW.into(), flow: flow.into(), ..Default::default() }
}

fn ack(consumer_id: u64, ids: Vec<MessageIdData>, validation_error: Option<ValidationError>) -> BaseCommand {
    let ack = CommandAck {
        consumer_id,
        ack_type: AckType::Individual,
        message_id: ids,
        validation_error,
        ..Default::default()
    };
    BaseCommand { r#type: Type::ACK.into(), ack: ack.into(), ..Default::default() }
}

/// A cumulative ack up to `position`. Inside a batch, the indexes after it stay unacknowledged: they are the bits its
/// ack set keeps, as Java writes them.
fn cumulative_ack(consumer_id: u64, position: &EntryId) -> BaseCommand {
    let mut id = entry_id(entry_key(position));
    if let Some(index) = index_in_batch(position) {
        let mut left = AckSet::all(position.batch_size);
        left.remove_up_to(index);
        id.ack_set = left.words();
    }
    let ack = CommandAck { consumer_id, ack_type: AckType::Cumulative, message_id: vec![id], ..Default::default() };
    BaseCommand { r#type: Type::ACK.into(), ack: ack.into(), ..Default::default() }
}

/// Asks the broker to move the subscription. A message of a batch comes with the messages left in it, itself included, as
/// Java writes them: a broker that keeps track of them doesn't deliver the ones before.
fn seek(consumer_id: u64, to: &SeekTo) -> BaseCommand {
    let mut seek = CommandSeek { consumer_id, ..Default::default() };
    match to {
        SeekTo::Message(start) => {
            let mut id = entry_id(entry_key(start));
            if let Some(index) = index_in_batch(start) {
                let mut left = AckSet::all(start.batch_size);
                left.remove_before(index);
                id.ack_set = left.words();
            }
            seek.message_id = id.into();
        }
        SeekTo::PublishTime(time) => seek.message_publish_time = Some(*time),
    }
    BaseCommand { r#type: Type::SEEK.into(), seek: seek.into(), ..Default::default() }
}

/// Asks for entries again, or for every message not acknowledged if it names none, from `epoch` on.
fn redeliver(consumer_id: u64, ids: Vec<MessageIdData>, epoch: Option<u64>) -> BaseCommand {
    let redeliver = CommandRedeliverUnacknowledgedMessages {
        consumer_id,
        message_ids: ids,
        consumer_epoch: epoch,
        ..Default::default()
    };
    BaseCommand {
        r#type: Type::REDELIVER_UNACKNOWLEDGED_MESSAGES.into(),
        redeliverUnacknowledgedMessages: redeliver.into(),
        ..Default::default()
    }
}
