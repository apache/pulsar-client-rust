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
//! The classic consumer, sans IO (docs/9-classic-api.md §6.2, §6.3).
//!
//! A [`ClassicConsumer`] is a consumer on one regular topic or several, as Java v4's are: a `ConsumerImpl` on one topic
//! that isn't partitioned, and otherwise a `MultiTopicsConsumerImpl` over a `ConsumerImpl` per topic, or per partition
//! of a topic that is; its `PatternMultiTopicsConsumerImpl` is one on the topics that match a pattern. It runs a
//! [`SegmentConsumer`] for each, that subscribes again as Java v4's does ([`ConsumerOptions::classic_reconnects`]), and
//! its driver runs it as it runs the V5 consumers, through [`Machine`]. The actions and events of each carry its
//! segment, a number that no two share, even once one is gone: 0 for the first topic, or its first partition, and so
//! on. So do the ids of its messages, whose positions carry the partition's index, or -1, as the broker gives them.
//!
//! Below, a partition is also a topic that isn't partitioned. What the consumer adds to the segment consumers is what
//! Java v4's consumer tells the application, and what Java's consumer of several topics or partitions does:
//!
//! - **The subscribe** completes once the broker takes the consumer, on every partition ([`Action::Subscribed`]). A
//!   partition's fails if the broker refuses it for good, or if it keeps failing with errors worth retrying past the
//!   operation timeout. If one fails, the consumer's does, as the first that failed, whose topic the error names: once
//!   they have all answered, and the others are closed, their subscriptions left as they are. After that, each consumer
//!   subscribes again whenever its connection goes, through the broker's refusals: only a deleted topic closes it, and
//!   the consumer is closed once they all are.
//! - **Permits.** A partition's consumer asks for messages once none of the partitions that subscribe with it still
//!   does, as Java's wait for the consumer they belong to: those of the first subscribe, whatever their topic, then
//!   those added to a topic since. Each holds the receiver queue, or its share of what its topic's partitions may hold
//!   in all if less ([`Partitioning::total_queue_size`]).
//! - **Receives** take the partitions' messages in turn, one at a time.
//! - **Acks and negative acks** come with the topic that the message's id names, a partition's with its suffix, and go
//!   to that topic's consumer. One that isn't the consumer's is refused ([`NotOwned`]), and so is an id that names
//!   none, unless the consumer is on one topic, which isn't partitioned. Asking for everything again asks every
//!   partition. The ack timeout is each partition's.
//! - **A seek** to a message moves the subscription on the topic that its id names, under the same rules. One to a
//!   publish time, or to the earliest or the latest position, moves it on every partition, unless it names one. It
//!   completes once the broker has moved them all ([`Action::Sought`]). Where it moved, the messages taken before it
//!   are outdated ([`Machine::is_outdated`]). **An unsubscribe** removes the subscription on every partition, which
//!   closes the consumer ([`Action::Unsubscribed`]). If the broker refuses some, it removes the others all the same,
//!   and their consumers close: as in Java.
//! - **A reader** ([`ConsumerOptions::reader_start`]) is a consumer whose subscription isn't durable, as Java v4's
//!   `ReaderImpl` has one. It acknowledges each message as the application gets it, with all those before
//!   ([`Machine::deliver`]), which only tells the broker how far the reader is. Whether it has more to read, on any
//!   partition ([`ClassicConsumer::has_message`]), follows from the messages in and from the last message ids that the
//!   broker gave. An inclusive one at the latest position starts with the last message of each partition, to which it
//!   seeks at once ([`ClassicConsumer::seek_each`]). A partition added later is read from where the reader started, not
//!   from where it was moved since.
//! - **The last message ids** ([`ClassicConsumer::last_message_ids`]): each call asks the broker for the last message
//!   id on every partition, where the consumer isn't subscribed once it is again, and completes once they are all in
//!   ([`Action::LastMessageIds`]). It fails at the operation timeout, or with the first that fails: as in Java, one
//!   that the broker refuses, whose connection goes before the answer, or of a partition whose consumer is closed.
//! - **Failover's active consumer:** each time the broker says whether a partition's consumer is the active one, the
//!   news goes to the application ([`Action::ActiveConsumerChange`]), as Java's v4 consumer passes it to its
//!   `ConsumerEventListener` with the partition's index.
//! - **Partitions added later** ([`Partitioning::update_interval`]): every interval, it asks its driver for the
//!   partition count of each partitioned topic ([`Machine::poll_partition_lookup`]), and subscribes on the partitions
//!   added since. One whose subscribe fails for good gets no consumer, as in Java ([`Action::Refused`]). A count that
//!   shrank changes nothing, but none at all closes the consumers of the topic's partitions, until it has some again.
//! - **The topics that match a pattern** ([`ClassicConsumer::with_pattern`]) are those of a list from a broker, then of
//!   another every [`Pattern::period`], which the consumer asks its driver for with the hash of the topics it has
//!   ([`Action::ListTopics`]). It subscribes on the topics that came, and closes the consumers of those that went,
//!   whose subscriptions stay. A partitioned topic is listed as its partitions: nothing looks their count up. No
//!   subscribe creates a topic, and one that is gone since the list fails nothing. Any other refusal fails the first
//!   subscribe, as above. Later, it leaves the topic out until the next list, as does a topic that is deleted. With no
//!   topic at all, the consumer waits for one: it closes only as the application closes it, or removes the
//!   subscription.
//! - **The watch on those topics** ([`Action::WatchTopics`]), if they are the persistent ones: once it has subscribed,
//!   the consumer has a broker tell it at once of each topic that comes or goes. Every period, it still asks for them
//!   all: through the watch if the broker takes that, and of any broker if not, or if that one refuses or doesn't
//!   answer. It asks a second after an update too, if its topics aren't those that the broker has: one of them missed
//!   a change, or a topic refused the consumer. What the watch answers can bring topics, but if it lacks some of the
//!   consumer's, a list must tell that they are gone. A watch that is lost, or can't open, opens again after a backoff,
//!   unless the broker refused the first for good: then there is none.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::convert::Infallible;
use std::fmt;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::backoff::{Backoff, Jitter};
use crate::consumer::{
    self, ConsumerOptions, LastMessageIdsError, NotOwned, SeekError, SeekTo, SegmentConsumer, UnsubscribeError,
};
use crate::consumer_machine::{Action, Answer, Ask, Machine, WatchEvent};
use crate::entry::ReceivedMessage;
use crate::frame::PayloadSection;
use crate::message_id::EntryId;
use crate::producer::RegisterError;
use crate::proto::command_get_topics_of_namespace::Mode;
use crate::proto::{BaseCommand, CommandMessage, ServerError};
use crate::topic_list::{ListTopics, TopicList, is_system_topic, partition_of, topics_hash};

/// How a [`ClassicConsumer`] consumes its partitioned topics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Partitioning {
    /// How many messages the consumers of a topic's partitions hold in all, at most: Java's
    /// `maxTotalReceiverQueueSizeAcrossPartitions`. Each holds the receiver queue, or its share of this if less, though
    /// at least 1.
    pub total_queue_size: u32,
    /// How often to look the partition counts up, to subscribe on partitions added since (Java's
    /// `autoUpdatePartitionsInterval`); `None` not to.
    pub update_interval: Option<Duration>,
}

/// What finds the topics of a [`ClassicConsumer`] by their names: [`ClassicConsumer::with_pattern`].
pub struct Pattern {
    /// What asks a broker for them, the first time.
    pub listing: ListTopics,
    /// Whether a topic matches, by its full name: for a list that the broker didn't filter.
    pub matches: Box<dyn Fn(&str) -> bool + Send>,
    /// How often to ask for them again (Java's `patternAutoDiscoveryPeriod`).
    pub period: Duration,
}

impl fmt::Debug for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pattern").field("listing", &self.listing).field("period", &self.period).finish_non_exhaustive()
    }
}

impl Pattern {
    /// The topics of `list` that match.
    fn pick(&self, list: TopicList) -> BTreeSet<String> {
        let TopicList { topics, filtered, .. } = list;
        topics.into_iter().filter(|topic| filtered || (self.matches)(topic)).collect()
    }
}

/// How long after an update from the watch the consumer compares its topics with the broker's: what else changes comes
/// meanwhile, and many updates cost one comparison.
const SETTLE: Duration = Duration::from_secs(1);

/// The watch on the topics that match the pattern ([`Action::WatchTopics`]).
#[derive(Debug)]
struct Watch {
    state: WatchState,
    /// It was open once.
    opened: bool,
    backoff: Backoff,
    jitter: Jitter,
    /// The hash of the broker's topics, and when to compare it with that of the consumer's: the last update's, or that
    /// of an answer that came during an unsubscribe.
    told: Option<(String, Instant)>,
}

#[derive(Debug)]
enum WatchState {
    /// To open at `retry_at`, or once the consumer has subscribed.
    Closed {
        retry_at: Option<Instant>,
    },
    Opening,
    /// `rechecks`: the broker takes a check of the topics through it. `checking`: one is under way.
    Open {
        rechecks: bool,
        checking: bool,
    },
}

impl Watch {
    fn new() -> Self {
        Self {
            state: WatchState::Closed { retry_at: None },
            opened: false,
            backoff: Backoff::default(),
            jitter: Jitter::new(),
            told: None,
        }
    }

    /// There is none now: to open again after the backoff.
    fn retry(&mut self, now: Instant) {
        self.told = None;
        let delay = self.backoff.next_delay(self.jitter.next());
        self.state = WatchState::Closed { retry_at: Some(now + delay) };
    }

    fn is_checking(&self) -> bool {
        matches!(self.state, WatchState::Open { checking: true, .. })
    }

    fn poll_timeout(&self) -> Option<Instant> {
        match self.state {
            WatchState::Closed { retry_at } => retry_at,
            _ => self.told.as_ref().map(|(_, at)| *at),
        }
    }
}

/// The consumer of a partition, or of a topic that isn't partitioned.
#[derive(Debug)]
struct Partition {
    consumer: SegmentConsumer,
    /// Its index in its topic, or -1 for a topic that isn't partitioned.
    index: i32,
    /// The first segment of those that subscribe with it, whose first permits wait for them all
    /// ([`SegmentConsumer::hold`]).
    group: u64,
    /// It subscribed once.
    subscribed: bool,
    /// [`consumer::Action::Closed`] came from it.
    closed: bool,
    /// How many seeks moved its subscription.
    seeks: u64,
    /// The last message id that the broker gave, for a reader to tell whether it has more to read.
    last_id: Option<EntryId>,
    /// Its topic has no partitions any more, or is one that a pattern found, and that is gone, or refused its consumer:
    /// it goes once nothing of it is left on a connection.
    dropped: bool,
    /// When its consumer has something to do next, as [`ClassicConsumer::due`] has it.
    due: Option<Instant>,
}

/// An operation on partitions under way: how many have still to answer, and the first failure.
#[derive(Debug)]
struct Pending<E> {
    waiting: usize,
    failure: Option<E>,
}

impl<E> Pending<E> {
    fn new(waiting: usize) -> Self {
        Self { waiting, failure: None }
    }

    /// Takes a partition's answer. Returns how the operation went once every partition has answered.
    fn answer(&mut self, result: Result<(), E>) -> Option<Result<(), E>> {
        if let Err(error) = result {
            self.failure.get_or_insert(error);
        }
        self.waiting -= 1;
        (self.waiting == 0).then(|| self.failure.take().map_or(Ok(()), Err))
    }
}

/// A call for the last message ids under way.
#[derive(Debug)]
struct LastIds {
    deadline: Instant,
    /// The segments to ask once their consumers are subscribed.
    unasked: BTreeSet<u64>,
    /// The segments whose id is still to come, those included.
    missing: BTreeSet<u64>,
    /// The ids that came, by segment, each with its topic.
    ids: BTreeMap<u64, (Arc<str>, EntryId)>,
}

/// See the module documentation.
#[derive(Debug)]
pub struct ClassicConsumer {
    /// What its topics' consumers start with.
    options: ConsumerOptions,
    partitioning: Partitioning,
    /// What finds its topics, if it isn't given them.
    pattern: Option<Pattern>,
    /// The consumer of each partition, by segment.
    partitions: BTreeMap<u64, Partition>,
    next_segment: u64,
    /// The segment of each partition, by name.
    segments: HashMap<String, u64>,
    /// The partitioned topics, each with its partition count as it was last looked up. None with a pattern.
    partitioned: BTreeMap<String, u32>,
    /// When to look the partition counts up next, or to ask for the topics that match the pattern.
    next_lookup: Option<Instant>,
    /// The topics to look up, for the driver to start ([`Machine::poll_partition_lookup`]), and how many lookups are
    /// under way.
    lookups: VecDeque<String>,
    looking_up: usize,
    /// Whether the topics that [`Action::ListTopics`] asked for are still to come.
    listing: bool,
    /// The watch on the topics that match the pattern, if a broker may have one.
    watch: Option<Watch>,
    /// The first subscribe, while it is under way.
    subscribing: Option<Pending<RegisterError>>,
    /// Why it failed, until the consumer is closed, and [`Action::Subscribed`] tells.
    failure: Option<RegisterError>,
    /// Closed by the application, or as its subscribe failed.
    closing: bool,
    /// Whether [`Action::Closed`] told that it is closed.
    finished: bool,
    /// The segments whose consumers have messages in.
    ready: BTreeSet<u64>,
    /// The segment that the last message taken came from: the next one is taken from those after it first.
    turn: Option<u64>,
    /// When each partition's consumer has something to do next, the earliest first, but for those in `changed`.
    due: BTreeSet<(Instant, u64)>,
    /// The segments whose consumers changed since `due` was last brought up to date. That waits until it is needed, as
    /// each one's next deadline takes going over all of its negative acks.
    changed: Vec<u64>,
    seek: Option<Pending<SeekError>>,
    unsubscribe: Option<Pending<RegisterError>>,
    /// The calls for the last message ids under way, by number.
    last_ids: BTreeMap<u64, LastIds>,
    /// The number of the next one.
    next_call: u64,
    actions: VecDeque<Action>,
}

impl ClassicConsumer {
    /// A consumer on `topics`, each with its partition count, or 0 if it isn't partitioned, subscribing on them all
    /// now. Poll [`Machine::poll_action`] for [`Action::Subscribed`]. There is at least one topic, none is there twice,
    /// and none beside one of its own partitions.
    pub fn new(options: ConsumerOptions, topics: Vec<(String, u32)>, partitioning: Partitioning, now: Instant) -> Self {
        let mut classic = Self::without_topics(options, partitioning);
        for (topic, partitions) in topics {
            if partitions == 0 {
                classic.subscribe(topic, -1, classic.options.receiver_queue_size, 0, now);
            } else {
                classic.partitioned.insert(topic.clone(), 0);
                classic.add_partitions(&topic, partitions, 0, now);
            }
        }
        if !classic.partitioned.is_empty() {
            // As in Java, the first lookup is an interval after the subscribe starts.
            classic.next_lookup = partitioning.update_interval.map(|interval| now + interval);
        }
        classic.subscribing = Some(Pending::new(classic.partitions.len()));
        classic
    }

    /// A consumer on the topics that match `pattern`, subscribing on those of `topics` now: what the broker answered
    /// [`Pattern::listing`]. Poll [`Machine::poll_action`] for [`Action::Subscribed`]: with no topic to subscribe on,
    /// it is there at once. The partitions of a topic hold `total_queue_size` messages in all, at most, of those found
    /// together: each holds its share as if the last of them were the topic's last.
    pub fn with_pattern(
        options: ConsumerOptions,
        pattern: Pattern,
        topics: TopicList,
        total_queue_size: u32,
        now: Instant,
    ) -> Self {
        let options = ConsumerOptions { create_topic: false, ..options };
        let partitioning = Partitioning { total_queue_size, update_interval: Some(pattern.period) };
        let mut classic = Self::without_topics(options, partitioning);
        classic.next_lookup = Some(now + pattern.period);
        // The brokers watch the persistent topics only.
        classic.watch = (pattern.listing.mode == Mode::PERSISTENT).then(Watch::new);
        let topics = pattern.pick(topics);
        classic.pattern = Some(pattern);
        classic.add_topics(topics, Some(0), now);
        if classic.partitions.is_empty() {
            classic.finish_subscribe(Ok(()));
        } else {
            classic.subscribing = Some(Pending::new(classic.partitions.len()));
        }
        classic
    }

    fn without_topics(options: ConsumerOptions, partitioning: Partitioning) -> Self {
        Self {
            options: ConsumerOptions { classic_reconnects: true, ..options },
            partitioning,
            pattern: None,
            partitions: BTreeMap::new(),
            next_segment: 0,
            segments: HashMap::new(),
            partitioned: BTreeMap::new(),
            next_lookup: None,
            lookups: VecDeque::new(),
            looking_up: 0,
            listing: false,
            watch: None,
            subscribing: None,
            failure: None,
            closing: false,
            finished: false,
            ready: BTreeSet::new(),
            turn: None,
            due: BTreeSet::new(),
            changed: Vec::new(),
            seek: None,
            unsubscribe: None,
            last_ids: BTreeMap::new(),
            next_call: 0,
            actions: VecDeque::new(),
        }
    }

    /// Subscribes on the partitions of `topic` that it isn't on yet, up to `count` in all, in the group `group`.
    fn add_partitions(&mut self, topic: &str, count: u32, group: u64, now: Instant) {
        let had = self.partitioned.insert(topic.to_string(), count).unwrap_or(0);
        let queue_size = self.partition_queue_size(count);
        for index in had..count {
            self.subscribe(format!("{topic}-partition-{index}"), index as i32, queue_size, group, now);
        }
    }

    /// Subscribes on those of `topics` that it isn't on yet, by topic, then by partition: in the group `group`, or
    /// without one, the partitions of each topic in a group of their own. It takes none of the brokers' own.
    fn add_topics(&mut self, topics: BTreeSet<String>, group: Option<u64>, now: Instant) {
        let mut found: BTreeMap<String, Vec<(i32, String)>> = BTreeMap::new();
        for name in topics.into_iter().filter(|topic| !is_system_topic(topic)) {
            let (topic, index) = partition_of(&name).unwrap_or((&name, -1));
            found.entry(topic.to_string()).or_default().push((index, name));
        }
        for mut partitions in found.into_values() {
            partitions.sort_unstable();
            // The topic has as many as the last one's index says, though they may come one at a time.
            let last = partitions.last().map_or(0, |(index, _)| (*index).max(0) as u32);
            let share = self.partition_queue_size(last + 1);
            let group = group.unwrap_or(self.next_segment);
            for (index, name) in partitions {
                if !self.segments.contains_key(&name) {
                    let queue_size = if index < 0 { self.options.receiver_queue_size } else { share };
                    self.subscribe(name, index, queue_size, group, now);
                }
            }
        }
    }

    /// How many messages the consumer of each of a topic's `count` partitions holds, at most.
    fn partition_queue_size(&self, count: u32) -> u32 {
        self.options.receiver_queue_size.min(self.partitioning.total_queue_size / count).max(1)
    }

    /// Starts the consumer of `topic`, a partition of index `index` or a topic that isn't partitioned, holding its
    /// first permits.
    fn subscribe(&mut self, topic: String, index: i32, queue_size: u32, group: u64, now: Instant) {
        let segment = self.next_segment;
        self.next_segment += 1;
        let options = ConsumerOptions { receiver_queue_size: queue_size, ..self.options.clone() };
        let mut consumer = SegmentConsumer::new(options, segment as i64, topic.clone(), now);
        consumer.hold();
        self.segments.insert(topic, segment);
        let partition = Partition {
            consumer,
            index,
            group,
            subscribed: false,
            closed: false,
            seeks: 0,
            last_id: None,
            dropped: false,
            due: None,
        };
        self.partitions.insert(segment, partition);
        self.sync(segment);
    }

    /// Closes the consumers of the partitions that `topic` had: it has none any more.
    fn drop_partitions(&mut self, topic: &str) {
        let had = self.partitioned.insert(topic.to_string(), 0).unwrap_or(0);
        let segments = (0..had).filter_map(|index| self.segments.get(&format!("{topic}-partition-{index}")));
        self.drop_segments(segments.copied().collect());
    }

    /// Closes the consumers of `segments`: their topics are gone.
    fn drop_segments(&mut self, segments: Vec<u64>) {
        for segment in &segments {
            self.forget(*segment);
        }
        for segment in segments {
            self.on(segment, SegmentConsumer::close);
        }
    }

    /// The segment's topic isn't the consumer's any more. Its consumer goes as it closes.
    fn forget(&mut self, segment: u64) {
        let partition = self.partitions.get_mut(&segment).expect("a partition it has");
        partition.dropped = true;
        self.segments.remove(partition.consumer.topic());
    }

    /// The segment whose consumer gets the messages of `topic`. Without a name, that of the only topic it was given, if
    /// it isn't partitioned.
    fn owner(&self, topic: Option<&str>) -> Result<u64, NotOwned> {
        match topic {
            Some(topic) => self.segments.get(topic).copied().ok_or_else(|| NotOwned::Topic(topic.to_string())),
            None if self.pattern.is_none() && self.partitioned.is_empty() && self.partitions.len() == 1 => Ok(0),
            None => Err(NotOwned::Unnamed),
        }
    }

    /// The segments whose consumers aren't closed, nor closing.
    fn open(&self) -> Vec<u64> {
        let open = self.partitions.iter().filter(|(_, partition)| !partition.consumer.is_closed());
        open.map(|(segment, _)| *segment).collect()
    }

    /// Does `apply` on the segment's consumer, then passes on what it asks. News of one that is gone comes late.
    fn on(&mut self, segment: u64, apply: impl FnOnce(&mut SegmentConsumer)) {
        let Some(partition) = self.partitions.get_mut(&segment) else { return };
        apply(&mut partition.consumer);
        self.sync(segment);
    }

    /// Does `apply` on every consumer, then passes on what they ask.
    fn on_each(&mut self, mut apply: impl FnMut(&mut SegmentConsumer)) {
        for segment in self.partitions.keys().copied().collect::<Vec<_>>() {
            self.on(segment, &mut apply);
        }
    }

    /// Acknowledges a message of `topic` that it delivered: [`SegmentConsumer::acknowledge`].
    pub fn acknowledge(&mut self, topic: Option<&str>, id: &EntryId, now: Instant) -> Result<(), NotOwned> {
        let segment = self.owner(topic)?;
        self.on(segment, |consumer| consumer.acknowledge(id, now));
        Ok(())
    }

    /// Acknowledges messages it delivered, each with its topic, as [`ClassicConsumer::acknowledge`] does each, or none
    /// if it refuses one of them.
    pub fn acknowledge_list(&mut self, ids: &[(Option<Arc<str>>, EntryId)], now: Instant) -> Result<(), NotOwned> {
        let owners = ids.iter().map(|(topic, _)| self.owner(topic.as_deref())).collect::<Result<Vec<_>, _>>()?;
        for ((_, id), segment) in ids.iter().zip(owners) {
            self.on(segment, |consumer| consumer.acknowledge(id, now));
        }
        Ok(())
    }

    /// Acknowledges every message of `topic` up to and including `position`:
    /// [`SegmentConsumer::acknowledge_cumulative`].
    pub fn acknowledge_cumulative(
        &mut self,
        topic: Option<&str>,
        position: &EntryId,
        now: Instant,
    ) -> Result<(), NotOwned> {
        let segment = self.owner(topic)?;
        self.on(segment, |consumer| consumer.acknowledge_cumulative(position, now));
        Ok(())
    }

    /// Asks for a message of `topic` again after the negative ack delay: [`SegmentConsumer::negative_acknowledge`].
    pub fn negative_acknowledge(&mut self, topic: Option<&str>, id: &EntryId, now: Instant) -> Result<(), NotOwned> {
        let segment = self.owner(topic)?;
        self.on(segment, |consumer| consumer.negative_acknowledge(id, now));
        Ok(())
    }

    /// Asks the broker to deliver again every message not acknowledged, on every partition:
    /// [`SegmentConsumer::redeliver_unacknowledged`].
    pub fn redeliver_unacknowledged(&mut self) {
        self.on_each(SegmentConsumer::redeliver_unacknowledged);
    }

    /// Moves the subscription on `topic`: [`SegmentConsumer::seek`]. Without a name, a seek to a publish time, or to
    /// the earliest or the latest position, moves it on every partition. [`Action::Sought`] tells how it went, once
    /// they have all answered, unless it is refused here: the consumer is closed, another seek is under way, or the
    /// topic of the message isn't the consumer's.
    pub fn seek(&mut self, topic: Option<&str>, to: SeekTo, now: Instant) -> Result<(), SeekError> {
        let message = matches!(to, SeekTo::Message(id) if id != EntryId::EARLIEST && id != EntryId::LATEST);
        let targets = if topic.is_some() || message {
            vec![self.owner(topic).map_err(SeekError::NotOwned)?]
        } else {
            self.open()
        };
        self.seek_each(targets.into_iter().map(|segment| (segment, to)).collect(), now)
    }

    /// Moves the subscription of each of these segments, as one seek: [`ClassicConsumer::seek`].
    pub fn seek_each(&mut self, targets: Vec<(u64, SeekTo)>, now: Instant) -> Result<(), SeekError> {
        if self.is_closed() {
            return Err(SeekError::Closed);
        }
        if self.seek.is_some() {
            return Err(SeekError::InProgress);
        }
        if targets.is_empty() {
            // The pattern has no topic: there is nothing to move.
            self.actions.push_back(Action::Sought(Ok(())));
            return Ok(());
        }
        let mut started = 0;
        for (segment, to) in targets {
            // Only the topic that it names can refuse it, being closed.
            self.on(segment, |consumer| started += usize::from(consumer.seek(to, now).is_ok()));
        }
        if started == 0 {
            return Err(SeekError::Closed);
        }
        self.seek = Some(Pending::new(started));
        Ok(())
    }

    /// Removes the subscription, on every partition, which closes the consumer once done:
    /// [`SegmentConsumer::unsubscribe`]. [`Action::Unsubscribed`] tells how it went, once they have all answered,
    /// unless it is refused here: the consumer is closed, or closing, as an unsubscribe is under way, as in Java; or
    /// one of its partitions' consumers isn't subscribed.
    pub fn unsubscribe(&mut self) -> Result<(), UnsubscribeError> {
        if self.is_closed() || self.unsubscribe.is_some() {
            return Err(UnsubscribeError::Closed);
        }
        let targets = self.open();
        if targets.iter().any(|segment| self.partitions[segment].consumer.subscription().is_none()) {
            return Err(UnsubscribeError::NotSubscribed);
        }
        if targets.is_empty() {
            // The pattern has no topic: there is nothing to remove.
            self.finish_unsubscribe(Ok(()));
            return Ok(());
        }
        self.unsubscribe = Some(Pending::new(targets.len()));
        for segment in targets {
            // Subscribed, it takes it.
            self.on(segment, |consumer| drop(consumer.unsubscribe()));
        }
        Ok(())
    }

    /// The unsubscribe is over, which is told before the consumer is closed: it is once its subscriptions are removed.
    fn finish_unsubscribe(&mut self, result: Result<(), RegisterError>) {
        self.unsubscribe = None;
        let removed = result.is_ok();
        self.actions.push_back(Action::Unsubscribed(result.map_err(UnsubscribeError::Failed)));
        if removed {
            self.close();
        }
    }

    /// Asks the broker for the id of the last message of each partition. Returns the number of the call, which
    /// [`Action::LastMessageIds`] carries with the ids, or with why it failed, unless it is refused here: the consumer
    /// is closed, or a partition's consumer is.
    pub fn last_message_ids(&mut self, now: Instant) -> Result<u64, LastMessageIdsError> {
        let partitions = || self.partitions.iter().filter(|(_, partition)| !partition.dropped);
        if self.is_closed() || partitions().any(|(_, partition)| partition.consumer.is_closed()) {
            return Err(LastMessageIdsError::Closed);
        }
        let missing: BTreeSet<u64> = partitions().map(|(segment, _)| *segment).collect();
        let call = self.next_call;
        self.next_call += 1;
        if missing.is_empty() {
            // The pattern has no topic.
            self.actions.push_back(Action::LastMessageIds { call, ids: Ok(Vec::new()) });
            return Ok(call);
        }
        let deadline = now + self.options.operation_timeout;
        let ids = LastIds { deadline, unasked: missing.clone(), missing: missing.clone(), ids: BTreeMap::new() };
        self.last_ids.insert(call, ids);
        for segment in missing {
            self.ask_last_id(segment);
        }
        Ok(call)
    }

    /// Whether a reader has a message to read: one is in, or the broker has one after its place on a partition, by the
    /// last message id it gave. Without one, ask for those again ([`ClassicConsumer::last_message_ids`]): more may have
    /// come since.
    pub fn has_message(&self) -> bool {
        let behind = |partition: &Partition| partition.last_id.is_some_and(|last| partition.consumer.is_behind(&last));
        !self.ready.is_empty() || self.partitions.values().any(behind)
    }

    /// The last message of each partition where a reader starts with it
    /// ([`SegmentConsumer::starts_with_the_last_message`]), by the last message id that the broker gave: it seeks there
    /// to read it ([`ClassicConsumer::seek_each`]).
    pub fn last_messages_to_read(&self) -> Vec<(u64, SeekTo)> {
        let starting = self.partitions.iter().filter(|(_, p)| p.consumer.starts_with_the_last_message());
        let last = |partition: &Partition| partition.last_id.filter(|last| last.entry_id >= 0);
        starting.filter_map(|(segment, partition)| Some((*segment, SeekTo::Message(last(partition)?)))).collect()
    }

    /// Asks the broker for the segment's last message id, for each call that has still to, if its consumer is
    /// subscribed.
    fn ask_last_id(&mut self, segment: u64) {
        let consumer = self.partitions.get(&segment).map(|partition| &partition.consumer);
        let Some(generation) = consumer.and_then(SegmentConsumer::subscription) else { return };
        for (&call, ids) in &mut self.last_ids {
            if ids.unasked.remove(&segment) {
                self.actions.push_back(Action::Ask { segment, generation, ask: Ask::LastMessageId { call } });
            }
        }
    }

    /// The broker gave the last message id of `topic`, the segment's, for `call`, or didn't. The call can be over
    /// already.
    fn on_last_id(&mut self, segment: u64, topic: Arc<str>, call: u64, id: Result<EntryId, RegisterError>) {
        let mut id = match id {
            Ok(id) => id,
            Err(error) => return self.fail_last_ids(LastMessageIdsError::Failed(error), |other, _| other == call),
        };
        // Where no message is left, a 5.0 broker gives a compacted topic's position a batch index, which Java's client
        // leaves out, as it does any index of 0 or less.
        if id.entry_id < 0 {
            id.batch_index = -1;
        }
        if let Some(partition) = self.partitions.get_mut(&segment) {
            partition.last_id = Some(id);
        }
        let Some(LastIds { missing, ids, .. }) = self.last_ids.get_mut(&call) else { return };
        missing.remove(&segment);
        ids.insert(segment, (topic, id));
        if missing.is_empty() {
            let ids = std::mem::take(ids).into_values().collect();
            self.last_ids.remove(&call);
            self.actions.push_back(Action::LastMessageIds { call, ids: Ok(ids) });
        }
    }

    /// Fails the calls for the last message ids that `fails` picks.
    fn fail_last_ids(&mut self, error: LastMessageIdsError, fails: impl Fn(u64, &LastIds) -> bool) {
        for (call, _) in self.last_ids.extract_if(.., |call, ids| fails(*call, ids)) {
            self.actions.push_back(Action::LastMessageIds { call, ids: Err(error.clone()) });
        }
    }

    /// Passes on what the segment's consumer asks, and takes in what it tells. Every change to the consumer must end
    /// here, as `ready` and `due` follow from it.
    fn sync(&mut self, segment: u64) {
        if self.changed.last() != Some(&segment) {
            self.changed.push(segment);
        }
        while let Some(partition) = self.partitions.get_mut(&segment)
            && let Some(action) = partition.consumer.poll_action()
        {
            let action = match action {
                consumer::Action::Connect { generation } => {
                    Action::Connect { segment, generation, topic: partition.consumer.topic().to_string() }
                }
                consumer::Action::Send(command) => Action::Send { segment, command },
                consumer::Action::CloseConsumer { generation } => Action::CloseConsumer { segment, generation },
                consumer::Action::Seek { generation, command } => {
                    Action::Ask { segment, generation, ask: Ask::Seek(command) }
                }
                consumer::Action::Locate { generation } => Action::Ask { segment, generation, ask: Ask::Position },
                consumer::Action::Unsubscribe { generation } => {
                    Action::Ask { segment, generation, ask: Ask::Unsubscribe }
                }
                consumer::Action::Subscribed(result) => {
                    self.on_partition_subscribed(segment, result);
                    continue;
                }
                consumer::Action::Sought(result) => {
                    partition.seeks += u64::from(result.is_ok());
                    if let Some(done) = self.seek.as_mut().and_then(|seek| seek.answer(result)) {
                        self.seek = None;
                        self.actions.push_back(Action::Sought(done));
                    }
                    continue;
                }
                consumer::Action::Closed => {
                    self.on_partition_closed(segment);
                    continue;
                }
            };
            self.actions.push_back(action);
        }
        let Some(partition) = self.partitions.get(&segment) else { return };
        if partition.consumer.available() > 0 {
            self.ready.insert(segment);
        } else {
            self.ready.remove(&segment);
        }
        if partition.dropped && partition.consumer.is_finished() {
            if let Some(due) = partition.due {
                self.due.remove(&(due, segment));
            }
            self.partitions.remove(&segment);
        }
    }

    /// Brings `due` up to date with the consumers that changed.
    fn update_due(&mut self) {
        self.changed.sort_unstable();
        self.changed.dedup();
        for segment in self.changed.drain(..) {
            let Some(partition) = self.partitions.get_mut(&segment) else { continue };
            let due = partition.consumer.poll_timeout();
            if due != partition.due {
                if let Some(was) = std::mem::replace(&mut partition.due, due) {
                    self.due.remove(&(was, segment));
                }
                self.due.extend(due.map(|due| (due, segment)));
            }
        }
    }

    /// A partition's first subscribe is over. So is the consumer's once they all are, which closes the others if one
    /// failed. A partition added later that failed gets no consumer.
    fn on_partition_subscribed(&mut self, segment: u64, result: Result<(), RegisterError>) {
        let partition = self.partitions.get_mut(&segment).expect("the partition that subscribed");
        partition.subscribed = result.is_ok();
        let group = partition.group;
        let result = match result {
            // The topic is gone since the broker listed it: the pattern matches one less.
            Err(RegisterError::Server { error: ServerError::TopicNotFound, .. }) if self.pattern.is_some() => {
                self.forget(segment);
                Ok(())
            }
            result => result.map_err(|error| naming(error, partition.consumer.topic())),
        };
        match (&mut self.subscribing, result) {
            (Some(subscribing), result) => {
                if let Some(done) = subscribing.answer(result) {
                    self.finish_subscribe(done);
                }
            }
            (None, Err(error)) => self.actions.push_back(Action::Refused(error)),
            (None, Ok(())) => {}
        }
        self.release(group);
    }

    /// The first subscribe is over. If it failed, the consumer closes, which is when that is told.
    fn finish_subscribe(&mut self, result: Result<(), RegisterError>) {
        self.subscribing = None;
        match result {
            Ok(()) => {
                self.actions.push_back(Action::Subscribed(Ok(())));
                self.open_watch();
            }
            Err(error) => {
                self.failure = Some(error);
                self.close();
            }
        }
    }

    /// A partition's consumer is closed. A pattern can find the topic of one that gave up again.
    fn on_partition_closed(&mut self, segment: u64) {
        let partition = self.partitions.get_mut(&segment).expect("the partition that closed");
        partition.closed = true;
        let (group, subscribed) = (partition.group, partition.subscribed);
        if self.pattern.is_some() && partition.consumer.failure().is_some() {
            self.forget(segment);
        }
        if !subscribed {
            // The others of its group wait for it no longer.
            self.release(group);
        }
        self.fail_last_ids(LastMessageIdsError::Closed, |_, ids| ids.missing.contains(&segment));
        self.finish_close();
    }

    /// Tells that the consumer is closed, once its partitions' consumers all are, and how a subscribe that failed went:
    /// nothing of it is left at the brokers. A consumer on a pattern may only wait for a topic.
    fn finish_close(&mut self) {
        let waits = self.pattern.is_some() && !self.closing;
        if self.finished || waits || self.partitions.values().any(|partition| !partition.closed) {
            return;
        }
        self.finished = true;
        let failure = self.failure.take().map(|error| Action::Subscribed(Err(error)));
        self.actions.extend(failure.into_iter().chain([Action::Closed]));
    }

    /// Whether it subscribes on partitions added since: once subscribed, unless it is closed or unsubscribes, as Java's
    /// does only while it is ready.
    fn takes_partitions(&self) -> bool {
        self.subscribing.is_none() && self.unsubscribe.is_none() && !self.is_closed()
    }

    /// The hash of the topics that it has.
    fn hash(&self) -> String {
        topics_hash(self.segments.keys().map(String::as_str))
    }

    /// What asks for the topics that match the pattern, with the hash of those that it has.
    fn to_list(&self) -> ListTopics {
        let pattern = self.pattern.as_ref().expect("a consumer on a pattern");
        ListTopics { hash: Some(self.hash()), ..pattern.listing.clone() }
    }

    /// Asks for a list of the topics that match the pattern, from any broker.
    fn list(&mut self) {
        self.listing = true;
        self.actions.push_back(Action::ListTopics(self.to_list()));
    }

    /// Asks for the topics that match the pattern: through the watch, if it can.
    fn check(&mut self) {
        let Some(Watch { state: WatchState::Open { rechecks: true, checking }, .. }) = &mut self.watch else {
            return self.list();
        };
        *checking = true;
        self.actions.push_back(Action::WatchTopics(self.to_list()));
    }

    /// Whether topics that it asked for are still to come.
    fn is_checking(&self) -> bool {
        self.listing || self.watch.as_ref().is_some_and(Watch::is_checking)
    }

    /// Opens the watch, if a broker may have one.
    fn open_watch(&mut self) {
        let Some(watch) = &mut self.watch else { return };
        watch.state = WatchState::Opening;
        self.actions.push_back(Action::WatchTopics(self.to_list()));
    }

    /// Opens the watch again once it is time, and compares the hash that an update came with to that of the topics it
    /// has: if they differ, the consumer or the broker missed a change, or a topic refused the consumer, and it checks.
    fn handle_watch_timeout(&mut self, now: Instant) {
        let busy = self.is_checking() || !self.takes_partitions();
        let Some(watch) = self.watch.as_mut().filter(|watch| watch.poll_timeout().is_some_and(|at| at <= now)) else {
            return;
        };
        match watch.told.take() {
            None => self.open_watch(),
            Some((hash, _)) if busy => watch.told = Some((hash, now + SETTLE)),
            Some((hash, _)) if hash != self.hash() => self.check(),
            Some(_) => {}
        }
    }

    /// Grants the partitions of `group` their first permits, once none of them still subscribes: once they all
    /// subscribed, or gave up. Again, it does nothing, nor as they close.
    fn release(&mut self, group: u64) {
        let group = || {
            // The segments of a group follow each other.
            let partitions = self.partitions.range(group..).take_while(move |(_, partition)| partition.group == group);
            partitions.filter(|(_, partition)| !partition.dropped)
        };
        // During the first subscribe, one of its partitions still subscribes: no need to go over them.
        if self.closing
            || self.subscribing.is_some()
            || group().any(|(_, partition)| !partition.subscribed && !partition.closed)
        {
            return;
        }
        for segment in group().map(|(segment, _)| *segment).collect::<Vec<_>>() {
            self.on(segment, SegmentConsumer::release);
        }
    }
}

/// The error of a subscribe on `topic`, which it names: the consumer may have others.
fn naming(error: RegisterError, topic: &str) -> RegisterError {
    match error {
        RegisterError::Server { error, message } => {
            RegisterError::Server { error, message: format!("{topic}: {message}") }
        }
        RegisterError::Unavailable(reason) => RegisterError::Unavailable(format!("{topic}: {reason}")),
        // The broker refuses any connection of the client's, whatever the topic.
        refused @ RegisterError::Connection(_) => refused,
    }
}

impl Machine for ClassicConsumer {
    /// A classic consumer takes none: it looks its partition counts up itself.
    type Update = Infallible;

    /// Closed by the application, or as its subscribe failed, or as each of its partitions' consumers closed, but for a
    /// consumer on a pattern, which can find others.
    fn is_closed(&self) -> bool {
        self.closing
            || self.pattern.is_none() && self.partitions.values().all(|partition| partition.consumer.is_closed())
    }

    /// Closes every partition's consumer. A consumer closed as it subscribes doesn't tell how the subscribe went.
    fn close(&mut self) {
        self.closing = true;
        self.subscribing = None;
        self.watch = None;
        self.on_each(SegmentConsumer::close);
        self.finish_close();
    }

    fn on_update(&mut self, update: Infallible, _now: Instant) {
        match update {}
    }

    fn subscribe_command(&self, segment: u64, consumer_id: u64) -> Option<BaseCommand> {
        Some(self.partitions.get(&segment)?.consumer.subscribe_command(consumer_id))
    }

    fn on_subscribed(&mut self, segment: u64, generation: u64, consumer_id: u64) {
        self.on(segment, |consumer| consumer.on_subscribed(generation, consumer_id));
        self.ask_last_id(segment);
    }

    fn on_subscribe_failed(&mut self, segment: u64, generation: u64, error: RegisterError, now: Instant) {
        self.on(segment, |consumer| consumer.on_subscribe_failed(generation, error, now));
    }

    fn on_message(&mut self, segment: u64, generation: u64, message: &CommandMessage, section: &PayloadSection) {
        self.on(segment, |consumer| consumer.on_message(generation, message, section));
    }

    fn on_reached_end_of_topic(&mut self, segment: u64, generation: u64) {
        self.on(segment, |consumer| consumer.on_reached_end_of_topic(generation));
    }

    fn on_disconnected(&mut self, segment: u64, generation: u64, now: Instant) {
        self.on(segment, |consumer| consumer.on_disconnected(generation, now));
    }

    fn on_closed(&mut self, segment: u64, generation: u64, _now: Instant) {
        self.on(segment, |consumer| consumer.on_closed(generation));
    }

    /// Passes the news on, if it is for the current subscription of the partition's consumer.
    fn on_active_consumer_change(&mut self, segment: u64, generation: u64, active: bool) {
        let Some(Partition { consumer, index, .. }) = self.partitions.get(&segment) else { return };
        if let Some(active) = consumer.on_active_consumer_change(generation, active) {
            let topic = consumer.topic().to_string();
            self.actions.push_back(Action::ActiveConsumerChange { topic, partition: *index, active });
        }
    }

    /// A seek's answer goes to the partition's consumer, which tells how the seek went there, and a reader's place to
    /// its consumer. An unsubscribe's counts toward the application's, even if the partition is gone, and, if the
    /// broker removed the subscription, goes to the partition's consumer, which closes. A last message id goes to the
    /// call that asked for it.
    fn on_answer(&mut self, segment: u64, generation: u64, answer: Answer, now: Instant) {
        let consumer = self.partitions.get_mut(&segment).map(|partition| &mut partition.consumer);
        match (answer, consumer) {
            (Answer::Unsubscribed(result), consumer) => {
                if let Some(consumer) = consumer.filter(|_| result.is_ok()) {
                    consumer.on_unsubscribed(generation);
                }
                if let Some(done) = self.unsubscribe.as_mut().and_then(|unsubscribe| unsubscribe.answer(result)) {
                    self.finish_unsubscribe(done);
                }
            }
            (Answer::Sought(result), Some(consumer)) => consumer.on_sought(generation, result),
            (Answer::Position(position), Some(consumer)) => consumer.on_located(generation, position),
            (Answer::LastMessageId { call, id }, Some(consumer)) => {
                let topic = consumer.topic().into();
                // A request that runs out of time does as its call does, which is then what failed.
                self.fail_last_ids(LastMessageIdsError::Timeout, |_, ids| ids.deadline <= now);
                self.on_last_id(segment, topic, call, id);
            }
            (Answer::Sought(_) | Answer::Position(_) | Answer::LastMessageId { .. }, None) => {}
        }
        self.sync(segment);
    }

    /// A message of the next partition in turn that has one.
    fn next_message(&mut self) -> Option<ReceivedMessage> {
        let after = self.ready.range((self.turn.map_or(Unbounded, Excluded), Unbounded));
        let segment = *after.chain(&self.ready).next()?;
        let partition = self.partitions.get_mut(&segment)?;
        let message = ReceivedMessage { attachment: partition.seeks, ..partition.consumer.next_message()? };
        self.turn = Some(segment);
        self.sync(segment);
        Some(message)
    }

    /// A reader acknowledges the message, and all those before it. Not one that a seek overtook: the broker would skip
    /// those that the seek went back to.
    fn deliver(&mut self, message: &ReceivedMessage, now: impl FnOnce() -> Instant) -> Option<EntryId> {
        if self.options.reader_start.is_some() && !self.is_outdated(message) {
            let acknowledge =
                |consumer: &mut SegmentConsumer| consumer.acknowledge_cumulative(&message.id.entry, now());
            self.on(message.id.segment_id as u64, acknowledge);
        }
        None
    }

    /// Whether a seek moved the message's partition since it was taken, or the partition is gone.
    fn is_outdated(&self, message: &ReceivedMessage) -> bool {
        let partition = self.partitions.get(&(message.id.segment_id as u64));
        partition.is_none_or(|partition| partition.seeks != message.attachment)
    }

    fn poll_timeout(&mut self) -> Option<Instant> {
        self.update_due();
        let lookup = self.next_lookup.filter(|_| !self.is_closed());
        let calls = self.last_ids.values().map(|ids| ids.deadline);
        let partitions = self.due.first().map(|(due, _)| *due);
        let watch = self.watch.as_ref().and_then(Watch::poll_timeout);
        partitions.into_iter().chain(lookup).chain(calls).chain(watch).min()
    }

    /// Lets time pass for the partitions' consumers that have something to do by now, and for the calls for the last
    /// message ids. Every interval, the partition counts are looked up, or the topics that match the pattern asked for,
    /// once subscribed, unless some of the last lookups are still to end, or an unsubscribe is under way.
    fn handle_timeout(&mut self, now: Instant) {
        self.update_due();
        // In the order of their segments, whichever was due first.
        let due: BTreeSet<u64> = self.due.range(..=(now, u64::MAX)).map(|(_, segment)| *segment).collect();
        for segment in due {
            self.on(segment, |consumer| consumer.handle_timeout(now));
        }
        self.fail_last_ids(LastMessageIdsError::Timeout, |_, ids| ids.deadline <= now);
        if self.next_lookup.is_some_and(|at| at <= now) {
            self.next_lookup = self.partitioning.update_interval.map(|interval| now + interval);
            if self.takes_partitions() && self.lookups.is_empty() && self.looking_up == 0 && !self.is_checking() {
                self.lookups.extend(self.partitioned.keys().cloned());
                if self.pattern.is_some() {
                    self.check();
                }
            }
        }
        self.handle_watch_timeout(now);
    }

    fn poll_action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }

    fn poll_partition_lookup(&mut self) -> Option<String> {
        let topic = self.lookups.pop_front()?;
        self.looking_up += 1;
        Some(topic)
    }

    /// Subscribes on the partitions added to `topic` since its last count, as a group of their own. A failed lookup
    /// waits for the next one. A count that shrank changes nothing, unless it is 0: then their consumers close.
    fn on_partition_count(&mut self, topic: &str, partitions: Option<u32>, now: Instant) {
        self.looking_up -= 1;
        let Some(count) = partitions.filter(|_| self.takes_partitions()) else { return };
        if count == 0 {
            self.drop_partitions(topic);
        } else if count > self.partitioned[topic] {
            self.add_partitions(topic, count, self.next_segment, now);
        }
    }

    /// Closes the consumers of the topics that no longer match the pattern, or are gone, and subscribes on those that
    /// match since. If the watch told of the topics since it asked for the list, this may be older, and counts for
    /// nothing. Without a list, it waits for the next.
    fn on_topics(&mut self, topics: Option<TopicList>, now: Instant) {
        let asked = std::mem::take(&mut self.listing);
        let Some(list) = topics.filter(|list| asked && list.changed && self.takes_partitions()) else { return };
        let topics = self.pattern.as_ref().expect("the pattern that asked").pick(list);
        let held = self.partitions.iter().filter(|(_, partition)| !partition.dropped);
        let gone = held.filter(|(_, partition)| !topics.contains(partition.consumer.topic()));
        self.drop_segments(gone.map(|(segment, _)| *segment).collect());
        self.add_topics(topics, None, now);
    }

    fn on_watch(&mut self, event: WatchEvent, now: Instant) {
        let takes = self.takes_partitions();
        // Closed, the consumer has none.
        let Some(watch) = &mut self.watch else { return };
        match event {
            WatchEvent::Listed { topics, hash, rechecks } => {
                watch.state = WatchState::Open { rechecks, checking: false };
                watch.opened = true;
                watch.backoff.reset();
                watch.told = None;
                self.listing = false;
                if !takes {
                    // To compare once the unsubscribe is over, if it fails.
                    watch.told = Some((hash, now + SETTLE));
                    return;
                }
                self.add_topics(topics.into_iter().collect(), None, now);
                if hash != self.hash() {
                    // Some of its topics may be gone. But a 4.0 broker that can't read the topics for a check answers
                    // without them.
                    self.list();
                }
            }
            WatchEvent::Changed { added, removed, hash } => {
                // A list that is still to come counts for nothing: it may be older.
                let missed = std::mem::take(&mut self.listing) || !takes;
                if missed || matches!(watch.state, WatchState::Open { rechecks: true, .. }) {
                    let at = watch.told.take().map_or(now + SETTLE, |(_, at)| at);
                    watch.told = Some((hash, at));
                }
                if takes {
                    let gone = removed.iter().filter_map(|topic| self.segments.get(topic)).copied().collect();
                    self.drop_segments(gone);
                    self.add_topics(added.into_iter().collect(), None, now);
                }
            }
            WatchEvent::Refused(error) => match &mut watch.state {
                WatchState::Open { checking, .. } => {
                    *checking = false;
                    self.list();
                }
                _ if !watch.opened
                    && matches!(error, ServerError::NotAllowedError | ServerError::AuthorizationError) =>
                {
                    self.watch = None;
                }
                _ => watch.retry(now),
            },
            WatchEvent::Lost => {
                let checking = watch.is_checking();
                watch.retry(now);
                if checking {
                    self.list();
                }
            }
        }
    }
}
