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
//! The classic consumer, sans IO (docs/9-classic-api.md §6.2).
//!
//! A [`ClassicConsumer`] is a consumer on one regular topic, as Java v4's are: `ConsumerImpl` on a topic that isn't
//! partitioned, and, on one that is, a `MultiTopicsConsumerImpl` over a `ConsumerImpl` per partition. It runs a
//! [`SegmentConsumer`] on the topic, or on each partition, that subscribes again as Java v4's does
//! ([`ConsumerOptions::classic_reconnects`]), and its driver runs it as it runs the V5 consumers, through [`Machine`].
//! The actions and events of a partition's consumer carry the partition's index as their segment, and those of the
//! consumer on a topic that isn't partitioned carry 0; so do the ids of their messages, whose positions carry the
//! partition's index, or -1, as the broker gives them.
//!
//! What it adds to the segment consumers is what Java v4's consumer tells the application, and, on a partitioned
//! topic, what Java's consumer of the partitions does:
//!
//! - **The subscribe** completes once the broker takes the consumer, on every partition, and fails if the broker
//!   refuses it for good, or if it keeps failing with errors worth retrying past the operation timeout
//!   ([`Action::Subscribed`]): the first partition that fails fails it, and the others close. After that, each consumer
//!   subscribes again whenever its connection goes, through the broker's refusals: only a deleted topic closes it, and
//!   the consumer is closed once they all are.
//! - **Permits.** A partition's consumer asks for messages once none of the partitions that subscribe with it still
//!   does, as Java's wait for the consumer they belong to: those of the first subscribe, then those added since. Each
//!   holds `min(receiver queue, 50000 / partitions)` messages, as Java's do by default.
//! - **Receives** take the partitions' messages in turn, one at a time.
//! - **Acks and negative acks** go to the partition that the message's id names; one that names none of the consumer's
//!   partitions is refused ([`NotOwned`]). On a topic that isn't partitioned, every id goes to the topic's consumer.
//!   Asking for everything again asks every partition. The ack timeout is each partition's.
//! - **A seek** to a publish time, or to the earliest or the latest position, moves every partition's subscription,
//!   and one to a message moves its partition's. It completes once the broker has moved them all ([`Action::Sought`]).
//!   **An unsubscribe** removes the subscription on every partition, which closes the consumer
//!   ([`Action::Unsubscribed`]). If the broker refuses some, it removes the others all the same, and their consumers
//!   close: as in Java.
//! - **Failover's active consumer:** each time the broker says whether a partition's consumer, or the topic's, is the
//!   active one, the news goes to the application ([`Action::ActiveConsumerChange`]), as Java's v4 consumer passes it
//!   to its `ConsumerEventListener` with the partition's index.
//! - **Partitions added later** ([`Partitioning::update_interval`]): every interval, it asks its driver for the
//!   partition count ([`Machine::poll_partition_lookup`]), and subscribes on the partitions added since. One whose
//!   subscribe fails for good gets no consumer, as in Java. A count that shrank changes nothing.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::time::{Duration, Instant};

use crate::consumer::{self, ConsumerOptions, SeekError, SeekTo, SegmentConsumer, UnsubscribeError};
use crate::consumer_machine::{Action, Answer, Ask, Machine};
use crate::entry::ReceivedMessage;
use crate::frame::PayloadSection;
use crate::message_id::EntryId;
use crate::producer::RegisterError;
use crate::proto::{BaseCommand, CommandMessage};

/// How many messages the consumers of a partitioned topic's partitions hold in all, at most, as Java's
/// `maxTotalReceiverQueueSizeAcrossPartitions` has it by default: each holds the receiver queue, or its share of this
/// if less.
const QUEUE_ACROSS_PARTITIONS: u32 = 50_000;

/// A partitioned topic, as a [`ClassicConsumer`] consumes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Partitioning {
    /// The topic's partition count: at least 1.
    pub partitions: u32,
    /// How often to look the partition count up, to subscribe on partitions added since (Java's
    /// `autoUpdatePartitionsInterval`); `None` not to.
    pub update_interval: Option<Duration>,
}

/// Why an ack or a negative ack is refused: the message's id names none of the partitions of the consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the message id names none of the consumer's partitions")]
pub struct NotOwned;

/// The consumer of a partition, or of a topic that isn't partitioned.
#[derive(Debug)]
struct Partition {
    consumer: SegmentConsumer,
    /// It subscribed once.
    subscribed: bool,
    /// [`consumer::Action::Closed`] came from it.
    closed: bool,
    /// Its first permits wait for the partitions that subscribe with it ([`SegmentConsumer::hold`]).
    held: bool,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lookup {
    Idle,
    /// For the driver to start ([`Machine::poll_partition_lookup`]).
    Due,
    Running,
}

/// The lookups of a partitioned topic's partition count.
#[derive(Debug)]
struct Partitioned {
    update_interval: Option<Duration>,
    next_lookup: Option<Instant>,
    lookup: Lookup,
}

/// See the module documentation.
#[derive(Debug)]
pub struct ClassicConsumer {
    topic: String,
    /// What the consumers of partitions added later start with.
    options: ConsumerOptions,
    /// The consumer of each partition, by index, or the one of a topic that isn't partitioned.
    partitions: Vec<Partition>,
    partitioned: Option<Partitioned>,
    /// The first subscribe is under way: [`Action::Subscribed`] is to come.
    subscribing: bool,
    /// Closed by the application, or as its subscribe failed.
    closing: bool,
    /// [`Action::Closed`] went out.
    closed: bool,
    /// The partition that the next receive takes a message from first.
    next: usize,
    seek: Option<Pending<SeekError>>,
    unsubscribe: Option<Pending<RegisterError>>,
    actions: VecDeque<Action>,
}

impl ClassicConsumer {
    /// A consumer on `topic`, which isn't partitioned, subscribing now. Poll [`Machine::poll_action`] for
    /// [`Action::Subscribed`].
    pub fn new(options: ConsumerOptions, topic: String, now: Instant) -> Self {
        let mut classic = Self::with(options, topic, None);
        let consumer = SegmentConsumer::new(classic.options.clone(), 0, classic.topic.clone(), now);
        classic.push(consumer, false);
        classic
    }

    /// A consumer on `topic`, which is partitioned, subscribing on every partition now. Poll
    /// [`Machine::poll_action`] for [`Action::Subscribed`].
    pub fn partitioned(options: ConsumerOptions, topic: String, partitioning: Partitioning, now: Instant) -> Self {
        let Partitioning { partitions, update_interval } = partitioning;
        // As in Java, the first lookup is an interval after the subscribe starts.
        let next_lookup = update_interval.map(|interval| now + interval);
        let partitioned = Partitioned { update_interval, next_lookup, lookup: Lookup::Idle };
        let mut classic = Self::with(options, topic, Some(partitioned));
        for _ in 0..partitions {
            classic.add_partition(partitions, now);
        }
        classic
    }

    fn with(mut options: ConsumerOptions, topic: String, partitioned: Option<Partitioned>) -> Self {
        options.classic_reconnects = true;
        Self {
            topic,
            options,
            partitions: Vec::new(),
            partitioned,
            subscribing: true,
            closing: false,
            closed: false,
            next: 0,
            seek: None,
            unsubscribe: None,
            actions: VecDeque::new(),
        }
    }

    /// Starts the consumer of the next partition, with its share of the receiver queue among `count` partitions,
    /// holding its first permits.
    fn add_partition(&mut self, count: u32, now: Instant) {
        let index = self.partitions.len();
        let mut options = self.options.clone();
        options.receiver_queue_size = options.receiver_queue_size.min(QUEUE_ACROSS_PARTITIONS / count).max(1);
        let topic = format!("{}-partition-{index}", self.topic);
        let mut consumer = SegmentConsumer::new(options, index as i64, topic, now);
        consumer.hold();
        self.push(consumer, true);
    }

    fn push(&mut self, consumer: SegmentConsumer, held: bool) {
        self.partitions.push(Partition { consumer, subscribed: false, closed: false, held });
        self.sync(self.partitions.len() - 1);
    }

    /// The topic.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The partition whose consumer delivered the message `id` names: the one it names on a partitioned topic, and
    /// the topic's whatever it names on one that isn't.
    fn owner(&self, id: &EntryId) -> Result<usize, NotOwned> {
        if self.partitioned.is_none() {
            return Ok(0);
        }
        usize::try_from(id.partition).ok().filter(|index| *index < self.partitions.len()).ok_or(NotOwned)
    }

    /// Acknowledges a message it delivered: [`SegmentConsumer::acknowledge`].
    pub fn acknowledge(&mut self, id: &EntryId, now: Instant) -> Result<(), NotOwned> {
        let index = self.owner(id)?;
        self.partitions[index].consumer.acknowledge(id, now);
        self.sync(index);
        Ok(())
    }

    /// Acknowledges messages it delivered, as [`ClassicConsumer::acknowledge`] does each, or none if one of them names
    /// none of its partitions.
    pub fn acknowledge_list(&mut self, ids: &[EntryId], now: Instant) -> Result<(), NotOwned> {
        let owners = ids.iter().map(|id| self.owner(id)).collect::<Result<Vec<_>, _>>()?;
        for (id, index) in ids.iter().zip(owners) {
            self.partitions[index].consumer.acknowledge(id, now);
            self.sync(index);
        }
        Ok(())
    }

    /// Acknowledges every message of its partition up to and including `position`:
    /// [`SegmentConsumer::acknowledge_cumulative`].
    pub fn acknowledge_cumulative(&mut self, position: &EntryId, now: Instant) -> Result<(), NotOwned> {
        let index = self.owner(position)?;
        self.partitions[index].consumer.acknowledge_cumulative(position, now);
        self.sync(index);
        Ok(())
    }

    /// Asks for a message again after the negative ack delay: [`SegmentConsumer::negative_acknowledge`].
    pub fn negative_acknowledge(&mut self, id: &EntryId, now: Instant) -> Result<(), NotOwned> {
        let index = self.owner(id)?;
        self.partitions[index].consumer.negative_acknowledge(id, now);
        self.sync(index);
        Ok(())
    }

    /// Asks the broker to deliver again every message not acknowledged, on every partition:
    /// [`SegmentConsumer::redeliver_unacknowledged`].
    pub fn redeliver_unacknowledged(&mut self) {
        for index in 0..self.partitions.len() {
            self.partitions[index].consumer.redeliver_unacknowledged();
            self.sync(index);
        }
    }

    /// Moves the subscription: [`SegmentConsumer::seek`], on every partition, or on the one of the message named.
    /// [`Action::Sought`] tells how it went, once they have all answered, unless it is refused here: the consumer is
    /// closed, another seek is under way, or the message is of none of its partitions.
    pub fn seek(&mut self, to: SeekTo, now: Instant) -> Result<(), SeekError> {
        if self.is_closed() {
            return Err(SeekError::Closed);
        }
        if self.seek.is_some() {
            return Err(SeekError::InProgress);
        }
        let targets: Vec<usize> = match to {
            SeekTo::Message(id) if self.partitioned.is_some() && id != EntryId::EARLIEST && id != EntryId::LATEST => {
                vec![self.owner(&id).map_err(|NotOwned| SeekError::NotOwned)?]
            }
            _ => (0..self.partitions.len()).filter(|index| !self.partitions[*index].consumer.is_closed()).collect(),
        };
        let (mut started, mut refused) = (0, None);
        for index in targets {
            match self.partitions[index].consumer.seek(to, now) {
                Ok(()) => started += 1,
                Err(error) => refused = Some(error),
            }
            self.sync(index);
        }
        if started == 0 {
            return Err(refused.unwrap_or(SeekError::Closed));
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
        let targets: Vec<usize> =
            (0..self.partitions.len()).filter(|index| !self.partitions[*index].consumer.is_closed()).collect();
        if targets.iter().any(|index| self.partitions[*index].consumer.subscription().is_none()) {
            return Err(UnsubscribeError::NotSubscribed);
        }
        for &index in &targets {
            // Subscribed, it takes it.
            let _ = self.partitions[index].consumer.unsubscribe();
            self.sync(index);
        }
        self.unsubscribe = Some(Pending::new(targets.len()));
        Ok(())
    }

    /// Passes on what a partition's consumer asks, and takes in what it tells.
    fn sync(&mut self, index: usize) {
        let segment = index as u64;
        while let Some(action) = self.partitions[index].consumer.poll_action() {
            let action = match action {
                consumer::Action::Connect { generation } => {
                    let topic = self.partitions[index].consumer.topic().to_string();
                    Action::Connect { segment, generation, topic }
                }
                consumer::Action::Send(command) => Action::Send { segment, command },
                consumer::Action::CloseConsumer { generation } => Action::CloseConsumer { segment, generation },
                consumer::Action::Seek { generation, command } => {
                    Action::Ask { segment, generation, ask: Ask::Seek(command) }
                }
                consumer::Action::Unsubscribe { generation } => {
                    Action::Ask { segment, generation, ask: Ask::Unsubscribe }
                }
                consumer::Action::Subscribed(result) => {
                    self.on_partition_subscribed(index, result);
                    continue;
                }
                consumer::Action::Sought(result) => {
                    if let Some(done) = self.seek.as_mut().and_then(|seek| seek.answer(result)) {
                        self.seek = None;
                        self.actions.push_back(Action::Sought(done));
                    }
                    continue;
                }
                consumer::Action::Closed => {
                    self.on_partition_closed(index);
                    continue;
                }
            };
            self.actions.push_back(action);
        }
    }

    /// A partition's first subscribe is over. The consumer's completes once every partition has subscribed, and fails
    /// with the first one that failed, which closes the others. A partition added later that failed gets no consumer.
    fn on_partition_subscribed(&mut self, index: usize, result: Result<(), RegisterError>) {
        match result {
            Ok(()) => {
                self.partitions[index].subscribed = true;
                if self.subscribing && self.partitions.iter().all(|partition| partition.subscribed) {
                    self.subscribing = false;
                    self.actions.push_back(Action::Subscribed(Ok(())));
                }
                self.release();
            }
            Err(error) if self.subscribing => {
                self.actions.push_back(Action::Subscribed(Err(error)));
                self.close();
            }
            // It closes, and that releases the others.
            Err(_) => {}
        }
    }

    /// A partition's consumer is closed. The consumer is once they all are.
    fn on_partition_closed(&mut self, index: usize) {
        self.partitions[index].closed = true;
        self.release();
        if !self.closed && self.partitions.iter().all(|partition| partition.closed) {
            self.closed = true;
            self.actions.push_back(Action::Closed);
        }
    }

    /// Whether it subscribes on partitions added since: once subscribed, unless it is closed or unsubscribes, as Java's
    /// does only while it is ready.
    fn takes_partitions(&self) -> bool {
        !self.subscribing && self.unsubscribe.is_none() && !self.is_closed()
    }

    /// Grants the partitions that hold their first permits those permits, once none of them still subscribes: once
    /// they all subscribed, or gave up.
    fn release(&mut self) {
        if self.partitions.iter().any(|partition| partition.held && !partition.subscribed && !partition.closed) {
            return;
        }
        for index in 0..self.partitions.len() {
            if std::mem::take(&mut self.partitions[index].held) {
                self.partitions[index].consumer.release();
                self.sync(index);
            }
        }
    }
}

impl Machine for ClassicConsumer {
    /// A classic consumer takes none: it looks its partition count up itself.
    type Update = Infallible;

    /// Closed by the application, or as its subscribe failed, or as each of its partitions' consumers closed.
    fn is_closed(&self) -> bool {
        self.closing || self.partitions.iter().all(|partition| partition.consumer.is_closed())
    }

    /// Closes every partition's consumer. A consumer closed as it subscribes doesn't tell how the subscribe went.
    fn close(&mut self) {
        self.closing = true;
        self.subscribing = false;
        for index in 0..self.partitions.len() {
            self.partitions[index].consumer.close();
            self.sync(index);
        }
    }

    fn on_update(&mut self, update: Infallible, _now: Instant) {
        match update {}
    }

    fn subscribe_command(&self, segment: u64, consumer_id: u64) -> Option<BaseCommand> {
        Some(self.partitions.get(segment as usize)?.consumer.subscribe_command(consumer_id))
    }

    fn on_subscribed(&mut self, segment: u64, generation: u64, consumer_id: u64) {
        let index = segment as usize;
        self.partitions[index].consumer.on_subscribed(generation, consumer_id);
        self.sync(index);
    }

    fn on_subscribe_failed(&mut self, segment: u64, generation: u64, error: RegisterError, now: Instant) {
        let index = segment as usize;
        self.partitions[index].consumer.on_subscribe_failed(generation, error, now);
        self.sync(index);
    }

    fn on_message(&mut self, segment: u64, generation: u64, message: &CommandMessage, section: &PayloadSection) {
        let index = segment as usize;
        self.partitions[index].consumer.on_message(generation, message, section);
        self.sync(index);
    }

    fn on_reached_end_of_topic(&mut self, segment: u64, generation: u64) {
        let index = segment as usize;
        self.partitions[index].consumer.on_reached_end_of_topic(generation);
        self.sync(index);
    }

    fn on_disconnected(&mut self, segment: u64, generation: u64, now: Instant) {
        let index = segment as usize;
        self.partitions[index].consumer.on_disconnected(generation, now);
        self.sync(index);
    }

    fn on_closed(&mut self, segment: u64, generation: u64, _now: Instant) {
        let index = segment as usize;
        self.partitions[index].consumer.on_closed(generation);
        self.sync(index);
    }

    /// Passes the news on, if it is for the current subscription of the partition's consumer.
    fn on_active_consumer_change(&mut self, segment: u64, generation: u64, active: bool) {
        if let Some(active) = self.partitions[segment as usize].consumer.on_active_consumer_change(generation, active) {
            self.actions.push_back(Action::ActiveConsumerChange { segment, active });
        }
    }

    /// A seek's answer goes to the partition's consumer, which tells how the seek went there. An unsubscribe's counts
    /// toward the application's, and, if the broker removed the subscription, goes to the partition's consumer, which
    /// closes.
    fn on_answer(&mut self, segment: u64, generation: u64, answer: Answer, _now: Instant) {
        let index = segment as usize;
        if let Answer::Sought(result) = answer {
            self.partitions[index].consumer.on_sought(generation, result);
            return self.sync(index);
        }
        // It asks for nothing else.
        let Answer::Unsubscribed(result) = answer else { return };
        if result.is_ok() {
            self.partitions[index].consumer.on_unsubscribed(generation);
        }
        // How it went is told before the consumer is closed.
        if let Some(done) = self.unsubscribe.as_mut().and_then(|unsubscribe| unsubscribe.answer(result)) {
            self.unsubscribe = None;
            self.actions.push_back(Action::Unsubscribed(done.map_err(UnsubscribeError::Failed)));
        }
        self.sync(index);
    }

    /// A message of the next partition in turn that has one.
    fn next_message(&mut self) -> Option<ReceivedMessage> {
        let count = self.partitions.len();
        for turn in 0..count {
            let index = (self.next + turn) % count;
            if let Some(message) = self.partitions[index].consumer.next_message() {
                self.next = index + 1;
                self.sync(index);
                return Some(message);
            }
        }
        None
    }

    fn poll_timeout(&self) -> Option<Instant> {
        let lookup = self.partitioned.as_ref().and_then(|partitioned| partitioned.next_lookup);
        let lookup = lookup.filter(|_| !self.is_closed());
        self.partitions.iter().filter_map(|partition| partition.consumer.poll_timeout()).chain(lookup).min()
    }

    /// Lets time pass for every partition's consumer. Every interval, the partition count is looked up, once
    /// subscribed, unless the last lookup is still running, or an unsubscribe is under way.
    fn handle_timeout(&mut self, now: Instant) {
        for index in 0..self.partitions.len() {
            self.partitions[index].consumer.handle_timeout(now);
            self.sync(index);
        }
        let open = self.takes_partitions();
        if let Some(partitioned) = &mut self.partitioned
            && partitioned.next_lookup.is_some_and(|at| at <= now)
        {
            partitioned.next_lookup = partitioned.update_interval.map(|interval| now + interval);
            if open && partitioned.lookup == Lookup::Idle {
                partitioned.lookup = Lookup::Due;
            }
        }
    }

    fn poll_action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }

    fn poll_partition_lookup(&mut self) -> Option<String> {
        let partitioned = self.partitioned.as_mut().filter(|partitioned| partitioned.lookup == Lookup::Due)?;
        partitioned.lookup = Lookup::Running;
        Some(self.topic.clone())
    }

    /// Subscribes on the partitions added since the last count, holding their first permits until none of them still
    /// subscribes. A failed lookup waits for the next one, and a count that shrank changes nothing.
    fn on_partition_count(&mut self, partitions: Option<u32>, now: Instant) {
        let Some(partitioned) = &mut self.partitioned else { return };
        partitioned.lookup = Lookup::Idle;
        let Some(count) = partitions.filter(|_| self.takes_partitions()) else { return };
        for _ in self.partitions.len()..count as usize {
            self.add_partition(count, now);
        }
    }
}
