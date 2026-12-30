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

//! The classic producer, sans IO (docs/9-classic-api.md §6.1).
//!
//! A [`ClassicProducer`] is a producer on one regular topic, as Java v4's are: `ProducerImpl` on a topic that isn't
//! partitioned, and `PartitionedProducerImpl`, over a `ProducerImpl` per partition, on one that is. It runs a
//! [`SegmentProducer`] on the topic, or on each partition, that writes Java v4's entries
//! ([`ProducerOptions::classic_entries`]), and its driver runs it as it runs the scalable
//! [`Producer`](crate::producer::Producer), through [`Machine`]. The actions and events of a partition's producer carry
//! the partition's index as their segment, and those of the producer on a topic that isn't partitioned carry 0. A send
//! completes with the position the broker stored its message at, an [`EntryId`] with the partition's index, or -1 on a
//! topic that isn't partitioned.
//!
//! It follows Java v4's producers:
//!
//! - **Create** waits for the registrations: on a partitioned topic, the first partition's, then the others', under
//!   the name the broker confirmed for the first. A registration the broker refuses for good fails it, and so does one
//!   that keeps failing with errors worth retrying past the operation timeout ([`Action::Created`]).
//! - **Routing**, on a partitioned topic ([`Routing`]): a message with a key goes to its key's partition
//!   ([`HashingScheme`]), unless the application routes messages itself; the others go to one partition, or to each in
//!   turn.
//! - **Once created, each producer registers again** whenever its connection goes, or the broker refuses one of its
//!   messages, after its backoff, whether it has messages to send or not, and keeps trying through the broker's
//!   refusals; its messages wait, within their send timeout. A refusal for a backlog quota fails them first
//!   ([`ProducerOptions::classic_reconnects`]).
//! - **A terminated topic, or a newer exclusive producer that fenced it,** ends the producer on it: the messages it
//!   holds fail, and so does every later send to it, with the same error. **A deleted topic** closes the producer on a
//!   topic that isn't partitioned, and ends a partition's, whose later sends fail as closed. The messages it holds
//!   fail with the broker's error, where Java's fail as closed.
//! - **Partitions added later** ([`Partitioning::update_interval`]): every interval, it asks its driver for the
//!   partition count ([`Machine::poll_partition_lookup`]), and starts producers on the partitions added since.
//!   Messages go to them once they have all registered; one that the broker refuses tries again after the next lookup.
//!   A count that shrank changes nothing, as in Java.
//! - **Close** waits for what the brokers already have (a broker answers `CommandCloseProducer` once its pending
//!   writes are done) and fails, with [`SendError::AlreadyClosed`], the messages it still holds.

use std::collections::{BTreeSet, VecDeque};
use std::convert::Infallible;
use std::time::{Duration, Instant};

use crate::hash::HashingScheme;
use crate::message_id::EntryId;
use crate::producer::{Action, Machine, OutgoingMessage, ProducerOptions, RegisterError, SendError, SendId};
use crate::proto::{BaseCommand, CommandProducerSuccess, CommandSendError, CommandSendReceipt, ServerError};
use crate::segment_producer::{self, Outcome, Queued, SegmentProducer};

/// A partitioned topic, as a [`ClassicProducer`] produces on it.
#[allow(missing_debug_implementations, reason = "a custom router has no `Debug`, and nothing prints it")]
pub struct Partitioning {
    /// The topic's partition count: at least 1.
    pub partitions: u32,
    pub routing: Routing,
    pub hashing: HashingScheme,
    /// How often to look the partition count up, to produce on partitions added since (Java's
    /// `autoUpdatePartitionsInterval`); `None` not to.
    pub update_interval: Option<Duration>,
}

/// Where a producer on a partitioned topic sends a message without a key, as Java v4's routing modes do. A message
/// with a key goes to its key's partition ([`HashingScheme`]), unless a custom router routes it.
#[allow(missing_debug_implementations, reason = "a custom router has no `Debug`, and nothing prints it")]
pub enum Routing {
    /// To each partition in turn, from `start`: message by message, or, with batching, a partition at a time for
    /// `switch_frequency` batching delays, by the wall clock, so that batches fill (Java's
    /// `RoundRobinPartitionMessageRouterImpl`).
    RoundRobin { start: u32, switch_frequency: u32 },
    /// To `partition`.
    Single { partition: u32 },
    /// Where the application's router says, for every message, key or not. A partition past the count fails the send
    /// with [`SendError::InvalidPartition`].
    Custom(Router),
}

/// The application's router: the partition of a message, given the partition count.
pub type Router = Box<dyn Fn(&OutgoingMessage, u32) -> u32 + Send>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Creating,
    Open,
    Closing,
    Closed,
}

/// The producer on a partition, or on a topic that isn't partitioned.
#[derive(Debug)]
struct Partition {
    producer: SegmentProducer,
    /// The partition's index, which its messages' ids carry: -1 on a topic that isn't partitioned.
    index: i32,
    /// It registered once.
    registered: bool,
    /// Why it takes nothing more: its topic is terminated or deleted, or it was fenced.
    ended: Option<SendError>,
}

/// A partitioned topic's routing, and the lookups of its partition count.
struct Partitioned {
    /// The partition count it was created with.
    partitions: u32,
    routing: Routing,
    hashing: HashingScheme,
    /// With batching, how long round robin keeps to a partition, in milliseconds.
    switch_ms: Option<u64>,
    /// The next partition of round robin without batching.
    next: u32,
    /// How many partitions messages go to: the first ones, whose producers had all registered. The others are
    /// joining.
    routed: u32,
    update_interval: Option<Duration>,
    /// When to look the partition count up next, once created.
    next_lookup: Option<Instant>,
    lookup: Lookup,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lookup {
    Idle,
    /// For the driver to start ([`Machine::poll_partition_lookup`]).
    Due,
    Running,
}

impl Partitioned {
    /// The partition of a message sent at `publish_time`, in milliseconds since the epoch.
    fn route(&mut self, message: &OutgoingMessage, publish_time: u64) -> Result<usize, SendError> {
        let partitions = self.routed;
        let partition = match (&self.routing, &message.key) {
            (Routing::Custom(router), _) => router(message, partitions),
            (_, Some(key)) => self.hashing.partition(key, partitions),
            (Routing::Single { partition }, None) => *partition,
            (Routing::RoundRobin { start, .. }, None) => match self.switch_ms {
                Some(period) => ((publish_time / period + u64::from(*start)) % u64::from(partitions)) as u32,
                None => {
                    self.next = self.next.wrapping_add(1);
                    self.next.wrapping_sub(1) % partitions
                }
            },
        };
        if partition >= partitions {
            return Err(SendError::InvalidPartition { partition, partitions });
        }
        Ok(partition as usize)
    }
}

/// See the module documentation.
#[allow(missing_debug_implementations, reason = "a custom router has no `Debug`, and nothing prints it")]
pub struct ClassicProducer {
    topic: String,
    /// What the producers on partitions added later start with.
    options: ProducerOptions,
    /// The producer on each partition, by index, or the one on a topic that isn't partitioned.
    partitions: Vec<Partition>,
    partitioned: Option<Partitioned>,
    state: State,
    /// The sends not finished yet.
    sends: BTreeSet<SendId>,
    next_send: SendId,
    actions: VecDeque<Action<EntryId>>,
}

impl ClassicProducer {
    /// A producer on `topic`, which isn't partitioned, registering now. Poll [`Machine::poll_action`] for
    /// [`Action::Created`].
    pub fn new(options: ProducerOptions, topic: String, now: Instant) -> Self {
        Self::start(options, topic, None, now)
    }

    /// A producer on `topic`, which is partitioned, registering on its first partition now. Poll
    /// [`Machine::poll_action`] for [`Action::Created`].
    pub fn partitioned(options: ProducerOptions, topic: String, partitioning: Partitioning, now: Instant) -> Self {
        let Partitioning { partitions, routing, hashing, update_interval } = partitioning;
        let (next, switch_ms) = match &routing {
            Routing::RoundRobin { start, switch_frequency } => {
                let period = |delay: Duration| (delay.saturating_mul(*switch_frequency).as_millis() as u64).max(1);
                (*start, options.batching.as_ref().map(|batching| period(batching.max_delay)))
            }
            _ => (0, None),
        };
        let partitioned = Partitioned {
            partitions,
            routing,
            hashing,
            switch_ms,
            next,
            routed: 0,
            update_interval,
            next_lookup: None,
            lookup: Lookup::Idle,
        };
        Self::start(options, topic, Some(partitioned), now)
    }

    fn start(mut options: ProducerOptions, topic: String, partitioned: Option<Partitioned>, now: Instant) -> Self {
        options.classic_entries = true;
        options.classic_reconnects = true;
        let mut classic = Self {
            topic,
            options,
            partitions: Vec::new(),
            partitioned,
            state: State::Creating,
            sends: BTreeSet::new(),
            next_send: 0,
            actions: VecDeque::new(),
        };
        classic.add_partition(now);
        classic
    }

    /// The topic.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Starts the producer on the next partition, or on the topic that isn't partitioned. Past the first partition, it
    /// registers under the name of the first one's.
    fn add_partition(&mut self, now: Instant) {
        let index = self.partitions.len();
        let (topic, partition) = match self.partitioned {
            Some(_) => (format!("{}-partition-{index}", self.topic), index as i32),
            None => (self.topic.clone(), -1),
        };
        let mut producer = SegmentProducer::new(self.options.clone(), topic, Vec::new(), now);
        if let Some(first) = self.partitions.first() {
            producer.register_as(first.producer.name().expect("the first partition registered").to_string());
        }
        self.partitions.push(Partition { producer, index: partition, registered: false, ended: None });
        self.sync(index);
    }

    /// Passes on what a partition's producer asks, and finishes the sends it finished.
    fn sync(&mut self, index: usize) {
        let partition = &mut self.partitions[index];
        let segment = index as u64;
        while let Some(action) = partition.producer.poll_action() {
            let action = match action {
                segment_producer::Action::Connect { generation } => {
                    Action::Connect { segment, generation, topic: partition.producer.topic().to_string() }
                }
                segment_producer::Action::Send { command, metadata, payload } => {
                    Action::Send { segment, command, metadata, payload }
                }
                segment_producer::Action::CloseProducer { generation } => Action::CloseProducer { segment, generation },
                segment_producer::Action::Disconnect { generation } => Action::Disconnect { segment, generation },
                segment_producer::Action::Done { send, result } => {
                    self.sends.remove(&send);
                    let result = result.map(|id| EntryId { partition: partition.index, ..id });
                    Action::Done { send, result }
                }
            };
            self.actions.push_back(action);
        }
    }

    /// A partition's producer registered for the first time. The first partition's starts the others', as the
    /// producer is created; once all have registered, messages go to them all.
    fn joined(&mut self, now: Instant) {
        let Some(partitioned) = &mut self.partitioned else { return self.open(now) };
        let partitions = partitioned.partitions as usize;
        if self.partitions.len() < partitions {
            for _ in self.partitions.len()..partitions {
                self.add_partition(now);
            }
        } else if self.partitions[partitioned.routed as usize..].iter().all(|p| p.registered) {
            partitioned.routed = self.partitions.len() as u32;
            if self.state == State::Creating {
                self.open(now);
            }
        }
    }

    /// It is created: `create` completes, and the partition count is looked up every interval from now.
    fn open(&mut self, now: Instant) {
        self.state = State::Open;
        self.actions.push_back(Action::Created(Ok(())));
        if let Some(partitioned) = &mut self.partitioned {
            partitioned.next_lookup = partitioned.update_interval.map(|interval| now + interval);
        }
    }

    /// A partition's producer, or the topic's, takes nothing more: its topic is terminated or deleted, or it was
    /// fenced. The messages it holds fail with `error`, and so does every later send to it.
    fn end(&mut self, index: usize, error: SendError) {
        for queued in self.partitions[index].producer.take_all() {
            self.sends.remove(&queued.send);
            self.actions.push_back(Action::Done { send: queued.send, result: Err(error.clone()) });
        }
        self.partitions[index].ended = Some(error);
        // A close waiting for the broker's answer has nothing more to wait for.
        self.check_closed();
    }

    fn check_closed(&mut self) {
        if self.state == State::Closing && !self.partitions.iter().any(|p| p.producer.is_closing()) {
            self.state = State::Closed;
            self.actions.push_back(Action::Closed);
        }
    }
}

impl Machine for ClassicProducer {
    type Id = EntryId;
    /// A classic producer takes none: it looks its partition count up itself.
    type Update = Infallible;

    /// The name the broker confirmed, once it registered the producer on the topic, or on its first partition, which
    /// the others share: the one given, or one it picked.
    fn producer_name(&self) -> Option<&str> {
        self.partitions[0].producer.name()
    }

    /// The highest of its partitions', which count their sequence ids each, as Java's do.
    fn last_sequence_id(&self) -> i64 {
        self.partitions.iter().map(|p| p.producer.last_sequence_id()).max().expect("a producer")
    }

    fn oldest_outstanding(&self) -> Option<SendId> {
        self.sends.first().copied()
    }

    fn send(&mut self, message: OutgoingMessage, publish_time: u64, now: Instant) -> Result<SendId, SendError> {
        if matches!(self.state, State::Closing | State::Closed) {
            return Err(SendError::AlreadyClosed);
        }
        let index = match &mut self.partitioned {
            // As in Java, the producer on a partitioned topic takes messages once created: before, it has no
            // partitions to route them to.
            Some(_) if self.state == State::Creating => {
                return Err(SendError::Unavailable("the producer is not created yet".into()));
            }
            Some(partitioned) => partitioned.route(&message, publish_time)?,
            None => 0,
        };
        let partition = &mut self.partitions[index];
        if let Some(error) = &partition.ended {
            return Err(error.clone());
        }
        let send = self.next_send;
        self.next_send += 1;
        self.sends.insert(send);
        partition.producer.push(Queued { send, message, publish_time }, false, now);
        self.sync(index);
        Ok(send)
    }

    fn flush(&mut self) {
        for index in 0..self.partitions.len() {
            self.partitions[index].producer.flush();
            self.sync(index);
        }
    }

    fn close(&mut self, _now: Instant) {
        if matches!(self.state, State::Closing | State::Closed) {
            return;
        }
        if self.state == State::Creating {
            self.actions.push_back(Action::Created(Err(SendError::AlreadyClosed)));
        }
        self.state = State::Closing;
        for index in 0..self.partitions.len() {
            self.partitions[index].producer.close();
            self.sync(index);
        }
        self.check_closed();
    }

    fn on_update(&mut self, update: Infallible, _now: Instant) {
        match update {}
    }

    fn register_command(&self, segment: u64, producer_id: u64) -> Option<BaseCommand> {
        Some(self.partitions[segment as usize].producer.register_command(producer_id))
    }

    fn on_registered(
        &mut self,
        segment: u64,
        generation: u64,
        producer_id: u64,
        success: &CommandProducerSuccess,
        max_message_size: usize,
        now: Instant,
    ) {
        let index = segment as usize;
        let partition = &mut self.partitions[index];
        let outcome = partition.producer.on_registered(generation, producer_id, success, max_message_size, now);
        // `create` completes before the registration's writes go out.
        if outcome == Outcome::Registered && !partition.registered {
            partition.registered = true;
            self.joined(now);
        }
        self.sync(index);
    }

    fn on_register_failed(&mut self, segment: u64, generation: u64, error: RegisterError, now: Instant) {
        let index = segment as usize;
        let outcome = self.partitions[index].producer.on_register_failed(generation, error, now);
        self.sync(index);
        match outcome {
            // As in Java, a producer that can't be created closes.
            Outcome::Refused(error) | Outcome::Terminated(error) if self.state == State::Creating => {
                self.state = State::Open;
                self.actions.push_back(Action::Created(Err(error)));
                self.close(now);
            }
            // A partition added later, or one of a producer that closed as it was created: it tries again after the
            // next lookup, or never.
            Outcome::Refused(_) | Outcome::Terminated(_) if !self.partitions[index].registered => {}
            Outcome::Terminated(error) => self.end(index, error),
            Outcome::Refused(error @ SendError::Server { error: ServerError::ProducerFenced, .. }) => {
                self.end(index, error);
            }
            // The only other refusal once registered: its topic was deleted. The producer on a topic that isn't
            // partitioned closes, as Java's does; a partition's ends.
            Outcome::Refused(_) if self.partitioned.is_none() => self.close(now),
            Outcome::Refused(_) => self.end(index, SendError::AlreadyClosed),
            _ => {}
        }
    }

    fn on_receipt(&mut self, segment: u64, generation: u64, receipt: &CommandSendReceipt, _now: Instant) {
        let index = segment as usize;
        let _ = self.partitions[index].producer.on_receipt(generation, receipt);
        self.sync(index);
    }

    fn on_send_error(&mut self, segment: u64, generation: u64, error: &CommandSendError, now: Instant) {
        let index = segment as usize;
        let outcome = self.partitions[index].producer.on_send_error(generation, error, now);
        self.sync(index);
        if let Outcome::Terminated(error) = outcome {
            self.end(index, error);
        }
    }

    fn on_disconnected(&mut self, segment: u64, generation: u64, now: Instant) {
        let index = segment as usize;
        let _ = self.partitions[index].producer.on_disconnected(generation, now);
        self.sync(index);
        self.check_closed();
    }

    fn on_producer_closed(&mut self, segment: u64, generation: u64, _now: Instant) {
        let index = segment as usize;
        let _ = self.partitions[index].producer.on_closed(generation);
        self.sync(index);
        self.check_closed();
    }

    fn poll_timeout(&self) -> Option<Instant> {
        let lookup = self.partitioned.as_ref().and_then(|p| p.next_lookup).filter(|_| self.state == State::Open);
        self.partitions.iter().filter_map(|p| p.producer.poll_timeout()).chain(lookup).min()
    }

    fn handle_timeout(&mut self, now: Instant) {
        for index in 0..self.partitions.len() {
            self.partitions[index].producer.handle_timeout(now);
            self.sync(index);
        }
        // Every interval, the partition count is looked up, unless the last lookup is still running.
        if let Some(partitioned) = self.partitioned.as_mut().filter(|_| self.state == State::Open)
            && partitioned.next_lookup.is_some_and(|at| at <= now)
        {
            partitioned.next_lookup = partitioned.update_interval.map(|interval| now + interval);
            if partitioned.lookup == Lookup::Idle {
                partitioned.lookup = Lookup::Due;
            }
        }
    }

    fn poll_action(&mut self) -> Option<Action<EntryId>> {
        self.actions.pop_front()
    }

    fn poll_partition_lookup(&mut self) -> Option<String> {
        let partitioned = self.partitioned.as_mut().filter(|p| p.lookup == Lookup::Due && self.state == State::Open)?;
        partitioned.lookup = Lookup::Running;
        Some(self.topic.clone())
    }

    /// Starts producers on the partitions added since the last count, and lets those that the broker refused try
    /// again. Messages go to them once they have all registered. A failed lookup waits for the next one, and a count
    /// that shrank changes nothing.
    fn on_partition_count(&mut self, partitions: Option<u32>, now: Instant) {
        let partitioned = self.partitioned.as_mut().expect("only a partitioned topic's producer asks");
        partitioned.lookup = Lookup::Idle;
        let routed = partitioned.routed as usize;
        let Some(count) = partitions.filter(|_| self.state == State::Open) else { return };
        for _ in self.partitions.len()..count as usize {
            self.add_partition(now);
        }
        for index in routed..self.partitions.len() {
            self.partitions[index].producer.wake();
            self.sync(index);
        }
    }
}
