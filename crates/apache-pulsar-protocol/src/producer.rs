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

//! The scalable producer, sans IO (docs/5-segment-engine.md §2, docs/6-scalable-topics.md §3).
//!
//! A [`Producer`] holds the [`SegmentProducer`]s of a scalable producer, one on each segment it writes to, and routes
//! the application's sends among them. The driver feeds it the application's sends, the layouts of the topic, what
//! happens to each segment's producer (the outcome of its registration, what the brokers push for it), and the
//! passing of time; it hands back [`Action`]s: those of each segment's producer, with its segment, and how the
//! create, each send and the close went.
//!
//! It follows the Java client (`ScalableTopicProducer` over v4 `ProducerImpl`s):
//!
//! - **Routing** is the layout's (*client-behavior* §2). A segment's producer is created on the first message
//!   routed to it, or for every active segment under an exclusive access mode, so that a conflict fails `create`.
//! - **Each segment has its own producer**, named `<name>-seg-<id>` when the application named the producer, with
//!   its own sequence ids, batches and entries ([`segment_producer`]).
//! - **A segment that is gone** (its topic terminated by a split, a merge or a migration) retires: its messages
//!   that the broker didn't store are parked, and new messages whose keys it owned are held. Once the layout no
//!   longer has the segment and none of its messages is in flight, the parked messages are routed again in call
//!   order, then the held ones. That keeps per-key order across a layout change (*client-behavior* §3–§4). A message
//!   is tried at most ten times; a segment still in the layout gets ten checks, `min(100 ms × n, 500 ms)` apart,
//!   before its parked messages fail.
//! - **The send timeout** is a message's, wherever it waits: it runs from the send, and nothing starts it again.
//! - **Close** waits for what the brokers already have (a broker answers `CommandCloseProducer` once its pending
//!   writes are done) and fails, with [`SendError::AlreadyClosed`], the messages that are still waiting.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::hash::KeyHash;
use crate::layout::Layout;
use crate::message_id::MessageId;
use crate::proto::{
    BaseCommand, CommandProducerSuccess, CommandSendError, CommandSendReceipt, MessageMetadata, ProducerAccessMode,
    ServerError,
};
pub(crate) use crate::segment_producer::retriable;
use crate::segment_producer::{self, Outcome, Queued, SegmentProducer};
pub use crate::segment_producer::{Batching, OutgoingMessage, ProducerOptions, RegisterError, SendError, SendId};

/// How many times a message is tried, the first included, before its send fails because its segments keep going away
/// (Java's `SEND_RETRY_MAX_ATTEMPTS`). A gone segment that the layout still has gets as many checks.
pub const MAX_SEND_ATTEMPTS: u32 = 10;

/// The property that marks a producer on a legacy segment as managed by a V5 client (PIP-475).
pub const V5_MANAGED_PROPERTY: (&str, &str) = ("__pulsar.v5.managed", "true");

/// What the driver of a [`Machine`] must do. `Id` is what a stored message's send completes with: the scalable
/// producer's [`MessageId`], or the classic producer's [`EntryId`](crate::message_id::EntryId).
#[derive(Debug, Clone, PartialEq)]
pub enum Action<Id = MessageId> {
    /// Register a producer for `segment`: look up `topic`, connect, allocate a producer id, then send
    /// [`Machine::register_command`]. Answer with [`Machine::on_registered`] or [`Machine::on_register_failed`].
    Connect { segment: u64, generation: u64, topic: String },
    /// Write a `CommandSend` on the segment's connection. Boxed: a `BaseCommand` holds every command inline.
    Send { segment: u64, command: Box<BaseCommand>, metadata: Box<MessageMetadata>, payload: Bytes },
    /// Close the segment's producer with `CommandCloseProducer`, then call [`Machine::on_producer_closed`].
    CloseProducer { segment: u64, generation: u64 },
    /// The broker and the segment's producer disagree on what was sent: close the connection, so that the
    /// producer registers again and writes its messages again.
    Disconnect { segment: u64, generation: u64 },
    /// A send is over.
    Done { send: SendId, result: Result<Id, SendError> },
    /// The producer is created, or failed to be. A scalable producer under an exclusive access mode, and a classic
    /// producer, wait for their registrations.
    Created(Result<(), SendError>),
    /// [`Machine::close`] is complete.
    Closed,
}

/// A sans-IO producer as its driver runs it: the scalable [`Producer`], or the
/// [`ClassicProducer`](crate::classic_producer::ClassicProducer). The driver feeds it the application's sends, what
/// happens to the producers of its topics, each known by its `segment` (a segment's, or a partition's), its updates,
/// and the passing of time; and does what it asks ([`Action`]).
pub trait Machine {
    /// What a stored message's send completes with.
    type Id;
    /// What changes where it produces: a scalable producer's layouts.
    type Update;

    /// The producer's name: the one it was given, or, for a classic producer, the one the broker confirmed.
    fn producer_name(&self) -> Option<&str>;

    /// The highest sequence id the brokers confirmed, or the initial one.
    fn last_sequence_id(&self) -> i64;

    /// The oldest send not finished yet.
    fn oldest_outstanding(&self) -> Option<SendId>;

    /// Queues a message. `publish_time` is the wall clock, in milliseconds since the epoch.
    fn send(&mut self, message: OutgoingMessage, publish_time: u64, now: Instant) -> Result<SendId, SendError>;

    /// Lets no message sent so far wait out the batching delay.
    fn flush(&mut self);

    /// Starts closing: new sends fail, and so do waiting ones. [`Action::Closed`] follows once the brokers have
    /// answered what they were sent.
    fn close(&mut self, now: Instant);

    /// Applies an update.
    fn on_update(&mut self, update: Self::Update, now: Instant);

    /// The `CommandProducer` registering `segment`'s producer as `producer_id`; the driver sets the request id.
    fn register_command(&self, segment: u64, producer_id: u64) -> Option<BaseCommand>;

    /// The broker registered `segment`'s producer. `max_message_size` is the connection's.
    fn on_registered(
        &mut self,
        segment: u64,
        generation: u64,
        producer_id: u64,
        success: &CommandProducerSuccess,
        max_message_size: usize,
        now: Instant,
    );

    /// Registering `segment`'s producer failed.
    fn on_register_failed(&mut self, segment: u64, generation: u64, error: RegisterError, now: Instant);

    /// A `CommandSendReceipt` for `segment`'s producer.
    fn on_receipt(&mut self, segment: u64, generation: u64, receipt: &CommandSendReceipt, now: Instant);

    /// A `CommandSendError` for `segment`'s producer.
    fn on_send_error(&mut self, segment: u64, generation: u64, error: &CommandSendError, now: Instant);

    /// `segment`'s producer lost its connection, or the broker closed it (`CommandCloseProducer`).
    fn on_disconnected(&mut self, segment: u64, generation: u64, now: Instant);

    /// Our `CommandCloseProducer` for `segment` was answered, or its connection closed.
    fn on_producer_closed(&mut self, segment: u64, generation: u64, now: Instant);

    /// When [`Machine::handle_timeout`] must be called next.
    fn poll_timeout(&self) -> Option<Instant>;

    /// Lets time pass.
    fn handle_timeout(&mut self, now: Instant);

    fn poll_action(&mut self) -> Option<Action<Self::Id>>;

    /// A topic whose partition count the driver must look up, then pass to [`Machine::on_partition_count`]: a
    /// classic producer on a partitioned topic asks every interval, to produce on partitions added since. A scalable
    /// producer never asks.
    fn poll_partition_lookup(&mut self) -> Option<String> {
        None
    }

    /// The partition count that [`Machine::poll_partition_lookup`] asked for; `None` if the lookup failed.
    fn on_partition_count(&mut self, _partitions: Option<u32>, _now: Instant) {}
}

/// A segment's producer, and what the scalable layer keeps of the segment.
#[derive(Debug)]
struct Slot {
    producer: SegmentProducer,
    /// The segment is gone, or the layout dropped it with messages on it: see the module documentation.
    retiring: bool,
    parked: Vec<Queued>,
    /// The next retirement check of a segment that is gone while the layout still has it: `(check, at)`.
    retirement_check: Option<(u32, Instant)>,
    /// The layout dropped it.
    dropped: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    Nowhere,
    Queued(u64),
    Parked(u64),
    Held,
}

/// A send not finished yet. Its message is on the producer of the segment it is queued on, or parked or held here.
#[derive(Debug)]
struct Pending {
    place: Place,
    /// When it times out. Every send has the same timeout, so an older send's is never later than a newer one's.
    deadline: Option<Instant>,
    /// Which try it is on, from 1. Parking it counts the next one.
    attempts: u32,
    last_error: Option<SendError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Creating,
    Open,
    Closing,
    Closed,
}

/// See the module documentation.
#[derive(Debug)]
pub struct Producer {
    options: ProducerOptions,
    layout: Rc<Layout>,
    state: State,
    segments: BTreeMap<u64, Slot>,
    sends: BTreeMap<SendId, Pending>,
    /// The last send that timed out: so did every older one still outstanding then.
    expired: Option<SendId>,
    /// When sends next time out, at the earliest: a millisecond after the last ones did. Each time looks through all
    /// that still waits, so many sends timing out one after another would otherwise hold the event loop.
    next_expiry: Option<Instant>,
    /// New sends held while segments retire, in call order.
    held: VecDeque<Queued>,
    /// The retiring segments since the hold started, with the layout each was active in.
    hold_scopes: Vec<(u64, Rc<Layout>)>,
    holding: bool,
    /// Segments whose producers must all register before `create` completes.
    awaiting_create: Vec<u64>,
    actions: VecDeque<Action>,
    next_send: SendId,
    round_robin: u64,
    /// How many times a send was parked or held, for tests and metrics.
    waited: u64,
    /// The last send a flush covers: a batch it goes into closes at once, however much later it gets there.
    flushed: Option<SendId>,
}

impl Producer {
    /// A producer on the topic's first layout. Poll [`Machine::poll_action`] for [`Action::Created`].
    pub fn new(options: ProducerOptions, layout: Rc<Layout>, now: Instant) -> Producer {
        let mut producer = Producer {
            options,
            layout,
            state: State::Creating,
            segments: BTreeMap::new(),
            sends: BTreeMap::new(),
            expired: None,
            next_expiry: None,
            held: VecDeque::new(),
            hold_scopes: Vec::new(),
            holding: false,
            awaiting_create: Vec::new(),
            actions: VecDeque::new(),
            next_send: 0,
            round_robin: 0,
            waited: 0,
            flushed: None,
        };
        if producer.exclusive() {
            let active: Vec<u64> = producer.layout.active().map(|s| s.id).collect();
            for &id in &active {
                producer.segment(id, now);
            }
            producer.awaiting_create = active;
        } else {
            producer.state = State::Open;
            producer.actions.push_back(Action::Created(Ok(())));
        }
        producer
    }

    /// The topic, as the broker resolved it.
    pub fn topic(&self) -> &str {
        self.layout.topic()
    }

    /// Sends not finished yet.
    pub fn outstanding(&self) -> usize {
        self.sends.len()
    }

    /// How many times a send had to wait behind a segment that went away: parked or held.
    pub fn sends_parked_or_held(&self) -> u64 {
        self.waited
    }

    /// Applies a newer layout.
    pub fn on_layout(&mut self, layout: Rc<Layout>, now: Instant) {
        if !layout.supersedes(&self.layout) || matches!(self.state, State::Closed) {
            return;
        }
        let old = std::mem::replace(&mut self.layout, layout);
        let dropped: Vec<u64> = self.segments.keys().copied().filter(|id| !self.layout.is_active(*id)).collect();
        for id in dropped {
            self.drop_segment(id, &old);
        }
        // Under an exclusive access mode, claim the new segments too. While creating, `create` waits for those
        // instead of the dropped ones; once created, a failure shows on the sends routed there.
        if self.exclusive() && matches!(self.state, State::Creating | State::Open) {
            let active: Vec<u64> = self.layout.active().map(|s| s.id).collect();
            for &id in &active {
                if self.state == State::Creating && !self.segments.contains_key(&id) {
                    self.awaiting_create.push(id);
                }
                self.segment(id, now);
            }
            if self.state == State::Creating {
                self.awaiting_create.retain(|id| active.contains(id));
            }
        }
        self.release(now);
    }
}

impl Machine for Producer {
    type Id = MessageId;
    type Update = Rc<Layout>;

    /// The name the application gave the producer, after which each segment's producer is named.
    fn producer_name(&self) -> Option<&str> {
        self.options.name.as_deref()
    }

    /// The highest sequence id the brokers confirmed, over the segments' producers, or the initial one.
    fn last_sequence_id(&self) -> i64 {
        let initial = self.options.initial_sequence_id.unwrap_or(-1);
        self.segments.values().map(|s| s.producer.last_sequence_id()).fold(initial, i64::max)
    }

    fn oldest_outstanding(&self) -> Option<SendId> {
        self.sends.keys().next().copied()
    }

    fn send(&mut self, message: OutgoingMessage, publish_time: u64, now: Instant) -> Result<SendId, SendError> {
        if matches!(self.state, State::Closing | State::Closed) {
            return Err(SendError::AlreadyClosed);
        }
        let send = self.next_send;
        self.next_send += 1;
        let deadline = self.options.send_timeout.map(|timeout| now + timeout);
        self.sends.insert(send, Pending { place: Place::Nowhere, deadline, attempts: 1, last_error: None });
        self.dispatch(Queued { send, message, publish_time }, false, now);
        self.release(now);
        Ok(send)
    }

    /// Applies a newer layout ([`Producer::on_layout`]).
    fn on_update(&mut self, layout: Rc<Layout>, now: Instant) {
        self.on_layout(layout, now);
    }

    fn register_command(&self, segment: u64, producer_id: u64) -> Option<BaseCommand> {
        Some(self.segments.get(&segment)?.producer.register_command(producer_id))
    }

    /// The broker registered `segment`'s producer. `max_message_size` is the connection's.
    fn on_registered(
        &mut self,
        segment: u64,
        generation: u64,
        producer_id: u64,
        success: &CommandProducerSuccess,
        max_message_size: usize,
        now: Instant,
    ) {
        let Some(slot) = self.segments.get_mut(&segment) else { return };
        let outcome = slot.producer.on_registered(generation, producer_id, success, max_message_size, now);
        // `create` completes before the registration's writes go out.
        if outcome == Outcome::Registered && self.state == State::Creating {
            self.awaiting_create.retain(|&id| id != segment);
            if self.awaiting_create.is_empty() {
                self.state = State::Open;
                self.actions.push_back(Action::Created(Ok(())));
            }
        }
        self.sync(segment);
    }

    /// Registering `segment`'s producer failed.
    fn on_register_failed(&mut self, segment: u64, generation: u64, error: RegisterError, now: Instant) {
        let Some(slot) = self.segments.get_mut(&segment) else { return };
        let outcome = slot.producer.on_register_failed(generation, error, now);
        self.sync(segment);
        match outcome {
            Outcome::Terminated(error) => self.segment_gone(segment, error, now),
            // As in Java, a producer that can't be created closes: the segments it did claim are let go.
            Outcome::Refused(error) if self.state == State::Creating => {
                self.awaiting_create.clear();
                self.state = State::Open;
                self.actions.push_back(Action::Created(Err(error)));
                self.close(now);
            }
            Outcome::Refused(_) => self.release(now),
            _ => {}
        }
    }

    /// A `CommandSendReceipt` for `segment`'s producer.
    fn on_receipt(&mut self, segment: u64, generation: u64, receipt: &CommandSendReceipt, now: Instant) {
        let Some(slot) = self.segments.get_mut(&segment) else { return };
        let outcome = slot.producer.on_receipt(generation, receipt);
        self.sync(segment);
        if outcome == Outcome::Completed {
            self.after_resolution(segment, now);
        }
    }

    /// A `CommandSendError` for `segment`'s producer.
    fn on_send_error(&mut self, segment: u64, generation: u64, error: &CommandSendError, now: Instant) {
        let Some(slot) = self.segments.get_mut(&segment) else { return };
        let outcome = slot.producer.on_send_error(generation, error);
        self.sync(segment);
        match outcome {
            Outcome::Completed => self.after_resolution(segment, now),
            Outcome::Terminated(error) => self.segment_gone(segment, error, now),
            _ => {}
        }
    }

    /// `segment`'s producer lost its connection, or the broker closed it (`CommandCloseProducer`).
    fn on_disconnected(&mut self, segment: u64, generation: u64, now: Instant) {
        let Some(slot) = self.segments.get_mut(&segment) else { return };
        let outcome = slot.producer.on_disconnected(generation, now);
        self.sync(segment);
        if outcome == Outcome::Closed {
            self.segment_closed(segment, now);
        }
    }

    /// Our `CommandCloseProducer` for `segment` was answered, or its connection closed.
    fn on_producer_closed(&mut self, segment: u64, generation: u64, now: Instant) {
        let Some(slot) = self.segments.get_mut(&segment) else { return };
        let outcome = slot.producer.on_closed(generation);
        self.sync(segment);
        if outcome == Outcome::Closed {
            self.segment_closed(segment, now);
        }
    }

    /// Starts closing: new sends fail, waiting ones fail, and each segment's producer closes once the broker has
    /// answered what it was sent.
    fn close(&mut self, now: Instant) {
        if matches!(self.state, State::Closing | State::Closed) {
            return;
        }
        let creating = self.state == State::Creating;
        self.state = State::Closing;
        if creating {
            self.awaiting_create.clear();
            self.actions.push_back(Action::Created(Err(SendError::AlreadyClosed)));
        }
        let waiting: Vec<SendId> = self
            .sends
            .iter()
            .filter(|(_, p)| matches!(p.place, Place::Held | Place::Parked(_)))
            .map(|(id, _)| *id)
            .collect();
        for send in waiting {
            self.fail(send, SendError::AlreadyClosed);
        }
        self.clear_hold();
        let ids: Vec<u64> = self.segments.keys().copied().collect();
        for id in ids {
            let slot = self.segments.get_mut(&id).unwrap();
            slot.parked.clear();
            slot.retiring = false;
            slot.retirement_check = None;
            slot.producer.close();
            self.sync(id);
        }
        let _ = now;
        self.check_closed();
    }

    /// When [`Producer::handle_timeout`] must be called next.
    fn poll_timeout(&self) -> Option<Instant> {
        let oldest = self
            .sends
            .first_key_value()
            .and_then(|(_, pending)| pending.deadline)
            .map(|at| self.next_expiry.map_or(at, |next| at.max(next)));
        self.segments
            .values()
            .flat_map(|s| [s.producer.poll_timeout(), s.retirement_check.map(|(_, at)| at)])
            .chain([oldest])
            .flatten()
            .min()
    }

    /// Lets time pass: fails messages past their send timeout, reconnects segments whose backoff is over, closes open
    /// batches whose delay is over, and runs the retirement checks.
    fn handle_timeout(&mut self, now: Instant) {
        self.expire(now);
        let ids: Vec<u64> = self.segments.keys().copied().collect();
        for id in ids {
            let Some(slot) = self.segments.get_mut(&id) else { continue };
            slot.producer.handle_timeout(now);
            self.sync(id);
            if self.segments[&id].retirement_check.is_some_and(|(_, at)| at <= now) {
                self.check_retirement(id, now);
            }
        }
        self.release(now);
    }

    fn poll_action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }

    /// Lets no message sent so far wait out the batching delay: the open batches close and are written, and the
    /// messages not in a batch yet, waiting for a registration or a layout, close theirs once they are in them.
    fn flush(&mut self) {
        self.flushed = self.next_send.checked_sub(1);
        let ids: Vec<u64> = self.segments.keys().copied().collect();
        for id in ids {
            self.segments.get_mut(&id).unwrap().producer.flush();
            self.sync(id);
        }
    }
}

impl Producer {
    // --- Routing and dispatch ---

    fn exclusive(&self) -> bool {
        self.options.access_mode != ProducerAccessMode::Shared
    }

    /// Routes a send and queues it on its segment. A send from the application is held while it must wait behind
    /// a retiring segment's messages; a `released` one is the one being released.
    fn dispatch(&mut self, queued: Queued, released: bool, now: Instant) {
        let send = queued.send;
        if !released && self.holding && self.is_held_key(queued.message.key.as_deref()) {
            self.sends.get_mut(&send).unwrap().place = Place::Held;
            self.held.push_back(queued);
            self.waited += 1;
            return;
        }
        let routed = match &queued.message.key {
            Some(key) => self.layout.route_key(KeyHash::of(key.as_bytes())),
            None => {
                let turn = self.round_robin;
                self.round_robin += 1;
                self.layout.route_keyless(turn)
            }
        };
        let segment = match routed {
            Ok(segment) => segment,
            Err(error) => return self.fail(send, error.into()),
        };
        self.segment(segment, now);
        if self.segments[&segment].producer.is_gone() {
            // Its topic is terminated: no new producer for it, the message waits for the next layout.
            self.park(queued, segment, gone_error(segment));
            self.start_retiring(segment, now);
            return;
        }
        self.sends.get_mut(&send).unwrap().place = Place::Queued(segment);
        let flushed = self.flushed.is_some_and(|last| send <= last);
        self.segments.get_mut(&segment).unwrap().producer.push(queued, flushed, now);
        self.sync(segment);
    }

    /// The producer of a segment of the current layout: created, and registering, if new; registering again if it
    /// gave up.
    fn segment(&mut self, id: u64, now: Instant) {
        match self.segments.get_mut(&id) {
            Some(slot) => slot.producer.wake(),
            None => {
                let info = self.layout.segment(id).expect("routed to a segment of the layout");
                let mut options = self.options.clone();
                // Timed here, wherever the message waits (`expire`).
                options.send_timeout = None;
                options.name = self.options.name.as_ref().map(|name| format!("{name}-seg-{id}"));
                if info.is_legacy() {
                    options.properties.push((V5_MANAGED_PROPERTY.0.into(), V5_MANAGED_PROPERTY.1.into()));
                }
                let producer = SegmentProducer::new(options, info.topic.clone(), info.bucket_splits.clone(), now);
                let slot =
                    Slot { producer, retiring: false, parked: Vec::new(), retirement_check: None, dropped: false };
                self.segments.insert(id, slot);
            }
        }
        self.sync(id);
    }

    /// Passes on what `segment`'s producer asks, with its segment, and finishes the sends it finished.
    fn sync(&mut self, segment: u64) {
        while let Some(action) = self.segments.get_mut(&segment).and_then(|slot| slot.producer.poll_action()) {
            match action {
                segment_producer::Action::Connect { generation } => {
                    let topic = self.segments[&segment].producer.topic().to_string();
                    self.actions.push_back(Action::Connect { segment, generation, topic });
                }
                segment_producer::Action::Send { command, metadata, payload } => {
                    self.actions.push_back(Action::Send { segment, command, metadata, payload });
                }
                segment_producer::Action::CloseProducer { generation } => {
                    self.actions.push_back(Action::CloseProducer { segment, generation });
                }
                segment_producer::Action::Disconnect { generation } => {
                    self.actions.push_back(Action::Disconnect { segment, generation });
                }
                segment_producer::Action::Done { send, result: Ok(entry) } => {
                    self.finish(send, Ok(MessageId::new(segment as i64, entry)));
                }
                segment_producer::Action::Done { send, result: Err(error) } => self.fail(send, error),
            }
        }
    }

    // --- Segments that go away ---

    /// The segment's topic is terminated: its messages are parked, and it retires. While the producer closes, nothing
    /// is routed again: they fail as the close's others do, and the segment no longer holds the close up.
    fn segment_gone(&mut self, id: u64, error: SendError, now: Instant) {
        let left = self.segments.get_mut(&id).unwrap().producer.take_all();
        if self.state == State::Closing {
            for queued in left {
                self.fail(queued.send, SendError::AlreadyClosed);
            }
            return self.check_closed();
        }
        for queued in left {
            self.park(queued, id, error.clone());
        }
        self.start_retiring(id, now);
        self.release(now);
    }

    /// The segment's producer closed. Unless the producer is closing, which failed them, its messages that the
    /// broker didn't store are parked.
    fn segment_closed(&mut self, id: u64, now: Instant) {
        self.retire_queue(id);
        self.forget_if_done(id);
        self.check_closed();
        self.release(now);
    }

    /// The layout dropped a segment: its unwritten messages are parked now, the written ones once the broker
    /// confirms it stored nothing more (the close answer), and it retires.
    fn drop_segment(&mut self, id: u64, old: &Rc<Layout>) {
        let slot = self.segments.get_mut(&id).unwrap();
        slot.dropped = true;
        let idle = slot.producer.is_empty() && slot.parked.is_empty() && !slot.retiring;
        if !slot.retiring && !idle {
            slot.retiring = true;
            self.hold_scopes.push((id, old.clone()));
            self.holding = true;
        }
        let slot = self.segments.get_mut(&id).unwrap();
        slot.retirement_check = None;
        let unwritten = slot.producer.abandon();
        self.sync(id);
        let error = gone_error(id);
        for queued in unwritten {
            self.park(queued, id, error.clone());
        }
        self.forget_if_done(id);
    }

    /// Parks every message left on a retiring segment.
    fn retire_queue(&mut self, id: u64) {
        let left = self.segments.get_mut(&id).unwrap().producer.take_all();
        let error = gone_error(id);
        for queued in left {
            self.park(queued, id, error.clone());
        }
    }

    fn park(&mut self, queued: Queued, segment: u64, error: SendError) {
        if Some(queued.send) <= self.expired {
            return;
        }
        let pending = self.sends.get_mut(&queued.send).unwrap();
        if pending.attempts >= MAX_SEND_ATTEMPTS {
            return self.fail(queued.send, error);
        }
        pending.attempts += 1;
        pending.last_error = Some(error);
        pending.place = Place::Parked(segment);
        self.waited += 1;
        self.segments.get_mut(&segment).unwrap().parked.push(queued);
    }

    /// A segment is gone while the layout may still have it: hold the new sends of its keys, and check on it.
    ///
    /// A segment the layout no longer has holds nothing back: it was idle when the layout dropped it (or it would be
    /// retiring already), so none of its keys has a message waiting on it.
    fn start_retiring(&mut self, id: u64, now: Instant) {
        let active = self.layout.is_active(id);
        let slot = self.segments.get_mut(&id).unwrap();
        if std::mem::replace(&mut slot.retiring, true) || !active {
            return;
        }
        slot.retirement_check = Some((1, now + retirement_delay(1)));
        self.hold_scopes.push((id, self.layout.clone()));
        self.holding = true;
    }

    /// A check is due only for a segment retiring while the layout has it: a layout that drops it, or a close,
    /// cancels the check.
    fn check_retirement(&mut self, id: u64, now: Instant) {
        let slot = self.segments.get_mut(&id).unwrap();
        let Some((check, _)) = slot.retirement_check else { return };
        debug_assert!(slot.retiring, "a retirement check for a segment not retiring");
        // A gone segment queues nothing: its messages are parked.
        debug_assert!(slot.producer.is_empty(), "a gone segment with queued messages");
        if check < MAX_SEND_ATTEMPTS {
            slot.retirement_check = Some((check + 1, now + retirement_delay(check + 1)));
            return;
        }
        // No new layout came: its parked messages fail with why they were parked.
        slot.retirement_check = None;
        slot.retiring = false;
        let expired: Vec<Queued> = std::mem::take(&mut slot.parked);
        for queued in expired {
            let error =
                self.sends[&queued.send].last_error.clone().expect("a message is parked with the error that parked it");
            self.fail(queued.send, error);
        }
    }

    fn after_resolution(&mut self, segment: u64, now: Instant) {
        self.forget_if_done(segment);
        self.check_closed();
        self.release(now);
    }

    /// Forgets a segment the layout dropped once nothing waits on it. A dropped segment never comes back, so its
    /// producer's registrations, which it numbers itself, can't be mistaken for another's.
    fn forget_if_done(&mut self, id: u64) {
        let Some(slot) = self.segments.get(&id) else { return };
        let done = slot.dropped && slot.producer.is_empty() && slot.parked.is_empty() && slot.producer.is_detached();
        if done && !slot.retiring {
            self.segments.remove(&id);
        }
    }

    /// Whether a new send of `key` waits behind a retiring segment: whether one of them owned the key.
    fn is_held_key(&self, key: Option<&str>) -> bool {
        let Some(key) = key else { return false };
        let hash = KeyHash::of(key.as_bytes());
        // A key a layout can't route is held, rather than risk its order.
        self.hold_scopes.iter().any(|(segment, layout)| !layout.route_key(hash).is_ok_and(|s| s != *segment))
    }

    /// Routes again the parked messages of the segments that have retired, in call order, then, once no segment is
    /// retiring, the held ones.
    fn release(&mut self, now: Instant) {
        if matches!(self.state, State::Closing | State::Closed) {
            return;
        }
        while self.holding {
            let mut batch: Vec<Queued> = Vec::new();
            let mut retiring = false;
            let ids: Vec<u64> = self.segments.keys().copied().collect();
            for id in ids {
                let active = self.layout.is_active(id);
                let slot = self.segments.get_mut(&id).unwrap();
                if !slot.retiring {
                    continue;
                }
                let in_flight = !slot.producer.is_empty();
                if !in_flight && !active {
                    batch.append(&mut slot.parked);
                    slot.retiring = false;
                    self.forget_if_done(id);
                } else {
                    retiring = true;
                }
            }
            if batch.is_empty() {
                if retiring {
                    return;
                }
                if self.held.is_empty() {
                    self.clear_hold();
                    return;
                }
                batch.extend(self.held.drain(..));
            }
            // Retired segments of a merge interleave: restore the call order.
            batch.sort_unstable_by_key(|queued| queued.send);
            // Parked and held sends are waiting, so they are all here.
            for queued in batch {
                self.sends.get_mut(&queued.send).expect("a waiting send").place = Place::Nowhere;
                self.dispatch(queued, true, now);
            }
        }
    }

    fn clear_hold(&mut self) {
        self.holding = false;
        self.hold_scopes.clear();
    }

    // --- Completion ---

    /// Fails the sends past their timeout, wherever they wait, and lets go of their messages. One that shares an
    /// entry with newer ones stays in it until they are done: an entry is stored whole.
    fn expire(&mut self, now: Instant) {
        if self.next_expiry.is_some_and(|next| now < next) {
            return;
        }
        let mut last = None;
        let mut segments = BTreeSet::new();
        while let Some((&send, pending)) = self.sends.first_key_value()
            && pending.deadline.is_some_and(|deadline| deadline <= now)
        {
            // The last failure it met, if any: its segment's registration, or else what last parked it.
            let mut failure = pending.last_error.as_ref().map(SendError::to_string);
            match pending.place {
                Place::Queued(segment) => {
                    let registering = self.segments[&segment].producer.registration_failure();
                    failure = registering.map(str::to_string).or(failure);
                    segments.insert(segment);
                }
                Place::Parked(segment) => {
                    segments.insert(segment);
                }
                Place::Held | Place::Nowhere => {}
            }
            last = Some(send);
            self.finish(send, Err(failure.map_or(SendError::Timeout, SendError::TimedOutRetrying)));
        }
        let Some(last) = last else { return };
        self.expired = Some(last);
        self.next_expiry = Some(now + Duration::from_millis(1));
        // Held in call order.
        while self.held.pop_front_if(|queued| queued.send <= last).is_some() {}
        for id in segments {
            let slot = self.segments.get_mut(&id).unwrap();
            slot.producer.expire(last);
            slot.parked.retain(|queued| queued.send > last);
            // With no message left to wait for the next layout, the checks end: a later one gets all of its own.
            if slot.parked.is_empty() && slot.retirement_check.take().is_some() {
                slot.retiring = false;
            }
        }
    }

    fn finish(&mut self, send: SendId, result: Result<MessageId, SendError>) {
        if Some(send) <= self.expired {
            // It timed out, and its entry is done only now.
            return;
        }
        let finished = self.sends.remove(&send);
        debug_assert!(finished.is_some(), "send {send} finished twice");
        self.actions.push_back(Action::Done { send, result });
    }

    fn fail(&mut self, send: SendId, error: SendError) {
        if let Some(pending) = self.sends.get(&send)
            && let Place::Parked(segment) = pending.place
            && let Some(slot) = self.segments.get_mut(&segment)
        {
            slot.parked.retain(|queued| queued.send != send);
        }
        self.held.retain(|queued| queued.send != send);
        self.finish(send, Err(error));
    }

    fn check_closed(&mut self) {
        if self.state != State::Closing {
            return;
        }
        // A registration still running doesn't hold the close up: it is closed unused when it completes.
        let closing = self.segments.values().any(|s| s.producer.is_closing());
        if !closing {
            self.state = State::Closed;
            self.actions.push_back(Action::Closed);
        }
    }
}

fn retirement_delay(check: u32) -> Duration {
    Duration::from_millis((100 * u64::from(check)).min(500))
}

fn gone_error(segment: u64) -> SendError {
    SendError::Server { error: ServerError::TopicTerminatedError, message: format!("segment {segment} is gone") }
}
