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
//! A [`ClassicProducer`] is a producer on one regular topic, as Java v4's `ProducerImpl` is: a [`SegmentProducer`]
//! that writes Java v4's entries ([`ProducerOptions::classic_entries`]), which its driver runs as it runs the scalable
//! [`Producer`](crate::producer::Producer), through [`Machine`]. Its one producer's actions and events carry segment
//! 0. A send completes with the position the broker stored its message at; the topic isn't partitioned, so the
//! [`EntryId`]'s partition is -1.
//!
//! It follows Java v4's `ProducerImpl`:
//!
//! - **Create** waits for the registration. A registration the broker refuses for good fails it, and so does one that
//!   keeps failing with errors worth retrying past the operation timeout ([`Action::Created`]).
//! - **Once created, it registers again** whenever its connection goes, after its backoff, whether it has messages to
//!   send or not, and keeps trying through the broker's refusals; its messages wait, within their send timeout. A
//!   refusal for a backlog quota fails them first ([`ProducerOptions::classic_reconnects`]).
//! - **A terminated topic, or a newer exclusive producer that fenced it,** ends it: the messages it holds fail, and
//!   so does every later send, with the same error. **A deleted topic** closes it, and the messages it holds fail with
//!   the broker's error, where Java's fail as closed.
//! - **Close** waits for what the broker already has (a broker answers `CommandCloseProducer` once its pending writes
//!   are done) and fails, with [`SendError::AlreadyClosed`], the messages it still holds.

use std::collections::{BTreeSet, VecDeque};
use std::convert::Infallible;
use std::time::Instant;

use crate::message_id::EntryId;
use crate::producer::{Action, Machine, OutgoingMessage, ProducerOptions, RegisterError, SendError, SendId};
use crate::proto::{BaseCommand, CommandProducerSuccess, CommandSendError, CommandSendReceipt, ServerError};
use crate::segment_producer::{self, Outcome, Queued, SegmentProducer};

/// The segment its one producer's actions carry.
const SEGMENT: u64 = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Creating,
    Open,
    Closing,
    Closed,
}

/// See the module documentation.
#[derive(Debug)]
pub struct ClassicProducer {
    producer: SegmentProducer,
    state: State,
    /// Why it takes nothing more: its topic is terminated, or it was fenced.
    ended: Option<SendError>,
    /// The sends not finished yet.
    sends: BTreeSet<SendId>,
    next_send: SendId,
    actions: VecDeque<Action<EntryId>>,
}

impl ClassicProducer {
    /// A producer on `topic`, registering now. Poll [`Machine::poll_action`] for [`Action::Created`].
    pub fn new(mut options: ProducerOptions, topic: String, now: Instant) -> Self {
        options.classic_entries = true;
        options.classic_reconnects = true;
        let producer = SegmentProducer::new(options, topic, Vec::new(), now);
        let mut classic = Self {
            producer,
            state: State::Creating,
            ended: None,
            sends: BTreeSet::new(),
            next_send: 0,
            actions: VecDeque::new(),
        };
        classic.sync();
        classic
    }

    /// The topic.
    pub fn topic(&self) -> &str {
        self.producer.topic()
    }

    /// Passes on what its producer asks, and finishes the sends it finished.
    fn sync(&mut self) {
        while let Some(action) = self.producer.poll_action() {
            let action = match action {
                segment_producer::Action::Connect { generation } => {
                    Action::Connect { segment: SEGMENT, generation, topic: self.producer.topic().to_string() }
                }
                segment_producer::Action::Send { command, metadata, payload } => {
                    Action::Send { segment: SEGMENT, command, metadata, payload }
                }
                segment_producer::Action::CloseProducer { generation } => {
                    Action::CloseProducer { segment: SEGMENT, generation }
                }
                segment_producer::Action::Disconnect { generation } => {
                    Action::Disconnect { segment: SEGMENT, generation }
                }
                segment_producer::Action::Done { send, result } => {
                    self.sends.remove(&send);
                    Action::Done { send, result }
                }
            };
            self.actions.push_back(action);
        }
    }

    /// Its topic is terminated, or it was fenced: the messages it holds fail with `error`, and so does every later
    /// send.
    fn end(&mut self, error: SendError) {
        for queued in self.producer.take_all() {
            self.sends.remove(&queued.send);
            self.actions.push_back(Action::Done { send: queued.send, result: Err(error.clone()) });
        }
        self.ended = Some(error);
        // A close waiting for the broker's answer has nothing more to wait for.
        self.check_closed();
    }

    fn check_closed(&mut self) {
        if self.state == State::Closing && !self.producer.is_closing() {
            self.state = State::Closed;
            self.actions.push_back(Action::Closed);
        }
    }
}

impl Machine for ClassicProducer {
    type Id = EntryId;
    /// A classic producer takes none.
    type Update = Infallible;

    /// The name the broker confirmed, once it registered the producer: the one given, or one it picked.
    fn producer_name(&self) -> Option<&str> {
        self.producer.name()
    }

    fn last_sequence_id(&self) -> i64 {
        self.producer.last_sequence_id()
    }

    fn oldest_outstanding(&self) -> Option<SendId> {
        self.sends.first().copied()
    }

    fn send(&mut self, message: OutgoingMessage, publish_time: u64, now: Instant) -> Result<SendId, SendError> {
        if matches!(self.state, State::Closing | State::Closed) {
            return Err(SendError::AlreadyClosed);
        }
        if let Some(error) = &self.ended {
            return Err(error.clone());
        }
        let send = self.next_send;
        self.next_send += 1;
        self.sends.insert(send);
        self.producer.push(Queued { send, message, publish_time }, false, now);
        self.sync();
        Ok(send)
    }

    fn flush(&mut self) {
        self.producer.flush();
        self.sync();
    }

    fn close(&mut self, _now: Instant) {
        if matches!(self.state, State::Closing | State::Closed) {
            return;
        }
        if self.state == State::Creating {
            self.actions.push_back(Action::Created(Err(SendError::AlreadyClosed)));
        }
        self.state = State::Closing;
        self.producer.close();
        self.sync();
        self.check_closed();
    }

    fn on_update(&mut self, update: Infallible, _now: Instant) {
        match update {}
    }

    fn register_command(&self, _segment: u64, producer_id: u64) -> Option<BaseCommand> {
        Some(self.producer.register_command(producer_id))
    }

    fn on_registered(
        &mut self,
        _segment: u64,
        generation: u64,
        producer_id: u64,
        success: &CommandProducerSuccess,
        max_message_size: usize,
        now: Instant,
    ) {
        let outcome = self.producer.on_registered(generation, producer_id, success, max_message_size, now);
        // `create` completes before the registration's writes go out.
        if outcome == Outcome::Registered && self.state == State::Creating {
            self.state = State::Open;
            self.actions.push_back(Action::Created(Ok(())));
        }
        self.sync();
    }

    fn on_register_failed(&mut self, _segment: u64, generation: u64, error: RegisterError, now: Instant) {
        let outcome = self.producer.on_register_failed(generation, error, now);
        self.sync();
        match outcome {
            // As in Java, a producer that can't be created closes.
            Outcome::Refused(error) | Outcome::Terminated(error) if self.state == State::Creating => {
                self.state = State::Open;
                self.actions.push_back(Action::Created(Err(error)));
                self.close(now);
            }
            Outcome::Terminated(error) => self.end(error),
            Outcome::Refused(error @ SendError::Server { error: ServerError::ProducerFenced, .. }) => self.end(error),
            // The only other refusal once created: its topic was deleted, and it closes, as Java's does.
            Outcome::Refused(_) => self.close(now),
            _ => {}
        }
    }

    fn on_receipt(&mut self, _segment: u64, generation: u64, receipt: &CommandSendReceipt, _now: Instant) {
        let _ = self.producer.on_receipt(generation, receipt);
        self.sync();
    }

    fn on_send_error(&mut self, _segment: u64, generation: u64, error: &CommandSendError, _now: Instant) {
        let outcome = self.producer.on_send_error(generation, error);
        self.sync();
        if let Outcome::Terminated(error) = outcome {
            self.end(error);
        }
    }

    fn on_disconnected(&mut self, _segment: u64, generation: u64, now: Instant) {
        let _ = self.producer.on_disconnected(generation, now);
        self.sync();
        self.check_closed();
    }

    fn on_producer_closed(&mut self, _segment: u64, generation: u64, _now: Instant) {
        let _ = self.producer.on_closed(generation);
        self.sync();
        self.check_closed();
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.producer.poll_timeout()
    }

    fn handle_timeout(&mut self, now: Instant) {
        self.producer.handle_timeout(now);
        self.sync();
    }

    fn poll_action(&mut self) -> Option<Action<EntryId>> {
        self.actions.pop_front()
    }
}
