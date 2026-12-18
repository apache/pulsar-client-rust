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
//! A [`ClassicConsumer`] is a consumer on one regular topic, as Java's v4 `ConsumerImpl` is on a topic that isn't
//! partitioned. It runs a [`SegmentConsumer`] on the topic that subscribes again as Java v4's does
//! ([`ConsumerOptions::classic_reconnects`]), and its driver runs it as it runs the V5 consumers, through [`Machine`].
//! Its actions and events carry 0 as their segment, and so do the ids of its messages. Partitioned topics come later.
//!
//! What it adds to the segment consumer is what Java v4's consumer tells the application:
//!
//! - **The subscribe** completes once the broker takes the consumer, and fails if the broker refuses it for good, or if
//!   it keeps failing with errors worth retrying past the operation timeout ([`Action::Subscribed`]). After that, the
//!   consumer subscribes again whenever its connection goes, through the broker's refusals: only a deleted topic
//!   closes it.
//! - **A seek** completes once the broker has moved the subscription ([`Action::Sought`]), and **an unsubscribe** once
//!   it has removed it, which closes the consumer ([`Action::Unsubscribed`]).
//! - **Failover's active consumer:** each time the broker says whether the consumer is the active one, the news goes to
//!   the application ([`Action::ActiveConsumerChange`]), as Java's v4 consumer passes it to its
//!   `ConsumerEventListener`.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::time::Instant;

use crate::consumer::{self, ConsumerOptions, SeekError, SeekTo, SegmentConsumer, UnsubscribeError};
use crate::consumer_machine::{Action, Answer, Ask, Machine};
use crate::entry::ReceivedMessage;
use crate::frame::PayloadSection;
use crate::message_id::EntryId;
use crate::producer::RegisterError;
use crate::proto::{BaseCommand, CommandMessage};

/// The segment of the consumer on a topic that isn't partitioned.
const SEGMENT: u64 = 0;

/// See the module documentation.
#[derive(Debug)]
pub struct ClassicConsumer {
    consumer: SegmentConsumer,
    /// The news for the application, which goes ahead of what the segment consumer asks.
    actions: VecDeque<Action>,
}

impl ClassicConsumer {
    /// A consumer on `topic`, which isn't partitioned, subscribing now. Poll [`Machine::poll_action`] for
    /// [`Action::Subscribed`].
    pub fn new(mut options: ConsumerOptions, topic: String, now: Instant) -> Self {
        options.classic_reconnects = true;
        Self { consumer: SegmentConsumer::new(options, SEGMENT as i64, topic, now), actions: VecDeque::new() }
    }

    /// The topic.
    pub fn topic(&self) -> &str {
        self.consumer.topic()
    }

    /// Acknowledges a message it delivered: [`SegmentConsumer::acknowledge`].
    pub fn acknowledge(&mut self, id: &EntryId, now: Instant) {
        self.consumer.acknowledge(id, now);
    }

    /// Acknowledges every message up to and including `position`: [`SegmentConsumer::acknowledge_cumulative`].
    pub fn acknowledge_cumulative(&mut self, position: &EntryId, now: Instant) {
        self.consumer.acknowledge_cumulative(position, now);
    }

    /// Asks for a message again after the negative ack delay: [`SegmentConsumer::negative_acknowledge`].
    pub fn negative_acknowledge(&mut self, id: &EntryId, now: Instant) {
        self.consumer.negative_acknowledge(id, now);
    }

    /// Asks the broker to deliver again every message not acknowledged:
    /// [`SegmentConsumer::redeliver_unacknowledged`].
    pub fn redeliver_unacknowledged(&mut self) {
        self.consumer.redeliver_unacknowledged();
    }

    /// Moves the subscription: [`SegmentConsumer::seek`]. [`Action::Sought`] tells how it went, unless it is refused
    /// here.
    pub fn seek(&mut self, to: SeekTo, now: Instant) -> Result<(), SeekError> {
        self.consumer.seek(to, now)
    }

    /// Removes the subscription, which closes the consumer once done: [`SegmentConsumer::unsubscribe`].
    /// [`Action::Unsubscribed`] tells how it went, unless it is refused here.
    pub fn unsubscribe(&mut self) -> Result<(), UnsubscribeError> {
        self.consumer.unsubscribe()
    }
}

impl Machine for ClassicConsumer {
    /// A consumer on a topic that isn't partitioned takes none.
    type Update = Infallible;

    fn is_closed(&self) -> bool {
        self.consumer.is_closed()
    }

    fn close(&mut self) {
        self.consumer.close();
    }

    fn on_update(&mut self, update: Infallible, _now: Instant) {
        match update {}
    }

    fn subscribe_command(&self, _segment: u64, consumer_id: u64) -> Option<BaseCommand> {
        Some(self.consumer.subscribe_command(consumer_id))
    }

    fn on_subscribed(&mut self, _segment: u64, generation: u64, consumer_id: u64) {
        self.consumer.on_subscribed(generation, consumer_id);
    }

    fn on_subscribe_failed(&mut self, _segment: u64, generation: u64, error: RegisterError, now: Instant) {
        self.consumer.on_subscribe_failed(generation, error, now);
    }

    fn on_message(&mut self, _segment: u64, generation: u64, message: &CommandMessage, section: &PayloadSection) {
        self.consumer.on_message(generation, message, section);
    }

    fn on_reached_end_of_topic(&mut self, _segment: u64, generation: u64) {
        self.consumer.on_reached_end_of_topic(generation);
    }

    fn on_disconnected(&mut self, _segment: u64, generation: u64, now: Instant) {
        self.consumer.on_disconnected(generation, now);
    }

    fn on_closed(&mut self, _segment: u64, generation: u64, _now: Instant) {
        self.consumer.on_closed(generation);
    }

    /// Passes the news on, if it is for the consumer's current subscription.
    fn on_active_consumer_change(&mut self, segment: u64, generation: u64, active: bool) {
        if let Some(active) = self.consumer.on_active_consumer_change(generation, active) {
            self.actions.push_back(Action::ActiveConsumerChange { segment, active });
        }
    }

    /// A seek's answer goes to the segment consumer, which tells how the seek went. An unsubscribe's goes to the
    /// application, and, if the broker removed the subscription, to the segment consumer, which closes.
    fn on_answer(&mut self, _segment: u64, generation: u64, answer: Answer, _now: Instant) {
        if let Answer::Sought(result) = answer {
            return self.consumer.on_sought(generation, result);
        }
        // It asks for nothing else.
        let Answer::Unsubscribed(result) = answer else { return };
        if result.is_ok() {
            self.consumer.on_unsubscribed(generation);
        }
        self.actions.push_back(Action::Unsubscribed(result.map_err(UnsubscribeError::Failed)));
    }

    fn next_message(&mut self) -> Option<ReceivedMessage> {
        self.consumer.next_message()
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.consumer.poll_timeout()
    }

    fn handle_timeout(&mut self, now: Instant) {
        self.consumer.handle_timeout(now);
    }

    /// The news for the application first, then what the segment consumer asks, for segment 0.
    fn poll_action(&mut self) -> Option<Action> {
        if let Some(action) = self.actions.pop_front() {
            return Some(action);
        }
        Some(match self.consumer.poll_action()? {
            consumer::Action::Connect { generation } => {
                Action::Connect { segment: SEGMENT, generation, topic: self.consumer.topic().to_string() }
            }
            consumer::Action::Send(command) => Action::Send { segment: SEGMENT, command },
            consumer::Action::CloseConsumer { generation } => Action::CloseConsumer { segment: SEGMENT, generation },
            consumer::Action::Seek { generation, command } => {
                Action::Ask { segment: SEGMENT, generation, ask: Ask::Seek(command) }
            }
            consumer::Action::Unsubscribe { generation } => {
                Action::Ask { segment: SEGMENT, generation, ask: Ask::Unsubscribe }
            }
            consumer::Action::Subscribed(result) => Action::Subscribed(result),
            consumer::Action::Sought(result) => Action::Sought(result),
            consumer::Action::Closed => Action::Closed,
        })
    }
}
