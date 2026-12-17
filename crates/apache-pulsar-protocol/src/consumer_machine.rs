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

//! The consumers as one task runs them (docs/9-classic-api.md §7): the [`QueueConsumer`] and the
//! [`CheckpointConsumer`], through [`Machine`]. The driver feeds a consumer its updates, what happens to the consumers
//! of its segments, each known by its `segment` and the generation of its subscription, and the passing of time. It
//! hands the application the consumer's messages, and does what the consumer asks ([`Action`]).
//!
//! [`QueueConsumer`]: crate::queue_consumer::QueueConsumer
//! [`CheckpointConsumer`]: crate::checkpoint_consumer::CheckpointConsumer

use std::time::Instant;

use crate::entry::ReceivedMessage;
use crate::frame::PayloadSection;
use crate::message_id::EntryId;
use crate::producer::RegisterError;
use crate::proto::{BaseCommand, CommandMessage};

/// What the driver of a [`Machine`] must do.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// Register with the topic's controller, as a member of a group: the driver's controller registers it there, and
    /// tells it how that went.
    Register { generation: u64 },
    /// Leave the topic's controller: the registration of `generation` unregisters.
    Unregister { generation: u64 },
    /// Look up `topic`, connect, register a consumer id, and send [`Machine::subscribe_command`]. Report with
    /// [`Machine::on_subscribed`] or [`Machine::on_subscribe_failed`].
    Connect { segment: u64, generation: u64, topic: String },
    /// Send a command that has no response on the connection of the segment's consumer.
    Send { segment: u64, command: Box<BaseCommand> },
    /// Close the segment's consumer on the broker with `CommandCloseConsumer`, then report with
    /// [`Machine::on_closed`].
    CloseConsumer { segment: u64, generation: u64 },
    /// Ask for the segment's last message id, with `CommandGetLastMessageId` on its consumer's subscription of
    /// `generation`. Report with [`Machine::on_last_message_id`].
    GetLastMessageId { segment: u64, generation: u64 },
    /// How the subscribe went. Not sent if the consumer is closed before.
    Subscribed(Result<(), RegisterError>),
    /// The consumer is closed: [`Machine::close`] is complete, or the subscribe failed and closed it.
    Closed,
}

/// A sans-IO consumer as its driver runs it. See the module documentation.
pub trait Machine {
    /// What changes where it reads: a layout, for the consumers that follow the topic's.
    type Update;

    /// Whether it is closed, or closing: it has no more messages for the application.
    fn is_closed(&self) -> bool;

    /// Closes it. [`Action::Closed`] follows once it is closed. Can be called again.
    fn close(&mut self);

    /// Applies an update.
    fn on_update(&mut self, update: Self::Update, now: Instant);

    /// The `CommandSubscribe` that subscribes the segment's consumer as `consumer_id`; the driver sets its request
    /// id. `None` for a segment it has no consumer on.
    fn subscribe_command(&self, segment: u64, consumer_id: u64) -> Option<BaseCommand>;

    /// The broker subscribed the segment's consumer of `generation` as `consumer_id`.
    fn on_subscribed(&mut self, segment: u64, generation: u64, consumer_id: u64);

    /// Subscribing the segment's consumer of `generation` failed.
    fn on_subscribe_failed(&mut self, segment: u64, generation: u64, error: RegisterError, now: Instant);

    /// An entry the broker pushed for the segment's consumer of `generation`.
    fn on_message(&mut self, segment: u64, generation: u64, message: &CommandMessage, section: &PayloadSection);

    /// The broker says the segment's topic is terminated, and the subscription acknowledged everything there.
    fn on_reached_end_of_topic(&mut self, segment: u64, generation: u64);

    /// The segment's consumer of `generation` lost its connection, or the broker closed it.
    fn on_disconnected(&mut self, segment: u64, generation: u64, now: Instant);

    /// Our `CommandCloseConsumer` for the segment's consumer of `generation` was answered, or its connection closed.
    fn on_closed(&mut self, segment: u64, generation: u64, now: Instant);

    /// The answer to [`Action::GetLastMessageId`]: the id, or `None` if the broker didn't give it.
    fn on_last_message_id(&mut self, _segment: u64, _generation: u64, _id: Option<EntryId>, _now: Instant) {}

    /// The next message for the application, if one is in.
    fn next_message(&mut self) -> Option<ReceivedMessage>;

    /// A message reached the application. Returns what to pass to [`Machine::undeliver`] if it comes back: for a
    /// Checkpoint consumer, what its checkpoint named for the message's segment before it.
    fn deliver(&mut self, _message: &ReceivedMessage) -> Option<EntryId> {
        None
    }

    /// Messages that a receive was answered with came back, as the receive went away without them: `undo` holds,
    /// for each of their segments, the attachment of its messages and what [`Machine::deliver`] returned for its
    /// first one. The driver gives them to the next receives.
    fn undeliver(&mut self, _undo: &[(i64, u64, EntryId)]) {}

    /// When [`Machine::handle_timeout`] must be called next.
    fn poll_timeout(&self) -> Option<Instant>;

    /// Lets time pass.
    fn handle_timeout(&mut self, now: Instant);

    fn poll_action(&mut self) -> Option<Action>;
}
