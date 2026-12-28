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

//! The consumers as one task runs them (docs/9-classic-api.md §7): the [`QueueConsumer`], the [`CheckpointConsumer`]
//! and the [`ClassicConsumer`], through [`Machine`]. The driver feeds a consumer its updates, what happens to the
//! consumers of its segments, each known by its `segment` and the generation of its subscription, the broker's
//! answers to what it asks, and the passing of time. It hands the application the consumer's messages, does what the
//! consumer asks ([`Action`]), and tells the application what the consumer has for it: how a seek or an unsubscribe
//! went, the last message ids it asked for, and the news of Failover's active consumer.
//!
//! [`QueueConsumer`]: crate::queue_consumer::QueueConsumer
//! [`CheckpointConsumer`]: crate::checkpoint_consumer::CheckpointConsumer
//! [`ClassicConsumer`]: crate::classic_consumer::ClassicConsumer

use std::sync::Arc;
use std::time::Instant;

use crate::consumer::{LastMessageIdsError, SeekError, UnsubscribeError};
use crate::entry::ReceivedMessage;
use crate::frame::PayloadSection;
use crate::message_id::EntryId;
use crate::producer::RegisterError;
use crate::proto::{BaseCommand, CommandMessage, ServerError};
use crate::topic_list::{ListTopics, TopicList};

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
    /// Ask the broker something on the segment consumer's subscription of `generation`, with a request id of the
    /// driver's. Report the answer with [`Machine::on_answer`], after all that came before it on the connection. If
    /// that subscription is gone, as its connection just went, report at once that there is no answer.
    Ask { segment: u64, generation: u64, ask: Ask },
    /// Ask a broker for these topics, then pass them to [`Machine::on_topics`]. If the consumer asks again before they
    /// come, pass on only what it asked for last.
    ListTopics(ListTopics),
    /// Watch these topics, which are persistent ones: look up [`ListTopics::lookup_topic`], connect, and open a watch
    /// there with `CommandWatchTopicList`. If the watch is open, ask for the topics again through it, with the same
    /// command. Pass what it tells to [`Machine::on_watch`], and close it as soon as the consumer is closed.
    WatchTopics(ListTopics),
    /// How the subscribe went. Not sent if the consumer is closed before.
    Subscribed(Result<(), RegisterError>),
    /// A topic or a partition found since the subscribe refused the consumer, for the log. The error names it.
    Refused(RegisterError),
    /// How a seek went, for the application.
    Sought(Result<(), SeekError>),
    /// How an unsubscribe went, for the application.
    Unsubscribed(Result<(), UnsubscribeError>),
    /// The last message ids that the application asked for with the call numbered `call`, each with its topic, or why
    /// it gets none.
    LastMessageIds { call: u64, ids: Result<Vec<(Arc<str>, EntryId)>, LastMessageIdsError> },
    /// The broker says whether the consumer is the active one of its Failover subscription on `topic`, the partition of
    /// index `partition`, or -1 for a topic that isn't partitioned: news for the application, each time it comes, the
    /// same news again too.
    ActiveConsumerChange { topic: String, partition: i32, active: bool },
    /// The consumer is closed: [`Machine::close`] is complete, or the subscribe failed and closed it.
    Closed,
}

/// What a consumer asks the broker on a subscription: [`Action::Ask`].
#[derive(Debug, Clone, PartialEq)]
pub enum Ask {
    /// The segment's last message id, with `CommandGetLastMessageId`. The answer carries `call`, for a consumer that
    /// asks more than once at a time.
    LastMessageId { call: u64 },
    /// Where the subscription is: its mark-delete position, which the answer to `CommandGetLastMessageId` has too.
    Position,
    /// To move the subscription: the `CommandSeek` to send.
    Seek(Box<BaseCommand>),
    /// To remove the subscription, with `CommandUnsubscribe`.
    Unsubscribe,
}

/// The broker's answer to an [`Ask`]: [`Machine::on_answer`].
#[derive(Debug, Clone, PartialEq)]
pub enum Answer {
    /// The id, or why the broker didn't give it.
    LastMessageId { call: u64, id: Result<EntryId, RegisterError> },
    /// The position, or why the broker didn't give it.
    Position(Result<EntryId, RegisterError>),
    /// The broker moved the subscription, or why the seek failed.
    Sought(Result<(), RegisterError>),
    /// The broker removed the subscription, or why the unsubscribe failed.
    Unsubscribed(Result<(), RegisterError>),
}

/// What the watch on a consumer's topics tells ([`Action::WatchTopics`]): [`Machine::on_watch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEvent {
    /// The broker's answer: the watch is open, on these topics, whose [`topics_hash`](crate::topic_list::topics_hash)
    /// is `hash`. It leaves them out if that is the hash it was asked with. `rechecks` tells whether the broker takes
    /// [`Action::WatchTopics`] again on an open watch.
    Listed { topics: Vec<String>, hash: String, rechecks: bool },
    /// Topics that came, topics that went, and the hash of all those there are now.
    Changed { added: Vec<String>, removed: Vec<String>, hash: String },
    /// The broker refused what it was asked. A watch that was open still is.
    Refused(ServerError),
    /// There is no watch: no broker could be asked, the one asked didn't answer in time, or its connection closed.
    Lost,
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

    /// The broker says whether the segment's consumer of `generation` is the active one of its Failover subscription.
    fn on_active_consumer_change(&mut self, _segment: u64, _generation: u64, _active: bool) {}

    /// The answer to [`Action::Ask`], on the segment consumer's subscription of `generation`.
    fn on_answer(&mut self, _segment: u64, _generation: u64, _answer: Answer, _now: Instant) {}

    /// The next message for the application, if one is in.
    fn next_message(&mut self) -> Option<ReceivedMessage>;

    /// A message reached the application. Returns what to pass to [`Machine::undeliver`] if it comes back: for a
    /// Checkpoint consumer, what its checkpoint named for the message's segment before it. `now` tells the time, which
    /// most consumers don't need for each message.
    fn deliver(&mut self, _message: &ReceivedMessage, _now: impl FnOnce() -> Instant) -> Option<EntryId> {
        None
    }

    /// Messages that a receive was answered with came back, as the receive went away without them: `undo` holds,
    /// for each of their segments, the attachment of its messages and what [`Machine::deliver`] returned for its
    /// first one. The driver gives them to the next receives.
    fn undeliver(&mut self, _undo: &[(i64, u64, EntryId)]) {}

    /// Whether a seek overtook the message, which no receive returns then: a classic consumer's, once a seek moved its
    /// segment's subscription. The driver asks for the messages it holds, or gets back, after a seek.
    fn is_outdated(&self, _message: &ReceivedMessage) -> bool {
        false
    }

    /// When [`Machine::handle_timeout`] must be called next.
    fn poll_timeout(&mut self) -> Option<Instant>;

    /// Lets time pass.
    fn handle_timeout(&mut self, now: Instant);

    fn poll_action(&mut self) -> Option<Action>;

    /// A topic whose partition count the driver must look up, then pass to [`Machine::on_partition_count`]: a
    /// classic consumer asks for each of its partitioned topics every interval, to subscribe on partitions added since.
    /// The driver looks them up at the same time. The V5 consumers never ask.
    fn poll_partition_lookup(&mut self) -> Option<String> {
        None
    }

    /// The partition count of `topic`, that [`Machine::poll_partition_lookup`] asked for; `None` if the lookup failed.
    fn on_partition_count(&mut self, _topic: &str, _partitions: Option<u32>, _now: Instant) {}

    /// The topics that [`Action::ListTopics`] asked for; `None` if the broker didn't give them.
    fn on_topics(&mut self, _topics: Option<TopicList>, _now: Instant) {}

    /// What the watch that [`Action::WatchTopics`] asked for tells.
    fn on_watch(&mut self, _event: WatchEvent, _now: Instant) {}
}
