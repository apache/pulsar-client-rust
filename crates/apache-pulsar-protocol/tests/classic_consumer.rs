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
//! The classic consumer's state machine, driven by hand: what it adds to the segment consumers it runs, which
//! `consumer.rs` tests, on a topic that isn't partitioned, as a reader, on a partitioned topic, as a reader there, on
//! several topics, then on those that match a pattern. Its task runs it against a simulated broker in
//! `apache-pulsar-core`'s tests.

use std::sync::Arc;
use std::time::{Duration, Instant};

use apache_pulsar_protocol::classic_consumer::{ClassicConsumer, Partitioning, Pattern};
use apache_pulsar_protocol::consumer::{
    ConsumerOptions, LastMessageIdsError, NotOwned, ReaderStart, SeekError, SeekTo, UnsubscribeError,
};
use apache_pulsar_protocol::consumer_machine::{Action, Answer, Ask, Machine, WatchEvent};
use apache_pulsar_protocol::frame::PayloadSection;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::command_ack::AckType;
use apache_pulsar_protocol::proto::command_get_topics_of_namespace::Mode;
use apache_pulsar_protocol::proto::command_subscribe::SubType;
use apache_pulsar_protocol::proto::{BaseCommand, CommandMessage, MessageIdData, MessageMetadata, ServerError};
use apache_pulsar_protocol::topic_list::{ListTopics, TopicList, topics_hash};
use buffa::{EnumValue, Message};
use bytes::Bytes;

const TOPIC: &str = "persistent://acme/sales/orders";
const MINUTE: Duration = Duration::from_secs(60);

/// Never looks the partition counts up.
const PARTITIONING: Partitioning = Partitioning { total_queue_size: 50_000, update_interval: None };

fn options() -> ConsumerOptions {
    ConsumerOptions {
        subscription: "sub".into(),
        sub_type: SubType::Exclusive,
        receiver_queue_size: 4,
        ack_group_time: Duration::ZERO,
        operation_timeout: Duration::from_secs(1),
        ..Default::default()
    }
}

/// A one-message entry at `entry` of ledger 10.
fn single(entry: u64) -> (CommandMessage, PayloadSection) {
    let message = CommandMessage {
        consumer_id: 7,
        message_id: MessageIdData { ledgerId: 10, entryId: entry, ..Default::default() }.into(),
        ..Default::default()
    };
    let section = PayloadSection {
        broker_entry_metadata: None,
        checksum_valid: Some(true),
        metadata: MessageMetadata::default().encode_to_vec().into(),
        payload: Bytes::from_static(b"m"),
    };
    (message, section)
}

fn id(entry: i64) -> EntryId {
    EntryId { ledger_id: 10, entry_id: entry, partition: -1, batch_index: -1, batch_size: 0 }
}

fn is(command: &BaseCommand, kind: Type) -> bool {
    command.r#type == EnumValue::Known(kind)
}

struct Test {
    consumer: ClassicConsumer,
    now: Instant,
}

impl Test {
    fn new(options: ConsumerOptions) -> Self {
        let now = Instant::now();
        let partitioning = Partitioning { update_interval: Some(MINUTE), ..PARTITIONING };
        Self { consumer: ClassicConsumer::new(options, vec![(TOPIC.into(), 0)], partitioning, now), now }
    }

    /// A consumer subscribed as consumer 7, with its first actions taken.
    fn subscribed(options: ConsumerOptions) -> Self {
        let mut test = Self::new(options);
        test.actions();
        test.consumer.on_subscribed(0, 1, 7);
        test.actions();
        test
    }

    fn actions(&mut self) -> Vec<Action> {
        std::iter::from_fn(|| self.consumer.poll_action()).collect()
    }

    /// The commands it sends, all on segment 0.
    fn sent(&mut self) -> Vec<BaseCommand> {
        let actions = self.actions();
        actions
            .into_iter()
            .map(|action| match action {
                Action::Send { segment: 0, command } => *command,
                other => panic!("not a command sent on segment 0: {other:?}"),
            })
            .collect()
    }

    fn deliver(&mut self, generation: u64, entry: u64) {
        let (message, section) = single(entry);
        self.consumer.on_message(0, generation, &message, &section);
    }

    fn advance(&mut self, by: Duration) {
        self.now += by;
        self.consumer.handle_timeout(self.now);
    }
}

/// It subscribes on segment 0 as the segment consumer does, and its messages name the topic. Master's Java
/// `MultiTopicsConsumerImplTest` `testDontCheckForPartitionsUpdatesOnNonPartitionedTopics`: it never looks the
/// partition count up.
#[test]
fn subscribes_on_segment_0() {
    let mut t = Test::new(options());
    assert_eq!(t.actions(), [Action::Connect { segment: 0, generation: 1, topic: TOPIC.into() }]);
    let subscribe = t.consumer.subscribe_command(0, 7).unwrap();
    assert_eq!((subscribe.subscribe.topic.as_str(), subscribe.subscribe.consumer_id), (TOPIC, 7));
    t.consumer.on_subscribed(0, 1, 7);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert!(matches!(&actions[1], Action::Send { segment: 0, command } if is(command, Type::FLOW)));
    t.deliver(1, 3);
    let message = t.consumer.next_message().unwrap();
    assert_eq!((message.id.segment_id, message.id.entry, &*message.entry.topic), (0, id(3), TOPIC));
    assert_eq!(t.consumer.poll_timeout(), None);
    t.advance(2 * MINUTE);
    assert_eq!(t.consumer.poll_partition_lookup(), None);
}

/// Once subscribed, it subscribes again through the broker's refusals, as Java's v4 consumer does
/// (`ConsumerOptions::classic_reconnects`), until the topic is gone, which closes it. Java
/// `ConsumerImplTest.testCorrectBackoffConfiguration`: it waits 100 ms first, then twice as long each time, give or
/// take 5%.
#[test]
fn subscribes_again_through_refusals_until_the_topic_is_gone() {
    let mut t = Test::subscribed(options());
    t.consumer.on_disconnected(0, 1, t.now);
    t.advance(Duration::from_millis(94));
    assert_eq!(t.actions(), []);
    t.advance(Duration::from_millis(12));
    assert_eq!(t.actions(), [Action::Connect { segment: 0, generation: 2, topic: TOPIC.into() }]);
    let busy = RegisterError::Server { error: ServerError::ConsumerBusy, message: "held".into() };
    t.consumer.on_subscribe_failed(0, 2, busy, t.now);
    assert!(!t.consumer.is_closed());
    t.advance(Duration::from_millis(189));
    assert_eq!(t.actions(), []);
    t.advance(Duration::from_millis(22));
    assert_eq!(t.actions(), [Action::Connect { segment: 0, generation: 3, topic: TOPIC.into() }]);
    let gone = RegisterError::Server { error: ServerError::TopicNotFound, message: "deleted".into() };
    t.consumer.on_subscribe_failed(0, 3, gone, t.now);
    assert!(t.consumer.is_closed());
    assert_eq!(t.actions(), [Action::Closed]);
}

/// Go `TestGrabConn_BrokerFrameDuringSubscribe`, the consumer's part: what the broker says of Failover's active
/// consumer goes to the application, even before the subscribe's answer, each time it comes. News for an earlier
/// subscription doesn't.
#[test]
fn passes_on_the_news_of_the_active_consumer() {
    let mut t = Test::new(ConsumerOptions { sub_type: SubType::Failover, ..options() });
    t.actions();
    t.consumer.on_active_consumer_change(0, 1, false);
    let news = |active| Action::ActiveConsumerChange { topic: TOPIC.into(), partition: -1, active };
    assert_eq!(t.actions(), [news(false)]);
    t.consumer.on_subscribed(0, 1, 7);
    t.actions();
    t.consumer.on_active_consumer_change(0, 1, true);
    t.consumer.on_active_consumer_change(0, 1, true);
    assert_eq!(t.actions(), [news(true), news(true)]);
    t.consumer.on_active_consumer_change(0, 0, false);
    assert_eq!(t.actions(), []);
}

/// A seek goes out as a request on the subscription, and ends with the broker's answer. Another one is refused
/// meanwhile.
#[test]
fn a_seek_asks_the_broker_and_ends_with_its_answer() {
    let mut t = Test::subscribed(options());
    assert_eq!(t.consumer.seek(None, SeekTo::Message(id(3)), t.now), Ok(()));
    let actions = t.actions();
    let [Action::Ask { segment: 0, generation: 1, ask: Ask::Seek(command) }] = &actions[..] else {
        panic!("not a seek: {actions:?}")
    };
    assert!(is(command, Type::SEEK));
    assert_eq!(t.consumer.seek(None, SeekTo::PublishTime(1), t.now), Err(SeekError::InProgress));
    t.consumer.on_answer(0, 1, Answer::Sought(Ok(())), t.now);
    assert!(t.actions().contains(&Action::Sought(Ok(()))));
}

/// An unsubscribe goes out as a request on the subscription. Once the broker removed the subscription, the application
/// hears it and the consumer closes; a refusal leaves the consumer as it was.
#[test]
fn an_unsubscribe_closes_the_consumer_once_the_broker_removed_the_subscription() {
    let mut t = Test::subscribed(options());
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    assert_eq!(t.actions(), [Action::Ask { segment: 0, generation: 1, ask: Ask::Unsubscribe }]);
    let refused = RegisterError::Server { error: ServerError::MetadataError, message: "other consumers".into() };
    t.consumer.on_answer(0, 1, Answer::Unsubscribed(Err(refused.clone())), t.now);
    assert_eq!(t.actions(), [Action::Unsubscribed(Err(UnsubscribeError::Failed(refused)))]);
    assert!(!t.consumer.is_closed());
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    t.actions();
    t.consumer.on_answer(0, 1, Answer::Unsubscribed(Ok(())), t.now);
    assert_eq!(t.actions(), [Action::Unsubscribed(Ok(())), Action::Closed]);
    assert!(t.consumer.is_closed());
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::Closed));
}

/// Java `ConsumerImplTest.testMessageEnqueuedAfterCloseIsDiscarded`, only on master: a message that comes once the
/// consumer is closing is dropped, and asks for no permit. The close completes with the broker's answer.
#[test]
fn a_message_that_comes_after_close_is_discarded() {
    let mut t = Test::subscribed(options());
    t.consumer.close();
    assert!(t.consumer.is_closed());
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 0, generation: 1 }]);
    for entry in 0..4 {
        t.deliver(1, entry);
    }
    assert!(t.consumer.next_message().is_none());
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}

/// Its acks, negative acks and requests to deliver everything again go out on segment 0, as the segment consumer
/// sends them.
#[test]
fn acks_and_redeliveries_go_out_on_segment_0() {
    let mut t = Test::subscribed(options());
    for entry in 0..3 {
        t.deliver(1, entry);
        t.consumer.next_message().unwrap();
    }
    assert!(t.sent().iter().all(|command| is(command, Type::FLOW)));
    t.consumer.acknowledge(None, &id(0), t.now).unwrap();
    t.consumer.acknowledge_cumulative(None, &id(1), t.now).unwrap();
    t.consumer.negative_acknowledge(None, &id(2), t.now).unwrap();
    let sent = t.sent();
    assert!(sent.len() == 2 && sent.iter().all(|command| is(command, Type::ACK)));
    assert!(t.consumer.poll_timeout().is_some());
    t.advance(Duration::from_secs(60));
    let sent = t.sent();
    assert!(is(&sent[0], Type::REDELIVER_UNACKNOWLEDGED_MESSAGES));
    t.consumer.redeliver_unacknowledged();
    assert!(t.sent().iter().any(|command| is(command, Type::REDELIVER_UNACKNOWLEDGED_MESSAGES)));
    t.consumer.on_reached_end_of_topic(0, 1);
}

/// On a topic that isn't partitioned, an id that names the topic is as good as one that names none. One that names
/// another is refused, to acknowledge or to seek to, where Java's v4 consumer never looks: a list with one acknowledges
/// nothing, and not even the earliest position of another topic is the consumer's.
#[test]
fn an_id_of_another_topic_is_refused() {
    let mut t = Test::subscribed(options());
    t.consumer.acknowledge(Some(TOPIC), &id(0), t.now).unwrap();
    t.consumer.acknowledge_list(&[(Some(TOPIC.into()), id(1)), (None, id(2))], t.now).unwrap();
    assert_eq!(acks(&t.actions()), [(0, vec![0]), (0, vec![1]), (0, vec![2])]);
    let other = format!("{TOPIC}-2");
    let refused = NotOwned::Topic(other.clone());
    assert_eq!(t.consumer.acknowledge(Some(&other), &id(3), t.now), Err(refused.clone()));
    assert_eq!(t.consumer.acknowledge_cumulative(Some(&other), &id(3), t.now), Err(refused.clone()));
    assert_eq!(t.consumer.negative_acknowledge(Some(&other), &id(3), t.now), Err(refused.clone()));
    let list = [(Some(TOPIC.into()), id(3)), (Some(other.as_str().into()), id(3))];
    assert_eq!(t.consumer.acknowledge_list(&list, t.now), Err(refused.clone()));
    for to in [id(3), EntryId::EARLIEST] {
        let seek = t.consumer.seek(Some(&other), SeekTo::Message(to), t.now);
        assert_eq!(seek, Err(SeekError::NotOwned(refused.clone())));
    }
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], None));
    assert_eq!(t.consumer.seek(Some(TOPIC), SeekTo::Message(id(3)), t.now), Ok(()));
    assert_eq!(asked(&t.actions(), seek), [0]);
}

// A reader.

/// The settings of a reader that starts after `start`, or at it.
fn reading_from(start: EntryId, start_inclusive: bool) -> ConsumerOptions {
    ConsumerOptions { reader_start: Some(ReaderStart::Message(start)), start_inclusive, ..options() }
}

/// The broker answers a call for the last message ids with `last`.
fn told_the_last_id(t: &mut Test, last: EntryId) {
    let call = t.consumer.last_message_ids(t.now).unwrap();
    t.consumer.on_answer(0, 1, Answer::LastMessageId { call, id: Ok(last) }, t.now);
}

/// Java's `ReaderImpl`, whose acks `ReaderTest.testReaderListenerAcknowledgement` checks: a reader acknowledges each
/// message as the application gets it, with all those before. Not one that it never got, nor one that a seek overtook:
/// the broker would skip the messages that the seek went back to. A consumer leaves its acks to the application.
#[test]
fn a_reader_acknowledges_the_messages_that_the_application_gets() {
    let delivered = |options| {
        let mut t = Test::subscribed(options);
        (0..4).for_each(|entry| t.deliver(1, entry));
        let messages: Vec<_> = std::iter::from_fn(|| t.consumer.next_message()).collect();
        t.actions();
        assert_eq!(t.consumer.deliver(&messages[1], || t.now), None);
        (t, messages)
    };
    let (mut t, messages) = delivered(reading_from(EntryId::EARLIEST, false));
    let sent = t.sent();
    let [ack] = &sent[..] else { panic!("not one ack: {sent:?}") };
    assert_eq!((ack.ack.ack_type, ack.ack.message_id[0].entryId), (AckType::Cumulative, 1));
    t.consumer.seek(None, SeekTo::Message(EntryId::EARLIEST), t.now).unwrap();
    t.consumer.on_answer(0, 1, Answer::Sought(Ok(())), t.now);
    t.actions();
    t.consumer.deliver(&messages[2], || t.now);
    assert!(t.actions().is_empty());

    let (mut t, _) = delivered(options());
    assert!(t.actions().is_empty());
}

/// Java's `ConsumerImpl.hasMessageAvailableAsync`, without its requests: a reader has a message to read if one is in,
/// or if the last message id that the broker gave is of one after its place.
#[test]
fn a_reader_has_a_message_that_is_in_or_that_the_broker_has() {
    let mut t = Test::subscribed(reading_from(EntryId::EARLIEST, false));
    assert!(!t.consumer.has_message());
    t.deliver(1, 3);
    assert!(t.consumer.has_message());
    t.consumer.next_message().unwrap();
    assert!(!t.consumer.has_message());
    for (last, has) in [(EntryId::EARLIEST, false), (id(3), false), (id(4), true)] {
        told_the_last_id(&mut t, last);
        assert_eq!(t.consumer.has_message(), has, "{last:?}");
    }
    t.deliver(1, 4);
    t.consumer.next_message().unwrap();
    assert!(!t.consumer.has_message());
}

/// A reader that starts at the latest position asks the broker where that is before it is subscribed. An inclusive one
/// starts with the topic's last message, if the topic has one.
#[test]
fn a_reader_at_the_latest_position_asks_where_that_is() {
    for start_inclusive in [false, true] {
        let mut t = Test::new(reading_from(EntryId::LATEST, start_inclusive));
        t.actions();
        t.consumer.on_subscribed(0, 1, 7);
        assert_eq!(t.actions(), [Action::Ask { segment: 0, generation: 1, ask: Ask::Position }]);
        t.consumer.on_answer(0, 1, Answer::Position(Ok(id(4))), t.now);
        assert_eq!(t.actions()[0], Action::Subscribed(Ok(())));
        assert_eq!(t.consumer.last_messages_to_read(), []);
        for (last, to_read) in [(EntryId::EARLIEST, false), (id(4), start_inclusive)] {
            told_the_last_id(&mut t, last);
            let to_read = Vec::from_iter(to_read.then_some((0, SeekTo::Message(last))));
            assert_eq!((t.consumer.has_message(), t.consumer.last_messages_to_read()), (false, to_read));
        }
    }
}

// A partitioned topic.

/// A partition's name.
fn partition(index: u64) -> String {
    format!("{TOPIC}-partition-{index}")
}

/// The id of the message at `entry` of ledger 10, of the partition `partition`.
fn id_of(partition: i32, entry: i64) -> EntryId {
    EntryId { partition, ..id(entry) }
}

/// Each command of `kind` sent, by the segment it is sent on.
fn sent_on(actions: &[Action], kind: Type) -> Vec<u64> {
    let on = |action: &Action| match action {
        Action::Send { segment, command } if is(command, kind) => Some(*segment),
        _ => None,
    };
    actions.iter().filter_map(on).collect()
}

/// Each `FLOW` sent: its segment, and the permits it grants.
fn flows(actions: &[Action]) -> Vec<(u64, u32)> {
    let flow = |action: &Action| match action {
        Action::Send { segment, command } if is(command, Type::FLOW) => Some((*segment, command.flow.messagePermits)),
        _ => None,
    };
    actions.iter().filter_map(flow).collect()
}

/// Each ack sent: its segment, and the entries it names.
fn acks(actions: &[Action]) -> Vec<(u64, Vec<u64>)> {
    let ack = |action: &Action| match action {
        Action::Send { segment, command } if is(command, Type::ACK) => {
            Some((*segment, command.ack.message_id.iter().map(|id| id.entryId).collect()))
        }
        _ => None,
    };
    actions.iter().filter_map(ack).collect()
}

/// The segments a request is asked on.
fn asked(actions: &[Action], what: fn(&Ask) -> bool) -> Vec<u64> {
    let on = |action: &Action| match action {
        Action::Ask { segment, ask, .. } if what(ask) => Some(*segment),
        _ => None,
    };
    actions.iter().filter_map(on).collect()
}

fn seek(ask: &Ask) -> bool {
    matches!(ask, Ask::Seek(_))
}

/// The request for a partition's last message id, for `call`.
fn last_id(segment: u64, generation: u64, call: u64) -> Action {
    Action::Ask { segment, generation, ask: Ask::LastMessageId { call } }
}

/// Why the broker refused a subscribe on `topic`, and how the consumer tells it.
fn refused(topic: &str, error: ServerError) -> (RegisterError, RegisterError) {
    let refused = |message| RegisterError::Server { error, message };
    (refused("no".into()), refused(format!("{topic}: no")))
}

/// A last message id, with its partition's name.
fn named(id: EntryId) -> (Arc<str>, EntryId) {
    (partition(id.partition as u64).into(), id)
}

struct Parts {
    consumer: ClassicConsumer,
    now: Instant,
}

impl Parts {
    /// On [`TOPIC`], of `partitions` partitions.
    fn new(options: ConsumerOptions, partitions: u32, update_interval: Option<Duration>) -> Self {
        Self::on(&[(TOPIC, partitions)], options, Partitioning { update_interval, ..PARTITIONING })
    }

    /// On `topics`, each with its partition count, or 0.
    fn on(topics: &[(&str, u32)], options: ConsumerOptions, partitioning: Partitioning) -> Self {
        let topics = topics.iter().map(|(topic, partitions)| (topic.to_string(), *partitions)).collect();
        let now = Instant::now();
        Self { consumer: ClassicConsumer::new(options, topics, partitioning, now), now }
    }

    /// Subscribes on each partition, as consumer 7, and takes the consumer's first actions.
    fn subscribe(mut self) -> Self {
        for segment in 0..self.actions().len() as u64 {
            self.consumer.on_subscribed(segment, 1, 7);
        }
        self.actions();
        self
    }

    /// A consumer on `partitions` partitions of [`TOPIC`], subscribed on each.
    fn subscribed(options: ConsumerOptions, partitions: u32) -> Self {
        Self::new(options, partitions, None).subscribe()
    }

    /// The next lookup finds `count` partitions on [`TOPIC`], or fails.
    fn look_up(&mut self, count: Option<u32>) {
        self.advance(MINUTE);
        assert_eq!(self.consumer.poll_partition_lookup().as_deref(), Some(TOPIC));
        self.consumer.on_partition_count(TOPIC, count, self.now);
    }

    fn actions(&mut self) -> Vec<Action> {
        std::iter::from_fn(|| self.consumer.poll_action()).collect()
    }

    /// Delivers the message at `entry` of the partition `segment`, as the broker stamps it, to its subscription of
    /// `generation`.
    fn deliver(&mut self, segment: u64, generation: u64, entry: u64) {
        let (message, section) = single(entry);
        let id = MessageIdData { ledgerId: 10, entryId: entry, partition: Some(segment as i32), ..Default::default() };
        let message = CommandMessage { message_id: id.into(), ..message };
        self.consumer.on_message(segment, generation, &message, &section);
    }

    /// Every message in: the segment, the partition and the entry of each.
    fn take_all(&mut self) -> Vec<(i64, i32, i64)> {
        let taken = std::iter::from_fn(|| self.consumer.next_message());
        taken.map(|message| (message.id.segment_id, message.id.entry.partition, message.id.entry.entry_id)).collect()
    }

    fn advance(&mut self, by: Duration) {
        self.now += by;
        self.consumer.handle_timeout(self.now);
    }

    /// Loses the connection of the partition `segment`, and subscribes there again, as consumer 7.
    fn reconnect(&mut self, segment: u64, generation: u64) {
        self.consumer.on_disconnected(segment, generation, self.now);
        self.advance(Duration::from_millis(200));
        let topic = self.consumer.subscribe_command(segment, 7).unwrap().subscribe.topic.clone();
        assert_eq!(self.actions(), [Action::Connect { segment, generation: generation + 1, topic }]);
        self.consumer.on_subscribed(segment, generation + 1, 7);
    }
}

/// Java `ConsumerQueuePermitTest.testParentInitializesQueuePermitsOnce`, only on master, and Go
/// `TestInternalTopicSubscribeToPartitionsPublishesConsumersBeforeDispatchingMessages`: on a partitioned topic, it
/// subscribes on every partition at once, each its segment, and asks for messages on none until it has subscribed on
/// all. Then the subscribe completes. A partition that subscribes again grants its receiver queue once.
#[test]
fn subscribes_on_every_partition_and_asks_for_messages_once_all_did() {
    let mut t = Parts::new(options(), 3, None);
    let connects: Vec<Action> =
        (0..3).map(|segment| Action::Connect { segment, generation: 1, topic: partition(segment) }).collect();
    assert_eq!(t.actions(), connects);
    let subscribe = t.consumer.subscribe_command(2, 7).unwrap();
    assert_eq!(subscribe.subscribe.topic, partition(2));
    assert_eq!(t.consumer.subscribe_command(3, 7), None);
    t.consumer.on_subscribed(0, 1, 7);
    t.consumer.on_subscribed(2, 1, 7);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(1, 1, 7);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert_eq!(flows(&actions), [(0, 4), (1, 4), (2, 4)]);
    t.reconnect(1, 1);
    assert_eq!(flows(&t.actions()), [(1, 4)]);
}

/// Java `ConsumerQueuePermitTest.testStaleInitializationDoesNotBypassParentOnSameConnection`, only on master: a
/// partition that subscribes again before the others have subscribed still waits for them, then grants its receiver
/// queue once.
#[test]
fn a_partition_that_subscribes_again_still_waits_for_the_others() {
    let mut t = Parts::new(options(), 2, None);
    t.actions();
    t.consumer.on_subscribed(0, 1, 7);
    t.reconnect(0, 1);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(flows(&t.actions()), [(0, 4), (1, 4)]);
}

/// Java `MultiTopicsConsumerImpl`'s subscribe: a partition that can't be subscribed fails the consumer's, once they
/// have all answered, and the others close without asking for a message. The first failure is told, with the
/// partition's name, once they are closed: nothing of the consumer is left at the brokers.
#[test]
fn a_partition_refused_fails_the_subscribe_once_all_have_answered() {
    let mut t = Parts::new(options(), 4, None);
    t.actions();
    t.consumer.on_subscribed(0, 1, 7);
    let (busy, failure) = refused(&partition(1), ServerError::ConsumerBusy);
    t.consumer.on_subscribe_failed(1, 1, busy, t.now);
    // A failure worth retrying isn't an answer until the operation timeout.
    t.consumer.on_subscribe_failed(2, 1, RegisterError::Unavailable("no broker".into()), t.now);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(3, 1, 7);
    t.advance(Duration::from_secs(1));
    assert_eq!(t.actions(), [Action::Connect { segment: 2, generation: 2, topic: partition(2) }]);
    assert!(!t.consumer.is_closed());
    t.consumer.on_subscribe_failed(2, 2, RegisterError::Unavailable("no broker".into()), t.now);
    assert!(t.consumer.is_closed());
    assert_eq!(t.actions(), [0, 3].map(|segment| Action::CloseConsumer { segment, generation: 1 }));
    t.consumer.on_closed(3, 1, t.now);
    assert_eq!(t.actions(), []);
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), [Action::Subscribed(Err(failure)), Action::Closed]);

    // On the last attempt too, the error names the partition.
    let mut t = Parts::new(options(), 1, None);
    t.actions();
    t.consumer.on_subscribe_failed(0, 1, RegisterError::Unavailable("no broker".into()), t.now + MINUTE);
    let failure = RegisterError::Unavailable(format!("{}: no broker", partition(0)));
    assert_eq!(t.actions(), [Action::Subscribed(Err(failure)), Action::Closed]);
}

/// Closed as it subscribes, it doesn't tell how the subscribe went, even if a partition was refused already. A
/// partition still subscribing closes, unused, once it has subscribed.
#[test]
fn closed_as_it_subscribes_it_tells_nothing_of_the_subscribe() {
    let mut t = Parts::new(options(), 3, None);
    t.actions();
    t.consumer.on_subscribed(0, 1, 7);
    t.consumer.on_subscribe_failed(1, 1, refused(&partition(1), ServerError::AuthorizationError).0, t.now);
    t.consumer.close();
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 0, generation: 1 }]);
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
    t.consumer.on_subscribed(2, 1, 7);
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 2, generation: 1 }]);
    t.consumer.on_closed(2, 1, t.now);
    assert_eq!(t.actions(), []);
}

/// Each partition's consumer holds the receiver queue, or its share of what they all may hold if less, as Java's do
/// with `maxTotalReceiverQueueSizeAcrossPartitions`, though at least one message. A partition added later holds its
/// share over the new count, where Java's holds the whole receiver queue.
#[test]
fn each_partition_holds_its_share_of_the_receiver_queue() {
    let mut t = Parts::new(ConsumerOptions { receiver_queue_size: 30_000, ..options() }, 2, Some(MINUTE));
    t.actions();
    t.consumer.on_subscribed(0, 1, 7);
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(flows(&t.actions()), [(0, 25_000), (1, 25_000)]);
    t.look_up(Some(4));
    t.actions();
    t.consumer.on_subscribed(2, 1, 7);
    t.consumer.on_subscribed(3, 1, 7);
    assert_eq!(flows(&t.actions()), [(2, 12_500), (3, 12_500)]);

    for (partitions, total_queue_size, held) in [(1, 50_000, 30_000), (2, 10, 5), (2, 1, 1), (2, 0, 1)] {
        let options = ConsumerOptions { receiver_queue_size: 30_000, ..options() };
        let mut t = Parts::on(&[(TOPIC, partitions)], options, Partitioning { total_queue_size, ..PARTITIONING });
        t.actions();
        for segment in 0..u64::from(partitions) {
            t.consumer.on_subscribed(segment, 1, 7);
        }
        let expected: Vec<(u64, u32)> = (0..u64::from(partitions)).map(|segment| (segment, held)).collect();
        assert_eq!(flows(&t.actions()), expected, "{total_queue_size} over {partitions}");
    }
}

/// Receives take the partitions' messages in turn, one at a time. Each message's id carries its partition's index,
/// and its segment is the partition.
#[test]
fn receives_take_the_partitions_messages_in_turn() {
    let mut t = Parts::subscribed(options(), 3);
    for (segment, entry) in [(0, 0), (0, 1), (2, 0), (2, 1), (1, 0)] {
        t.deliver(segment, 1, entry);
    }
    assert_eq!(t.take_all(), [(0, 0, 0), (1, 1, 0), (2, 2, 0), (0, 0, 1), (2, 2, 1)]);
    t.deliver(1, 1, 1);
    t.deliver(0, 1, 2);
    assert_eq!(t.take_all(), [(0, 0, 2), (1, 1, 1)]);
}

/// Java `UnAckedTopicMessageRedeliveryTrackerTest.testRemoveTopicMessagesDoesNotMatchPrefixTopic`, where the messages
/// of `-partition-1` aren't those of `-partition-10`: acks, cumulative or not, go to the partition whose topic their id
/// names. As in Java's `MultiTopicsConsumerImpl.doAcknowledge`, an id that names no topic is refused, whatever its
/// partition, and so is one that names a topic the consumer doesn't have. A list with one such acknowledges nothing.
#[test]
fn acks_go_to_the_partition_their_id_names() {
    let mut t = Parts::subscribed(options(), 11);
    t.consumer.acknowledge(Some(&partition(1)), &id_of(1, 3), t.now).unwrap();
    t.consumer.acknowledge(Some(&partition(10)), &id_of(10, 4), t.now).unwrap();
    t.consumer.acknowledge_cumulative(Some(&partition(1)), &id_of(1, 5), t.now).unwrap();
    assert_eq!(acks(&t.actions()), [(1, vec![3]), (10, vec![4]), (1, vec![5])]);
    // The partitioned topic itself isn't one of its partitions.
    let others = [partition(11), format!("{TOPIC}-partition-01"), TOPIC.into(), "persistent://acme/sales/o".into()];
    let strays = others.map(|topic| (Some(topic.clone()), NotOwned::Topic(topic)));
    for (topic, refused) in strays.into_iter().chain([(None, NotOwned::Unnamed)]) {
        let (topic, id) = (topic.as_deref(), id_of(1, 3));
        assert_eq!(t.consumer.acknowledge(topic, &id, t.now), Err(refused.clone()));
        assert_eq!(t.consumer.acknowledge_cumulative(topic, &id, t.now), Err(refused.clone()));
        assert_eq!(t.consumer.negative_acknowledge(topic, &id, t.now), Err(refused.clone()));
        let list = [(Some(partition(2).into()), id_of(2, 5)), (topic.map(Into::into), id)];
        assert_eq!(t.consumer.acknowledge_list(&list, t.now), Err(refused));
    }
    assert_eq!(t.actions(), []);
    let list = [(Some(partition(2).into()), id_of(2, 5)), (Some(partition(3).into()), id_of(3, 6))];
    t.consumer.acknowledge_list(&list, t.now).unwrap();
    assert_eq!(acks(&t.actions()), [(2, vec![5]), (3, vec![6])]);
}

/// Java `PartitionedProducerConsumerTest.testMessageIdForSubscribeToSinglePartition`: a consumer on a partition, a
/// topic that isn't partitioned, gets ids with the partition's index, as the broker stamps them, and acknowledges them
/// on its segment 0.
#[test]
fn a_consumer_on_a_partition_acknowledges_its_ids_on_segment_0() {
    let topic = partition(2);
    let mut consumer = ClassicConsumer::new(options(), vec![(topic.clone(), 0)], PARTITIONING, Instant::now());
    let actions: Vec<Action> = std::iter::from_fn(|| consumer.poll_action()).collect();
    assert_eq!(actions, [Action::Connect { segment: 0, generation: 1, topic }]);
    consumer.on_subscribed(0, 1, 7);
    let (message, section) = single(3);
    let id = MessageIdData { ledgerId: 10, entryId: 3, partition: Some(2), ..Default::default() };
    consumer.on_message(0, 1, &CommandMessage { message_id: id.into(), ..message }, &section);
    let received = consumer.next_message().unwrap();
    assert_eq!((received.id.segment_id, received.id.entry), (0, id_of(2, 3)));
    while consumer.poll_action().is_some() {}
    consumer.acknowledge(Some(&partition(2)), &received.id.entry, Instant::now()).unwrap();
    let actions: Vec<Action> = std::iter::from_fn(|| consumer.poll_action()).collect();
    assert_eq!(acks(&actions), [(0, vec![3])]);
}

/// A negative ack goes to its message's partition, which asks for it again; asking for everything again asks every
/// partition.
#[test]
fn negative_acks_go_to_their_partition_and_redeliveries_to_all() {
    let shared = ConsumerOptions { sub_type: SubType::Shared, ..options() };
    let mut t = Parts::subscribed(shared, 3);
    t.deliver(1, 1, 0);
    assert_eq!(t.take_all(), [(1, 1, 0)]);
    t.consumer.negative_acknowledge(Some(&partition(1)), &id_of(1, 0), t.now).unwrap();
    t.advance(Duration::from_secs(60));
    assert_eq!(sent_on(&t.actions(), Type::REDELIVER_UNACKNOWLEDGED_MESSAGES), [1]);
    t.consumer.redeliver_unacknowledged();
    assert_eq!(sent_on(&t.actions(), Type::REDELIVER_UNACKNOWLEDGED_MESSAGES), [0, 1, 2]);
}

/// Java `UnAckedTopicMessageRedeliveryTrackerTest.testRemoveTopicMessagesDoesNotMatchPrefixTopic`: a seek of
/// `-partition-1` forgets the ack timeouts there, and leaves those of `-partition-10`, whose message comes
/// again once its time is up. Each partition keeps its own.
#[test]
fn a_seek_of_a_partition_leaves_the_ack_timeouts_of_the_others() {
    let options = ConsumerOptions {
        sub_type: SubType::Shared,
        ack_timeout: Duration::from_secs(1),
        ack_timeout_tick: Duration::from_millis(100),
        ..options()
    };
    let mut t = Parts::subscribed(options, 11);
    t.deliver(1, 1, 0);
    t.deliver(10, 1, 0);
    assert_eq!(t.take_all().len(), 2);
    t.consumer.seek(Some(&partition(1)), SeekTo::Message(id_of(1, 0)), t.now).unwrap();
    assert_eq!(asked(&t.actions(), seek), [1]);
    t.consumer.on_answer(1, 1, Answer::Sought(Ok(())), t.now);
    assert_eq!(t.actions().last(), Some(&Action::Sought(Ok(()))));
    // The first tick after a message is taken starts its timeout.
    for _ in 0..12 {
        t.advance(Duration::from_millis(100));
    }
    assert_eq!(sent_on(&t.actions(), Type::REDELIVER_UNACKNOWLEDGED_MESSAGES), [10]);
}

/// No Java or Go test: on a partitioned Failover subscription, each partition keeps its own ack timeout. Once a
/// message's passes, its partition asks for everything it delivered again, in order; the other partitions keep theirs,
/// where Java's consumer asks every partition.
#[test]
fn on_failover_the_ack_timeout_brings_back_its_partitions_messages() {
    let options = ConsumerOptions {
        sub_type: SubType::Failover,
        ack_timeout: Duration::from_secs(1),
        ack_timeout_tick: Duration::from_millis(100),
        ..options()
    };
    let mut t = Parts::subscribed(options, 2);
    t.deliver(0, 1, 0);
    assert_eq!(t.take_all().len(), 1);
    let mut redelivered = Vec::new();
    for tick in 0..20 {
        if tick == 5 {
            t.deliver(1, 1, 0);
            assert_eq!(t.take_all().len(), 1);
        }
        t.advance(Duration::from_millis(100));
        redelivered.extend(sent_on(&t.actions(), Type::REDELIVER_UNACKNOWLEDGED_MESSAGES));
        if tick == 10 {
            assert_eq!(redelivered, [0]);
        }
    }
    assert_eq!(redelivered, [0, 1]);
}

/// Java `MultiTopicsConsumerImpl.seekAsync`: a seek to a publish time, or to the earliest or the latest position,
/// moves every partition's subscription, and ends once they all have answered, failing as the first that failed.
/// Another is refused meanwhile. An earliest or a latest position that names a partition moves that one alone.
#[test]
fn a_seek_by_time_moves_every_partition() {
    let mut t = Parts::subscribed(options(), 3);
    t.consumer.seek(None, SeekTo::PublishTime(5), t.now).unwrap();
    assert_eq!(asked(&t.actions(), seek), [0, 1, 2]);
    assert_eq!(t.consumer.seek(None, SeekTo::PublishTime(5), t.now), Err(SeekError::InProgress));
    t.consumer.on_answer(0, 1, Answer::Sought(Ok(())), t.now);
    let refused = RegisterError::Server { error: ServerError::UnknownError, message: "no".into() };
    t.consumer.on_answer(1, 1, Answer::Sought(Err(refused.clone())), t.now);
    assert!(!t.actions().iter().any(|action| matches!(action, Action::Sought(_))));
    t.consumer.on_answer(2, 1, Answer::Sought(Ok(())), t.now);
    assert_eq!(t.actions().last(), Some(&Action::Sought(Err(SeekError::Failed(refused)))));

    for to in [EntryId::EARLIEST, EntryId::LATEST] {
        t.consumer.seek(None, SeekTo::Message(to), t.now).unwrap();
        assert_eq!(asked(&t.actions(), seek), [0, 1, 2]);
        for segment in 0..3 {
            t.consumer.on_answer(segment, 1, Answer::Sought(Ok(())), t.now);
        }
        assert_eq!(t.actions().last(), Some(&Action::Sought(Ok(()))));

        t.consumer.seek(Some(&partition(1)), SeekTo::Message(to), t.now).unwrap();
        assert_eq!(asked(&t.actions(), seek), [1]);
        t.consumer.on_answer(1, 1, Answer::Sought(Ok(())), t.now);
        assert_eq!(t.actions().last(), Some(&Action::Sought(Ok(()))));
    }
}

/// Java `MultiTopicsConsumerImpl.seekAsync`, with master's `MultiTopicsConsumerImplTest`
/// `testSelectiveSeekKeepsMessagesOfSkippedPartition` and `testSelectiveSeekRefillsOnlySoughtPartition`: a seek to a
/// message moves its partition's subscription alone. The messages it has in of that partition go, and their permits
/// are granted there again; the other partitions keep their messages and their permits. An id that names no topic is
/// refused, as Java refuses one whose "owner topic is null", and so is one that names a topic the consumer doesn't
/// have.
#[test]
fn a_seek_to_a_message_moves_its_partition() {
    let mut t = Parts::subscribed(options(), 3);
    t.deliver(0, 1, 0);
    t.deliver(1, 1, 0);
    t.deliver(1, 1, 1);
    t.consumer.seek(Some(&partition(1)), SeekTo::Message(id_of(1, 3)), t.now).unwrap();
    assert_eq!(asked(&t.actions(), seek), [1]);
    t.consumer.on_answer(1, 1, Answer::Sought(Ok(())), t.now);
    let actions = t.actions();
    assert_eq!(actions.last(), Some(&Action::Sought(Ok(()))));
    assert_eq!(flows(&actions), [(1, 2)]);
    assert_eq!(t.take_all(), [(0, 0, 0)]);
    for (topic, refused) in [(None, NotOwned::Unnamed), (Some(partition(3)), NotOwned::Topic(partition(3)))] {
        let seek = t.consumer.seek(topic.as_deref(), SeekTo::Message(id_of(1, 3)), t.now);
        assert_eq!(seek, Err(SeekError::NotOwned(refused)));
    }
    assert_eq!(t.actions(), []);
}

/// Java `MultiTopicsConsumerImpl.unsubscribeAsync`: an unsubscribe removes the subscription on every partition, and
/// ends once they all have answered, before the consumer closes. Partitions added meanwhile aren't subscribed. Unlike
/// Java's, it is refused at once while a partition isn't subscribed; and if the broker refuses it on some partitions,
/// it fails as the first refusal and the consumer goes on with those, where Java's turns `Failed`. The other
/// partitions are closed, and refuse a seek to one of their messages. Once closed, the consumer refuses a seek.
#[test]
fn an_unsubscribe_removes_the_subscription_on_every_partition() {
    let mut t = Parts::new(options(), 3, Some(MINUTE)).subscribe();
    t.advance(MINUTE);
    assert_eq!(t.consumer.poll_partition_lookup().as_deref(), Some(TOPIC));
    t.consumer.on_disconnected(2, 1, t.now);
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::NotSubscribed));
    t.advance(Duration::from_millis(200));
    t.actions();
    t.consumer.on_subscribed(2, 2, 7);
    t.actions();
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    let unsubscribes = (0..3).map(|segment| Action::Ask {
        segment,
        generation: if segment == 2 { 2 } else { 1 },
        ask: Ask::Unsubscribe,
    });
    assert_eq!(t.actions(), unsubscribes.collect::<Vec<_>>());
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::Closed));
    t.consumer.on_partition_count(TOPIC, Some(4), t.now);
    assert_eq!(t.actions(), []);
    t.consumer.on_answer(0, 1, Answer::Unsubscribed(Ok(())), t.now);
    let refused = RegisterError::Server { error: ServerError::MetadataError, message: "other consumers".into() };
    t.consumer.on_answer(1, 1, Answer::Unsubscribed(Err(refused.clone())), t.now);
    assert_eq!(t.actions(), []);
    t.consumer.on_answer(2, 2, Answer::Unsubscribed(Ok(())), t.now);
    assert_eq!(t.actions(), [Action::Unsubscribed(Err(UnsubscribeError::Failed(refused)))]);
    assert!(!t.consumer.is_closed());
    // It goes on with partition 1 alone.
    let seek = t.consumer.seek(Some(&partition(0)), SeekTo::Message(id_of(0, 3)), t.now);
    assert_eq!(seek, Err(SeekError::Closed));
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    assert_eq!(t.actions(), [Action::Ask { segment: 1, generation: 1, ask: Ask::Unsubscribe }]);
    t.consumer.on_answer(1, 1, Answer::Unsubscribed(Ok(())), t.now);
    assert_eq!(t.actions(), [Action::Unsubscribed(Ok(())), Action::Closed]);
    assert!(t.consumer.is_closed());
    assert_eq!(t.consumer.seek(None, SeekTo::PublishTime(5), t.now), Err(SeekError::Closed));
}

/// Java `MultiTopicsConsumerImpl.getLastMessageIdsAsync`, and Go `TestPartitionConsumerGetLastMessageIDs`: a call asks
/// for the last message id of every partition, and completes once they are all in, in the partitions' order, whichever
/// comes first. Two calls at a time get each their own.
#[test]
fn the_last_message_ids_come_from_every_partition() {
    let mut t = Parts::subscribed(options(), 3);
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(0));
    assert_eq!(t.actions(), [last_id(0, 1, 0), last_id(1, 1, 0), last_id(2, 1, 0)]);
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(1));
    assert_eq!(t.actions(), [last_id(0, 1, 1), last_id(1, 1, 1), last_id(2, 1, 1)]);
    for (partition, call, entry) in [(2, 0, 2), (0, 1, 10), (1, 0, 1), (2, 1, 12)] {
        let answer = Answer::LastMessageId { call, id: Ok(id_of(partition, entry)) };
        t.consumer.on_answer(partition as u64, 1, answer, t.now);
        assert_eq!(t.actions(), []);
    }
    for (partition, call, entry) in [(0, 0, 0), (1, 1, 11)] {
        let answer = Answer::LastMessageId { call, id: Ok(id_of(partition, entry)) };
        t.consumer.on_answer(partition as u64, 1, answer, t.now);
        let first = entry - i64::from(partition);
        let ids = (0..3).map(|partition| named(id_of(partition, first + i64::from(partition)))).collect();
        assert_eq!(t.actions(), [Action::LastMessageIds { call, ids: Ok(ids) }]);
    }
    assert_eq!(t.consumer.poll_timeout(), None);
    // Where no message is left, the position before them has no batch index, though a 5.0 broker gives one to a
    // compacted topic's. A message's index stays.
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(2));
    t.actions();
    let none = |partition, batch_index| EntryId { ledger_id: -1, entry_id: -1, partition, batch_index, batch_size: 0 };
    let first = EntryId { batch_index: 0, ..id_of(2, 4) };
    for (partition, id) in [(0, none(0, 0)), (1, none(1, -1)), (2, first)] {
        t.consumer.on_answer(partition as u64, 1, Answer::LastMessageId { call: 2, id: Ok(id) }, t.now);
    }
    let ids = [none(0, -1), none(1, -1), first].map(named).into();
    assert_eq!(t.actions(), [Action::LastMessageIds { call: 2, ids: Ok(ids) }]);
}

/// A partition that isn't subscribed is asked once it is again, as Java's consumer waits for its connection. A
/// partition added since the call isn't asked, and the call goes on if it gets no consumer.
#[test]
fn the_last_message_ids_wait_for_the_partitions_to_subscribe_again() {
    let mut t = Parts::new(options(), 2, Some(MINUTE)).subscribe();
    t.advance(MINUTE);
    assert_eq!(t.consumer.poll_partition_lookup().as_deref(), Some(TOPIC));
    t.consumer.on_disconnected(1, 1, t.now);
    let deadline = t.now + Duration::from_secs(1);
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(0));
    assert_eq!(t.actions(), [last_id(0, 1, 0)]);
    t.consumer.on_answer(0, 1, Answer::LastMessageId { call: 0, id: Ok(id_of(0, 5)) }, t.now);
    t.consumer.on_partition_count(TOPIC, Some(4), t.now);
    t.actions();
    t.consumer.on_subscribed(2, 1, 7);
    let refused = RegisterError::Server { error: ServerError::AuthorizationError, message: "no".into() };
    t.consumer.on_subscribe_failed(3, 1, refused, t.now);
    assert!(asked(&t.actions(), |_| true).is_empty());
    t.advance(Duration::from_millis(200));
    t.actions();
    assert_eq!(t.consumer.poll_timeout(), Some(deadline));
    t.consumer.on_subscribed(1, 2, 7);
    let actions = t.actions();
    assert_eq!((flows(&actions), actions.last()), (vec![(1, 4)], Some(&last_id(1, 2, 0))));
    t.consumer.on_answer(1, 2, Answer::LastMessageId { call: 0, id: Ok(id_of(1, 6)) }, t.now);
    let ids = [id_of(0, 5), id_of(1, 6)].map(named).into();
    assert_eq!(t.actions(), [Action::LastMessageIds { call: 0, ids: Ok(ids) }]);
}

/// A call for the last message ids fails as the first partition that fails, and what comes for it later is ignored:
/// when the broker refuses one, or its connection goes first; at the operation timeout, which a request that runs out
/// of time reaches too; and, as Java's fails with `AlreadyClosedException`, when the consumer is closed, or a
/// partition's is.
#[test]
fn the_last_message_ids_fail_as_the_first_that_fails() {
    let called = || {
        let mut t = Parts::subscribed(options(), 2);
        assert_eq!((t.consumer.last_message_ids(t.now), t.consumer.last_message_ids(t.now)), (Ok(0), Ok(1)));
        t.actions();
        t
    };
    let failed = |call, error| Action::LastMessageIds { call, ids: Err(error) };
    let answer = |call, id| Answer::LastMessageId { call, id };

    let mut t = called();
    let refused = RegisterError::Server { error: ServerError::MetadataError, message: "no".into() };
    t.consumer.on_answer(1, 1, answer(0, Err(refused.clone())), t.now);
    assert_eq!(t.actions(), [failed(0, LastMessageIdsError::Failed(refused))]);
    t.consumer.on_answer(0, 1, answer(0, Ok(id_of(0, 5))), t.now);
    assert_eq!(t.actions(), []);
    // The other call goes on, until its time is up.
    let gone = RegisterError::Unavailable("timed out".into());
    t.consumer.on_answer(0, 1, answer(1, Err(gone)), t.now + Duration::from_secs(1));
    assert_eq!(t.actions(), [failed(1, LastMessageIdsError::Timeout)]);

    let mut t = called();
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + Duration::from_secs(1)));
    t.advance(Duration::from_millis(999));
    assert_eq!(t.actions(), []);
    t.advance(Duration::from_millis(1));
    assert_eq!(t.actions(), [failed(0, LastMessageIdsError::Timeout), failed(1, LastMessageIdsError::Timeout)]);

    // Partition 1's topic is deleted: the call that has its id already goes on.
    let mut t = called();
    t.consumer.on_answer(1, 1, answer(0, Ok(id_of(1, 6))), t.now);
    t.consumer.on_disconnected(1, 1, t.now);
    t.advance(Duration::from_millis(200));
    t.actions();
    let deleted = RegisterError::Server { error: ServerError::TopicNotFound, message: "deleted".into() };
    t.consumer.on_subscribe_failed(1, 2, deleted, t.now);
    assert_eq!(t.actions(), [failed(1, LastMessageIdsError::Closed)]);
    assert_eq!(t.consumer.last_message_ids(t.now), Err(LastMessageIdsError::Closed));
    t.consumer.close();
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 0, generation: 1 }]);
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), [failed(0, LastMessageIdsError::Closed), Action::Closed]);
}

/// Failover's active consumer is the broker's choice for each partition: the news of each goes to the application
/// with the partition's name and index.
#[test]
fn passes_on_the_news_of_each_partitions_active_consumer() {
    let failover = ConsumerOptions { sub_type: SubType::Failover, ..options() };
    let mut t = Parts::subscribed(failover, 3);
    t.consumer.on_active_consumer_change(2, 1, true);
    t.consumer.on_active_consumer_change(0, 1, false);
    let news = [
        Action::ActiveConsumerChange { topic: partition(2), partition: 2, active: true },
        Action::ActiveConsumerChange { topic: partition(0), partition: 0, active: false },
    ];
    assert_eq!(t.actions(), news);
}

/// Java `PartitionedProducerConsumerTest.testAutoUpdatePartitionsForProducerConsumer`: every interval, it asks for
/// the partition count, one lookup at a time, and subscribes on the partitions added since. They wait for each other
/// before they ask for messages, and the subscribe isn't told again. A failed lookup, and a count that shrank, change
/// nothing.
#[test]
fn subscribes_on_the_partitions_added_since() {
    let mut t = Parts::new(options(), 2, Some(MINUTE));
    t.actions();
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + MINUTE));
    t.advance(MINUTE);
    // Not before it has subscribed.
    assert_eq!(t.consumer.poll_partition_lookup(), None);
    t.consumer.on_subscribed(0, 1, 7);
    t.consumer.on_subscribed(1, 1, 7);
    t.actions();
    t.advance(MINUTE);
    assert_eq!(t.consumer.poll_partition_lookup(), Some(TOPIC.into()));
    assert_eq!(t.consumer.poll_partition_lookup(), None);
    t.advance(MINUTE);
    assert_eq!(t.consumer.poll_partition_lookup(), None, "one lookup at a time");
    t.consumer.on_partition_count(TOPIC, None, t.now);
    t.look_up(Some(1));
    assert_eq!(t.actions(), []);
    t.look_up(Some(4));
    let connects: Vec<Action> =
        (2..4).map(|segment| Action::Connect { segment, generation: 1, topic: partition(segment) }).collect();
    assert_eq!(t.actions(), connects);
    t.consumer.on_subscribed(3, 1, 7);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(2, 1, 7);
    let actions = t.actions();
    assert_eq!((actions.len(), flows(&actions)), (2, vec![(2, 4), (3, 4)]));
    t.deliver(3, 1, 0);
    assert_eq!(t.take_all(), [(3, 3, 0)]);
    t.consumer.acknowledge(Some(&partition(3)), &id_of(3, 0), t.now).unwrap();
    assert_eq!(acks(&t.actions()), [(3, vec![0])]);
}

/// Java `MultiTopicsConsumerImpl`'s partition updates: a partition added later whose subscribe fails for good gets no
/// consumer, which is for the log, and the consumer goes on with the others.
#[test]
fn a_partition_added_later_that_fails_gets_no_consumer() {
    let mut t = Parts::new(options(), 1, Some(MINUTE)).subscribe();
    t.look_up(Some(3));
    t.actions();
    let (no, told) = refused(&partition(1), ServerError::AuthorizationError);
    t.consumer.on_subscribe_failed(1, 1, no, t.now);
    assert_eq!(t.actions(), [Action::Refused(told)]);
    t.consumer.on_subscribed(2, 1, 7);
    assert_eq!(flows(&t.actions()), [(2, 4)]);
    assert!(!t.consumer.is_closed());
    t.consumer.close();
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions().last(), Some(&Action::CloseConsumer { segment: 2, generation: 1 }));
    t.consumer.on_closed(2, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}

// A reader of a partitioned topic.

impl Parts {
    /// A reader on `partitions` partitions of [`TOPIC`], which starts at the latest position of each, after its entry
    /// 9.
    fn reading_from_the_latest(start_inclusive: bool, partitions: u32) -> Self {
        let mut t = Self::new(reading_from(EntryId::LATEST, start_inclusive), partitions, None).subscribe();
        for segment in 0..partitions.into() {
            t.consumer.on_answer(segment, 1, Answer::Position(Ok(id(9))), t.now);
        }
        t.actions();
        t
    }

    /// The broker answers a call for the last message ids with `last`, one for each partition.
    fn told_the_last_ids(&mut self, last: &[EntryId]) {
        let call = self.consumer.last_message_ids(self.now).unwrap();
        for (segment, last) in (0..).zip(last) {
            self.consumer.on_answer(segment, 1, Answer::LastMessageId { call, id: Ok(*last) }, self.now);
        }
        self.actions();
    }
}

/// Java `NonDurableSubscriptionTest.testFlowCountForMultiTopics`: a reader of several partitions subscribes on each,
/// from where it starts, and asks each for messages once, as soon as the brokers told it where that is on them all.
#[test]
fn a_reader_asks_for_messages_once_on_each_partition() {
    let mut t = Parts::new(reading_from(EntryId::LATEST, false), 5, None);
    t.actions();
    for segment in 0..5 {
        let subscribe = t.consumer.subscribe_command(segment, 7).unwrap().subscribe;
        assert_eq!(subscribe.durable, Some(false));
        assert_eq!(EntryId::from_proto(&subscribe.start_message_id), EntryId::LATEST);
        t.consumer.on_subscribed(segment, 1, 7);
    }
    assert_eq!(asked(&t.actions(), |ask| *ask == Ask::Position), [0, 1, 2, 3, 4]);
    for segment in 0..5 {
        assert_eq!(t.actions(), []);
        t.consumer.on_answer(segment, 1, Answer::Position(Ok(id(9))), t.now);
    }
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert_eq!((actions.len(), flows(&actions)), (6, (0..5).map(|segment| (segment, 4)).collect()));
    t.advance(MINUTE);
    assert_eq!(t.actions(), []);
}

/// Java's `MultiTopicsConsumerImpl.hasMessageAvailableAsync`: a reader has a message to read as long as one of its
/// partitions has one after its place there.
#[test]
fn a_reader_has_a_message_as_long_as_a_partition_does() {
    let mut t = Parts::subscribed(reading_from(EntryId::EARLIEST, false), 3);
    t.told_the_last_ids(&[id_of(0, 1), EntryId::EARLIEST, id_of(2, 0)]);
    for (segment, entry, has) in [(2, 0, true), (0, 0, true), (0, 1, false)] {
        assert!(t.consumer.has_message());
        t.deliver(segment, 1, entry);
        assert_eq!(t.take_all(), [(segment as i64, segment as i32, entry as i64)]);
        assert_eq!(t.consumer.has_message(), has, "after {entry} of {segment}");
    }
}

/// Java `MultiTopicsReaderTest`'s `testReadMessageWithoutBatchingWithMessageInclusive` and
/// `testReadMessageWithBatchingWithMessageInclusive`: an inclusive reader at the latest position starts with the last
/// message of each partition that has one, where it took none since. It seeks to them all at once, as one seek, each on
/// its partition.
#[test]
fn an_inclusive_reader_starts_with_the_last_message_of_each_partition() {
    let last = [id_of(0, 9), EntryId::EARLIEST, id_of(2, 4), id_of(3, 10)];
    let mut t = Parts::reading_from_the_latest(false, 4);
    t.told_the_last_ids(&last);
    assert_eq!(t.consumer.last_messages_to_read(), []);

    let mut t = Parts::reading_from_the_latest(true, 4);
    t.deliver(3, 1, 10);
    assert_eq!(t.take_all(), [(3, 3, 10)]);
    t.told_the_last_ids(&last);
    let to_read = t.consumer.last_messages_to_read();
    assert_eq!(to_read, [0, 2].map(|segment| (segment, SeekTo::Message(last[segment as usize]))));
    assert!(!t.consumer.has_message());
    t.consumer.seek_each(to_read.clone(), t.now).unwrap();
    let sought = t.actions().into_iter().map(|action| match action {
        Action::Ask { segment, ask: Ask::Seek(command), .. } => (segment, command.seek.message_id.entryId),
        other => panic!("not a seek: {other:?}"),
    });
    assert_eq!(sought.collect::<Vec<_>>(), [(0, 9), (2, 4)]);
    assert_eq!(t.consumer.seek_each(to_read, t.now), Err(SeekError::InProgress));
    t.consumer.on_answer(0, 1, Answer::Sought(Ok(())), t.now);
    assert!(!t.actions().contains(&Action::Sought(Ok(()))));
    t.consumer.on_answer(2, 1, Answer::Sought(Ok(())), t.now);
    assert_eq!(t.actions().last(), Some(&Action::Sought(Ok(()))));
    assert_eq!((t.consumer.has_message(), t.consumer.last_messages_to_read()), (true, vec![]));
    t.deliver(0, 1, 9);
    t.deliver(2, 1, 4);
    assert_eq!(t.take_all(), [(0, 0, 9), (2, 2, 4)]);
    assert!(!t.consumer.has_message());
}

/// Java's `MultiTopicsConsumerImpl`, whose readers pass their start on to the partitions added later: such a partition
/// is read from where the reader started, some time back from then, wherever it was moved since.
#[test]
fn a_partition_added_later_is_read_from_the_readers_start() {
    let options = ConsumerOptions { reader_start: Some(ReaderStart::Ago { seconds: 7200 }), ..options() };
    let mut t = Parts::new(options, 1, Some(MINUTE)).subscribe();
    t.consumer.on_answer(0, 1, Answer::Position(Ok(id(4))), t.now);
    t.consumer.seek(None, SeekTo::Message(EntryId::EARLIEST), t.now).unwrap();
    t.consumer.on_answer(0, 1, Answer::Sought(Ok(())), t.now);
    t.look_up(Some(2));
    let connect = Action::Connect { segment: 1, generation: 1, topic: partition(1) };
    assert_eq!(t.actions().last(), Some(&connect));
    let start = |segment| {
        let subscribe = t.consumer.subscribe_command(segment, 7).unwrap().subscribe;
        (EntryId::from_proto(&subscribe.start_message_id), subscribe.start_message_rollback_duration_sec)
    };
    assert_eq!([start(0), start(1)], [(EntryId::EARLIEST, None), (EntryId::EARLIEST, Some(7200))]);
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(asked(&t.actions(), |ask| *ask == Ask::Position), [1]);
    t.consumer.on_answer(1, 1, Answer::Position(Ok(id(2))), t.now);
    assert_eq!(flows(&t.actions()), [(1, 4)]);
}

// Several topics.

const RETURNS: &str = "persistent://acme/sales/returns";
const INVOICES: &str = "persistent://acme/billing/invoices";

/// A consumer subscribed on [`RETURNS`], its segment 0, on two partitions of [`TOPIC`], its segments 1 and 2, and on
/// [`INVOICES`], its segment 3.
fn several(options: ConsumerOptions) -> Parts {
    Parts::on(&[(RETURNS, 0), (TOPIC, 2), (INVOICES, 0)], options, PARTITIONING).subscribe()
}

impl Parts {
    /// Every message in: the topic that each names, and its entry.
    fn take_named(&mut self) -> Vec<(String, i64)> {
        let taken = std::iter::from_fn(|| self.consumer.next_message());
        taken.map(|message| (message.entry.topic.to_string(), message.id.entry.entry_id)).collect()
    }

    /// The topics whose partition count it asks for.
    fn lookups(&mut self) -> Vec<String> {
        std::iter::from_fn(|| self.consumer.poll_partition_lookup()).collect()
    }
}

/// Java `TopicsConsumerImplTest.testDifferentTopicsNameSubscribe` and `testGetConsumersAndGetTopics`, and master's
/// `ConsumerQueuePermitCompatibilityTest.testMultiTopicInitialPermitsReconnectAndSeek`: on several topics, it
/// subscribes on each, and on every partition of a partitioned one, all at once. Once they all have subscribed, it asks
/// each for its receiver queue, which only the partitions of a topic share. One that subscribes again, or whose
/// subscription moved, grants it once.
#[test]
fn subscribes_on_every_topic_and_asks_for_messages_once_all_did() {
    let options = ConsumerOptions { receiver_queue_size: 30_000, ..options() };
    let mut t = Parts::on(&[(RETURNS, 0), (TOPIC, 2), (INVOICES, 0)], options, PARTITIONING);
    let topics = [RETURNS.into(), partition(0), partition(1), INVOICES.into()];
    let connects = (0..).zip(topics).map(|(segment, topic)| Action::Connect { segment, generation: 1, topic });
    assert_eq!(t.actions(), connects.collect::<Vec<_>>());
    for segment in [3, 0, 2] {
        t.consumer.on_subscribed(segment, 1, 7);
    }
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(1, 1, 7);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert_eq!(flows(&actions), [(0, 30_000), (1, 25_000), (2, 25_000), (3, 30_000)]);
    t.reconnect(3, 1);
    assert_eq!(flows(&t.actions()), [(3, 30_000)]);
    // The broker closes the consumer, moves the subscription, and takes the consumer again.
    t.consumer.seek(Some(RETURNS), SeekTo::Message(EntryId::EARLIEST), t.now).unwrap();
    t.actions();
    t.consumer.on_disconnected(0, 1, t.now);
    t.consumer.on_answer(0, 1, Answer::Sought(Ok(())), t.now);
    assert_eq!(t.actions(), [Action::Sought(Ok(()))]);
    t.advance(Duration::from_millis(200));
    t.actions();
    t.consumer.on_subscribed(0, 2, 7);
    assert_eq!(flows(&t.actions()), [(0, 30_000)]);
}

/// Java `MultiTopicsConsumerTest.testShouldMaintainOrderForIndividualTopicInMultiTopicsConsumer`, and Go
/// `TestMultiTopicConsumerReceive`: receives take a message of each topic and partition in turn, and each one's in
/// order. Each names its topic.
#[test]
fn receives_take_the_topics_messages_in_turn() {
    let mut t = several(options());
    for (segment, entry) in [(3, 0), (3, 1), (0, 0), (2, 0), (2, 1), (0, 1), (3, 2)] {
        t.deliver(segment, 1, entry);
    }
    let (returns, orders, invoices) = (RETURNS.to_string(), partition(1), INVOICES.to_string());
    let turn = |entry| [&returns, &orders, &invoices].map(|topic| (topic.clone(), entry));
    let expected: Vec<_> = turn(0).into_iter().chain(turn(1)).chain([(invoices.clone(), 2)]).collect();
    assert_eq!(t.take_named(), expected);
}

/// No Java or Go test: the consumer of each topic has deadlines of its own, for its acks that wait to go out together,
/// its negative acks, and its next subscribe once its connection is gone. The next one is the earliest of them all, and
/// as it passes only the topics that it is up for do anything.
#[test]
fn each_topic_has_its_own_deadlines() {
    let ms = Duration::from_millis;
    let options =
        ConsumerOptions { sub_type: SubType::Shared, ack_group_time: ms(50), negative_ack_delay: ms(300), ..options() };
    let mut t = several(options);
    let start = t.now;
    t.consumer.negative_acknowledge(Some(RETURNS), &id(0), t.now).unwrap();
    t.consumer.on_disconnected(1, 1, t.now);
    t.consumer.negative_acknowledge(Some(&partition(1)), &id(0), t.now).unwrap();
    t.consumer.acknowledge(Some(INVOICES), &id(0), t.now).unwrap();
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], Some(start + ms(50))));
    t.advance(ms(50));
    let actions = t.actions();
    assert_eq!((actions.len(), acks(&actions)), (1, vec![(3, vec![0])]));
    // 100 ms, give or take 5%.
    let retry = t.consumer.poll_timeout().unwrap();
    assert!((ms(95)..=ms(105)).contains(&(retry - start)));
    t.advance(retry - t.now);
    assert_eq!(t.actions(), [Action::Connect { segment: 1, generation: 2, topic: partition(0) }]);
    // An ack outdates the negative one, whose deadline was later.
    t.consumer.acknowledge(Some(&partition(1)), &id(0), t.now).unwrap();
    assert_eq!(t.consumer.poll_timeout(), Some(retry + ms(50)));
    t.advance(ms(50));
    assert_eq!(acks(&t.actions()), [(2, vec![0])]);
    assert_eq!(t.consumer.poll_timeout(), Some(start + ms(300)));
    // Several can have passed.
    t.consumer.negative_acknowledge(Some(INVOICES), &id(1), t.now).unwrap();
    t.advance(MINUTE);
    assert_eq!(sent_on(&t.actions(), Type::REDELIVER_UNACKNOWLEDGED_MESSAGES), [0, 3]);
    assert_eq!(t.consumer.poll_timeout(), None);
}

/// Java `ConsumerAckListTest.testAckMessageInAnotherTopic`, `MultiTopicsConsumerTest.testAcknowledgeWrongMessageId` and
/// `MultiTopicsConsumerImplTest.testBatchAcknowledgeRemovesOnlyAckedMessageIdsFromTracker`, and Go
/// `TestMultiTopicAckIDList`: the acks of a list go each to the topic that its id names. An id that names none is
/// refused, though it is of a topic of the consumer's, and so is one that names a topic it doesn't have, whose list
/// acknowledges nothing.
#[test]
fn acks_go_to_the_topic_their_id_names() {
    let mut t = several(options());
    let list =
        [(Some(INVOICES.into()), id(3)), (Some(partition(0).into()), id_of(0, 4)), (Some(RETURNS.into()), id(5))];
    t.consumer.acknowledge_list(&list, t.now).unwrap();
    assert_eq!(acks(&t.actions()), [(3, vec![3]), (1, vec![4]), (0, vec![5])]);
    // The partitioned topic itself isn't one of its partitions.
    for (stray, refused) in [(None, NotOwned::Unnamed), (Some(TOPIC), NotOwned::Topic(TOPIC.into()))] {
        assert_eq!(t.consumer.acknowledge(stray, &id(6), t.now), Err(refused.clone()));
        assert_eq!(t.consumer.acknowledge_cumulative(stray, &id(6), t.now), Err(refused.clone()));
        assert_eq!(t.consumer.negative_acknowledge(stray, &id(6), t.now), Err(refused.clone()));
        let list = [(Some(RETURNS.into()), id(6)), (stray.map(Into::into), id(6))];
        assert_eq!(t.consumer.acknowledge_list(&list, t.now), Err(refused.clone()));
        let seek = t.consumer.seek(stray, SeekTo::Message(id(6)), t.now);
        assert_eq!(seek, Err(SeekError::NotOwned(refused)));
    }
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], None));
    // Two topics, neither partitioned, are several too.
    let mut t = Parts::on(&[(RETURNS, 0), (INVOICES, 0)], options(), PARTITIONING).subscribe();
    assert_eq!(t.consumer.acknowledge(None, &id(6), t.now), Err(NotOwned::Unnamed));
}

/// Master's Java `MultiTopicsConsumerImplTest.testSelectiveSeekKeepsMessagesOfSkippedPartition`, for topics, and
/// `SubscriptionSeekTest.testSeekByFunctionAndMultiTopic`: a seek to a message moves its topic alone, one to a publish
/// time all of them. The messages taken before are outdated where the subscription moved, and nowhere else: neither
/// where the broker refused to move it.
#[test]
fn a_seek_outdates_the_messages_of_the_topics_it_moves() {
    let mut t = several(options());
    t.deliver(0, 1, 0);
    t.deliver(1, 1, 0);
    let before = [t.consumer.next_message().unwrap(), t.consumer.next_message().unwrap()];
    let outdated = |t: &Parts| before.each_ref().map(|message| t.consumer.is_outdated(message));
    let no = RegisterError::Server { error: ServerError::UnknownError, message: "no".into() };
    for (answer, expected) in [(Err(no.clone()), [false, false]), (Ok(()), [false, true])] {
        t.consumer.seek(Some(&partition(0)), SeekTo::Message(id_of(0, 3)), t.now).unwrap();
        assert_eq!(asked(&t.actions(), seek), [1]);
        assert_eq!(outdated(&t), [false, false]);
        t.consumer.on_answer(1, 1, Answer::Sought(answer), t.now);
        assert_eq!(outdated(&t), expected);
    }
    t.deliver(1, 1, 4);
    let since = t.consumer.next_message().unwrap();
    assert!(!t.consumer.is_outdated(&since));
    t.consumer.seek(None, SeekTo::PublishTime(5), t.now).unwrap();
    assert_eq!(asked(&t.actions(), seek), [0, 1, 2, 3]);
    for (segment, answer) in [(0, Err(no.clone())), (1, Ok(())), (2, Ok(())), (3, Ok(()))] {
        t.consumer.on_answer(segment, 1, Answer::Sought(answer), t.now);
    }
    assert_eq!(t.actions().last(), Some(&Action::Sought(Err(SeekError::Failed(no)))));
    assert_eq!((outdated(&t), t.consumer.is_outdated(&since)), ([false, true], true));
}

/// Java `TopicsConsumerImplTest.testGetLastMessageId`, and Go `TestMultiTopicGetLastMessageIDs`: the last message ids
/// come from every topic and partition, each with its topic, in the order that the topics were given, whichever comes
/// first.
#[test]
fn the_last_message_ids_come_from_every_topic() {
    let mut t = several(options());
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(0));
    assert_eq!(t.actions(), [0, 1, 2, 3].map(|segment| last_id(segment, 1, 0)));
    let ids = [(RETURNS.into(), id(1)), named(id_of(0, 2)), named(id_of(1, 3)), (INVOICES.into(), id(4))];
    for segment in [2, 0, 3, 1] {
        assert_eq!(t.actions(), []);
        let answer = Answer::LastMessageId { call: 0, id: Ok(ids[segment as usize].1) };
        t.consumer.on_answer(segment, 1, answer, t.now);
    }
    assert_eq!(t.actions(), [Action::LastMessageIds { call: 0, ids: Ok(ids.into()) }]);
}

/// Failover's active consumer is the broker's choice for each topic too, which has no index if it isn't partitioned.
#[test]
fn passes_on_the_news_of_each_topics_active_consumer() {
    let mut t = several(ConsumerOptions { sub_type: SubType::Failover, ..options() });
    t.consumer.on_active_consumer_change(3, 1, true);
    t.consumer.on_active_consumer_change(2, 1, false);
    let news = [
        Action::ActiveConsumerChange { topic: INVOICES.into(), partition: -1, active: true },
        Action::ActiveConsumerChange { topic: partition(1), partition: 1, active: false },
    ];
    assert_eq!(t.actions(), news);
}

/// Java `TopicsConsumerImplTest.testTopicAutoUpdatePartitions`, and on a list, master's `MultiTopicsConsumerImplTest`
/// `testDontCheckForPartitionsUpdatesOnNonPartitionedTopics`: every interval, it asks for the partition counts of the
/// partitioned topics alone, all at once, unless some of the last are still to come. The partitions added to a topic
/// wait for each other before they ask for messages, and not for those added to another.
#[test]
fn looks_the_partitioned_topics_up_all_at_once() {
    let partitioning = Partitioning { update_interval: Some(MINUTE), ..PARTITIONING };
    let mut t = Parts::on(&[(RETURNS, 0), (TOPIC, 2), (INVOICES, 1)], options(), partitioning).subscribe();
    assert_eq!(t.lookups(), [""; 0]);
    t.advance(MINUTE);
    assert_eq!(t.lookups(), [INVOICES, TOPIC]);
    t.consumer.on_partition_count(TOPIC, Some(3), t.now);
    assert_eq!(t.actions(), [Action::Connect { segment: 4, generation: 1, topic: partition(2) }]);
    t.advance(MINUTE);
    assert_eq!(t.lookups(), [""; 0]);
    t.consumer.on_partition_count(INVOICES, Some(3), t.now);
    let connects = [(5, 1), (6, 2)].map(|(segment, index)| Action::Connect {
        segment,
        generation: 1,
        topic: format!("{INVOICES}-partition-{index}"),
    });
    assert_eq!(t.actions(), connects);
    t.consumer.on_subscribed(4, 1, 7);
    assert_eq!(flows(&t.actions()), [(4, 4)]);
    t.consumer.on_subscribed(6, 1, 7);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(5, 1, 7);
    assert_eq!(flows(&t.actions()), [(5, 4), (6, 4)]);
    t.advance(MINUTE);
    assert_eq!(t.lookups(), [INVOICES, TOPIC]);
}

/// Java `MultiTopicsConsumerImplTest.testOnTopicsExtendedRemovedTopicCleansUnackedMessages`,
/// `UnAckedTopicMessageRedeliveryTrackerTest.testRemoveTopicMessages` and
/// `testRemoveTopicMessagesDoesNotMatchPrefixTopic`, and `TopicMessageIdImplTest.testHasSameBasePartitionedTopic`: a
/// topic that has no partitions any more, as one deleted and created again without, has the consumers of its partitions
/// closed. The messages they had in go, and those taken leave the ack timeout, unlike those of the other topics, even
/// one whose name starts with this one's. The topic keeps its place: the consumer subscribes on it once it has
/// partitions again.
#[test]
fn a_topic_left_without_partitions_has_its_consumers_closed() {
    const V2: &str = "persistent://acme/sales/orders-v2";
    let options = ConsumerOptions {
        sub_type: SubType::Shared,
        ack_timeout: Duration::from_secs(1),
        ack_timeout_tick: Duration::from_millis(100),
        ..options()
    };
    let partitioning = Partitioning { update_interval: Some(MINUTE), ..PARTITIONING };
    let mut t = Parts::on(&[(V2, 1), (TOPIC, 2)], options, partitioning).subscribe();
    let v2 = format!("{V2}-partition-0");
    let look_up = |t: &mut Parts| {
        t.advance(MINUTE);
        assert_eq!(t.lookups(), [TOPIC, V2]);
        t.consumer.on_partition_count(V2, Some(1), t.now);
    };
    look_up(&mut t);
    t.deliver(0, 1, 0);
    t.deliver(1, 1, 0);
    let taken = [t.consumer.next_message().unwrap(), t.consumer.next_message().unwrap()];
    t.deliver(2, 1, 1);
    t.consumer.on_partition_count(TOPIC, Some(0), t.now);
    assert_eq!(t.actions(), [1, 2].map(|segment| Action::CloseConsumer { segment, generation: 1 }));
    assert_eq!((t.take_named(), t.consumer.is_closed()), (vec![], false));
    let stray = t.consumer.acknowledge(Some(&partition(0)), &id_of(0, 0), t.now);
    assert_eq!(stray, Err(NotOwned::Topic(partition(0))));
    for segment in [1, 2] {
        t.consumer.on_closed(segment, 1, t.now);
    }
    // What comes for them later is nothing to the consumer.
    t.deliver(1, 1, 2);
    t.consumer.on_active_consumer_change(1, 1, true);
    t.consumer.on_answer(1, 1, Answer::Sought(Ok(())), t.now);
    assert_eq!((t.actions(), t.consumer.subscribe_command(1, 7)), (vec![], None));
    assert_eq!(taken.each_ref().map(|message| t.consumer.is_outdated(message)), [false, true]);
    let mut redelivered = Vec::new();
    for _ in 0..12 {
        t.advance(Duration::from_millis(100));
        redelivered.extend(sent_on(&t.actions(), Type::REDELIVER_UNACKNOWLEDGED_MESSAGES));
    }
    assert_eq!(redelivered, [0]);
    // None again, then one, which is a segment of its own.
    look_up(&mut t);
    t.consumer.on_partition_count(TOPIC, Some(0), t.now);
    assert_eq!(t.actions(), []);
    look_up(&mut t);
    t.consumer.on_partition_count(TOPIC, Some(1), t.now);
    assert_eq!(t.actions(), [Action::Connect { segment: 3, generation: 1, topic: partition(0) }]);
    t.consumer.on_subscribed(3, 1, 7);
    assert_eq!(flows(&t.actions()), [(3, 4)]);
    t.deliver(3, 1, 0);
    t.deliver(0, 1, 1);
    assert_eq!(t.take_named(), [(partition(0), 0), (v2, 1)]);
}

/// A seek, and a call for the last message ids, that wait on a topic left without partitions fail, as those that wait
/// on a deleted one do. The next ones are the other topics' alone.
#[test]
fn what_waits_on_a_topic_left_without_partitions_fails() {
    let partitioning = Partitioning { update_interval: Some(MINUTE), ..PARTITIONING };
    let mut t = Parts::on(&[(RETURNS, 0), (TOPIC, 2)], options(), partitioning).subscribe();
    t.advance(MINUTE);
    assert_eq!(t.lookups(), [TOPIC]);
    t.consumer.seek(None, SeekTo::PublishTime(5), t.now).unwrap();
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(0));
    t.actions();
    t.consumer.on_partition_count(TOPIC, Some(0), t.now);
    assert_eq!(t.actions(), [1, 2].map(|segment| Action::CloseConsumer { segment, generation: 1 }));
    t.consumer.on_closed(1, 1, t.now);
    let closed = LastMessageIdsError::Closed;
    assert_eq!(t.actions(), [Action::LastMessageIds { call: 0, ids: Err(closed) }]);
    t.consumer.on_answer(0, 1, Answer::Sought(Ok(())), t.now);
    assert!(!t.actions().contains(&Action::Sought(Ok(()))));
    // The other partition's consumer is still closing: neither has an id any more.
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(1));
    assert_eq!(t.actions(), [last_id(0, 1, 1)]);
    t.consumer.on_answer(0, 1, Answer::LastMessageId { call: 1, id: Ok(id(0)) }, t.now);
    assert_eq!(t.actions(), [Action::LastMessageIds { call: 1, ids: Ok(vec![(RETURNS.into(), id(0))]) }]);
    t.consumer.on_closed(2, 1, t.now);
    assert_eq!(t.actions(), [Action::Sought(Err(SeekError::Closed))]);
    t.consumer.seek(None, SeekTo::PublishTime(5), t.now).unwrap();
    assert_eq!(asked(&t.actions(), seek), [0]);
}

/// Unlike Java's, which waits for the topic to have partitions again, a consumer whose only topic is left without
/// partitions closes: it has nothing to receive from. Those still waiting to ask for messages ask for none.
#[test]
fn a_consumer_whose_only_topic_is_left_without_partitions_closes() {
    let mut t = Parts::new(options(), 1, Some(MINUTE)).subscribe();
    t.look_up(Some(3));
    t.actions();
    t.consumer.on_subscribed(2, 1, 7);
    t.look_up(Some(0));
    assert_eq!(t.actions(), [0, 2].map(|segment| Action::CloseConsumer { segment, generation: 1 }));
    assert!(t.consumer.is_closed());
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), []);
    t.consumer.on_closed(2, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
    // One was still subscribing: it closes, unused.
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 1, generation: 1 }]);
    t.consumer.on_closed(1, 1, t.now);
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], None));
}

// The topics that match a pattern.

const REFUNDS: &str = "persistent://acme/sales/refunds";

/// What asks for the topics of `acme/sales` whose names start with an o or an r, with the hash of those had: of all
/// topics, which no broker watches.
fn listing(hash: Option<String>) -> ListTopics {
    let (namespace, pattern) = ("acme/sales".into(), "acme/sales/[or].*".into());
    ListTopics { namespace, mode: Mode::ALL, pattern, hash, properties: Vec::new() }
}

/// The `topics` that a broker found to match.
fn listed(topics: &[&str]) -> TopicList {
    TopicList { topics: topics.iter().map(|topic| topic.to_string()).collect(), filtered: true, changed: true }
}

/// The first subscribe on `topic`, the segment's.
fn connect(segment: u64, topic: &str) -> Action {
    Action::Connect { segment, generation: 1, topic: topic.into() }
}

/// The topic is gone, as the broker says to a subscribe.
fn gone() -> RegisterError {
    RegisterError::Server { error: ServerError::TopicNotFound, message: "no such topic".into() }
}

impl Parts {
    /// On the topics that match the pattern of [`listing`], `topics` at first, which it asks for every minute. The
    /// partitions of a topic hold 50 messages in all, at most.
    fn matching(options: ConsumerOptions, topics: &[&str]) -> Self {
        Self::on_pattern(options, listing(None), topics)
    }

    fn on_pattern(options: ConsumerOptions, listing: ListTopics, topics: &[&str]) -> Self {
        let matches = |topic: &str| ["orders", "re"].iter().any(|name| topic.contains(&format!("acme/sales/{name}")));
        let pattern = Pattern { listing, matches: Box::new(matches), period: MINUTE };
        let now = Instant::now();
        Self { consumer: ClassicConsumer::with_pattern(options, pattern, listed(topics), 50, now), now }
    }

    /// A minute later, it asks for the topics, with the hash of those that it has, `had`.
    fn asks_for_topics(&mut self, had: &[&str]) {
        self.advance(MINUTE);
        let hash = topics_hash(had.iter().copied());
        assert_eq!(self.actions(), [Action::ListTopics(listing(Some(hash)))]);
    }

    /// A minute later, it asks for the topics, having `had`, and a broker lists `topics`.
    fn list(&mut self, had: &[&str], topics: &[&str]) {
        self.asks_for_topics(had);
        self.consumer.on_topics(Some(listed(topics)), self.now);
    }
}

/// Java `PatternTopicsConsumerImplTest.testBinaryProtoToGetTopicsOfNamespacePersistent`, the consumer's part: it
/// subscribes on the topics listed, a partitioned one as its partitions, by name and by index, and asks for messages
/// once it has subscribed on them all. Each partition holds its share, as if the last one listed were the topic's last.
/// No subscribe creates a topic. An id must name its topic, though there may be one.
#[test]
fn subscribes_on_the_topics_that_match() {
    let options = ConsumerOptions { sub_type: SubType::Failover, receiver_queue_size: 30, ..options() };
    let (two, ten) = (partition(2), partition(10));
    let mut t = Parts::matching(options, &[RETURNS, &ten, &two]);
    assert!(format!("{:?}", t.consumer).contains("acme/sales/[or].*"));
    assert_eq!(t.actions(), [connect(0, &two), connect(1, &ten), connect(2, RETURNS)]);
    assert_eq!(t.consumer.subscribe_command(0, 7).unwrap().subscribe.force_topic_creation, Some(false));
    t.consumer.on_active_consumer_change(1, 1, true);
    assert_eq!(t.actions(), [Action::ActiveConsumerChange { topic: ten.clone(), partition: 10, active: true }]);
    t.consumer.on_subscribed(2, 1, 7);
    t.consumer.on_subscribed(0, 1, 7);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(1, 1, 7);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert_eq!(flows(&actions), [(0, 4), (1, 4), (2, 30)]);
    let others = [partition(0), partition(1), partition(3)];
    t.list(&[&two, &ten, RETURNS], &[&others[0], &others[1], &two, &others[2], &ten, RETURNS]);
    assert_eq!(t.actions(), [connect(3, &others[0]), connect(4, &others[1]), connect(5, &others[2])]);
    for segment in 3..6 {
        t.consumer.on_subscribed(segment, 1, 7);
    }
    assert_eq!(flows(&t.actions()), [(3, 4), (4, 4), (5, 4)]);
    t.list(&[&others[0], &others[1], &two, &others[2], &ten, RETURNS], &[RETURNS]);
    for segment in [0, 1, 3, 4, 5] {
        t.consumer.on_closed(segment, 1, t.now);
    }
    t.actions();
    assert_eq!(t.consumer.acknowledge(None, &id(0), t.now), Err(NotOwned::Unnamed));
    t.consumer.acknowledge(Some(RETURNS), &id(0), t.now).unwrap();
    assert_eq!(acks(&t.actions()), [(2, vec![0])]);
}

/// Java `PatternMultiTopicsConsumerImplTest` `testChangedUnfilteredResponse`, `testChangedFilteredResponse`,
/// `testUnchangedResponse` and `testPatternSubscribeWithoutWatcher`: it filters a list that the broker didn't, takes
/// one that it did as it is, and none that didn't change. With no topic at first, the subscribe completes at once.
#[test]
fn takes_the_topics_of_each_list_that_match() {
    let mut t = Parts::matching(options(), &[]);
    assert_eq!(t.actions(), [Action::Subscribed(Ok(()))]);
    t.asks_for_topics(&[]);
    let unfiltered = |topics| TopicList { filtered: false, ..listed(topics) };
    t.consumer.on_topics(Some(unfiltered(&[RETURNS, "persistent://acme/sales/invoices", TOPIC])), t.now);
    assert_eq!(t.actions(), [connect(0, TOPIC), connect(1, RETURNS)]);
    // The broker's reading of the pattern goes.
    const OTHER: &str = "persistent://acme/sales/others";
    t.list(&[TOPIC, RETURNS], &[TOPIC, OTHER, RETURNS]);
    assert_eq!(t.actions(), [connect(2, OTHER)]);
    t.asks_for_topics(&[TOPIC, OTHER, RETURNS]);
    t.consumer.on_topics(Some(TopicList { changed: false, ..listed(&[]) }), t.now);
    assert_eq!(t.actions(), []);
    t.asks_for_topics(&[TOPIC, OTHER, RETURNS]);
}

/// No Java or Go test: a topic deleted since the list came is left out of the first subscribe, where Java's subscribe
/// fails. Those that are left ask for their messages. The next list that has it finds it again.
#[test]
fn a_topic_gone_since_the_list_fails_nothing() {
    let mut t = Parts::matching(options(), &[TOPIC, RETURNS]);
    t.actions();
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribe_failed(0, 1, gone(), t.now);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert_eq!(flows(&actions), [(1, 4)]);
    t.list(&[RETURNS], &[TOPIC, RETURNS]);
    assert_eq!(t.actions(), [connect(2, TOPIC)]);
    // Later too.
    t.consumer.on_subscribe_failed(2, 1, gone(), t.now);
    assert_eq!(t.actions(), []);
    t.list(&[RETURNS], &[TOPIC, RETURNS]);
    assert_eq!(t.actions(), [connect(3, TOPIC)]);
    // It can be the only one.
    let mut t = Parts::matching(options(), &[TOPIC]);
    t.actions();
    t.consumer.on_subscribe_failed(0, 1, gone(), t.now);
    assert_eq!((t.actions(), t.consumer.is_closed()), (vec![Action::Subscribed(Ok(()))], false));
}

/// Java `PatternMultiTopicsConsumerTest.testFailedSubscribe` and `PatternConsumerUpdateQueueTest.testFailedSubscribe`:
/// any other refusal fails the first subscribe, as on a list of topics, and closes the consumers of the others. It asks
/// for no topics after that.
#[test]
fn a_refusal_fails_the_first_subscribe_on_a_pattern() {
    let mut t = Parts::matching(options(), &[TOPIC, RETURNS]);
    t.actions();
    let (no, told) = refused(TOPIC, ServerError::ConsumerBusy);
    t.consumer.on_subscribe_failed(0, 1, no, t.now);
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 1, generation: 1 }]);
    t.consumer.on_closed(1, 1, t.now);
    assert_eq!(t.actions(), [Action::Subscribed(Err(told)), Action::Closed]);
    t.advance(2 * MINUTE);
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], None));
}

/// Master's Java `PatternMultiTopicsConsumerImplTest`, `testFailedChildIsRemovedAndFullRecheckCreatesReadyReplacement`,
/// `testPartialPartitionLookupReconcilesCountAcrossRechecks`,
/// `testPartitionSubscribeFailureDoesNotRollBackHealthySiblingCount`,
/// `testFailedPartitionExpansionPreservesHealthyAndReconnectingChildren` and
/// `testAllFailedPartitionsRemoveEmptyBaseEntry`: a topic or a partition found later that refuses the consumer is left
/// out, which is for the log, and every list that has it tries it again. The others go on, one that subscribes again
/// included.
#[test]
fn a_topic_found_later_that_refuses_the_consumer_is_tried_again() {
    let (one, two) = (partition(0), partition(1));
    let mut t = Parts::matching(options(), &[RETURNS]).subscribe();
    t.list(&[RETURNS], &[&one, &two, RETURNS]);
    assert_eq!(t.actions(), [connect(1, &one), connect(2, &two)]);
    for (segment, topic) in [(1, &one), (2, &two)] {
        let (no, told) = refused(topic, ServerError::AuthorizationError);
        t.consumer.on_subscribe_failed(segment, 1, no, t.now);
        assert_eq!(t.actions(), [Action::Refused(told)]);
    }
    t.list(&[RETURNS], &[&one, &two, RETURNS]);
    assert_eq!(t.actions(), [connect(3, &one), connect(4, &two)]);
    t.consumer.on_subscribed(3, 1, 7);
    assert_eq!(t.actions(), []);
    let (no, told) = refused(&two, ServerError::AuthorizationError);
    t.consumer.on_subscribe_failed(4, 1, no, t.now);
    let actions = t.actions();
    assert_eq!((&actions[0], flows(&actions)), (&Action::Refused(told), vec![(3, 4)]));
    t.asks_for_topics(&[&one, RETURNS]);
    t.consumer.on_disconnected(3, 1, t.now);
    t.consumer.on_topics(Some(listed(&[&one, &two, RETURNS])), t.now);
    assert_eq!(t.actions(), [connect(5, &two)]);
    t.consumer.on_subscribed(5, 1, 7);
    assert_eq!(flows(&t.actions()), [(5, 4)]);
}

/// Java `PatternMultiTopicsConsumerImplTest.testOnTopicsRemovedCleansUnackedMessagesForRemovedPartitionedTopic`, and
/// `PatternTopicsConsumerImplTest` `testAutoUnsubscribePatternConsumer` and `testTopicDeletion`, the consumer's part:
/// the topics that are no longer listed have their consumers closed. The messages they had in go, and those taken leave
/// the ack timeout, unlike those of the topics that stay. A call for the last message ids that waits on one fails. With
/// none left, the consumer waits for another.
#[test]
fn closes_the_consumers_of_the_topics_that_are_gone() {
    let options = ConsumerOptions {
        sub_type: SubType::Shared,
        ack_timeout: Duration::from_secs(1),
        ack_timeout_tick: Duration::from_millis(100),
        ..options()
    };
    let (one, two) = (partition(0), partition(1));
    let mut t = Parts::matching(options, &[&one, &two, RETURNS]).subscribe();
    t.asks_for_topics(&[&one, &two, RETURNS]);
    t.deliver(0, 1, 0);
    t.deliver(2, 1, 0);
    assert_eq!(t.take_named(), [(one.clone(), 0), (RETURNS.into(), 0)]);
    t.deliver(1, 1, 1);
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(0));
    t.actions();
    t.consumer.on_topics(Some(listed(&[RETURNS])), t.now);
    let closes = [0, 1].map(|segment| Action::CloseConsumer { segment, generation: 1 });
    assert_eq!((t.actions(), t.take_named()), (closes.to_vec(), vec![]));
    let late = t.consumer.acknowledge(Some(&one), &id_of(0, 0), t.now);
    assert_eq!(late, Err(NotOwned::Topic(one)));
    t.consumer.on_closed(0, 1, t.now);
    t.consumer.on_closed(1, 1, t.now);
    assert_eq!(t.actions(), [Action::LastMessageIds { call: 0, ids: Err(LastMessageIdsError::Closed) }]);
    let mut redelivered = Vec::new();
    for _ in 0..12 {
        t.advance(Duration::from_millis(100));
        redelivered.extend(sent_on(&t.actions(), Type::REDELIVER_UNACKNOWLEDGED_MESSAGES));
    }
    assert_eq!(redelivered, [2]);
    t.list(&[RETURNS], &[]);
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 2, generation: 1 }]);
    t.consumer.on_closed(2, 1, t.now);
    assert_eq!((t.actions(), t.consumer.is_closed()), (vec![], false));
    t.list(&[], &[RETURNS]);
    assert_eq!(t.actions(), [connect(3, RETURNS)]);
}

/// No Java or Go test: the turns go on from the topic of the last message taken, even if it is gone since, in the order
/// that the consumer subscribed on the topics, one found later last. A topic without messages in is passed over, and so
/// is one whose messages went with its connection, until they come again.
#[test]
fn receives_go_on_in_turn_as_topics_come_go_and_empty() {
    const REVIEWS: &str = "persistent://acme/sales/reviews";
    let mut t = Parts::matching(options(), &[TOPIC, REFUNDS, RETURNS]).subscribe();
    let take = |t: &mut Parts, count| -> Vec<(i64, i64)> {
        let taken = std::iter::from_fn(|| t.consumer.next_message()).take(count);
        taken.map(|message| (message.id.segment_id, message.id.entry.entry_id)).collect()
    };
    for (segment, entry) in [(0, 0), (0, 1), (1, 0), (2, 0), (2, 1)] {
        t.deliver(segment, 1, entry);
    }
    assert_eq!(take(&mut t, 2), [(0, 0), (1, 0)]);
    t.reconnect(2, 1);
    assert_eq!(take(&mut t, 2), [(0, 1)]);
    for (segment, generation, entry) in [(2, 2, 0), (2, 2, 1), (1, 1, 1), (1, 1, 2)] {
        t.deliver(segment, generation, entry);
    }
    assert_eq!(take(&mut t, 1), [(1, 1)]);
    t.actions();
    t.list(&[TOPIC, REFUNDS, RETURNS], &[TOPIC, RETURNS, REVIEWS]);
    t.consumer.on_closed(1, 1, t.now);
    t.consumer.on_subscribed(3, 1, 7);
    for segment in [0, 1, 3] {
        t.deliver(segment, 1, 3);
    }
    assert_eq!(take(&mut t, 9), [(2, 0), (3, 3), (0, 3), (2, 1)]);
}

/// No Java or Go test: a topic that goes takes its deadlines with it, such as that of its next subscribe.
#[test]
fn a_topic_that_is_gone_leaves_no_deadline() {
    let mut t = Parts::matching(options(), &[TOPIC, RETURNS]).subscribe();
    t.asks_for_topics(&[TOPIC, RETURNS]);
    let next_list = t.now + MINUTE;
    t.consumer.on_disconnected(0, 1, t.now);
    assert!(t.consumer.poll_timeout().unwrap() < next_list);
    t.consumer.on_topics(Some(listed(&[RETURNS])), t.now);
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], Some(next_list)));
}

/// No Java or Go test: a consumer whose topic is deleted closes, as on a list of topics, and the consumer on the
/// pattern goes on, even without any. A topic created again under the name is found as another one is.
#[test]
fn a_deleted_topic_is_found_again_once_it_is_back() {
    let mut t = Parts::matching(options(), &[TOPIC]).subscribe();
    t.consumer.on_disconnected(0, 1, t.now);
    t.advance(Duration::from_millis(200));
    assert_eq!(t.actions(), [Action::Connect { segment: 0, generation: 2, topic: TOPIC.into() }]);
    t.consumer.on_subscribe_failed(0, 2, gone(), t.now);
    assert_eq!((t.actions(), t.consumer.is_closed()), (vec![], false));
    t.list(&[], &[TOPIC]);
    assert_eq!(t.actions(), [connect(1, TOPIC)]);
}

/// No Java or Go test: the partitions of a topic found later wait for each other before they ask for messages, not for
/// the other topics found with it, nor for one that goes meanwhile, which closes unused once it has subscribed.
#[test]
fn the_topics_found_later_ask_for_messages_each_once_its_partitions_have_subscribed() {
    let (one, two) = (partition(0), partition(1));
    let mut t = Parts::matching(options(), &[]);
    t.actions();
    t.list(&[], &[&one, &two, RETURNS]);
    assert_eq!(t.actions(), [connect(0, &one), connect(1, &two), connect(2, RETURNS)]);
    t.consumer.on_subscribed(2, 1, 7);
    assert_eq!(flows(&t.actions()), [(2, 4)]);
    t.consumer.on_subscribed(0, 1, 7);
    assert_eq!(t.actions(), []);
    t.list(&[&one, &two, RETURNS], &[&one, RETURNS]);
    assert_eq!(flows(&t.actions()), [(0, 4)]);
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 1, generation: 1 }]);
}

/// Java `PatternConsumerUpdateQueueTest`, `testRecheckTask`, `testDelayedRecheckTask` and `testErrorTask`, and master's
/// `PatternMultiTopicsConsumerImplTest.testPartitionLookupFailureRollsBackCountBeforeRecheckRetries`: every period, it
/// asks for the topics, once subscribed, and not again before it has an answer. After one that failed, the next period
/// asks again.
#[test]
fn asks_for_the_topics_once_at_a_time() {
    let mut t = Parts::matching(options(), &[TOPIC]);
    t.actions();
    t.advance(MINUTE);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(0, 1, 7);
    t.actions();
    t.asks_for_topics(&[TOPIC]);
    t.advance(MINUTE);
    assert_eq!(t.actions(), []);
    t.consumer.on_topics(None, t.now);
    assert_eq!(t.actions(), []);
    t.list(&[TOPIC], &[TOPIC, RETURNS]);
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
}

/// Master's Java `PatternConsumerUpdateQueueTest.testFailedAddWithQueuedRecheckAfterClose` and
/// `PatternMultiTopicsConsumerImplTest.testLateFailedChildCallbackAfterCloseDoesNotScheduleCleanup`: once closed, it
/// takes neither the topics that it asked for before nor how a subscribe went, and asks for none.
#[test]
fn a_closed_consumer_takes_no_topics() {
    let mut t = Parts::matching(options(), &[TOPIC]).subscribe();
    t.list(&[TOPIC], &[TOPIC, RETURNS]);
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
    t.asks_for_topics(&[TOPIC, RETURNS]);
    t.consumer.close();
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 0, generation: 1 }]);
    t.consumer.on_topics(Some(listed(&[TOPIC, REFUNDS, RETURNS])), t.now);
    t.consumer.on_subscribe_failed(1, 1, refused(RETURNS, ServerError::AuthorizationError).0, t.now);
    assert_eq!(t.actions(), []);
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
    t.advance(2 * MINUTE);
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], None));
}

/// Java `PulsarClientImplTest.testConsumerIsClosed`, the consumer's part, and what Java's does with no topic: a seek by
/// time, a call for the last message ids and an unsubscribe have nothing to wait for, nor does its close, which is told
/// once.
#[test]
fn with_no_topic_there_is_nothing_to_wait_for() {
    let mut t = Parts::matching(options(), &[]);
    t.actions();
    assert_eq!(t.consumer.seek(None, SeekTo::PublishTime(5), t.now), Ok(()));
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(0));
    let ids = Action::LastMessageIds { call: 0, ids: Ok(Vec::new()) };
    assert_eq!(t.actions(), [Action::Sought(Ok(())), ids]);
    assert_eq!(t.consumer.seek(None, SeekTo::PublishTime(5), t.now), Ok(()));
    t.actions();
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    assert_eq!(t.actions(), [Action::Unsubscribed(Ok(())), Action::Closed]);
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::Closed));
    let mut t = Parts::matching(options(), &[]);
    t.actions();
    t.consumer.close();
    t.consumer.close();
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![Action::Closed], None));
}

/// Java `MultiTopicsConsumerImpl.unsubscribeAsync`, on a pattern: the topics that come during an unsubscribe aren't the
/// consumer's. If the broker refuses it on one, the consumer goes on with that one, and doesn't subscribe again on the
/// others while they are there: their subscriptions would come back.
#[test]
fn an_unsubscribe_leaves_the_topics_that_it_was_removed_from() {
    let mut t = Parts::matching(options(), &[TOPIC, RETURNS]).subscribe();
    t.asks_for_topics(&[TOPIC, RETURNS]);
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    assert_eq!(asked(&t.actions(), |ask| *ask == Ask::Unsubscribe), [0, 1]);
    t.consumer.on_topics(Some(listed(&[TOPIC, REFUNDS])), t.now);
    assert_eq!(t.actions(), []);
    t.consumer.on_answer(0, 1, Answer::Unsubscribed(Ok(())), t.now);
    let (no, _) = refused(RETURNS, ServerError::MetadataError);
    t.consumer.on_answer(1, 1, Answer::Unsubscribed(Err(no.clone())), t.now);
    assert_eq!(t.actions(), [Action::Unsubscribed(Err(UnsubscribeError::Failed(no)))]);
    t.list(&[TOPIC, RETURNS], &[TOPIC, RETURNS]);
    assert_eq!(t.actions(), []);
    // Deleted, then created again, it is another topic.
    t.list(&[TOPIC, RETURNS], &[RETURNS]);
    t.list(&[RETURNS], &[TOPIC, RETURNS]);
    assert_eq!(t.actions(), [connect(2, TOPIC)]);
}

/// No Java or Go test: an unsubscribe ends even if a topic is gone before its answer comes.
#[test]
fn an_unsubscribe_ends_though_a_topic_goes_meanwhile() {
    let mut t = Parts::matching(options(), &[TOPIC, RETURNS]).subscribe();
    t.consumer.unsubscribe().unwrap();
    t.consumer.on_disconnected(0, 1, t.now);
    t.advance(Duration::from_millis(200));
    t.actions();
    t.consumer.on_subscribe_failed(0, 2, gone(), t.now);
    t.consumer.on_answer(1, 1, Answer::Unsubscribed(Ok(())), t.now);
    assert_eq!(t.actions(), []);
    let lost = RegisterError::Unavailable("connection closed".into());
    t.consumer.on_answer(0, 1, Answer::Unsubscribed(Err(lost.clone())), t.now);
    assert_eq!(t.actions(), [Action::Unsubscribed(Err(UnsubscribeError::Failed(lost)))]);
}

// The watch on the topics that match a pattern.

/// What asks for the persistent topics, which a broker can watch, having `had`.
fn watched(had: &[&str]) -> ListTopics {
    ListTopics { mode: Mode::PERSISTENT, ..listing(Some(topics_hash(had.iter().copied()))) }
}

/// The broker's answer to a watch, `topics`, when it has `now`: none if the consumer asked with the hash of these.
fn answer(topics: &[&str], now: &[&str], rechecks: bool) -> WatchEvent {
    let topics = topics.iter().map(|topic| topic.to_string()).collect();
    WatchEvent::Listed { topics, hash: topics_hash(now.iter().copied()), rechecks }
}

/// An update from the watch, after which the broker has `now`.
fn update(added: &[&str], removed: &[&str], now: &[&str]) -> WatchEvent {
    let [added, removed] = [added, removed].map(|topics| topics.iter().map(|topic| topic.to_string()).collect());
    WatchEvent::Changed { added, removed, hash: topics_hash(now.iter().copied()) }
}

const SECOND: Duration = Duration::from_secs(1);

impl Parts {
    /// As [`Parts::matching`], of persistent topics: it subscribed on `topics`, and asked for a watch on them.
    fn watching(topics: &[&str]) -> Self {
        let mut t = Self::on_pattern(options(), ListTopics { hash: None, ..watched(&[]) }, topics);
        for (segment, topic) in (0..).zip(topics) {
            assert_eq!(t.consumer.poll_action(), Some(connect(segment, topic)));
        }
        for segment in 0..topics.len() as u64 {
            t.consumer.on_subscribed(segment, 1, 7);
        }
        let actions = t.actions();
        assert_eq!(actions[..2], [Action::Subscribed(Ok(())), Action::WatchTopics(watched(topics))]);
        assert_eq!(flows(&actions).len(), topics.len());
        t
    }

    /// As [`Parts::watching`], with the watch open.
    fn watched(topics: &[&str]) -> Self {
        let mut t = Self::watching(topics);
        t.opens_unchanged(topics);
        assert_eq!(t.actions(), []);
        t
    }

    /// The broker opened the watch, or checked the topics through it: it has `topics`.
    fn opens(&mut self, topics: &[&str]) {
        self.told(answer(topics, topics, true));
    }

    /// As [`Parts::opens`], if it has those that the consumer asked with, `had`.
    fn opens_unchanged(&mut self, had: &[&str]) {
        self.told(answer(&[], had, true));
    }

    fn told(&mut self, event: WatchEvent) {
        self.consumer.on_watch(event, self.now);
    }

    /// A minute later, it asks for the topics through the watch, having `had`.
    fn checks_through_the_watch(&mut self, had: &[&str]) {
        self.advance(MINUTE);
        assert_eq!(self.actions(), [Action::WatchTopics(watched(had))]);
    }
}

/// Java `PatternMultiTopicsConsumerImplTest.testPatternSubscribeAndHashHandlingWithChanges`,
/// `TopicListWatcherTest.testWatcherCallsListenerOnUpdate` and
/// `PatternConsumerUpdateQueueTest.testTopicsChangedEvents`, the consumer's part: once subscribed, it asks for a watch,
/// with the hash of its topics. It subscribes on the topics that an update adds, and closes the consumers of those that
/// it removes. An update that leaves it with the broker's topics brings no check, and the next one carries their hash.
#[test]
fn takes_the_topics_that_the_watch_tells_of() {
    let mut t = Parts::watched(&[TOPIC]);
    t.told(update(&[RETURNS], &[], &[TOPIC, RETURNS]));
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(flows(&t.actions()), [(1, 4)]);
    // Again, it changes nothing.
    t.told(update(&[RETURNS], &[INVOICES], &[TOPIC, RETURNS]));
    assert_eq!(t.actions(), []);
    let (one, two) = (partition(0), partition(1));
    t.told(update(&[&two, &one], &[TOPIC], &[&one, &two, RETURNS]));
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 0, generation: 1 }, connect(2, &one), connect(3, &two)]);
    t.advance(SECOND);
    assert_eq!(t.actions(), []);
    t.checks_through_the_watch(&[&one, &two, RETURNS]);
    t.opens_unchanged(&[&one, &two, RETURNS]);
    assert_eq!(t.actions(), []);
}

/// Java `PatternMultiTopicsConsumerImplTest.testPatternSubscribeAndReconcileLoop` and
/// `PatternTopicsConsumerImplTest.testPeriodicReconciliationWithActiveWatcher`, the consumer's part: every period, it
/// asks for the topics through the watch, and once at a time. So it finds one that no update told of.
#[test]
fn checks_its_topics_through_the_watch_every_period() {
    let mut t = Parts::watched(&[TOPIC]);
    t.checks_through_the_watch(&[TOPIC]);
    t.advance(MINUTE);
    assert_eq!(t.actions(), []);
    t.opens(&[TOPIC, RETURNS]);
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
    t.checks_through_the_watch(&[TOPIC, RETURNS]);
    t.opens_unchanged(&[TOPIC, RETURNS]);
    assert_eq!(t.actions(), []);
    t.checks_through_the_watch(&[TOPIC, RETURNS]);
}

/// No Java or Go test: if a 4.0 broker can't read the topics for a check, it answers with none, or with those that came
/// meanwhile, and Java's client closes the consumers of all others. So a list from any broker tells which are gone.
#[test]
fn a_list_tells_which_of_its_topics_are_gone() {
    let mut t = Parts::watched(&[TOPIC, RETURNS]);
    t.checks_through_the_watch(&[TOPIC, RETURNS]);
    t.opens(&[REFUNDS]);
    assert_eq!(t.actions(), [connect(2, REFUNDS), Action::ListTopics(watched(&[TOPIC, REFUNDS, RETURNS]))]);
    t.consumer.on_topics(Some(listed(&[TOPIC, REFUNDS])), t.now);
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 1, generation: 1 }]);
    t.checks_through_the_watch(&[TOPIC, REFUNDS]);
    t.opens(&[]);
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC, REFUNDS]))]);
    // Without a list, the next check tells.
    t.consumer.on_topics(None, t.now);
    assert_eq!(t.actions(), []);
    t.checks_through_the_watch(&[TOPIC, REFUNDS]);
}

/// No Java or Go test: a topic deleted while the broker is asked, and created again before it answers, is one that it
/// had all along. The consumer doesn't have it any more, and a list finds it.
#[test]
fn an_answer_is_compared_with_the_topics_that_the_consumer_has_by_then() {
    let mut t = Parts::watched(&[TOPIC]);
    t.checks_through_the_watch(&[TOPIC]);
    t.consumer.on_disconnected(0, 1, t.now);
    t.advance(Duration::from_millis(200));
    t.actions();
    t.consumer.on_subscribe_failed(0, 2, gone(), t.now);
    t.opens_unchanged(&[TOPIC]);
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[]))]);
    t.consumer.on_topics(Some(listed(&[TOPIC])), t.now);
    assert_eq!(t.actions(), [connect(1, TOPIC)]);
}

/// No Java or Go test: up to 4.0.8, a broker tells a watch of the topics that the brokers keep for themselves too, and
/// Java's client subscribes on them. No list has them.
#[test]
fn takes_none_of_the_brokers_own_topics() {
    const EVENTS: &str = "persistent://acme/sales/__change_events";
    let mut t = Parts::watching(&[TOPIC]);
    let now = [EVENTS, TOPIC, RETURNS];
    t.told(answer(&now, &now, false));
    assert_eq!(t.actions(), [connect(1, RETURNS), Action::ListTopics(watched(&[TOPIC, RETURNS]))]);
    t.consumer.on_topics(Some(TopicList { changed: false, ..listed(&[]) }), t.now);
    t.told(update(&[&format!("{EVENTS}-partition-0")], &[], &now));
    assert_eq!(t.actions(), []);
}

/// Java `TopicListWatcherTest.testWatcherTriggersReconciliationOnHashMismatch` and
/// `PatternConsumerUpdateQueueTest.testCompositeTasks`, the consumer's part: a second after an update, whatever came
/// since, it checks its topics if they aren't the broker's, unless a check since then told what they are.
#[test]
fn checks_its_topics_after_an_update_if_they_are_not_the_brokers() {
    let mut t = Parts::watched(&[TOPIC]);
    t.told(update(&[RETURNS], &[], &[TOPIC, REFUNDS, RETURNS]));
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
    t.consumer.on_subscribed(1, 1, 7);
    t.actions();
    t.advance(SECOND / 2);
    t.told(update(&[], &[], &[TOPIC, REFUNDS, RETURNS]));
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], Some(t.now + SECOND / 2)));
    t.advance(SECOND / 2);
    assert_eq!(t.actions(), [Action::WatchTopics(watched(&[TOPIC, RETURNS]))]);
    // One that comes before the answer waits for it, and counts for nothing then: another topic came since.
    t.told(update(&[], &[RETURNS], &[TOPIC, REFUNDS]));
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 1, generation: 1 }]);
    t.advance(SECOND);
    assert_eq!(t.actions(), []);
    t.opens(&[INVOICES, TOPIC, REFUNDS]);
    assert_eq!(t.actions(), [connect(2, INVOICES), connect(3, REFUNDS)]);
    t.advance(SECOND);
    assert_eq!(t.actions(), []);
}

/// Master's Java `PatternConsumerUpdateQueueTest.testFailedAddWithQueuedRecheck`, the consumer's part: a topic that an
/// update adds and that refuses the consumer brings one check, which tries it again, and the updates go on. Without
/// others, the next check is a period later.
#[test]
fn a_topic_that_refuses_the_consumer_after_an_update_brings_one_check() {
    let mut t = Parts::watched(&[TOPIC]);
    t.told(update(&[RETURNS], &[], &[TOPIC, RETURNS]));
    t.actions();
    let (no, told) = refused(RETURNS, ServerError::AuthorizationError);
    t.consumer.on_subscribe_failed(1, 1, no.clone(), t.now);
    assert_eq!(t.actions(), [Action::Refused(told.clone())]);
    t.advance(SECOND);
    assert_eq!(t.actions(), [Action::WatchTopics(watched(&[TOPIC]))]);
    t.opens(&[TOPIC, RETURNS]);
    assert_eq!(t.actions(), [connect(2, RETURNS)]);
    t.consumer.on_subscribe_failed(2, 1, no, t.now);
    assert_eq!(t.actions(), [Action::Refused(told)]);
    t.advance(SECOND);
    assert_eq!(t.actions(), []);
    t.told(update(&[REFUNDS], &[], &[TOPIC, REFUNDS, RETURNS]));
    assert_eq!(t.actions(), [connect(3, REFUNDS)]);
}

/// Master's Java `PatternMultiTopicsConsumerImplTest.testLookupDiscoveryWhileInitialWatcherIsPending`: until the watch
/// is open, any broker lists the topics every period. Once it is, a list that is still to come counts for nothing: the
/// watch's answer is as new, and tells of what changed since.
#[test]
fn lists_the_topics_until_the_watch_is_open() {
    let mut t = Parts::watching(&[TOPIC]);
    t.advance(MINUTE);
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC]))]);
    t.consumer.on_topics(Some(listed(&[TOPIC, RETURNS])), t.now);
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
    t.advance(MINUTE);
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC, RETURNS]))]);
    t.opens(&[TOPIC, REFUNDS, RETURNS]);
    assert_eq!(t.actions(), [connect(2, REFUNDS)]);
    t.consumer.on_topics(Some(listed(&[TOPIC])), t.now);
    assert_eq!(t.actions(), []);
    t.checks_through_the_watch(&[TOPIC, REFUNDS, RETURNS]);
}

/// Master's Java `TopicListWatcherTest`, `testRetriableInitialWatchTimeoutRecoversAfterOperationDeadline` and
/// `testRetriableInitialWatchFailureSkipsCloseOnInactiveConnection`, the consumer's part: a watch that can't open, or
/// is lost, opens again 100 ms later, then after twice as long each time, give or take 5%, with the hash of the topics
/// then. One that opened starts over.
#[test]
fn a_watch_that_is_lost_opens_again() {
    let mut t = Parts::watching(&[TOPIC]);
    let busy = || WatchEvent::Refused(ServerError::TooManyRequests);
    let reopens = |t: &mut Parts, millis: u64| {
        t.advance(Duration::from_millis(millis * 94 / 100));
        assert_eq!(t.actions(), []);
        t.advance(Duration::from_millis(millis * 12 / 100));
        assert_eq!(t.actions(), [Action::WatchTopics(watched(&[TOPIC]))]);
    };
    t.told(WatchEvent::Lost);
    reopens(&mut t, 100);
    t.told(busy());
    reopens(&mut t, 200);
    t.opens_unchanged(&[TOPIC]);
    t.told(WatchEvent::Lost);
    reopens(&mut t, 100);
    // What the last one told of goes with it.
    t.opens_unchanged(&[TOPIC]);
    t.told(update(&[], &[], &[TOPIC, RETURNS]));
    t.told(WatchEvent::Lost);
    reopens(&mut t, 100);
    t.advance(SECOND);
    assert_eq!(t.actions(), []);
}

/// Master's Java `TopicListWatcherTest.testNonRetriableInitialWatchFailureDoesNotRetry`: a broker that doesn't evaluate
/// patterns, or doesn't let the client list the topics, refuses the watch for good, and any broker lists the topics
/// every period. Java `ClientCnxTest.testNoWatchersWhenNoServerSupport`: so does one that has no such watches. Once
/// open, a watch opens again all the same.
#[test]
fn a_watch_refused_for_good_leaves_the_lists() {
    for error in [ServerError::NotAllowedError, ServerError::AuthorizationError] {
        let mut t = Parts::watching(&[TOPIC]);
        t.told(WatchEvent::Refused(error));
        assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], Some(t.now + MINUTE)));
        t.advance(MINUTE);
        assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC]))]);
        t.consumer.on_topics(Some(listed(&[TOPIC, RETURNS])), t.now);
        assert_eq!(t.actions(), [connect(1, RETURNS)]);
        let mut t = Parts::watched(&[TOPIC]);
        t.told(WatchEvent::Lost);
        t.advance(SECOND);
        assert_eq!(t.actions(), [Action::WatchTopics(watched(&[TOPIC]))]);
        t.told(WatchEvent::Refused(error));
        t.advance(SECOND);
        assert_eq!(t.actions(), [Action::WatchTopics(watched(&[TOPIC]))]);
    }
}

/// Master's Java `TopicListWatcherTest.testKnownReconcileErrorDoesNotMarkSharedConnectionUncertain`, the consumer's
/// part: a check that the broker refuses, or doesn't answer, is made by listing. The watch stays open after a refusal;
/// without an answer, it opens again. A broker older than 4.0.9 takes no check: the lists go on, and no update brings
/// one.
#[test]
fn lists_the_topics_if_the_watch_can_not_be_asked() {
    let mut t = Parts::watched(&[TOPIC]);
    t.checks_through_the_watch(&[TOPIC]);
    t.told(WatchEvent::Refused(ServerError::TooManyRequests));
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC]))]);
    t.consumer.on_topics(None, t.now);
    t.told(update(&[RETURNS], &[], &[TOPIC, RETURNS]));
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
    t.checks_through_the_watch(&[TOPIC, RETURNS]);
    t.told(WatchEvent::Lost);
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC, RETURNS]))]);
    t.advance(Duration::from_millis(106));
    assert_eq!(t.actions(), [Action::WatchTopics(watched(&[TOPIC, RETURNS]))]);
    t.consumer.on_topics(Some(listed(&[RETURNS])), t.now);
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 0, generation: 1 }]);
    t.told(answer(&[RETURNS], &[RETURNS], false));
    t.told(update(&[REFUNDS], &[], &[TOPIC, REFUNDS, RETURNS]));
    assert_eq!(t.actions(), [connect(2, REFUNDS)]);
    t.advance(SECOND);
    assert_eq!(t.actions(), []);
    t.advance(MINUTE);
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[REFUNDS, RETURNS]))]);
}

/// No Java or Go test: a list from any broker may be older than what the watch told since it was asked for, and counts
/// for nothing then. If the update wasn't all that changed, the consumer asks for another a second later, though the
/// broker takes no check.
#[test]
fn a_list_asked_for_before_an_update_counts_for_nothing() {
    let mut t = Parts::watched(&[TOPIC]);
    t.checks_through_the_watch(&[TOPIC]);
    t.told(WatchEvent::Refused(ServerError::MetadataError));
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC]))]);
    t.told(update(&[RETURNS], &[], &[TOPIC, RETURNS]));
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(flows(&t.actions()), [(1, 4)]);
    t.consumer.on_topics(Some(listed(&[TOPIC])), t.now);
    assert_eq!(t.actions(), []);
    let mut t = Parts::watching(&[TOPIC]);
    t.told(answer(&[], &[TOPIC], false));
    t.advance(MINUTE);
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC]))]);
    t.told(update(&[RETURNS], &[], &[TOPIC, REFUNDS, RETURNS]));
    t.consumer.on_topics(Some(listed(&[TOPIC, REFUNDS])), t.now);
    assert_eq!(t.actions(), [connect(1, RETURNS)]);
    t.advance(SECOND);
    assert_eq!(t.actions(), [Action::ListTopics(watched(&[TOPIC, RETURNS]))]);
}

/// No Java or Go test: the watch opens with the hash of the topics that took the consumer, so that the broker tells of
/// one that is back since.
#[test]
fn a_topic_gone_since_the_list_is_not_in_the_watchs_hash() {
    let mut t = Parts::on_pattern(options(), ListTopics { hash: None, ..watched(&[]) }, &[TOPIC, RETURNS]);
    t.actions();
    t.consumer.on_subscribed(1, 1, 7);
    t.consumer.on_subscribe_failed(0, 1, gone(), t.now);
    let actions = t.actions();
    assert_eq!(actions[..2], [Action::Subscribed(Ok(())), Action::WatchTopics(watched(&[RETURNS]))]);
    t.opens(&[TOPIC, RETURNS]);
    assert_eq!(t.actions(), [connect(2, TOPIC)]);
}

/// No Java or Go test: the topics that the watch tells of during an unsubscribe, even as it opens, aren't the
/// consumer's, nor does it check them. If the broker refuses the unsubscribe, it checks them within a second.
#[test]
fn the_topics_that_come_during_an_unsubscribe_are_found_if_it_fails() {
    let after = |mut t: Parts, told: WatchEvent| {
        t.consumer.unsubscribe().unwrap();
        t.actions();
        t.told(told);
        t.advance(SECOND);
        assert_eq!(t.actions(), []);
        let (no, _) = refused(TOPIC, ServerError::MetadataError);
        t.consumer.on_answer(0, 1, Answer::Unsubscribed(Err(no.clone())), t.now);
        assert_eq!(t.actions(), [Action::Unsubscribed(Err(UnsubscribeError::Failed(no)))]);
        t.advance(SECOND);
        t.actions()
    };
    let now = [TOPIC, RETURNS];
    let came = || update(&[RETURNS], &[], &now);
    assert_eq!(after(Parts::watched(&[TOPIC]), came()), [Action::WatchTopics(watched(&[TOPIC]))]);
    let opens = answer(&now, &now, true);
    assert_eq!(after(Parts::watching(&[TOPIC]), opens), [Action::WatchTopics(watched(&[TOPIC]))]);
    // A broker that takes no check.
    let mut t = Parts::watching(&[TOPIC]);
    t.told(answer(&[], &[TOPIC], false));
    assert_eq!(after(t, came()), [Action::ListTopics(watched(&[TOPIC]))]);
}

/// Master's Java `TopicListWatcherTest.testCloseStopsScheduledInitialWatchRetry`: once closed, it opens no watch, and
/// takes nothing that one tells.
#[test]
fn a_closed_consumer_opens_no_watch() {
    let mut t = Parts::watching(&[]);
    t.told(WatchEvent::Lost);
    t.consumer.close();
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![Action::Closed], None));
    t.advance(SECOND);
    t.opens(&[TOPIC]);
    t.told(update(&[TOPIC], &[], &[TOPIC]));
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![], None));
}
