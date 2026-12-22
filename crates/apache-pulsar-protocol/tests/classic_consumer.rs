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
//! `consumer.rs` tests, on a topic that isn't partitioned, then on one that is. Its task runs it against a simulated
//! broker in `apache-pulsar-core`'s tests.

use std::time::{Duration, Instant};

use apache_pulsar_protocol::classic_consumer::{ClassicConsumer, Partitioning};
use apache_pulsar_protocol::consumer::{
    ConsumerOptions, LastMessageIdsError, NotOwned, SeekError, SeekTo, UnsubscribeError,
};
use apache_pulsar_protocol::consumer_machine::{Action, Answer, Ask, Machine};
use apache_pulsar_protocol::frame::PayloadSection;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::command_subscribe::SubType;
use apache_pulsar_protocol::proto::{BaseCommand, CommandMessage, MessageIdData, MessageMetadata, ServerError};
use buffa::{EnumValue, Message};
use bytes::Bytes;

const TOPIC: &str = "persistent://acme/sales/orders";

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
        Self { consumer: ClassicConsumer::new(options, TOPIC.into(), now), now }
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

/// It subscribes on segment 0 as the segment consumer does, and its messages' ids carry segment 0, for its driver to
/// find their topic. Master's Java `MultiTopicsConsumerImplTest`
/// `testDontCheckForPartitionsUpdatesOnNonPartitionedTopics`: it never looks the partition count up.
#[test]
fn subscribes_on_segment_0() {
    let mut t = Test::new(options());
    assert_eq!(t.consumer.topic(), TOPIC);
    assert_eq!(t.actions(), [Action::Connect { segment: 0, generation: 1, topic: TOPIC.into() }]);
    let subscribe = t.consumer.subscribe_command(0, 7).unwrap();
    assert_eq!((subscribe.subscribe.topic.as_str(), subscribe.subscribe.consumer_id), (TOPIC, 7));
    t.consumer.on_subscribed(0, 1, 7);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert!(matches!(&actions[1], Action::Send { segment: 0, command } if is(command, Type::FLOW)));
    t.deliver(1, 3);
    let message = t.consumer.next_message().unwrap();
    assert_eq!((message.id.segment_id, message.id.entry), (0, id(3)));
    t.advance(Duration::from_secs(120));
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
    assert_eq!(t.actions(), [Action::ActiveConsumerChange { segment: 0, active: false }]);
    t.consumer.on_subscribed(0, 1, 7);
    t.actions();
    t.consumer.on_active_consumer_change(0, 1, true);
    t.consumer.on_active_consumer_change(0, 1, true);
    let news = Action::ActiveConsumerChange { segment: 0, active: true };
    assert_eq!(t.actions(), [news.clone(), news]);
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

struct Parts {
    consumer: ClassicConsumer,
    now: Instant,
}

impl Parts {
    fn new(options: ConsumerOptions, partitions: u32, update_interval: Option<Duration>) -> Self {
        Self::with(options, Partitioning { partitions, total_queue_size: 50_000, update_interval })
    }

    fn with(options: ConsumerOptions, partitioning: Partitioning) -> Self {
        let now = Instant::now();
        Self { consumer: ClassicConsumer::partitioned(options, TOPIC.into(), partitioning, now), now }
    }

    /// A consumer on `partitions` partitions, subscribed on each as consumer 7, with its first actions taken.
    fn subscribed(options: ConsumerOptions, partitions: u32) -> Self {
        let mut test = Self::new(options, partitions, None);
        test.actions();
        for segment in 0..u64::from(partitions) {
            test.consumer.on_subscribed(segment, 1, 7);
        }
        test.actions();
        test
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
        let connect = Action::Connect { segment, generation: generation + 1, topic: partition(segment) };
        assert_eq!(self.actions(), [connect]);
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

/// Java `MultiTopicsConsumerImpl`'s subscribe: the first partition whose subscribe fails fails the consumer's, and
/// the others close, those still subscribing too, without asking for a message.
#[test]
fn the_first_partition_refused_fails_the_subscribe_and_closes_the_others() {
    let mut t = Parts::new(options(), 3, None);
    t.actions();
    t.consumer.on_subscribed(0, 1, 7);
    let refused = RegisterError::Server { error: ServerError::AuthorizationError, message: "no".into() };
    t.consumer.on_subscribe_failed(1, 1, refused.clone(), t.now);
    let closing = Action::CloseConsumer { segment: 0, generation: 1 };
    assert_eq!(t.actions(), [Action::Subscribed(Err(refused)), closing]);
    assert!(t.consumer.is_closed());
    // Closed unused once it has subscribed.
    t.consumer.on_subscribed(2, 1, 7);
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 2, generation: 1 }]);
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);

    // Closed as it subscribes, it doesn't tell how the subscribe went.
    let mut t = Parts::new(options(), 2, None);
    t.actions();
    t.consumer.on_subscribed(0, 1, 7);
    t.consumer.close();
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 0, generation: 1 }]);
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}

/// Each partition's consumer holds the receiver queue, or its share of what they all may hold if less, as Java's do
/// with `maxTotalReceiverQueueSizeAcrossPartitions`, though at least one message. A partition added later holds its
/// share over the new count, where Java's holds the whole receiver queue.
#[test]
fn each_partition_holds_its_share_of_the_receiver_queue() {
    let mut t = Parts::new(ConsumerOptions { receiver_queue_size: 30_000, ..options() }, 2, None);
    t.actions();
    t.consumer.on_subscribed(0, 1, 7);
    t.consumer.on_subscribed(1, 1, 7);
    assert_eq!(flows(&t.actions()), [(0, 25_000), (1, 25_000)]);
    t.consumer.on_partition_count(Some(4), t.now);
    t.actions();
    t.consumer.on_subscribed(2, 1, 7);
    t.consumer.on_subscribed(3, 1, 7);
    assert_eq!(flows(&t.actions()), [(2, 12_500), (3, 12_500)]);

    for (partitions, total_queue_size, held) in [(1, 50_000, 30_000), (2, 10, 5), (2, 1, 1), (2, 0, 1)] {
        let options = ConsumerOptions { receiver_queue_size: 30_000, ..options() };
        let mut t = Parts::with(options, Partitioning { partitions, total_queue_size, update_interval: None });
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
    let mut consumer = ClassicConsumer::new(options(), topic.clone(), Instant::now());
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
    let mut t = Parts::subscribed(options(), 3);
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
    t.consumer.on_partition_count(Some(4), t.now);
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
        let ids = (0..3).map(|partition| id_of(partition, first + i64::from(partition))).collect();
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
    assert_eq!(t.actions(), [Action::LastMessageIds { call: 2, ids: Ok(vec![none(0, -1), none(1, -1), first]) }]);
}

/// A partition that isn't subscribed is asked once it is again, as Java's consumer waits for its connection. A
/// partition added since the call isn't asked, and the call goes on if it gets no consumer.
#[test]
fn the_last_message_ids_wait_for_the_partitions_to_subscribe_again() {
    let mut t = Parts::subscribed(options(), 2);
    t.consumer.on_disconnected(1, 1, t.now);
    let deadline = t.now + Duration::from_secs(1);
    assert_eq!(t.consumer.last_message_ids(t.now), Ok(0));
    assert_eq!(t.actions(), [last_id(0, 1, 0)]);
    t.consumer.on_answer(0, 1, Answer::LastMessageId { call: 0, id: Ok(id_of(0, 5)) }, t.now);
    t.consumer.on_partition_count(Some(4), t.now);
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
    assert_eq!(t.actions(), [Action::LastMessageIds { call: 0, ids: Ok(vec![id_of(0, 5), id_of(1, 6)]) }]);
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
/// with the partition's segment.
#[test]
fn passes_on_the_news_of_each_partitions_active_consumer() {
    let failover = ConsumerOptions { sub_type: SubType::Failover, ..options() };
    let mut t = Parts::subscribed(failover, 3);
    t.consumer.on_active_consumer_change(2, 1, true);
    t.consumer.on_active_consumer_change(0, 1, false);
    let news = [
        Action::ActiveConsumerChange { segment: 2, active: true },
        Action::ActiveConsumerChange { segment: 0, active: false },
    ];
    assert_eq!(t.actions(), news);
}

/// Java `PartitionedProducerConsumerTest.testAutoUpdatePartitionsForProducerConsumer`: every interval, it asks for
/// the partition count, one lookup at a time, and subscribes on the partitions added since. They wait for each other
/// before they ask for messages, and the subscribe isn't told again. A failed lookup, and a count that shrank, change
/// nothing.
#[test]
fn subscribes_on_the_partitions_added_since() {
    let minute = Duration::from_secs(60);
    let mut t = Parts::new(options(), 2, Some(minute));
    t.actions();
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + minute));
    t.advance(minute);
    // Not before it has subscribed.
    assert_eq!(t.consumer.poll_partition_lookup(), None);
    t.consumer.on_subscribed(0, 1, 7);
    t.consumer.on_subscribed(1, 1, 7);
    t.actions();
    t.advance(minute);
    assert_eq!(t.consumer.poll_partition_lookup(), Some(TOPIC.into()));
    assert_eq!(t.consumer.poll_partition_lookup(), None);
    t.advance(minute);
    assert_eq!(t.consumer.poll_partition_lookup(), None, "one lookup at a time");
    t.consumer.on_partition_count(None, t.now);
    t.consumer.on_partition_count(Some(1), t.now);
    assert_eq!(t.actions(), []);
    t.advance(minute);
    assert_eq!(t.consumer.poll_partition_lookup(), Some(TOPIC.into()));
    t.consumer.on_partition_count(Some(4), t.now);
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
/// consumer, and the consumer goes on with the others.
#[test]
fn a_partition_added_later_that_fails_gets_no_consumer() {
    let mut t = Parts::new(options(), 1, Some(Duration::from_secs(60)));
    t.actions();
    t.consumer.on_subscribed(0, 1, 7);
    t.actions();
    t.consumer.on_partition_count(Some(3), t.now);
    t.actions();
    let refused = RegisterError::Server { error: ServerError::AuthorizationError, message: "no".into() };
    t.consumer.on_subscribe_failed(1, 1, refused, t.now);
    assert_eq!(t.actions(), []);
    t.consumer.on_subscribed(2, 1, 7);
    assert_eq!(flows(&t.actions()), [(2, 4)]);
    assert!(!t.consumer.is_closed());
    t.consumer.close();
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions().last(), Some(&Action::CloseConsumer { segment: 2, generation: 1 }));
    t.consumer.on_closed(2, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}
