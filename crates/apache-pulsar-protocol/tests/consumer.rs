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

//! The segment consumer's state machine, driven by hand: permits, grouped acks, whole batches, duplicates, negative
//! acks, the ack timeout, redeliveries, reconnects, failures, close, unsubscribes, seeks, and readers. The scenarios
//! against a simulated broker are in the testkit.

use std::ops::{Range, RangeInclusive};
use std::time::{Duration, Instant};

use apache_pulsar_protocol::connection::ConnectionError;
use apache_pulsar_protocol::consumer::{
    Action, ConsumerOptions, InvalidRanges, KeyShared, ReaderStart, SeekError, SeekTo, SegmentConsumer, StickyRanges,
    UnsubscribeError,
};
use apache_pulsar_protocol::frame::PayloadSection;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::command_ack::{AckType, ValidationError};
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::proto::{
    BaseCommand, CommandMessage, EncryptionKeys, IntRange, KeySharedMode, KeyValue, MessageIdData, MessageMetadata,
    ServerError, SingleMessageMetadata,
};
use buffa::{EnumValue, Message};
use bytes::{BufMut, Bytes, BytesMut};

const TOPIC: &str = "segment://t/n/x/0000-ffff-3";

fn options() -> ConsumerOptions {
    ConsumerOptions {
        subscription: "sub".into(),
        consumer_name: Some("c-seg-3".into()),
        receiver_queue_size: 4,
        ack_group_time: Duration::from_millis(100),
        max_ack_group_size: 3,
        negative_ack_delay: Duration::from_secs(1),
        operation_timeout: Duration::from_secs(1),
        ..Default::default()
    }
}

fn kv(key: &str, value: &str) -> KeyValue {
    KeyValue { key: key.into(), value: value.into(), ..Default::default() }
}

/// A one-message entry at `entry` of ledger 10.
fn single(entry: u64) -> (CommandMessage, PayloadSection) {
    entry_with(entry, MessageMetadata::default(), Bytes::from_static(b"m"), Vec::new())
}

/// A batch of `count` messages at `entry` of ledger 10; `ack_set` as the broker sends it.
fn batch(entry: u64, count: i32, ack_set: Vec<i64>) -> (CommandMessage, PayloadSection) {
    compacted(entry, &vec![false; count as usize], ack_set)
}

/// A batch at `entry` of ledger 10 with a message for each of `out`, compacted out where it says so.
fn compacted(entry: u64, out: &[bool], ack_set: Vec<i64>) -> (CommandMessage, PayloadSection) {
    let mut payload = BytesMut::new();
    for &compacted_out in out {
        let single =
            SingleMessageMetadata { payload_size: 1, compacted_out: Some(compacted_out), ..Default::default() };
        payload.put_u32(single.encoded_len());
        payload.put_slice(&single.encode_to_vec());
        payload.put_u8(b'm');
    }
    let metadata = MessageMetadata { num_messages_in_batch: Some(out.len() as i32), ..Default::default() };
    entry_with(entry, metadata, payload.freeze(), ack_set)
}

fn entry_with(
    entry: u64,
    metadata: MessageMetadata,
    payload: Bytes,
    ack_set: Vec<i64>,
) -> (CommandMessage, PayloadSection) {
    let message = CommandMessage {
        consumer_id: 7,
        message_id: MessageIdData { ledgerId: 10, entryId: entry, ..Default::default() }.into(),
        ack_set,
        ..Default::default()
    };
    let section = PayloadSection {
        broker_entry_metadata: None,
        checksum_valid: Some(true),
        metadata: metadata.encode_to_vec().into(),
        payload,
    };
    (message, section)
}

fn id(entry: i64, batch_index: i32, batch_size: i32) -> EntryId {
    EntryId { ledger_id: 10, entry_id: entry, partition: -1, batch_index, batch_size }
}

struct Test {
    consumer: SegmentConsumer,
    now: Instant,
}

impl Test {
    fn new(options: ConsumerOptions) -> Self {
        let now = Instant::now();
        Self { consumer: SegmentConsumer::new(options, 3, TOPIC.into(), now), now }
    }

    /// A consumer subscribed as consumer 7, with its first actions taken.
    fn subscribed(options: ConsumerOptions) -> Self {
        let mut test = Self::new(options);
        test.actions();
        test.consumer.on_subscribed(1, 7);
        test.actions();
        test
    }

    fn actions(&mut self) -> Vec<Action> {
        std::iter::from_fn(|| self.consumer.poll_action()).collect()
    }

    fn deliver(&mut self, generation: u64, (message, section): (CommandMessage, PayloadSection)) {
        self.consumer.on_message(generation, &message, &section);
    }

    fn advance(&mut self, by: Duration) {
        self.now += by;
        self.consumer.handle_timeout(self.now);
    }

    fn take(&mut self, n: usize) {
        for _ in 0..n {
            self.consumer.next_message().expect("a message");
        }
    }

    /// Takes every message in: the entry and the batch index of each.
    fn take_all(&mut self) -> Vec<(i64, i32)> {
        let taken = std::iter::from_fn(|| self.consumer.next_message());
        taken.map(|message| (message.id.entry.entry_id, message.id.entry.batch_index)).collect()
    }

    /// Loses the connection, and subscribes again as consumer 7.
    fn reconnect(&mut self) {
        let generation = self.consumer.subscription().expect("a subscription to lose");
        self.consumer.on_disconnected(generation, self.now);
        self.advance(Duration::from_millis(200));
        self.consumer.on_subscribed(generation + 1, 7);
    }
}

fn commands(actions: &[Action]) -> Vec<&BaseCommand> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::Send(command) => Some(&**command),
            _ => None,
        })
        .collect()
}

fn flows(actions: &[Action]) -> Vec<u32> {
    commands(actions)
        .iter()
        .filter(|c| c.r#type == EnumValue::Known(Type::FLOW))
        .map(|c| c.flow.messagePermits)
        .collect()
}

/// Each ack's `(ledger, entry, ack_set)` ids, and its validation error.
type Ack = (Vec<(u64, u64, Vec<i64>)>, Option<ValidationError>);

fn acks(actions: &[Action]) -> Vec<Ack> {
    commands(actions)
        .iter()
        .filter(|c| c.r#type == EnumValue::Known(Type::ACK))
        .map(|c| {
            let ids = c.ack.message_id.iter().map(|id| (id.ledgerId, id.entryId, id.ack_set.clone())).collect();
            (ids, c.ack.validation_error)
        })
        .collect()
}

fn redelivered(actions: &[Action]) -> Vec<Vec<u64>> {
    commands(actions)
        .iter()
        .filter(|c| c.r#type == EnumValue::Known(Type::REDELIVER_UNACKNOWLEDGED_MESSAGES))
        .map(|c| c.redeliverUnacknowledgedMessages.message_ids.iter().map(|id| id.entryId).collect())
        .collect()
}

/// Each redelivery request's entries, and its epoch: none for every message not acknowledged.
fn requests(actions: &[Action]) -> Vec<(Vec<u64>, Option<u64>)> {
    let requests = commands(actions).into_iter().map(|command| &command.redeliverUnacknowledgedMessages);
    let requests = requests.filter(|request| request.is_set());
    requests.map(|r| (r.message_ids.iter().map(|id| id.entryId).collect(), r.consumer_epoch)).collect()
}

/// An entry as the broker sends it to a consumer of an Exclusive or Failover subscription, with the epoch it has.
fn of_epoch(epoch: u64, (message, section): (CommandMessage, PayloadSection)) -> (CommandMessage, PayloadSection) {
    (CommandMessage { consumer_epoch: Some(epoch), ..message }, section)
}

#[test]
fn the_defaults_are_javas() {
    let options = ConsumerOptions::default();
    assert_eq!((options.sub_type, options.initial_position), (SubType::Shared, InitialPosition::Latest));
    assert_eq!((options.receiver_queue_size, options.max_ack_group_size), (1000, 1000));
    assert_eq!(
        (options.ack_group_time, options.negative_ack_delay),
        (Duration::from_millis(100), Duration::from_secs(60))
    );
    // None, and its tick if there is one.
    assert_eq!((options.ack_timeout, options.ack_timeout_tick), (Duration::ZERO, Duration::from_secs(1)));
    // On since 4.1, off before.
    assert!(options.batch_index_acks);
    assert_eq!(options.operation_timeout, Duration::from_secs(30));
}

#[test]
fn subscribes_and_grants_permits_as_messages_are_taken() {
    let mut options = options();
    options.priority_level = Some(2);
    options.properties = vec![("role".into(), "worker".into())];
    options.subscription_properties = vec![("team".into(), "a".into())];
    let mut t = Test::new(options);
    assert_eq!(t.consumer.topic(), TOPIC);
    assert_eq!(t.actions(), [Action::Connect { generation: 1 }]);
    let command = t.consumer.subscribe_command(7);
    let subscribe = &command.subscribe;
    assert_eq!((subscribe.topic.as_str(), subscribe.subscription.as_str(), subscribe.consumer_id), (TOPIC, "sub", 7));
    assert_eq!((subscribe.subType, subscribe.consumer_name.as_deref()), (SubType::Shared, Some("c-seg-3")));
    assert_eq!((subscribe.initialPosition, subscribe.priority_level), (Some(InitialPosition::Latest), Some(2)));
    assert_eq!(
        (subscribe.metadata.clone(), subscribe.subscription_properties.clone()),
        (vec![kv("role", "worker")], vec![kv("team", "a")])
    );

    t.consumer.on_subscribed(1, 7);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert_eq!(flows(&actions), [4]);
    for entry in 0..3 {
        t.deliver(1, single(entry));
    }
    assert_eq!(t.consumer.available(), 3);
    let first = t.consumer.next_message().unwrap();
    assert_eq!((first.id.segment_id, first.id.entry.entry_id), (3, 0));
    assert!(t.actions().is_empty());
    // Half the receiver queue taken: as many permits again.
    t.take(1);
    assert_eq!(flows(&t.actions()), [2]);
    t.take(1);
    assert!(t.consumer.next_message().is_none());
    assert!(t.actions().is_empty());
}

/// Java `ConsumerQueuePermitTest.testParentInitializesQueuePermitsOnce`, only on master: a consumer held back, as the
/// classic consumer holds those of a partitioned topic's partitions, subscribes and asks for no message. Released, it
/// grants the receiver queue, once however often it is released; then on each subscribe, as any consumer does.
#[test]
fn a_held_consumer_asks_for_messages_once_released() {
    let mut t = Test::new(options());
    t.consumer.hold();
    t.actions();
    t.consumer.on_subscribed(1, 7);
    assert_eq!(t.actions(), [Action::Subscribed(Ok(()))]);
    t.consumer.release();
    t.consumer.release();
    assert_eq!(flows(&t.actions()), [4]);
    t.reconnect();
    t.consumer.release();
    assert_eq!(flows(&t.actions()), [4]);

    // Released before it subscribes: as it subscribes.
    let mut t = Test::new(options());
    t.consumer.hold();
    t.consumer.release();
    t.actions();
    t.consumer.on_subscribed(1, 7);
    assert_eq!(flows(&t.actions()), [4]);
}

/// Java `ConsumerQueuePermitTest.testStaleInitializationDoesNotBypassParentOnSameConnection`, only on master: a held
/// consumer that subscribes again before it is released still waits, then grants the receiver queue once. One whose
/// new subscription waits for the answer to a seek grants it with the answer, not before.
#[test]
fn a_held_consumer_that_subscribes_again_still_waits() {
    let mut t = Test::new(options());
    t.consumer.hold();
    t.actions();
    t.consumer.on_subscribed(1, 7);
    t.reconnect();
    assert!(flows(&t.actions()).is_empty());
    t.consumer.release();
    assert_eq!(flows(&t.actions()), [4]);

    let mut t = Test::new(options());
    t.consumer.hold();
    t.actions();
    t.consumer.on_subscribed(1, 7);
    t.consumer.seek(SeekTo::PublishTime(1), t.now).unwrap();
    t.reconnect();
    t.consumer.release();
    assert!(flows(&t.actions()).is_empty());
    t.consumer.on_sought(1, Ok(()));
    assert_eq!(flows(&t.actions()), [4]);

    // A seek sent as it subscribed, on the same subscription: released, it grants the receiver queue at once, as one
    // not held does as it subscribes.
    let mut t = Test::new(options());
    t.consumer.hold();
    t.consumer.seek(SeekTo::PublishTime(1), t.now).unwrap();
    t.actions();
    t.consumer.on_subscribed(1, 7);
    t.consumer.release();
    assert_eq!(flows(&t.actions()), [4]);
    t.consumer.on_sought(1, Ok(()));
    assert!(t.actions().iter().all(|action| !matches!(action, Action::Send(command) if command.flow.is_set())));
}

/// The broker counts every message it delivers against the permits, those the consumer leaves out too. It delivers none
/// of those it says are acknowledged already.
#[test]
fn messages_left_out_count_as_taken() {
    let mut t = Test::subscribed(options());
    // Two of three acknowledged already.
    t.deliver(1, batch(0, 3, vec![0b001]));
    assert_eq!((t.consumer.available(), flows(&t.actions())), (1, vec![]));
    // Two of three compacted out.
    t.deliver(1, compacted(0, &[true, false, true], Vec::new()));
    assert_eq!((t.consumer.available(), flows(&t.actions())), (2, vec![2]));
    // A corrupt entry is dropped with the reason.
    let (message, mut section) = single(1);
    section.checksum_valid = Some(false);
    t.consumer.on_message(1, &message, &section);
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![])], Some(ValidationError::ChecksumMismatch))]);
    // An encrypted one is left for another consumer.
    let encrypted = MessageMetadata { encryption_keys: vec![EncryptionKeys::default()], ..Default::default() };
    t.deliver(1, entry_with(2, encrypted, Bytes::from_static(b"?"), Vec::new()));
    let actions = t.actions();
    assert!(acks(&actions).is_empty());
    assert_eq!(flows(&actions), [2]);
}

#[test]
fn acks_go_out_together() {
    let mut t = Test::subscribed(options());
    t.consumer.acknowledge(&id(0, -1, 0), t.now);
    t.consumer.acknowledge(&id(1, -1, 0), t.now);
    assert!(t.actions().is_empty());
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + Duration::from_millis(100)));
    // The group is full: out at once.
    t.consumer.acknowledge(&id(2, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![]), (10, 1, vec![]), (10, 2, vec![])], None)]);
    assert_eq!(t.consumer.poll_timeout(), None);

    // An index of a batch, then the rest of it: whole entries first, then batch indexes.
    t.consumer.acknowledge(&id(5, 0, 3), t.now);
    t.consumer.acknowledge(&id(4, -1, 0), t.now);
    t.advance(Duration::from_millis(99));
    assert!(t.actions().is_empty());
    t.advance(Duration::from_millis(1));
    assert_eq!(acks(&t.actions()), [(vec![(10, 4, vec![]), (10, 5, vec![0b110])], None)]);
    // Once none is left, the whole entry, whatever group the others went in: a broker that keeps no track of the
    // indexes ignored them.
    t.consumer.acknowledge(&id(5, 1, 3), t.now);
    t.consumer.acknowledge(&id(5, 2, 3), t.now);
    // A batch of one is a whole entry.
    t.consumer.acknowledge(&id(6, 0, 1), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 5, vec![]), (10, 6, vec![])], None)]);
    // Every index acknowledged within one group is a whole entry.
    t.consumer.acknowledge(&id(8, 0, 2), t.now);
    t.consumer.acknowledge(&id(8, 1, 2), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 8, vec![])], None)]);
    // Past 64 messages the bitset takes more words.
    for index in 0..65 {
        t.consumer.acknowledge(&id(7, index, 66), t.now);
    }
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 7, vec![0, 0b10])], None)]);
    // A batch of exactly 64 fills one word.
    t.consumer.acknowledge(&id(9, 63, 64), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 9, vec![i64::MAX])], None)]);

    // No group time: each ack goes out alone.
    let mut options = options();
    options.ack_group_time = Duration::ZERO;
    let mut t = Test::subscribed(options);
    t.consumer.acknowledge(&id(0, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![])], None)]);
    // A timer with nothing to send sends nothing.
    t.advance(Duration::from_secs(1));
    assert!(t.actions().is_empty());
}

#[test]
fn acks_made_while_subscribing_go_first() {
    let mut t = Test::new(options());
    t.actions();
    t.consumer.acknowledge(&id(0, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    assert!(t.actions().is_empty());
    t.consumer.on_subscribed(1, 7);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert_eq!(acks(&actions[1..2]), [(vec![(10, 0, vec![])], None)]);
    assert_eq!(flows(&actions[2..]), [4]);
}

/// Go's `TestTimedTrackerIndividualAck`: a group goes out when it is full, or its time after the first ack in it. And
/// `TestNoCacheTracker`: with a group size of 0 or 1, each individual ack goes out at once. With 1, Go sends a cumulative
/// one at once too. It waits for the group time here, as in Java, whose groups count individual acks alone.
#[test]
fn a_group_of_acks_goes_out_full_or_at_its_time() {
    let mut t = Test::subscribed(ConsumerOptions { max_ack_group_size: 1000, ..options() });
    let entries = |actions: &[Action]| -> Vec<usize> { acks(actions).iter().map(|(ids, _)| ids.len()).collect() };
    for entry in 0..999 {
        t.consumer.acknowledge(&id(entry, -1, 0), t.now);
    }
    assert!(t.actions().is_empty());
    t.advance(Duration::from_millis(100));
    assert_eq!(entries(&t.actions()), [999]);
    for entry in 0..1001 {
        t.consumer.acknowledge(&id(entry, -1, 0), t.now);
    }
    assert_eq!(entries(&t.actions()), [1000]);
    t.advance(Duration::from_millis(99));
    t.consumer.acknowledge(&id(1001, -1, 0), t.now);
    assert!(t.actions().is_empty());
    t.advance(Duration::from_millis(1));
    assert_eq!(acks(&t.actions()), [(vec![(10, 1000, vec![]), (10, 1001, vec![])], None)]);

    for max_ack_group_size in [0, 1] {
        let mut t = Test::subscribed(ConsumerOptions { max_ack_group_size, ..exclusive() });
        t.consumer.acknowledge(&id(1, -1, 0), t.now);
        assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![])], None)]);
        t.consumer.acknowledge_cumulative(&id(2, -1, 0), t.now);
        assert_eq!(t.actions().is_empty(), max_ack_group_size == 1);
    }
    let mut t = Test::subscribed(ConsumerOptions { max_ack_group_size: 1, ..exclusive() });
    t.consumer.acknowledge_cumulative(&id(2, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(cumulative_acks(&t.actions()), [(2, vec![])]);
}

/// Go's `TestTrackerPendingAcks`: a group counts entries, however many messages of each are acknowledged.
#[test]
fn a_group_of_acks_counts_entries() {
    let mut t = Test::subscribed(options());
    t.consumer.acknowledge(&id(0, 0, 30), t.now);
    for index in 0..10 {
        t.consumer.acknowledge(&id(1, index, 10), t.now);
    }
    assert!(t.actions().is_empty(), "two entries of three");
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![]), (10, 0, vec![(1 << 30) - 2])], None)]);
}

/// Java's `AcknowledgementsGroupingTrackerTest.testFlushWithoutPendingAcksWritesNothing`, and what
/// `testPeriodicFlushSkipsTrackerWithoutNewAcks` has of it: without acks there is no timer, and nothing to send.
#[test]
fn nothing_goes_out_without_acks() {
    let mut t = Test::subscribed(exclusive());
    assert_eq!(t.consumer.poll_timeout(), None);
    t.advance(Duration::from_secs(10));
    assert!(t.actions().is_empty());
    // A cumulative ack goes out once. It still counts for the duplicates.
    t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(cumulative_acks(&t.actions()), [(1, vec![])]);
    assert_eq!(t.consumer.poll_timeout(), None);
    t.advance(Duration::from_secs(10));
    assert!(t.actions().is_empty());
    t.deliver(1, single(1));
    assert_eq!(t.consumer.available(), 0);
    // An individual ack after that goes with the next group.
    t.consumer.acknowledge(&id(2, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 2, vec![])], None)]);
    t.deliver(1, single(2));
    assert_eq!(t.consumer.available(), 1);
}

/// Java's `AcknowledgementsGroupingTrackerTest.testImmediateAckingTracker` and
/// `testImmediateAcksWaitForTheSubscription`: without grouping, an ack goes out at once. One made while the consumer
/// isn't subscribed waits for the subscription, which the broker would otherwise ignore it without.
#[test]
fn acks_without_grouping_wait_for_the_subscription() {
    let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..exclusive() });
    t.consumer.on_disconnected(1, t.now);
    t.consumer.acknowledge_cumulative(&id(2, -1, 0), t.now);
    t.advance(Duration::from_millis(200));
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }]);
    t.consumer.acknowledge(&id(4, -1, 0), t.now);
    assert!(t.actions().is_empty());
    t.consumer.on_subscribed(2, 8);
    let actions = t.actions();
    assert_eq!(cumulative_acks(&actions[..1]), [(2, vec![])]);
    assert_eq!(acks(&actions[1..2]), [(vec![(10, 4, vec![])], None)]);
    assert_eq!(flows(&actions[2..]), [4]);
    t.consumer.acknowledge(&id(6, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 6, vec![])], None)]);
}

/// Java's `AcknowledgementsGroupingTrackerTest.testAckTracker`, `testBatchAckTracker`, `testAckTrackerMultiAck` and
/// `testBatchAckTrackerMultiAck`, and Go's `TestCachedTracker`: what is delivered again while its ack waits to go out is
/// a duplicate, and so is what the last cumulative ack covers, once it is out too.
#[test]
fn messages_acknowledged_are_duplicates() {
    let given = |t: &mut Test| -> Vec<i64> {
        (1..=6).for_each(|entry| t.deliver(1, single(entry)));
        t.take_all().into_iter().map(|(entry, _)| entry).collect()
    };
    let mut t = Test::subscribed(exclusive());
    assert_eq!(given(&mut t), [1, 2, 3, 4, 5, 6]);
    t.consumer.acknowledge(&id(1, -1, 0), t.now);
    assert_eq!(given(&mut t), [2, 3, 4, 5, 6]);
    t.consumer.acknowledge_cumulative(&id(5, -1, 0), t.now);
    assert_eq!(given(&mut t), [6]);
    t.consumer.acknowledge(&id(6, -1, 0), t.now);
    assert!(given(&mut t).is_empty());
    t.advance(Duration::from_millis(100));
    assert_eq!(given(&mut t), [6], "its ack is out, and the cumulative one is before it");
    // The broker may deliver all of them again on the next subscription, and only then.
    t.reconnect();
    (4..=6).for_each(|entry| t.deliver(2, single(entry)));
    assert_eq!(t.take_all(), [(4, -1), (5, -1), (6, -1)]);
}

/// Go's `TestTimedTrackerIsDuplicate`, and Java's
/// `AcknowledgementsGroupingTrackerTest.testDoIndividualBatchAckNeverAffectIsDuplicate`: in a batch, each message is a
/// duplicate on its own, while its ack waits to go out.
#[test]
fn messages_of_a_batch_acknowledged_are_duplicates() {
    let mut t = Test::subscribed(options());
    t.consumer.acknowledge(&id(0, 0, 3), t.now);
    t.consumer.acknowledge(&id(0, 2, 3), t.now);
    t.deliver(1, batch(0, 3, Vec::new()));
    assert_eq!(t.take_all(), [(0, 1)]);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![0b010])], None)]);
    t.deliver(1, batch(0, 3, Vec::new()));
    assert_eq!(t.take_all(), [(0, 0), (0, 1), (0, 2)]);
    // One whose only message left, for the broker, is a duplicate: the ack still says what this consumer has left.
    t.consumer.acknowledge(&id(1, 0, 3), t.now);
    t.deliver(1, batch(1, 3, vec![0b001]));
    assert_eq!(t.consumer.available(), 0);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![0b110])], None)]);
    // A cumulative ack inside a batch covers the messages up to it.
    let mut t = Test::subscribed(exclusive());
    t.consumer.acknowledge_cumulative(&id(1, 1, 4), t.now);
    t.deliver(1, batch(0, 2, Vec::new()));
    t.deliver(1, batch(1, 4, Vec::new()));
    assert_eq!(t.take_all(), [(1, 2), (1, 3)]);
    // With a group of one the ack is out at once: nothing waits.
    let mut t = Test::subscribed(ConsumerOptions { max_ack_group_size: 1, ..options() });
    t.consumer.acknowledge(&id(0, 0, 10), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![(1 << 10) - 2])], None)]);
    t.deliver(1, batch(0, 10, Vec::new()));
    assert_eq!(t.consumer.available(), 10);
}

/// Go's `TestMessageReceivedAllMessagesDuplicate`: a batch that comes again while its ack waits to go out is dropped
/// whole, and its messages count as taken.
#[test]
fn a_batch_acknowledged_whole_is_a_duplicate() {
    let mut t = Test::subscribed(ConsumerOptions { receiver_queue_size: 20, ..options() });
    t.deliver(1, batch(0, 10, Vec::new()));
    assert_eq!(t.take_all().len(), 10);
    assert_eq!(flows(&t.actions()), [10]);
    for index in 0..10 {
        t.consumer.acknowledge(&id(0, index, 10), t.now);
    }
    t.deliver(1, batch(0, 10, Vec::new()));
    assert_eq!((t.consumer.available(), flows(&t.actions())), (0, vec![10]));
}

/// Go's `TestAckTracker`, `TestAckingMessageIDBatchOne` and `TestAckingMessageIDBatchTwo`, and
/// `TestBatchMessageIDWithAckTracker` with its `NoAckTracker` twins: the last message of a batch to be acknowledged, in
/// any order, acknowledges the whole entry, and without batch-index acks nothing goes out before.
#[test]
fn a_batch_is_acknowledged_whole_with_the_last_of_its_messages() {
    let options = |options| ConsumerOptions { ack_group_time: Duration::ZERO, batch_index_acks: false, ..options };
    let whole = [(vec![(10, 1, vec![])], None)];
    for size in [1, 2, 10, 64, 65, 1000] {
        for backwards in [false, true] {
            let mut t = Test::subscribed(options(self::options()));
            let order = |nth: i32| if backwards { size - 1 - nth } else { nth };
            for nth in 0..size - 1 {
                t.consumer.acknowledge(&id(1, order(nth), size), t.now);
            }
            assert!(t.actions().is_empty());
            t.consumer.acknowledge(&id(1, order(size - 1), size), t.now);
            assert_eq!(acks(&t.actions()), whole);
        }
        // Cumulatively, one by one: until the last, the ack goes up to the entry before.
        let mut t = Test::subscribed(options(exclusive()));
        for index in 0..size - 1 {
            t.consumer.acknowledge_cumulative(&id(1, index, size), t.now);
        }
        let before = if size > 1 { vec![(0, vec![])] } else { vec![] };
        assert_eq!(cumulative_acks(&t.actions()), before);
        t.consumer.acknowledge_cumulative(&id(1, size - 1, size), t.now);
        assert_eq!(cumulative_acks(&t.actions()), [(1, vec![])]);
        // At once.
        let mut t = Test::subscribed(options(exclusive()));
        t.consumer.acknowledge_cumulative(&id(1, size - 1, size), t.now);
        assert_eq!(cumulative_acks(&t.actions()), [(1, vec![])]);
    }
    // Before the first entry of the ledger, as Java writes it.
    let mut t = Test::subscribed(options(exclusive()));
    t.consumer.acknowledge_cumulative(&id(0, 0, 2), t.now);
    assert_eq!(cumulative_acks(&t.actions()), [(u64::MAX, vec![])]);
    // Some of a batch on their own, the others cumulatively.
    let mut t = Test::subscribed(options(exclusive()));
    t.consumer.acknowledge(&id(1, 2, 3), t.now);
    t.consumer.acknowledge_cumulative(&id(1, 1, 3), t.now);
    assert_eq!(cumulative_acks(&t.actions()), [(1, vec![])]);
}

/// Java's `AcknowledgementsGroupingTrackerTest.testDoIndividualBatchAckAsync`: an ack of a part of a batch names the
/// messages left. Each names all that are, as Java's ids of a batch share their ack set: one that goes out after
/// another doesn't bring back what that one acknowledged.
#[test]
fn an_ack_of_a_part_of_a_batch_names_what_is_left() {
    let mut t = Test::subscribed(options());
    t.consumer.acknowledge(&id(1, 3, 10), t.now);
    t.consumer.acknowledge(&id(2, 5, 20), t.now);
    t.advance(Duration::from_millis(100));
    let left = |size: u32, acknowledged: &[u32]| {
        acknowledged.iter().fold((1_i64 << size) - 1, |left, index| left & !(1 << index))
    };
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![left(10, &[3])]), (10, 2, vec![left(20, &[5])])], None)]);
    t.consumer.acknowledge(&id(1, 7, 10), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![left(10, &[3, 7])])], None)]);
    // Once a cumulative ack covers the batch there is nothing left to say of it.
    let mut t = Test::subscribed(exclusive());
    t.consumer.acknowledge(&id(1, 3, 10), t.now);
    t.consumer.acknowledge_cumulative(&id(2, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    let actions = t.actions();
    assert_eq!((commands(&actions).len(), cumulative_acks(&actions)), (1, vec![(2, vec![])]));
}

/// Java's `ConsumerImplTest.testGetMessageAtSyncsAckSetInMessageIdWithBrokerAckSet`: of a batch delivered without the
/// messages that the broker has acknowledged, or that were compacted out, those delivered are what is left to
/// acknowledge.
#[test]
fn a_batch_delivered_in_part_is_whole_with_what_was_delivered() {
    for delivered in [batch(0, 3, vec![0b110]), compacted(0, &[true, false, false], Vec::new())] {
        let mut t = Test::subscribed(options());
        t.deliver(1, delivered);
        assert_eq!(t.take_all(), [(0, 1), (0, 2)]);
        t.consumer.acknowledge(&id(0, 1, 3), t.now);
        t.advance(Duration::from_millis(100));
        assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![0b100])], None)]);
        t.consumer.acknowledge(&id(0, 2, 3), t.now);
        t.advance(Duration::from_millis(100));
        assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![])], None)]);
    }
    // Delivered whole again, it is to acknowledge whole again: what was acknowledged before doesn't count.
    let mut t = Test::subscribed(options());
    t.consumer.acknowledge(&id(0, 0, 2), t.now);
    t.reconnect();
    t.actions();
    t.deliver(2, batch(0, 2, Vec::new()));
    t.consumer.acknowledge(&id(0, 1, 2), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![0b01])], None)]);
}

/// A batch whose messages are acknowledged before and after a connection loss is acknowledged whole, before the
/// permits that let the broker deliver it again.
#[test]
fn a_batch_finished_while_disconnected_goes_out_whole() {
    let mut t = Test::subscribed(ConsumerOptions { batch_index_acks: false, ..options() });
    for entry in 0..2 {
        t.deliver(1, batch(entry, 2, Vec::new()));
        t.take(2);
        t.consumer.acknowledge(&id(entry as i64, 0, 2), t.now);
    }
    t.actions();
    t.consumer.on_disconnected(1, t.now);
    t.consumer.acknowledge(&id(0, 1, 2), t.now);
    t.advance(Duration::from_millis(200));
    t.consumer.on_subscribed(2, 8);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Connect { generation: 2 });
    assert_eq!(acks(&actions[1..2]), [(vec![(10, 0, vec![])], None)]);
    assert_eq!(flows(&actions[2..]), [4]);
    // So is one whose last message is acknowledged before the broker delivers it again.
    t.consumer.acknowledge(&id(1, 1, 2), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![])], None)]);
}

/// An application can make an id from bytes, with an index past the end of its batch. As Java's `BitSet` takes it, it
/// acknowledges no message on its own, and every message of the batch cumulatively.
#[test]
fn an_index_past_the_end_of_its_batch() {
    let mut t = Test::subscribed(exclusive());
    t.consumer.acknowledge(&id(1, 200, 3), t.now);
    // Nor are the messages past the end of what the id says the batch is left to acknowledge.
    t.deliver(1, batch(1, 130, Vec::new()));
    assert_eq!(t.take_all(), [(1, 0), (1, 1), (1, 2)]);
    t.consumer.acknowledge(&id(2, 200, 3), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![0b111, 0, 0]), (10, 2, vec![0b111])], None)]);
    t.consumer.acknowledge_cumulative(&id(2, 200, 3), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(cumulative_acks(&t.actions()), [(2, vec![])]);
}

/// What the consumer keeps of the batches acknowledged in part is bounded: it forgets the first ones, which are then
/// acknowledged whole only if every message of theirs is again.
#[test]
fn the_batches_tracked_are_bounded() {
    let mut t = Test::subscribed(ConsumerOptions { batch_index_acks: false, max_ack_group_size: 1000, ..options() });
    let mut acknowledge = |entry: i64, indexes: Range<i32>| {
        for index in indexes {
            t.consumer.acknowledge(&id(entry, index, 3), t.now);
        }
    };
    for entry in 0..50_000 {
        acknowledge(entry, 0..1);
    }
    // Another message of one of them takes no more room, and one acknowledged whole makes some.
    acknowledge(7, 1..3);
    acknowledge(50_000, 0..1);
    acknowledge(0, 1..3);
    // One too many: the first goes.
    acknowledge(50_001, 0..1);
    acknowledge(50_002, 0..1);
    acknowledge(1, 1..3);
    acknowledge(50_002, 1..3);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![]), (10, 7, vec![]), (10, 50_002, vec![])], None)]);
}

#[test]
fn negative_acks_ask_for_their_entries_again() {
    let mut t = Test::subscribed(options());
    // Two messages of one batch: one entry.
    t.consumer.negative_acknowledge(&id(0, 0, 2), t.now);
    t.consumer.negative_acknowledge(&id(0, 1, 2), t.now);
    t.consumer.negative_acknowledge(&id(1, -1, 0), t.now);
    // Acknowledged after all.
    t.consumer.acknowledge(&id(1, -1, 0), t.now);
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + Duration::from_millis(100)));
    t.advance(Duration::from_millis(999));
    assert!(redelivered(&t.actions()).is_empty());
    t.advance(Duration::from_millis(1));
    assert_eq!(redelivered(&t.actions()), [vec![0]]);
    assert_eq!(t.consumer.poll_timeout(), None);

    // A thousand entries a request.
    for entry in 0..1001 {
        t.consumer.negative_acknowledge(&id(entry, -1, 0), t.now);
    }
    t.advance(Duration::from_secs(1));
    let requests = redelivered(&t.actions());
    assert_eq!(requests.iter().map(Vec::len).collect::<Vec<_>>(), [1000, 1]);

    // Without a subscription, the broker delivers them again anyway.
    t.consumer.negative_acknowledge(&id(9, -1, 0), t.now);
    t.consumer.on_disconnected(1, t.now);
    t.advance(Duration::from_secs(1));
    assert!(redelivered(&t.actions()).is_empty());
}

/// Go's `TestNacksTracker` and `TestNacksWithBatchesTracker`: entries are asked for once the delay is over, each once
/// however many of its messages were negatively acknowledged. The first of them sets the time.
#[test]
fn each_entry_negatively_acknowledged_is_asked_for_once() {
    let mut t = Test::subscribed(options());
    for index in 1..=3 {
        t.consumer.negative_acknowledge(&id(1, index, 4), t.now);
    }
    t.consumer.negative_acknowledge(&id(2, 1, 4), t.now);
    t.advance(Duration::from_millis(500));
    t.consumer.negative_acknowledge(&id(1, 0, 4), t.now);
    t.advance(Duration::from_millis(500));
    assert_eq!(requests(&t.actions()), [(vec![1, 2], None)]);
    t.advance(Duration::from_secs(10));
    assert!(t.actions().is_empty());
}

/// Java's `NegativeAcksTracker` waits 100 ms at least.
#[test]
fn a_negative_ack_waits_a_tenth_of_a_second_at_least() {
    let mut t = Test::subscribed(ConsumerOptions { negative_ack_delay: Duration::ZERO, ..options() });
    t.consumer.negative_acknowledge(&id(1, -1, 0), t.now);
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + Duration::from_millis(100)));
    t.advance(Duration::from_millis(99));
    assert!(t.actions().is_empty());
    t.advance(Duration::from_millis(1));
    assert_eq!(requests(&t.actions()), [(vec![1], None)]);
}

/// The ack of a message doesn't cancel the negative ack of another one in its batch. The last one's does, as nothing is
/// left to ask for, and so does a cumulative ack past it.
#[test]
fn an_ack_leaves_the_negative_acks_of_the_others_in_its_batch() {
    let mut t = Test::subscribed(options());
    for entry in 0..2 {
        t.consumer.negative_acknowledge(&id(entry, 0, 2), t.now);
        t.consumer.acknowledge(&id(entry, 1, 2), t.now);
    }
    t.consumer.acknowledge(&id(1, 0, 2), t.now);
    t.advance(Duration::from_secs(1));
    assert_eq!(requests(&t.actions()), [(vec![0], None)]);

    let mut t = Test::subscribed(exclusive());
    t.consumer.negative_acknowledge(&id(1, 0, 2), t.now);
    t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
    t.advance(Duration::from_secs(1));
    assert!(requests(&t.actions()).is_empty());
    // One up to a message of the batch leaves the others.
    t.consumer.negative_acknowledge(&id(2, 1, 2), t.now);
    t.consumer.acknowledge_cumulative(&id(2, 0, 2), t.now);
    t.advance(Duration::from_secs(1));
    assert_eq!(requests(&t.actions()), [(vec![], Some(1))]);
}

/// A batch comes back whole: the messages of it still in go, and count as taken. Those of other entries stay. The acks
/// still waiting go out first, since the broker would otherwise deliver again what they acknowledge.
#[test]
fn asking_for_an_entry_again_drops_what_is_in_of_it() {
    let mut t = Test::subscribed(ConsumerOptions { receiver_queue_size: 8, ..options() });
    for delivered in [batch(0, 3, Vec::new()), single(1), batch(2, 2, Vec::new())] {
        t.deliver(1, delivered);
    }
    t.take(1);
    t.consumer.negative_acknowledge(&id(0, 0, 3), t.now);
    t.consumer.negative_acknowledge(&id(2, 0, 2), t.now);
    t.advance(Duration::from_millis(950));
    t.consumer.acknowledge(&id(0, 1, 3), t.now);
    t.actions();
    t.advance(Duration::from_millis(50));
    let actions = t.actions();
    assert_eq!(acks(&actions[..1]), [(vec![(10, 0, vec![0b101])], None)]);
    assert_eq!(requests(&actions[1..2]), [(vec![0, 2], None)]);
    assert_eq!(flows(&actions[2..]), [5], "one taken, two dropped of each batch");
    assert_eq!(t.take_all(), [(1, -1)]);
    // The ids that the application has from before still acknowledge their batch, as Java's do.
    t.consumer.acknowledge(&id(0, 0, 3), t.now);
    t.consumer.acknowledge(&id(0, 2, 3), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![])], None)]);
}

/// Java's `redeliverUnacknowledgedMessages()` on a Shared subscription: everything not acknowledged is asked for, with
/// no id and no epoch. The messages in go, and what waited to be asked for.
#[test]
fn everything_is_asked_for_again() {
    let mut t = Test::subscribed(ConsumerOptions { ack_timeout: Duration::from_secs(5), ..options() });
    t.deliver(1, batch(0, 3, Vec::new()));
    t.deliver(1, single(1));
    t.take(1);
    t.consumer.negative_acknowledge(&id(0, 0, 3), t.now);
    t.take(1);
    t.actions();
    t.consumer.acknowledge(&id(0, 1, 3), t.now);
    t.consumer.redeliver_unacknowledged();
    let actions = t.actions();
    assert_eq!(acks(&actions[..1]), [(vec![(10, 0, vec![0b101])], None)]);
    assert_eq!(requests(&actions[1..2]), [(vec![], None)]);
    assert_eq!(flows(&actions[2..]), [2], "those dropped");
    assert_eq!((t.consumer.available(), t.consumer.poll_timeout()), (0, None));
    // A message on its way carries no epoch, and is taken: it may come twice, as in Java.
    t.deliver(1, single(1));
    assert_eq!(t.take_all(), [(1, -1)]);
    // Only what the application took since is held for the ack timeout.
    for _ in 0..6 {
        t.advance(Duration::from_secs(1));
    }
    assert_eq!(requests(&t.actions()), [(vec![1], None)]);
    // The ids that the application has from before still acknowledge their batch, as Java's do.
    t.consumer.acknowledge(&id(0, 0, 3), t.now);
    t.consumer.acknowledge(&id(0, 2, 3), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![])], None)]);
}

/// On an Exclusive or Failover subscription, a negative ack asks for everything again, from a new epoch. What carries an
/// earlier one was on its way: it is dropped, and counts as taken.
#[test]
fn a_negative_ack_starts_a_new_epoch_in_order() {
    for sub_type in [SubType::Exclusive, SubType::Failover] {
        let mut t = Test::new(ConsumerOptions { sub_type, ..options() });
        let epoch = |t: &Test| t.consumer.subscribe_command(7).subscribe.consumer_epoch;
        assert_eq!(epoch(&t), Some(0));
        t.actions();
        t.consumer.on_subscribed(1, 7);
        for entry in 0..3 {
            t.deliver(1, of_epoch(0, single(entry)));
        }
        t.take(2);
        t.consumer.negative_acknowledge(&id(1, -1, 0), t.now);
        t.consumer.negative_acknowledge(&id(0, -1, 0), t.now);
        t.actions();
        t.advance(Duration::from_secs(1));
        assert_eq!(requests(&t.actions()), [(vec![], Some(1))], "once");
        assert_eq!(t.consumer.available(), 0);
        t.deliver(1, of_epoch(0, batch(3, 2, Vec::new())));
        assert_eq!((t.consumer.available(), flows(&t.actions())), (0, vec![3]), "the one in, and these two");
        t.deliver(1, of_epoch(1, single(0)));
        // A broker that says nothing of epochs, as for a compacted topic's reader.
        t.deliver(1, single(1));
        assert_eq!(t.take_all(), [(0, -1), (1, -1)]);
        // The next subscription starts from it.
        assert_eq!(epoch(&t), Some(1));
    }
}

/// Java's `MessageRedeliveryOwnBrokerTest.testRedeliveryWhileReconnecting`: asking for everything again while the
/// subscribe is in flight, with the epoch it was sent with, must not have the consumer drop what that subscription
/// delivers. The broker delivers everything then in any case.
#[test]
fn nothing_is_asked_for_again_while_not_subscribed() {
    let mut t = Test::subscribed(exclusive());
    t.consumer.redeliver_unacknowledged();
    assert_eq!(requests(&t.actions()), [(vec![], Some(1))]);
    t.consumer.on_disconnected(1, t.now);
    t.consumer.redeliver_unacknowledged();
    t.advance(Duration::from_millis(200));
    let sent = t.consumer.subscribe_command(7).subscribe.consumer_epoch;
    t.consumer.redeliver_unacknowledged();
    t.consumer.on_subscribed(2, 7);
    assert!(requests(&t.actions()).is_empty());
    t.deliver(2, of_epoch(sent.unwrap(), single(0)));
    assert_eq!(t.take_all(), [(0, -1)]);
}

/// The broker delivers again what isn't acknowledged on a new subscription, at once: what waited to be asked for on the
/// last one, or while there was none, isn't any more. On an Exclusive subscription, asking would have everything
/// delivered twice.
#[test]
fn a_new_subscription_forgets_what_waited_to_be_asked_for() {
    let mut t = Test::subscribed(ConsumerOptions { ack_timeout: Duration::from_secs(1), ..exclusive() });
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.take(2);
    t.consumer.negative_acknowledge(&id(0, -1, 0), t.now);
    t.reconnect();
    assert_eq!(t.consumer.poll_timeout(), None);
    t.consumer.on_disconnected(2, t.now);
    t.consumer.negative_acknowledge(&id(1, -1, 0), t.now);
    t.advance(Duration::from_millis(200));
    t.consumer.on_subscribed(3, 7);
    t.advance(Duration::from_secs(10));
    assert!(requests(&t.actions()).is_empty());
}

/// Java's `UnAckedMessageTrackerTest.testAckTimeoutReportsAllRedeliveredMessages`: with a timeout of 300 ms and a tick
/// of 100, an entry times out at the fourth tick after the application took it. On an Exclusive or Failover
/// subscription everything is asked for again then, and nothing is held any more; on the others, that entry alone.
#[test]
fn an_entry_times_out_at_the_first_tick_past_its_timeout() {
    for sub_type in [SubType::Exclusive, SubType::Failover, SubType::Shared, SubType::Key_Shared] {
        let (ack_timeout, ack_timeout_tick) = (Duration::from_millis(300), Duration::from_millis(100));
        let mut t = Test::subscribed(ConsumerOptions { sub_type, ack_timeout, ack_timeout_tick, ..options() });
        assert_eq!(t.consumer.poll_timeout(), None, "nothing is held");
        t.deliver(1, single(1));
        t.deliver(1, single(2));
        t.take(1);
        t.advance(Duration::ZERO);
        t.take(1);
        t.actions();
        // The time it waits for doesn't move with what the application takes, nor when something else wakes it.
        assert_eq!(t.consumer.poll_timeout(), Some(t.now + ack_timeout_tick));
        t.advance(ack_timeout_tick / 2);
        assert_eq!(t.consumer.poll_timeout(), Some(t.now + ack_timeout_tick / 2));
        t.advance(ack_timeout_tick / 2);
        t.advance(ack_timeout_tick);
        assert!(t.actions().is_empty());
        t.advance(ack_timeout_tick);
        let in_order = matches!(sub_type, SubType::Exclusive | SubType::Failover);
        let expected = if in_order { (vec![], Some(1)) } else { (vec![1], None) };
        assert_eq!(requests(&t.actions()), [expected]);
        t.advance(ack_timeout_tick);
        let expected = if in_order { vec![] } else { vec![(vec![2], None)] };
        assert_eq!(requests(&t.actions()), expected);
        assert_eq!(t.consumer.poll_timeout(), None);
    }
}

/// Java's `UnAckedMessageTrackerTest.testAddAndRemove`, and `UnAcknowledgedMessagesTimeoutTest.testSingleMessageBatch`:
/// an entry is held from the first of its messages that the application takes, and the others don't start its timeout
/// again. Acknowledged whole, a batch of one by its only message, it isn't any more.
#[test]
fn an_entry_is_held_until_it_is_acknowledged_whole() {
    let with_timeout = |options| ConsumerOptions { ack_timeout: Duration::from_secs(2), ..options };
    let mut t = Test::subscribed(with_timeout(options()));
    t.deliver(1, batch(0, 3, Vec::new()));
    t.deliver(1, batch(1, 1, Vec::new()));
    t.take(1);
    t.advance(Duration::ZERO);
    t.advance(Duration::from_secs(1));
    t.take(3);
    t.consumer.acknowledge(&id(0, 0, 3), t.now);
    t.consumer.acknowledge(&id(0, 1, 3), t.now);
    t.consumer.acknowledge(&id(1, 0, 1), t.now);
    t.advance(Duration::from_secs(1));
    assert_eq!(requests(&t.actions()), [(vec![0], None)]);
    assert_eq!(t.consumer.poll_timeout(), None);

    let mut t = Test::subscribed(with_timeout(options()));
    t.deliver(1, batch(0, 2, Vec::new()));
    t.take(2);
    t.consumer.acknowledge(&id(0, 0, 2), t.now);
    t.consumer.acknowledge(&id(0, 1, 2), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(t.consumer.poll_timeout(), None);

    // A cumulative ack leaves the batch it doesn't cover whole, unlike Java's, which stops tracking it.
    let mut t = Test::subscribed(with_timeout(exclusive()));
    t.deliver(1, single(0));
    t.deliver(1, batch(1, 2, Vec::new()));
    t.take(2);
    t.consumer.acknowledge_cumulative(&id(1, 0, 2), t.now);
    for _ in 0..=2 {
        t.advance(Duration::from_secs(1));
    }
    assert_eq!(requests(&t.actions()), [(vec![], Some(1))]);
    let mut t = Test::subscribed(with_timeout(exclusive()));
    t.deliver(1, single(0));
    t.deliver(1, batch(1, 2, Vec::new()));
    t.take(3);
    t.consumer.acknowledge_cumulative(&id(1, 1, 2), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(t.consumer.poll_timeout(), None);
}

/// A tick longer than the timeout is the timeout, as in Java.
#[test]
fn a_tick_is_no_longer_than_the_ack_timeout() {
    let ack_timeout = Duration::from_millis(400);
    let mut t = Test::subscribed(ConsumerOptions { ack_timeout, ..options() });
    t.deliver(1, single(0));
    t.take(1);
    t.advance(Duration::ZERO);
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + ack_timeout));
    t.advance(ack_timeout);
    assert_eq!(requests(&t.actions()), [(vec![0], None)]);
}

/// Java's `NegativeAcksTest.testNegativeAcksDeleteFromUnackedTracker`: an entry negatively acknowledged waits for its
/// delay, not for the ack timeout.
#[test]
fn a_negative_ack_takes_its_entry_out_of_the_ack_timeout() {
    let ack_timeout = Duration::from_secs(1);
    let mut t =
        Test::subscribed(ConsumerOptions { ack_timeout, negative_ack_delay: Duration::from_secs(5), ..options() });
    t.deliver(1, batch(1, 3, Vec::new()));
    t.take(3);
    for index in 0..3 {
        t.consumer.negative_acknowledge(&id(1, index, 3), t.now);
    }
    t.actions();
    for _ in 0..4 {
        t.advance(Duration::from_secs(1));
    }
    assert!(t.actions().is_empty());
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + Duration::from_secs(1)));
    t.advance(Duration::from_secs(1));
    assert_eq!(requests(&t.actions()), [(vec![1], None)]);
    // One that times out first is asked for then, not again at its delay.
    t.deliver(1, batch(2, 2, Vec::new()));
    t.take(1);
    t.consumer.negative_acknowledge(&id(2, 0, 2), t.now);
    t.take(1);
    t.actions();
    for _ in 0..10 {
        t.advance(Duration::from_secs(1));
    }
    assert_eq!(requests(&t.actions()), [(vec![2], None)]);
    // Nor is one asked for at its delay asked for again at its timeout, though a message of it was taken meanwhile.
    let negative_ack_delay = Duration::from_millis(100);
    let mut t = Test::subscribed(ConsumerOptions { ack_timeout, negative_ack_delay, ..options() });
    t.deliver(1, batch(3, 2, Vec::new()));
    t.take(1);
    t.consumer.negative_acknowledge(&id(3, 0, 2), t.now);
    t.take(1);
    t.advance(negative_ack_delay);
    t.deliver(1, batch(3, 2, Vec::new()));
    for _ in 0..3 {
        t.advance(ack_timeout);
    }
    assert_eq!((requests(&t.actions()), t.consumer.available()), (vec![(vec![3], None)], 2));
}

/// Every message of a non-persistent topic has the id `0:0`, and the broker keeps none. As Java's
/// `NonPersistentAcknowledgmentGroupingTracker`, the consumer acknowledges none, and takes none for a duplicate. Java's
/// `ConsumerImplTest.testMessagesAreNotTrackedForAckTimeoutOnNonPersistentTopic` and
/// `testMessagesAreStillTrackedForAckTimeoutOnPersistentTopic`: nor does it hold any for the ack timeout.
#[test]
fn a_non_persistent_topic_has_nothing_to_acknowledge_or_ask_for() {
    for (topic, kept) in [("non-persistent://t/n/x", false), ("persistent://t/n/x", true)] {
        for sub_type in [SubType::Shared, SubType::Exclusive] {
            let options = ConsumerOptions {
                sub_type,
                ack_timeout: Duration::from_secs(1),
                negative_ack_delay: Duration::from_secs(3),
                ..options()
            };
            let now = Instant::now();
            let mut t = Test { consumer: SegmentConsumer::new(options, 3, topic.into(), now), now };
            t.consumer.on_subscribed(1, 7);
            t.deliver(1, single(0));
            t.take(1);
            t.actions();
            assert_eq!(t.consumer.poll_timeout().is_some(), kept, "held for the ack timeout");
            t.consumer.acknowledge(&id(0, -1, 0), t.now);
            t.deliver(1, single(0));
            assert_eq!(t.consumer.available(), usize::from(!kept));
            t.consumer.acknowledge_cumulative(&id(0, -1, 0), t.now);
            t.consumer.negative_acknowledge(&id(0, -1, 0), t.now);
            t.deliver(1, single(0));
            assert_eq!(t.take_all().len(), if kept { 0 } else { 2 });
            t.actions();
            t.consumer.redeliver_unacknowledged();
            t.advance(Duration::from_secs(10));
            let epoch = (sub_type == SubType::Exclusive).then_some(1);
            assert_eq!(requests(&t.actions()), if kept { vec![(vec![], epoch)] } else { vec![] });
        }
    }
}

#[test]
fn a_reconnect_drops_what_the_application_has_not_taken() {
    let mut t = Test::subscribed(options());
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.take(1);
    t.consumer.on_disconnected(1, t.now);
    assert_eq!(t.consumer.available(), 0);
    let retry = t.consumer.poll_timeout().unwrap();
    assert!(retry >= t.now + Duration::from_millis(95) && retry <= t.now + Duration::from_millis(105));
    t.advance(Duration::from_millis(50));
    assert!(t.actions().is_empty());
    t.advance(Duration::from_millis(100));
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }]);
    // Late news from the first connection.
    t.deliver(1, single(2));
    t.consumer.on_disconnected(1, t.now);
    assert_eq!(t.consumer.available(), 0);
    // Subscribed again: full permits, and no second outcome.
    t.consumer.on_subscribed(2, 8);
    assert_eq!(t.actions(), [Action::Send(Box::new(permits(8, 4)))]);
}

fn permits(consumer_id: u64, permits: u32) -> BaseCommand {
    let flow =
        apache_pulsar_protocol::proto::CommandFlow { consumer_id, messagePermits: permits, ..Default::default() };
    BaseCommand { r#type: Type::FLOW.into(), flow: flow.into(), ..Default::default() }
}

#[test]
fn subscribe_failures() {
    let refused = |error| RegisterError::Server { error, message: "no".into() };
    // Worth retrying, within the operation timeout.
    let mut t = Test::new(options());
    t.actions();
    t.consumer.on_subscribe_failed(1, refused(ServerError::ServiceNotReady), t.now);
    t.advance(Duration::from_millis(200));
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }]);
    t.consumer.on_subscribe_failed(2, RegisterError::Unavailable("down".into()), t.now);
    t.advance(Duration::from_millis(300));
    assert_eq!(t.actions(), [Action::Connect { generation: 3 }]);
    // Past it, the subscribe fails.
    t.advance(Duration::from_secs(1));
    t.consumer.on_subscribe_failed(3, refused(ServerError::ServiceNotReady), t.now);
    let failed = Action::Subscribed(Err(refused(ServerError::ServiceNotReady)));
    assert_eq!(t.actions(), [failed, Action::Closed]);

    // Not worth retrying.
    let mut t = Test::new(options());
    t.actions();
    t.consumer.on_subscribe_failed(1, refused(ServerError::TopicNotFound), t.now);
    assert_eq!(t.actions(), [Action::Subscribed(Err(refused(ServerError::TopicNotFound))), Action::Closed]);

    // Once subscribed, errors worth retrying are retried without end, and any other closes the consumer.
    let mut t = Test::subscribed(options());
    t.consumer.on_disconnected(1, t.now);
    t.advance(Duration::from_secs(5));
    t.actions();
    t.consumer.on_subscribe_failed(2, RegisterError::Unavailable("down".into()), t.now);
    t.advance(Duration::from_secs(5));
    assert_eq!(t.actions(), [Action::Connect { generation: 3 }]);
    t.consumer.on_subscribe_failed(3, full(), t.now);
    t.advance(Duration::from_secs(5));
    assert_eq!(t.actions(), [Action::Connect { generation: 4 }]);
    t.consumer.on_subscribe_failed(4, refused(ServerError::TopicNotFound), t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}

/// A broker that has as many connections as it takes.
fn full() -> RegisterError {
    let error = EnumValue::Known(ServerError::NotAllowedError);
    RegisterError::Connection(ConnectionError::Refused { error, message: "too many connections".into() })
}

/// The first subscribe is tried again until the operation timeout, here of a second: the backoff would go on to 1.5 s,
/// but the last try comes as the time is up.
#[test]
fn the_first_subscribe_is_tried_once_more_as_its_time_is_up() {
    let mut t = Test::new(options());
    assert_eq!(t.actions(), [Action::Connect { generation: 1 }]);
    let (started, mut generation) = (t.now, 1);
    let unavailable = || RegisterError::Unavailable("down".into());
    while t.now < started + Duration::from_secs(1) {
        t.consumer.on_subscribe_failed(generation, unavailable(), t.now);
        let next = t.consumer.poll_timeout().expect("a backoff");
        t.advance(next - t.now);
        generation += 1;
        assert_eq!(t.actions(), [Action::Connect { generation }]);
    }
    assert_eq!((generation, t.now - started), (5, Duration::from_secs(1)));
    t.consumer.on_subscribe_failed(generation, unavailable(), t.now);
    assert_eq!(t.actions(), [Action::Subscribed(Err(unavailable())), Action::Closed]);
}

/// Which refusals of a subscribe are worth retrying. For the first one, Go's `TestIsNonRetriableSubscribeError`. Java's
/// consumer agrees, but tries again until its operation timeout if the topic is terminated or its name isn't valid. Go
/// goes by the same table once it subscribed. The classic consumer does as Java's then: it gives up only if the topic is
/// gone.
#[test]
fn which_refusals_of_a_subscribe_are_worth_retrying() {
    let refused = |error| RegisterError::Server { error, message: "no".into() };
    let for_good = [
        ServerError::TopicNotFound,
        ServerError::TopicTerminatedError,
        ServerError::SubscriptionNotFound,
        ServerError::AuthorizationError,
        ServerError::ConsumerBusy,
        ServerError::InvalidTopicName,
        ServerError::IncompatibleSchema,
        ServerError::ConsumerAssignError,
        ServerError::NotAllowedError,
    ];
    let for_good: Vec<_> = for_good.map(refused).into_iter().chain([full()]).collect();
    let retried = [
        refused(ServerError::ServiceNotReady),
        refused(ServerError::MetadataError),
        RegisterError::Unavailable("dial tcp: i/o timeout".into()),
    ];
    let options = ConsumerOptions { classic_reconnects: true, ..options() };
    for (error, again) in for_good.iter().map(|error| (error, false)).chain(retried.iter().map(|error| (error, true))) {
        let mut t = Test::new(options.clone());
        t.actions();
        t.consumer.on_subscribe_failed(1, error.clone(), t.now);
        t.advance(Duration::from_millis(200));
        let gave_up = vec![Action::Subscribed(Err(error.clone())), Action::Closed];
        assert_eq!(t.actions(), if again { vec![Action::Connect { generation: 2 }] } else { gave_up });
    }
    for error in for_good.into_iter().chain(retried) {
        let mut t = Test::subscribed(options.clone());
        t.consumer.on_disconnected(1, t.now);
        // Long past the operation timeout.
        t.advance(Duration::from_secs(10));
        t.actions();
        let gone = error == refused(ServerError::TopicNotFound);
        t.consumer.on_subscribe_failed(2, error, t.now);
        t.advance(Duration::from_millis(300));
        assert_eq!(t.actions(), [if gone { Action::Closed } else { Action::Connect { generation: 3 } }]);
    }
}

/// Java's `ConsumerQueuePermitTest.testStaleSubscribeReplyOnSameConnectionDoesNotInitializeNewAttempt` and
/// `testStaleSubscribeTimeoutOnSameConnectionRetainsResizedQueuePermits`: the answer to a former attempt to subscribe
/// neither completes the next one nor fails it, and grants nothing.
#[test]
fn a_stale_answer_to_a_subscribe_changes_nothing() {
    let mut t = Test::new(options());
    t.actions();
    t.consumer.on_subscribe_failed(1, RegisterError::Unavailable("timed out".into()), t.now);
    t.advance(Duration::from_millis(200));
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }]);
    t.consumer.on_subscribed(1, 7);
    assert!(t.actions().is_empty());
    t.consumer.on_subscribed(2, 8);
    assert_eq!(t.actions(), [Action::Subscribed(Ok(())), Action::Send(Box::new(permits(8, 4)))]);
    t.consumer.on_subscribe_failed(1, RegisterError::Unavailable("timed out".into()), t.now);
    assert!(t.actions().is_empty());
    assert_eq!(t.consumer.subscription(), Some(2));
}

/// Java's `ConsumerImplTest.testReconnectSendsPendingAcksBeforeFlowPermits` and
/// `testClearReceiverQueueDiscardsQueuedMessages`, and the reconnect of
/// `ConsumerQueuePermitTest.testReconnectAndResizeGrantCapacityOnce`: a new subscription drops what is in, sends the acks
/// waiting, then grants what the receiver queue holds, once. What was taken before doesn't count any more.
#[test]
fn a_reconnect_sends_its_acks_then_grants_the_receiver_queue_once() {
    let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::from_secs(3600), ..options() });
    for entry in 0..3 {
        t.deliver(1, single(entry));
    }
    t.take(1);
    t.consumer.acknowledge(&id(0, -1, 0), t.now);
    assert!(t.actions().is_empty());
    t.reconnect();
    assert_eq!(t.consumer.available(), 0);
    let actions = t.actions();
    let types: Vec<EnumValue<Type>> = commands(&actions).iter().map(|command| command.r#type).collect();
    assert_eq!(types, [Type::ACK, Type::FLOW]);
    assert_eq!(flows(&actions), [4]);
    for entry in 1..3 {
        t.deliver(2, single(entry));
    }
    t.take(1);
    assert!(t.actions().is_empty());
    t.take(1);
    assert_eq!(flows(&t.actions()), [2]);
}

#[test]
fn close() {
    // Subscribed: the acks go out, then the close, as Go's `TestCloseFlushWithTimer` has it.
    let mut t = Test::subscribed(ConsumerOptions { ack_timeout: Duration::from_secs(1), ..options() });
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.take(1);
    t.consumer.negative_acknowledge(&id(1, -1, 0), t.now);
    t.consumer.acknowledge(&id(2, -1, 0), t.now);
    t.consumer.acknowledge(&id(3, -1, 0), t.now);
    assert!(t.actions().is_empty());
    t.consumer.close();
    let actions = t.actions();
    assert_eq!(acks(&actions), [(vec![(10, 2, vec![]), (10, 3, vec![])], None)]);
    assert_eq!(actions.last(), Some(&Action::CloseConsumer { generation: 1 }));
    assert_eq!((t.consumer.available(), t.consumer.poll_timeout()), (0, None));
    t.consumer.close();
    t.consumer.on_closed(2);
    assert!(t.actions().is_empty());
    t.consumer.on_closed(1);
    assert_eq!(t.actions(), [Action::Closed]);
    t.consumer.on_closed(1);
    assert!(t.actions().is_empty());

    // Subscribing: closed now; the subscription is closed unused when it completes.
    let mut t = Test::new(options());
    t.actions();
    t.consumer.close();
    assert_eq!(t.actions(), [Action::Closed]);
    t.consumer.on_subscribed(1, 7);
    assert_eq!(t.actions(), [Action::CloseConsumer { generation: 1 }]);
    t.consumer.on_closed(1);
    assert!(t.actions().is_empty());
    // Or not at all, if it fails.
    let mut t = Test::new(options());
    t.actions();
    t.consumer.close();
    t.consumer.on_subscribe_failed(1, RegisterError::Unavailable("down".into()), t.now);
    assert_eq!(t.actions(), [Action::Closed]);

    // Waiting to subscribe again.
    let mut t = Test::subscribed(options());
    t.consumer.on_disconnected(1, t.now);
    t.consumer.close();
    assert_eq!(t.actions(), [Action::Closed]);

    // A connection that closes under a close completes it.
    let mut t = Test::subscribed(options());
    t.consumer.close();
    t.actions();
    t.consumer.on_disconnected(1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
    let mut t = Test::new(options());
    t.actions();
    t.consumer.close();
    t.actions();
    t.consumer.on_disconnected(1, t.now);
    t.consumer.on_subscribed(1, 7);
    assert!(t.actions().is_empty());
}

/// Java's `unsubscribe`: refused at once while the consumer isn't subscribed, or once it is closed. While it is out, the
/// consumer goes on. Once the broker removed the subscription, the consumer is closed, without asking it to close.
#[test]
fn an_unsubscribe_closes_the_consumer() {
    let mut t = Test::new(options());
    t.actions();
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::NotSubscribed));
    t.consumer.on_subscribed(1, 7);
    t.actions();
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    assert_eq!(t.actions(), [Action::Unsubscribe { generation: 1 }]);
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.take(1);
    t.consumer.on_unsubscribed(1);
    assert_eq!(t.actions(), [Action::Closed]);
    assert_eq!((t.consumer.available(), t.consumer.poll_timeout()), (0, None));
    assert!(t.consumer.is_finished());
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::Closed));
    t.consumer.close();
    assert!(t.actions().is_empty());

    let mut t = Test::subscribed(options());
    t.consumer.on_disconnected(1, t.now);
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::NotSubscribed));
    let mut t = Test::subscribed(options());
    t.consumer.close();
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::Closed));
}

/// Java's `ConsumerQueuePermitTest.testFailedUnsubscribeFromSubscribeCallbackRetainsInitialGrant`: the broker refuses an
/// unsubscribe made as soon as the consumer subscribed. The consumer has the permits it granted, and goes on receiving.
#[test]
fn a_refused_unsubscribe_leaves_the_consumer_as_it_was() {
    let mut t = Test::new(options());
    t.actions();
    t.consumer.on_subscribed(1, 7);
    t.consumer.unsubscribe().unwrap();
    // The driver tells only the application of the refusal.
    let actions = t.actions();
    assert_eq!((flows(&actions), actions.last()), (vec![4], Some(&Action::Unsubscribe { generation: 1 })));
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.take(2);
    assert_eq!(flows(&t.actions()), [2]);
    // It can try again.
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
}

/// The broker can remove the subscription just before the consumer loses its connection. The consumer closes all the same:
/// subscribing again would create the subscription again.
#[test]
fn an_unsubscribe_closes_a_consumer_that_lost_its_connection() {
    let unsubscribed = || {
        let mut t = Test::subscribed(options());
        t.consumer.unsubscribe().unwrap();
        t.consumer.on_disconnected(1, t.now);
        t.actions();
        t
    };
    let mut t = unsubscribed();
    t.consumer.on_unsubscribed(1);
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![Action::Closed], None));
    // It is subscribing again: the subscription closes once it has it.
    let mut t = unsubscribed();
    t.advance(Duration::from_millis(200));
    t.actions();
    t.consumer.on_unsubscribed(1);
    assert_eq!(t.actions(), [Action::Closed]);
    t.consumer.on_subscribed(2, 7);
    assert_eq!(t.actions(), [Action::CloseConsumer { generation: 2 }]);
}

const EARLIEST: SeekTo = SeekTo::Message(EntryId::EARLIEST);

/// The seeks to send, by the generation of the subscription they are for.
fn seeks(actions: &[Action]) -> Vec<u64> {
    let generation = |action: &Action| match action {
        Action::Seek { generation, .. } => Some(*generation),
        _ => None,
    };
    actions.iter().filter_map(generation).collect()
}

/// A seek names a message by its ledger and entry, and one of a batch with the messages left from it on, itself included,
/// as Java's `ConsumerImpl.seekAsync` does. Or it names a publish time.
#[test]
fn a_seek_names_a_message_or_a_publish_time() {
    let named = |to| {
        let mut t = Test::subscribed(options());
        t.consumer.seek(to, t.now).unwrap();
        let actions = t.actions();
        let [Action::Seek { generation: 1, command }] = &actions[..] else { panic!("one seek: {actions:?}") };
        assert_eq!((command.r#type, command.seek.consumer_id), (Type::SEEK.into(), 7));
        let id = command.seek.message_id.as_option().map(|id| (id.ledgerId, id.entryId, id.ack_set.clone()));
        (id, command.seek.message_publish_time)
    };
    assert_eq!(named(SeekTo::Message(id(3, -1, 0))), (Some((10, 3, vec![])), None));
    assert_eq!(named(SeekTo::Message(id(3, 0, 3))), (Some((10, 3, vec![0b111])), None));
    assert_eq!(named(SeekTo::Message(id(3, 2, 3))), (Some((10, 3, vec![0b100])), None));
    assert_eq!(named(SeekTo::Message(id(3, 64, 66))), (Some((10, 3, vec![0, 0b11])), None));
    // -1:-1, and the highest ids a Java client has.
    let latest = i64::MAX as u64;
    assert_eq!(named(EARLIEST), (Some((u64::MAX, u64::MAX, vec![])), None));
    assert_eq!(named(SeekTo::Message(EntryId::LATEST)), (Some((latest, latest, vec![])), None));
    assert_eq!(named(SeekTo::PublishTime(1234)), (None, Some(1234)));
}

/// Java's `ConsumerImplTest.testSeekAsyncInternal`: a seek made while the consumer isn't subscribed waits until it is,
/// and while one is under way another fails at once; one request goes out. As in Java, whose seek tries again with
/// backoff until then, it fails if the consumer doesn't subscribe within the operation timeout.
#[test]
fn a_seek_waits_for_the_subscription_and_refuses_another() {
    let mut t = Test::subscribed(options());
    t.consumer.on_disconnected(1, t.now);
    assert_eq!(t.consumer.seek(EARLIEST, t.now), Ok(()));
    assert_eq!(t.consumer.seek(EARLIEST, t.now), Err(SeekError::InProgress));
    t.advance(Duration::from_millis(200));
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }]);
    t.consumer.on_subscribed(2, 7);
    let actions = t.actions();
    assert_eq!((flows(&actions), seeks(&actions)), (vec![4], vec![2]));
    assert_eq!(t.consumer.seek(EARLIEST, t.now), Err(SeekError::InProgress));
    // It went out: no timeout of the consumer's.
    t.advance(Duration::from_secs(10));
    t.consumer.on_sought(1, Ok(()));
    assert!(t.actions().is_empty(), "no answer to it yet");
    t.consumer.on_sought(2, Ok(()));
    assert_eq!(t.actions().last(), Some(&Action::Sought(Ok(()))));
    // Done: the next one can go.
    assert_eq!(t.consumer.seek(EARLIEST, t.now), Ok(()));
    assert_eq!(seeks(&t.actions()), [2]);

    let mut t = Test::subscribed(options());
    t.consumer.on_disconnected(1, t.now);
    t.consumer.seek(EARLIEST, t.now).unwrap();
    t.advance(Duration::from_millis(999));
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }]);
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + Duration::from_millis(1)));
    t.advance(Duration::from_millis(1));
    assert_eq!((t.actions(), t.consumer.poll_timeout()), (vec![Action::Sought(Err(SeekError::Timeout))], None));
    t.consumer.on_subscribed(2, 7);
    assert!(seeks(&t.actions()).is_empty());
}

/// Java's `AcknowledgementsGroupingTrackerTest.testFlushAndCleanDiscardsAllAckTypes`: the acks waiting as a seek goes out
/// stay, and make duplicates of their messages, until the broker moved the subscription. Then they are forgotten, the
/// cumulative one, the individual one and the one of a message of a batch, and all the messages count again.
#[test]
fn a_seek_forgets_every_kind_of_ack() {
    let delivered_again = |t: &mut Test, generation| {
        for entry in [single(1), single(2), batch(3, 2, Vec::new())] {
            t.deliver(generation, entry);
        }
        t.take_all()
    };
    let mut t = Test::subscribed(exclusive());
    t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
    t.consumer.acknowledge(&id(2, -1, 0), t.now);
    t.consumer.acknowledge(&id(3, 0, 2), t.now);
    t.consumer.seek(EARLIEST, t.now).unwrap();
    t.advance(Duration::from_millis(100));
    assert_eq!(delivered_again(&mut t, 1), [(3, 1)]);
    t.consumer.on_disconnected(1, t.now);
    assert!(acks(&t.actions()).is_empty());
    t.consumer.on_sought(1, Ok(()));
    assert_eq!(t.actions(), [Action::Sought(Ok(()))]);
    // An id from before the seek acknowledges its message alone: the other one of its batch is to come again.
    t.consumer.acknowledge(&id(3, 1, 2), t.now);
    t.advance(Duration::from_millis(200));
    t.consumer.on_subscribed(2, 7);
    assert_eq!(acks(&t.actions()), [(vec![(10, 3, vec![0b01])], None)]);
    assert_eq!(delivered_again(&mut t, 2), [(1, -1), (2, -1), (3, 0), (3, 1)]);

    // So is a cumulative one that went out already on the same subscription.
    let mut t = Test::subscribed(exclusive());
    t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    assert!(delivered_again(&mut t, 1).iter().all(|&(entry, _)| entry > 1));
    t.consumer.seek(EARLIEST, t.now).unwrap();
    t.consumer.on_sought(1, Ok(()));
    assert_eq!(delivered_again(&mut t, 1)[0], (1, -1));
}

/// The broker closes the consumer, and can answer its next subscribe before the seek. Until the answer, the new
/// subscription gets neither acks, which would acknowledge what the broker delivers again, nor permits.
#[test]
fn a_subscription_waits_for_the_answer_to_a_seek() {
    for moved in [true, false] {
        let mut t = Test::subscribed(exclusive());
        t.consumer.acknowledge(&id(0, -1, 0), t.now);
        t.consumer.seek(SeekTo::Message(id(5, -1, 0)), t.now).unwrap();
        t.consumer.on_disconnected(1, t.now);
        t.advance(Duration::from_millis(200));
        t.actions();
        t.consumer.on_subscribed(2, 7);
        t.consumer.acknowledge(&id(1, -1, 0), t.now);
        t.advance(Duration::from_millis(100));
        assert!(t.actions().is_empty());
        let answer = if moved { Ok(()) } else { Err(RegisterError::Unavailable("timed out".into())) };
        t.consumer.on_sought(1, answer.clone());
        let actions = t.actions();
        let both = vec![(vec![(10, 0, vec![]), (10, 1, vec![])], None)];
        assert_eq!(acks(&actions), if moved { vec![] } else { both });
        // After the acks.
        assert_eq!(commands(&actions).last(), Some(&&permits(7, 4)));
        assert_eq!(actions.last(), Some(&Action::Sought(answer.map_err(SeekError::Failed))));
        t.deliver(2, single(5));
        assert_eq!(t.take_all(), if moved { vec![] } else { vec![(5, -1)] });
    }
}

/// A seek the broker refuses changes nothing. The acks made meanwhile go out, and what is left out is what it was.
#[test]
fn a_seek_that_fails_changes_nothing() {
    let mut t = Test::subscribed(options());
    t.consumer.seek(SeekTo::Message(id(5, -1, 0)), t.now).unwrap();
    t.consumer.on_sought(1, Ok(()));
    t.deliver(1, single(7));
    t.consumer.seek(SeekTo::Message(id(8, -1, 0)), t.now).unwrap();
    t.actions();
    t.consumer.acknowledge(&id(6, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    assert!(t.actions().is_empty());
    let refused = RegisterError::Server { error: ServerError::UnknownError, message: "no".into() };
    t.consumer.on_sought(1, Err(refused.clone()));
    let actions = t.actions();
    assert_eq!(acks(&actions), [(vec![(10, 6, vec![])], None)]);
    assert_eq!(actions.last(), Some(&Action::Sought(Err(SeekError::Failed(refused)))));
    t.deliver(1, single(5));
    t.deliver(1, single(8));
    assert_eq!(t.take_all(), [(7, -1), (8, -1)]);
}

/// As in Java, what comes first after a seek to a message is the one after it, or that message itself for a consumer
/// whose start is inclusive. The broker starts again at its entry, so the consumer leaves out what that entry has up to
/// it, or before it. That counts as taken, and isn't acknowledged.
#[test]
fn the_message_a_seek_goes_after_is_left_out() {
    let sought = |start_inclusive, to| {
        let mut t = Test::subscribed(ConsumerOptions { start_inclusive, ..options() });
        t.consumer.seek(to, t.now).unwrap();
        t.consumer.on_sought(1, Ok(()));
        t.actions();
        t
    };
    let after = |start_inclusive, to| {
        let mut t = sought(start_inclusive, to);
        for entry in [single(1), batch(2, 3, Vec::new()), single(3)] {
            t.deliver(1, entry);
        }
        let taken = t.take_all();
        let actions = t.actions();
        assert!(acks(&actions).is_empty());
        // Five messages came in, each taken or left out. A grant is for two at least, so the last one can still wait.
        assert!((4..=5).contains(&flows(&actions).iter().sum::<u32>()), "{actions:?}");
        taken
    };
    let all = vec![(1, -1), (2, 0), (2, 1), (2, 2), (3, -1)];
    // Those to come, after the message sought, then from it on. An entry before it isn't left out: the broker starts
    // after it.
    for (to, exclusive, inclusive) in [
        (SeekTo::Message(id(1, -1, 0)), all[1..].to_vec(), all.clone()),
        (SeekTo::Message(id(2, 0, 3)), vec![(1, -1), (2, 1), (2, 2), (3, -1)], all.clone()),
        (SeekTo::Message(id(2, 1, 3)), vec![(1, -1), (2, 2), (3, -1)], vec![(1, -1), (2, 1), (2, 2), (3, -1)]),
        // As the broker names the last message of a topic, without the size of its batch.
        (SeekTo::Message(id(2, 2, 0)), vec![(1, -1), (3, -1)], vec![(1, -1), (2, 2), (3, -1)]),
        // The id of a whole entry that is a batch leaves out none of it, as in Java.
        (SeekTo::Message(id(2, -1, 0)), all.clone(), all.clone()),
        (EARLIEST, all.clone(), all.clone()),
        (SeekTo::PublishTime(1), all.clone(), all.clone()),
    ] {
        assert_eq!((after(false, to), after(true, to)), (exclusive, inclusive), "{to:?}");
    }

    // Once the rest of its batch is acknowledged, the batch is, whole.
    let mut t = sought(false, SeekTo::Message(id(2, 1, 3)));
    t.deliver(1, batch(2, 3, Vec::new()));
    t.consumer.acknowledge(&id(2, 2, 3), t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(acks(&t.actions()), [(vec![(10, 2, vec![])], None)]);
    // Still left out when the broker delivers it again, until another seek.
    t.reconnect();
    t.deliver(2, batch(2, 3, Vec::new()));
    assert_eq!(t.take_all(), [(2, 2)]);
    t.consumer.seek(SeekTo::PublishTime(1), t.now).unwrap();
    t.consumer.on_sought(2, Ok(()));
    t.deliver(2, batch(2, 3, Vec::new()));
    assert_eq!(t.take_all(), [(2, 0), (2, 1), (2, 2)]);
}

/// A consumer that the broker leaves subscribed, such as one that isn't the active consumer of its Failover
/// subscription, drops what it has in, and asks for everything again, so that nothing from before the seek gets through.
#[test]
fn a_seek_that_leaves_the_consumer_subscribed_drops_what_is_in() {
    let mut t = Test::subscribed(ConsumerOptions { sub_type: SubType::Failover, ..options() });
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.consumer.on_reached_end_of_topic(1);
    t.consumer.seek(EARLIEST, t.now).unwrap();
    t.actions();
    t.consumer.on_sought(1, Ok(()));
    assert_eq!(t.consumer.available(), 0);
    assert!(!t.consumer.is_drained(), "the topic's messages are to come again");
    let actions = t.actions();
    assert_eq!((requests(&actions), flows(&actions)), (vec![(vec![], Some(1))], vec![2]));
    // On its way since before.
    t.deliver(1, of_epoch(0, single(2)));
    t.deliver(1, of_epoch(1, single(0)));
    assert_eq!(t.take_all(), [(0, -1)]);

    // On a non-persistent topic there is nothing to move: the consumer drops what it has in, as Java's does, and leaves out
    // nothing of what comes next.
    let now = Instant::now();
    let topic = "non-persistent://t/n/x".to_string();
    let mut t = Test { consumer: SegmentConsumer::new(options(), 3, topic, now), now };
    t.consumer.on_subscribed(1, 7);
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.actions();
    t.consumer.seek(SeekTo::Message(id(1, -1, 0)), t.now).unwrap();
    t.consumer.on_sought(1, Ok(()));
    assert_eq!(t.consumer.available(), 0);
    let actions = t.actions();
    assert_eq!((requests(&actions), flows(&actions)), (vec![], vec![2]));
    t.deliver(1, single(1));
    assert_eq!(t.take_all(), [(1, -1)]);
}

/// However a consumer closes, the seek under way fails, unless the broker answered it first.
#[test]
fn a_consumer_that_closes_fails_its_seek() {
    let failed = || vec![Action::Sought(Err(SeekError::Closed)), Action::Closed];
    let seeking = || {
        let mut t = Test::subscribed(options());
        t.consumer.seek(EARLIEST, t.now).unwrap();
        t.actions();
        t
    };
    let mut t = seeking();
    t.consumer.close();
    assert_eq!(t.actions(), [Action::CloseConsumer { generation: 1 }]);
    assert_eq!(t.consumer.seek(EARLIEST, t.now), Err(SeekError::Closed));
    t.consumer.on_closed(1);
    assert_eq!(t.actions(), failed());
    t.consumer.on_sought(1, Ok(()));
    assert!(t.actions().is_empty());
    assert_eq!(t.consumer.seek(EARLIEST, t.now), Err(SeekError::Closed));
    // The answer is first.
    let mut t = seeking();
    t.consumer.close();
    t.consumer.on_sought(1, Ok(()));
    t.consumer.on_closed(1);
    assert_eq!(t.actions()[1..], [Action::Sought(Ok(())), Action::Closed]);

    // Waiting to subscribe again, then subscribing: closed at once.
    let mut t = seeking();
    t.consumer.on_disconnected(1, t.now);
    t.consumer.close();
    assert_eq!(t.actions(), failed());
    let mut t = seeking();
    t.consumer.on_disconnected(1, t.now);
    t.advance(Duration::from_millis(200));
    t.actions();
    t.consumer.close();
    assert_eq!(t.actions(), failed());
    assert_eq!(t.consumer.seek(EARLIEST, t.now), Err(SeekError::Closed));
    // Its topic is gone.
    let mut t = seeking();
    t.consumer.on_disconnected(1, t.now);
    t.advance(Duration::from_millis(200));
    t.actions();
    let gone = RegisterError::Server { error: ServerError::TopicNotFound, message: "gone".into() };
    t.consumer.on_subscribe_failed(2, gone, t.now);
    assert_eq!(t.actions(), failed());
}

#[test]
fn a_segment_drains() {
    let mut t = Test::subscribed(options());
    t.deliver(1, single(0));
    // An end of the topic from an older subscription is no news.
    t.consumer.on_reached_end_of_topic(0);
    t.consumer.on_reached_end_of_topic(1);
    assert!(!t.consumer.is_drained());
    t.take(1);
    t.consumer.acknowledge(&id(0, -1, 0), t.now);
    assert!(!t.consumer.is_drained(), "the ack is still to go out");
    t.advance(Duration::from_millis(100));
    t.consumer.acknowledge(&id(1, 0, 2), t.now);
    assert!(!t.consumer.is_drained());
    t.advance(Duration::from_millis(100));
    assert!(t.consumer.is_drained());
}

#[test]
fn news_from_another_subscription_is_ignored() {
    let mut t = Test::new(options());
    t.actions();
    t.consumer.on_subscribed(2, 7);
    t.consumer.on_subscribe_failed(2, RegisterError::Unavailable("down".into()), t.now);
    t.deliver(1, single(0));
    t.consumer.on_disconnected(2, t.now);
    t.consumer.on_closed(1);
    t.consumer.on_reached_end_of_topic(1);
    assert!(t.actions().is_empty());
    assert_eq!(t.consumer.available(), 0);
    t.consumer.on_subscribed(1, 7);
    t.actions();
    t.deliver(2, single(0));
    assert_eq!(t.consumer.available(), 0);
}

/// Each cumulative ack's `(entry, ack_set)`.
fn cumulative_acks(actions: &[Action]) -> Vec<(u64, Vec<i64>)> {
    commands(actions)
        .iter()
        .filter(|c| c.r#type == EnumValue::Known(Type::ACK) && c.ack.ack_type == AckType::Cumulative)
        .map(|c| {
            assert_eq!(c.ack.message_id.len(), 1, "a cumulative ack names one position");
            (c.ack.message_id[0].entryId, c.ack.message_id[0].ack_set.clone())
        })
        .collect()
}

fn exclusive() -> ConsumerOptions {
    ConsumerOptions { sub_type: SubType::Exclusive, ..options() }
}

fn key_shared() -> ConsumerOptions {
    let range = |start, end| IntRange { start, end, ..Default::default() };
    ConsumerOptions {
        sub_type: SubType::Key_Shared,
        key_shared: KeyShared::Buckets(vec![range(0, 0x7fff), range(0x8000, 0xffff)]),
        ..options()
    }
}

#[test]
fn a_key_shared_consumer_declares_the_segments_buckets() {
    let command = Test::new(key_shared()).consumer.subscribe_command(7);
    let meta = command.subscribe.keySharedMeta.as_option().expect("Key_Shared metadata");
    assert_eq!(command.subscribe.subType, SubType::Key_Shared);
    assert_eq!((meta.keySharedMode, meta.entryBucketDispatch), (KeySharedMode::STICKY, Some(true)));
    let ranges: Vec<(i32, i32)> = meta.hashRanges.iter().map(|r| (r.start, r.end)).collect();
    assert_eq!(ranges, [(0, 0x7fff), (0x8000, 0xffff)]);
    // The other types declare none.
    let command = Test::new(exclusive()).consumer.subscribe_command(7);
    assert_eq!((command.subscribe.subType, command.subscribe.keySharedMeta.is_set()), (SubType::Exclusive, false));
}

/// A consumer that reads the topic as compaction left it says so as it subscribes; the others say nothing, as before.
#[test]
fn a_consumer_that_reads_compacted_says_so_as_it_subscribes() {
    let read_compacted = |read_compacted| {
        let options = ConsumerOptions { read_compacted, ..exclusive() };
        Test::new(options).consumer.subscribe_command(7).subscribe.read_compacted
    };
    assert_eq!((read_compacted(true), read_compacted(false)), (Some(true), None));
}

/// A `Key_Shared` consumer by key declares its policy as Java v4 does: auto-split, the default, or sticky with its
/// ranges, each saying whether out-of-order delivery is allowed.
#[test]
fn a_key_shared_consumer_by_key_declares_its_policy() {
    let declared = |key_shared, allow_out_of_order_delivery| {
        let options =
            ConsumerOptions { sub_type: SubType::Key_Shared, key_shared, allow_out_of_order_delivery, ..options() };
        let command = Test::new(options).consumer.subscribe_command(7);
        let meta = command.subscribe.keySharedMeta.as_option().expect("Key_Shared metadata");
        let ranges: Vec<(i32, i32)> = meta.hashRanges.iter().map(|r| (r.start, r.end)).collect();
        (meta.keySharedMode, ranges, meta.allowOutOfOrderDelivery, meta.entryBucketDispatch)
    };
    assert_eq!(declared(KeyShared::default(), false), (KeySharedMode::AUTO_SPLIT, vec![], Some(false), None));
    assert_eq!(declared(KeyShared::AutoSplit, true), (KeySharedMode::AUTO_SPLIT, vec![], Some(true), None));
    let sticky = StickyRanges::new(vec![0..=20000, 40001..=65535]).unwrap();
    assert_eq!(
        declared(KeyShared::Sticky(sticky), false),
        (KeySharedMode::STICKY, vec![(0, 20000), (40001, 65535)], Some(false), None)
    );
}

/// Java's `ReaderImpl`: a classic reader with key ranges declares them as a sticky `Key_Shared` consumer does, on its
/// Exclusive subscription. Without any, it declares nothing.
#[test]
fn a_classic_reader_declares_its_key_ranges() {
    let subscribe = |key_shared| {
        let options = ConsumerOptions { key_shared, ..reading_from(EntryId::EARLIEST, false) };
        Test::new(options).consumer.subscribe_command(7).subscribe
    };
    let ranges = StickyRanges::new(vec![0..=20000, 40001..=65535]).unwrap();
    let ranged = subscribe(KeyShared::Sticky(ranges));
    let meta = ranged.keySharedMeta.as_option().expect("Key_Shared metadata");
    let declared: Vec<(i32, i32)> = meta.hashRanges.iter().map(|r| (r.start, r.end)).collect();
    assert_eq!((ranged.subType, meta.keySharedMode), (SubType::Exclusive, KeySharedMode::STICKY));
    assert_eq!((declared, meta.allowOutOfOrderDelivery), (vec![(0, 20000), (40001, 65535)], Some(false)));
    assert!(!subscribe(KeyShared::AutoSplit).keySharedMeta.is_set());
}

/// Java v4's `KeySharedPolicyTest` and `RangeTest`: sticky ranges are inclusive, at least one, none empty, and no two
/// share a hash; a single hash is a range. Java's builder validates a policy when it takes it, so the ranges are
/// checked when made.
#[test]
fn sticky_ranges_are_checked_as_javas_key_shared_policy() {
    // testExclusiveHashRangeInvalid: none, then two that overlap.
    assert_eq!(StickyRanges::new(vec![]), Err(InvalidRanges::None));
    assert_eq!(StickyRanges::new(vec![0..=9, 0..=5]), Err(InvalidRanges::Overlapping(0..=9, 0..=5)));
    // testExclusiveHashRange's ranges share hash 1, which its builder would refuse.
    assert_eq!(StickyRanges::new(vec![0..=1, 1..=2]), Err(InvalidRanges::Overlapping(0..=1, 1..=2)));
    // Whatever the order given.
    assert_eq!(
        StickyRanges::new(vec![100..=200, 0..=10, 150..=160]),
        Err(InvalidRanges::Overlapping(100..=200, 150..=160))
    );
    // RangeTest.testInvalid: a range that ends before it starts.
    let backwards = RangeInclusive::new(5, 0);
    assert_eq!(StickyRanges::new(vec![0..=1, backwards.clone()]), Err(InvalidRanges::Empty(backwards)));
    // A single hash (RangeTest.testSize), ranges side by side, up to the last hash; kept in the order given.
    let ranges = StickyRanges::new(vec![2..=3, 0..=0, 1..=1, 4..=65535]).unwrap();
    assert_eq!(ranges.ranges(), [2..=3, 0..=0, 1..=1, 4..=65535]);
}

/// Go's `TestGrabConn_BrokerFrameDuringSubscribe`: news of the active consumer that comes while the subscribe is in
/// flight reaches the consumer, as a broker tells a consumer that joins a Failover subscription without becoming its
/// active one before answering the subscribe. Each notice is passed on, the same one again too, as Java v4's
/// listener hears it. News for another subscription, or once closing, is not.
#[test]
fn news_of_the_active_consumer_is_passed_on() {
    let failover = ConsumerOptions { sub_type: SubType::Failover, ..options() };
    let mut t = Test::new(failover.clone());
    t.actions();
    assert_eq!(t.consumer.on_active_consumer_change(1, false), Some(false));
    t.consumer.on_subscribed(1, 7);
    t.actions();
    assert_eq!(t.consumer.on_active_consumer_change(1, true), Some(true));
    assert_eq!(t.consumer.on_active_consumer_change(1, true), Some(true));
    assert_eq!(t.consumer.on_active_consumer_change(0, false), None);
    // Waiting to subscribe again.
    t.consumer.on_disconnected(1, t.now);
    assert_eq!(t.consumer.on_active_consumer_change(1, false), None);
    let mut t = Test::subscribed(failover);
    t.consumer.close();
    assert_eq!(t.consumer.on_active_consumer_change(1, true), None);
}

/// Go's `TestTimedTrackerCumulativeAck`, and Java's `LastCumulativeAckTest.testUpdate` and `testFlush`.
#[test]
fn cumulative_acks_go_out_once_a_group() {
    let mut t = Test::subscribed(exclusive());
    t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
    t.consumer.acknowledge_cumulative(&id(3, -1, 0), t.now);
    // At or before one waiting: nothing new.
    t.consumer.acknowledge_cumulative(&id(2, -1, 0), t.now);
    assert!(t.actions().is_empty());
    t.advance(Duration::from_millis(100));
    assert_eq!(cumulative_acks(&t.actions()), [(3, vec![])]);
    // Nor at or before one out already.
    t.consumer.acknowledge_cumulative(&id(3, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    assert!(t.actions().is_empty());
    // Without grouping, each goes out at once.
    let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..exclusive() });
    t.consumer.acknowledge_cumulative(&id(4, -1, 0), t.now);
    assert_eq!(cumulative_acks(&t.actions()), [(4, vec![])]);
}

/// Java's `LastCumulativeAckTest.testCompareTo`: what a cumulative ack covers, and so adds nothing to it.
#[test]
fn a_cumulative_ack_covers_what_is_at_or_before_it() {
    let ids = [(0, -1, 0), (1, 0, 3), (1, 1, 3), (1, 2, 3), (1, -1, 0), (2, -1, 0)].map(|(e, i, s)| id(e, i, s));
    for (at, after) in [(id(1, 1, 3), &ids[3..]), (id(1, -1, 0), &ids[5..])] {
        for id in &ids {
            let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..exclusive() });
            t.consumer.acknowledge_cumulative(&at, t.now);
            t.actions();
            t.consumer.acknowledge_cumulative(id, t.now);
            assert_eq!(!t.actions().is_empty(), after.contains(id), "{id:?} after {at:?}");
        }
    }
    // The latest position, which comes after every message.
    let mut t = Test::subscribed(exclusive());
    t.consumer.acknowledge_cumulative(&EntryId::LATEST, t.now);
    t.advance(Duration::from_millis(100));
    assert_eq!(cumulative_acks(&t.actions()), [(i64::MAX as u64, vec![])]);
}

/// The broker may deliver again what an ack covered before a new registration, and may never have had the ack: the
/// application's ack of the same position goes out again.
#[test]
fn a_new_registration_takes_the_same_cumulative_ack_again() {
    let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..exclusive() });
    t.consumer.acknowledge_cumulative(&id(5, -1, 0), t.now);
    assert_eq!(cumulative_acks(&t.actions()), [(5, vec![])]);
    t.consumer.on_disconnected(1, t.now);
    t.advance(Duration::from_millis(200));
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }]);
    t.consumer.on_subscribed(2, 8);
    t.actions();
    t.consumer.acknowledge_cumulative(&id(5, -1, 0), t.now);
    assert_eq!(cumulative_acks(&t.actions()), [(5, vec![])]);
}

/// Java's `V5CumulativeAckTest.testRetryingAnAckIssuedWhileDisconnectedAdvancesTheCursor`: a cumulative ack made once
/// the connection is lost waits for the next subscription, and goes out on it first, before the permits that let the
/// broker deliver again what it covers. Made again, it adds nothing.
#[test]
fn a_cumulative_ack_made_while_disconnected_goes_first_on_the_next_subscription() {
    let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..exclusive() });
    t.deliver(1, single(5));
    t.take(1);
    t.consumer.on_disconnected(1, t.now);
    t.consumer.acknowledge_cumulative(&id(5, -1, 0), t.now);
    assert!(t.actions().is_empty(), "no subscription to send it on");
    t.advance(Duration::from_millis(200));
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }]);
    t.consumer.on_subscribed(2, 8);
    let actions = t.actions();
    assert_eq!(cumulative_acks(&actions[..1]), [(5, vec![])]);
    assert_eq!(commands(&actions)[0].ack.consumer_id, 8, "on the new subscription");
    assert_eq!(actions[1..], [Action::Send(Box::new(permits(8, 4)))]);
    t.consumer.acknowledge_cumulative(&id(5, -1, 0), t.now);
    assert!(t.actions().is_empty());
}

#[test]
fn a_cumulative_ack_made_while_subscribing_goes_first() {
    let mut t = Test::new(exclusive());
    t.actions();
    t.consumer.acknowledge_cumulative(&id(2, -1, 0), t.now);
    t.advance(Duration::from_millis(100));
    assert!(t.actions().is_empty());
    t.consumer.on_subscribed(1, 7);
    let actions = t.actions();
    assert_eq!(cumulative_acks(&actions), [(2, vec![])]);
    assert_eq!(flows(&actions), [4]);
}

#[test]
fn a_cumulative_ack_inside_a_batch_leaves_the_later_indexes() {
    let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..exclusive() });
    t.consumer.acknowledge_cumulative(&id(6, 1, 4), t.now);
    assert_eq!(cumulative_acks(&t.actions()), [(6, vec![0b1100])]);
    // The last index covers the whole entry.
    t.consumer.acknowledge_cumulative(&id(6, 3, 4), t.now);
    assert_eq!(cumulative_acks(&t.actions()), [(6, vec![])]);
}

/// A Key_Shared subscription forbids cumulative acks: the messages given up to the position go out one by one.
#[test]
fn a_key_shared_consumer_acknowledges_each_message_given() {
    let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..key_shared() });
    t.deliver(1, single(0));
    t.deliver(1, batch(1, 2, Vec::new()));
    t.deliver(1, single(2));
    t.take(4);
    t.actions();
    t.consumer.acknowledge_cumulative(&id(1, 0, 2), t.now);
    let actions = t.actions();
    assert!(cumulative_acks(&actions).is_empty());
    assert_eq!(acks(&actions), [(vec![(10, 0, vec![]), (10, 1, vec![0b10])], None)]);
    // Only what wasn't acknowledged yet.
    t.consumer.acknowledge_cumulative(&id(1, 1, 2), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![])], None)]);
    t.consumer.acknowledge_cumulative(&id(2, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 2, vec![])], None)]);
    // Nothing given, nothing to acknowledge.
    t.consumer.acknowledge_cumulative(&id(9, -1, 0), t.now);
    assert!(t.actions().is_empty());
}

/// A redelivery, such as the messages of a member that crashed, can come after messages further on in the segment. A
/// cumulative ack covers the messages given up to the one at its position, in the order given: not by position.
#[test]
fn a_key_shared_consumer_acknowledges_in_the_order_given() {
    let given = || {
        let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..key_shared() });
        for entry in [1, 2, 0] {
            t.deliver(1, single(entry));
        }
        t.take(3);
        t.actions();
        t
    };
    // Up to 0, the last given: the messages given before it too, though further on in the segment.
    let mut t = given();
    t.consumer.acknowledge_cumulative(&id(0, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![]), (10, 1, vec![]), (10, 2, vec![])], None)]);
    assert!(t.consumer.is_settled());
    // Up to 2: not 0, given after it.
    let mut t = given();
    t.consumer.acknowledge_cumulative(&id(2, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![]), (10, 2, vec![])], None)]);
    // One acknowledged on its own leaves the order.
    t.consumer.acknowledge(&id(0, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![])], None)]);
    assert!(t.consumer.is_settled());
    t.consumer.acknowledge_cumulative(&id(0, -1, 0), t.now);
    assert!(t.actions().is_empty());
}

/// After a new registration the broker delivers again, in the segment's order, what wasn't acknowledged. A message
/// given again keeps the place it was first given at: a cumulative ack covers no message first given after the one at
/// its position.
#[test]
fn a_key_shared_message_given_again_keeps_its_place() {
    let mut t = Test::subscribed(ConsumerOptions { ack_group_time: Duration::ZERO, ..key_shared() });
    t.deliver(1, single(1));
    t.deliver(1, single(0));
    t.take(2);
    t.consumer.on_disconnected(1, t.now);
    t.advance(Duration::from_millis(200));
    t.consumer.on_subscribed(2, 7);
    t.deliver(2, single(0));
    t.deliver(2, single(1));
    t.take(2);
    t.actions();
    t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![])], None)]);
    t.consumer.acknowledge_cumulative(&id(0, -1, 0), t.now);
    assert_eq!(acks(&t.actions()), [(vec![(10, 0, vec![])], None)]);
    assert!(t.consumer.is_settled());
}

#[test]
fn a_paused_consumer_settles_once_what_it_gave_is_acknowledged() {
    // Exclusive: the last message given, against the highest cumulative ack.
    let mut t = Test::subscribed(exclusive());
    assert!(t.consumer.is_settled(), "nothing given");
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.deliver(1, single(2));
    t.take(2);
    t.consumer.pause();
    assert_eq!((t.consumer.available(), t.consumer.next_message().is_none()), (0, true));
    assert!(!t.consumer.is_settled());
    t.consumer.acknowledge_cumulative(&id(0, -1, 0), t.now);
    assert!(!t.consumer.is_settled());
    t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
    assert!(t.consumer.is_settled(), "the message still in was never given");
    // Key_Shared: every message given.
    let mut t = Test::subscribed(key_shared());
    t.deliver(1, single(0));
    t.deliver(1, single(1));
    t.take(2);
    t.consumer.pause();
    t.consumer.acknowledge_cumulative(&id(0, -1, 0), t.now);
    assert!(!t.consumer.is_settled());
    t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
    assert!(t.consumer.is_settled());
}

#[test]
fn a_cumulative_ack_still_to_go_out_keeps_a_segment_from_draining() {
    let mut t = Test::subscribed(exclusive());
    t.consumer.on_reached_end_of_topic(1);
    t.consumer.acknowledge_cumulative(&id(0, -1, 0), t.now);
    assert!(!t.consumer.is_drained());
    t.advance(Duration::from_millis(100));
    assert!(t.consumer.is_drained());
}

/// A reader's subscription isn't durable and starts after its position. The broker sends the start's entry again:
/// the reader leaves out what it read, as Java's v4 consumer does, and anything earlier.
#[test]
fn a_reader_starts_after_its_position() {
    let start = id(2, 1, 3);
    let mut reader = SegmentConsumer::reader(options(), 3, TOPIC.into(), start, Instant::now());
    assert_eq!(reader.position(), Some(start));
    let subscribe = reader.subscribe_command(7).subscribe;
    assert_eq!((subscribe.durable, EntryId::from_proto(&subscribe.start_message_id)), (Some(false), start));
    reader.on_subscribed(1, 7);
    reader.on_message(1, &single(1).0, &single(1).1);
    let (message, section) = batch(2, 3, Vec::new());
    reader.on_message(1, &message, &section);
    reader.on_message(1, &single(3).0, &single(3).1);
    assert_eq!(reader.available(), 2);
    assert_eq!(reader.next_message().unwrap().id.entry, id(2, 2, 3));
    assert_eq!(reader.position(), Some(id(2, 2, 3)));
    reader.next_message();
    assert_eq!(reader.position(), Some(id(3, -1, 0)));
    // A subscription that is durable has no position, and says nothing of one.
    let t = Test::subscribed(options());
    let subscribe = t.consumer.subscribe_command(7).subscribe;
    assert_eq!((t.consumer.position(), subscribe.durable, subscribe.start_message_id.as_option()), (None, None, None));
}

/// At the latest position, a reader subscribes without permits until it is told where that is.
#[test]
fn a_reader_at_the_latest_position_waits_for_where_that_is() {
    let mut reader = SegmentConsumer::reader(options(), 3, TOPIC.into(), EntryId::LATEST, Instant::now());
    assert_eq!((reader.subscription(), reader.poll_action()), (None, Some(Action::Connect { generation: 1 })));
    reader.on_subscribed(1, 7);
    assert_eq!((reader.subscription(), reader.poll_action()), (Some(1), None));
    // An answer on another subscription is no news.
    reader.resolve(2, id(5, -1, 0));
    assert_eq!(reader.poll_action(), None);
    reader.resolve(1, id(5, -1, 0));
    let actions: Vec<Action> = std::iter::from_fn(|| reader.poll_action()).collect();
    assert_eq!(actions, [Action::Subscribed(Ok(())), Action::Send(Box::new(permits(7, 4)))]);
    assert_eq!(reader.position(), Some(id(5, -1, 0)));
    // Once known, it stays.
    reader.resolve(1, id(9, -1, 0));
    assert_eq!((reader.position(), reader.poll_action()), (Some(id(5, -1, 0)), None));
}

// A classic reader.

/// The settings of a classic reader that starts after `start`, or at it.
fn reading_from(start: EntryId, start_inclusive: bool) -> ConsumerOptions {
    let reader_start = Some(ReaderStart::Message(start));
    ConsumerOptions { sub_type: SubType::Exclusive, reader_start, start_inclusive, ..options() }
}

/// Where its next subscription starts, which isn't durable.
fn next_start(t: &Test) -> EntryId {
    let subscribe = t.consumer.subscribe_command(7).subscribe;
    assert_eq!(subscribe.durable, Some(false));
    EntryId::from_proto(&subscribe.start_message_id)
}

/// The permits that a subscription starts with.
fn granted() -> Action {
    Action::Send(Box::new(permits(7, 4)))
}

fn unavailable() -> RegisterError {
    RegisterError::Unavailable("the connection went".into())
}

/// Java `TopicReaderTest`'s `testReaderStartMessageIdAtExpectedPos` and `testReaderStartInMiddleOfBatch`, and Go
/// `TestReaderOnSpecificMessageWithBatching`: a classic reader reads from the message after its start on, or from the
/// start itself, wherever that is in its batch. The broker starts again at the start's entry, so the reader leaves out
/// what that entry has before its first message, which counts as taken. It leaves out nothing else, not even a message
/// of a lower id: a topic that moves to another cluster starts its ids again.
#[test]
fn a_classic_reader_starts_after_a_message_or_at_it() {
    let read = |start, start_inclusive| {
        let mut t = Test::new(reading_from(start, start_inclusive));
        assert_eq!((next_start(&t), t.actions()), (start, vec![Action::Connect { generation: 1 }]));
        t.consumer.on_subscribed(1, 7);
        assert_eq!(t.actions(), [Action::Subscribed(Ok(())), granted()]);
        for entry in [single(1), batch(2, 3, Vec::new()), single(3)] {
            t.deliver(1, entry);
        }
        let read = t.take_all();
        // Five messages came in, each taken or left out. A grant is for two at least, so the last one can still wait.
        assert!((4..=5).contains(&flows(&t.actions()).iter().sum::<u32>()));
        read
    };
    let all = [(1, -1), (2, 0), (2, 1), (2, 2), (3, -1)];
    let without = |left_out: Range<usize>| [&all[..left_out.start], &all[left_out.end..]].concat();
    for (start, exclusive, inclusive) in [
        (EntryId::EARLIEST, 0..0, 0..0),
        (id(1, -1, 0), 0..1, 0..0),
        (id(2, 0, 3), 1..2, 0..0),
        (id(2, 1, 3), 1..3, 1..2),
        (id(2, 2, 3), 1..4, 1..3),
        // The id of a whole entry that is a batch leaves out none of it.
        (id(2, -1, 0), 0..0, 0..0),
    ] {
        assert_eq!((read(start, false), read(start, true)), (without(exclusive), without(inclusive)), "{start:?}");
    }
}

/// Java `NonDurableSubscriptionTest.testNonDurableSubscription`: a classic reader that loses its connection goes on
/// after the last message it gave, also when it starts at a message rather than after it. Those that it had in come
/// again. One that gave none yet starts where it did.
#[test]
fn a_classic_reader_goes_on_after_the_last_message_it_gave() {
    for start_inclusive in [false, true] {
        let mut t = Test::subscribed(reading_from(id(1, -1, 0), start_inclusive));
        t.deliver(1, single(1));
        t.reconnect();
        assert_eq!(next_start(&t), id(1, -1, 0));
        t.deliver(2, single(1));
        assert_eq!(t.take_all(), if start_inclusive { vec![(1, -1)] } else { vec![] });
        t.deliver(2, batch(2, 3, Vec::new()));
        t.deliver(2, single(3));
        t.take(2);
        t.reconnect();
        assert_eq!(next_start(&t), id(2, 1, 3));
        t.deliver(3, batch(2, 3, Vec::new()));
        t.deliver(3, single(3));
        assert_eq!(t.take_all(), [(2, 2), (3, -1)]);
    }
}

/// Java `ClusterMigrationTest.testMigrationWithReader`, as master has it, without the migration: a classic reader that
/// subscribes again on another cluster takes the messages that the broker there gives it, though their ids are lower
/// than the last one it read. What it acknowledged hides none of them: neither an ack that still waits as the
/// connection goes, nor that of a message which reaches the application only once the reader has subscribed again.
#[test]
fn a_classic_readers_acks_hide_no_message() {
    for acknowledged_before in [true, false] {
        let mut t = Test::subscribed(reading_from(EntryId::EARLIEST, false));
        t.deliver(1, single(5));
        t.take(1);
        if acknowledged_before {
            t.consumer.acknowledge_cumulative(&id(5, -1, 0), t.now);
        }
        t.reconnect();
        // The ack that waited goes out all the same.
        assert_eq!(acks(&t.actions()).len(), usize::from(acknowledged_before));
        if !acknowledged_before {
            t.consumer.acknowledge_cumulative(&id(5, -1, 0), t.now);
        }
        t.deliver(2, single(1));
        assert_eq!(t.take_all(), [(1, -1)], "acknowledged before: {acknowledged_before}");
        t.consumer.acknowledge_cumulative(&id(1, -1, 0), t.now);
        t.advance(Duration::from_millis(100));
        assert_eq!(acks(&t.actions()), [(vec![(10, 1, vec![])], None)]);
    }
}

/// Only the broker knows where the latest position is. A classic reader that starts there asks it, and has neither
/// subscribed nor permits until it knows. It then keeps that place: if it has to subscribe again before its first
/// message, it starts from there, where Java's v4 reader starts at the latest position again, without what came
/// meanwhile.
#[test]
fn a_classic_reader_at_the_latest_position_keeps_the_place_it_was_told() {
    let mut t = Test::new(reading_from(EntryId::LATEST, false));
    t.actions();
    t.consumer.on_subscribed(1, 7);
    assert_eq!((next_start(&t), t.actions()), (EntryId::LATEST, vec![Action::Locate { generation: 1 }]));
    assert_eq!(t.consumer.subscription(), Some(1));
    // An answer on another subscription is no news, and neither is a second one.
    t.consumer.on_located(2, Ok(id(9, -1, 0)));
    assert!(t.actions().is_empty());
    t.consumer.on_located(1, Ok(id(4, -1, 0)));
    assert_eq!(t.actions(), [Action::Subscribed(Ok(())), granted()]);
    t.consumer.on_located(1, Ok(id(9, -1, 0)));
    t.reconnect();
    assert_eq!((next_start(&t), t.actions()), (id(5, -1, 0), vec![Action::Connect { generation: 2 }, granted()]));
    t.deliver(2, single(5));
    assert_eq!(t.take_all(), [(5, -1)]);

    // Its connection goes before the answer: it asks again. If the broker doesn't tell, the reader starts all the same,
    // and asks the next time it subscribes.
    let mut t = Test::subscribed(reading_from(EntryId::LATEST, false));
    t.reconnect();
    assert_eq!(t.actions(), [Action::Connect { generation: 2 }, Action::Locate { generation: 2 }]);
    t.consumer.on_located(2, Err(unavailable()));
    assert_eq!(t.actions(), [Action::Subscribed(Ok(())), granted()]);
    t.reconnect();
    assert_eq!(t.actions(), [Action::Connect { generation: 3 }, Action::Locate { generation: 3 }]);
    // Also once a seek that went out before has failed.
    t.consumer.on_located(3, Err(unavailable()));
    t.consumer.seek(EARLIEST, t.now).unwrap();
    t.reconnect();
    t.actions();
    t.consumer.on_sought(3, Err(unavailable()));
    let failed = Action::Sought(Err(SeekError::Failed(unavailable())));
    assert_eq!((next_start(&t), t.actions()), (EntryId::LATEST, vec![Action::Locate { generation: 4 }, failed]));
}

/// Java `ReaderTest.testReaderWithTimeLong`, as the engine has it: a classic reader that starts some time back
/// subscribes at the earliest position, with how long back that is, and asks the broker where that led before it has
/// subscribed. It then keeps that place, and says no more how long back it started: the broker counts back at each
/// subscribe that does. Java's reader says it again after a seek to the earliest position or to a publish time, and
/// when it subscribes again before its first message.
#[test]
fn a_classic_reader_that_starts_some_time_back_counts_back_once() {
    let options = || ConsumerOptions {
        reader_start: Some(ReaderStart::Ago { seconds: 7200 }),
        ..reading_from(EntryId::EARLIEST, false)
    };
    let next =
        |t: &Test| (next_start(t), t.consumer.subscribe_command(7).subscribe.start_message_rollback_duration_sec);
    let (back, connect) = ((EntryId::EARLIEST, Some(7200)), |generation| Action::Connect { generation });
    let mut t = Test::new(options());
    assert_eq!((next(&t), t.actions()), (back, vec![connect(1)]));
    t.consumer.on_subscribed(1, 7);
    assert_eq!((next(&t), t.actions()), (back, vec![Action::Locate { generation: 1 }]));
    // The connection goes before the answer: the broker lost the place, and it asks for it again.
    t.reconnect();
    assert_eq!((next(&t), t.actions()), (back, vec![connect(2), Action::Locate { generation: 2 }]));
    t.consumer.on_located(2, Ok(id(4, -1, 0)));
    assert_eq!((next(&t), t.actions()), ((id(5, -1, 0), None), vec![Action::Subscribed(Ok(())), granted()]));
    // It knows that the last message is from before.
    assert!(!t.consumer.is_behind(&id(4, -1, 0)) && t.consumer.is_behind(&id(5, -1, 0)));
    assert!(!t.consumer.starts_with_the_last_message());
    t.reconnect();
    assert_eq!((next(&t), t.actions()), ((id(5, -1, 0), None), vec![connect(3), granted()]));
    t.consumer.seek(EARLIEST, t.now).unwrap();
    assert_eq!(next(&t), (EntryId::EARLIEST, None));
    t.consumer.on_sought(3, Ok(()));
    assert_eq!(next(&t), (EntryId::EARLIEST, None));

    // The broker doesn't tell: it starts all the same, from there. It counts back again if it subscribes again before
    // its first message, but not while a seek is out, nor after that message.
    let mut t = Test::subscribed(options());
    t.consumer.on_located(1, Err(unavailable()));
    assert_eq!((next(&t), t.actions()), (back, vec![Action::Subscribed(Ok(())), granted()]));
    t.consumer.seek(SeekTo::PublishTime(1234), t.now).unwrap();
    assert_eq!(next(&t), (EntryId::EARLIEST, None));
    t.consumer.on_sought(1, Err(unavailable()));
    assert_eq!(next(&t), back);
    t.deliver(1, single(6));
    assert_eq!((t.take_all(), next(&t)), (vec![(6, -1)], (id(6, -1, 0), None)));
}

/// What Java `TopicReaderTest.testHasMessageAvailable` and `testHasMessageAvailableOnEmptyTopic` ask of a reader that
/// read nothing: whether the topic's last message comes after its start, or is its start for an inclusive one. Once it
/// gave a message, whether it comes after that one.
#[test]
fn a_classic_reader_is_behind_the_topics_last_message_or_not() {
    // As the broker names the last message of a batch, without the batch's size.
    let (in_batch, alone) = (id(5, 2, 0), id(6, -1, 0));
    let behind =
        |start, start_inclusive, last| Test::subscribed(reading_from(start, start_inclusive)).consumer.is_behind(&last);
    for (start, last, exclusive, inclusive) in [
        (EntryId::EARLIEST, in_batch, true, true),
        // The topic has no message.
        (EntryId::EARLIEST, EntryId::EARLIEST, false, false),
        (id(5, 1, 3), in_batch, true, true),
        (id(5, 2, 3), in_batch, false, true),
        (id(5, 2, 3), alone, true, true),
        (alone, alone, false, true),
        // The only message of a batch. Java's reader has none to read there, even if it is inclusive.
        (id(6, 0, 1), id(6, 0, 0), false, true),
        (alone, in_batch, false, false),
        // Until the broker tells where that is.
        (EntryId::LATEST, alone, false, false),
    ] {
        assert_eq!(
            (behind(start, false, last), behind(start, true, last)),
            (exclusive, inclusive),
            "{start:?} {last:?}"
        );
    }
    let mut t = Test::subscribed(reading_from(id(5, 1, 3), true));
    t.deliver(1, batch(5, 3, Vec::new()));
    t.take(1);
    assert!(t.consumer.is_behind(&in_batch));
    t.take(1);
    assert!(!t.consumer.is_behind(&in_batch));
}

/// Java `ReaderTest.testReadMessageWithoutBatchingWithMessageInclusive`: a classic reader that starts at the latest
/// position, not after it, starts with the topic's last message, until it gives one or seeks elsewhere. So does one
/// that seeks there.
#[test]
fn an_inclusive_classic_reader_at_the_latest_position_starts_with_the_last_message() {
    let starts_with_the_last = |t: &Test| t.consumer.starts_with_the_last_message();
    assert!(!starts_with_the_last(&Test::subscribed(reading_from(EntryId::LATEST, false))));
    assert!(!starts_with_the_last(&Test::subscribed(reading_from(EntryId::EARLIEST, true))));
    let mut t = Test::subscribed(reading_from(EntryId::LATEST, true));
    t.consumer.on_located(1, Ok(id(4, -1, 0)));
    assert!(starts_with_the_last(&t));
    t.deliver(1, single(5));
    t.take(1);
    assert!(!starts_with_the_last(&t));
    for (generation, to, expected) in [(1, SeekTo::Message(EntryId::LATEST), true), (2, SeekTo::PublishTime(1), false)]
    {
        t.consumer.seek(to, t.now).unwrap();
        t.reconnect();
        t.consumer.on_sought(generation, Ok(()));
        t.consumer.on_located(generation + 1, Ok(id(5, -1, 0)));
        assert_eq!(starts_with_the_last(&t), expected, "{to:?}");
    }
}

/// A classic reader that seeks to a message goes on after it, or from it on, as one that starts there. The broker
/// closes its consumer before it answers, and can have moved its subscription already: a subscription made meanwhile
/// starts at the message sought. If the seek fails, the reader's place is what it was.
#[test]
fn a_classic_reader_seeks_to_a_message() {
    for start_inclusive in [false, true] {
        let mut t = Test::subscribed(reading_from(EntryId::EARLIEST, start_inclusive));
        t.deliver(1, single(4));
        t.take(1);
        let to = SeekTo::Message(id(2, 1, 3));
        t.consumer.seek(to, t.now).unwrap();
        assert_eq!(next_start(&t), id(2, 1, 3));
        t.consumer.on_disconnected(1, t.now);
        t.actions();
        t.consumer.on_sought(1, Err(unavailable()));
        assert_eq!(next_start(&t), id(4, -1, 0));
        assert_eq!(t.actions(), [Action::Sought(Err(SeekError::Failed(unavailable())))]);

        t.advance(Duration::from_millis(200));
        t.consumer.on_subscribed(2, 7);
        t.consumer.seek(to, t.now).unwrap();
        t.consumer.on_disconnected(2, t.now);
        t.actions();
        t.consumer.on_sought(2, Ok(()));
        assert_eq!((next_start(&t), t.actions()), (id(2, 1, 3), vec![Action::Sought(Ok(()))]));
        t.advance(Duration::from_millis(200));
        t.consumer.on_subscribed(3, 7);
        assert_eq!(t.actions(), [Action::Connect { generation: 3 }, granted()]);
        t.deliver(3, batch(2, 3, Vec::new()));
        assert_eq!(t.take_all(), if start_inclusive { vec![(2, 1), (2, 2)] } else { vec![(2, 2)] });
    }
}

/// Only the broker knows where a publish time leads, or the latest position. A classic reader that seeks there is done
/// once it subscribed again and was told, whether the broker answers the seek before it closes the reader's consumer,
/// after that, or once the reader subscribed again. It then keeps that place, as one that starts at the latest position
/// does.
#[test]
fn a_classic_reader_that_seeks_by_time_keeps_the_place_it_was_told() {
    for (to, meanwhile) in
        [(SeekTo::PublishTime(1234), EntryId::EARLIEST), (SeekTo::Message(EntryId::LATEST), EntryId::LATEST)]
    {
        for answered in ["before the close", "after the close", "once subscribed again"] {
            let mut t = Test::subscribed(reading_from(EntryId::EARLIEST, false));
            t.deliver(1, single(1));
            t.take(1);
            t.consumer.seek(to, t.now).unwrap();
            assert_eq!(seeks(&t.actions()), [1]);
            if answered == "before the close" {
                t.consumer.on_sought(1, Ok(()));
                // On its way since before the seek.
                t.deliver(1, single(2));
                assert!(t.actions().is_empty());
            }
            t.consumer.on_disconnected(1, t.now);
            if answered == "after the close" {
                t.consumer.on_sought(1, Ok(()));
            }
            t.advance(Duration::from_millis(200));
            assert_eq!((next_start(&t), t.actions()), (meanwhile, vec![Action::Connect { generation: 2 }]));
            t.consumer.on_subscribed(2, 7);
            if answered == "once subscribed again" {
                assert!(t.actions().is_empty());
                t.consumer.on_sought(1, Ok(()));
            }
            assert_eq!((next_start(&t), t.actions()), (meanwhile, vec![Action::Locate { generation: 2 }]));
            assert_eq!(t.consumer.seek(EARLIEST, t.now), Err(SeekError::InProgress));
            t.consumer.on_located(2, Ok(id(6, -1, 0)));
            assert_eq!((t.actions(), t.consumer.available()), (vec![granted(), Action::Sought(Ok(()))], 0));
            t.reconnect();
            assert_eq!(next_start(&t), id(7, -1, 0));
        }
    }
}

/// If a classic reader has to subscribe again before it was told where its seek led, the broker may have lost the
/// place, with the topic: the reader seeks again. If the broker doesn't tell, or not within the operation timeout, the
/// seek fails, and the reader goes on from wherever it is. So it does if the broker answers, but doesn't close the
/// reader's consumer within that time. A seek that the broker didn't answer fails at once, and the reader's place is what
/// it was.
#[test]
fn a_classic_reader_seeks_again_until_it_knows_its_place() {
    let to = SeekTo::PublishTime(1234);
    let moved = || {
        let mut t = Test::subscribed(reading_from(EntryId::EARLIEST, false));
        t.deliver(1, single(1));
        t.take(1);
        t.consumer.seek(to, t.now).unwrap();
        t.consumer.on_disconnected(1, t.now);
        t.consumer.on_sought(1, Ok(()));
        t.advance(Duration::from_millis(200));
        t.consumer.on_subscribed(2, 7);
        assert_eq!(t.actions().last(), Some(&Action::Locate { generation: 2 }));
        t
    };
    let mut t = moved();
    t.reconnect();
    let actions = t.actions();
    assert_eq!((next_start(&t), flows(&actions)), (EntryId::EARLIEST, vec![4]));
    let Some(Action::Seek { generation: 3, command }) = actions.last() else { panic!("no seek: {actions:?}") };
    assert_eq!(command.seek.message_publish_time, Some(1234));
    t.consumer.on_disconnected(3, t.now);
    t.consumer.on_sought(3, Ok(()));
    t.advance(Duration::from_millis(200));
    t.consumer.on_subscribed(4, 7);
    t.consumer.on_located(4, Ok(id(6, -1, 0)));
    assert_eq!((next_start(&t), t.actions().last()), (id(7, -1, 0), Some(&Action::Sought(Ok(())))));

    let mut t = moved();
    t.consumer.on_located(2, Err(unavailable()));
    assert_eq!(t.actions(), [granted(), Action::Sought(Err(SeekError::Failed(unavailable())))]);
    assert_eq!(next_start(&t), EntryId::EARLIEST);

    let mut t = moved();
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + Duration::from_millis(800)));
    t.advance(Duration::from_millis(800));
    assert_eq!((next_start(&t), t.actions()), (EntryId::EARLIEST, vec![Action::Sought(Err(SeekError::Timeout))]));
    // The answer still tells its place.
    t.consumer.on_located(2, Ok(id(6, -1, 0)));
    assert_eq!((next_start(&t), t.actions()), (id(7, -1, 0), vec![granted()]));

    t.consumer.seek(to, t.now).unwrap();
    t.consumer.on_sought(2, Ok(()));
    t.actions();
    assert_eq!(t.consumer.poll_timeout(), Some(t.now + Duration::from_secs(1)));
    t.advance(Duration::from_secs(1));
    assert_eq!((next_start(&t), t.actions()), (EntryId::EARLIEST, vec![Action::Sought(Err(SeekError::Timeout))]));

    let mut t = moved();
    t.consumer.on_located(2, Ok(id(6, -1, 0)));
    t.consumer.seek(to, t.now).unwrap();
    t.consumer.on_disconnected(2, t.now);
    t.actions();
    t.consumer.on_sought(2, Err(unavailable()));
    assert_eq!(t.actions(), [Action::Sought(Err(SeekError::Failed(unavailable())))]);
    assert_eq!(next_start(&t), id(7, -1, 0));
}

/// While it waits to be told its place, a classic reader closes, or has its subscription removed, as one that is
/// subscribed. A seek asked for meanwhile goes out once it knows.
#[test]
fn a_classic_reader_can_close_or_seek_before_it_knows_its_place() {
    let locating = || Test::subscribed(reading_from(EntryId::LATEST, false));
    let mut t = locating();
    t.consumer.close();
    assert_eq!(t.actions(), [Action::CloseConsumer { generation: 1 }]);
    t.consumer.on_located(1, Ok(id(4, -1, 0)));
    t.consumer.on_closed(1);
    assert_eq!(t.actions(), [Action::Closed]);

    let mut t = locating();
    t.consumer.unsubscribe().unwrap();
    assert_eq!(t.actions(), [Action::Unsubscribe { generation: 1 }]);

    let mut t = locating();
    t.consumer.seek(EARLIEST, t.now).unwrap();
    assert!(t.actions().is_empty());
    t.consumer.on_located(1, Ok(id(4, -1, 0)));
    assert_eq!(seeks(&t.actions()), [1]);
}

/// Java `ReaderMessagingTest.testReaderReconnectAndRead`, of a non-persistent topic, which has no places: each of its
/// messages has the id 0:0. A classic reader asks for none there, and leaves nothing out, whatever it started from,
/// gave or sought.
#[test]
fn a_classic_reader_of_a_non_persistent_topic_leaves_nothing_out() {
    let now = Instant::now();
    let every_message = |start, start_inclusive| {
        let topic = "non-persistent://t/n/x".to_string();
        let consumer = SegmentConsumer::new(reading_from(start, start_inclusive), 0, topic, now);
        let mut t = Test { consumer, now };
        t.actions();
        t.consumer.on_subscribed(1, 7);
        assert_eq!(t.actions(), [Action::Subscribed(Ok(())), granted()]);
        let read = |t: &mut Test, generation| {
            t.deliver(generation, single(0));
            t.deliver(generation, single(0));
            assert_eq!(t.take_all(), [(0, -1), (0, -1)]);
            assert_eq!(flows(&t.actions()), [2]);
        };
        read(&mut t, 1);
        t.reconnect();
        assert_eq!((next_start(&t), t.actions()), (start, vec![Action::Connect { generation: 2 }, granted()]));
        read(&mut t, 2);
        // The broker answers a seek there, and leaves the consumer as it is.
        for to in [SeekTo::Message(id(0, -1, 0)), SeekTo::Message(EntryId::LATEST), SeekTo::PublishTime(1)] {
            t.consumer.seek(to, t.now).unwrap();
            t.consumer.on_sought(2, Ok(()));
            assert_eq!(t.actions().last(), Some(&Action::Sought(Ok(()))));
            read(&mut t, 2);
        }
        // Also if the topic is unloaded before the answer.
        t.consumer.seek(SeekTo::PublishTime(1), t.now).unwrap();
        t.reconnect();
        t.actions();
        t.consumer.on_sought(2, Ok(()));
        assert_eq!(t.actions(), [granted(), Action::Sought(Ok(()))]);
        read(&mut t, 3);
    };
    for start in [EntryId::EARLIEST, EntryId::LATEST, id(0, -1, 0)] {
        every_message(start, false);
        every_message(start, true);
    }
}
