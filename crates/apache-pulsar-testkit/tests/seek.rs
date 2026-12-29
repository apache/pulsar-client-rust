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

//! Seeks, with segment consumers as the client and the simulated cluster as the 4.0.14 and 5.0.1 brokers: the scenarios
//! of the Java v4 client's `SubscriptionSeekTest` and `ConsumerSeekBatchIndexAckTest` (`tests/PORTING-classic.md`), and
//! what a real broker's timing decides: whose answer comes first, and a connection lost before it.

use std::time::Duration;

use apache_pulsar_protocol::consumer::{ConsumerOptions, ReaderStart, SeekError, SeekTo};
use apache_pulsar_protocol::entry::ReceivedMessage;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::proto::{MessageMetadata, SingleMessageMetadata};
use apache_pulsar_testkit::consumer::ConsumerHarness;
use apache_pulsar_testkit::scalable::World;
use buffa::Message;
use bytes::{BufMut, Bytes, BytesMut};

const TOPIC: &str = "persistent://public/default/orders";
const SUB: &str = "my-subscription";

const EARLIEST: SeekTo = SeekTo::Message(EntryId::EARLIEST);

/// Long enough for a consumer to subscribe again after the broker closed it.
const RECONNECT: Duration = Duration::from_millis(200);

/// A world with [`TOPIC`], not partitioned: its one segment, 0, goes by the topic's name.
fn world() -> World {
    let mut world = World::default();
    world.create_legacy_topic(TOPIC, 0);
    world
}

/// The options of a Java consumer that sets none, but for the initial position.
fn options() -> ConsumerOptions {
    ConsumerOptions {
        subscription: SUB.into(),
        sub_type: SubType::Exclusive,
        initial_position: InitialPosition::Earliest,
        ..Default::default()
    }
}

/// Stores `value` in [`TOPIC`], published at `publish_time`, without batching.
fn publish(world: &mut World, publish_time: u64, value: &str) -> EntryId {
    let metadata = MessageMetadata { producer_name: "producer".into(), publish_time, ..Default::default() };
    let (ledger, entry) = world.publish_raw(TOPIC, 0, metadata, Bytes::copy_from_slice(value.as_bytes()));
    EntryId { ledger_id: ledger as i64, entry_id: entry as i64, partition: -1, batch_index: -1, batch_size: 0 }
}

/// Stores the messages of Java's tests, `my-message-0` on, a second apart from 1 s on.
fn publish_all(world: &mut World, count: u64) -> Vec<EntryId> {
    (0..count).map(|i| publish(world, 1000 * (i + 1), &format!("my-message-{i}"))).collect()
}

/// Stores `values` in [`TOPIC`] as a batch.
fn publish_batch(world: &mut World, values: &[String]) {
    let mut payload = BytesMut::new();
    for value in values {
        let single = SingleMessageMetadata { payload_size: value.len() as i32, ..Default::default() };
        payload.put_u32(single.encoded_len());
        payload.put_slice(&single.encode_to_vec());
        payload.put_slice(value.as_bytes());
    }
    let metadata = MessageMetadata {
        producer_name: "producer".into(),
        num_messages_in_batch: Some(values.len() as i32),
        ..Default::default()
    };
    world.publish_raw(TOPIC, 0, metadata, payload.freeze());
}

fn names(range: std::ops::Range<u64>) -> Vec<String> {
    range.map(|i| format!("my-message-{i}")).collect()
}

fn values(messages: &[ReceivedMessage]) -> Vec<String> {
    messages.iter().map(|m| String::from_utf8(m.payload.to_vec()).unwrap()).collect()
}

/// `SubscriptionSeekTest.testSeek`: to the latest, the earliest, a message, and the ledgers before and after the
/// topic's. The broker closes the consumer each time, and it comes back.
#[test]
fn a_seek_by_id_moves_the_subscription() {
    let mut world = world();
    let ids = publish_all(&mut world, 10);
    let mut h = ConsumerHarness::new(world, TOPIC, 0, options());
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 10);
    let before = EntryId { ledger_id: ids[5].ledger_id - 1, ..ids[5] };
    let after = EntryId { ledger_id: ids[5].ledger_id + 1, ..ids[5] };
    let seeks = [(EntryId::LATEST, 0), (EntryId::EARLIEST, 10), (ids[5], 5), (before, 10), (after, 0)];
    for (id, backlog) in seeks {
        h.seek(0, SeekTo::Message(id)).unwrap();
        assert_eq!(h.members[0].sought.pop(), Some(Ok(())));
        assert_eq!((h.world.backlog(TOPIC, 0, SUB), h.world.consumer_count(TOPIC, 0, SUB)), (backlog, 0), "{id:?}");
        h.advance(RECONNECT);
        assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 1);
    }
}

/// `SubscriptionSeekTest.testSeekTime`: to after the last message, and to before the first. To a time between, the
/// subscription starts at the first message published then or after.
#[test]
fn a_seek_by_time_moves_the_subscription() {
    let mut world = world();
    publish_all(&mut world, 10);
    let mut h = ConsumerHarness::new(world, TOPIC, 0, options());
    for (time, first) in [(10_001, 10), (1, 0), (5000, 4), (5001, 5)] {
        h.seek(0, SeekTo::PublishTime(time)).unwrap();
        assert_eq!(h.world.backlog(TOPIC, 0, SUB), 10 - first as usize);
        h.advance(RECONNECT);
        assert_eq!(h.take_values(0), names(first..10));
    }
}

/// `SubscriptionSeekTest.testSeekIsByReceive`: what comes first after a seek to a message is the next one. And
/// `testSeekBoundaryDropDoesNotLeakPermit`: the message left out gives its permit back, the only one of a receiver queue
/// of one.
#[test]
fn a_seek_to_a_message_receives_the_next_one() {
    let mut world = world();
    let ids = publish_all(&mut world, 10);
    let mut h = ConsumerHarness::new(world, TOPIC, 0, ConsumerOptions { receiver_queue_size: 1, ..options() });
    h.seek(0, SeekTo::Message(ids[5])).unwrap();
    h.advance(RECONNECT);
    let received: Vec<String> = (6..10).flat_map(|_| h.take_values(0)).collect();
    assert_eq!(received, names(6..10));
}

/// The same for the messages of batches, and `SubscriptionSeekTest.testSeekForBatch`: a consumer whose start is
/// inclusive (`startMessageIdInclusive`) receives the message itself. Whether the broker keeps track of the messages
/// acknowledged in a batch or not.
#[test]
fn a_seek_to_a_message_of_a_batch_receives_the_next_one_or_it() {
    for (batch_index_acks, start_inclusive) in [(true, false), (true, true), (false, false), (false, true)] {
        let mut world = world();
        world.batch_index_acks = batch_index_acks;
        let all = names(0..10);
        for batch in all.chunks(3) {
            publish_batch(&mut world, batch);
        }
        let mut h = ConsumerHarness::new(world, TOPIC, 0, ConsumerOptions { start_inclusive, ..options() });
        let messages = h.take(0);
        assert_eq!(values(&messages), all);
        for (at, message) in messages.iter().enumerate() {
            h.seek(0, SeekTo::Message(message.id.entry)).unwrap();
            h.advance(RECONNECT);
            assert_eq!(h.take_values(0), all[at + usize::from(!start_inclusive)..]);
        }
    }
}

/// `ConsumerSeekBatchIndexAckTest.testSeekReplaysBatchAfterSuccessWhileDisconnected`: the broker answers the seek while
/// the consumer, which it closed, hasn't subscribed again. An ack of a part of a batch, still waiting, is forgotten: the
/// whole batch comes again.
#[test]
fn a_seek_answered_while_not_subscribed_replays_a_batch() {
    for partial_ack in [false, true] {
        let mut world = world();
        publish_batch(&mut world, &names(0..2));
        let options = ConsumerOptions { ack_group_time: Duration::from_secs(3600), ..options() };
        let mut h = ConsumerHarness::new(world, TOPIC, 0, options);
        let messages = h.take(0);
        assert_eq!(values(&messages), names(0..2));
        if partial_ack {
            h.ack(0, &messages[0].id);
        }
        h.seek(0, EARLIEST).unwrap();
        assert_eq!((&h.members[0].sought[..], h.members[0].consumer.subscription()), (&[Ok(())][..], None));
        h.advance(RECONNECT);
        assert_eq!(h.take_values(0), names(0..2));
    }
}

/// `SubscriptionSeekTest.testShouldCloseAllConsumersForMultipleConsumerDispatcherWhenSeek` and
/// `testOnlyCloseActiveConsumerForSingleActiveConsumerDispatcherWhenSeek`: a seek closes every consumer of a Shared
/// subscription, and only the active one of a Failover subscription. Those it closed come back.
#[test]
fn a_seek_closes_the_consumers_the_broker_delivers_to() {
    for (sub_type, closed) in [(SubType::Shared, 2), (SubType::Failover, 1)] {
        let consumer = |name: &str| ConsumerOptions { consumer_name: Some(name.into()), sub_type, ..options() };
        let mut h = ConsumerHarness::new(world(), TOPIC, 0, consumer("c1"));
        h.join(TOPIC, 0, consumer("c2"));
        h.seek(0, EARLIEST).unwrap();
        assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 2 - closed);
        h.advance(RECONNECT);
        assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 2);
        // A first subscription, and a second one for those that came back.
        let again = h.members.iter().filter(|member| member.consumer.subscription() == Some(2));
        assert_eq!(again.count(), closed);
    }
}

/// A Failover subscription's consumer that isn't its active one can move it too, and stays subscribed. The active one
/// comes back, is the active one again, and gets the messages from the new position on, the one that the seek names too:
/// only the consumer that seeks leaves it out, as in Java.
#[test]
fn a_consumer_that_is_not_the_active_one_moves_a_failover_subscription() {
    let mut world = world();
    let ids = publish_all(&mut world, 10);
    let consumer =
        |name: &str| ConsumerOptions { consumer_name: Some(name.into()), sub_type: SubType::Failover, ..options() };
    let mut h = ConsumerHarness::new(world, TOPIC, 0, consumer("c1"));
    h.join(TOPIC, 0, consumer("c2"));
    let (active, standby) = if h.members[0].active.last() == Some(&true) { (0, 1) } else { (1, 0) };
    assert_eq!(h.take_values(active), names(0..10));
    h.seek(standby, SeekTo::Message(ids[5])).unwrap();
    let subscriptions = |h: &ConsumerHarness| [active, standby].map(|m| h.members[m].consumer.subscription());
    assert_eq!(subscriptions(&h), [None, Some(1)]);
    // Nobody is the active one until a consumer comes or goes, so another seek closes nobody.
    h.seek(standby, SeekTo::Message(ids[3])).unwrap();
    assert_eq!((&h.members[standby].sought[..], h.world.consumer_count(TOPIC, 0, SUB)), (&[Ok(()), Ok(())][..], 1));
    h.advance(RECONNECT);
    assert_eq!(subscriptions(&h), [Some(2), Some(1)]);
    assert_eq!(h.members[active].active.last(), Some(&true));
    assert!(h.take(standby).is_empty());
    assert_eq!(h.take_values(active), names(3..10));
    // What it didn't acknowledge goes to the one that sought.
    h.close(active);
    assert_eq!(h.take_values(standby), names(4..10));
}

/// A consumer that joins before the broker answers a seek can make the one that seeks the active one. Messages from after
/// the seek then come before its answer. The consumer can't tell them from those before, so it asks for everything
/// again: none is lost.
#[test]
fn a_consumer_that_becomes_the_active_one_during_its_seek_loses_nothing() {
    let mut world = world();
    publish_all(&mut world, 10);
    let consumer = |name: &str, priority| ConsumerOptions {
        consumer_name: Some(name.into()),
        sub_type: SubType::Failover,
        priority_level: Some(priority),
        ..options()
    };
    let mut h = ConsumerHarness::new(world, TOPIC, 0, consumer("c1", 0));
    h.join(TOPIC, 0, consumer("c2", 1));
    h.world.hold_seeks = true;
    h.seek(1, EARLIEST).unwrap();
    // The broker closed the active one, which doesn't come back.
    h.close(0);
    h.join(TOPIC, 0, consumer("c3", 2));
    assert_eq!((h.members[1].active.last(), h.members[1].consumer.available()), (Some(&true), 10));
    h.world.release_seeks();
    h.pump();
    assert_eq!(h.members[1].sought, [Ok(())]);
    assert_eq!(h.take_values(1), names(0..10));
}

/// A 5.0.1 broker can let the consumer subscribe again before it answers the seek. The acks from before the seek stay
/// out of the subscription that moved, and the consumer gets each message from there on once.
#[test]
fn a_seek_answered_after_the_consumer_subscribed_again() {
    let mut world = world();
    let ids = publish_all(&mut world, 4);
    let options = ConsumerOptions { ack_group_time: Duration::from_secs(3600), ..options() };
    let mut h = ConsumerHarness::new(world, TOPIC, 0, options);
    for message in h.take(0) {
        h.ack(0, &message.id);
    }
    h.world.hold_seeks = true;
    h.seek(0, SeekTo::Message(ids[1])).unwrap();
    h.advance(RECONNECT);
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 1);
    assert_eq!((h.take(0).len(), h.members[0].sought.len()), (0, 0));
    h.world.release_seeks();
    h.pump();
    assert_eq!(h.members[0].sought, [Ok(())]);
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 3);
    assert_eq!(h.take_values(0), names(2..4));
}

/// The seeks of a classic reader, as `ReaderTest` and `TopicReaderTest` have them: to a message, to the ends of the
/// topic and to a publish time. Each is done once the reader knows its place, whether the broker answers before the
/// reader subscribes again or after. The reader goes on from there, though the topic is unloaded before its first
/// message.
#[test]
fn a_reader_keeps_the_place_that_it_seeks_to() {
    let latest = SeekTo::Message(EntryId::LATEST);
    for held in [false, true] {
        let mut world = world();
        let ids = publish_all(&mut world, 10);
        let reader_start = Some(ReaderStart::Message(EntryId::EARLIEST));
        let options = ConsumerOptions { reader_start, ..options() };
        let mut h = ConsumerHarness::new(world, TOPIC, 0, options);
        assert_eq!(h.take_values(0), names(0..10));
        let seeks = [(SeekTo::Message(ids[5]), 6), (EARLIEST, 0), (SeekTo::PublishTime(5000), 4), (latest, 10)];
        for (count, (to, first)) in (10..).zip(seeks) {
            h.world.hold_seeks = held;
            h.seek(0, to).unwrap();
            h.advance(RECONNECT);
            assert_eq!(h.members[0].sought.len(), usize::from(!held));
            h.world.release_seeks();
            h.pump();
            assert_eq!(h.members[0].sought.pop(), Some(Ok(())), "{to:?}");
            h.world.unload(TOPIC, 0);
            h.pump();
            publish(&mut h.world, 1000 * (count + 1), &format!("my-message-{count}"));
            h.advance(RECONNECT);
            assert_eq!(h.take_values(0), names(if to == latest { count } else { first }..count + 1), "{to:?}");
        }
    }
}

/// A connection lost before the answer fails the seek, which the broker may have done or not. The consumer can seek
/// again, at once: that waits until it subscribed.
#[test]
fn a_seek_fails_with_its_connection() {
    let mut world = world();
    let ids = publish_all(&mut world, 4);
    let mut h = ConsumerHarness::new(world, TOPIC, 0, options());
    h.world.hold_seeks = true;
    h.seek(0, EARLIEST).unwrap();
    assert_eq!(h.seek(0, EARLIEST), Err(SeekError::InProgress));
    h.drop_connection(0);
    let lost = SeekError::Failed(RegisterError::Unavailable("disconnected".into()));
    assert_eq!(h.members[0].sought, [Err(lost)]);
    h.world.hold_seeks = false;
    h.seek(0, SeekTo::Message(ids[2])).unwrap();
    assert_eq!(h.members[0].sought.len(), 1);
    h.advance(RECONNECT);
    assert_eq!(h.members[0].sought[1..], [Ok(())]);
    h.advance(RECONNECT);
    assert_eq!(h.take_values(0), names(3..4));
}
