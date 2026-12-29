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

//! Failover and `Key_Shared` subscriptions, a reader's key ranges, a subscription changing type, and unsubscribing,
//! with segment consumers as the client and the simulated cluster as the 4.0.14 and 5.0.1 brokers: the scenarios of the
//! Java v4 client's `PersistentFailoverE2ETest`, `PersistentTopicE2ETest`, `KeySharedSubscriptionTest`,
//! `BrokerClientIntegrationTest` and `ReaderTest` (`tests/PORTING-classic.md`).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::time::Duration;

use apache_pulsar_protocol::consumer::{ConsumerOptions, KeyShared, ReaderStart, StickyRanges, UnsubscribeError};
use apache_pulsar_protocol::entry::ReceivedMessage;
use apache_pulsar_protocol::hash::murmur3_32;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::proto::{MessageMetadata, ServerError};
use apache_pulsar_testkit::consumer::ConsumerHarness;
use apache_pulsar_testkit::scalable::World;
use bytes::Bytes;

const TOPIC: &str = "persistent://public/default/orders";
const SUB: &str = "sub";

/// A world with [`TOPIC`], not partitioned: its one segment, 0, goes by the topic's name.
fn world() -> World {
    let mut world = World::default();
    world.create_legacy_topic(TOPIC, 0);
    world
}

/// A consumer of [`SUB`] named `name`, which acknowledges at once, as the Java tests' consumers do.
fn options(name: &str, sub_type: SubType) -> ConsumerOptions {
    ConsumerOptions {
        subscription: SUB.into(),
        consumer_name: Some(name.into()),
        sub_type,
        initial_position: InitialPosition::Earliest,
        ack_group_time: Duration::ZERO,
        ..Default::default()
    }
}

/// A `Key_Shared` consumer named `name`, with the Java tests' ack timeout: sticky with the inclusive `ranges`, or
/// auto-split without.
fn key_shared(name: &str, ranges: &[(u16, u16)]) -> ConsumerOptions {
    let key_shared = match ranges {
        [] => KeyShared::AutoSplit,
        ranges => {
            let ranges = ranges.iter().map(|&(start, end)| start..=end).collect();
            KeyShared::Sticky(StickyRanges::new(ranges).unwrap())
        }
    };
    ConsumerOptions {
        key_shared,
        ack_timeout: Duration::from_secs(3),
        ack_timeout_tick: Duration::from_millis(100),
        ..options(name, SubType::Key_Shared)
    }
}

/// Stores `value` in [`TOPIC`], as a producer named `producer` sends it with `sequence_id`, its key and its ordering
/// key, without batching.
fn publish(world: &mut World, sequence_id: u64, key: Option<&str>, ordering_key: Option<&str>, value: &str) {
    let metadata = MessageMetadata {
        producer_name: "producer".into(),
        sequence_id,
        publish_time: 1,
        partition_key: key.map(str::to_string),
        ordering_key: ordering_key.map(|key| key.as_bytes().to_vec()),
        ..Default::default()
    };
    world.publish_raw(TOPIC, 0, metadata, Bytes::copy_from_slice(value.as_bytes()));
}

fn values(messages: &[ReceivedMessage]) -> Vec<String> {
    messages.iter().map(|m| String::from_utf8(m.payload.to_vec()).unwrap()).collect()
}

/// What the broker refused a member's subscribe with.
fn refused(h: &ConsumerHarness, member: usize) -> Option<ServerError> {
    match &h.members[member].subscribed {
        Some(Err(RegisterError::Server { error, .. })) => Some(*error),
        _ => None,
    }
}

/// `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition`: each consumer is told whether it is the active
/// one; only the active one receives; once it goes, the other is told it is active now, and gets what the first left
/// unacknowledged, then what comes next, in order. The closed consumer can't unsubscribe; the one left can, which
/// removes the subscription.
#[test]
fn only_the_active_consumer_receives_and_another_takes_over_when_it_goes() {
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, options("c1", SubType::Failover));
    let c2 = h.join(TOPIC, 0, options("c2", SubType::Failover));
    // Which one is active is the broker's pick, which each learns: Java's test asks the dispatcher.
    let (first, second) = if h.members[0].active.last() == Some(&true) { (0, c2) } else { (c2, 0) };
    assert_eq!(h.members[first].active.last(), Some(&true));
    assert_eq!(h.members[second].active.last(), Some(&false));
    for member in &mut h.members {
        member.active.clear();
    }
    for i in 0..100 {
        publish(&mut h.world, i, None, None, &format!("my-message-{i}"));
    }
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 100);
    assert!(h.take(second).is_empty());
    let messages = h.take(first);
    assert_eq!(values(&messages), (0..100).map(|i| format!("my-message-{i}")).collect::<Vec<_>>());
    for message in &messages {
        h.ack(first, &message.id);
    }
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);

    for i in 0..100 {
        publish(&mut h.world, 100 + i, None, None, &format!("my-message-{i}"));
    }
    let messages = h.take(first);
    assert_eq!(values(&messages[..10]), (0..10).map(|i| format!("my-message-{i}")).collect::<Vec<_>>());
    for message in &messages[..5] {
        h.ack(first, &message.id);
    }
    h.close(first);
    assert_eq!(h.members[second].active, [true]);
    assert!(h.members[first].active.is_empty());
    let messages = h.take(second);
    assert_eq!(values(&messages), (5..100).map(|i| format!("my-message-{i}")).collect::<Vec<_>>());
    for message in &messages {
        h.ack(second, &message.id);
    }
    assert!(h.take(second).is_empty());
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);

    assert_eq!(h.unsubscribe(first), Err(UnsubscribeError::Closed));
    assert_eq!(h.unsubscribe(second), Ok(()));
    assert_eq!((&h.members[second].unsubscribed[..], h.members[second].closed), (&[Ok(())][..], true));
    assert_eq!(messages_of_a_new_subscription(&mut h), 200);
}

/// How many messages a consumer of [`SUB`] gets once the subscription is gone: it starts from the topic's first one.
fn messages_of_a_new_subscription(h: &mut ConsumerHarness) -> usize {
    let consumer = h.join(TOPIC, 0, options("new", SubType::Exclusive));
    h.take(consumer).len()
}

/// `BrokerClientIntegrationTest.testSharedConsumerUnsubscribe`: the broker refuses an unsubscribe while the subscription
/// has another consumer, which changes nothing, and takes it once the other is closed.
#[test]
fn only_the_last_consumer_of_a_subscription_can_unsubscribe() {
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, options("c1", SubType::Shared));
    let c2 = h.join(TOPIC, 0, options("c2", SubType::Shared));
    h.unsubscribe(0).unwrap();
    let [Err(RegisterError::Server { error, .. })] = h.members[0].unsubscribed[..] else {
        panic!("a refusal: {:?}", h.members[0].unsubscribed)
    };
    assert_eq!((error, h.members[0].closed), (ServerError::MetadataError, false));
    h.close(c2);
    publish(&mut h.world, 0, None, None, "a");
    let messages = h.take(0);
    assert_eq!(values(&messages), ["a"]);
    h.ack(0, &messages[0].id);
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
    h.unsubscribe(0).unwrap();
    assert_eq!((h.members[0].unsubscribed.last(), h.members[0].closed), (Some(&Ok(())), true));
    assert_eq!(messages_of_a_new_subscription(&mut h), 1);
}

/// The broker's pick, as 4.0.14's and 5.0.1's `AbstractDispatcherSingleActiveConsumer` makes it on a partition: of
/// the consumers at the highest priority level, the lowest number, sorted by name, the one at the partition's index
/// modulo their count. A consumer that joins without changing the active one hears it isn't active before its
/// subscribe completes, Go's `TestGrabConn_BrokerFrameDuringSubscribe`; one that changes it, every consumer hears.
/// The active consumer acknowledges cumulatively.
#[test]
fn the_active_consumer_of_a_partition_goes_by_priority_then_name() {
    let mut world = World::default();
    world.create_legacy_topic(TOPIC, 3);
    let partition = format!("{TOPIC}-partition-1");
    let failover =
        |name: &str, priority| ConsumerOptions { priority_level: Some(priority), ..options(name, SubType::Failover) };
    // Alone, d is active; b, of a higher level, takes over; a and c, of b's level, leave b at index 1 % 3 of a, b, c.
    let mut h = ConsumerHarness::new(world, &partition, 1, failover("d", 1));
    let b = h.join(&partition, 1, failover("b", 0));
    let a = h.join(&partition, 1, failover("a", 0));
    let c = h.join(&partition, 1, failover("c", 0));
    let heard = |h: &ConsumerHarness| h.members.iter().map(|m| m.active.clone()).collect::<Vec<_>>();
    assert_eq!(heard(&h), [vec![true, false], vec![true], vec![false], vec![false]]);
    assert!(h.members.iter().all(|m| m.subscribed == Some(Ok(()))));
    // Index 1 % 2 of a and c, once b goes.
    h.close(b);
    assert_eq!(heard(&h), [vec![true, false, false], vec![true], vec![false, false], vec![false, true]]);
    for i in 0..3 {
        h.world.publish_raw(TOPIC, 1, MessageMetadata { sequence_id: i, ..Default::default() }, Bytes::new());
    }
    assert!(h.take(a).is_empty());
    let messages = h.take(c);
    assert_eq!(messages.len(), 3);
    h.ack_cumulative(c, &messages[2].id);
    assert_eq!(h.world.backlog(TOPIC, 1, SUB), 0);
}

/// On a topic that isn't a partition, the broker places each consumer at 100 points of a hash ring and picks by the
/// topic name's hash: the pick goes by the consumers' names, not by the order they came in. Which one the ring picks
/// is the broker's `makeHashRing` and `peekConsumerIndexFromHashRing` at 4.0.14 and 5.0.1; step 3 part 4a checks it
/// against real brokers.
#[test]
fn the_active_consumer_of_a_topic_goes_by_names_not_by_arrival() {
    let active = |names: &[&str]| {
        let mut h = ConsumerHarness::new(world(), TOPIC, 0, options(names[0], SubType::Failover));
        for name in &names[1..] {
            h.join(TOPIC, 0, options(name, SubType::Failover));
        }
        let active: Vec<&str> =
            (0..names.len()).filter(|&at| h.members[at].active.last() == Some(&true)).map(|at| names[at]).collect();
        assert_eq!(active.len(), 1, "{names:?}");
        active[0].to_string()
    };
    let picked = active(&["x", "y", "z"]);
    assert_eq!(active(&["z", "x", "y"]), picked);
    assert_eq!(active(&["y", "z", "x"]), picked);
}

/// `PersistentTopicE2ETest.testSubscriptionTypeTransitions`: a consumer of another type is refused while the
/// subscription has consumers, and taken once they are gone.
#[test]
fn a_subscription_changes_type_only_once_its_consumers_are_gone() {
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, options("c1", SubType::Exclusive));
    for sub_type in [SubType::Shared, SubType::Failover] {
        let at = h.join(TOPIC, 0, options("other", sub_type));
        assert_eq!(refused(&h, at), Some(ServerError::ConsumerBusy));
    }
    h.close(0);
    let shared = h.join(TOPIC, 0, options("c2", SubType::Shared));
    assert_eq!(h.members[shared].subscribed, Some(Ok(())));
    let exclusive = h.join(TOPIC, 0, options("other", SubType::Exclusive));
    assert_eq!(refused(&h, exclusive), Some(ServerError::ConsumerBusy));
    h.close(shared);
    let failover = h.join(TOPIC, 0, options("c3", SubType::Failover));
    assert_eq!(h.members[failover].subscribed, Some(Ok(())));
    h.close(failover);
    let exclusive = h.join(TOPIC, 0, options("c1", SubType::Exclusive));
    assert_eq!(h.members[exclusive].subscribed, Some(Ok(())));
}

/// The broker's hash of a sticky key on a sticky subscription, which Java's tests ask the broker's selector for.
fn sticky_hash(key: &str) -> u32 {
    ((murmur3_32(key.as_bytes()) & 0x7fff_ffff) % 0x1_0000).max(1)
}

/// What the Java tests' three sticky consumers take: `[0, 20000]`, `[20001, 40000]` and `[40001, 65535]`.
fn three_sticky_consumers() -> ConsumerHarness {
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, key_shared("c1", &[(0, 20000)]));
    h.join(TOPIC, 0, key_shared("c2", &[(20001, 40000)]));
    h.join(TOPIC, 0, key_shared("c3", &[(40001, 65535)]));
    h
}

fn three_auto_split_consumers() -> ConsumerHarness {
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, key_shared("c1", &[]));
    h.join(TOPIC, 0, key_shared("c2", &[]));
    h.join(TOPIC, 0, key_shared("c3", &[]));
    h
}

/// How many of `keys` each of [`three_sticky_consumers`] takes.
fn expected_by_range<'a>(keys: impl IntoIterator<Item = &'a str>) -> [usize; 3] {
    let mut expected = [0; 3];
    for key in keys {
        match sticky_hash(key) {
            0..=20000 => expected[0] += 1,
            20001..=40000 => expected[1] += 1,
            _ => expected[2] += 1,
        }
    }
    expected
}

/// A message's key, as Java's tests take it: its ordering key, else its key.
fn key_of(message: &ReceivedMessage) -> Option<Vec<u8>> {
    message.ordering_key.clone().or(message.key.clone().map(String::into_bytes))
}

/// Java's `receiveAndCheckDistribution`: every message comes, each key to a single consumer, and each consumer gets
/// within 40% of an even share.
fn receive_and_check_distribution(h: &mut ConsumerHarness, total: usize) {
    let mut consumer_of: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    let mut counts = Vec::new();
    for member in 0..h.members.len() {
        let messages = h.take(member);
        for message in &messages {
            h.ack(member, &message.id);
            if let Some(key) = key_of(message) {
                assert_eq!(*consumer_of.entry(key).or_insert(member), member, "a key went to two consumers");
            }
        }
        counts.push(messages.len());
    }
    assert_eq!(counts.iter().sum::<usize>(), total);
    let share = total as f64 / counts.len() as f64;
    assert!(counts.iter().all(|&count| (count as f64 - share).abs() <= share * 0.4), "{counts:?}");
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
}

/// Java's `receiveAndCheck`: each consumer gets the messages expected and no more, each key's in order, and no key goes
/// to two. The half it leaves unacknowledged comes again past the ack timeout, in order too, and nothing does once it
/// acknowledged that half.
fn receive_and_check(h: &mut ConsumerHarness, expected: [usize; 3]) {
    let in_order = |messages: &[ReceivedMessage]| {
        let mut last: BTreeMap<Option<Vec<u8>>, u32> = BTreeMap::new();
        for message in messages {
            let value = std::str::from_utf8(&message.payload).unwrap().parse().unwrap();
            if let Some(before) = last.insert(key_of(message), value) {
                assert!(value > before, "out of order: {value} after {before}");
            }
        }
        last.into_keys().flatten()
    };
    let mut keys = BTreeSet::new();
    for (member, count) in expected.into_iter().enumerate() {
        let messages = h.take(member);
        assert_eq!(messages.len(), count, "consumer {member}");
        for message in messages.iter().step_by(2) {
            h.ack(member, &message.id);
        }
        for key in in_order(&messages) {
            assert!(keys.insert(key), "a key went to two consumers");
        }
    }
    h.advance(Duration::from_millis(3100));
    for (member, count) in expected.into_iter().enumerate() {
        let again = h.take(member);
        assert_eq!(again.len(), count / 2, "consumer {member}");
        in_order(&again).for_each(drop);
        for message in &again {
            h.ack(member, &message.id);
        }
    }
    h.advance(Duration::from_millis(3100));
    assert!((0..3).all(|member| h.take(member).is_empty()));
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
}

/// `KeySharedSubscriptionTest.testSendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`.
#[test]
fn auto_split_spreads_the_keys_each_to_one_consumer() {
    let mut h = three_auto_split_consumers();
    for i in 0..1000 {
        publish(&mut h.world, i, Some(&(i * 7919 % 300).to_string()), None, &i.to_string());
    }
    receive_and_check_distribution(&mut h, 1000);
}

/// `KeySharedSubscriptionTest.testSendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector`.
#[test]
fn sticky_ranges_take_the_keys_whose_hash_they_hold() {
    let mut h = three_sticky_consumers();
    let keys: Vec<String> = (0..10).map(|key| key.to_string()).collect();
    for round in 0..10 {
        for (k, key) in (0..).zip(&keys) {
            publish(&mut h.world, round * 10 + k, Some(key), None, &round.to_string());
        }
    }
    let expected = expected_by_range(keys.iter().map(String::as_str)).map(|keys| keys * 10);
    receive_and_check(&mut h, expected);
}

/// `KeySharedSubscriptionTest.testNoKeySendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`: a message
/// without a key goes by `producerName-sequenceId`.
#[test]
fn auto_split_spreads_messages_without_a_key() {
    let mut h = three_auto_split_consumers();
    for i in 0..300 {
        publish(&mut h.world, i, None, None, &i.to_string());
    }
    receive_and_check_distribution(&mut h, 300);
}

/// `KeySharedSubscriptionTest.testNoKeySendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector`.
#[test]
fn sticky_ranges_take_messages_without_a_key_by_producer_and_sequence() {
    let mut h = three_sticky_consumers();
    for i in 0..100 {
        publish(&mut h.world, i, None, None, &i.to_string());
    }
    let fallbacks: Vec<String> = (0..100).map(|i| format!("producer-{i}")).collect();
    receive_and_check(&mut h, expected_by_range(fallbacks.iter().map(String::as_str)));
}

/// `KeySharedSubscriptionTest.testOrderingKeyWithHashRangeAutoSplitStickyKeyConsumerSelector`: the ordering key
/// goes before the key.
#[test]
fn auto_split_goes_by_the_ordering_key() {
    let mut h = three_auto_split_consumers();
    for i in 0..1000 {
        publish(&mut h.world, i, Some("any key"), Some(&(i * 7919 % 300).to_string()), &i.to_string());
    }
    receive_and_check_distribution(&mut h, 1000);
}

/// `KeySharedSubscriptionTest.testOrderingKeyWithHashRangeExclusiveStickyKeyConsumerSelector`.
#[test]
fn sticky_ranges_go_by_the_ordering_key() {
    let mut h = three_sticky_consumers();
    let keys: Vec<String> = (0..10).map(|key| key.to_string()).collect();
    for round in 0..10 {
        for (k, key) in (0..).zip(&keys) {
            publish(&mut h.world, round * 10 + k, Some("any key"), Some(key), &round.to_string());
        }
    }
    let expected = expected_by_range(keys.iter().map(String::as_str)).map(|keys| keys * 10);
    receive_and_check(&mut h, expected);
}

/// `ReaderTest.testKeyHashRangeReader`: a reader with key ranges, on its Exclusive subscription, gets the messages
/// whose key's hash is in them, and none of the others, which cost it no permit: here with a queue of one message, and
/// again once its topic is unloaded. On a non-persistent topic, it gets them all.
#[test]
fn a_reader_gets_the_messages_of_its_key_ranges() {
    const NON_PERSISTENT: &str = "non-persistent://public/default/clicks";
    let keys: Vec<String> = (0..10).map(|i| i.to_string()).collect();
    let of = |range: RangeInclusive<u32>| {
        let of = |key: &&String| range.contains(&sticky_hash(key));
        keys.iter().filter(of).cloned().collect::<Vec<_>>()
    };
    let reader = |name: &str, ranges: &[(u16, u16)]| ConsumerOptions {
        subscription: name.into(),
        sub_type: SubType::Exclusive,
        reader_start: Some(ReaderStart::Message(EntryId::EARLIEST)),
        receiver_queue_size: 1,
        ack_timeout: Duration::ZERO,
        ..key_shared(name, ranges)
    };
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, reader("low", &[(0, 32768)]));
    h.join(TOPIC, 0, reader("high", &[(32769, 50000), (50001, 65535)]));
    let expected = [of(0..=32768), of(32769..=65535)];
    assert!(expected.iter().all(|keys| !keys.is_empty()), "{expected:?}");
    for unloaded in [false, true] {
        if unloaded {
            h.world.unload(TOPIC, 0);
            h.pump();
            h.advance(Duration::from_millis(200));
        }
        for key in &keys {
            publish(&mut h.world, 0, Some(key), None, key);
        }
        for (reader, expected) in expected.iter().enumerate() {
            for key in expected {
                assert_eq!(h.take_values(reader), [key.as_str()]);
            }
            assert!(h.take(reader).is_empty());
        }
    }

    let mut world = World::default();
    world.create_legacy_topic(NON_PERSISTENT, 0);
    let mut h = ConsumerHarness::new(world, NON_PERSISTENT, 0, reader("low", &[(0, 32768)]));
    for key in &keys {
        let metadata = MessageMetadata { partition_key: Some(key.clone()), ..Default::default() };
        h.world.publish_raw(NON_PERSISTENT, 0, metadata, key.clone().into());
        assert_eq!(h.take_values(0), [key.as_str()]);
    }
}

/// `KeySharedSubscriptionTest.testHashRangeConflict`: a sticky consumer's ranges may not overlap another's.
#[test]
fn sticky_ranges_may_not_overlap_another_consumers() {
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, key_shared("c1", &[(0, 99), (400, 65535)]));
    let c2 = h.join(TOPIC, 0, key_shared("c2", &[(100, 399)]));
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 2);
    let join = |h: &mut ConsumerHarness, name, range: (u16, u16)| {
        let at = h.join(TOPIC, 0, key_shared(name, &[range]));
        (at, refused(h, at))
    };
    for range in [(0, 65535), (1, 1)] {
        assert_eq!(join(&mut h, "c", range).1, Some(ServerError::ConsumerAssignError));
    }
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 2);
    h.close(0);
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 1);
    for range in [(0, 65535), (50, 100), (399, 500)] {
        assert_eq!(join(&mut h, "c", range).1, Some(ServerError::ConsumerAssignError));
    }
    let (c3, refusal) = join(&mut h, "c3", (400, 600));
    assert_eq!(refusal, None);
    let (c4, refusal) = join(&mut h, "c4", (50, 99));
    assert_eq!(refusal, None);
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 3);
    for member in [c2, c3, c4] {
        h.close(member);
    }
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 0);
}

/// `KeySharedSubscriptionTest.testSelectorChangedAfterAllConsumerDisconnected`: the subscription takes the mode of
/// the consumer that comes once the others are gone. Java's test asks the dispatcher which mode it has; here, a
/// consumer of the other mode is refused.
#[test]
fn a_subscription_takes_another_key_shared_mode_once_its_consumers_are_gone() {
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, key_shared("first-consumer", &[]));
    let sticky = h.join(TOPIC, 0, key_shared("sticky", &[(0, 65535)]));
    assert_eq!(refused(&h, sticky), Some(ServerError::ConsumerBusy));
    h.close(0);
    let second = h.join(TOPIC, 0, key_shared("second-consumer", &[(0, 65535)]));
    assert_eq!(h.members[second].subscribed, Some(Ok(())));
    let auto_split = h.join(TOPIC, 0, key_shared("auto-split", &[]));
    assert_eq!(refused(&h, auto_split), Some(ServerError::ConsumerBusy));
}

/// `KeySharedSubscriptionTest.testAllowOutOfOrderDeliveryChangedAfterAllConsumerDisconnected`: likewise for whether
/// out-of-order delivery is allowed.
#[test]
fn a_subscription_takes_another_out_of_order_setting_once_its_consumers_are_gone() {
    let out_of_order = |name| ConsumerOptions { allow_out_of_order_delivery: true, ..key_shared(name, &[]) };
    let mut h = ConsumerHarness::new(world(), TOPIC, 0, out_of_order("c1"));
    publish(&mut h.world, 0, None, None, "message");
    assert_eq!(h.take_values(0), ["message"]);
    h.close(0);
    let c2 = h.join(TOPIC, 0, key_shared("c2", &[]));
    publish(&mut h.world, 1, None, None, "message");
    // The first message, which c1 didn't acknowledge, and the second.
    assert_eq!(h.take_values(c2), ["message", "message"]);
    let c3 = h.join(TOPIC, 0, out_of_order("c3"));
    assert_eq!(refused(&h, c3), Some(ServerError::ConsumerBusy));
}
