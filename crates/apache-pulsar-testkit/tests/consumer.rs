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

//! A segment consumer against the simulated cluster: what it receives, acknowledges and gets again, across
//! reconnects, unloads, failures and the end of a segment.

use std::time::Duration;

use apache_pulsar_protocol::consumer::{ConsumerOptions, KeyShared};
use apache_pulsar_protocol::entry::ReceivedMessage;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::proto::{
    CompressionType, EncryptionKeys, IntRange, MessageMetadata, ServerError, SingleMessageMetadata,
};
use apache_pulsar_testkit::consumer::ConsumerHarness;
use apache_pulsar_testkit::producer::{Harness, options as producer_options};
use apache_pulsar_testkit::scalable::World;
use buffa::Message;
use bytes::{BufMut, Bytes, BytesMut};

const TOPIC: &str = "topic://acme/orders/events";
/// The world's name for the one segment of [`TOPIC`].
const SEGMENT: &str = "segment://acme/orders/events/0000-ffff-0";
const SUB: &str = "workers";

fn world() -> World {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    world
}

fn options() -> ConsumerOptions {
    ConsumerOptions {
        subscription: SUB.into(),
        initial_position: InitialPosition::Earliest,
        negative_ack_delay: Duration::from_secs(1),
        operation_timeout: Duration::from_secs(1),
        ..Default::default()
    }
}

/// Stores a one-message entry, as any producer would.
fn publish(world: &mut World, value: &str) {
    let metadata = MessageMetadata { producer_name: "other".into(), publish_time: 1, ..Default::default() };
    world.publish_raw(TOPIC, 0, metadata, Bytes::copy_from_slice(value.as_bytes()));
}

/// A batch's payload: each message's metadata, length-prefixed, then its value.
fn batch(values: &[&str]) -> Bytes {
    let mut out = BytesMut::new();
    for value in values {
        let single = SingleMessageMetadata { payload_size: value.len() as i32, ..Default::default() };
        out.put_u32(single.encoded_len());
        out.put_slice(&single.encode_to_vec());
        out.put_slice(value.as_bytes());
    }
    out.freeze()
}

/// Stores a batch, as any producer would.
fn publish_batch(world: &mut World, values: &[&str]) {
    let metadata = MessageMetadata {
        producer_name: "other".into(),
        num_messages_in_batch: Some(values.len() as i32),
        ..Default::default()
    };
    world.publish_raw(TOPIC, 0, metadata, batch(values));
}

fn values(messages: &[ReceivedMessage]) -> Vec<String> {
    messages.iter().map(|m| String::from_utf8(m.payload.to_vec()).unwrap()).collect()
}

/// Drops the consumer's connection, and has it subscribe again.
fn reconnect(h: &mut ConsumerHarness) {
    h.drop_connection(0);
    h.advance(Duration::from_millis(200));
}

#[test]
fn receives_acknowledges_and_resumes_after_what_it_acked() {
    let mut world = world();
    for value in ["a", "b", "c"] {
        publish(&mut world, value);
    }
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
    assert_eq!(h.members[0].subscribed, Some(Ok(())));
    let messages = h.take(0);
    let values: Vec<&[u8]> = messages.iter().map(|m| &m.payload[..]).collect();
    assert_eq!(values, [b"a", b"b", b"c"]);
    assert_eq!((messages[0].id.segment_id, messages[0].entry.metadata.producer_name.as_str()), (0, "other"));
    for message in &messages[..2] {
        h.ack(0, &message.id);
    }
    h.advance(Duration::from_millis(100));
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 1);
    h.close(0);
    assert!(h.members[0].closed);
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 0);
    // A consumer of the subscription gets what wasn't acknowledged, then what comes next.
    let mut h = ConsumerHarness::new(std::mem::take(&mut h.world), SEGMENT, 0, options());
    publish(&mut h.world, "d");
    assert_eq!(h.take_values(0), ["c", "d"]);
}

#[test]
fn a_new_subscription_at_the_latest_skips_what_came_before() {
    let mut world = world();
    publish(&mut world, "before");
    let mut h = ConsumerHarness::new(
        world,
        SEGMENT,
        0,
        ConsumerOptions { initial_position: InitialPosition::Latest, ..options() },
    );
    assert!(h.take(0).is_empty());
    publish(&mut h.world, "after");
    assert_eq!(h.take_values(0), ["after"]);
}

/// The broker pushes no more than the permits granted: the receiver queue first, then half of it at a time as
/// messages are taken.
#[test]
fn permits_bound_what_the_broker_pushes() {
    let mut world = world();
    for i in 0..10 {
        publish(&mut world, &format!("m{i}"));
    }
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, ConsumerOptions { receiver_queue_size: 4, ..options() });
    assert_eq!(h.members[0].consumer.available(), 4);
    let taken: Vec<usize> = (0..4).map(|_| h.take(0).len()).collect();
    assert_eq!(taken, [4, 4, 2, 0]);
}

/// The broker leaves the messages acknowledged already out of a batch it delivers again, and doesn't count them against
/// the permits. So the consumer returns no permit for them, and the broker still pushes no more than the receiver queue
/// holds.
#[test]
fn a_batch_acknowledged_in_part_takes_permits_for_what_is_left_of_it() {
    let mut world = world();
    publish_batch(&mut world, &["a", "b", "c", "d"]);
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, ConsumerOptions { receiver_queue_size: 4, ..options() });
    for message in &h.take(0)[..3] {
        h.ack(0, &message.id);
    }
    reconnect(&mut h);
    assert_eq!(h.members[0].consumer.available(), 1);
    for i in 0..10 {
        publish(&mut h.world, &format!("m{i}"));
    }
    h.pump();
    assert_eq!(h.members[0].consumer.available(), 4);
    assert_eq!(h.take_values(0), ["d", "m0", "m1", "m2"]);
}

/// Another client's entries: a compressed batch, acknowledged index by index across a reconnect.
#[test]
fn a_compressed_batch_from_another_client() {
    let mut world = world();
    let raw = batch(&["x", "y", "z"]);
    let metadata = MessageMetadata {
        producer_name: "java".into(),
        num_messages_in_batch: Some(3),
        compression: Some(CompressionType::ZSTD),
        uncompressed_size: Some(raw.len() as u32),
        ..Default::default()
    };
    world.publish_raw(TOPIC, 0, metadata, zstd::bulk::compress(&raw, 3).unwrap().into());
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
    let messages = h.take(0);
    let ids: Vec<(i32, i32)> = messages.iter().map(|m| (m.id.entry.batch_index, m.id.entry.batch_size)).collect();
    assert_eq!(ids, [(0, 3), (1, 3), (2, 3)]);
    h.ack(0, &messages[1].id);
    h.advance(Duration::from_millis(100));
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 2);
    // The batch comes back without what was acknowledged.
    h.drop_connection(0);
    h.advance(Duration::from_millis(200));
    let again = h.take(0);
    assert_eq!(again.iter().map(|m| &m.payload[..]).collect::<Vec<_>>(), [b"x", b"z"]);
    for message in &again {
        h.ack(0, &message.id);
    }
    h.advance(Duration::from_millis(100));
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
}

#[test]
fn a_negative_ack_brings_the_message_back_later() {
    let mut world = world();
    publish(&mut world, "a");
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
    let first = h.take(0);
    assert_eq!(first[0].redelivery_count, 0);
    h.nack(0, &first[0].id);
    h.advance(Duration::from_millis(999));
    assert!(h.take(0).is_empty());
    h.advance(Duration::from_millis(1));
    let again = h.take(0);
    assert_eq!((&again[0].payload[..], again[0].redelivery_count), (&b"a"[..], 1));
}

/// A broker that keeps no track of the messages acknowledged in a batch, as 4.0's by default, has the batch
/// acknowledged once every message of it is, whatever ack groups they went in. Until then it delivers the batch whole
/// again.
#[test]
fn a_batch_is_acknowledged_whole_on_a_broker_without_batch_index_acks() {
    for batch_index_acks in [true, false] {
        let mut world = world();
        world.batch_index_acks = false;
        publish_batch(&mut world, &["a", "b", "c"]);
        let mut h = ConsumerHarness::new(world, SEGMENT, 0, ConsumerOptions { batch_index_acks, ..options() });
        let messages = h.take(0);
        h.ack(0, &messages[0].id);
        h.advance(Duration::from_millis(100));
        reconnect(&mut h);
        let messages = h.take(0);
        assert_eq!(values(&messages), ["a", "b", "c"]);
        for message in &messages {
            assert_eq!(h.world.backlog(TOPIC, 0, SUB), 3);
            h.ack(0, &message.id);
            h.advance(Duration::from_millis(100));
        }
        assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
        reconnect(&mut h);
        assert!(h.take(0).is_empty());
    }
}

/// A cumulative ack inside a batch leaves the messages after it, if both the broker and the consumer do batch-index
/// acks, and otherwise the whole batch. At the last message of the batch, it leaves nothing.
#[test]
fn a_cumulative_ack_inside_a_batch() {
    for (broker, consumer) in [(true, true), (false, true), (true, false)] {
        let mut world = world();
        world.batch_index_acks = broker;
        publish_batch(&mut world, &["a", "b"]);
        publish_batch(&mut world, &["c", "d"]);
        let options = ConsumerOptions {
            sub_type: SubType::Exclusive,
            batch_index_acks: consumer,
            ack_group_time: Duration::ZERO,
            ..options()
        };
        let mut h = ConsumerHarness::new(world, SEGMENT, 0, options);
        let messages = h.take(0);
        let by_index = broker && consumer;
        h.ack_cumulative(0, &messages[0].id);
        assert_eq!(h.world.backlog(TOPIC, 0, SUB), if by_index { 3 } else { 4 });
        h.ack_cumulative(0, &messages[2].id);
        assert_eq!(h.world.backlog(TOPIC, 0, SUB), if by_index { 1 } else { 2 });
        reconnect(&mut h);
        let again = h.take(0);
        assert_eq!(values(&again), if by_index { &["d"][..] } else { &["c", "d"] });
        h.ack_cumulative(0, &again.last().unwrap().id);
        assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
    }
}

/// The ack of a message leaves the negative ack of another one in its batch: that one comes again, with the rest of the
/// batch if the broker keeps no track of the messages acknowledged in it.
#[test]
fn a_message_negatively_acknowledged_in_a_batch_comes_back() {
    for (batch_index_acks, back) in [(true, &["a"][..]), (false, &["a", "b"])] {
        let mut world = world();
        world.batch_index_acks = batch_index_acks;
        publish_batch(&mut world, &["a", "b"]);
        let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
        let messages = h.take(0);
        h.nack(0, &messages[0].id);
        h.ack(0, &messages[1].id);
        h.advance(Duration::from_secs(1));
        let again = h.take(0);
        assert_eq!(values(&again), back);
        for message in &again {
            h.ack(0, &message.id);
        }
        h.advance(Duration::from_secs(10));
        assert!(h.take(0).is_empty());
        assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
    }
}

/// Asking for a message of a batch again brings the whole batch back, once: the messages of it still in don't come
/// twice.
#[test]
fn a_batch_asked_for_again_while_it_is_in_comes_once() {
    let mut world = world();
    publish_batch(&mut world, &["a", "b", "c"]);
    publish(&mut world, "d");
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
    let first = h.members[0].consumer.next_message().unwrap();
    h.nack(0, &first.id);
    h.advance(Duration::from_secs(1));
    assert_eq!(h.take_values(0), ["d", "a", "b", "c"]);
}

/// Java's `UnAcknowledgedMessagesTimeoutTest.testCheckUnAcknowledgedMessageTimer`: of three messages, the one not
/// acknowledged within the ack timeout comes again. Nothing does once it is acknowledged too.
#[test]
fn a_message_past_the_ack_timeout_comes_again() {
    let (ack_timeout, ack_timeout_tick) = (Duration::from_secs(1), Duration::from_millis(100));
    let mut world = world();
    for i in 0..3 {
        publish(&mut world, &format!("my-message-{i}"));
    }
    let options = ConsumerOptions { receiver_queue_size: 7, ack_timeout, ack_timeout_tick, ..options() };
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options);
    let messages = h.take(0);
    for message in &messages[..2] {
        h.ack(0, &message.id);
    }
    h.advance(ack_timeout - Duration::from_millis(1));
    assert!(h.take(0).is_empty());
    h.advance(ack_timeout_tick);
    let again = h.take(0);
    assert_eq!((values(&again), again[0].redelivery_count), (vec!["my-message-2".into()], 1));
    h.ack(0, &again[0].id);
    h.advance(ack_timeout * 3);
    assert!(h.take(0).is_empty());
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
}

/// On a subscription delivered in order, a message negatively acknowledged or past the ack timeout brings back
/// everything from the first message not acknowledged, in order: the messages still in too, once each.
#[test]
fn a_message_asked_for_again_brings_everything_back_in_order() {
    for sub_type in [SubType::Exclusive, SubType::Failover] {
        for nack in [true, false] {
            let mut world = world();
            for i in 0..5 {
                publish(&mut world, &format!("m{i}"));
            }
            let options = ConsumerOptions { sub_type, ack_timeout: Duration::from_secs(1), ..options() };
            let mut h = ConsumerHarness::new(world, SEGMENT, 0, options);
            let first = h.members[0].consumer.next_message().unwrap();
            let second = h.members[0].consumer.next_message().unwrap();
            h.ack(0, &first.id);
            if nack {
                h.nack(0, &second.id);
            }
            h.advance(Duration::from_secs(1));
            assert_eq!(h.members[0].consumer.available(), 4);
            assert_eq!(h.take_values(0), ["m1", "m2", "m3", "m4"]);
        }
    }
}

/// Java's `MessageRedeliveryTest.testRedeliveryAddEpoch`: what carries an epoch older than the consumer's is dropped,
/// and comes with the next redelivery, or on the next subscription. Java's test raises the consumer's epoch by hand;
/// here the messages are on their way as everything is asked for again.
#[test]
fn what_is_on_its_way_as_everything_is_asked_for_again_comes_once() {
    for publish in [publish, |world: &mut World, value: &str| publish_batch(world, &[value])] {
        let mut h =
            ConsumerHarness::new(world(), SEGMENT, 0, ConsumerOptions { sub_type: SubType::Failover, ..options() });
        for value in ["Pulsar1", "Pulsar2"] {
            publish(&mut h.world, value);
            h.redeliver_unacknowledged(0);
            let messages = h.take(0);
            assert_eq!(values(&messages), [value]);
            h.ack_cumulative(0, &messages[0].id);
        }
        // The ack still waiting goes first.
        h.redeliver_unacknowledged(0);
        assert!(h.take(0).is_empty());
        // The connection is lost before the broker has the request: the subscribe brings it the epoch.
        publish(&mut h.world, "Pulsar3");
        h.members[0].consumer.redeliver_unacknowledged();
        reconnect(&mut h);
        assert_eq!(h.take_values(0), ["Pulsar3"]);
    }
}

/// Java's `MessageRedeliveryTest.testRedeliveryAddEpochAndPermits`: what is dropped as everything is asked for again
/// returns its permits, whether on its way or in the queue, so all of it comes again, in order, and the broker still
/// pushes no more than the receiver queue holds.
#[test]
fn everything_comes_again_within_the_permits() {
    // A Shared subscription's messages carry no epoch: those on their way would come, and come again.
    for (sub_type, in_the_queue) in [
        (SubType::Exclusive, true),
        (SubType::Exclusive, false),
        (SubType::Failover, true),
        (SubType::Failover, false),
        (SubType::Shared, true),
    ] {
        let options = ConsumerOptions { sub_type, receiver_queue_size: 4, ..options() };
        let mut h = ConsumerHarness::new(world(), SEGMENT, 0, options);
        for i in 0..4 {
            publish(&mut h.world, &format!("pulsar{i}"));
        }
        if in_the_queue {
            h.pump();
        }
        assert_eq!(h.members[0].consumer.available(), if in_the_queue { 4 } else { 0 });
        h.redeliver_unacknowledged(0);
        for i in 4..10 {
            publish(&mut h.world, &format!("pulsar{i}"));
        }
        h.pump();
        assert_eq!(h.members[0].consumer.available(), 4);
        let taken: Vec<String> = (0..3).flat_map(|_| h.take_values(0)).collect();
        assert_eq!(taken, (0..10).map(|i| format!("pulsar{i}")).collect::<Vec<_>>());
    }
}

/// A corrupt entry is dropped, with the reason; an encrypted one is left for a consumer that can read it.
#[test]
fn a_corrupt_entry_is_dropped_and_an_unreadable_one_left() {
    let mut world = world();
    let corrupt =
        MessageMetadata { compression: Some(CompressionType::LZ4), uncompressed_size: Some(10), ..Default::default() };
    world.publish_raw(TOPIC, 0, corrupt, Bytes::from_static(b"not lz4"));
    let encrypted = MessageMetadata { encryption_keys: vec![EncryptionKeys::default()], ..Default::default() };
    world.publish_raw(TOPIC, 0, encrypted, Bytes::from_static(b"secret"));
    publish(&mut world, "plain");
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
    assert_eq!(h.take_values(0), ["plain"]);
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 2);
}

/// Once the subscription acknowledged everything of a terminated segment, the broker says so, and the consumer is
/// drained.
#[test]
fn a_terminated_segment_drains() {
    let mut world = world();
    publish(&mut world, "a");
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
    let message = h.take(0).remove(0);
    h.world.terminate(TOPIC, 0);
    h.pump();
    assert!(!h.members[0].consumer.is_drained());
    h.ack(0, &message.id);
    assert!(!h.members[0].consumer.is_drained());
    h.advance(Duration::from_millis(100));
    assert!(h.members[0].consumer.is_drained());
}

/// After a connection loss, what wasn't acknowledged comes back, and the acks made meanwhile go out first.
#[test]
fn a_reconnect_brings_back_what_was_not_acknowledged() {
    let mut world = world();
    for value in ["a", "b", "c"] {
        publish(&mut world, value);
    }
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
    let messages = h.take(0);
    h.drop_connection(0);
    h.ack(0, &messages[0].id);
    h.advance(Duration::from_millis(200));
    // Not a redelivery that counts, as for the broker.
    let again = h.take(0);
    assert_eq!(
        again.iter().map(|m| (&m.payload[..], m.redelivery_count)).collect::<Vec<_>>(),
        [(&b"b"[..], 0), (&b"c"[..], 0)]
    );
}

#[test]
fn subscribe_failures_and_waits() {
    // Worth retrying.
    let mut w = world();
    w.fail_subscribes.push_back(ServerError::ServiceNotReady);
    let mut h = ConsumerHarness::new(w, SEGMENT, 0, options());
    assert_eq!(h.members[0].subscribed, None);
    h.advance(Duration::from_millis(200));
    assert_eq!(h.members[0].subscribed, Some(Ok(())));

    // Not worth retrying.
    let mut w = world();
    w.fail_subscribes.push_back(ServerError::AuthorizationError);
    let h = ConsumerHarness::new(w, SEGMENT, 0, options());
    assert!(matches!(
        h.members[0].subscribed,
        Some(Err(RegisterError::Server { error: ServerError::AuthorizationError, .. }))
    ));
    assert!(h.members[0].closed);

    // A subscribe held while the connection drops is made again.
    let mut w = world();
    w.hold_subscribes = true;
    let mut h = ConsumerHarness::new(w, SEGMENT, 0, options());
    h.world.hold_subscribes = false;
    h.drop_connection(0);
    h.advance(Duration::from_millis(200));
    assert_eq!(h.members[0].subscribed, Some(Ok(())));

    // A consumer closed while its subscribe is held closes the subscription once it completes.
    let mut w = world();
    w.hold_subscribes = true;
    let mut h = ConsumerHarness::new(w, SEGMENT, 0, options());
    h.close(0);
    assert!(h.members[0].closed);
    h.world.release_subscribes();
    h.pump();
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 0);
}

/// An unload closes the producers and consumers of the segment; the consumer subscribes again and gets what it
/// didn't acknowledge.
#[test]
fn an_unload_closes_the_consumer_and_it_comes_back() {
    let mut producer = Harness::new(world(), TOPIC, producer_options());
    producer.send(None, "a");
    let mut h = ConsumerHarness::new(std::mem::take(&mut producer.world), SEGMENT, 0, options());
    assert_eq!(h.take_values(0), ["a"]);
    h.world.unload(TOPIC, 0);
    h.pump();
    assert_eq!(h.world.consumer_count(TOPIC, 0, SUB), 0);
    h.advance(Duration::from_millis(200));
    assert_eq!(h.take_values(0), ["a"]);
}

/// Java's `ProducerConsumerInternalTest.testExclusiveConsumerWillAlwaysRetryEvenIfReceivedConsumerBusyError`: a broker
/// that still has an Exclusive consumer's former connection refuses it as busy. The classic consumer keeps trying, however
/// long the broker takes to let go.
#[test]
fn an_exclusive_consumer_outlasts_its_former_connection() {
    let mut world = world();
    publish(&mut world, "a");
    let options = ConsumerOptions { sub_type: SubType::Exclusive, classic_reconnects: true, ..options() };
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options);
    h.world.fail_subscribes.extend([ServerError::ConsumerBusy; 4]);
    h.drop_connection(0);
    // Past the operation timeout.
    h.advance(Duration::from_millis(1100));
    assert_eq!((h.world.fail_subscribes.is_empty(), h.members[0].closed), (false, false));
    h.advance(Duration::from_secs(5));
    assert_eq!((h.world.fail_subscribes.is_empty(), h.world.consumer_count(TOPIC, 0, SUB)), (true, 1));
    assert_eq!(h.take_values(0), ["a"]);
}

/// A close sends the acks made so far; what wasn't acknowledged stays for the subscription's other consumers.
#[test]
fn a_close_sends_its_acks_first() {
    let mut world = world();
    publish(&mut world, "a");
    publish(&mut world, "b");
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options());
    let messages = h.take(0);
    h.ack(0, &messages[0].id);
    h.close(0);
    assert!(h.members[0].closed);
    assert_eq!((h.world.consumer_count(TOPIC, 0, SUB), h.world.backlog(TOPIC, 0, SUB)), (0, 1));
}

/// On an Exclusive subscription a cumulative ack covers everything before it. After the broker rewinds the
/// subscription, the application's ack of a position it acknowledged before goes out again.
#[test]
fn an_exclusive_consumer_acknowledges_cumulatively() {
    let mut world = world();
    for value in ["a", "b", "c"] {
        publish(&mut world, value);
    }
    let options = ConsumerOptions { sub_type: SubType::Exclusive, ack_group_time: Duration::ZERO, ..options() };
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options);
    let taken = h.take(0);
    h.ack_cumulative(0, &taken[1].id);
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 1);
    h.ack_cumulative(0, &taken[2].id);
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
    // Rewound: the broker closes the consumer, which subscribes again and gets everything again.
    h.world.rewind(TOPIC, 0, SUB);
    h.pump();
    assert_eq!((h.world.backlog(TOPIC, 0, SUB), h.world.consumer_count(TOPIC, 0, SUB)), (3, 0));
    h.advance(Duration::from_millis(200));
    assert_eq!(h.take_values(0), ["a", "b", "c"]);
    h.ack_cumulative(0, &taken[2].id);
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 0);
}

/// On a Key_Shared subscription by entry bucket, a cumulative ack acknowledges one by one what the consumer was given.
#[test]
fn a_key_shared_consumer_acknowledges_what_it_was_given() {
    let mut world = world();
    for value in ["a", "b", "c"] {
        publish(&mut world, value);
    }
    let options = ConsumerOptions {
        sub_type: SubType::Key_Shared,
        key_shared: KeyShared::Buckets(vec![IntRange { start: 0, end: 0xffff, ..Default::default() }]),
        consumer_name: Some("solo".into()),
        ..options()
    };
    let mut h = ConsumerHarness::new(world, SEGMENT, 0, options);
    let taken = h.take(0);
    assert_eq!(taken.len(), 3);
    h.ack_cumulative(0, &taken[1].id);
    h.advance(Duration::from_millis(100));
    assert_eq!(h.world.backlog(TOPIC, 0, SUB), 1);
    h.members[0].consumer.pause();
    assert!(!h.members[0].consumer.is_settled());
    h.ack_cumulative(0, &taken[2].id);
    assert!(h.members[0].consumer.is_settled());
}
