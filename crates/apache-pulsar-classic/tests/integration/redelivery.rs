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

//! Negative acks, the ack timeout and the redeliveries against real brokers: Java's `NegativeAcksTest`,
//! `ExposeMessageRedeliveryCountTest`, `ConsumerRedeliveryTest` and `MessageRedeliveryTest`.

use super::*;
use apache_pulsar_classic::SubscriptionInitialPosition::Earliest;
use apache_pulsar_classic::SubscriptionType::{Failover, KeyShared, Shared};

pub(super) const TESTS: &[Test] = &[
    ("negatively_acknowledged_messages_come_again_once", negatively_acknowledged_messages_come_again_once),
    ("a_batch_comes_again_at_its_first_negative_ack_delay", a_batch_comes_again_at_its_first_negative_ack_delay),
    ("negatively_acknowledged_batches_come_again", negatively_acknowledged_batches_come_again),
    ("the_redelivery_count_grows_with_each_ack_timeout", the_redelivery_count_grows_with_each_ack_timeout),
    (
        "messages_left_by_a_consumer_that_goes_come_again_uncounted",
        messages_left_by_a_consumer_that_goes_come_again_uncounted,
    ),
    (
        "receives_waiting_get_the_messages_and_the_ack_timeout_again",
        receives_waiting_get_the_messages_and_the_ack_timeout_again,
    ),
    (
        "an_unloaded_topic_delivers_what_wasnt_acknowledged_again",
        an_unloaded_topic_delivers_what_wasnt_acknowledged_again,
    ),
    (
        "the_ack_timeout_brings_back_no_message_the_backlog_dropped",
        the_ack_timeout_brings_back_no_message_the_backlog_dropped,
    ),
];

/// How many messages the broker has delivered to [`SUBSCRIPTION`] of `topic`, again or not.
fn delivered(env: &Env, topic: &str) -> Option<u64> {
    env.stats(topic)["subscriptions"][SUBSCRIPTION]["msgOutCounter"].as_u64()
}

/// Java `NegativeAcksTest.testNegativeAcks`: the messages a consumer negatively acknowledges come again once, after the
/// delay, on Shared and on Failover, in batches or not, with an ack timeout or without, which doesn't bring them again
/// too, on a topic partitioned or not. The broker counts the redelivery on Shared, where the consumer asks for each
/// entry; on Failover it asks for everything.
fn negatively_acknowledged_messages_come_again_once(env: &Env) {
    for (partitions, kind) in [(0, Shared), (0, Failover), (2, Shared), (2, Failover)] {
        for batching in [false, true] {
            for ack_timeout in [None, Some(Duration::from_secs(1))] {
                let what =
                    format!("{partitions} partitions, {kind:?}, batching: {batching}, ack timeout: {ack_timeout:?}");
                let topic = topic(env, "nacks", partitions);
                block_on(async {
                    let client = client().await;
                    let consumer = consumer(&client, &topic).subscription_type(kind);
                    let mut consumer = consumer
                        .acknowledgment_group_time(Duration::ZERO)
                        .negative_ack_redelivery_delay(Duration::from_millis(100));
                    if let Some(timeout) = ack_timeout {
                        consumer = consumer.ack_timeout(timeout).ack_timeout_tick_time(Duration::from_secs(1));
                    }
                    let consumer = consumer.subscribe().await.unwrap();
                    let producer = client.new_producer(Schema::string()).topic(&topic).enable_batching(batching);
                    let producer = producer.create().await.unwrap();
                    let sent: Vec<String> = (0..20).map(|i| format!("test-{i}")).collect();
                    for receipt in join_all(sent.iter().map(|value| producer.send(value.clone()))).await {
                        receipt.unwrap();
                    }
                    for message in receive_messages(&consumer, 20).await {
                        consumer.negative_acknowledge(message.id()).unwrap();
                    }
                    if ack_timeout.is_some() {
                        // Past the ack timeout, which would bring the messages again had it kept them.
                        std::thread::sleep(Duration::from_millis(2500));
                    }
                    let again = receive_messages(&consumer, 20).await;
                    for message in &again {
                        consumer.acknowledge(message.id()).await.unwrap();
                    }
                    let received: BTreeSet<String> = values(&again).into_iter().collect();
                    assert_eq!(received, sent.into_iter().collect(), "{what}");
                    let count = if kind == Shared { 1 } else { 0 };
                    let counts: Vec<u32> = again.iter().map(Message::redelivery_count).collect();
                    assert!(counts.iter().all(|&counted| counted == count), "{what}: {counts:?}");
                    assert_quiet(&consumer, Duration::from_millis(100)).await;
                    let partitions = super::partitions(&topic, partitions);
                    let total: Option<u64> = partitions.iter().map(|partition| delivered(env, partition)).sum();
                    assert_eq!(total, Some(40), "{what}");
                    for partition in &partitions {
                        wait_for_backlog(env, partition, 0);
                    }
                    client.close().await.unwrap();
                });
            }
        }
    }
}

/// Java `NegativeAcksTest.testNegativeAcksWithBatch`: a batch comes again at the delay after the first negative ack of
/// one of its messages, which a later negative ack of another doesn't put off.
fn a_batch_comes_again_at_its_first_negative_ack_delay(env: &Env) {
    let topic = topic(env, "nack-batch", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_type(Shared).acknowledgment_group_time(Duration::ZERO);
        let consumer = consumer.negative_ack_redelivery_delay(Duration::from_secs(3)).subscribe().await.unwrap();
        send_batch(&client, &topic, &numbered(0..2)).await;
        consumer.negative_acknowledge(next(&consumer).await.id()).unwrap();
        std::thread::sleep(Duration::from_secs(2));
        consumer.negative_acknowledge(next(&consumer).await.id()).unwrap();
        // The batch comes a second from now; at the delay after the second negative ack, it would come in three.
        let again = consumer.receive_timeout(Duration::from_millis(2500)).await.unwrap();
        assert_eq!(again.map(|message| message.value().unwrap()).as_deref(), Some("my-message-0"));
        client.close().await.unwrap();
    });
}

/// Java `NegativeAcksTest.testNegativeAcksWithBatchAckEnabled`: messages of batches that a Shared consumer negatively
/// acknowledges come again, and once it acknowledges them, nothing more comes.
fn negatively_acknowledged_batches_come_again(env: &Env) {
    let topic = topic(env, "nack-batches", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_type(Shared).acknowledgment_group_time(Duration::ZERO);
        let consumer = consumer.negative_ack_redelivery_delay(Duration::from_secs(1)).subscribe().await.unwrap();
        let producer = client.new_producer(Schema::string()).topic(&topic).create().await.unwrap();
        let sent: Vec<String> = (0..10).map(|i| format!("test-{i}")).collect();
        for receipt in join_all(sent.iter().map(|value| producer.send(value.clone()))).await {
            receipt.unwrap();
        }
        for message in receive_messages(&consumer, 10).await {
            consumer.negative_acknowledge(message.id()).unwrap();
        }
        let again = receive_messages(&consumer, 10).await;
        for message in &again {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        assert_eq!(values(&again).into_iter().collect::<BTreeSet<_>>(), sent.into_iter().collect());
        assert_quiet(&consumer, Duration::from_millis(100)).await;
        wait_for_backlog(env, &topic, 0);
        client.close().await.unwrap();
    });
}

/// Java `ExposeMessageRedeliveryCountTest.testRedeliveryCount` and `testRedeliveryCountWithPartitionedTopic`: each time
/// the ack timeout passes on a Shared subscription, the message comes again, its redelivery count one higher, on a
/// topic partitioned or not.
fn the_redelivery_count_grows_with_each_ack_timeout(env: &Env) {
    for partitions in [0, 3] {
        let topic = topic(env, "redelivery-count", partitions);
        block_on(async {
            let client = client().await;
            let consumer = consumer(&client, &topic).subscription_type(Shared).subscription_initial_position(Earliest);
            let consumer = consumer.ack_timeout(Duration::from_secs(1)).ack_timeout_tick_time(Duration::from_secs(1));
            let consumer = consumer.receiver_queue_size(100).subscribe().await.unwrap();
            producer(&client, &topic).await.send("Hello Pulsar".to_string()).await.unwrap();
            for count in 0..=3 {
                let message = next(&consumer).await;
                let read = (message.value().unwrap(), message.redelivery_count());
                assert_eq!(read, ("Hello Pulsar".to_string(), count), "{partitions} partitions");
                if count == 3 {
                    consumer.acknowledge(message.id()).await.unwrap();
                }
            }
            for partition in super::partitions(&topic, partitions) {
                wait_for_backlog(env, &partition, 0);
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `ExposeMessageRedeliveryCountTest.testRedeliveryCountWhenConsumerDisconnected`: the messages a Shared consumer
/// leaves unacknowledged as it goes come to the other one with a redelivery count of 0, as no consumer asked for them
/// again. The first consumer has a higher priority, so that it gets them all.
fn messages_left_by_a_consumer_that_goes_come_again_uncounted(env: &Env) {
    let topic = topic(env, "left", 0);
    block_on(async {
        let client = client().await;
        let subscribe = async |priority| {
            consumer(&client, &topic).subscription_type(Shared).priority_level(priority).subscribe().await.unwrap()
        };
        let (first, second) = (subscribe(0).await, subscribe(1).await);
        send_each(&producer(&client, &topic).await, &numbered(0..10)).await;
        assert_eq!(values(&receive_messages(&first, 10).await), numbered(0..10));
        assert_quiet(&second, Duration::from_millis(500)).await;
        first.close().await.unwrap();
        let again = receive_messages(&second, 10).await;
        assert_eq!(values(&again), numbered(0..10));
        let counts: Vec<u32> = again.iter().map(Message::redelivery_count).collect();
        assert_eq!(counts, [0; 10]);
        client.close().await.unwrap();
    });
}

/// Java `ConsumerRedeliveryTest.testUnAckMessageRedeliveryWithReceiveAsync`: receives waiting before the messages are
/// sent get one each, and once the ack timeout passes on an Exclusive subscription, every message comes again.
fn receives_waiting_get_the_messages_and_the_ack_timeout_again(env: &Env) {
    let topic = topic(env, "receive-waiting", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).ack_timeout(Duration::from_secs(3));
        let consumer = consumer.ack_timeout_tick_time(Duration::from_secs(1)).subscribe().await.unwrap();
        let producer = client.new_producer(Schema::string()).topic(&topic).batching_max_messages(5);
        let producer = producer.batching_max_publish_delay(Duration::from_secs(1)).create().await.unwrap();
        let receives = join_all((0..10).map(|_| consumer.receive()));
        let sends = join_all(numbered(0..10).into_iter().map(|value| producer.send(value)));
        let (received, receipts) = futures::join!(receives, sends);
        for receipt in receipts {
            receipt.unwrap();
        }
        let received: BTreeSet<String> =
            received.into_iter().map(|message| message.unwrap().value().unwrap()).collect();
        assert_eq!(received, numbered(0..10).into_iter().collect());
        let again = receive_messages(&consumer, 10).await;
        assert_eq!(values(&again), numbered(0..10));
        consumer.acknowledge_cumulative(again[9].id()).await.unwrap();
        wait_for_backlog(env, &topic, 0);
        client.close().await.unwrap();
    });
}

/// Java `ConsumerRedeliveryTest.testMessageRedeliveryAfterUnloadedWithEarliestPosition`: once the broker unloads the
/// topic, a Shared consumer that acknowledged nothing gets every message again, in order.
fn an_unloaded_topic_delivers_what_wasnt_acknowledged_again(env: &Env) {
    let topic = topic(env, "unloaded", 0);
    block_on(async {
        let client = client().await;
        send_each(&producer(&client, &topic).await, &numbered(0..100)).await;
        let consumer = consumer(&client, &topic).subscription_type(Shared).subscription_initial_position(Earliest);
        let consumer = consumer.subscribe().await.unwrap();
        assert_eq!(values(&receive_messages(&consumer, 100).await), numbered(0..100));
        assert_quiet(&consumer, Duration::from_secs(1)).await;
        env.admin(&["topics", "unload", &topic]);
        assert_eq!(values(&receive_messages(&consumer, 100).await), numbered(0..100));
        assert_quiet(&consumer, Duration::from_secs(1)).await;
        client.close().await.unwrap();
    });
}

/// Java `MessageRedeliveryTest.testDoNotRedeliveryMarkDeleteMessages`: once `pulsar-admin topics clear-backlog` skips
/// a message the ack timeout brought again, the ack timeout brings it no more: the broker leaves out what the
/// subscription deleted. A copy it sent before the skip may still come; Java's check, that none comes, takes the admin
/// client's time, which a command that starts a JVM doesn't have, so the test reads the broker's count instead.
fn the_ack_timeout_brings_back_no_message_the_backlog_dropped(env: &Env) {
    let topic = topic(env, "clear-backlog", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_type(KeyShared).ack_timeout(Duration::from_secs(1));
        let consumer = consumer.ack_timeout_tick_time(Duration::from_secs(1)).subscribe().await.unwrap();
        producer(&client, &topic).await.send("Pulsar".to_string()).await.unwrap();
        for count in 0..2 {
            assert_eq!(next(&consumer).await.redelivery_count(), count);
        }
        env.admin(&["topics", "clear-backlog", &topic, "-s", SUBSCRIPTION]);
        let before = delivered(env, &topic);
        // Two ack timeouts at least, receiving whatever comes.
        let until = Instant::now() + Duration::from_secs(4);
        while Instant::now() < until {
            consumer.receive_timeout(until.saturating_duration_since(Instant::now())).await.unwrap();
        }
        assert_eq!(delivered(env, &topic), before);
        assert_eq!(backlog(env, &topic), 0);
        client.close().await.unwrap();
    });
}
