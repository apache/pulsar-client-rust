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

//! Acks against real brokers: Java's `BatchMessageIndexAckTest`, `BatchMessageIndexAckDisableTest`,
//! `ConsumerAcknowledgmentGroupSizeTest` and `ConsumerDedupPermitsUpdateTest`, and Go's `TestBatchIndexAck` and
//! `TestAckIDList`.
//!
//! A 5.0 broker keeps the acks of a batch's messages by default, and a 4.0 broker doesn't
//! (`acknowledgmentAtBatchIndexLevelEnabled`): it drops them, and takes a cumulative ack within a batch for one of the
//! entry before. A batch it delivers again comes whole, and the consumer then forgets which of its messages it
//! acknowledged. The tests expect of each broker what it does; the one only a broker that keeps them passes is ignored
//! on the others.

use super::*;
use apache_pulsar_classic::SubscriptionInitialPosition::Earliest;
use apache_pulsar_classic::SubscriptionType::Shared;

pub(super) const TESTS: &[Test] = &[
    (
        "a_cumulative_ack_within_a_batch_holds_where_the_broker_keeps_it",
        a_cumulative_ack_within_a_batch_holds_where_the_broker_keeps_it,
    ),
    (
        "the_ack_timeout_brings_a_batch_again_less_what_the_broker_kept",
        the_ack_timeout_brings_a_batch_again_less_what_the_broker_kept,
    ),
    ("acks_go_out_once_a_group_is_full", acks_go_out_once_a_group_is_full),
    (
        "batch_acks_outlive_the_consumer_where_the_broker_keeps_them",
        batch_acks_outlive_the_consumer_where_the_broker_keeps_them,
    ),
    ("a_list_of_acks_holds_where_the_broker_keeps_them", a_list_of_acks_holds_where_the_broker_keeps_them),
    ("held_acks_go_out_before_the_consumer_asks_for_more", held_acks_go_out_before_the_consumer_asks_for_more),
];

/// The tests that only a broker keeping the acks of a batch's messages passes.
pub(super) const ON_BROKERS_KEEPING_BATCH_ACKS: &[Test] = &[(
    "acks_within_a_batch_keep_its_messages_from_coming_again",
    acks_within_a_batch_keep_its_messages_from_coming_again,
)];

/// Java `BatchMessageIndexAckTest.testBatchMessageIndexAckForSharedSubscription`: of a batch whose messages a Shared
/// consumer acknowledges a few at a time, negatively acknowledging others, each redelivery brings only those not
/// acknowledged yet. Once all are, the batch is acknowledged whole, and the consumer gets what comes next.
fn acks_within_a_batch_keep_its_messages_from_coming_again(env: &Env) {
    let topic = topic(env, "batch-acks", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_type(Shared).receiver_queue_size(100);
        let consumer = consumer.negative_ack_redelivery_delay(Duration::from_secs(2)).subscribe().await.unwrap();
        let ids = send_batch(&client, &topic, &numbered(0..100)).await;
        // As Java's: every other message received is acknowledged, and of the others, one of two is negatively
        // acknowledged, so that the redeliveries bring the batch's messages over three rounds.
        let mut acked = BTreeSet::new();
        for i in 0..100 {
            let message = next(&consumer).await;
            if i % 2 == 0 {
                consumer.acknowledge(message.id()).await.unwrap();
                acked.insert(index(&message.value().unwrap()));
            } else {
                consumer.negative_acknowledge(next(&consumer).await.id()).unwrap();
            }
        }
        let received = receive_messages(&consumer, 50).await;
        let indexes: BTreeSet<usize> = received.iter().map(|message| index(&message.value().unwrap())).collect();
        assert_eq!(indexes.len(), 50, "{indexes:?}");
        let again: Vec<&usize> = acked.intersection(&indexes).collect();
        assert!(again.is_empty(), "acknowledged, and came again: {again:?}");
        assert_eq!(acked.union(&indexes).count(), 100);
        for message in &received {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        consumer.redeliver_unacknowledged_messages().unwrap();
        assert_quiet(&consumer, Duration::from_secs(2)).await;
        let mark_delete = || {
            let stats = env.internal_stats(&topic);
            stats["cursors"][SUBSCRIPTION]["markDeletePosition"].as_str().map(String::from)
        };
        wait_for("the batch acknowledged whole", mark_delete, |position| *position == Some(entry(&ids[0])));
        send_batch(&client, &topic, &numbered(100..150)).await;
        assert_eq!(values(&receive_messages(&consumer, 50).await), numbered(100..150));
        client.close().await.unwrap();
    });
}

/// Java `BatchMessageIndexAckTest.testBatchMessageIndexAckForExclusiveSubscription` and
/// `BatchMessageIndexAckDisableTest.testBatchMessageIndexAckForExclusiveSubscription`: a cumulative ack within a batch
/// holds once the consumer goes, on a broker that keeps the acks of a batch's messages, and the next consumer gets the
/// rest of the batch. A broker that doesn't takes it for an ack of the entry before, and the next consumer gets the
/// whole batch again.
fn a_cumulative_ack_within_a_batch_holds_where_the_broker_keeps_it(env: &Env) {
    let topic = topic(env, "cumulative-batch", 0);
    block_on(async {
        let client = client().await;
        let subscribe = || consumer(&client, &topic).receiver_queue_size(100).subscribe();
        let first = subscribe().await.unwrap();
        send_batch(&client, &topic, &numbered(0..100)).await;
        let messages = receive_messages(&first, 100).await;
        first.acknowledge_cumulative(messages[49].id()).await.unwrap();
        first.close().await.unwrap();
        let second = subscribe().await.unwrap();
        let from = if env.acks_batch_indexes() { 50 } else { 0 };
        assert_eq!(values(&receive_messages(&second, 100 - from).await), numbered(from..100));
        assert_quiet(&second, Duration::from_secs(1)).await;
        send_batch(&client, &topic, &numbered(100..150)).await;
        assert_eq!(values(&receive_messages(&second, 50).await), numbered(100..150));
        client.close().await.unwrap();
    });
}

/// Java `BatchMessageIndexAckDisableTest.testBatchMessageIndexAckForSharedSubscription`: once the ack timeout passes, a
/// batch of which a Shared consumer acknowledged half comes again, counted as delivered again. A broker that keeps the
/// acks of a batch's messages leaves that half out; one that doesn't delivers the batch whole, that half first.
fn the_ack_timeout_brings_a_batch_again_less_what_the_broker_kept(env: &Env) {
    let topic = topic(env, "ack-timeout-batch", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_type(Shared).receiver_queue_size(100);
        let consumer = consumer.ack_timeout(Duration::from_secs(1)).ack_timeout_tick_time(Duration::from_secs(1));
        let consumer = consumer.subscribe().await.unwrap();
        send_batch(&client, &topic, &numbered(0..100)).await;
        for message in receive_messages(&consumer, 50).await {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        let rest = receive_messages(&consumer, 100).await;
        let again = if env.acks_batch_indexes() { numbered(50..100) } else { numbered(0..50) };
        assert_eq!(values(&rest), [numbered(50..100), again].concat());
        let counts: Vec<u32> = rest.iter().map(Message::redelivery_count).collect();
        assert_eq!(counts, [[0_u32; 50], [1; 50]].concat());
        client.close().await.unwrap();
    });
}

/// Java `ConsumerAcknowledgmentGroupSizeTest.testFlushAtMaxGroupSize`, with the broker's count of the messages not
/// acknowledged for Java's ack receipts: with acks grouped two at a time for an hour, a single ack waits, and a second
/// sends both, whether they are of entries alone or of messages of batches, in a list or one by one. Then only what
/// wasn't acknowledged comes again: the rest of each batch from a broker that keeps the acks of a batch's messages,
/// which counts them, and each batch whole from one that doesn't.
fn acks_go_out_once_a_group_is_full(env: &Env) {
    let kept = env.acks_batch_indexes();
    let cases = [
        (true, [true, true]),
        (true, [false, true]),
        (true, [true, false]),
        (false, [false, true]),
        (false, [true, false]),
    ];
    for (list, batches) in cases {
        let what = format!("in a list: {list}, batches: {batches:?}");
        let topic = topic(env, "group-size", 0);
        block_on(async {
            let client = client().await;
            let consumer = consumer(&client, &topic).subscription_type(Shared).max_acknowledgment_group_size(2);
            let consumer = consumer.acknowledgment_group_time(Duration::from_secs(3600)).subscribe().await.unwrap();
            let alone = producer(&client, &topic).await;
            let mut firsts = Vec::new();
            let mut left = BTreeSet::new();
            for (n, batch) in batches.into_iter().enumerate() {
                let sent: Vec<String> = (0..if batch { 2 } else { 1 }).map(|i| format!("entry-{n}-{i}")).collect();
                if batch {
                    send_batch(&client, &topic, &sent).await;
                } else {
                    alone.send(sent[0].clone()).await.unwrap();
                }
                let messages = receive_messages(&consumer, sent.len()).await;
                assert_eq!(values(&messages), sent, "{what}");
                let indexes: Vec<Option<i32>> = messages.iter().map(|message| batch_index(message.id())).collect();
                assert_eq!(indexes, if batch { vec![Some(0), Some(1)] } else { vec![None] }, "{what}");
                assert!(messages.iter().all(|message| entry(message.id()) == entry(messages[0].id())), "{what}");
                if batch {
                    left.extend(if kept { sent[1..].to_vec() } else { sent });
                }
                firsts.push(messages[0].id().clone());
            }
            assert_ne!(entry(&firsts[0]), entry(&firsts[1]), "{what}");
            let unacknowledged = || env.stats(&topic)["subscriptions"][SUBSCRIPTION]["unackedMessages"].as_u64();
            let batched = batches.iter().filter(|&&batch| batch).count() as u64;
            let before = batched + 2;
            wait_for(&what, unacknowledged, |count| *count == Some(before));
            if list {
                consumer.acknowledge_list(&firsts).await.unwrap();
            } else {
                consumer.acknowledge(&firsts[0]).await.unwrap();
                std::thread::sleep(Duration::from_secs(1));
                assert_eq!(unacknowledged(), Some(before), "{what}: one ack went out alone");
                consumer.acknowledge(&firsts[1]).await.unwrap();
            }
            let after = if kept { batched } else { 2 * batched };
            wait_for(&what, unacknowledged, |count| *count == Some(after));
            consumer.redeliver_unacknowledged_messages().unwrap();
            let again = values(&receive_messages(&consumer, left.len()).await);
            assert_eq!(again.into_iter().collect::<BTreeSet<_>>(), left, "{what}");
            assert_quiet(&consumer, Duration::from_millis(500)).await;
            client.close().await.unwrap();
        });
    }
}

/// Go `TestBatchIndexAck`: individual and cumulative acks of messages of a batch hold once the consumer goes, on a
/// broker that keeps them, whether the consumer sent them at once, after the group time, or as it closed: the next
/// consumer gets the rest of the batch, each message at its index. A broker that doesn't keep them delivers the whole
/// batch again.
fn batch_acks_outlive_the_consumer_where_the_broker_keeps_them(env: &Env) {
    let kept = env.acks_batch_indexes();
    for cumulative in [false, true] {
        for group in [Duration::from_millis(100), Duration::ZERO, Duration::from_secs(3600)] {
            let what = format!("cumulative: {cumulative}, grouped for {group:?}");
            let topic = topic(env, "batch-index-ack", 0);
            block_on(async {
                let client = client().await;
                let subscribe = || consumer(&client, &topic).acknowledgment_group_time(group).subscribe();
                let first = subscribe().await.unwrap();
                let sent: Vec<String> = (0..10).map(|i| format!("msg-{i}")).collect();
                send_batch(&client, &topic, &sent).await;
                let messages = receive_messages(&first, 10).await;
                if cumulative {
                    first.acknowledge_cumulative(messages[4].id()).await.unwrap();
                } else {
                    for message in messages.iter().step_by(2) {
                        first.acknowledge(message.id()).await.unwrap();
                    }
                }
                first.close().await.unwrap();
                let left: Vec<usize> = match (kept, cumulative) {
                    (false, _) => (0..10).collect(),
                    (true, true) => (5..10).collect(),
                    (true, false) => (1..10).step_by(2).collect(),
                };
                let second = subscribe().await.unwrap();
                let again = receive_messages(&second, left.len()).await;
                let received: Vec<(String, Option<i32>)> =
                    again.iter().map(|message| (message.value().unwrap(), batch_index(message.id()))).collect();
                let expected: Vec<(String, Option<i32>)> =
                    left.iter().map(|&i| (format!("msg-{i}"), Some(i32::try_from(i).unwrap()))).collect();
                assert_eq!(received, expected, "{what}");
                if cumulative {
                    second.acknowledge_cumulative(again.last().unwrap().id()).await.unwrap();
                } else {
                    for message in &again {
                        second.acknowledge(message.id()).await.unwrap();
                    }
                }
                second.close().await.unwrap();
                let third = subscribe().await.unwrap();
                producer(&client, &topic).await.send("end-marker".to_string()).await.unwrap();
                assert_eq!(next(&third).await.value().unwrap(), "end-marker", "{what}");
                client.close().await.unwrap();
            });
        }
    }
}

/// Go `TestAckIDList`: a list of acks, of messages alone and of messages of batches, holds once the consumer goes, and
/// the next consumer gets what the list left out: of each batch, the messages not acknowledged where the broker keeps
/// the acks of a batch's messages and the consumer sends them, else the batch whole, unless all of it was
/// acknowledged. Then the next consumer acknowledges what was left of a batch, and the one after doesn't get it. A
/// closed consumer acknowledges nothing.
fn a_list_of_acks_holds_where_the_broker_keeps_them(env: &Env) {
    for batch_index_acks in [true, false] {
        let kept = env.acks_batch_indexes() && batch_index_acks;
        let what = format!("the consumer acknowledges messages of batches: {batch_index_acks}");
        let topic = topic(env, "ack-list", 0);
        block_on(async {
            let client = client().await;
            let subscribe = || {
                let consumer =
                    consumer(&client, &topic).subscription_type(Shared).subscription_initial_position(Earliest);
                consumer.enable_batch_index_acknowledgment(batch_index_acks).subscribe()
            };
            let sent = numbered(0..10);
            send_batch(&client, &topic, &sent[..5]).await;
            send_each(&producer(&client, &topic).await, &sent[5..8]).await;
            send_batch(&client, &topic, &sent[8..]).await;
            let first = subscribe().await.unwrap();
            let messages = receive_messages(&first, 10).await;
            assert_eq!(values(&messages), sent, "{what}");
            let listed: Vec<MessageId> = [0, 2, 3, 6, 8, 9].map(|i| messages[i].id().clone()).into();
            first.acknowledge_list(&listed).await.unwrap();
            first.close().await.unwrap();
            assert_eq!(first.acknowledge(messages[1].id()).await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
            let left: Vec<usize> = if kept { vec![1, 4, 5, 7] } else { vec![0, 1, 2, 3, 4, 5, 7] };
            let second = subscribe().await.unwrap();
            let again = receive_messages(&second, left.len()).await;
            assert_eq!(values(&again), left.iter().map(|&i| sent[i].clone()).collect::<Vec<_>>(), "{what}");
            assert_quiet(&second, Duration::from_millis(500)).await;
            if !kept {
                for message in &messages[..5] {
                    second.acknowledge(message.id()).await.unwrap();
                }
                second.close().await.unwrap();
                let third = subscribe().await.unwrap();
                assert_eq!(values(&receive_messages(&third, 2).await), [sent[5].clone(), sent[7].clone()], "{what}");
                assert_quiet(&third, Duration::from_millis(500)).await;
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `ConsumerDedupPermitsUpdateTest.testConsumerDedup`: acks held for an hour go out when the consumer subscribes
/// again after the broker unloads the topic, before it asks for messages, so nothing acknowledged comes again, and the
/// consumer gets what comes next, with receiver queues of several sizes, in batches or not. Java's consumer without a
/// queue isn't built.
fn held_acks_go_out_before_the_consumer_asks_for_more(env: &Env) {
    for batching in [false, true] {
        for queue in [1, 10, 100] {
            let what = format!("batching: {batching}, queue: {queue}");
            let topic = topic(env, "held-acks", 0);
            block_on(async {
                let client = client().await;
                let consumer = consumer(&client, &topic).receiver_queue_size(queue);
                let consumer = consumer.acknowledgment_group_time(Duration::from_secs(3600)).subscribe().await.unwrap();
                let producer = client.new_producer(Schema::string()).topic(&topic).enable_batching(batching);
                let producer = producer.batching_max_messages(10).batching_max_publish_delay(Duration::from_secs(3600));
                let producer = producer.create().await.unwrap();
                let send_and_receive = async |prefix: &str| {
                    let sent: Vec<String> = (0..30).map(|i| format!("{prefix}-{i}")).collect();
                    for receipt in join_all(sent.iter().map(|value| producer.send(value.clone()))).await {
                        receipt.unwrap();
                    }
                    for value in &sent {
                        let message = next(&consumer).await;
                        assert_eq!(message.value().unwrap(), *value, "{what}");
                        consumer.acknowledge(message.id()).await.unwrap();
                    }
                };
                send_and_receive("hello").await;
                env.admin(&["topics", "unload", &topic]);
                wait_for(&what, || consumer_count(env, &topic), |count| *count == 1);
                assert_quiet(&consumer, Duration::from_secs(1)).await;
                send_and_receive("new-message").await;
                client.close().await.unwrap();
            });
        }
    }
}
