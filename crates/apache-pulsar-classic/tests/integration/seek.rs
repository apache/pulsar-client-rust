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

//! Seeks against real brokers: Java's `SubscriptionSeekTest`, and the tests of `SimpleProducerConsumerTest` and of Go's
//! consumer that seek.

use super::*;
use apache_pulsar_classic::SubscriptionInitialPosition::Earliest;
use apache_pulsar_classic::SubscriptionType::{KeyShared, Shared};

pub(super) const TESTS: &[Test] = &[
    ("a_seek_into_a_batch_resumes_at_the_message_or_after_it", a_seek_into_a_batch_resumes_at_the_message_or_after_it),
    ("a_seek_gives_the_rest_of_the_topic", a_seek_gives_the_rest_of_the_topic),
    (
        "a_seek_back_to_an_acknowledged_message_receives_it_again",
        a_seek_back_to_an_acknowledged_message_receives_it_again,
    ),
    (
        "a_seek_reconnects_every_consumer_of_a_shared_subscription",
        a_seek_reconnects_every_consumer_of_a_shared_subscription,
    ),
    ("a_seek_on_failover_reconnects_only_the_active_consumer", a_seek_on_failover_reconnects_only_the_active_consumer),
    ("a_seek_leaves_room_for_the_message_after", a_seek_leaves_room_for_the_message_after),
];

/// When the broker last subscribed each consumer of [`SUBSCRIPTION`] of `topic`, by the consumer's name.
fn connected_since(env: &Env, topic: &str) -> BTreeMap<String, String> {
    let since = consumer_stats(env, topic).into_iter().map(|(name, consumer)| {
        let since = consumer["connectedSince"].as_str().unwrap_or_else(|| panic!("no connectedSince in {consumer}"));
        (name, since.to_string())
    });
    since.collect()
}

/// The consumer whose start is inclusive (`startMessageIdInclusive`), or not.
fn starting(consumer: ConsumerBuilder<String>, inclusive: bool) -> ConsumerBuilder<String> {
    if inclusive { consumer.start_message_id_inclusive() } else { consumer }
}

/// Java `SubscriptionSeekTest.testSeekForBatch` and `testSeekForBatchMessageAndSpecifiedBatchIndex`, whose consumer's
/// start is inclusive, and the same for one whose isn't: after a seek to a message of a batch, the consumer receives
/// that message, or the one after it, from the same batch or from the next entry. A broker that keeps the acks of a
/// batch's messages delivers the batch from the message on; one that doesn't delivers it whole, and the consumer drops
/// the messages before. The latest position gives nothing, whether the start is inclusive or not.
fn a_seek_into_a_batch_resumes_at_the_message_or_after_it(env: &Env) {
    for inclusive in [false, true] {
        let topic = topic(env, "seek-batch", 0);
        block_on(async {
            let client = client().await;
            // Three messages to a batch, and the last alone.
            let producer = client.new_producer(Schema::string()).topic(&topic).batching_max_messages(3);
            let producer = producer.batching_max_publish_delay(Duration::from_millis(100)).create().await.unwrap();
            let ids = join_all(numbered(0..10).into_iter().map(|value| producer.send(value))).await;
            let ids: Vec<MessageId> = ids.into_iter().map(Result::unwrap).collect();
            let indexes: Vec<Option<i32>> = ids.iter().map(batch_index).collect();
            let batches = [0, 1, 2].map(Some).repeat(3);
            assert_eq!(indexes, [&batches[..], &[None]].concat(), "{ids:?}");
            let consumer = consumer(&client, &topic).subscription_initial_position(Earliest);
            let consumer = starting(consumer, inclusive).subscribe().await.unwrap();
            consumer.seek(&MessageId::earliest()).await.unwrap();
            assert_eq!(next(&consumer).await.value().unwrap(), "my-message-0");
            consumer.seek(&MessageId::latest()).await.unwrap();
            assert_quiet(&consumer, Duration::from_secs(1)).await;
            for (at, id) in ids.iter().enumerate() {
                consumer.seek(id).await.unwrap();
                let first = if inclusive { at } else { at + 1 };
                if first == ids.len() {
                    assert_quiet(&consumer, Duration::from_secs(1)).await;
                    continue;
                }
                let message = next(&consumer).await;
                let received = (message.id(), message.value().unwrap());
                let expected = (&ids[first], format!("my-message-{first}"));
                assert_eq!(received, expected, "after a seek to {id}, inclusive: {inclusive}");
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `SimpleProducerConsumerTest.testConsumerStartMessageIdAtExpectedPos`: after a seek to a message, a consumer
/// receives the messages after it, or, if its start is inclusive, from it on, in order, and nothing more: of 10 or 100
/// messages, in batches or not. Java seeks to a message picked at random: here, to the first, to one in the middle, and
/// to the last.
fn a_seek_gives_the_rest_of_the_topic(env: &Env) {
    for (batching, count) in [(true, 10), (true, 100), (false, 10), (false, 100)] {
        let topic = topic(env, "seek-rest", 0);
        block_on(async {
            let client = client().await;
            let sent = numbered(0..count);
            let mut ids = Vec::new();
            if batching {
                // Of seven messages, so that the middle one is neither the first of its batch nor the last.
                for batch in sent.chunks(7) {
                    ids.extend(send_batch(&client, &topic, batch).await);
                }
            } else {
                ids = send_each(&producer(&client, &topic).await, &sent).await;
            }
            for inclusive in [false, true] {
                let consumer = starting(consumer(&client, &topic), inclusive).subscribe().await.unwrap();
                for at in [0, count / 2, count - 1] {
                    let what = format!("{count} messages, batching: {batching}, inclusive: {inclusive}, from {at}");
                    consumer.seek(&ids[at]).await.unwrap();
                    let expected = &sent[if inclusive { at } else { at + 1 }..];
                    assert_eq!(values(&receive_messages(&consumer, expected.len()).await), expected, "{what}");
                    assert_quiet(&consumer, Duration::from_millis(500)).await;
                }
                consumer.close().await.unwrap();
            }
            client.close().await.unwrap();
        });
    }
}

/// Go `TestConsumerSeek`: an inclusive consumer that received and acknowledged 1080 messages of 1100, more than its
/// receiver queue holds, seeks back to one of them, and receives it next, ahead of those it had queued.
fn a_seek_back_to_an_acknowledged_message_receives_it_again(env: &Env) {
    let topic = topic(env, "seek-back", 0);
    block_on(async {
        let client = client().await;
        let consumer = starting(consumer(&client, &topic), true).subscribe().await.unwrap();
        let ids = send_each(&producer(&client, &topic).await, &numbered(0..1100)).await;
        for (message, value) in receive_messages(&consumer, 1080).await.iter().zip(numbered(0..1080)) {
            assert_eq!(message.value().unwrap(), value);
            consumer.acknowledge(message.id()).await.unwrap();
        }
        consumer.seek(&ids[1050]).await.unwrap();
        assert_eq!(next(&consumer).await.value().unwrap(), "my-message-1050");
        client.close().await.unwrap();
    });
}

/// Java `SubscriptionSeekTest.testShouldCloseAllConsumersForMultipleConsumerDispatcherWhenSeek`, on Shared and on
/// `Key_Shared`: a seek by one consumer disconnects them all, and they all subscribe again.
fn a_seek_reconnects_every_consumer_of_a_shared_subscription(env: &Env) {
    for kind in [Shared, KeyShared] {
        let topic = topic(env, "seek-shared", 0);
        block_on(async {
            let client = client().await;
            let subscribe = async |name| {
                consumer(&client, &topic).subscription_type(kind).consumer_name(name).subscribe().await.unwrap()
            };
            let (c1, _c2) = (subscribe("c1").await, subscribe("c2").await);
            let before = connected_since(env, &topic);
            assert_eq!(before.len(), 2, "{kind:?}: {before:?}");
            c1.seek(&MessageId::earliest()).await.unwrap();
            wait_for(
                &format!("{kind:?}: both consumers subscribed again"),
                || connected_since(env, &topic),
                |now| now.len() == 2 && now.iter().all(|(name, since)| before[name] != *since),
            );
            client.close().await.unwrap();
        });
    }
}

/// Java `SubscriptionSeekTest.testOnlyCloseActiveConsumerForSingleActiveConsumerDispatcherWhenSeek`: on Failover, a
/// seek disconnects the active consumer only, whether it seeks or the other one does.
fn a_seek_on_failover_reconnects_only_the_active_consumer(env: &Env) {
    for from_active in [true, false] {
        let topic = topic(env, "seek-failover", 0);
        block_on(async {
            let client = client().await;
            let [(active, _), (standby, _)] = failover_pair(&client, &topic).await;
            let (active_name, standby_name) = (active.consumer_name(), standby.consumer_name());
            let before = connected_since(env, &topic);
            let seeker = if from_active { &active } else { &standby };
            seeker.seek(&MessageId::earliest()).await.unwrap();
            let now = wait_for(
                &format!("the active consumer subscribed again, after a seek by the active one: {from_active}"),
                || connected_since(env, &topic),
                |now| now.len() == 2 && now[active_name] != before[active_name],
            );
            assert_eq!(now[standby_name], before[standby_name], "after a seek by the active one: {from_active}");
            client.close().await.unwrap();
        });
    }
}

/// Java `SubscriptionSeekTest.testSeekBoundaryDropDoesNotLeakPermit`, and the same within a batch: with room for one
/// message, a consumer that seeks to a message drops it when the broker delivers it again, and gets the messages after
/// it.
fn a_seek_leaves_room_for_the_message_after(env: &Env) {
    for batched in [false, true] {
        let topic = topic(env, "seek-permit", 0);
        block_on(async {
            let client = client().await;
            let (sent, at) = if batched { (numbered(0..10), 7) } else { (numbered(0..5), 1) };
            let ids = if batched {
                let producer = client.new_producer(Schema::string()).topic(&topic).batching_max_messages(10);
                let producer = producer.batching_max_publish_delay(Duration::from_secs(3600)).create().await.unwrap();
                let ids = join_all(sent.iter().map(|value| producer.send(value.clone()))).await;
                ids.into_iter().map(Result::unwrap).collect()
            } else {
                send_each(&producer(&client, &topic).await, &sent).await
            };
            let consumer = consumer(&client, &topic).receiver_queue_size(1).subscribe().await.unwrap();
            consumer.seek(&ids[at]).await.unwrap();
            let received = values(&receive_messages(&consumer, sent.len() - at - 1).await);
            assert_eq!(received, sent[at + 1..], "batched: {batched}");
            assert_quiet(&consumer, Duration::from_millis(500)).await;
            client.close().await.unwrap();
        });
    }
}
