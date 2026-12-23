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
//! A consumer of a partitioned topic against real brokers: Go's `TestPartitionTopicsConsumerPubSub`,
//! `TestConsumerShared`, `TestConsumerAddTopicPartitions` and `TestPartitionTopic_ActiveConsumerChanged`, and Java's
//! `PersistentFailoverE2ETest`, `PartitionedProducerConsumerTest`, `SimpleProducerConsumerTest`,
//! `TopicsConsumerImplTest`, `MultiTopicsConsumerTest`, `SubscriptionSeekTest`, `UnAcknowledgedMessagesTimeoutTest`,
//! `MessageRedeliveryTest`, `NegativeAcksTest` and `KeySharedSubscriptionTest` on partitioned topics.

use super::key_shared::sticky_hash;
use super::*;
use apache_pulsar_classic::SubscriptionInitialPosition::Earliest;
use apache_pulsar_classic::SubscriptionType::{Exclusive, Failover, KeyShared, Shared};
use apache_pulsar_classic::{KeySharedPolicy, MessageRouter, RoutedMessage};

pub(super) const TESTS: &[Test] = &[
    ("a_consumer_reads_every_partition", a_consumer_reads_every_partition),
    ("failover_makes_a_consumer_active_on_each_partition", failover_makes_a_consumer_active_on_each_partition),
    ("the_consumer_follows_partitions_added_later", the_consumer_follows_partitions_added_later),
    ("seeks_and_an_unsubscribe_act_on_every_partition", seeks_and_an_unsubscribe_act_on_every_partition),
    ("a_seek_moves_the_partition_that_its_id_names", a_seek_moves_the_partition_that_its_id_names),
    ("a_consumer_seeks_to_a_message_of_each_partition", a_consumer_seeks_to_a_message_of_each_partition),
    (
        "a_consumer_gets_each_message_a_round_robin_producer_spreads",
        a_consumer_gets_each_message_a_round_robin_producer_spreads,
    ),
    ("receives_take_each_partitions_messages_in_turn", receives_take_each_partitions_messages_in_turn),
    ("a_topic_of_one_partition_reads_alike_by_either_name", a_topic_of_one_partition_reads_alike_by_either_name),
    (
        "failover_picks_among_the_consumers_of_the_highest_priority",
        failover_picks_among_the_consumers_of_the_highest_priority,
    ),
    ("failover_moves_the_partitions_as_consumers_come_and_go", failover_moves_the_partitions_as_consumers_come_and_go),
    (
        "failover_spreads_the_partitions_added_over_its_consumers",
        failover_spreads_the_partitions_added_over_its_consumers,
    ),
    ("shared_consumers_share_the_messages_of_every_partition", shared_consumers_share_the_messages_of_every_partition),
    (
        "a_consumer_reads_the_partitions_a_producer_routes_to_once_added",
        a_consumer_reads_the_partitions_a_producer_routes_to_once_added,
    ),
    (
        "the_ack_timeout_brings_back_what_a_shared_consumer_left_on_every_partition",
        the_ack_timeout_brings_back_what_a_shared_consumer_left_on_every_partition,
    ),
    (
        "a_redelivery_brings_every_message_once_more_from_every_partition",
        a_redelivery_brings_every_message_once_more_from_every_partition,
    ),
    (
        "a_cumulative_ack_within_a_batch_holds_through_a_redelivery",
        a_cumulative_ack_within_a_batch_holds_through_a_redelivery,
    ),
    ("sticky_ranges_take_their_keys_on_every_partition", sticky_ranges_take_their_keys_on_every_partition),
];

/// A Failover consumer of `topic` named `name`, at the priority level `priority`, which looks the partition count up
/// every second, with a listener: what it heard.
async fn failover(client: &PulsarClient, topic: &str, name: &str, priority: i32) -> (Consumer<String>, Events) {
    let events = Events::default();
    let failover = consumer(client, topic).subscription_type(Failover).consumer_name(name).priority_level(priority);
    let failover = failover.auto_update_partitions_interval(Duration::from_secs(1));
    (failover.consumer_event_listener(events.clone()).subscribe().await.unwrap(), events)
}

/// The partitions where each of `consumers` is active, as its listener heard.
fn active_on(consumers: &[(Consumer<String>, Events)]) -> Vec<BTreeSet<i32>> {
    consumers.iter().map(|(_, events)| events.active_on()).collect()
}

/// Go `TestPartitionTopicsConsumerPubSub`: a consumer of a partitioned topic subscribes on each partition, and reads
/// what a Java v4 producer sends to all of them: each message at the id of the producer's receipt, which names its
/// partition, and with its partition as its topic. Its acks reach each partition.
fn a_consumer_reads_every_partition(env: &Env) {
    let topic = topic(env, "partitioned", 3);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscribe().await.unwrap();
        for partition in partitions(&topic, 3) {
            assert_eq!(consumer_count(env, &partition), 1, "{partition}");
        }
        let produced = env.produce(&topic, 30, &[]);
        let (mut indexes, mut read) = (BTreeSet::new(), BTreeSet::new());
        for message in receive_messages(&consumer, 30).await {
            let (id, i) = (message.id(), index(&message.value().unwrap()));
            assert_eq!((id.to_bytes(), id.to_string()), (produced[i].id.clone(), produced[i].id_text.clone()));
            assert_eq!(message.topic(), format!("{topic}-partition-{}", partition(id)));
            indexes.insert(i);
            read.insert(partition(id));
            consumer.acknowledge(id).await.unwrap();
        }
        assert_eq!((indexes, read), ((0..30).collect(), BTreeSet::from([0, 1, 2])));
        for partition in partitions(&topic, 3) {
            wait_for_backlog(env, &partition, 0);
        }
        client.close().await.unwrap();
    });
}

/// Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithPartition`: on a partitioned topic, the broker makes one
/// of a Failover subscription's consumers active on each partition, by the partition's index round the consumers
/// sorted by name, as the simulated broker of `apache-pulsar-testkit` does. Each consumer hears it with the
/// partition's index, and reads what a Java v4 producer sends to the partitions where it is active.
fn failover_makes_a_consumer_active_on_each_partition(env: &Env) {
    let topic = topic(env, "failover-partitioned", 4);
    block_on(async {
        let client = client().await;
        let subscribe = async |name: &str| {
            let events = Events::default();
            let failover = consumer(&client, &topic).subscription_type(Failover).consumer_name(name);
            (failover.consumer_event_listener(events.clone()).subscribe().await.unwrap(), events)
        };
        let (c1, events1) = subscribe("1").await;
        let (c2, events2) = subscribe("2").await;
        let expected = [BTreeSet::from([0, 2]), BTreeSet::from([1, 3])];
        let heard = || [events1.active_on(), events2.active_on()];
        wait_for("each consumer active on its partitions", heard, |heard| *heard == expected);
        env.produce(&topic, 40, &[]);
        let mut indexes = BTreeSet::new();
        for (consumer, active) in [&c1, &c2].into_iter().zip(&expected) {
            for message in receive_messages(consumer, 20).await {
                let name = consumer.consumer_name();
                assert!(active.contains(&partition(message.id())), "{message:?} came to {name}");
                indexes.insert(index(&message.value().unwrap()));
            }
            assert_quiet(consumer, Duration::from_millis(500)).await;
        }
        assert_eq!(indexes, (0..40).collect());
        client.close().await.unwrap();
    });
}

/// Java `PartitionedProducerConsumerTest.testAutoUpdatePartitionsForProducerConsumer`: every update interval, the
/// consumer looks the partition count up, and subscribes on the partitions added since, where it reads what a Java v4
/// producer sends. From the earliest message: the producer can send to a partition before the consumer subscribes
/// there.
fn the_consumer_follows_partitions_added_later(env: &Env) {
    let topic = topic(env, "grown-consumer", 2);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_initial_position(Earliest);
        let consumer = consumer.auto_update_partitions_interval(Duration::from_secs(1)).subscribe().await.unwrap();
        env.admin(&["topics", "update-partitioned-topic", "-p", "4", &topic]);
        env.produce(&topic, 20, &[]);
        let messages = receive_messages(&consumer, 20).await;
        let read: BTreeSet<i32> = messages.iter().map(|message| partition(message.id())).collect();
        let indexes: BTreeSet<usize> = values(&messages).iter().map(|value| index(value)).collect();
        assert_eq!((read, indexes), (BTreeSet::from([0, 1, 2, 3]), (0..20).collect()));
        client.close().await.unwrap();
    });
}

/// Java `SubscriptionSeekTest.testSeekOnPartitionedTopic` and `testSeekTimeOnPartitionedTopic`, and Go
/// `TestConsumerSeekByTimeOnPartitionedTopic`: on a partitioned topic, a seek to the latest position, the earliest or a
/// time moves the subscription on every partition, past every message and back before them, as the backlogs show.
/// Then an unsubscribe removes the subscription from every partition, as Java's `MultiTopicsConsumerImpl` does.
fn seeks_and_an_unsubscribe_act_on_every_partition(env: &Env) {
    let topic = topic(env, "seek-partitioned", 2);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscribe().await.unwrap();
        send_each(&producer(&client, &topic).await, &numbered(0..10)).await;
        // A time after every message's publish time, which the broker compares in milliseconds, keeping those at the
        // time.
        std::thread::sleep(Duration::from_millis(10));
        let sent = SystemTime::now();
        let partitions = partitions(&topic, 2);
        let backlogs = || partitions.iter().map(|partition| backlog(env, partition)).collect::<Vec<_>>();
        assert_eq!(backlogs(), [5, 5]);
        consumer.seek(&MessageId::latest()).await.unwrap();
        assert_eq!(backlogs(), [0, 0]);
        consumer.seek(&MessageId::earliest()).await.unwrap();
        assert_eq!(backlogs(), [5, 5]);
        consumer.seek_by_time(sent).await.unwrap();
        assert_eq!(backlogs(), [0, 0]);
        consumer.seek_by_time(sent - Duration::from_secs(100)).await.unwrap();
        assert_eq!(backlogs(), [5, 5]);
        let mut read = values(&receive_messages(&consumer, 10).await);
        read.sort_by_key(|value| index(value));
        assert_eq!(read, numbered(0..10));

        consumer.unsubscribe().await.unwrap();
        for partition in &partitions {
            let stats = env.stats(partition);
            assert!(stats["subscriptions"].get(SUBSCRIPTION).is_none(), "{stats}");
        }
        client.close().await.unwrap();
    });
}

/// Java `MultiTopicsConsumerTest.testSeekCustomTopicMessageId`: on a partitioned topic, a seek moves the subscription
/// on the partition that its id names, whether a consumer handed the id out or a producer did, once it is told the
/// topic. Each partition sought to its sixth message delivers the four after it, in order, and nothing else. And
/// `SubscriptionSeekTest.testSeekWithNonOwnerTopicMessage`: an id that names no topic, or another one, is refused.
fn a_seek_moves_the_partition_that_its_id_names(env: &Env) {
    let topic = topic(env, "seek-named", 3);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscribe().await.unwrap();
        // Round robin, a message at a time.
        let sent = send_each(&producer(&client, &topic).await, &numbered(0..30)).await;
        let received: BTreeSet<MessageId> =
            receive_messages(&consumer, 30).await.iter().map(|message| message.id().clone()).collect();
        assert_eq!(received, sent.iter().cloned().collect());
        for from_producer in [true, false] {
            for sixth in &sent[15..18] {
                // The partitioned topic's name will do: the id carries the partition.
                let named = sixth.with_topic(&topic).unwrap();
                consumer.seek(if from_producer { &named } else { received.get(sixth).unwrap() }).await.unwrap();
            }
            let mut again: Vec<MessageId> =
                receive_messages(&consumer, 12).await.iter().map(|message| message.id().clone()).collect();
            again.sort_by_key(partition);
            let mut expected = sent[18..].to_vec();
            expected.sort_by_key(partition);
            assert_eq!(again, expected, "from the producer: {from_producer}");
            assert_quiet(&consumer, Duration::from_millis(500)).await;
        }
        for id in [&sent[15], &sent[15].with_topic(&format!("{topic}-other")).unwrap()] {
            assert_eq!(consumer.seek(id).await.unwrap_err().kind(), ErrorKind::InvalidConfiguration, "{id:?}");
        }
        client.close().await.unwrap();
    });
}

/// Java `SubscriptionSeekTest.testSeekByFunction`, with a seek on each partition in place of a function: a consumer
/// whose start is inclusive seeks to the middle message of one partition, the last of another and the first of a third,
/// and receives them and what follows them there. The fourth partition stays where it is, with nothing to read.
fn a_consumer_seeks_to_a_message_of_each_partition(env: &Env) {
    let topic = topic(env, "seek-each", 4);
    block_on(async {
        let client = client().await;
        let sent = send_each(&producer(&client, &topic).await, &numbered(0..40)).await;
        let of = |index: i32| -> Vec<MessageId> {
            let ids = sent.iter().filter(|id| partition(id) == index);
            ids.map(|id| id.with_topic(&topic).unwrap()).collect()
        };
        let consumer = consumer(&client, &topic).start_message_id_inclusive().subscribe().await.unwrap();
        // Java gets this one from the admin.
        let last = consumer.last_message_ids().await.unwrap().swap_remove(1);
        let (middle, first) = (of(0).swap_remove(5), of(2).swap_remove(0));
        for id in [&middle, &last, &first] {
            consumer.seek(id).await.unwrap();
        }
        let received: BTreeSet<MessageId> =
            receive_messages(&consumer, 5 + 1 + 10).await.iter().map(|message| message.id().clone()).collect();
        assert_eq!(received, of(0)[5..].iter().chain(&of(1)[9..]).chain(&of(2)).cloned().collect());
        assert_quiet(&consumer, Duration::from_millis(500)).await;
        client.close().await.unwrap();
    });
}

/// Java `PartitionedProducerConsumerTest.testRoundRobinProducer`, `testAsyncPartitionedProducerConsumer` and
/// `testAsyncPartitionedProducerConsumerQueueSizeOne`: a consumer of a partitioned topic, which bears the topic's name,
/// gets once each message that a round-robin producer spreads over the partitions: on Exclusive, on Shared, and with a
/// receiver queue of one message.
fn a_consumer_gets_each_message_a_round_robin_producer_spreads(env: &Env) {
    for (kind, queue, count) in [(Exclusive, 1000, 10), (Shared, 1000, 100), (Exclusive, 1, 100)] {
        let what = format!("{kind:?}, a receiver queue of {queue}");
        let topic = topic(env, "round-robin", 4);
        block_on(async {
            let client = client().await;
            let consumer = consumer(&client, &topic).subscription_type(kind).receiver_queue_size(queue);
            let consumer = consumer.subscribe().await.unwrap();
            assert_eq!(consumer.topic(), topic);
            let ids = send_each(&producer(&client, &topic).await, &numbered(0..count)).await;
            assert_eq!(ids.iter().map(partition).collect::<BTreeSet<_>>(), BTreeSet::from([0, 1, 2, 3]), "{what}");
            let mut received = BTreeSet::new();
            for message in receive_messages(&consumer, count).await {
                assert!(received.insert(message.value().unwrap()), "{what}: {message:?} came twice");
                consumer.acknowledge(message.id()).await.unwrap();
            }
            assert_eq!(received, numbered(0..count).into_iter().collect(), "{what}");
            assert_quiet(&consumer, Duration::from_millis(500)).await;
            for partition in partitions(&topic, 4) {
                wait_for_backlog(env, &partition, 0);
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `PartitionedProducerConsumerTest.testFairDistributionForPartitionConsumers`: a consumer of two partitions, with
/// a receiver queue of ten messages, gets the five messages of the second partition while the first, nine messages
/// ahead, keeps getting more: receives take the partitions' messages in turn. Of the five, Java's check wants four
/// within thirty receives; this one wants all five, in order.
fn receives_take_each_partitions_messages_in_turn(env: &Env) {
    let topic = topic(env, "fair", 2);
    let [first, second] = [0, 1].map(|partition| format!("{topic}-partition-{partition}"));
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).receiver_queue_size(10).subscribe().await.unwrap();
        let (to_first, to_second) = (producer(&client, &first).await, producer(&client, &second).await);
        send_each(&to_first, &numbered(0..9)).await;
        std::thread::sleep(Duration::from_secs(1));
        send_each(&to_second, &numbered(100..105)).await;
        let mut from_second = Vec::new();
        for i in 0..30 {
            let message = next(&consumer).await;
            if partition(message.id()) == 1 {
                from_second.push(message.value().unwrap());
            }
            if i >= 2 {
                to_first.send(format!("my-message-{}", 7 + i)).await.unwrap();
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        assert_eq!(from_second, numbered(100..105));
        client.close().await.unwrap();
    });
}

/// Java `SimpleProducerConsumerTest.testPartitionedTopicWithOnePartition`: on subscriptions of their own, a consumer of
/// a partitioned topic of one partition and a consumer of that partition each read what a producer of either sends,
/// from the partition, and nothing more.
fn a_topic_of_one_partition_reads_alike_by_either_name(env: &Env) {
    let topic = topic(env, "one-partitioned", 1);
    let partition_0 = format!("{topic}-partition-0");
    block_on(async {
        let client = client().await;
        let subscribe = async |topic: &str, subscription: &str| {
            let consumer = client.new_consumer(Schema::string()).topic(topic).subscription_name(subscription);
            consumer.subscribe().await.unwrap()
        };
        let consumers = [subscribe(&topic, "sub-1").await, subscribe(&partition_0, "sub-2").await];
        let producers = [producer(&client, &topic).await, producer(&client, &partition_0).await];
        let mut sent = Vec::new();
        for i in 0..10 {
            for (at, producer) in producers.iter().enumerate() {
                let value = format!("my-message-{}", 10 * at + i);
                producer.send(value.clone()).await.unwrap();
                sent.push(value);
            }
        }
        for consumer in &consumers {
            let messages = receive_messages(consumer, 20).await;
            assert_eq!(values(&messages), sent, "{}", consumer.topic());
            for message in &messages {
                assert_eq!((partition(message.id()), message.topic()), (0, partition_0.as_str()), "{message:?}");
            }
            assert_quiet(consumer, Duration::from_millis(500)).await;
        }
        client.close().await.unwrap();
    });
}

/// Java `SimpleProducerConsumerTest.testFailOverConsumerPriority`: on each partition, the broker makes active one of
/// the Failover consumers of the highest priority, the lowest level, by the partition's index round them sorted by
/// name. Two consumers of a level take half the nine partitions each; once three of a higher level join, each of those
/// takes three, and the others none, as their listeners hear and the broker's stats show.
fn failover_picks_among_the_consumers_of_the_highest_priority(env: &Env) {
    let topic = topic(env, "failover-priority", 9);
    block_on(async {
        let client = client().await;
        let mut consumers = vec![failover(&client, &topic, "aaa", 1).await, failover(&client, &topic, "bbb1", 1).await];
        let expected = [BTreeSet::from([0, 2, 4, 6, 8]), BTreeSet::from([1, 3, 5, 7])];
        wait_for("each consumer active on half the partitions", || active_on(&consumers), |heard| *heard == expected);
        consumers.pop().unwrap().0.close().await.unwrap();
        for (name, priority) in [("bbb1", 0), ("bbb2", 0), ("bbb3", 0), ("bbb4", 1)] {
            consumers.push(failover(&client, &topic, name, priority).await);
        }
        let expected = [vec![], vec![0, 3, 6], vec![1, 4, 7], vec![2, 5, 8], vec![]].map(BTreeSet::from_iter);
        let what = "the consumers of level 0 active on three partitions each";
        wait_for(what, || active_on(&consumers), |heard| *heard == expected);
        for (index, partition) in partitions(&topic, 9).iter().enumerate() {
            let stats = env.stats(partition);
            let active = stats["subscriptions"][SUBSCRIPTION]["activeConsumerName"].as_str();
            assert_eq!(active, Some(["bbb1", "bbb2", "bbb3"][index % 3]), "{stats}");
        }
        client.close().await.unwrap();
    });
}

/// Go `TestPartitionTopic_ActiveConsumerChanged`: a Failover consumer alone is active on every partition; as two more
/// join, each of the three takes one, by the partition's index round them sorted by name. Once the first closes, the
/// other two share the partitions, and read what is sent to theirs, while the first hears nothing more.
fn failover_moves_the_partitions_as_consumers_come_and_go(env: &Env) {
    let topic = topic(env, "failover-change", 3);
    block_on(async {
        let client = client().await;
        let mut consumers = vec![failover(&client, &topic, "consumer-0", 0).await];
        let expected = [BTreeSet::from([0, 1, 2])];
        wait_for("the consumer active on every partition", || active_on(&consumers), |heard| *heard == expected);
        for name in ["consumer-1", "consumer-2"] {
            consumers.push(failover(&client, &topic, name, 0).await);
        }
        let expected = [[0], [1], [2]].map(BTreeSet::from);
        wait_for("each consumer active on a partition", || active_on(&consumers), |heard| *heard == expected);
        let (first, first_events) = consumers.remove(0);
        first.close().await.unwrap();
        first_events.take();
        let expected = [BTreeSet::from([0, 2]), BTreeSet::from([1])];
        wait_for("the other two active on every partition", || active_on(&consumers), |heard| *heard == expected);
        send_each(&producer(&client, &topic).await, &numbered(0..30)).await;
        for ((consumer, _), active) in consumers.iter().zip(&expected) {
            for message in receive_messages(consumer, 10 * active.len()).await {
                let name = consumer.consumer_name();
                assert!(active.contains(&partition(message.id())), "{message:?} came to {name}");
            }
            assert_quiet(consumer, Duration::from_millis(500)).await;
        }
        assert_eq!(first_events.take(), []);
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testConsumerDistributionInFailoverSubscriptionWhenUpdatePartitions`: a Failover
/// consumer of two partitions is active on those added later too, and reads them; once a second consumer joins, each
/// is active on two of the four, by the partition's index round them sorted by name, and reads what is sent to them.
fn failover_spreads_the_partitions_added_over_its_consumers(env: &Env) {
    let topic = topic(env, "failover-grown", 2);
    block_on(async {
        let client = client().await;
        // The partitions that `count` messages come from, each acknowledged.
        let read = async |consumer: &Consumer<String>, count: usize| {
            let mut from = BTreeSet::new();
            for message in receive_messages(consumer, count).await {
                from.insert(partition(message.id()));
                consumer.acknowledge(message.id()).await.unwrap();
            }
            from
        };
        let (first, first_events) = failover(&client, &topic, "1", 0).await;
        send_each(&producer(&client, &topic).await, &numbered(0..20)).await;
        assert_eq!(read(&first, 20).await, BTreeSet::from([0, 1]));
        env.admin(&["topics", "update-partitioned-topic", "-p", "4", &topic]);
        let all = BTreeSet::from([0, 1, 2, 3]);
        wait_for("the consumer active on the partitions added", || first_events.active_on(), |on| *on == all);
        // A producer created since sends to the four of them, five messages each.
        send_each(&producer(&client, &topic).await, &numbered(20..40)).await;
        assert_eq!(read(&first, 20).await, all);
        for partition in partitions(&topic, 4) {
            wait_for_backlog(env, &partition, 0);
        }
        let (second, second_events) = failover(&client, &topic, "2", 0).await;
        let expected = [BTreeSet::from([0, 2]), BTreeSet::from([1, 3])];
        let heard = || [first_events.active_on(), second_events.active_on()];
        wait_for("each consumer active on two partitions", heard, |heard| *heard == expected);
        send_each(&producer(&client, &topic).await, &numbered(40..60)).await;
        for (consumer, active) in [&first, &second].into_iter().zip(&expected) {
            assert_eq!(read(consumer, 10).await, *active, "{}", consumer.consumer_name());
            assert_quiet(consumer, Duration::from_millis(500)).await;
        }
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerShared`: two Shared consumers of a partitioned topic get each message once between them, each a
/// share.
fn shared_consumers_share_the_messages_of_every_partition(env: &Env) {
    let topic = topic(env, "shared-partitioned", 3);
    block_on(async {
        let client = client().await;
        let mut consumers = Vec::new();
        for _ in 0..2 {
            consumers.push(consumer(&client, &topic).subscription_type(Shared).subscribe().await.unwrap());
        }
        send_each(&producer(&client, &topic).await, &numbered(0..10)).await;
        let (mut received, mut shares) = (BTreeSet::new(), [0; 2]);
        for (at, message) in receive_from(&consumers, 10).await {
            assert!(received.insert(message.value().unwrap()), "{message:?} came twice");
            consumers[at].acknowledge(message.id()).await.unwrap();
            shares[at] += 1;
        }
        assert_eq!(received, numbered(0..10).into_iter().collect());
        assert!(shares.iter().all(|&share| share > 0), "shares: {shares:?}");
        for consumer in &consumers {
            assert_quiet(consumer, Duration::from_millis(500)).await;
        }
        for partition in partitions(&topic, 3) {
            wait_for_backlog(env, &partition, 0);
        }
        client.close().await.unwrap();
    });
}

/// Routes each message to the partition its key names.
struct ByKey;

impl MessageRouter for ByKey {
    fn choose_partition(&self, message: &RoutedMessage<'_>, _: u32) -> u32 {
        message.key().and_then(|key| key.parse().ok()).expect("a partition's index as the key")
    }
}

/// Go `TestConsumerAddTopicPartitions`: once a topic of three partitions has ten, a producer that has looked the count
/// up again sends a message to each, by the partition each message's key names, and a consumer subscribed since reads
/// one message from each.
fn a_consumer_reads_the_partitions_a_producer_routes_to_once_added(env: &Env) {
    let topic = topic(env, "routed", 3);
    block_on(async {
        let client = client().await;
        let producer = client.new_producer(Schema::string()).topic(&topic).enable_batching(false).message_router(ByKey);
        let producer = producer.auto_update_partitions_interval(Duration::from_secs(1)).create().await.unwrap();
        env.admin(&["topics", "update-partitioned-topic", "-p", "10", &topic]);
        let consumer = consumer(&client, &topic).subscribe().await.unwrap();
        let send =
            async |i: usize| producer.new_message().key(i.to_string()).value(format!("my-message-{i}")).send().await;
        // A message for partition 9 is refused until the producer has looked the count up again.
        let deadline = Instant::now() + Duration::from_secs(30);
        while let Err(error) = send(9).await {
            assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error}");
            assert!(Instant::now() < deadline, "the producer still routes to three partitions");
            std::thread::sleep(Duration::from_millis(100));
        }
        for i in 0..9 {
            send(i).await.unwrap();
        }
        let messages = receive_messages(&consumer, 10).await;
        let read: BTreeMap<i32, usize> =
            messages.iter().map(|message| (partition(message.id()), index(&message.value().unwrap()))).collect();
        assert_eq!(read, (0..10).zip(0..10).collect());
        client.close().await.unwrap();
    });
}

/// Java `UnAcknowledgedMessagesTimeoutTest.testSharedSingleAckedPartitionedTopic`, and
/// `testFailoverSingleAckedPartitionedTopic`, whose consumers are Shared too: of two Shared consumers of a partitioned
/// topic, the first acknowledges nothing it gets, and the second everything. Once the ack timeout passes, what the
/// first left comes again, to either, and now the first acknowledges what it gets, and the second nothing; once it
/// passes again, what the second left comes back once more, and both acknowledge it, until each message is
/// acknowledged once. With receiver queues of a hundred messages, and of seven.
fn the_ack_timeout_brings_back_what_a_shared_consumer_left_on_every_partition(env: &Env) {
    for (count, queue) in [(20, 100), (10, 7)] {
        let topic = topic(env, "ack-timeout-shared", 3);
        block_on(async {
            let client = client().await;
            let subscribe = async |name: &str| {
                let shared = consumer(&client, &topic).subscription_type(Shared).consumer_name(name);
                let shared = shared.receiver_queue_size(queue).ack_timeout(Duration::from_secs(2));
                shared.ack_timeout_tick_time(Duration::from_millis(100)).subscribe().await.unwrap()
            };
            let consumers = [subscribe("Consumer-1").await, subscribe("Consumer-2").await];
            send_each(&producer(&client, &topic).await, &numbered(0..count)).await;
            let (mut acknowledged, mut coming) = (BTreeSet::new(), count);
            // Which consumers acknowledge what they get, as soon as they get it, in each round.
            for (round, acks) in [[false, true], [true, false], [true, true]].into_iter().enumerate() {
                let mut received = 0;
                while received < coming {
                    for (at, message) in receive_from(&consumers, 1).await {
                        received += 1;
                        if acks[at] {
                            consumers[at].acknowledge(message.id()).await.unwrap();
                            assert!(acknowledged.insert(message.value().unwrap()), "{message:?} came again");
                        }
                    }
                }
                // Counted from the acks: a message left can come twice in a round longer than the ack timeout.
                coming = count - acknowledged.len();
                // The first consumer gets its share, so that the check means something.
                assert!(round > 0 || coming > 0, "queues of {queue}: the first consumer got nothing");
            }
            assert_eq!(acknowledged, numbered(0..count).into_iter().collect(), "queues of {queue}");
            for consumer in &consumers {
                assert_quiet(consumer, Duration::from_millis(2500)).await;
            }
            for partition in partitions(&topic, 3) {
                wait_for_backlog(env, &partition, 0);
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `MessageRedeliveryTest.testMultiConsumerRedeliveryAddEpoch`: each time a Failover consumer of five partitions
/// asks for everything it hasn't acknowledged again, every message comes once more, in order on each partition, and
/// nothing else, batched or not.
fn a_redelivery_brings_every_message_once_more_from_every_partition(env: &Env) {
    for batching in [false, true] {
        let topic = topic(env, "redelivery-epoch", 5);
        block_on(async {
            let client = client().await;
            let consumer = consumer(&client, &topic).subscription_type(Failover).subscribe().await.unwrap();
            let producer = client.new_producer(Schema::string()).topic(&topic).enable_batching(batching);
            send_each(&producer.create().await.unwrap(), &numbered(0..50)).await;
            for round in 0..3 {
                let what = format!("batching: {batching}, round {round}");
                if round > 0 {
                    consumer.redeliver_unacknowledged_messages().unwrap();
                }
                let mut by_partition: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
                for message in receive_messages(&consumer, 50).await {
                    let i = index(&message.value().unwrap());
                    by_partition.entry(partition(message.id())).or_default().push(i);
                }
                assert!(by_partition.values().all(|indexes| indexes.is_sorted()), "{what}: {by_partition:?}");
                let read: BTreeSet<usize> = by_partition.values().flatten().copied().collect();
                assert_eq!(read, (0..50).collect(), "{what}");
                assert_quiet(&consumer, Duration::from_secs(1)).await;
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `NegativeAcksTest.testFailoverConsumerBatchCumulateAck`: once a Failover consumer of a partitioned topic has
/// acknowledged the first message of a batch cumulatively, and asked for everything not acknowledged again, the
/// batch's other nine messages come, and not the first, whether the broker keeps the acks of a batch's messages or
/// not: one that doesn't delivers the whole batch, and the consumer drops the first.
fn a_cumulative_ack_within_a_batch_holds_through_a_redelivery(env: &Env) {
    let topic = topic(env, "cumulative-redelivery", 2);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_type(Failover).receiver_queue_size(10);
        let consumer = consumer.acknowledgment_group_time(Duration::from_millis(100)).subscribe().await.unwrap();
        let ids = send_batch(&client, &topic, &numbered(0..10)).await;
        let first = next(&consumer).await;
        assert_eq!(first.value().unwrap(), "my-message-0");
        consumer.acknowledge_cumulative(first.id()).await.unwrap();
        // Past the ack group time: the ack is out.
        std::thread::sleep(Duration::from_millis(500));
        consumer.redeliver_unacknowledged_messages().unwrap();
        let rest = receive_messages(&consumer, 9).await;
        assert_eq!(values(&rest), numbered(1..10));
        assert_quiet(&consumer, Duration::from_secs(1)).await;
        consumer.acknowledge_cumulative(rest[8].id()).await.unwrap();
        wait_for_backlog(env, &format!("{topic}-partition-{}", partition(&ids[0])), 0);
        client.close().await.unwrap();
    });
}

/// Java `KeySharedSubscriptionTest.testCustomStickyRange`: on a topic of four partitions, a `Key_Shared` consumer with
/// sticky ranges reads the messages whose key's hash its ranges hold, from every partition; once it is gone, without
/// acknowledging them, a consumer with the other ranges reads the rest.
fn sticky_ranges_take_their_keys_on_every_partition(env: &Env) {
    let topic = topic(env, "sticky-partitioned", 4);
    let ranges = [[0..=9_999, 20_000..=29_999, 40_000..=49_999], [10_000..=19_999, 30_000..=39_999, 50_000..=65_535]];
    block_on(async {
        let client = client().await;
        let producer = producer(&client, &topic).await;
        let mut sent_to = BTreeSet::new();
        for i in 0..100 {
            let message = producer.new_message().key(i.to_string()).value(format!("my-message-{i}"));
            sent_to.insert(partition(&message.send().await.unwrap()));
        }
        // Every partition takes keys, so that the check means something.
        assert_eq!(sent_to, BTreeSet::from([0, 1, 2, 3]));
        for ranges in ranges {
            let holds = |i: &usize| ranges.iter().any(|range| range.contains(&sticky_hash(i.to_string().as_bytes())));
            let mine: BTreeSet<String> = (0..100).filter(holds).map(|i| format!("my-message-{i}")).collect();
            let policy = KeySharedPolicy::sticky_hash_range(ranges);
            let sticky = consumer(&client, &topic).subscription_type(KeyShared).subscription_initial_position(Earliest);
            let sticky = sticky.key_shared_policy(policy).subscribe().await.unwrap();
            let read: BTreeSet<String> = values(&receive_messages(&sticky, mine.len()).await).into_iter().collect();
            assert_eq!(read, mine);
            assert_quiet(&sticky, Duration::from_secs(1)).await;
            sticky.close().await.unwrap();
        }
        client.close().await.unwrap();
    });
}
