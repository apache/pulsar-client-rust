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
//! A consumer of a partitioned topic against real brokers: Go's `TestPartitionTopicsConsumerPubSub`, and Java's
//! `PersistentFailoverE2ETest`, `PartitionedProducerConsumerTest` and `SubscriptionSeekTest` on partitioned topics.

use super::*;
use apache_pulsar_classic::SubscriptionInitialPosition::Earliest;
use apache_pulsar_classic::SubscriptionType::Failover;

pub(super) const TESTS: &[Test] = &[
    ("a_consumer_reads_every_partition", a_consumer_reads_every_partition),
    ("failover_makes_a_consumer_active_on_each_partition", failover_makes_a_consumer_active_on_each_partition),
    ("the_consumer_follows_partitions_added_later", the_consumer_follows_partitions_added_later),
    (
        "a_seek_by_time_and_an_unsubscribe_act_on_every_partition",
        a_seek_by_time_and_an_unsubscribe_act_on_every_partition,
    ),
];

/// The names of the `count` partitions of `topic`.
fn partitions(topic: &str, count: u32) -> Vec<String> {
    (0..count).map(|partition| format!("{topic}-partition-{partition}")).collect()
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

/// Java `SubscriptionSeekTest.testSeekTimeOnPartitionedTopic`, and Go `TestConsumerSeekByTimeOnPartitionedTopic`: on a
/// partitioned topic, a seek to a time moves the subscription on every partition, past every message and back before
/// them, as the backlogs show. Then an unsubscribe removes the subscription from every partition, as Java's
/// `MultiTopicsConsumerImpl` does.
fn a_seek_by_time_and_an_unsubscribe_act_on_every_partition(env: &Env) {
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
