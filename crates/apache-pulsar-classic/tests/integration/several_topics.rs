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

//! A consumer of several topics against real brokers: Java's `TopicsConsumerImplTest`, `MultiTopicsConsumerTest`,
//! `ConsumerAckListTest`, `SubscriptionSeekTest`, `ConsumerQueuePermitCompatibilityTest` and `SchemaTest`, and Go's
//! `consumer_multitopic_test.go`.

use super::*;
use apache_pulsar_classic::SubscriptionType::{Failover, Shared};
use apache_pulsar_classic::{GenericValue, KeyValue};

pub(super) const TESTS: &[Test] = &[
    ("a_consumer_reads_topics_of_every_kind", a_consumer_reads_topics_of_every_kind),
    ("each_of_several_topics_keeps_its_order", each_of_several_topics_keeps_its_order),
    ("a_list_of_acks_goes_to_its_messages_topics", a_list_of_acks_goes_to_its_messages_topics),
    (
        "the_ack_timeout_brings_back_what_is_left_on_each_of_several_topics",
        the_ack_timeout_brings_back_what_is_left_on_each_of_several_topics,
    ),
    ("seeks_and_last_message_ids_cover_several_topics", seeks_and_last_message_ids_cover_several_topics),
    (
        "a_topic_that_refuses_the_consumer_fails_the_subscribe_on_several",
        a_topic_that_refuses_the_consumer_fails_the_subscribe_on_several,
    ),
    ("failover_spreads_the_topics_over_its_consumers", failover_spreads_the_topics_over_its_consumers),
    (
        "the_consumer_follows_the_partitions_added_to_each_topic",
        the_consumer_follows_the_partitions_added_to_each_topic,
    ),
    ("a_topic_left_without_partitions_leaves_the_others", a_topic_left_without_partitions_leaves_the_others),
    ("each_topics_messages_read_with_its_own_schemas", each_topics_messages_read_with_its_own_schemas),
];

/// A namespace of its own, beside `public/default`.
pub(super) fn namespace(env: &Env, name: &str) -> String {
    let namespace = format!("public/{}", unique(name));
    env.admin(&["namespaces", "create", &namespace]);
    namespace
}

/// The messages' values, by topic, each topic's in the order that they came.
pub(super) fn by_topic(messages: &[Message<String>]) -> BTreeMap<String, Vec<String>> {
    let mut by_topic: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for message in messages {
        by_topic.entry(message.topic().to_string()).or_default().push(message.value().unwrap());
    }
    by_topic
}

/// Java `TopicsConsumerImplTest.testDifferentTopicsNameSubscribe`, `multiTopicsInDifferentNameSpace` and
/// `testSyncProducerAndConsumer`, `TopicFromMessageTest.testMultiTopicConsumerNoBatchShortName`, and Go
/// `TestMultiTopicConsumerReceive` and `TestMultiTopicConsumerUnsubscribe`: one consumer reads what Java v4 producers
/// send to a topic, given by its short name, to a partitioned one, to one of another namespace, and to one that isn't
/// persistent: each message at the id of the producer's receipt, and naming its topic in full. Its acks reach each
/// topic, and its unsubscribe removes the subscription from each.
fn a_consumer_reads_topics_of_every_kind(env: &Env) {
    let (plain, partitioned) = (topic(env, "several", 0), topic(env, "several-partitioned", 3));
    let elsewhere = format!("persistent://{}/orders", namespace(env, "several"));
    let unkept = format!("non-persistent://public/default/{}", unique("several"));
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, plain.strip_prefix("persistent://public/default/").unwrap());
        let consumer = consumer.topics([&partitioned, &elsewhere]).topic(&unkept).subscription_type(Shared);
        let consumer = consumer.subscribe().await.unwrap();
        assert!(consumer.topic().starts_with("MultiTopicsConsumer-"), "{}", consumer.topic());
        for (topic, count) in [(&plain, 0), (&partitioned, 3), (&elsewhere, 0), (&unkept, 0)] {
            let produced = env.produce(topic, 9, &[]);
            let mut indexes = BTreeSet::new();
            for message in receive_messages(&consumer, 9).await {
                let (id, i) = (message.id(), index(&message.value().unwrap()));
                assert_eq!((id.to_bytes(), id.to_string()), (produced[i].id.clone(), produced[i].id_text.clone()));
                assert!(partitions(topic, count).iter().any(|topic| topic == message.topic()), "{message:?}");
                assert_eq!(id.topic(), Some(message.topic()));
                indexes.insert(i);
                consumer.acknowledge(id).await.unwrap();
            }
            assert_eq!(indexes, (0..9).collect(), "{topic}");
        }
        let kept = [partitions(&plain, 0), partitions(&partitioned, 3), partitions(&elsewhere, 0)].concat();
        for topic in &kept {
            wait_for_backlog(env, topic, 0);
        }
        consumer.unsubscribe().await.unwrap();
        for topic in kept.iter().chain([&unkept]) {
            let subscriptions = &env.stats(topic)["subscriptions"];
            assert!(subscriptions.as_object().is_some_and(|subscriptions| subscriptions.is_empty()), "{topic}");
        }
        assert_eq!(consumer.unsubscribe().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        client.close().await.unwrap();
    });
}

/// Java `MultiTopicsConsumerTest.testShouldMaintainOrderForIndividualTopicInMultiTopicsConsumer`: a consumer of a topic
/// and of a partitioned one gets the messages of each, and of each partition, in the order they were sent, while all
/// are sent at once, in batches. Java's sends ten times as many to each.
fn each_of_several_topics_keeps_its_order(env: &Env) {
    const COUNT: usize = 10_000;
    let (plain, partitioned) = (topic(env, "ordered", 0), topic(env, "ordered-partitioned", 2));
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &plain).topic(&partitioned).subscribe().await.unwrap();
        let topics = [partitions(&plain, 0), partitions(&partitioned, 2)].concat();
        let sends = topics.iter().map(async |topic| {
            let producer = client.new_producer(Schema::string()).topic(topic).create().await.unwrap();
            let ids = join_all(numbered(0..COUNT).into_iter().map(|value| producer.send(value))).await;
            assert!(ids.iter().all(Result::is_ok));
        });
        let receive = async {
            let mut nexts: BTreeMap<String, usize> = BTreeMap::new();
            for _ in 0..COUNT * topics.len() {
                let message = next(&consumer).await;
                let expected = nexts.entry(message.topic().to_string()).or_default();
                assert_eq!(index(&message.value().unwrap()), *expected, "{message:?}");
                *expected += 1;
                consumer.acknowledge(message.id()).await.unwrap();
            }
            nexts
        };
        let (_, nexts) = futures::join!(join_all(sends), receive);
        assert_eq!(nexts, topics.iter().map(|topic| (topic.clone(), COUNT)).collect());
        client.close().await.unwrap();
    });
}

/// Go `TestMultiTopicAckIDList`, and Java `ConsumerAckListTest.testAckMessageInAnotherTopic`: a list of acks
/// acknowledges the messages of two topics, and the next consumer gets the others. A list with a message of a third
/// topic is refused, and acknowledges nothing.
fn a_list_of_acks_goes_to_its_messages_topics(env: &Env) {
    let [first, second, third] = ["list-1", "list-2", "list-3"].map(|name| topic(env, name, 0));
    block_on(async {
        let client = client().await;
        let both = || consumer(&client, &first).topic(&second).subscription_type(Shared);
        let consumer = both().subscribe().await.unwrap();
        let every = both().topic(&third).subscription_name("every").subscribe().await.unwrap();
        for (topic, count) in [(&first, 3), (&second, 2), (&third, 1)] {
            send_each(&producer(&client, topic).await, &numbered(0..count)).await;
        }
        let messages = receive_messages(&consumer, 5).await;
        let expected = [(first.clone(), numbered(0..3)), (second.clone(), numbered(0..2))];
        assert_eq!(by_topic(&messages), expected.into());
        let id = |topic: &str, i: usize| {
            let found =
                messages.iter().find(|message| message.topic() == topic && index(&message.value().unwrap()) == i);
            found.unwrap().id().clone()
        };
        consumer.acknowledge_list(&[id(&first, 0), id(&first, 2), id(&second, 1)]).await.unwrap();
        let of_third = receive_messages(&every, 6).await.into_iter().find(|message| message.topic() == third).unwrap();
        let refused = consumer.acknowledge_list(&[id(&first, 1), of_third.id().clone()]).await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::InvalidConfiguration);
        assert!(refused.to_string().contains(&third), "{refused}");
        consumer.close().await.unwrap();
        let next = both().subscribe().await.unwrap();
        let expected = [(first.clone(), numbered(1..2)), (second.clone(), numbered(0..1))];
        assert_eq!(by_topic(&receive_messages(&next, 2).await), expected.into());
        assert_quiet(&next, Duration::from_millis(500)).await;
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testConsumerUnackedRedelivery`: of a topic and two partitioned ones, the messages not
/// acknowledged before the ack timeout come again, from each, and those acknowledged don't.
fn the_ack_timeout_brings_back_what_is_left_on_each_of_several_topics(env: &Env) {
    let topics = [topic(env, "unacked-1", 0), topic(env, "unacked-2", 2), topic(env, "unacked-3", 3)];
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topics[0]).topics(&topics[1..]).subscription_type(Shared);
        let consumer = consumer.receiver_queue_size(4).ack_timeout(Duration::from_secs(2));
        let consumer = consumer.ack_timeout_tick_time(Duration::from_millis(200)).subscribe().await.unwrap();
        let send = async |range: Range<usize>| {
            for topic in &topics {
                send_each(&producer(&client, topic).await, &numbered(range.clone())).await;
            }
        };
        let of = |messages: &[Message<String>]| -> BTreeSet<(String, MessageId)> {
            messages.iter().map(|message| (message.topic().to_string(), message.id().clone())).collect()
        };
        send(0..10).await;
        let left = of(&receive_messages(&consumer, 30).await);
        assert_eq!(left.len(), 30);
        let again = receive_messages(&consumer, 30).await;
        assert_eq!(of(&again), left);
        for message in &again {
            assert!(message.redelivery_count() > 0, "{message:?}");
            consumer.acknowledge(message.id()).await.unwrap();
        }
        send(10..20).await;
        for message in receive_messages(&consumer, 30).await {
            assert!(index(&message.value().unwrap()) >= 10, "{message:?} came again");
            consumer.acknowledge(message.id()).await.unwrap();
        }
        assert_quiet(&consumer, Duration::from_secs(3)).await;
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testGetLastMessageId`, `testSeekToNewerPosition`, and Go
/// `TestMultiTopicGetLastMessageIDs`: each topic and each partition has its last message id, in the order that the
/// topics were given. Java `SubscriptionSeekTest.testSeekByFunctionAndMultiTopic`, with a seek on each in place of a
/// function: a consumer whose start is inclusive, sought to each one's last message, receives them. A seek to a time
/// moves the subscription on them all, and one to the earliest position too. Master's Java
/// `ConsumerQueuePermitCompatibilityTest.testMultiTopicInitialPermitsReconnectAndSeek`: after each topic is unloaded,
/// the consumer, whose receiver queue is small, goes on.
fn seeks_and_last_message_ids_cover_several_topics(env: &Env) {
    let topics = [topic(env, "sought-1", 0), topic(env, "sought-2", 2), topic(env, "sought-3", 3)];
    let every = [partitions(&topics[0], 0), partitions(&topics[1], 2), partitions(&topics[2], 3)].concat();
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topics[0]).topics(&topics[1..]).receiver_queue_size(2);
        let consumer = consumer.start_message_id_inclusive().subscribe().await.unwrap();
        // Round robin, a message at a time: 30, 15 and 10 for each partition.
        let send = async |range: Range<usize>| {
            for topic in &topics {
                send_each(&producer(&client, topic).await, &numbered(range.clone())).await;
            }
        };
        let received = async |count: usize| {
            let received = by_topic(&receive_messages(&consumer, count).await);
            assert_quiet(&consumer, Duration::from_millis(500)).await;
            received
        };
        send(0..30).await;
        let first = received(90).await;
        assert_eq!(first.keys().collect::<BTreeSet<_>>(), every.iter().collect());
        let last = consumer.last_message_ids().await.unwrap();
        assert_eq!(last.iter().map(|id| id.topic().unwrap()).collect::<Vec<_>>(), every);
        let entries: Vec<String> = last.iter().map(|id| entry(id).split_once(':').unwrap().1.to_string()).collect();
        assert_eq!(entries, ["29", "14", "14", "9", "9", "9"]);

        for id in &last {
            consumer.seek(id).await.unwrap();
        }
        let lasts: BTreeMap<String, Vec<String>> =
            first.iter().map(|(topic, values)| (topic.clone(), values[values.len() - 1..].to_vec())).collect();
        assert_eq!(received(6).await, lasts);

        for topic in &topics {
            env.admin(&["topics", "unload", topic]);
        }
        // Nothing was acknowledged: what the last seek left comes again, then what is sent since.
        assert_eq!(received(6).await, lasts);
        std::thread::sleep(Duration::from_millis(10));
        let since = SystemTime::now();
        send(30..60).await;
        let second = received(90).await;
        consumer.seek_by_time(since).await.unwrap();
        assert_eq!(received(90).await, second);
        consumer.seek(&MessageId::earliest()).await.unwrap();
        let all = first.iter().map(|(topic, values)| (topic.clone(), [&values[..], &second[topic]].concat()));
        assert_eq!(received(180).await, all.collect());
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testExclusiveSubscribe`, and `MultiTopicsConsumerTest.testSubscriptionNotFound`: a
/// subscribe on several topics fails if the broker refuses one, as those whose Exclusive subscription has a consumer,
/// or that aren't to have the subscription created. The error names the topic, as Java's and Go's do. No consumer is
/// left on the others, whose subscriptions stay.
fn a_topic_that_refuses_the_consumer_fails_the_subscribe_on_several(env: &Env) {
    let (plain, partitioned) = (topic(env, "refused", 0), topic(env, "refused-partitioned", 3));
    let namespace = namespace(env, "no-subscriptions");
    // Without `--enable`, it turns it off.
    env.admin(&["namespaces", "set-auto-subscription-creation", &namespace]);
    block_on(async {
        let client = client().await;
        let _first = consumer(&client, &partitioned).subscribe().await.unwrap();
        let refused = consumer(&client, &plain).topics(partitions(&partitioned, 3)).subscribe().await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ConsumerBusy);
        let message = refused.to_string();
        assert!(message.contains("Exclusive consumer is already connected"), "{message}");
        assert!(message.contains(&format!("{partitioned}-partition-")), "{message}");
        assert!(env.stats(&plain)["subscriptions"][SUBSCRIPTION].is_object(), "the subscription is gone");
        assert_eq!(consumer_count(env, &plain), 0);

        let [a, b] = ["a", "b"].map(|name| format!("persistent://{namespace}/{name}"));
        for builder in [consumer(&client, &a), consumer(&client, &a).topic(&b)] {
            let refused = builder.subscribe().await.unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::NotFound, "{refused}");
            assert!(refused.to_string().contains(&format!("persistent://{namespace}/")), "{refused}");
        }
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testTopicsDistribution`: ten Failover consumers of the same hundred topics each become
/// active on some of them, and each topic has one active consumer. The topics and the consumers have Java's names,
/// which the broker picks by.
fn failover_spreads_the_topics_over_its_consumers(_env: &Env) {
    let topics: Vec<String> =
        (0..100).map(|i| format!("persistent://public/default/topics-distribution-{i}")).collect();
    block_on(async {
        let client = client().await;
        let mut consumers = Vec::new();
        for i in 0..10 {
            let events = Events::default();
            let failover = client.new_consumer(Schema::string()).topics(&topics).subscription_name(SUBSCRIPTION);
            let failover = failover.subscription_type(Failover).consumer_name(format!("consumer-{i}"));
            let consumer = failover.consumer_event_listener(events.clone()).subscribe().await.unwrap();
            consumers.push((consumer, events));
        }
        let shares =
            || -> Vec<BTreeSet<String>> { consumers.iter().map(|(_, events)| events.active_topics()).collect() };
        wait_for("each topic with one active consumer, and each consumer active on some", shares, |shares| {
            shares.iter().all(|share| !share.is_empty())
                && shares.iter().map(BTreeSet::len).sum::<usize>() == topics.len()
                && shares.iter().flatten().collect::<BTreeSet<_>>().len() == topics.len()
        });
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testTopicAutoUpdatePartitions`: a consumer of two partitioned topics subscribes on the
/// partition added to each, and gets its messages.
fn the_consumer_follows_the_partitions_added_to_each_topic(env: &Env) {
    let topics = [topic(env, "grown-1", 2), topic(env, "grown-2", 2)];
    let added = topics.each_ref().map(|topic| format!("{topic}-partition-2"));
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topics[0]).topic(&topics[1]).subscription_type(Shared);
        let consumer = consumer.auto_update_partitions_interval(Duration::from_secs(1)).subscribe().await.unwrap();
        for topic in &topics {
            env.admin(&["topics", "update-partitioned-topic", "-p", "3", topic]);
        }
        for topic in &added {
            wait_for("the consumer on the partition added", || consumer_count(env, topic), |count| *count == 1);
            send_each(&producer(&client, topic).await, &numbered(0..6)).await;
        }
        let received = by_topic(&receive_messages(&consumer, 12).await);
        assert_eq!(received, added.map(|topic| (topic, numbered(0..6))).into());
        client.close().await.unwrap();
    });
}

/// A partitioned topic deleted, then created again without partitions, leaves the consumer, whose lookup finds none: it
/// has no consumer on the partitions any more, and goes on with its other topic.
fn a_topic_left_without_partitions_leaves_the_others(env: &Env) {
    let (plain, partitioned) = (topic(env, "stays", 0), topic(env, "goes", 2));
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &plain).topic(&partitioned).subscription_type(Shared);
        let consumer = consumer.auto_update_partitions_interval(Duration::from_secs(1)).subscribe().await.unwrap();
        assert_eq!(consumer.last_message_ids().await.unwrap().len(), 3);
        env.admin(&["topics", "delete-partitioned-topic", "-f", &partitioned]);
        env.admin(&["topics", "create", &partitioned]);
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match consumer.last_message_ids().await {
                Ok(ids) if ids.len() == 1 => break assert_eq!(ids[0].topic(), Some(plain.as_str())),
                other => assert!(Instant::now() < deadline, "still on the partitions after 30 seconds: {other:?}"),
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        send_each(&producer(&client, &plain).await, &numbered(0..3)).await;
        assert_eq!(values(&receive_messages(&consumer, 3).await), numbered(0..3));
        client.close().await.unwrap();
    });
}

/// Java `SchemaTest.testMultiTopicSetSchemaProvider` and `testMultiTopicSetSchemaProviderWithKeyValue`, with generic
/// records: each message reads with the schema that its own topic has for its version. The first schema of each of the
/// topics is version 0, and they differ.
fn each_topics_messages_read_with_its_own_schemas(env: &Env) {
    let [text, number, pair] = [("text", 0), ("number", 0), ("pair", 2)].map(|(name, count)| topic(env, name, count));
    block_on(async {
        let client = client().await;
        let consumer = client.new_consumer(Schema::auto_consume()).topics([&text, &number, &pair]);
        let consumer = consumer.subscription_name(SUBSCRIPTION).subscribe().await.unwrap();
        let texts = client.new_producer(Schema::string()).topic(&text).create().await.unwrap();
        let numbers = client.new_producer(Schema::int32()).topic(&number).create().await.unwrap();
        let pairs = Schema::key_value(Schema::string(), Schema::int32());
        let pairs = client.new_producer(pairs).topic(&pair).enable_batching(false).create().await.unwrap();
        for i in 0..4 {
            texts.send(format!("text-{i}")).await.unwrap();
            numbers.send(i).await.unwrap();
            pairs.send(KeyValue { key: format!("key-{i}"), value: i }).await.unwrap();
        }
        let mut read: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for _ in 0..12 {
            let message = consumer.receive_timeout(Duration::from_secs(30)).await.unwrap().expect("a message");
            let (topic, value) = match message.value().unwrap().into_value() {
                GenericValue::String(value) => (&text, value),
                GenericValue::Int32(value) => (&number, value.to_string()),
                GenericValue::KeyValue(pair_of) => match *pair_of {
                    KeyValue { key: GenericValue::String(key), value: GenericValue::Int32(value) } => {
                        (&pair, format!("{key}: {value}"))
                    }
                    other => panic!("not a pair of a string and a number: {other:?}"),
                },
                other => panic!("no topic has {other:?}"),
            };
            assert!(message.topic().starts_with(topic.as_str()), "{topic}'s value came from {}", message.topic());
            read.entry(topic).or_default().push(value);
        }
        read.values_mut().for_each(|values| values.sort());
        let expected = [
            (text.as_str(), (0..4).map(|i| format!("text-{i}")).collect()),
            (&number, (0..4).map(|i| i.to_string()).collect()),
            (&pair, (0..4).map(|i| format!("key-{i}: {i}")).collect::<Vec<_>>()),
        ];
        assert_eq!(read, expected.into());
        client.close().await.unwrap();
    });
}
