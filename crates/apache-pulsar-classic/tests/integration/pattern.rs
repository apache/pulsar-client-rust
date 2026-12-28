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

//! A consumer of the topics that match a pattern, against real brokers: Java's `PatternTopicsConsumerImplTest`,
//! `PatternMultiTopicsConsumerTest`, `TopicGCTest`, `NonPersistentTopicE2ETest`, `MultiTopicsConsumerTest` and
//! `SchemaTest`, and Go's `consumer_regex_test.go` and `consumer_multitopic_test.go`; and the broker's watch on those
//! topics, which Java's `TopicsConsumerImplTest` checks too. Each test has a namespace of its own, where its pattern
//! finds no other test's topics.

use super::several_topics::{by_topic, namespace};
use super::*;
use apache_pulsar_classic::RegexSubscriptionMode::{AllTopics, NonPersistentOnly, PersistentOnly};
use apache_pulsar_classic::SubscriptionInitialPosition::Earliest;
use apache_pulsar_classic::SubscriptionType::{Exclusive, Failover, Shared};
use apache_pulsar_classic::{GenericRecord, GenericValue};

pub(super) const TESTS: &[Test] = &[
    ("a_pattern_takes_the_topics_of_its_mode", a_pattern_takes_the_topics_of_its_mode),
    ("a_pattern_finds_the_topics_that_come_later", a_pattern_finds_the_topics_that_come_later),
    ("a_deleted_topic_leaves_the_pattern_and_stays_deleted", a_deleted_topic_leaves_the_pattern_and_stays_deleted),
    (
        "a_topic_that_refuses_the_consumer_fails_the_subscribe_on_a_pattern",
        a_topic_that_refuses_the_consumer_fails_the_subscribe_on_a_pattern,
    ),
    ("a_pattern_keeps_the_partitions_beside_one_that_is_gone", a_pattern_keeps_the_partitions_beside_one_that_is_gone),
    ("a_pattern_takes_two_hundred_topics_at_once", a_pattern_takes_two_hundred_topics_at_once),
    ("a_patterns_acks_go_to_their_messages_topics", a_patterns_acks_go_to_their_messages_topics),
    ("a_pattern_is_told_of_the_topics_that_come", a_pattern_is_told_of_the_topics_that_come),
    ("a_pattern_is_told_of_the_partitions_that_come_and_go", a_pattern_is_told_of_the_partitions_that_come_and_go),
];

/// A Shared string consumer of [`SUBSCRIPTION`] on the topics that match `pattern`, which it looks for every second.
fn matching(client: &PulsarClient, pattern: &str) -> ConsumerBuilder<String> {
    let consumer = client.new_consumer(Schema::string()).topics_pattern(pattern).subscription_name(SUBSCRIPTION);
    consumer.subscription_type(Shared).pattern_auto_discovery_period(Duration::from_secs(1))
}

/// [`matching`], for only the broker's watch to tell the consumer of a topic, as Java's tests have it: it looks for
/// the topics every 1,000 minutes.
fn watching(client: &PulsarClient, pattern: &str) -> ConsumerBuilder<String> {
    matching(client, pattern).pattern_auto_discovery_period(Duration::from_secs(60_000))
}

/// What the broker's admin API answers to `method` for `topic`, or a namespace's topics, at `what`, with `body`. With
/// `curl`, as [`Env::stats`], and for each of the topics that a `[0-9]` in the name stands for.
fn request(env: &Env, method: &str, topic: &str, what: &str, body: &str) -> String {
    let url = format!("http://localhost:8080/admin/v2/{}{what}", topic.replacen("://", "/", 1));
    env.exec(&["curl", "-sSf", "-X", method, "-H", "Content-Type: application/json", "-d", body, &url])
}

/// The persistent topics that `namespace` has, each partition by its own name, those of the system's included.
fn topics_in(env: &Env, namespace: &str) -> BTreeSet<String> {
    let topics = request(env, "GET", &format!("persistent://{namespace}"), "?includeSystemTopic=true", "");
    serde_json::from_str(&topics).unwrap()
}

/// The topics that `consumer` is on, each partition by its own name, as its last message ids name them.
async fn topics_of(consumer: &Consumer<String>) -> BTreeSet<String> {
    let last = consumer.last_message_ids().await.unwrap();
    last.iter().map(|id| id.topic().unwrap().to_string()).collect()
}

/// Waits for `consumer` to be on `topics`, and on no other, for up to 30 seconds.
async fn wait_for_topics(consumer: &Consumer<String>, topics: &[String]) {
    is_on(consumer, topics, Duration::from_secs(30)).await.unwrap();
}

/// Whether `consumer` comes to be on `topics`, and on no other, within `limit`, or what it is on.
async fn is_on(consumer: &Consumer<String>, topics: &[String], limit: Duration) -> Result<(), String> {
    let expected: BTreeSet<&str> = topics.iter().map(String::as_str).collect();
    let deadline = Instant::now() + limit;
    loop {
        // It has no last message id of a topic that is going.
        let last = consumer.last_message_ids().await;
        match &last {
            Ok(last) if last.iter().map(|id| id.topic().unwrap()).collect::<BTreeSet<_>>() == expected => return Ok(()),
            other if Instant::now() > deadline => {
                return Err(format!("not on {expected:?} after {limit:?}: {other:?}"));
            }
            _ => std::thread::sleep(Duration::from_millis(100)),
        }
    }
}

/// Creates `topic`, of `count` partitions, or not partitioned for 0, for the broker to tell `consumer` of it. Neither
/// 4.0.14 nor 5.0.1 has apache/pulsar#27525, without which a broker can miss a topic that comes just as the watch
/// starts: it tells of it once it is created again. From then on, it misses none.
async fn create_and_tell(env: &Env, consumer: &Consumer<String>, topic: &str, count: u32) {
    let (what, body) = if count == 0 { ("", "{}".into()) } else { ("/partitions", count.to_string()) };
    let topics: Vec<String> = topics_of(consumer).await.into_iter().chain(partitions(topic, count)).collect();
    for last in [false, true] {
        request(env, "PUT", topic, what, &body);
        match is_on(consumer, &topics, Duration::from_secs(10)).await {
            Ok(()) => return,
            Err(error) if last => panic!("{error}"),
            Err(_) => request(env, "DELETE", topic, &format!("{what}?force=true"), ""),
        };
    }
}

/// What Java's `PatternMultiTopicsConsumerTest` checks of `consumer`, on the pattern `topic.*` of `namespace` from the
/// earliest message on: of ten topics that producers create, it gets the ten messages of each, in their order.
async fn check_ten_topics(client: &PulsarClient, consumer: &Consumer<String>, namespace: &str) {
    let mut sent = BTreeMap::new();
    for i in 0..10 {
        let (topic, values) = (format!("persistent://{namespace}/topic-{i}"), numbered(10 * i..10 * (i + 1)));
        send_each(&producer(client, &topic).await, &values).await;
        sent.insert(topic, values);
    }
    assert_eq!(by_topic(&receive_messages(consumer, 100).await), sent);
}

/// Java `PatternTopicsConsumerImplTest` `testBinaryProtoToGetTopicsOfNamespacePersistent`,
/// `testBinaryProtoToGetTopicsOfNamespaceNonPersistent`, `testBinaryProtoToGetTopicsOfNamespaceAll` and
/// `testBinaryProtoSubscribeAllTopicOfNamespace`: of a topic, two partitioned ones and one that isn't persistent, a
/// consumer on a pattern gets the messages of those of its mode, whether the broker evaluates the pattern, as it does
/// up to 50 characters, or leaves that to the client. One that matches the whole namespace takes no system topic.
fn a_pattern_takes_the_topics_of_its_mode(env: &Env) {
    let namespace = namespace(env, "modes");
    let [one, two, three, other] =
        ["topic-1", "topic-2", "topic-3", "other"].map(|n| format!("persistent://{namespace}/{n}"));
    let four = format!("non-persistent://{namespace}/topic-4");
    request(env, "PUT", &two, "/partitions", "2");
    request(env, "PUT", &three, "/partitions", "3");
    let (short, long) = (format!("{namespace}/topic.*"), format!("{namespace}/(topic|a-topic-that-isnt-there)-.*"));
    assert!(short.len() <= 50 && long.len() > 50, "{short} {long}");
    block_on(async {
        let client = client().await;
        let topics = [&one, &two, &three, &four, &other];
        let mut producers = Vec::new();
        for topic in topics {
            producers.push(producer(&client, topic).await);
        }
        let mut consumers = Vec::new();
        for pattern in [&short, &long] {
            for (mode, matching_it) in
                [(PersistentOnly, &topics[..3]), (NonPersistentOnly, &topics[3..4]), (AllTopics, &topics[..4])]
            {
                // The broker drops the messages that the consumer of a topic that isn't persistent has no room for.
                let queue = if mode == PersistentOnly { 4 } else { 1000 };
                let consumer = matching(&client, pattern).subscription_name(format!("{mode:?}-{}", pattern.len()));
                let consumer = consumer.subscription_topics_mode(mode).receiver_queue_size(queue).subscribe().await;
                let consumer = consumer.unwrap();
                consumers.push((consumer, matching_it));
            }
        }
        for producer in &producers {
            send_each(producer, &numbered(0..10)).await;
        }
        for (consumer, matching_it) in &consumers {
            let messages = receive_messages(consumer, 10 * matching_it.len()).await;
            for topic in *matching_it {
                let of_topic = messages.iter().filter(|message| message.topic().starts_with(topic.as_str()));
                let indexes: BTreeSet<usize> = of_topic.map(|message| index(&message.value().unwrap())).collect();
                assert_eq!(indexes, (0..10).collect(), "{topic}");
            }
            assert_quiet(consumer, Duration::from_millis(100)).await;
        }

        let persistent =
            [partitions(&one, 0), partitions(&two, 2), partitions(&three, 3), partitions(&other, 0)].concat();
        let is_system = |topic: &String| topic.contains("/__change_events");
        wait_for("the namespace's system topic", || topics_in(env, &namespace), |topics| topics.iter().any(is_system));
        let whole = matching(&client, &format!("{namespace}/.*")).subscribe().await.unwrap();
        assert_eq!(topics_of(&whole).await, persistent.into_iter().collect());
        client.close().await.unwrap();
    });
}

/// Java `PatternMultiTopicsConsumerTest.testSimple`: a consumer on a pattern that matches nothing yet finds the topics
/// that producers create, and from the earliest message on it gets each one's, in its order. Java
/// `PatternTopicsConsumerImplTest.testAutoSubscribePatternConsumer`: so with a partitioned topic, and, only here, a
/// partition added to it. Java `NonPersistentTopicE2ETest.testPatternTopic`: it finds those that aren't persistent, in
/// the mode of all topics. Java `PatternTopicsConsumerImplTest` `testSubscribePatterBrokerDisable` and
/// `testPreciseRegexpSubscribeDisabledTopicWatcher`: also with a pattern that the broker doesn't evaluate, here as it
/// is too long. Go `TestRegexConsumerDiscover`: the topics of the namespace that don't match, it doesn't take.
fn a_pattern_finds_the_topics_that_come_later(env: &Env) {
    let namespace = namespace(env, "later");
    let topic = |name: &str| format!("persistent://{namespace}/{name}");
    block_on(async {
        let client = client().await;
        let consumer = matching(&client, &topic("topic.*")).subscription_type(Exclusive);
        let consumer = consumer.subscription_initial_position(Earliest).subscribe().await.unwrap();
        let name = topic("single-topic-of-a-name-too-long-for-the-broker");
        let single = matching(&client, &format!("{name}$")).subscribe().await.unwrap();
        let unkept = matching(&client, &format!("{namespace}/unkept.*")).subscription_topics_mode(AllTopics);
        let unkept = unkept.subscribe().await.unwrap();
        assert!(topics_of(&consumer).await.is_empty());

        check_ten_topics(&client, &consumer, &namespace).await;
        let grown = topic("topic-10");
        for (method, count) in [("PUT", 2), ("POST", 3)] {
            request(env, method, &grown, "/partitions", &count.to_string());
            let sent = partitions(&grown, count).into_iter().skip(if method == "PUT" { 0 } else { 2 });
            let sent: BTreeMap<String, Vec<String>> = sent.map(|partition| (partition, numbered(0..5))).collect();
            for (partition, values) in &sent {
                send_each(&producer(&client, partition).await, values).await;
            }
            assert_eq!(by_topic(&receive_messages(&consumer, 5 * sent.len()).await), sent);
        }

        assert!(topics_of(&single).await.is_empty());
        request(env, "PUT", &name, "/partitions", "1");
        wait_for_topics(&single, &partitions(&name, 1)).await;
        for topic in ["unkept-1", "unkept-2"].map(|name| format!("non-persistent://{namespace}/{name}")) {
            let producer = producer(&client, &topic).await;
            wait_for("the consumer on the topic", || consumer_count(env, &topic), |count| *count == 1);
            send_each(&producer, &numbered(0..10)).await;
            assert_eq!(by_topic(&receive_messages(&unkept, 10).await), [(topic, numbered(0..10))].into());
        }
        client.close().await.unwrap();
    });
}

/// Java `PatternTopicsConsumerImplTest` `testAutoUnsubscribePatternConsumer` and `testTopicDeletion`: a consumer on a
/// pattern leaves the topics that are deleted while it is on them, without having the broker create them again, and
/// goes on with the others. Only here, it finds one again that is created again.
fn a_deleted_topic_leaves_the_pattern_and_stays_deleted(env: &Env) {
    let namespace = namespace(env, "deleted");
    let [one, two, three] = ["topic-1", "topic-2", "topic-3"].map(|name| format!("persistent://{namespace}/{name}"));
    request(env, "PUT", &two, "/partitions", "2");
    request(env, "PUT", &three, "/partitions", "3");
    block_on(async {
        let client = client().await;
        let mut producers = Vec::new();
        for topic in [&one, &two, &three] {
            producers.push(producer(&client, topic).await);
        }
        let consumer = matching(&client, &format!("{namespace}/topic.*")).subscribe().await.unwrap();
        assert_eq!(topics_of(&consumer).await.len(), 6);
        for producer in &producers {
            send_each(producer, &numbered(0..10)).await;
        }
        for message in receive_messages(&consumer, 30).await {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        // A producer would have its topic created again.
        for at in [2, 0] {
            producers.remove(at).close().await.unwrap();
        }
        request(env, "DELETE", &three, "/partitions?force=true", "");
        request(env, "DELETE", &one, "?force=true", "");
        wait_for_topics(&consumer, &partitions(&two, 2)).await;
        send_each(&producers[0], &numbered(10..40)).await;
        let received = receive_messages(&consumer, 30).await;
        assert_eq!(received.iter().map(|m| index(&m.value().unwrap())).collect::<BTreeSet<_>>(), (10..40).collect());
        assert_quiet(&consumer, Duration::from_millis(1500)).await;
        let left = topics_in(env, &namespace).into_iter().filter(|topic| topic.contains("/topic-"));
        assert_eq!(left.collect::<Vec<_>>(), partitions(&two, 2));

        request(env, "PUT", &one, "", "{}");
        wait_for_topics(&consumer, &[partitions(&one, 0), partitions(&two, 2)].concat()).await;
        send_each(&producer(&client, &one).await, &numbered(0..3)).await;
        assert_eq!(by_topic(&receive_messages(&consumer, 3).await), [(one, numbered(0..3))].into());
        consumer.unsubscribe().await.unwrap();
        client.close().await.unwrap();
    });
}

/// Java `PatternMultiTopicsConsumerTest.testFailedSubscribe`: a topic whose Exclusive subscription has a consumer fails
/// the subscribe on a pattern that it matches, which leaves no consumer on the others: they can be deleted, without
/// force.
fn a_topic_that_refuses_the_consumer_fails_the_subscribe_on_a_pattern(env: &Env) {
    let namespace = namespace(env, "refused");
    let [one, two, three] = ["topic-1", "topic-2", "topic-3"].map(|name| format!("persistent://{namespace}/{name}"));
    request(env, "PUT", &one, "/partitions", "2");
    request(env, "PUT", &two, "/partitions", "3");
    block_on(async {
        let client = client().await;
        let held = consumer(&client, &three).subscribe().await.unwrap();
        let pattern = matching(&client, &format!("persistent://{namespace}/topic.*")).subscription_type(Failover);
        let refused = pattern.subscribe().await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ConsumerBusy);
        assert!(refused.to_string().contains(&three), "{refused}");
        held.close().await.unwrap();
        for topic in [partitions(&one, 2), partitions(&two, 3)].concat() {
            wait_for("no consumer on the topic", || consumer_count(env, &topic), |count| *count == 0);
        }
        request(env, "DELETE", &three, "", "");
        request(env, "DELETE", &two, "/partitions", "");
        request(env, "DELETE", &one, "/partitions", "");
        client.close().await.unwrap();
    });
}

/// Java `TopicGCTest` `testAppendCreateConsumerAfterOnePartGc` and `testRecreateConsumerAfterOnePartGc`: of a
/// partitioned topic, one partition is deleted by itself, as the broker does with one that nobody uses, though the
/// topic still counts it. A consumer on a pattern goes on with the other, and a new one takes it. Java's tests wait
/// for the broker to delete it.
fn a_pattern_keeps_the_partitions_beside_one_that_is_gone(env: &Env) {
    let namespace = namespace(env, "alone");
    let topic = format!("persistent://{namespace}/topic");
    request(env, "PUT", &topic, "/partitions", "2");
    let [first, second] = [0, 1].map(|partition| format!("{topic}-partition-{partition}"));
    block_on(async {
        let client = client().await;
        let pattern = || matching(&client, &format!("persistent://{namespace}/topic.*"));
        let consumer = pattern().subscribe().await.unwrap();
        assert_eq!(topics_of(&consumer).await, [first.clone(), second.clone()].into());
        let producer = producer(&client, &second).await;
        send_each(&producer, &numbered(0..3)).await;
        request(env, "DELETE", &first, "?force=true", "");
        wait_for_topics(&consumer, std::slice::from_ref(&second)).await;
        let messages = receive_messages(&consumer, 3).await;
        assert_eq!(values(&messages), numbered(0..3));
        consumer.acknowledge_list(&messages.iter().map(|m| m.id().clone()).collect::<Vec<_>>()).await.unwrap();
        consumer.close().await.unwrap();

        let consumer = pattern().subscribe().await.unwrap();
        send_each(&producer, &numbered(3..4)).await;
        assert_eq!(by_topic(&receive_messages(&consumer, 1).await), [(second, numbered(3..4))].into());
        client.close().await.unwrap();
    });
}

/// Java `MultiTopicsConsumerTest.testMultipleIOThreads`: a consumer subscribes at once on the 100 partitions of a topic
/// and on 100 others, over the connections of several event loops. Java `SchemaTest.testGetSchemaWithPatternTopic`:
/// with a schema that reads any message.
fn a_pattern_takes_two_hundred_topics_at_once(env: &Env) {
    let namespace = namespace(env, "many");
    let topic = format!("persistent://{namespace}/topic");
    request(env, "PUT", &topic, "/partitions", "100");
    request(env, "PUT", &format!("{topic}-[0-99]"), "", "{}");
    block_on(async {
        let client = PulsarClient::builder().service_url(env::BROKER_URL).io_threads(4).build().await.unwrap();
        let consumer: ConsumerBuilder<GenericRecord> = client.new_consumer(Schema::auto_consume());
        let consumer = consumer.topics_pattern(format!("{namespace}/topic.*")).subscription_name(SUBSCRIPTION);
        let consumer = consumer.subscribe().await.unwrap();
        assert_eq!(consumer.last_message_ids().await.unwrap().len(), 200);
        for topic in [format!("{topic}-partition-99"), format!("{topic}-99")] {
            send_each(&producer(&client, &topic).await, &numbered(0..1)).await;
            let message = consumer.receive_timeout(Duration::from_secs(30)).await.unwrap().expect("a message");
            assert_eq!(message.topic(), topic);
            assert_eq!(message.value().unwrap().into_value(), GenericValue::String("my-message-0".into()));
        }
        consumer.unsubscribe().await.unwrap();
        client.close().await.unwrap();
    });
}

/// Go `TestMultiTopicAckIDList`: a list of acks acknowledges the messages of the topics that match a pattern, and the
/// next consumer gets the others. Go `TestRegexTopicGetLastMessageIDs`: each topic has its last message id. Go
/// `TestRegexConsumer`: an unsubscribe removes the subscription from each, and a second one fails. Java
/// `PatternTopicsConsumerImplTest.testPatternQuote`: a pattern that is a topic's escaped name matches its partitions.
fn a_patterns_acks_go_to_their_messages_topics(env: &Env) {
    let namespace = namespace(env, "acks");
    let [one, two] = ["topic.1", "topic.2"].map(|name| format!("persistent://{namespace}/{name}"));
    request(env, "PUT", &one, "/partitions", "1");
    request(env, "PUT", &two, "/partitions", "1");
    let topics = [partitions(&one, 1), partitions(&two, 1)].concat();
    block_on(async {
        let client = client().await;
        let both = || matching(&client, &format!("{namespace}/topic.*")).subscription_initial_position(Earliest);
        let consumer = both().subscribe().await.unwrap();
        for (topic, count) in topics.iter().zip([3, 2]) {
            send_each(&producer(&client, topic).await, &numbered(0..count)).await;
        }
        let messages = receive_messages(&consumer, 5).await;
        let expected = [(topics[0].clone(), numbered(0..3)), (topics[1].clone(), numbered(0..2))];
        assert_eq!(by_topic(&messages), expected.into());
        let last = consumer.last_message_ids().await.unwrap();
        let last: BTreeMap<&str, String> = last.iter().map(|id| (id.topic().unwrap(), entry(id))).collect();
        for (topic, count) in topics.iter().zip([3, 2]) {
            assert!(last[topic.as_str()].ends_with(&format!(":{}", count - 1)), "{last:?}");
        }
        let acks: Vec<MessageId> = [(0, 0), (0, 2), (1, 1)]
            .map(|(topic, i)| {
                let acked = |m: &&Message<String>| m.topic() == topics[topic] && index(&m.value().unwrap()) == i;
                messages.iter().find(acked).unwrap().id().clone()
            })
            .into();
        consumer.acknowledge_list(&acks).await.unwrap();
        consumer.close().await.unwrap();
        let next = both().subscribe().await.unwrap();
        let expected = [(topics[0].clone(), numbered(1..2)), (topics[1].clone(), numbered(0..1))];
        assert_eq!(by_topic(&receive_messages(&next, 2).await), expected.into());
        assert_quiet(&next, Duration::from_millis(500)).await;

        let escaped = regex_lite::escape(&one);
        for pattern in [escaped.clone(), format!("^{escaped}$")] {
            let quoted = matching(&client, &pattern).subscription_name("quoted").subscribe().await.unwrap();
            assert_eq!(topics_of(&quoted).await, partitions(&one, 1).into_iter().collect());
            quoted.unsubscribe().await.unwrap();
        }
        next.unsubscribe().await.unwrap();
        for topic in &topics {
            let subscriptions = &env.stats(topic)["subscriptions"];
            assert!(subscriptions.as_object().is_some_and(|subscriptions| subscriptions.is_empty()), "{subscriptions}");
        }
        assert_eq!(next.unsubscribe().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        client.close().await.unwrap();
    });
}

/// Java `PatternTopicsConsumerImplTest` `testStartEmptyPatternConsumer` and `testSubscribePatterWithOutTopicDomain`,
/// two that are only in its releases, `testAutoSubscribePatterConsumerFromBrokerWatcher` and
/// `testPreciseRegexpSubscribe`, and `PatternMultiTopicsConsumerTest.testNotifications`: beside the topics that matched
/// at first, a consumer on a pattern is on those created since, partitioned or not, long before it looks for topics
/// again, as the broker tells it of each. It gets their messages from the earliest on.
fn a_pattern_is_told_of_the_topics_that_come(env: &Env) {
    let namespace = namespace(env, "told");
    let topic = |name: &str| format!("persistent://{namespace}/{name}");
    let [two, three, four] = ["topic-two", "topic-three", "topic-four"].map(topic);
    request(env, "PUT", &two, "/partitions", "2");
    request(env, "PUT", &three, "/partitions", "3");
    block_on(async {
        let client = client().await;
        let consumer = watching(&client, &format!("{namespace}/topic.*")).subscription_initial_position(Earliest);
        let consumer = consumer.subscribe().await.unwrap();
        assert_eq!(
            topics_of(&consumer).await,
            [partitions(&two, 2), partitions(&three, 3)].concat().into_iter().collect()
        );
        create_and_tell(env, &consumer, &four, 4).await;
        check_ten_topics(&client, &consumer, &namespace).await;
        for (name, count) in [("one", 1), ("none", 0)] {
            let precise = watching(&client, &format!("{}$", topic(name))).subscribe().await.unwrap();
            create_and_tell(env, &precise, &topic(name), count).await;
        }
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testPartitionsUpdatesForMultipleTopics`, and `TopicGCTest` `testPhasePartDeletion` and
/// `testExpandPartitions`: a consumer on a pattern is on the partitions added to each topic, and leaves those that are
/// deleted by themselves, down to a topic's last. It is on them again once another consumer's subscribe has the broker
/// create them, as the topic still counts them. The broker tells it of each.
fn a_pattern_is_told_of_the_partitions_that_come_and_go(env: &Env) {
    let namespace = namespace(env, "come-and-go");
    let [one, two] = ["topic-1", "topic-2"].map(|name| format!("persistent://{namespace}/{name}"));
    block_on(async {
        let client = client().await;
        let consumer = watching(&client, &format!("persistent://{namespace}/topic.*")).subscription_type(Failover);
        let consumer = consumer.subscribe().await.unwrap();
        create_and_tell(env, &consumer, &one, 2).await;
        request(env, "POST", &one, "/partitions", "5");
        wait_for_topics(&consumer, &partitions(&one, 5)).await;
        request(env, "PUT", &two, "/partitions", "3");
        wait_for_topics(&consumer, &[partitions(&one, 5), partitions(&two, 3)].concat()).await;
        request(env, "POST", &two, "/partitions", "5");
        let all = [partitions(&one, 5), partitions(&two, 5)].concat();
        wait_for_topics(&consumer, &all).await;

        for gone in 0..5 {
            request(env, "DELETE", &all[gone], "?force=true", "");
            wait_for_topics(&consumer, &all[gone + 1..]).await;
        }
        let other = super::consumer(&client, &one).subscription_name("other").subscribe().await.unwrap();
        wait_for_topics(&consumer, &all).await;
        other.close().await.unwrap();
        request(env, "POST", &one, "/partitions", "6");
        wait_for_topics(&consumer, &[partitions(&one, 6), partitions(&two, 5)].concat()).await;
        client.close().await.unwrap();
    });
}
