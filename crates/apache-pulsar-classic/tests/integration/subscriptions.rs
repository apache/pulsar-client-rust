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

//! The subscription types against real brokers, with the Java v4 client beside the Rust one (PLAN.md's checks).

use super::*;
use apache_pulsar_classic::SubscriptionInitialPosition;
use apache_pulsar_classic::SubscriptionType::{Exclusive, Failover, KeyShared, Shared};

pub(super) const TESTS: &[Test] = &[
    ("rust_consumers_of_each_type_read_a_java_producer", rust_consumers_of_each_type_read_a_java_producer),
    ("java_and_rust_consumers_share_a_subscription", java_and_rust_consumers_share_a_subscription),
    ("a_second_exclusive_consumer_is_refused", a_second_exclusive_consumer_is_refused),
    (
        "a_subscription_changes_type_once_its_consumers_are_gone",
        a_subscription_changes_type_once_its_consumers_are_gone,
    ),
    ("unacknowledged_messages_come_again_when_asked", unacknowledged_messages_come_again_when_asked),
    ("shared_consumers_drain_a_backlog_between_them", shared_consumers_drain_a_backlog_between_them),
    (
        "a_shared_consumer_that_goes_leaves_its_messages_to_the_other",
        a_shared_consumer_that_goes_leaves_its_messages_to_the_other,
    ),
    ("a_lower_priority_consumer_waits_while_others_have_room", a_lower_priority_consumer_waits_while_others_have_room),
    (
        "a_consumer_holding_too_many_unacknowledged_messages_gets_no_more",
        a_consumer_holding_too_many_unacknowledged_messages_gets_no_more,
    ),
    (
        "failover_waits_a_second_then_gives_one_consumer_everything",
        failover_waits_a_second_then_gives_one_consumer_everything,
    ),
    ("only_the_last_shared_consumer_may_unsubscribe", only_the_last_shared_consumer_may_unsubscribe),
    ("a_new_subscription_starts_at_its_initial_position", a_new_subscription_starts_at_its_initial_position),
    ("the_consumer_asks_for_more_as_it_takes_messages", the_consumer_asks_for_more_as_it_takes_messages),
    ("a_consumer_gets_whole_batches_whatever_it_asked_for", a_consumer_gets_whole_batches_whatever_it_asked_for),
    (
        "a_subscription_keeps_the_properties_it_was_created_with",
        a_subscription_keeps_the_properties_it_was_created_with,
    ),
];

/// The name Java's `SubscriptionType` gives a subscription type.
fn java_name(kind: SubscriptionType) -> &'static str {
    match kind {
        Exclusive => "Exclusive",
        Shared => "Shared",
        Failover => "Failover",
        KeyShared => "Key_Shared",
    }
}

/// Waits for the acks to reach the broker, until `subscription` of `topic` has no entry left to acknowledge.
fn wait_until_acknowledged(env: &Env, topic: &str, subscription: &str) {
    let backlog = || env.stats(topic)["subscriptions"][subscription]["msgBacklog"].as_u64();
    wait_for(&format!("the backlog of {subscription} on {topic}"), backlog, |backlog| *backlog == Some(0));
}

/// PLAN.md's check: what a Java v4 producer publishes, Rust consumers of each subscription type get as the producer
/// set it, at the ids of its receipts. The producer batches by key, as `Key_Shared` wants: a batch of ten messages for
/// each of ten keys. Exclusive and Failover consumers get the messages in the order the topic keeps them; two Shared
/// consumers get each once between them, both some; and two `Key_Shared` consumers get each once, each key's on one of
/// them, in order.
fn rust_consumers_of_each_type_read_a_java_producer(env: &Env) {
    let topic = topic(env, "java-producer", 0);
    block_on(async {
        let client = client().await;
        let mut subscriptions = Vec::new();
        for (kind, count) in [(Exclusive, 1), (Failover, 1), (Shared, 2), (KeyShared, 2)] {
            let mut consumers = Vec::new();
            // Named, as a stock broker places `Key_Shared` consumers by name: c1 and c2 share the ten keys four to six.
            for name in ["c1", "c2"].into_iter().take(count) {
                let consumer = client.new_consumer(Schema::string()).topic(&topic).subscription_name(java_name(kind));
                let consumer = consumer.subscription_type(kind).consumer_name(name);
                // A small queue, so that one consumer doesn't take every message.
                consumers.push(consumer.receiver_queue_size(10).subscribe().await.unwrap());
            }
            subscriptions.push((kind, consumers));
        }
        let produced = env.produce(&topic, 100, &["keys=10", "batch=100", "key-based"]);
        assert_eq!(produced.len(), 100);
        for (kind, consumers) in &subscriptions {
            let received = receive_from(consumers, 100).await;
            let mut indexes = BTreeSet::new();
            let mut by_key: BTreeMap<String, Vec<(usize, usize)>> = BTreeMap::new();
            for (at, message) in &received {
                let i = index(&message.value().unwrap());
                assert!(indexes.insert(i), "{kind:?}: java-{i} came twice");
                // The receipt's bytes give no batch size, where a received id has its batch's, in Java's client too.
                let receipt = MessageId::from_bytes(&produced[i].id).unwrap();
                assert_eq!(*message.id(), receipt, "{kind:?}: java-{i}");
                assert_eq!(message.id().to_string(), produced[i].id_text);
                assert!(batch_index(message.id()).is_some(), "{kind:?}: java-{i} not in a batch: {}", message.id());
                let key = format!("key-{}", i % 10);
                assert_eq!(message.key(), Some(key.as_str()), "{kind:?}");
                let index = i.to_string();
                assert_eq!(message.properties().collect::<Vec<_>>(), [("index", index.as_str())], "{kind:?}");
                let event_time = UNIX_EPOCH + Duration::from_millis(1_700_000_000_000 + i as u64);
                assert_eq!(message.event_time(), Some(event_time), "{kind:?}");
                assert_eq!(message.sequence_id(), i as u64, "{kind:?}");
                assert_eq!(message.producer_name(), received[0].1.producer_name(), "{kind:?}");
                by_key.entry(key).or_default().push((*at, i));
                consumers[*at].acknowledge(message.id()).await.unwrap();
            }
            assert_eq!(indexes.len(), 100, "{kind:?}");
            for (key, messages) in &by_key {
                assert!(messages.is_sorted_by_key(|&(_, i)| i), "{kind:?}: {key} out of order: {messages:?}");
            }
            let ids: Vec<&MessageId> = received.iter().map(|(_, message)| message.id()).collect();
            match kind {
                Exclusive | Failover => assert!(ids.is_sorted(), "{kind:?}: out of order: {ids:?}"),
                Shared => {
                    let at: BTreeSet<usize> = received.iter().map(|&(at, _)| at).collect();
                    assert_eq!(at.len(), 2, "{kind:?}: only consumer {at:?} got messages");
                }
                KeyShared => {
                    let on_second = by_key.values().filter(|messages| messages[0].0 == 1).count();
                    assert!((1..10).contains(&on_second), "{kind:?}: one consumer got every key: {by_key:?}");
                    for (key, messages) in &by_key {
                        let on = messages[0].0;
                        assert!(messages.iter().all(|&(at, _)| at == on), "{kind:?}: {key} on both: {messages:?}");
                    }
                }
            }
            wait_until_acknowledged(env, &topic, java_name(*kind));
        }
        client.close().await.unwrap();
    });
}

/// PLAN.md's check: Java v4 and Rust consumers on one subscription share its messages. On Shared, each message goes
/// to one of them, and both get some; on `Key_Shared`, all those of a key go to the same one, in order. Their acks
/// together leave nothing to acknowledge.
fn java_and_rust_consumers_share_a_subscription(env: &Env) {
    for kind in [Shared, KeyShared] {
        let topic = topic(env, "java-and-rust", 0);
        let (rust, java) = block_on(async {
            let client = client().await;
            // The Rust consumer subscribes first, so that the topic takes its schema while no one uses it: the broker
            // doesn't add a schema to a topic in use without one, as the Java consumer's is.
            let consumer = consumer(&client, &topic).subscription_type(kind).consumer_name("rust");
            let consumer = consumer.receiver_queue_size(10).subscribe().await.unwrap();
            let java = env.subscribe_later(&topic, SUBSCRIPTION, java_name(kind), "java", &["queue=10"]);
            let producer = producer(&client, &topic).await;
            for (i, value) in numbered(0..200).into_iter().enumerate() {
                producer.new_message().key(format!("key-{}", i % 20)).value(value).send().await.unwrap();
            }
            let mut rust = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(30);
            while rust.len() + env.received(&java).len() < 200 {
                assert!(Instant::now() < deadline, "{kind:?}: {} messages of 200 within 30 seconds", rust.len());
                while let Some(message) = consumer.receive_timeout(Duration::from_millis(100)).await.unwrap() {
                    consumer.acknowledge(message.id()).await.unwrap();
                    rust.push((message.key().unwrap().to_string(), index(&message.value().unwrap())));
                }
            }
            client.close().await.unwrap();
            (rust, java)
        });
        let java: Vec<(String, usize)> = env
            .stop(java)
            .into_iter()
            .map(|message| (message.key.unwrap(), index(&String::from_utf8(message.value).unwrap())))
            .collect();
        let mut indexes: Vec<usize> = rust.iter().chain(&java).map(|&(_, i)| i).collect();
        indexes.sort_unstable();
        assert_eq!(indexes, (0..200).collect::<Vec<_>>(), "{kind:?}: each message once");
        assert!(!rust.is_empty() && !java.is_empty(), "{kind:?}: {} to Rust, {} to Java", rust.len(), java.len());
        if kind == KeyShared {
            for (name, received, other) in [("Rust", &rust, &java), ("Java", &java, &rust)] {
                for (key, _) in received {
                    assert!(!other.iter().any(|(other_key, _)| other_key == key), "{key} went to both");
                }
                let mut by_key: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
                for (key, i) in received {
                    by_key.entry(key).or_default().push(*i);
                }
                assert!(by_key.values().all(|indexes| indexes.is_sorted()), "{name}: a key out of order: {by_key:?}");
            }
        }
        wait_until_acknowledged(env, &topic, SUBSCRIPTION);
    }
}

/// Java `PersistentTopicE2ETest.testSingleClientMultipleSubscriptions` and `testMultipleClientsMultipleSubscriptions`:
/// the broker refuses a second consumer of an Exclusive subscription, from the first one's client and from another,
/// with `ConsumerBusy`.
fn a_second_exclusive_consumer_is_refused(env: &Env) {
    let topic = topic(env, "exclusive", 0);
    block_on(async {
        let clients = [client().await, client().await];
        let _first = consumer(&clients[0], &topic).subscribe().await.unwrap();
        for client in &clients {
            let error = consumer(client, &topic).subscribe().await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ConsumerBusy, "{error}");
            assert!(error.to_string().contains("Exclusive consumer is already connected"), "{error}");
        }
        assert_eq!(consumer_count(env, &topic), 1);
        for client in clients {
            client.close().await.unwrap();
        }
    });
}

/// Java `PersistentTopicE2ETest.testSubscriptionTypeTransitions`: while a consumer is connected, the broker refuses
/// one of another type, with `ConsumerBusy`; once none is, a consumer of any type may subscribe, and the subscription
/// takes its type.
fn a_subscription_changes_type_once_its_consumers_are_gone(env: &Env) {
    let topic = topic(env, "type-transitions", 0);
    let type_of = || env.stats(&topic)["subscriptions"][SUBSCRIPTION]["type"].as_str().map(str::to_string);
    block_on(async {
        let client = client().await;
        let subscribe =
            async |kind: SubscriptionType| consumer(&client, &topic).subscription_type(kind).subscribe().await;
        let mut connected = subscribe(Exclusive).await.unwrap();
        // Each type the subscription has, those refused meanwhile, and the type it takes next.
        let transitions: [(SubscriptionType, &[SubscriptionType], SubscriptionType); 3] =
            [(Exclusive, &[Shared, Failover], Shared), (Shared, &[Exclusive], Failover), (Failover, &[], Exclusive)];
        for (kind, refused, next) in transitions {
            assert_eq!(type_of().as_deref(), Some(java_name(kind)));
            for &other in refused {
                let error = subscribe(other).await.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::ConsumerBusy, "{other:?}: {error}");
                assert!(error.to_string().contains("Subscription is of different type"), "{error}");
            }
            connected.close().await.unwrap();
            connected = subscribe(next).await.unwrap();
        }
        assert_eq!(type_of().as_deref(), Some("Exclusive"));
        client.close().await.unwrap();
    });
}

/// Java `PersistentTopicE2ETest.testMessageRedelivery`: on a Shared subscription, the messages a consumer didn't
/// acknowledge come again when it asks, each once and counted as redelivered once, and nothing else does.
fn unacknowledged_messages_come_again_when_asked(env: &Env) {
    let topic = topic(env, "redelivery", 0);
    block_on(async {
        let client = client().await;
        let shared = consumer(&client, &topic).subscription_type(Shared).acknowledgment_group_time(Duration::ZERO);
        let shared = shared.subscribe().await.unwrap();
        let producer = producer(&client, &topic).await;
        send_each(&producer, &numbered(0..20)).await;
        let received = receive_messages(&shared, 20).await;
        assert_eq!(values(&received), numbered(0..20));
        for message in &received[..10] {
            shared.acknowledge(message.id()).await.unwrap();
        }
        shared.redeliver_unacknowledged_messages().unwrap();
        let again = receive_messages(&shared, 10).await;
        assert_eq!(values(&again).into_iter().collect::<BTreeSet<_>>(), numbered(10..20).into_iter().collect());
        assert!(again.iter().all(|message| message.redelivery_count() == 1), "{again:?}");
        assert_quiet(&shared, Duration::from_millis(500)).await;
        client.close().await.unwrap();
    });
}

/// Java `PersistentQueueE2ETest.testSimpleConsumerEvents`: two Shared consumers drain a backlog between them, the
/// second getting what is left once the first goes. A closed consumer can't unsubscribe; cumulative acks are refused on
/// Shared, before they reach the broker; and the last consumer may unsubscribe, which removes the subscription.
fn shared_consumers_drain_a_backlog_between_them(env: &Env) {
    let topic = topic(env, "shared-drain", 0);
    block_on(async {
        let clients = [client().await, client().await];
        let first = consumer(&clients[0], &topic).subscription_type(Shared).subscribe().await.unwrap();
        let second = consumer(&clients[1], &topic).subscription_type(Shared).subscribe().await.unwrap();
        let stats = env.stats(&topic);
        assert_eq!(stats["subscriptions"][SUBSCRIPTION]["type"], "Shared", "{stats}");
        assert_eq!(stats["subscriptions"][SUBSCRIPTION]["consumers"].as_array().map(Vec::len), Some(2), "{stats}");
        let producer = producer(&clients[0], &topic).await;
        for id in join_all(numbered(0..200).into_iter().map(|value| producer.send(value))).await {
            id.unwrap();
        }
        assert_eq!(backlog(env, &topic), 200);
        let mut received = BTreeSet::new();
        // The first takes what it gets, until a second passes without a message, and goes.
        while let Some(message) = first.receive_timeout(Duration::from_secs(1)).await.unwrap() {
            first.acknowledge(message.id()).await.unwrap();
            assert!(received.insert(message.value().unwrap()), "{message:?} came twice");
        }
        first.close().await.unwrap();
        while received.len() < 200 {
            let message = next(&second).await;
            second.acknowledge(message.id()).await.unwrap();
            assert!(received.insert(message.value().unwrap()), "{message:?} came twice");
        }
        wait_for_backlog(env, &topic, 0);
        assert_eq!(first.unsubscribe().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);

        producer.send("message".to_string()).await.unwrap();
        let message = next(&second).await;
        assert_eq!(message.value().unwrap(), "message");
        let error = second.acknowledge_cumulative(message.id()).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error}");
        second.unsubscribe().await.unwrap();
        let stats = env.stats(&topic);
        assert!(stats["subscriptions"].get(SUBSCRIPTION).is_none(), "{stats}");
        for client in clients {
            client.close().await.unwrap();
        }
    });
}

/// Java `PersistentQueueE2ETest.testReplayOnConsumerDisconnect`: the messages a Shared consumer received and didn't
/// acknowledge go to the other consumer when it goes.
fn a_shared_consumer_that_goes_leaves_its_messages_to_the_other(env: &Env) {
    let topic = topic(env, "replay", 0);
    block_on(async {
        let clients = [client().await, client().await];
        let subscribe = async |client: &PulsarClient, name: &str| {
            consumer(client, &topic).subscription_type(Shared).consumer_name(name).subscribe().await.unwrap()
        };
        let staying = subscribe(&clients[0], "c1").await;
        let going = subscribe(&clients[1], "c2").await;
        let producer = producer(&clients[0], &topic).await;
        send_each(&producer, &numbered(0..100)).await;
        let mut received = BTreeSet::new();
        while let Some(message) = staying.receive_timeout(Duration::from_secs(1)).await.unwrap() {
            staying.acknowledge(message.id()).await.unwrap();
            assert!(received.insert(index(&message.value().unwrap())), "{message:?} came twice");
        }
        // The other has the rest, which it receives and doesn't acknowledge.
        let held = receive_messages(&going, 100 - received.len()).await;
        assert!(!held.is_empty(), "the first consumer got every message");
        let unacknowledged = consumer_stat(env, &topic, "c2", "unackedMessages");
        assert_eq!(unacknowledged, Some(i64::try_from(held.len()).unwrap()));
        going.close().await.unwrap();
        while received.len() < 100 {
            let message = next(&staying).await;
            staying.acknowledge(message.id()).await.unwrap();
            assert!(received.insert(index(&message.value().unwrap())), "{message:?} came twice");
        }
        assert_quiet(&staying, Duration::from_millis(500)).await;
        wait_for_backlog(env, &topic, 0);
        for client in clients {
            client.close().await.unwrap();
        }
    });
}

/// Java `SimpleProducerConsumerTest.testPriorityConsumer`: on a Shared subscription, the broker gives a consumer of a
/// lower priority, which has a higher level, no message while one of a higher priority has room for it.
fn a_lower_priority_consumer_waits_while_others_have_room(env: &Env) {
    let topic = topic(env, "priority", 0);
    block_on(async {
        let client = client().await;
        let mut consumers = Vec::new();
        for (name, level) in [("c1", 1), ("c2", 1), ("c3", 1), ("c4", 2)] {
            let shared = consumer(&client, &topic).subscription_type(Shared).consumer_name(name).priority_level(level);
            consumers.push(shared.receiver_queue_size(5).subscribe().await.unwrap());
        }
        let producer = producer(&client, &topic).await;
        let out = |stats: &BTreeMap<String, serde_json::Value>, name: &str| {
            stats.get(name).and_then(|stats| stats["msgOutCounter"].as_u64())
        };
        let out_to_the_first_three = |count| {
            move |stats: &BTreeMap<String, serde_json::Value>| {
                ["c1", "c2", "c3"].iter().map(|name| out(stats, name).unwrap_or(0)).sum::<u64>() == count
            }
        };
        // Those of the higher priority take five each, as their queues hold, though the broker may give some out after
        // the receipts. Once it has, the first two take theirs, which has them ask for more.
        send_each(&producer, &numbered(0..15)).await;
        let stats = wait_for("the first messages out", || consumer_stats(env, &topic), out_to_the_first_three(15));
        for name in ["c1", "c2", "c3"] {
            assert_eq!(out(&stats, name), Some(5), "{name}: {stats:?}");
        }
        for consumer in &consumers[..2] {
            receive_messages(consumer, 5).await;
        }
        send_each(&producer, &numbered(15..20)).await;
        let stats = wait_for("the messages out", || consumer_stats(env, &topic), out_to_the_first_three(20));
        assert_eq!(out(&stats, "c3"), Some(5), "{stats:?}");
        assert_eq!(out(&stats, "c4"), Some(0), "{stats:?}");
        assert_eq!(stats["c4"]["availablePermits"], 5, "{stats:?}");
        assert_quiet(&consumers[3], Duration::from_millis(500)).await;
        client.close().await.unwrap();
    });
}

/// Java `SimpleProducerConsumerTest.testSharedSamePriorityConsumer`, with the limit of unacknowledged messages per
/// consumer a namespace's policy where Java's test sets the broker's: once a Shared consumer holds as many
/// unacknowledged messages as the limit, five here, the broker gives it no more, whatever room its queue has, and the
/// consumer that acknowledges its own gets the rest.
fn a_consumer_holding_too_many_unacknowledged_messages_gets_no_more(env: &Env) {
    let namespace = format!("public/{}", unique("unacked-limit"));
    env.admin(&["namespaces", "create", &namespace]);
    env.admin(&["namespaces", "set-max-unacked-messages-per-consumer", &namespace, "-c", "5"]);
    let topic = format!("persistent://{namespace}/{}", unique("limited"));
    block_on(async {
        let client = client().await;
        let subscribe = async |name: &str| {
            let shared = consumer(&client, &topic).subscription_type(Shared).consumer_name(name);
            shared.receiver_queue_size(5).acknowledgment_group_time(Duration::ZERO).subscribe().await.unwrap()
        };
        // The messages `consumer` gets until a second passes without one, which it doesn't acknowledge.
        let hold = async |consumer: &Consumer<String>| {
            let mut indexes = Vec::new();
            while let Some(message) = consumer.receive_timeout(Duration::from_secs(1)).await.unwrap() {
                indexes.push(index(&message.value().unwrap()));
            }
            indexes
        };
        let mut holding = vec![subscribe("c1").await, subscribe("c2").await];
        let producer = producer(&client, &topic).await;
        for id in join_all(numbered(0..500).into_iter().map(|value| producer.send(value))).await {
            id.unwrap();
        }
        let mut received = BTreeSet::new();
        for consumer in &holding {
            let held = hold(consumer).await;
            assert_eq!(held.len(), 5, "{}: {held:?}", consumer.consumer_name());
            received.extend(held);
        }
        let acknowledging = subscribe("c3").await;
        holding.extend([subscribe("c4").await, subscribe("c5").await]);
        for consumer in &holding[2..] {
            let held = hold(consumer).await;
            assert_eq!(held.len(), 5, "{}: {held:?}", consumer.consumer_name());
            received.extend(held);
        }
        for _ in 0..480 {
            let message = next(&acknowledging).await;
            acknowledging.acknowledge(message.id()).await.unwrap();
            assert!(received.insert(index(&message.value().unwrap())), "{message:?} came twice");
        }
        assert_quiet(&acknowledging, Duration::from_secs(1)).await;
        assert_eq!(received, (0..500).collect());
        let stats = consumer_stats(env, &topic);
        for name in ["c1", "c2", "c4", "c5"] {
            assert_eq!(stats[name]["unackedMessages"], 5, "{name}: {stats:?}");
            assert_eq!(stats[name]["blockedConsumerOnUnackedMsgs"], true, "{name}: {stats:?}");
        }
        wait_for_backlog(env, &topic, 20);
        client.close().await.unwrap();
    });
}

/// Java `PersistentFailoverE2ETest.testActiveConsumerFailoverWithDelay`, with the stock delay of a second where Java's
/// test sets half of one: when two Failover consumers join a subscription with a backlog together, the broker waits for
/// that delay, then gives every message to the one it picks, once, in order.
fn failover_waits_a_second_then_gives_one_consumer_everything(env: &Env) {
    let topic = topic(env, "failover-delay", 0);
    block_on(async {
        let client = client().await;
        let subscribe = async |name: &str| {
            consumer(&client, &topic).subscription_type(Failover).consumer_name(name).subscribe().await.unwrap()
        };
        // The subscription, from the latest message, before the messages come.
        subscribe("1").await.close().await.unwrap();
        let producer = producer(&client, &topic).await;
        send_each(&producer, &numbered(0..100)).await;
        // Past the delay that the first consumer started, so that the two that join start another.
        std::thread::sleep(Duration::from_millis(1500));
        let joined = Instant::now();
        let (second, first) = futures::join!(subscribe("2"), subscribe("1"));
        let consumers = [second, first];
        let mut received = receive_from(&consumers, 1).await;
        let waited = joined.elapsed();
        assert!(waited >= Duration::from_millis(800), "the first message came {waited:?} after the consumers joined");
        received.extend(receive_from(&consumers, 100 - received.len()).await);
        let winner = received[0].0;
        assert!(received.iter().all(|&(at, _)| at == winner), "both consumers got messages");
        let messages: Vec<Message<String>> = received.into_iter().map(|(_, message)| message).collect();
        assert_eq!(values(&messages), numbered(0..100));
        for message in &messages {
            consumers[winner].acknowledge(message.id()).await.unwrap();
        }
        wait_for_backlog(env, &topic, 0);
        for consumer in &consumers {
            assert_quiet(consumer, Duration::from_millis(500)).await;
        }
        let stats = env.stats(&topic);
        assert_eq!(stats["subscriptions"][SUBSCRIPTION]["activeConsumerName"], consumers[winner].consumer_name());
        client.close().await.unwrap();
    });
}

/// Java `BrokerClientIntegrationTest.testSharedConsumerUnsubscribe`, without the forced unsubscribe that the classic
/// API doesn't have: the broker refuses to remove a Shared subscription for a consumer while another is connected, and
/// the consumer goes on; once it is the last, it may.
fn only_the_last_shared_consumer_may_unsubscribe(env: &Env) {
    let topic = topic(env, "shared-unsubscribe", 0);
    block_on(async {
        let client = client().await;
        let first = consumer(&client, &topic).subscription_type(Shared).subscribe().await.unwrap();
        let second = consumer(&client, &topic).subscription_type(Shared).subscribe().await.unwrap();
        let error = first.unsubscribe().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Other, "{error}");
        assert!(error.to_string().contains("Unconnected or shared consumer attempting to unsubscribe"), "{error}");
        assert_eq!(consumer_count(env, &topic), 2);
        second.close().await.unwrap();
        let producer = producer(&client, &topic).await;
        send_each(&producer, &numbered(0..1)).await;
        assert_eq!(values(&receive_messages(&first, 1).await), numbered(0..1));
        first.unsubscribe().await.unwrap();
        let stats = env.stats(&topic);
        assert!(stats["subscriptions"].get(SUBSCRIPTION).is_none(), "{stats}");
        client.close().await.unwrap();
    });
}

/// Java `SimpleProducerConsumerTest.testConsumerSubscriptionInitialize`: a new subscription starts after the topic's
/// last message, by default and from `Latest`, and at its first from `Earliest`.
fn a_new_subscription_starts_at_its_initial_position(env: &Env) {
    let topic = topic(env, "initial-position", 0);
    block_on(async {
        let client = client().await;
        let producer = producer(&client, &topic).await;
        send_each(&producer, &numbered(0..5)).await;
        let subscription = |name: &str| client.new_consumer(Schema::string()).topic(&topic).subscription_name(name);
        let default = subscription("default").subscribe().await.unwrap();
        let latest = subscription("latest").subscription_initial_position(SubscriptionInitialPosition::Latest);
        let latest = latest.subscribe().await.unwrap();
        let earliest = subscription("earliest").subscription_initial_position(SubscriptionInitialPosition::Earliest);
        let earliest = earliest.subscribe().await.unwrap();
        send_each(&producer, &numbered(5..10)).await;
        for (consumer, first) in [(&default, 5), (&latest, 5), (&earliest, 0)] {
            assert_eq!(next(consumer).await.value().unwrap(), format!("my-message-{first}"));
        }
        client.close().await.unwrap();
    });
}

/// Java `PersistentTopicE2ETest.testConsumerFlowControl`: a consumer asks the broker for as many messages as its
/// receiver queue holds, then for more each time the application has taken half of that, so that the broker counts as
/// many again. Once it closes, the subscription has no consumer.
fn the_consumer_asks_for_more_as_it_takes_messages(env: &Env) {
    let topic = topic(env, "flow-control", 0);
    let permits = || consumer_stat(env, &topic, "c1", "availablePermits");
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).consumer_name("c1").receiver_queue_size(4).subscribe().await.unwrap();
        wait_for("the first permits", permits, |permits| *permits == Some(4));
        let producer = producer(&client, &topic).await;
        for value in numbered(0..2) {
            producer.send(value.clone()).await.unwrap();
            let message = next(&consumer).await;
            assert_eq!(message.value().unwrap(), value);
            consumer.acknowledge(message.id()).await.unwrap();
        }
        wait_for("the permits again", permits, |permits| *permits == Some(4));
        consumer.close().await.unwrap();
        let stats = env.stats(&topic);
        assert_eq!(stats["subscriptions"][SUBSCRIPTION]["consumers"], serde_json::json!([]), "{stats}");
        assert!(stats["subscriptions"][SUBSCRIPTION]["activeConsumerName"].is_null(), "{stats}");
        client.close().await.unwrap();
    });
}

/// Java `ConsumerRedeliveryTest.testConsumerWithPermitReceiveBatchMessages`: the broker gives a Shared consumer whole
/// batches, one of a hundred messages to a consumer that asked for ten, which leaves it owing ninety, and then nothing
/// until it asks for more; the next batch goes to another consumer that asks.
fn a_consumer_gets_whole_batches_whatever_it_asked_for(env: &Env) {
    let topic = topic(env, "batch-permits", 0);
    block_on(async {
        let client = client().await;
        let subscribe = async |name: &str| {
            let shared = consumer(&client, &topic).subscription_type(Shared).consumer_name(name);
            shared.receiver_queue_size(10).subscribe().await.unwrap()
        };
        let first = subscribe("c1").await;
        // A batch of a hundred messages, then one of ten.
        for (size, values) in [(100, numbered(0..100)), (10, numbered(100..110))] {
            let producer = client.new_producer(Schema::string()).topic(&topic).batching_max_messages(size);
            let producer = producer.batching_max_publish_delay(Duration::from_secs(3600)).create().await.unwrap();
            let ids = join_all(values.into_iter().map(|value| producer.send(value))).await;
            assert!(ids.into_iter().all(|id| batch_index(&id.unwrap()).is_some()), "a batch of {size}");
            producer.close().await.unwrap();
        }
        // What the broker counts for a consumer: messages out, permits and messages unacknowledged.
        let counts = |stats: &BTreeMap<String, serde_json::Value>, name: &str| {
            let count = |stat: &str| stats.get(name).and_then(|stats| stats[stat].as_i64());
            (count("msgOutCounter"), count("availablePermits"), count("unackedMessages"))
        };
        let stats =
            wait_for("the first batch out", || consumer_stats(env, &topic), |stats| counts(stats, "c1").0 == Some(100));
        assert_eq!(counts(&stats, "c1"), (Some(100), Some(-90), Some(100)));
        assert_eq!(backlog(env, &topic), 2);
        let second = subscribe("c2").await;
        let stats =
            wait_for("the second batch out", || consumer_stats(env, &topic), |stats| counts(stats, "c2").0 == Some(10));
        assert_eq!(counts(&stats, "c2"), (Some(10), Some(0), Some(10)));
        assert_eq!(counts(&stats, "c1").0, Some(100));
        assert_eq!(values(&receive_messages(&second, 10).await), numbered(100..110));
        assert_eq!(values(&receive_messages(&first, 100).await), numbered(0..100));
        for consumer in [&first, &second] {
            assert_quiet(consumer, Duration::from_millis(500)).await;
        }
        client.close().await.unwrap();
    });
}

/// The properties of a subscription, which no Java or Go test checks against a broker: the broker keeps those of the
/// consumer that creates the subscription, as `pulsar-admin topics get-subscription-properties` shows them, and neither
/// later consumers' nor the topic's unloading changes them. A consumer's own properties are its metadata.
fn a_subscription_keeps_the_properties_it_was_created_with(env: &Env) {
    let topic = topic(env, "properties", 0);
    let properties = || env.stats(&topic)["subscriptions"][SUBSCRIPTION]["subscriptionProperties"].clone();
    let created = serde_json::json!({"a": "1", "b": "2"});
    block_on(async {
        let client = client().await;
        let subscribe = async |properties: &[(&str, &str)]| {
            let consumer =
                properties.iter().fold(consumer(&client, &topic).property("m", "x"), |consumer, (key, value)| {
                    consumer.subscription_property(*key, *value)
                });
            consumer.subscribe().await.unwrap()
        };
        let first = subscribe(&[("a", "1"), ("b", "2")]).await;
        let stats = env.stats(&topic);
        let subscription = &stats["subscriptions"][SUBSCRIPTION];
        assert_eq!(subscription["subscriptionProperties"], created, "{subscription}");
        assert_eq!(subscription["consumers"][0]["metadata"], serde_json::json!({"m": "x"}), "{subscription}");
        let shown = env.admin(&["topics", "get-subscription-properties", &topic, "-s", SUBSCRIPTION]);
        assert_eq!(serde_json::from_str::<serde_json::Value>(&shown).unwrap(), created);
        first.close().await.unwrap();
        for later in [&[("a", "9"), ("c", "3")][..], &[]] {
            let consumer = subscribe(later).await;
            assert_eq!(properties(), created, "after a consumer with {later:?}");
            consumer.close().await.unwrap();
        }
        env.admin(&["topics", "unload", &topic]);
        let consumer = subscribe(&[("a", "9")]).await;
        assert_eq!(properties(), created, "after the topic was unloaded");
        consumer.close().await.unwrap();
        client.close().await.unwrap();
    });
}
