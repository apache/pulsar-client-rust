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

//! Classic consumers over real loopback sockets, against the simulated world of `apache-pulsar-testkit`, in the
//! three APIs, with the classic producer.
//!
//! The consumer's decisions are tested deterministically in the protocol crate, and its task in
//! `apache-pulsar-core`'s tests; these tests check what this crate adds: the builder, its checks and its defaults, the
//! messages, and the consumer's operations end to end, ported from Java's and Go's tests of their consumers.

use std::collections::{BTreeSet, HashMap};
use std::ops::{Range, RangeInclusive};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use apache_pulsar_protocol::hash::murmur3_32;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::command_get_topics_of_namespace::Mode;
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::proto::{self, KeySharedMode, MessageMetadata, ServerError};
use apache_pulsar_testkit::scalable::World;
use apache_pulsar_testkit::server::WorldServer;
use futures_util::FutureExt;

use crate::pattern::TopicsPattern;
use crate::producer_tests::{local_client, on_another_thread, run, wait_until};
use crate::{
    CompressionType, ConsumerEventListener, ErrorKind, GenericValue, KeySharedPolicy, KeyValue, Message, MessageId,
    MessageRouter, PulsarClient, RegexSubscriptionMode, RoutedMessage, Schema, SubscriptionInitialPosition,
    SubscriptionType, blocking, local,
};

pub(crate) const TOPIC: &str = "persistent://acme/sales/orders";
pub(crate) const PARTITIONED: &str = "persistent://acme/sales/partitioned";
pub(crate) const NON_PERSISTENT: &str = "non-persistent://acme/sales/clicks";
pub(crate) const RETURNS: &str = "persistent://acme/billing/returns";
pub(crate) const SUBSCRIPTION: &str = "audit";

/// A world with [`TOPIC`], [`RETURNS`] and [`NON_PERSISTENT`], which aren't partitioned, and [`PARTITIONED`], which has
/// three partitions.
pub(crate) fn world() -> World {
    let mut world = World::default();
    world.create_legacy_topic(TOPIC, 0);
    world.create_legacy_topic(RETURNS, 0);
    world.create_legacy_topic(NON_PERSISTENT, 0);
    world.create_legacy_topic(PARTITIONED, 3);
    world
}

/// A string consumer of [`TOPIC`]'s [`SUBSCRIPTION`], of `kind`.
fn builder(client: &local::PulsarClient, kind: SubscriptionType) -> local::ConsumerBuilder<String> {
    builder_on(client, [TOPIC], kind)
}

/// A string consumer of [`SUBSCRIPTION`] on `topics`, of `kind`.
fn builder_on<const N: usize>(
    client: &local::PulsarClient,
    topics: [&str; N],
    kind: SubscriptionType,
) -> local::ConsumerBuilder<String> {
    client.new_consumer(Schema::string()).topics(topics).subscription_name(SUBSCRIPTION).subscription_type(kind)
}

/// A producer of [`TOPIC`] that sends each message as an entry of its own.
pub(crate) async fn producer(client: &local::PulsarClient) -> local::Producer<String> {
    client.new_producer(Schema::string()).topic(TOPIC).enable_batching(false).create().await.unwrap()
}

/// `msg-i`, for each `i` of `range`.
pub(crate) fn numbered(range: Range<usize>) -> Vec<String> {
    range.map(|i| format!("msg-{i}")).collect()
}

/// Sends `values`, one after the other, and returns their ids.
pub(crate) async fn send_each(producer: &local::Producer<String>, values: &[String]) -> Vec<MessageId> {
    let mut ids = Vec::new();
    for value in values {
        ids.push(producer.send(value.clone()).await.unwrap());
    }
    ids
}

/// Sends `values` together, which a producer that batches puts in one batch, and returns their ids.
pub(crate) async fn send_batch(producer: &local::Producer<String>, values: &[String]) -> Vec<MessageId> {
    let sends = values.iter().map(|value| producer.send(value.clone()));
    let ids: Vec<MessageId> = futures_util::future::join_all(sends).await.into_iter().map(Result::unwrap).collect();
    let entry = |id: &MessageId| (id.0.ledger_id, id.0.entry_id);
    assert!(ids.iter().all(|id| entry(id) == entry(&ids[0])), "one batch: {ids:?}");
    ids
}

/// The next message, which comes within 10 seconds.
async fn next(consumer: &local::Consumer<String>) -> Message<String> {
    let message = consumer.receive_timeout(Duration::from_secs(10)).await.unwrap();
    message.expect("a message within 10 seconds")
}

/// The next `count` messages.
async fn receive_messages(consumer: &local::Consumer<String>, count: usize) -> Vec<Message<String>> {
    let mut messages = Vec::new();
    for _ in 0..count {
        messages.push(next(consumer).await);
    }
    messages
}

/// The values of the next `count` messages.
async fn receive(consumer: &local::Consumer<String>, count: usize) -> Vec<String> {
    values(&receive_messages(consumer, count).await)
}

/// The messages that `consumers` get, each with its consumer's index, until they got `count` of them, within 10
/// seconds.
async fn receive_from(consumers: &[local::Consumer<String>], count: usize) -> Vec<(usize, Message<String>)> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut received = Vec::new();
    while received.len() < count {
        assert!(Instant::now() < deadline, "{} messages of {count} within 10 seconds", received.len());
        for (at, consumer) in consumers.iter().enumerate() {
            while let Some(message) = consumer.receive_timeout(Duration::from_millis(10)).await.unwrap() {
                received.push((at, message));
            }
        }
    }
    received
}

pub(crate) fn values(messages: &[Message<String>]) -> Vec<String> {
    messages.iter().map(|message| message.value().unwrap()).collect()
}

fn pairs(key_values: &[proto::KeyValue]) -> Vec<(&str, &str)> {
    key_values.iter().map(|kv| (kv.key.as_str(), kv.value.as_str())).collect()
}

/// The messages that `subscription` of [`TOPIC`] has not acknowledged.
fn backlog(server: &WorldServer, subscription: &str) -> usize {
    server.world.borrow().backlog(TOPIC, 0, subscription)
}

/// Hears the news of a Failover subscription's active consumer, for the test to read: `(active, topic, partition)`.
#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<(bool, String, i32)>>>);

impl ConsumerEventListener for Events {
    fn became_active(&mut self, topic: &str, partition: i32) {
        self.0.lock().unwrap().push((true, topic.to_string(), partition));
    }

    fn became_inactive(&mut self, topic: &str, partition: i32) {
        self.0.lock().unwrap().push((false, topic.to_string(), partition));
    }
}

impl Events {
    /// The last news, which is of [`TOPIC`]: whether the consumer is active there.
    fn last(&self) -> Option<bool> {
        self.0.lock().unwrap().last().map(|(active, topic, partition)| {
            assert_eq!((topic.as_str(), *partition), (TOPIC, -1));
            *active
        })
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
}

/// Java `ConsumerBuilderImplTest` (the topic or the subscription name missing or blank, the consumer name blank, a
/// property's key or value blank, the priority level negative, `testMaxAcknowledgmentGroupSizeInvalid`),
/// `UnAcknowledgedMessagesTimeoutTest.testAckTimeoutMinValue`, `ConsumerConfigurationTest`'s read-compacted checks, and
/// Go `TestConsumerWithInvalidConf` and `TestConsumerWithInvalidPriorityLevel`: `subscribe` refuses invalid settings
/// with `InvalidConfiguration`, before it asks the broker anything. Go `TestConsumerNegativeReceiverQueueSize` turned
/// round: the size can't be negative, and a queue of none is refused. Of several topics, Java
/// `ConsumerBuilderImplTest`'s `testConsumerBuilderImplWhenTopicNamesVarargsHasBlankTopic`,
/// `testConsumerBuilderImplWhenTopicNamesIsEmpty` and `testConsumerBuilderImplWhenTopicNamesHasBlankTopic`,
/// `TopicsConsumerImplTest.testTopicsNameSubscribeWithBuilderFail`, `MultiTopicsConsumerImplTest.testValidTopicNames`
/// and `MultiTopicsConsumerTest.testSameTopics`: no topic, a blank or an invalid one, or one under two names. As
/// `TopicsConsumerImplTest.testResubscribeSameTopic` refuses to add a partition of a topic that the consumer has, a
/// list with both is refused. Of a pattern, Java `PatternTopicsConsumerImplTest`
/// `testPatternTopicsSubscribeWithBuilderFail`: a blank one, or one along with a topic, or with several. Then Java
/// `testInvalidSequence`: a closed client subscribes nothing.
#[test]
fn subscribe_refuses_invalid_settings() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let exclusive = || builder(&client, SubscriptionType::Exclusive);
        let key_shared = |ranges: Vec<RangeInclusive<u16>>| {
            let policy = KeySharedPolicy::sticky_hash_range(ranges);
            builder(&client, SubscriptionType::KeyShared).key_shared_policy(policy)
        };
        let invalid = [
            (client.new_consumer(Schema::string()).subscription_name(SUBSCRIPTION), "a topic is required"),
            (exclusive().topic(" "), "a topic is required"),
            (exclusive().topics([RETURNS, ""]), "a topic is required"),
            (
                client.new_consumer(Schema::string()).topics([""; 0]).subscription_name(SUBSCRIPTION),
                "a topic is required",
            ),
            (exclusive().topic("topic://acme/sales/orders"), "a scalable topic"),
            (exclusive().topic("persistent://acme/invalid-topic"), "persistent://acme/invalid-topic"),
            (exclusive().topic("acme/sales/orders"), "twice"),
            (exclusive().topic("persistent://acme/sales/orders-partition-1"), "the topic it is a partition of"),
            (exclusive().topics_pattern(PATTERN), "not both"),
            (matching(&client, PATTERN).topics([TOPIC, RETURNS]), "not both"),
            (matching(&client, ""), "can't be blank"),
            (matching(&client, "acme/sales/(?!orders).*"), "look-around"),
            (client.new_consumer(Schema::string()).topic(TOPIC), "a subscription name is required"),
            (exclusive().subscription_name(" "), "a subscription name is required"),
            (matching(&client, PATTERN).subscription_name(""), "a subscription name is required"),
            (exclusive().key_shared_policy(KeySharedPolicy::auto_split_hash_range()), "Key_Shared policy needs"),
            (builder(&client, SubscriptionType::Shared).read_compacted(true), "reading compacted"),
            (exclusive().topic(NON_PERSISTENT).read_compacted(true), "reading compacted"),
            (
                builder_on(&client, [NON_PERSISTENT], SubscriptionType::Exclusive).read_compacted(true),
                "reading compacted",
            ),
            (
                matching(&client, PATTERN)
                    .subscription_type(SubscriptionType::Exclusive)
                    .subscription_topics_mode(RegexSubscriptionMode::AllTopics)
                    .read_compacted(true),
                "reading compacted",
            ),
            (exclusive().consumer_event_listener(Events::default()), "listener needs"),
            (exclusive().consumer_name(" "), "consumer name"),
            (exclusive().receiver_queue_size(0), "receiver queue size"),
            (exclusive().ack_timeout(Duration::from_millis(999)), "ack timeout must be"),
            (exclusive().ack_timeout_tick_time(Duration::from_millis(99)), "tick time"),
            (exclusive().max_acknowledgment_group_size(0), "group size"),
            (exclusive().priority_level(-1), "priority level"),
            (exclusive().property("", "value"), "property's key and value"),
            (exclusive().property("key", " "), "property's key and value"),
            (exclusive().auto_update_partitions_interval(Duration::ZERO), "interval of the partition updates"),
            (key_shared(Vec::new()), "must not be empty"),
            (key_shared(vec![RangeInclusive::new(10, 5)]), "ends before it starts"),
            (key_shared(vec![0..=10, 5..=20]), "overlap"),
        ];
        for (builder, what) in invalid {
            let error = builder.subscribe().await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error}");
            assert!(error.to_string().contains(what), "{what}: {error}");
        }
        // A key/value schema with a part that reads any schema: a consumer reads key/value messages whole.
        let parts = Schema::key_value(Schema::auto_consume(), Schema::string());
        let schema = client.new_consumer(parts).topic(TOPIC).subscription_name(SUBSCRIPTION).subscribe().await;
        assert_eq!(schema.unwrap_err().kind(), ErrorKind::InvalidConfiguration);
        assert_eq!(server.received(Type::PARTITIONED_METADATA), 0);
        assert_eq!(server.received(Type::GET_TOPICS_OF_NAMESPACE), 0);
        assert_eq!(server.received(Type::SUBSCRIBE), 0);

        client.close().await.unwrap();
        let closed = exclusive().subscribe().await.unwrap_err();
        assert_eq!(closed.kind(), ErrorKind::AlreadyClosed);
    });
}

/// Java `ConsumerBuilderImplTest.testLoadConfNotModified`'s defaults and
/// `ConsumerImplTest.testAutoGenerateConsumerName`: an Exclusive subscription from the latest message, 1000 permits,
/// and five random letters and digits for a name. Then Go `TestConsumerName`: a name given is the consumer's.
#[test]
fn a_consumer_subscribes_with_java_v4s_defaults() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let builder = client.new_consumer(Schema::string()).topic("acme/sales/orders").subscription_name(SUBSCRIPTION);
        assert!(format!("{builder:?}").starts_with("ConsumerBuilder"));
        let consumer = builder.subscribe().await.unwrap();
        assert_eq!((consumer.topic(), consumer.subscription()), (TOPIC, SUBSCRIPTION));
        let name = consumer.consumer_name();
        assert!(name.len() == 5 && name.bytes().all(|b| b.is_ascii_alphanumeric()), "{name}");
        assert!(format!("{consumer:?}").contains(name));
        wait_until("the consumer asks for messages", || server.received(Type::FLOW) == 1).await;
        {
            let world = server.world.borrow();
            let subscribe = &world.received(Type::SUBSCRIBE)[0].subscribe;
            assert_eq!((subscribe.topic.as_str(), subscribe.subscription.as_str()), (TOPIC, SUBSCRIPTION));
            assert_eq!((subscribe.subType, subscribe.initialPosition()), (SubType::Exclusive, InitialPosition::Latest));
            assert_eq!(subscribe.consumer_name.as_deref(), Some(name));
            assert_eq!((subscribe.read_compacted, subscribe.priority_level), (None, None));
            assert!(subscribe.metadata.is_empty() && subscribe.subscription_properties.is_empty());
            assert!(!subscribe.keySharedMeta.is_set());
            assert_eq!(world.received(Type::FLOW)[0].flow.messagePermits, 1000);
        }
        // Each consumer picks a name of its own.
        let other = client.new_consumer(Schema::string()).topic(TOPIC).subscription_name("other").subscribe().await;
        assert_ne!(other.unwrap().consumer_name(), name);
        let named = client.new_consumer(Schema::string()).topic(TOPIC).subscription_name("named");
        let named = named.consumer_name("test-consumer-name").subscribe().await.unwrap();
        assert_eq!(named.consumer_name(), "test-consumer-name");
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerMetadata`, Java `ConsumerBuilderImplTest.testConsumerBuilderImplWhenPropertiesAreCorrect`, and Java
/// `ConsumerConfigurationTest`'s read-compacted subscriptions: the builder's settings reach the broker with the
/// subscribe.
#[test]
fn the_builders_settings_reach_the_broker() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let shared = builder(&client, SubscriptionType::Shared)
            .subscription_initial_position(SubscriptionInitialPosition::Earliest)
            .consumer_name("auditor")
            .receiver_queue_size(7)
            .priority_level(1)
            .property("key1", "value1")
            .subscription_property("team", "audit")
            .acknowledgment_group_time(Duration::ZERO)
            .max_acknowledgment_group_size(10);
        let _shared = shared.subscribe().await.unwrap();
        let named = |name: &str| client.new_consumer(Schema::string()).topic(TOPIC).subscription_name(name);
        let failover = named("compacted").subscription_type(SubscriptionType::Failover).read_compacted(true);
        let _compacted = failover.subscribe().await.unwrap();
        let _exclusive = named("exclusive-compacted").read_compacted(true).subscribe().await.unwrap();
        let sticky = KeySharedPolicy::sticky_hash_range([0..=99, 200..=299]).allow_out_of_order_delivery(true);
        let by_key = named("sticky").subscription_type(SubscriptionType::KeyShared).key_shared_policy(sticky);
        let _sticky = by_key.subscribe().await.unwrap();
        let auto_split = named("auto-split").subscription_type(SubscriptionType::KeyShared);
        let _auto_split = auto_split.subscribe().await.unwrap();

        wait_until("each consumer asks for messages", || server.received(Type::FLOW) == 5).await;
        let world = server.world.borrow();
        let subscribes = world.received(Type::SUBSCRIBE);
        let shared = &subscribes[0].subscribe;
        assert_eq!((shared.subType, shared.initialPosition()), (SubType::Shared, InitialPosition::Earliest));
        assert_eq!((shared.consumer_name.as_deref(), shared.priority_level), (Some("auditor"), Some(1)));
        assert_eq!(pairs(&shared.metadata), [("key1", "value1")]);
        assert_eq!(pairs(&shared.subscription_properties), [("team", "audit")]);
        let flows = world.received(Type::FLOW);
        let permits = flows.iter().find(|flow| flow.flow.consumer_id == shared.consumer_id).unwrap();
        assert_eq!(permits.flow.messagePermits, 7);
        let compacted = &subscribes[1].subscribe;
        assert_eq!((compacted.subType, compacted.read_compacted), (SubType::Failover, Some(true)));
        assert_eq!(subscribes[2].subscribe.read_compacted, Some(true));
        let sticky = subscribes[3].subscribe.keySharedMeta.as_option().unwrap();
        assert_eq!((sticky.keySharedMode, sticky.allowOutOfOrderDelivery), (KeySharedMode::STICKY, Some(true)));
        let ranges: Vec<(i32, i32)> = sticky.hashRanges.iter().map(|range| (range.start, range.end)).collect();
        assert_eq!(ranges, [(0, 99), (200, 299)]);
        let auto_split = subscribes[4].subscribe.keySharedMeta.as_option().unwrap();
        assert_eq!(
            (auto_split.keySharedMode, auto_split.allowOutOfOrderDelivery),
            (KeySharedMode::AUTO_SPLIT, Some(false))
        );
        assert!(auto_split.hashRanges.is_empty());
    });
}

/// Go `TestProducerConsumer`, `TestConsumerEventTime`, `TestProducerName` and `TestBatchMessageReceive`, then
/// `TestConsumerWithoutEventTime`: a message carries what its producer set, and the messages of a batch come in order,
/// each with its own id. A message that the broker replicated from another cluster says which.
#[test]
fn a_message_carries_what_its_producer_set() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        let producer = client.new_producer(Schema::string()).topic(TOPIC).producer_name("test-producer-name");
        let producer = producer.create().await.unwrap();
        let event_time = UNIX_EPOCH + Duration::from_millis(5);
        let before = SystemTime::now() - Duration::from_millis(1);
        let message = producer.new_message().value("test".into()).key("pulsar").property("key-1", "pulsar-1");
        let lone = message.event_time(event_time).send().await.unwrap();
        let batch = send_batch(&producer, &numbered(0..10)).await;

        let message = consumer.receive().await.unwrap();
        assert_eq!((message.id(), message.value().unwrap().as_str()), (&lone, "test"));
        assert_eq!((message.data(), message.size(), message.key()), (&b"test"[..], 4, Some("pulsar")));
        assert_eq!(message.properties().collect::<Vec<_>>(), [("key-1", "pulsar-1")]);
        assert_eq!(message.event_time(), Some(event_time));
        assert!(before <= message.publish_time() && message.publish_time() <= SystemTime::now());
        assert_eq!((message.sequence_id(), message.producer_name()), (0, "test-producer-name"));
        assert_eq!((message.topic(), message.redelivery_count(), message.replicated_from()), (TOPIC, 0, None));
        // Its id names its topic, and the one the producer returned doesn't.
        assert_eq!((message.id().topic(), lone.topic()), (Some(TOPIC), None));
        assert!(format!("{message:?}").contains("pulsar"));
        assert_eq!(message.clone().id(), &lone);
        for (i, id) in batch.iter().enumerate() {
            let message = next(&consumer).await;
            assert_eq!((message.id(), message.value().unwrap()), (id, format!("msg-{i}")));
            assert_eq!((message.sequence_id(), message.event_time()), (i as u64 + 1, None));
        }
        let replicated = MessageMetadata { replicated_from: Some("east".into()), ..Default::default() };
        server.with(|w| w.publish_raw(TOPIC, 0, replicated, "x".into()));
        assert_eq!(next(&consumer).await.replicated_from(), Some("east"));
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerCompression` and `TestConsumerMultiCompressions`: the consumer reads, in order, what producers
/// compressed with each codec, in batches and not. Then `TestConsumerCompressionWithBatches`: a batch that a flush
/// sends.
#[test]
fn a_consumer_reads_what_each_codec_compressed() {
    use CompressionType::{Lz4, Snappy, Zlib, Zstd};
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        for codec in [Zlib, Lz4, Zstd, Snappy] {
            let compressed = |batching: bool| {
                let producer = client.new_producer(Schema::string()).topic(TOPIC).compression_type(codec);
                producer.enable_batching(batching).create()
            };
            send_batch(&compressed(true).await.unwrap(), &numbered(0..10)).await;
            send_each(&compressed(false).await.unwrap(), &numbered(10..20)).await;
            assert_eq!(receive(&consumer, 20).await, numbered(0..20), "{codec:?}");
        }
        let delayed = client.new_producer(Schema::string()).topic(TOPIC).compression_type(Zlib);
        let delayed = delayed.batching_max_publish_delay(Duration::from_secs(60)).create().await.unwrap();
        let sends = futures_util::future::join_all(numbered(0..100).into_iter().map(|value| delayed.send(value)));
        let (ids, flushed) = futures_util::future::join(sends, delayed.flush()).await;
        flushed.unwrap();
        let entries: BTreeSet<(i64, i64)> =
            ids.into_iter().map(|id| id.unwrap().0).map(|id| (id.ledger_id, id.entry_id)).collect();
        assert_eq!(entries.len(), 1, "one batch: {entries:?}");
        assert_eq!(receive(&consumer, 100).await, numbered(0..100));
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerFlow`: a consumer whose receiver queue holds four messages gets all of a hundred, in order.
#[test]
fn a_consumer_with_a_small_receiver_queue_gets_every_message() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).receiver_queue_size(4).subscribe().await.unwrap();
        send_each(&producer(&client).await, &numbered(0..100)).await;
        assert_eq!(receive(&consumer, 100).await, numbered(0..100));
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerSubscriptionEarliestPosition`: a new subscription from the earliest message gets what the topic
/// had before it; one from the latest, the default, only what comes after.
#[test]
fn a_new_subscription_starts_at_its_initial_position() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = producer(&client).await;
        send_each(&producer, &["msg-1-content-1".into(), "msg-1-content-2".into()]).await;
        let earliest = builder(&client, SubscriptionType::Exclusive)
            .subscription_initial_position(SubscriptionInitialPosition::Earliest)
            .subscribe()
            .await
            .unwrap();
        assert_eq!(receive(&earliest, 1).await, ["msg-1-content-1"]);
        let latest = client.new_consumer(Schema::string()).topic(TOPIC).subscription_name("latest").subscribe().await;
        let latest = latest.unwrap();
        assert!(latest.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        producer.send("msg-1-content-3".into()).await.unwrap();
        assert_eq!(receive(&latest, 1).await, ["msg-1-content-3"]);
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerReceiveTimeout`, as Java `PersistentTopicE2ETest.testReceiveWithTimeout` has it: a receive with a
/// timeout gives nothing when no message comes within it, which isn't an error, and the message once one comes.
#[test]
fn a_receive_with_a_timeout_gives_nothing_when_no_message_comes() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        let start = Instant::now();
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        assert!(start.elapsed() >= Duration::from_millis(100));
        producer(&client).await.send("test".into()).await.unwrap();
        assert_eq!(receive(&consumer, 1).await, ["test"]);
        assert!(consumer.receive_timeout(Duration::from_millis(10)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerReceiveErrAfterClose`, and Java `testFailReceiveAsyncOnConsumerClose` and
/// `testReceiveAsyncCompletedWhenClosing`: a receive waiting fails once the consumer closes, and so does whatever is
/// asked of it after, but another close. The consumer of each of the `partitions` of `topic` closes on the broker.
fn a_closed_consumer_fails_what_waits_and_what_follows_on(topic: &str, partitions: usize) {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, [topic], SubscriptionType::Exclusive).subscribe().await.unwrap();
        let producer = client.new_producer(Schema::string()).topic(topic).create().await.unwrap();
        producer.send("a".into()).await.unwrap();
        let a = next(&consumer).await;
        let mut waiting = Box::pin(consumer.receive());
        assert!(waiting.as_mut().now_or_never().is_none());
        server.with(|w| w.hold_last_message_ids = true);
        let mut asking = Box::pin(consumer.last_message_ids());
        assert!(asking.as_mut().now_or_never().is_none());
        consumer.clone().close().await.unwrap();
        let closed = ErrorKind::AlreadyClosed;
        let ended = compio::time::timeout(Duration::from_secs(10), waiting).await;
        assert_eq!(ended.expect("the receive ends within 10 seconds").unwrap_err().kind(), closed);
        let ended = compio::time::timeout(Duration::from_secs(10), asking).await;
        assert_eq!(ended.expect("the call ends within 10 seconds").unwrap_err().kind(), closed);

        assert_eq!(consumer.receive().await.unwrap_err().kind(), closed);
        assert_eq!(consumer.receive_timeout(Duration::from_secs(1)).await.unwrap_err().kind(), closed);
        assert_eq!(consumer.acknowledge(a.id()).await.unwrap_err().kind(), closed);
        assert_eq!(consumer.acknowledge_list(&[a.id().clone()]).await.unwrap_err().kind(), closed);
        assert_eq!(consumer.acknowledge_cumulative(a.id()).await.unwrap_err().kind(), closed);
        assert_eq!(consumer.negative_acknowledge(a.id()).unwrap_err().kind(), closed);
        assert_eq!(consumer.redeliver_unacknowledged_messages().unwrap_err().kind(), closed);
        assert_eq!(consumer.seek(a.id()).await.unwrap_err().kind(), closed);
        assert_eq!(consumer.last_message_ids().await.unwrap_err().kind(), closed);
        assert_eq!(consumer.unsubscribe().await.unwrap_err().kind(), closed);
        consumer.close().await.unwrap();
        assert_eq!(server.received(Type::CLOSE_CONSUMER), partitions);
        client.close().await.unwrap();
    });
}

#[test]
fn a_closed_consumer_fails_what_waits_and_what_follows() {
    a_closed_consumer_fails_what_waits_and_what_follows_on(TOPIC, 1);
}

#[test]
fn a_closed_consumer_on_a_partitioned_topic_fails_what_waits_and_what_follows() {
    a_closed_consumer_fails_what_waits_and_what_follows_on(PARTITIONED, 3);
}

/// Go `TestConsumerKeepReconnectingAndThenCallClose`: a consumer whose broker went keeps subscribing again, and closes
/// all the same. Then Go `TestConsumerConnectError`: a consumer whose broker can't be reached doesn't subscribe.
#[test]
fn a_consumer_whose_broker_went_still_closes() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        drop(server);
        compio::time::sleep(Duration::from_millis(100)).await;
        compio::time::timeout(Duration::from_secs(10), consumer.close()).await.unwrap().unwrap();
        client.close().await.unwrap();

        let unreachable = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let client = local::PulsarClient::builder()
            .service_url(format!("pulsar://127.0.0.1:{unreachable}"))
            .operation_timeout(Duration::from_millis(500))
            .build()
            .await
            .unwrap();
        let error = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout, "{error}");
    });
}

/// Go `TestConsumerAck`: on a Shared subscription, the messages acknowledged don't come again to the next consumer, and
/// the others do. Go `TestAckWithMessageID`: an id restored from its bytes acknowledges its message. Java
/// `ConsumerAckTest.testIndividualAckList`: a list of ids, of messages alone and in a batch, acknowledges them all.
#[test]
fn acknowledged_messages_dont_come_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        let producer = producer(&client).await;
        send_each(&producer, &numbered(0..20)).await;
        for (i, value) in numbered(0..20).into_iter().enumerate() {
            let message = next(&consumer).await;
            assert_eq!(message.value().unwrap(), value);
            if i < 10 {
                consumer.acknowledge(message.id()).await.unwrap();
            }
        }
        consumer.close().await.unwrap();

        let consumer = builder(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        let mut ids = Vec::new();
        for value in numbered(10..20) {
            let message = next(&consumer).await;
            assert_eq!(message.value().unwrap(), value);
            ids.push(MessageId::from_bytes(&message.id().to_bytes()).unwrap());
        }
        consumer.acknowledge(&ids.pop().unwrap()).await.unwrap();
        wait_until("the ack restored from bytes reached the broker", || backlog(&server, SUBSCRIPTION) == 9).await;
        let batching = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        batching.send("alone".into()).await.unwrap();
        send_batch(&batching, &numbered(20..29)).await;
        for _ in 0..10 {
            ids.push(next(&consumer).await.id().clone());
        }
        consumer.acknowledge_list(&ids).await.unwrap();
        wait_until("the acks reached the broker", || backlog(&server, SUBSCRIPTION) == 0).await;
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerNoBatchCumulativeAck`: a cumulative ack acknowledges every message up to its own. Go
/// `TestConsumerBatchCumulativeAck`: one at the end of a batch acknowledges the batch, and one in a batch acknowledges
/// the batches before. Java `ConsumerAckTest.testCumulativeAck`: one of the last message leaves no backlog. Go
/// `TestConsumerAckCumulativeOnSharedSubShouldFailed` and Java `testCannotUseAcknowledgeCumulative`: a Shared or
/// `Key_Shared` consumer can't make one.
#[test]
fn a_cumulative_ack_acknowledges_every_message_up_to_its_own() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        send_each(&producer(&client).await, &numbered(0..20)).await;
        for i in 0..20 {
            let message = next(&consumer).await;
            if i == 9 {
                consumer.acknowledge_cumulative(message.id()).await.unwrap();
            }
        }
        consumer.close().await.unwrap();
        let consumer = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        assert_eq!(receive(&consumer, 10).await, numbered(10..20));
        consumer.close().await.unwrap();

        let exclusive = |name: &str| client.new_consumer(Schema::string()).topic(TOPIC).subscription_name(name);
        let c1 = exclusive("sub-1").subscribe().await.unwrap();
        let c2 = exclusive("sub-2").subscribe().await.unwrap();
        let batching = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        send_batch(&batching, &numbered(0..10)).await;
        send_batch(&batching, &numbered(10..20)).await;
        for i in 0..20 {
            let (m1, m2) = (next(&c1).await, next(&c2).await);
            if i == 9 {
                c1.acknowledge_cumulative(m1.id()).await.unwrap();
            }
            if i == 10 {
                c2.acknowledge_cumulative(m2.id()).await.unwrap();
            }
        }
        c1.close().await.unwrap();
        c2.close().await.unwrap();
        let c1 = exclusive("sub-1").subscribe().await.unwrap();
        let c2 = exclusive("sub-2").subscribe().await.unwrap();
        let second = receive_messages(&c1, 10).await;
        assert_eq!(values(&second), numbered(10..20));
        // With batch-index acks, on by default, the message acknowledged doesn't come again with its batch; to Go's
        // consumer, which doesn't make them by default, it does.
        assert_eq!(receive(&c2, 9).await, numbered(11..20));
        c1.acknowledge_cumulative(second.last().unwrap().id()).await.unwrap();
        wait_until("the ack reached the broker", || backlog(&server, "sub-1") == 0).await;

        for kind in [SubscriptionType::Shared, SubscriptionType::KeyShared] {
            let consumer = exclusive(&format!("{kind:?}")).subscription_type(kind);
            let consumer = consumer.subscription_initial_position(SubscriptionInitialPosition::Earliest);
            let consumer = consumer.subscribe().await.unwrap();
            let message = next(&consumer).await;
            let refused = consumer.acknowledge_cumulative(message.id()).await.unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::InvalidConfiguration, "{kind:?}");
        }
        client.close().await.unwrap();
    });
}

/// Batch-index acks, on by default as in Java from 4.1: a batch acknowledged in part comes again without the messages
/// acknowledged, from a broker that keeps track of them as 5.0's does, and whole from one that doesn't, as 4.0's. Go
/// `TestConsumerBatchIndexAckDisabled`: without them, the acks of a batch's messages go out once all of them are
/// acknowledged, and the batch comes again whole until then.
#[test]
fn batch_index_acks_are_on_by_default() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let batching = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        let named = |name: &str| client.new_consumer(Schema::string()).topic(TOPIC).subscription_name(name);
        // Acknowledges the first `acked` of the batch of `values` that `consumer` gets, and closes it.
        let acknowledge = async |consumer: local::Consumer<String>, values: &[String], acked: usize| {
            send_batch(&batching, values).await;
            for i in 0..values.len() {
                let message = next(&consumer).await;
                if i < acked {
                    consumer.acknowledge(message.id()).await.unwrap();
                }
            }
            consumer.close().await.unwrap();
        };

        acknowledge(named("indexes").subscribe().await.unwrap(), &numbered(0..3), 2).await;
        let partial = server.with(|w| {
            w.received(Type::ACK).iter().any(|ack| ack.ack.message_id.iter().any(|id| !id.ack_set.is_empty()))
        });
        assert!(partial, "an ack of a message of a batch");
        let consumer = named("indexes").subscribe().await.unwrap();
        assert_eq!(receive(&consumer, 1).await, ["msg-2"]);
        consumer.close().await.unwrap();

        let whole = || named("whole").enable_batch_index_acknowledgment(false).subscribe();
        acknowledge(whole().await.unwrap(), &numbered(3..8), 5).await;
        acknowledge(whole().await.unwrap(), &numbered(8..11), 2).await;
        let consumer = whole().await.unwrap();
        batching.send("done".into()).await.unwrap();
        assert_eq!(receive(&consumer, 4).await, ["msg-8", "msg-9", "msg-10", "done"]);
        consumer.close().await.unwrap();

        server.with(|w| w.batch_index_acks = false);
        acknowledge(named("on-4.0").subscribe().await.unwrap(), &numbered(11..14), 2).await;
        let consumer = named("on-4.0").subscribe().await.unwrap();
        assert_eq!(receive(&consumer, 3).await, numbered(11..14));
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerNack`: on a Shared subscription, the messages negatively acknowledged come again after the delay,
/// in order, and the others don't. Go `TestGetDeliveryCount`: each time a message comes again, its redelivery count is
/// one more.
#[test]
fn negatively_acknowledged_messages_come_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer =
            builder(&client, SubscriptionType::Shared).negative_ack_redelivery_delay(Duration::from_millis(100));
        let consumer = consumer.subscribe().await.unwrap();
        send_each(&producer(&client).await, &numbered(0..20)).await;
        for (i, value) in numbered(0..20).into_iter().enumerate() {
            let message = next(&consumer).await;
            assert_eq!(message.value().unwrap(), value);
            if i % 2 == 0 {
                consumer.acknowledge(message.id()).await.unwrap();
            } else {
                consumer.negative_acknowledge(message.id()).unwrap();
            }
        }
        for count in 1..=3 {
            for i in (1..20).step_by(2) {
                let message = next(&consumer).await;
                assert_eq!((message.value().unwrap(), message.redelivery_count()), (format!("msg-{i}"), count));
                if count < 3 {
                    consumer.negative_acknowledge(message.id()).unwrap();
                } else {
                    consumer.acknowledge(message.id()).await.unwrap();
                }
            }
        }
        wait_until("the acks reached the broker", || backlog(&server, SUBSCRIPTION) == 0).await;
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerWithInterceptors`' negative acks, on an Exclusive subscription: as Java's v4 consumer does there, a
/// negative ack has everything not acknowledged come again, in order, so the messages negatively acknowledged come
/// again and the others don't. The messages that the consumer had queued come again after them, once each.
#[test]
fn on_an_exclusive_subscription_a_negative_ack_has_everything_not_acknowledged_come_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).negative_ack_redelivery_delay(Duration::ZERO);
        let consumer = consumer.subscribe().await.unwrap();
        let producer = producer(&client).await;
        for i in 0..10 {
            let message =
                producer.new_message().value(format!("hello-{i}")).key("pulsar").property("key-1", "pulsar-1");
            message.send().await.unwrap();
        }
        let mut nacked = Vec::new();
        for i in 0..10 {
            let message = next(&consumer).await;
            assert_eq!((message.value().unwrap(), message.key()), (format!("hello-{i}"), Some("pulsar")));
            assert_eq!(message.properties().collect::<Vec<_>>(), [("key-1", "pulsar-1")]);
            if i % 2 == 0 {
                consumer.acknowledge(message.id()).await.unwrap();
            } else {
                nacked.push(message.id().clone());
            }
        }
        for id in &nacked {
            consumer.negative_acknowledge(id).unwrap();
        }
        for i in (1..10).step_by(2) {
            let message = next(&consumer).await;
            assert_eq!((message.value().unwrap(), message.key()), (format!("hello-{i}"), Some("pulsar")));
            consumer.acknowledge(message.id()).await.unwrap();
        }

        send_each(&producer, &numbered(0..5)).await;
        let first = next(&consumer).await;
        consumer.acknowledge(first.id()).await.unwrap();
        let requests = server.received(Type::REDELIVER_UNACKNOWLEDGED_MESSAGES);
        consumer.negative_acknowledge(next(&consumer).await.id()).unwrap();
        let asked = || server.received(Type::REDELIVER_UNACKNOWLEDGED_MESSAGES) > requests;
        wait_until("the consumer asks for the messages again", asked).await;
        assert_eq!(receive(&consumer, 4).await, numbered(1..5));
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

/// Java `UnAcknowledgedMessagesTimeoutTest.testExclusiveSingleAckedNormalTopic`: on an Exclusive subscription, the
/// messages not acknowledged within the ack timeout come again, all of them, and once acknowledged they don't. Then
/// `testExclusiveCumulativeAckedNormalTopic`: nor do the messages a cumulative ack acknowledged.
#[test]
fn the_ack_timeout_has_what_isnt_acknowledged_come_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive)
            .receiver_queue_size(7)
            .ack_timeout(Duration::from_secs(1))
            .ack_timeout_tick_time(Duration::from_millis(100))
            .subscribe()
            .await
            .unwrap();
        let producer = producer(&client).await;
        send_each(&producer, &numbered(0..5)).await;
        assert_eq!(receive(&consumer, 5).await, numbered(0..5));
        let again = next(&consumer).await;
        assert_eq!(again.value().unwrap(), "msg-0");
        send_each(&producer, &numbered(5..10)).await;
        let mut seen = BTreeSet::from([again.value().unwrap()]);
        consumer.acknowledge(again.id()).await.unwrap();
        while seen.len() < 10 {
            let message = next(&consumer).await;
            seen.insert(message.value().unwrap());
            consumer.acknowledge(message.id()).await.unwrap();
        }
        assert_eq!(seen, numbered(0..10).into_iter().collect());

        send_each(&producer, &numbered(10..15)).await;
        let unacknowledged = receive_messages(&consumer, 5).await;
        assert_eq!(values(&unacknowledged), numbered(10..15));
        consumer.acknowledge_cumulative(unacknowledged.last().unwrap().id()).await.unwrap();
        assert!(consumer.receive_timeout(Duration::from_millis(1500)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

/// Java `PerMessageUnAcknowledgedRedeliveryTest.testExclusiveAckedNormalTopic`, `testFailoverAckedNormalTopic` and
/// `testSharedAckedNormalTopic`: each time the ack timeout passes, the messages not acknowledged come again, and those
/// acknowledged don't. On Shared, Java counts the first five of the ten that come again the second time.
fn the_ack_timeout_has_what_isnt_acknowledged_come_again_each_time(kind: SubscriptionType) {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, kind).ack_timeout(Duration::from_secs(1));
        let consumer = consumer.ack_timeout_tick_time(Duration::from_millis(100)).subscribe().await.unwrap();
        let producer = producer(&client).await;
        send_each(&producer, &numbered(0..5)).await;
        assert_eq!(receive(&consumer, 5).await, numbered(0..5));
        send_each(&producer, &numbered(5..10)).await;
        for message in receive_messages(&consumer, 5).await {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        // The first five time out, and come again.
        assert_eq!(receive(&consumer, 5).await, numbered(0..5));
        send_each(&producer, &numbered(10..15)).await;
        assert_eq!(receive(&consumer, 5).await, numbered(10..15));
        // Then the ten not acknowledged.
        let again = receive_messages(&consumer, 10).await;
        assert_eq!(values(&again), [numbered(0..5), numbered(10..15)].concat());
        for message in &again {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        assert!(consumer.receive_timeout(Duration::from_millis(1500)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

#[test]
fn on_exclusive_the_ack_timeout_has_what_isnt_acknowledged_come_again_each_time() {
    the_ack_timeout_has_what_isnt_acknowledged_come_again_each_time(SubscriptionType::Exclusive);
}

#[test]
fn on_failover_the_ack_timeout_has_what_isnt_acknowledged_come_again_each_time() {
    the_ack_timeout_has_what_isnt_acknowledged_come_again_each_time(SubscriptionType::Failover);
}

#[test]
fn on_shared_the_ack_timeout_has_what_isnt_acknowledged_come_again_each_time() {
    the_ack_timeout_has_what_isnt_acknowledged_come_again_each_time(SubscriptionType::Shared);
}

/// Java `redeliverUnacknowledgedMessages`: on a Shared subscription, the messages received and not acknowledged come
/// again, each counted as delivered once more.
#[test]
fn redeliver_unacknowledged_messages_has_them_come_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        send_each(&producer(&client).await, &numbered(0..3)).await;
        let first = next(&consumer).await;
        consumer.acknowledge(first.id()).await.unwrap();
        assert_eq!(receive(&consumer, 2).await, numbered(1..3));
        consumer.redeliver_unacknowledged_messages().unwrap();
        let again = receive_messages(&consumer, 2).await;
        assert_eq!(values(&again), numbered(1..3));
        assert!(again.iter().all(|message| message.redelivery_count() == 1));
        client.close().await.unwrap();
    });
}

/// Java `SubscriptionSeekTest.testSeekIsByReceive`: after a seek to a message, the next message received is the one
/// after it. Go `TestConsumerSeekByTime`: a seek by time moves the subscription back, past the messages acknowledged,
/// and drops what the consumer had queued. The earliest id moves the subscription to the first message, and the latest
/// past the last. A seek to a message's publish time starts at that message. The id may name the topic or not, but not
/// another topic.
#[test]
fn a_seek_moves_the_subscription() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).receiver_queue_size(10).subscribe().await.unwrap();
        let producer = producer(&client).await;
        let ids = send_each(&producer, &numbered(0..30)).await;
        consumer.seek(&ids[5]).await.unwrap();
        assert_eq!(next(&consumer).await.id(), &ids[6]);
        let elsewhere = consumer.seek(&ids[5].with_topic(PARTITIONED).unwrap()).await.unwrap_err();
        assert_eq!(elsewhere.kind(), ErrorKind::InvalidConfiguration);
        for value in numbered(7..25) {
            let message = next(&consumer).await;
            assert_eq!(message.value().unwrap(), value);
            consumer.acknowledge(message.id()).await.unwrap();
        }
        consumer.seek_by_time(SystemTime::now() - Duration::from_secs(100)).await.unwrap();
        assert_eq!(receive(&consumer, 30).await, numbered(0..30));

        consumer.seek(&MessageId::earliest()).await.unwrap();
        assert_eq!(receive(&consumer, 1).await, ["msg-0"]);
        consumer.seek(&MessageId::latest()).await.unwrap();
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        producer.send("after".into()).await.unwrap();
        let after = next(&consumer).await;
        assert_eq!(after.value().unwrap(), "after");
        // The message before it came 100 ms earlier at least.
        consumer.seek_by_time(after.publish_time()).await.unwrap();
        assert_eq!(receive(&consumer, 1).await, ["after"]);
        client.close().await.unwrap();
    });
}

/// Java `SubscriptionSeekTest.testSeekForBatch` and `testSeekForBatchMessageAndSpecifiedBatchIndex`: a consumer whose
/// start is inclusive receives the message it seeks to, wherever it is in its batch of 3 at most. The earliest position
/// gives the first message, and the latest one none, not even the last.
#[test]
fn an_inclusive_consumer_receives_the_message_it_seeks_to() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        let mut ids = Vec::new();
        for batch in numbered(0..10).chunks(3) {
            ids.extend(send_batch(&producer, batch).await);
        }
        let consumer = builder(&client, SubscriptionType::Exclusive).start_message_id_inclusive();
        let consumer = consumer.subscribe().await.unwrap();
        consumer.seek(&MessageId::earliest()).await.unwrap();
        assert_eq!(next(&consumer).await.id(), &ids[0]);
        consumer.seek(&MessageId::latest()).await.unwrap();
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        for (id, value) in ids.iter().zip(numbered(0..10)) {
            consumer.seek(id).await.unwrap();
            let message = next(&consumer).await;
            assert_eq!((message.id(), message.value().unwrap()), (id, value));
        }
        client.close().await.unwrap();
    });
}

/// Java `SimpleProducerConsumerTest.testConsumerStartMessageIdAtExpectedPos`: after a seek to a message, an inclusive
/// consumer receives it first, and another the one after it; then both the rest, in order, and nothing more. With 10 or
/// 100 messages, in batches or not. Java seeks to a message picked at random: here, to the first, to one in the middle,
/// and to the last.
#[test]
fn a_seek_resumes_at_the_message_or_after_it() {
    for (batching, count) in [(true, 10), (true, 100), (false, 10), (false, 100)] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let producer = client.new_producer(Schema::string()).topic(TOPIC).enable_batching(batching);
            let producer = producer.create().await.unwrap();
            let mut ids = Vec::new();
            for batch in numbered(0..count).chunks(if batching { 7 } else { 1 }) {
                ids.extend(send_batch(&producer, batch).await);
            }
            let exclusive = builder(&client, SubscriptionType::Exclusive);
            let inclusive = builder(&client, SubscriptionType::Exclusive).subscription_name("inclusive");
            for (consumer, after) in [(exclusive, 1), (inclusive.start_message_id_inclusive(), 0)] {
                let consumer = consumer.subscribe().await.unwrap();
                for at in [0, count / 2, count - 1] {
                    consumer.seek(&ids[at]).await.unwrap();
                    let expected = numbered(at + after..count);
                    assert_eq!(receive(&consumer, expected.len()).await, expected);
                    assert!(consumer.receive_timeout(Duration::from_millis(20)).await.unwrap().is_none());
                }
            }
            client.close().await.unwrap();
        });
    }
}

/// Go `TestConsumerSeek`: an inclusive consumer that seeks back to a message it acknowledged receives it next, ahead of
/// those it had queued.
#[test]
fn a_seek_back_to_an_acknowledged_message_receives_it_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).receiver_queue_size(10);
        let consumer = consumer.start_message_id_inclusive().subscribe().await.unwrap();
        let ids = send_each(&producer(&client).await, &numbered(0..60)).await;
        for message in receive_messages(&consumer, 40).await {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        consumer.seek(&ids[25]).await.unwrap();
        assert_eq!(receive(&consumer, 1).await, ["msg-25"]);
        client.close().await.unwrap();
    });
}

/// A seek fails as Java's v4 seek does: while another one is under way; when the connection goes before the broker
/// answers, which leaves the subscription moved or not; when the broker refuses it; and when the consumer doesn't
/// subscribe again within the operation timeout, as it must to send it.
#[test]
fn a_seek_fails_as_javas_does() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local::PulsarClient::builder()
            .service_url(server.url())
            .operation_timeout(Duration::from_secs(1))
            .build()
            .await
            .unwrap();
        let consumer = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        server.with(|w| w.hold_seeks = true);
        let earliest = MessageId::earliest();
        let mut seeking = Box::pin(consumer.seek(&earliest));
        assert!(seeking.as_mut().now_or_never().is_none());
        let again = consumer.seek_by_time(UNIX_EPOCH).await.unwrap_err();
        assert_eq!(again.kind(), ErrorKind::Other);
        assert!(again.to_string().contains("another seek is under way"), "{again}");

        wait_until("the broker has the seek", || server.received(Type::SEEK) == 1).await;
        server.with(|w| {
            for conn in w.open_connections() {
                w.kill(conn);
            }
            w.hold_seeks = false;
            w.release_seeks();
        });
        assert_eq!(seeking.await.unwrap_err().kind(), ErrorKind::NotConnected);

        wait_until("the consumer subscribes again", || server.received(Type::SUBSCRIBE) == 2).await;
        server.with(|w| w.fail_seeks.push_back(ServerError::UnknownError));
        assert_eq!(consumer.seek(&earliest).await.unwrap_err().kind(), ErrorKind::Other);

        server.with(|w| {
            w.hold_subscribes = true;
            w.unload(TOPIC, 0);
        });
        wait_until("the consumer subscribes again", || server.received(Type::SUBSCRIBE) == 3).await;
        assert_eq!(consumer.seek_by_time(UNIX_EPOCH).await.unwrap_err().kind(), ErrorKind::Timeout);
        client.close().await.unwrap();
    });
}

/// The last message id of [`TOPIC`], which it names.
async fn last_id(consumer: &local::Consumer<String>) -> MessageId {
    let ids = consumer.last_message_ids().await.unwrap();
    assert_eq!(ids.iter().map(MessageId::topic).collect::<Vec<_>>(), [Some(TOPIC)]);
    ids[0].clone()
}

/// Go `TestConsumerGetLastMessageIDs`, and what Java `TopicReaderTest.testHasMessageAvailable` checks of a last message
/// id: it is the id of the last message, sent alone by a producer that batches, in a batch, or by one that doesn't
/// batch, and it names the topic. While there is no message, it is the earliest position. It is the id of a message
/// alone in its batch too, as Go's producer writes one, whose index Java leaves out of the last message id.
#[test]
fn the_last_message_id_is_the_last_messages() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        assert_eq!(last_id(&consumer).await, MessageId::earliest());
        let batching = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        let alone = batching.send("msg".into()).await.unwrap();
        assert_eq!(last_id(&consumer).await, alone);
        let batch = send_batch(&batching, &numbered(0..10)).await;
        assert_eq!((last_id(&consumer).await, batch[9].0.batch_index), (batch[9].clone(), 9));
        let unbatched = send_each(&producer(&client).await, &numbered(10..20)).await;
        assert_eq!(last_id(&consumer).await, unbatched[9]);
        let batch_of_one = MessageMetadata { num_messages_in_batch: Some(1), ..Default::default() };
        // The length of the message's metadata, which has its size, 1, alone; then the message.
        server.with(|w| w.publish_raw(TOPIC, 0, batch_of_one, b"\0\0\0\x02\x18\x01x"[..].into()));
        let received = receive_messages(&consumer, 22).await;
        assert_eq!((received[20].id(), received[21].value().unwrap().as_str()), (&unbatched[9], "x"));
        assert_eq!(&last_id(&consumer).await, received[21].id());
        client.close().await.unwrap();
    });
}

/// A call for the last message ids waits for the consumer to subscribe again, as Java's waits for its connection, and
/// fails as Java's does: when the connection goes before the broker answers; when the broker refuses it; and when the
/// consumer doesn't subscribe again within the operation timeout.
#[test]
fn the_last_message_ids_fail_as_javas_do() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local::PulsarClient::builder()
            .service_url(server.url())
            .operation_timeout(Duration::from_secs(1))
            .build()
            .await
            .unwrap();
        let consumer = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        server.with(|w| w.hold_last_message_ids = true);
        let mut asking = Box::pin(consumer.last_message_ids());
        assert!(asking.as_mut().now_or_never().is_none());
        wait_until("the broker is asked", || server.received(Type::GET_LAST_MESSAGE_ID) == 1).await;
        server.with(|w| {
            for conn in w.open_connections() {
                w.kill(conn);
            }
            w.hold_last_message_ids = false;
            w.release_last_message_ids();
        });
        assert_eq!(asking.await.unwrap_err().kind(), ErrorKind::NotConnected);
        assert_eq!(server.received(Type::SUBSCRIBE), 1);
        assert_eq!(last_id(&consumer).await, MessageId::earliest());
        assert_eq!(server.received(Type::SUBSCRIBE), 2);

        server.with(|w| w.fail_last_message_ids.push_back(ServerError::MetadataError));
        assert_eq!(consumer.last_message_ids().await.unwrap_err().kind(), ErrorKind::Other);

        server.with(|w| {
            w.hold_subscribes = true;
            w.unload(TOPIC, 0);
        });
        wait_until("the consumer subscribes again", || server.received(Type::SUBSCRIBE) == 3).await;
        assert_eq!(consumer.last_message_ids().await.unwrap_err().kind(), ErrorKind::Timeout);
        client.close().await.unwrap();
    });
}

/// Java `ClientCnxTest.testRemoveAndHandlePendingRequestInCnx`: the calls for the last message ids made while the
/// connection goes again and again all complete, with an id or an error.
#[test]
fn every_call_for_the_last_message_ids_completes_as_connections_go() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        let mut calls = Vec::new();
        for round in 1..=10 {
            wait_until("the consumer is subscribed", || server.received(Type::SUBSCRIBE) == round).await;
            // Some calls are answered before the connection goes, some go with it, and some wait for the next one.
            for call in 0..20 {
                if call == 10 {
                    server.with(|w| w.open_connections().into_iter().for_each(|conn| w.kill(conn)));
                }
                let consumer = consumer.clone();
                calls.push(compio::runtime::spawn(async move { consumer.last_message_ids().await }));
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        let all = compio::time::timeout(Duration::from_secs(10), futures_util::future::join_all(calls)).await;
        let all = all.expect("every call completes within 10 seconds");
        assert!(all.into_iter().any(|call| call.expect("no call panics").is_ok()));
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerUnSubscribe` and Java `ConsumerUnsubscribeTest`: an unsubscribe removes the subscription and closes
/// the consumer, which can't unsubscribe again. The broker refuses one while the subscription has other consumers, and
/// the consumer goes on; and a consumer that isn't subscribed can't.
#[test]
fn an_unsubscribe_removes_the_subscription_and_closes_the_consumer() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        let other = builder(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        assert_eq!(consumer.unsubscribe().await.unwrap_err().kind(), ErrorKind::Other);
        other.close().await.unwrap();
        server.with(|w| {
            w.hold_subscribes = true;
            w.unload(TOPIC, 0);
        });
        wait_until("the consumer subscribes again", || server.received(Type::SUBSCRIBE) == 3).await;
        let subscribing = consumer.unsubscribe().await.unwrap_err();
        assert_eq!(subscribing.kind(), ErrorKind::NotConnected);
        assert!(subscribing.to_string().contains("isn't subscribed"), "{subscribing}");
        server.with(|w| {
            w.hold_subscribes = false;
            w.release_subscribes();
        });
        producer(&client).await.send("a".into()).await.unwrap();
        assert_eq!(receive(&consumer, 1).await, ["a"]);

        consumer.unsubscribe().await.unwrap();
        assert_eq!(server.with(|w| w.consumer_count(TOPIC, 0, SUBSCRIPTION)), 0);
        assert_eq!(consumer.receive().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        assert_eq!(consumer.unsubscribe().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        client.close().await.unwrap();
    });
}

/// Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition`: of a Failover subscription's two
/// consumers, the broker makes one active, and each hears whether it is, on partition -1; the active one gets all the
/// messages. Once it goes, the other becomes active, and gets what it didn't acknowledge, and what follows. The one
/// that went can't unsubscribe; the one left, alone, can.
#[test]
fn a_failover_subscriptions_consumers_hear_which_is_active() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let failover = async |name: &str, events: &Events| {
            let consumer = builder(&client, SubscriptionType::Failover).consumer_name(name);
            consumer.consumer_event_listener(events.clone()).subscribe().await.unwrap()
        };
        let (events1, events2) = (Events::default(), Events::default());
        let c1 = failover("c1", &events1).await;
        let c2 = failover("c2", &events2).await;
        wait_until("both consumers heard", || events1.last().is_some() && events2.last().is_some()).await;
        let ((first, first_events), (second, second_events)) = match events1.last() {
            Some(true) => ((c1, events1), (c2, events2)),
            _ => ((c2, events2), (c1, events1)),
        };
        assert_eq!((first_events.last(), second_events.last()), (Some(true), Some(false)));
        first_events.clear();
        second_events.clear();

        let producer = producer(&client).await;
        send_each(&producer, &numbered(0..20)).await;
        assert!(second.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        for value in numbered(0..20) {
            let message = next(&first).await;
            assert_eq!(message.value().unwrap(), value);
            first.acknowledge(message.id()).await.unwrap();
        }
        wait_until("the acks reached the broker", || backlog(&server, SUBSCRIPTION) == 0).await;

        send_each(&producer, &numbered(0..20)).await;
        for i in 0..10 {
            let message = next(&first).await;
            assert_eq!(message.value().unwrap(), format!("msg-{i}"));
            if i < 5 {
                first.acknowledge(message.id()).await.unwrap();
            }
        }
        first.close().await.unwrap();
        wait_until("the second consumer is active", || second_events.last() == Some(true)).await;
        assert_eq!(first_events.last(), None);
        for value in numbered(5..20) {
            let message = next(&second).await;
            assert_eq!(message.value().unwrap(), value);
            second.acknowledge(message.id()).await.unwrap();
        }
        assert!(second.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        wait_until("the acks reached the broker", || backlog(&server, SUBSCRIPTION) == 0).await;

        assert_eq!(first.unsubscribe().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        second.unsubscribe().await.unwrap();
        assert_eq!(server.with(|w| w.consumer_count(TOPIC, 0, SUBSCRIPTION)), 0);
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerKeyShared`: a `Key_Shared` subscription's consumers share its messages, all those of a key going to
/// the same consumer. Java
/// `KeySharedSubscriptionTest.testSendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector`: with sticky ranges,
/// each consumer gets the keys whose hash is in its ranges, and the broker refuses a consumer whose ranges overlap
/// another's.
#[test]
fn key_shared_consumers_share_the_keys() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = producer(&client).await;
        let send_keyed = async || {
            for i in 0..100 {
                let message = producer.new_message().key(format!("key-shared-{}", i % 10)).value(format!("value-{i}"));
                message.send().await.unwrap();
            }
        };
        let by_key = builder(&client, SubscriptionType::KeyShared);
        let consumers = [
            by_key.subscribe().await.unwrap(),
            builder(&client, SubscriptionType::KeyShared).subscribe().await.unwrap(),
        ];
        send_keyed().await;
        let mut consumer_of = HashMap::new();
        let mut counts = [0, 0];
        for (at, message) in receive_from(&consumers, 100).await {
            let key = message.key().unwrap().to_string();
            assert_eq!(*consumer_of.entry(key).or_insert(at), at, "a key goes to one consumer");
            counts[at] += 1;
            consumers[at].acknowledge(message.id()).await.unwrap();
        }
        assert!(counts[0] > 0 && counts[1] > 0, "{counts:?}");

        let sticky = |range: RangeInclusive<u16>| {
            let policy = KeySharedPolicy::sticky_hash_range([range]);
            let consumer = client.new_consumer(Schema::string()).topic(TOPIC).subscription_name("sticky");
            consumer.subscription_type(SubscriptionType::KeyShared).key_shared_policy(policy).subscribe()
        };
        let consumers = [sticky(0..=32767).await.unwrap(), sticky(32768..=65535).await.unwrap()];
        assert_eq!(sticky(30000..=40000).await.unwrap_err().kind(), ErrorKind::ConsumerBusy);
        send_keyed().await;
        for (at, message) in receive_from(&consumers, 100).await {
            let hash = (murmur3_32(message.key().unwrap().as_bytes()) & 0x7fff_ffff) % 0x1_0000;
            let range = [0..=32767, 32768..=65535][at].clone();
            assert!(range.contains(&hash), "{hash} is outside {range:?}");
        }
        client.close().await.unwrap();
    });
}

/// A consumer of a non-persistent topic gets the messages published while it is subscribed.
#[test]
fn a_non_persistent_topic_has_consumers_too() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, [NON_PERSISTENT], SubscriptionType::Exclusive).subscribe().await.unwrap();
        assert_eq!(consumer.topic(), NON_PERSISTENT);
        let producer = client.new_producer(Schema::string()).topic(NON_PERSISTENT).create().await.unwrap();
        producer.send("click".into()).await.unwrap();
        let message = next(&consumer).await;
        assert_eq!((message.value().unwrap(), message.topic()), ("click".to_string(), NON_PERSISTENT));
        consumer.acknowledge(message.id()).await.unwrap();
        client.close().await.unwrap();
    });
}

/// Waits until `condition` holds, on a thread that runs no loop.
fn wait_for(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The thread-safe client subscribes on the least loaded of its loops, and counts the consumer off once it goes, or
/// its subscribe fails. Its consumers are `Send + Sync`, and its listener hears the news on the consumer's loop.
#[test]
fn the_thread_safe_client_subscribes_on_its_loops() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    on_another_thread(&rt, || {
        futures_executor::block_on(async {
            let client = PulsarClient::builder().service_url(url).io_threads(2).build().await.unwrap();
            let consumer =
                |topic: &str| client.new_consumer(Schema::string()).topic(topic).subscription_name(SUBSCRIPTION);
            // A failed subscribe gives its loop back.
            let failed = consumer("acme/sales/missing").subscribe().await.unwrap_err();
            assert_eq!(failed.kind(), ErrorKind::NotFound);
            let unnamed = client.new_consumer(Schema::string()).topic(TOPIC).subscribe().await.unwrap_err();
            assert_eq!(unnamed.kind(), ErrorKind::InvalidConfiguration);
            assert_eq!(client.core.loads(), [0, 0]);
            let events = Events::default();
            let failover = consumer(TOPIC).subscription_type(SubscriptionType::Failover);
            let consumer = failover.consumer_event_listener(events.clone()).subscribe().await.unwrap();
            assert_eq!(client.core.loads().iter().sum::<usize>(), 1);
            wait_for("the consumer is active", || events.last() == Some(true));
            let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
            producer.send("from a thread".into()).await.unwrap();
            std::thread::scope(|threads| {
                threads.spawn(|| {
                    let message = futures_executor::block_on(consumer.receive()).unwrap();
                    assert_eq!(message.value().unwrap(), "from a thread");
                    futures_executor::block_on(consumer.acknowledge(message.id())).unwrap();
                });
            });
            drop((consumer, producer));
            assert_eq!(client.core.loads(), [0, 0]);
            client.close().await.unwrap();
            let closed = client.new_consumer(Schema::string()).topic(TOPIC).subscription_name(SUBSCRIPTION);
            assert_eq!(closed.subscribe().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        })
    });
    rt.block_on(wait_until("the ack reached the broker", || backlog(&server, SUBSCRIPTION) == 0));
    assert_eq!(server.received(Type::CLOSE_CONSUMER), 1);
}

/// The thread-safe client's builders, and the futures of their `create` and `subscribe`, can move to another thread, as
/// `tokio::spawn` asks.
#[allow(dead_code)]
fn builders_and_their_futures_are_send(client: &PulsarClient) {
    fn send<T: Send + 'static>(_: T) {}
    send(client.new_producer(Schema::string()));
    send(client.new_producer(Schema::string()).create());
    send(client.new_consumer(Schema::string()));
    send(client.new_consumer(Schema::string()).subscribe());
    send(client.new_reader(Schema::string()));
    send(client.new_reader(Schema::string()).create());
}

/// The local API's producers, consumers, readers and client builder can move to another thread too. Only its client,
/// and that client's builders of producers, consumers and readers, stay on one.
#[test]
fn local_handles_are_send_and_sync() {
    fn check<T: Send + Sync + 'static>() {}
    check::<local::Producer<String>>();
    check::<local::Consumer<String>>();
    check::<local::Reader<String>>();
    check::<crate::ClientBuilder<crate::Local>>();
}

/// The blocking API's consumer does all the thread-safe one does, blocking.
#[test]
fn the_blocking_api_consumes() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    on_another_thread(&rt, || {
        let client = blocking::PulsarClient::builder().service_url(url).io_threads(1).build().unwrap();
        let consumer = client
            .new_consumer(Schema::string())
            .topic(TOPIC)
            .subscription_name(SUBSCRIPTION)
            .consumer_name("blocking")
            .negative_ack_redelivery_delay(Duration::ZERO)
            .subscribe()
            .unwrap();
        assert_eq!(
            (consumer.topic(), consumer.subscription(), consumer.consumer_name()),
            (TOPIC, SUBSCRIPTION, "blocking")
        );
        assert!(format!("{:?}", consumer.clone()).contains("blocking"));
        let producer = client.new_producer(Schema::string()).topic(TOPIC).enable_batching(false).create().unwrap();
        let ids: Vec<MessageId> = numbered(0..4).into_iter().map(|value| producer.send(value).unwrap()).collect();
        // A message that doesn't come fails the test after 10 seconds, rather than keep it waiting.
        let value = || {
            let message = consumer.receive_timeout(Duration::from_secs(10)).unwrap();
            message.expect("a message within 10 seconds").value().unwrap()
        };

        let first = consumer.receive().unwrap();
        consumer.acknowledge(first.id()).unwrap();
        let second = consumer.receive_timeout(Duration::from_secs(10)).unwrap().unwrap();
        consumer.acknowledge_list(&[second.id().clone()]).unwrap();
        // On an Exclusive subscription, a negative ack, or a request, has everything not acknowledged come again.
        let third = consumer.receive().unwrap();
        assert_eq!(value(), "msg-3");
        consumer.negative_acknowledge(third.id()).unwrap();
        assert_eq!([value(), value()], ["msg-2", "msg-3"]);
        consumer.redeliver_unacknowledged_messages().unwrap();
        assert_eq!([value(), value()], ["msg-2", "msg-3"]);
        consumer.acknowledge_cumulative(&ids[3]).unwrap();
        consumer.redeliver_unacknowledged_messages().unwrap();
        assert!(consumer.receive_timeout(Duration::from_millis(100)).unwrap().is_none());

        assert_eq!(consumer.last_message_ids().unwrap(), ids[3..]);
        consumer.seek(&ids[1]).unwrap();
        assert_eq!(value(), "msg-2");
        consumer.seek_by_time(UNIX_EPOCH).unwrap();
        assert_eq!(value(), "msg-0");
        consumer.unsubscribe().unwrap();
        assert_eq!(consumer.receive().unwrap_err().kind(), ErrorKind::AlreadyClosed);
        consumer.close().unwrap();
        client.close().unwrap();
    });
    assert_eq!(rt.block_on(async { server.with(|w| w.consumer_count(TOPIC, 0, SUBSCRIPTION)) }), 0);
}

// A partitioned topic.

/// A string consumer of [`PARTITIONED`]'s [`SUBSCRIPTION`], of `kind`.
fn partitioned(client: &local::PulsarClient, kind: SubscriptionType) -> local::ConsumerBuilder<String> {
    builder_on(client, [PARTITIONED], kind)
}

/// Routes a message to the partition its key names.
struct ByKey;

impl MessageRouter for ByKey {
    fn choose_partition(&self, message: &RoutedMessage<'_>, _partitions: u32) -> u32 {
        message.key().expect("a key").parse().expect("a partition")
    }
}

/// A producer of [`PARTITIONED`] that sends each message as an entry of its own, to the partition its key names.
pub(crate) async fn by_key(client: &local::PulsarClient) -> local::Producer<String> {
    let producer = client.new_producer(Schema::string()).topic(PARTITIONED).enable_batching(false);
    producer.message_router(ByKey).create().await.unwrap()
}

/// Sends `msg-i` to the partition `i % 3`, for each `i` of `range`, and returns their ids.
async fn send_spread(producer: &local::Producer<String>, range: Range<usize>) -> Vec<MessageId> {
    let mut ids = Vec::new();
    for i in range {
        let message = producer.new_message().key((i % 3).to_string()).value(format!("msg-{i}"));
        ids.push(message.send().await.unwrap());
    }
    ids
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

/// The messages of `subscription` of [`PARTITIONED`] not acknowledged, on all its partitions.
fn partitioned_backlog(server: &WorldServer, subscription: &str) -> usize {
    (0..3).map(|partition| server.world.borrow().backlog(PARTITIONED, partition, subscription)).sum()
}

/// Go `TestPartitionTopicsConsumerPubSub`: a consumer on a partitioned topic subscribes on each partition, and gets the
/// messages of all of them, each with its partition's index in its id, and its partition as its topic, which the id
/// names too. They are acknowledged on their partition. Java `SubscriptionSeekTest.testSeekWithNonOwnerTopicMessage`: a
/// seek to an id that names no topic, as a producer's, fails, and so does one to an id of another topic. So do acks.
#[test]
fn a_consumer_on_a_partitioned_topic_gets_every_partitions_messages() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = partitioned(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        assert_eq!((consumer.topic(), server.received(Type::SUBSCRIBE)), (PARTITIONED, 3));
        let ids = send_spread(&by_key(&client).await, 0..9).await;
        let messages = receive_messages(&consumer, 9).await;
        assert_eq!(sorted(values(&messages)), numbered(0..9));
        for message in &messages {
            let partition = message.id().0.partition;
            assert_eq!(message.topic(), format!("{PARTITIONED}-partition-{partition}"));
            assert_eq!(message.id().topic(), Some(message.topic()));
            consumer.acknowledge(message.id()).await.unwrap();
        }
        let received: BTreeSet<&MessageId> = messages.iter().map(Message::id).collect();
        assert_eq!(received, ids.iter().collect());
        wait_until("the acks reached the broker", || partitioned_backlog(&server, SUBSCRIPTION) == 0).await;

        let elsewhere = ids[0].with_topic(TOPIC).unwrap();
        for (stray, why) in [(&ids[0], "names no topic"), (&elsewhere, "orders-partition-0")] {
            let acknowledge = consumer.acknowledge(stray).await.unwrap_err();
            let list = consumer.acknowledge_list(&[messages[0].id().clone(), stray.clone()]).await.unwrap_err();
            let seek = consumer.seek(stray).await.unwrap_err();
            for error in [acknowledge, list, seek] {
                assert_eq!(error.kind(), ErrorKind::InvalidConfiguration);
                assert!(error.to_string().contains(why), "{error}");
            }
        }
        // A negative ack that names no topic is refused too, and one of another topic ignored.
        let unnamed = consumer.negative_acknowledge(&ids[0]).unwrap_err();
        assert_eq!(unnamed.kind(), ErrorKind::InvalidConfiguration);
        consumer.negative_acknowledge(&elsewhere).unwrap();
        client.close().await.unwrap();
    });
}

/// Java's `maxTotalReceiverQueueSizeAcrossPartitions`: each partition takes the receiver queue, 1000 messages by
/// default, or its share of the total if less, though at least one. So does each partition of a topic that a pattern
/// found.
#[test]
fn the_partitions_share_the_total_receiver_queue() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = || partitioned(&client, SubscriptionType::Shared);
        for (at, (consumer, permits)) in [
            (consumer(), 1000),
            (consumer().receiver_queue_size(10), 10),
            (consumer().max_total_receiver_queue_size_across_partitions(31), 10),
            (consumer().max_total_receiver_queue_size_across_partitions(0), 1),
            (matching(&client, PARTITIONED).max_total_receiver_queue_size_across_partitions(31), 10),
        ]
        .into_iter()
        .enumerate()
        {
            let _consumer = consumer.subscribe().await.unwrap();
            let flows = 3 * at..3 * (at + 1);
            wait_until("every partition asks for messages", || server.received(Type::FLOW) == flows.end).await;
            let world = server.world.borrow();
            let asked: Vec<u32> = world.received(Type::FLOW)[flows].iter().map(|c| c.flow.messagePermits).collect();
            assert_eq!(asked, [permits; 3]);
        }
    });
}

/// Java `PartitionedProducerConsumerTest.testMessageIdForSubscribeToSinglePartition`: the messages a producer sends to
/// partition 2 have ids with its index, for a consumer on the partitioned topic as for one on the partition, which
/// acknowledge them.
#[test]
fn a_messages_id_carries_its_partitions_index() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let earliest = SubscriptionInitialPosition::Earliest;
        let on_topic = partitioned(&client, SubscriptionType::Exclusive).subscription_name("subscriber-partitioned");
        let on_topic = on_topic.subscription_initial_position(earliest).subscribe().await.unwrap();
        let partition_2 = format!("{PARTITIONED}-partition-2");
        let on_partition = builder_on(&client, [&partition_2], SubscriptionType::Exclusive);
        let on_partition = on_partition.subscription_name("subscriber-single").subscription_initial_position(earliest);
        let on_partition = on_partition.subscribe().await.unwrap();
        let producer = by_key(&client).await;
        for value in numbered(0..30) {
            producer.new_message().key("2").value(value).send().await.unwrap();
        }
        for consumer in [&on_topic, &on_partition] {
            for value in numbered(0..30) {
                let message = next(consumer).await;
                assert_eq!((message.value().unwrap(), message.id().0.partition), (value, 2));
                assert_eq!(message.topic(), partition_2);
                consumer.acknowledge(message.id()).await.unwrap();
            }
        }
        for subscription in ["subscriber-partitioned", "subscriber-single"] {
            let acked = || server.world.borrow().backlog(PARTITIONED, 2, subscription) == 0;
            wait_until("the acks reached the broker", acked).await;
        }
        client.close().await.unwrap();
    });
}

/// Java `PerMessageUnAcknowledgedRedeliveryTest.testSharedAckedPartitionedTopic`: on a partitioned topic too, each
/// time the ack timeout passes, the messages not acknowledged come again, from every partition, and those acknowledged
/// don't.
#[test]
fn on_a_partitioned_topic_the_ack_timeout_has_what_isnt_acknowledged_come_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = partitioned(&client, SubscriptionType::Shared).receiver_queue_size(50);
        let consumer = consumer.ack_timeout(Duration::from_secs(1)).ack_timeout_tick_time(Duration::from_millis(100));
        let consumer = consumer.subscribe().await.unwrap();
        let producer = by_key(&client).await;
        send_spread(&producer, 0..5).await;
        assert_eq!(sorted(receive(&consumer, 5).await), numbered(0..5));
        send_spread(&producer, 5..10).await;
        let acknowledged = receive_messages(&consumer, 5).await;
        assert_eq!(sorted(values(&acknowledged)), numbered(5..10));
        for message in &acknowledged {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        // The first five time out, and come again.
        assert_eq!(sorted(receive(&consumer, 5).await), numbered(0..5));
        send_spread(&producer, 10..15).await;
        assert_eq!(sorted(receive(&consumer, 5).await), numbered(10..15));
        // Then the ten not acknowledged.
        let again = receive_messages(&consumer, 10).await;
        assert_eq!(sorted(values(&again)), sorted([numbered(0..5), numbered(10..15)].concat()));
        for message in &again {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        assert!(consumer.receive_timeout(Duration::from_millis(1500)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

/// Java `SubscriptionSeekTest.testSeekTimeOnPartitionedTopic`: on a partitioned topic, a seek to a time moves the
/// subscription on every partition: past every message, and back before them. A seek to the earliest or the latest
/// position that names a partition moves it there alone.
#[test]
fn a_seek_on_a_partitioned_topic_moves_every_partition_or_one() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = partitioned(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        send_spread(&by_key(&client).await, 0..9).await;
        assert_eq!(partitioned_backlog(&server, SUBSCRIPTION), 9);
        // Past the millisecond of the last message: the broker keeps the messages published at the time sought.
        consumer.seek_by_time(SystemTime::now() + Duration::from_millis(1)).await.unwrap();
        assert_eq!(partitioned_backlog(&server, SUBSCRIPTION), 0);
        consumer.seek_by_time(SystemTime::now() - Duration::from_secs(100)).await.unwrap();
        assert_eq!(partitioned_backlog(&server, SUBSCRIPTION), 9);
        assert_eq!(sorted(receive(&consumer, 9).await), numbered(0..9));
        // msg-1, msg-4 and msg-7 are partition 1's.
        let partition_1 = |id: MessageId| id.with_topic(&format!("{PARTITIONED}-partition-1")).unwrap();
        consumer.seek(&partition_1(MessageId::latest())).await.unwrap();
        assert_eq!(partitioned_backlog(&server, SUBSCRIPTION), 6);
        consumer.seek(&partition_1(MessageId::earliest())).await.unwrap();
        assert_eq!(receive(&consumer, 3).await, ["msg-1", "msg-4", "msg-7"]);
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

/// Java `SubscriptionSeekTest.testSeekByFunction`, with a seek on each partition in place of a function: an inclusive
/// consumer seeks to the middle message of one partition, the last of another and the first of a third, and receives
/// them and what follows them there. The fourth partition stays where it is, with nothing to read.
#[test]
fn an_inclusive_consumer_seeks_to_a_message_of_each_partition() {
    const FOUR: &str = "persistent://acme/sales/four";
    run(async {
        let mut world = world();
        world.create_legacy_topic(FOUR, 4);
        let server = WorldServer::start(world).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(FOUR).enable_batching(false).message_router(ByKey);
        let producer = producer.create().await.unwrap();
        let mut ids: [Vec<MessageId>; 4] = Default::default();
        for i in 0..160 {
            let message = producer.new_message().key((i % 4).to_string()).value(format!("msg-{i}"));
            ids[i % 4].push(message.send().await.unwrap());
        }
        let consumer = builder_on(&client, [FOUR], SubscriptionType::Exclusive).start_message_id_inclusive();
        let consumer = consumer.subscribe().await.unwrap();
        for id in [&ids[0][20], &ids[1][39], &ids[2][0]] {
            consumer.seek(&id.with_topic(FOUR).unwrap()).await.unwrap();
        }
        let messages = receive_messages(&consumer, 20 + 1 + 40).await;
        let received: BTreeSet<&MessageId> = messages.iter().map(Message::id).collect();
        assert_eq!(received, ids[0][20..].iter().chain(&ids[1][39..]).chain(&ids[2]).collect());
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

/// Go `TestPartitionConsumerGetLastMessageIDs`: on a partitioned topic, each partition has its last message id, in
/// their order, which names it. That of a partition without messages is the position before its first one: a seek there
/// moves that partition alone.
#[test]
fn each_partition_has_its_last_message_id() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = partitioned(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        let empty = consumer.last_message_ids().await.unwrap();
        let positions = empty.iter().map(|id| (id.0.ledger_id, id.0.entry_id, id.0.partition));
        assert_eq!(positions.collect::<Vec<_>>(), [(-1, -1, 0), (-1, -1, 1), (-1, -1, 2)]);

        let ids = send_spread(&by_key(&client).await, 0..30).await;
        let last = consumer.last_message_ids().await.unwrap();
        assert_eq!(last, ids[27..]);
        assert!(last.iter().all(|id| id.0.entry_id == 9));
        let partitions: Vec<String> = (0..3).map(|index| format!("{PARTITIONED}-partition-{index}")).collect();
        assert_eq!(last.iter().map(|id| id.topic().unwrap()).collect::<Vec<_>>(), partitions);

        receive_messages(&consumer, 30).await;
        consumer.seek(&empty[1]).await.unwrap();
        let again = receive_messages(&consumer, 10).await;
        assert!(again.iter().all(|message| message.topic() == partitions[1]));
        client.close().await.unwrap();
    });
}

/// Java `MultiTopicsConsumerTest.testSeekCustomTopicMessageId`: on a partitioned topic, a seek moves the subscription
/// on the partition that its id names, whether a consumer handed the id out or a producer did, once it is told the
/// topic. Each partition sought to its sixth message delivers the four after it, in order, and nothing else. Master's
/// `TopicsConsumerImplTest.testSeekDropsMessagesHandedOverAfterTheSeekCompleted` seeks by a producer's id so.
#[test]
fn a_seek_moves_the_partition_that_its_id_names() {
    for from_producer in [true, false] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let consumer = partitioned(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
            let sent = send_spread(&by_key(&client).await, 0..30).await;
            let received: BTreeSet<MessageId> =
                receive_messages(&consumer, 30).await.iter().map(|message| message.id().clone()).collect();
            let topics: BTreeSet<&str> = received.iter().filter_map(MessageId::topic).collect();
            let partitions: Vec<String> = (0..3).map(|i| format!("{PARTITIONED}-partition-{i}")).collect();
            assert_eq!(topics, partitions.iter().map(String::as_str).collect());
            for (partition, sixth) in partitions.iter().zip(&sent[15..]) {
                let named = sixth.with_topic(partition).unwrap();
                consumer.seek(if from_producer { &named } else { received.get(sixth).unwrap() }).await.unwrap();
            }
            let again = receive_messages(&consumer, 12).await;
            for (at, partition) in partitions.iter().enumerate() {
                let ids: Vec<&MessageId> =
                    again.iter().filter(|message| message.topic() == partition).map(Message::id).collect();
                assert_eq!(ids, sent.iter().skip(at).step_by(3).skip(6).collect::<Vec<_>>(), "{partition}");
            }
            assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
            client.close().await.unwrap();
        });
    }
}

/// Java `MultiTopicsConsumerImpl.unsubscribeAsync`: an unsubscribe removes the subscription on every partition, and
/// closes the consumer.
#[test]
fn an_unsubscribe_on_a_partitioned_topic_removes_the_subscription_everywhere() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = partitioned(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        let consumers =
            || (0..3).map(|p| server.with(|w| w.consumer_count(PARTITIONED, p, SUBSCRIPTION))).sum::<usize>();
        assert_eq!(consumers(), 3);
        consumer.unsubscribe().await.unwrap();
        assert_eq!(consumers(), 0);
        assert_eq!(consumer.receive().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        client.close().await.unwrap();
    });
}

impl Events {
    /// The topics where the consumer is active, each with its partition's index, as the last news of each said.
    fn active_on(&self) -> BTreeSet<(String, i32)> {
        let mut latest = HashMap::new();
        for (active, topic, partition) in self.0.lock().unwrap().iter() {
            latest.insert((topic.clone(), *partition), *active);
        }
        latest.into_iter().filter(|(_, active)| *active).map(|(topic, _)| topic).collect()
    }
}

/// Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithPartition`: on a partitioned topic, the broker makes
/// one of a Failover subscription's consumers active on each partition, in turn by name, and each consumer hears it
/// with the partition's name and index: it gets the messages of the partitions where it is active. Once it goes, the
/// other is active everywhere, and gets them all.
#[test]
fn a_failover_subscriptions_consumers_are_each_active_on_partitions() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let failover = async |name: &str, events: &Events| {
            let consumer = partitioned(&client, SubscriptionType::Failover).consumer_name(name).receiver_queue_size(1);
            consumer.consumer_event_listener(events.clone()).subscribe().await.unwrap()
        };
        let (events1, events2) = (Events::default(), Events::default());
        let c1 = failover("1", &events1).await;
        let c2 = failover("2", &events2).await;
        let partitions = |indexes: &[i32]| -> BTreeSet<(String, i32)> {
            indexes.iter().map(|index| (format!("{PARTITIONED}-partition-{index}"), *index)).collect()
        };
        let split = || events1.active_on() == partitions(&[0, 2]) && events2.active_on() == partitions(&[1]);
        wait_until("each consumer is active on its partitions", split).await;

        let producer = by_key(&client).await;
        send_spread(&producer, 0..30).await;
        let received = receive_from(&[c1.clone(), c2.clone()], 30).await;
        for (at, message) in &received {
            let partition = message.id().0.partition;
            assert_eq!(*at, if partition == 1 { 1 } else { 0 }, "{message:?}");
            [&c1, &c2][*at].acknowledge(message.id()).await.unwrap();
        }
        wait_until("the acks reached the broker", || partitioned_backlog(&server, SUBSCRIPTION) == 0).await;

        c1.close().await.unwrap();
        let everywhere = || events2.active_on() == partitions(&[0, 1, 2]);
        wait_until("the second consumer is active everywhere", everywhere).await;
        send_spread(&producer, 30..60).await;
        assert_eq!(sorted(receive(&c2, 30).await), numbered(30..60));
        client.close().await.unwrap();
    });
}

/// Java `PartitionedProducerConsumerTest.testAutoUpdatePartitionsForProducerConsumer`: every update interval, the
/// consumer looks the partition count up, and subscribes on the partitions added since: it gets their messages too. A
/// failed lookup waits for the next one, and a consumer that doesn't follow the count doesn't subscribe there.
#[test]
fn the_consumer_follows_partitions_added_later() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let every = Duration::from_millis(20);
        let follows = partitioned(&client, SubscriptionType::Shared).auto_update_partitions_interval(every);
        let follows = follows.subscribe().await.unwrap();
        let fixed = partitioned(&client, SubscriptionType::Shared).subscription_name("fixed");
        let fixed =
            fixed.auto_update_partitions(false).auto_update_partitions_interval(every).subscribe().await.unwrap();
        server.world.borrow_mut().fail_partition_lookups.push_back(ServerError::AuthorizationError);
        wait_until("a lookup fails", || server.world.borrow().fail_partition_lookups.is_empty()).await;
        server.world.borrow_mut().update_partitions(PARTITIONED, 5);
        let subscribed = || (3..5).all(|p| server.with(|w| w.consumer_count(PARTITIONED, p, SUBSCRIPTION)) == 1);
        wait_until("the consumer subscribes on the new partitions", subscribed).await;
        let producer = by_key(&client).await;
        producer.new_message().key("4").value("new".to_string()).send().await.unwrap();
        let message = next(&follows).await;
        assert_eq!(
            (message.value().unwrap(), message.topic()),
            ("new".to_string(), &*format!("{PARTITIONED}-partition-4"))
        );
        assert_eq!(server.with(|w| w.consumer_count(PARTITIONED, 4, "fixed")), 0);
        assert!(fixed.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

// Several topics.

/// Topics that aren't partitioned, of two namespaces, and one that is.
pub(crate) const SEVERAL: [&str; 3] = [TOPIC, RETURNS, PARTITIONED];

/// The topics that the messages of a consumer on [`SEVERAL`] come from.
pub(crate) fn topics_of_several() -> [String; 5] {
    let partition = |index: usize| format!("{PARTITIONED}-partition-{index}");
    [TOPIC.into(), RETURNS.into(), partition(0), partition(1), partition(2)]
}

/// The messages of `subscription` not acknowledged, on all of [`SEVERAL`].
fn backlog_of_several(server: &WorldServer, subscription: &str) -> usize {
    let returns = server.world.borrow().backlog(RETURNS, 0, subscription);
    backlog(server, subscription) + returns + partitioned_backlog(server, subscription)
}

/// Sends `values` to each of [`topics_of_several`], in a batch or each as an entry of its own, and returns their ids.
/// Those of a partition don't have its index: the producer is on the partition itself.
pub(crate) async fn send_to_several(
    client: &local::PulsarClient,
    values: &[String],
    batching: bool,
) -> Vec<Vec<MessageId>> {
    let mut ids = Vec::new();
    for topic in topics_of_several() {
        let producer = client.new_producer(Schema::string()).topic(topic).enable_batching(batching);
        let producer = producer.create().await.unwrap();
        ids.push(if batching { send_batch(&producer, values).await } else { send_each(&producer, values).await });
    }
    ids
}

/// The ledger, the entry and the batch index of `id`.
fn position(id: &MessageId) -> (i64, i64, i32) {
    (id.0.ledger_id, id.0.entry_id, id.0.batch_index)
}

/// The values and the ids of `messages`, by topic, each topic's in the order that they came.
fn by_topic(messages: &[Message<String>]) -> HashMap<&str, (Vec<String>, Vec<MessageId>)> {
    let mut by_topic: HashMap<&str, (Vec<String>, Vec<MessageId>)> = HashMap::new();
    for message in messages {
        let (values, ids) = by_topic.entry(message.topic()).or_default();
        values.push(message.value().unwrap());
        ids.push(message.id().clone());
    }
    by_topic
}

/// Java `TopicsConsumerImplTest.testDifferentTopicsNameSubscribe`, `multiTopicsInDifferentNameSpace`,
/// `testGetConsumersAndGetTopics`, `testSyncProducerAndConsumer` and `testAsyncConsumer`,
/// `TopicFromMessageTest.testMultiTopicConsumerNoBatchShortName` and `testMultiTopicConsumerBatchShortName`, and Go
/// `TestMultiTopicConsumerReceive`: a consumer on several topics, partitioned or not, of any namespace, subscribes on
/// them all. It gets each one's messages, in order, batched or not. Each message names its topic in full, however the
/// consumer was given it, and so does its id, which acknowledges it there. The consumer's own topic is a name that Java
/// makes up too.
#[test]
fn a_consumer_on_several_topics_gets_every_topics_messages() {
    for batching in [false, true] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let consumer = client.new_consumer(Schema::string()).topics(["acme/sales/orders", RETURNS]);
            let consumer = consumer.topic(PARTITIONED).subscription_name(SUBSCRIPTION).receiver_queue_size(4);
            let consumer = consumer.subscribe().await.unwrap();
            assert_eq!(server.received(Type::SUBSCRIBE), 5);
            let letters = consumer.topic().strip_prefix("MultiTopicsConsumer-").unwrap();
            assert!(letters.len() == 5 && letters.chars().all(|c| c.is_ascii_alphanumeric()), "{letters}");

            let sent = send_to_several(&client, &numbered(0..10), batching).await;
            let messages = receive_messages(&consumer, 50).await;
            let received = by_topic(&messages);
            for (topic, sent) in topics_of_several().iter().zip(sent) {
                let (values, ids) = &received[topic.as_str()];
                assert_eq!(*values, numbered(0..10), "{topic}");
                assert!(ids.iter().map(position).eq(sent.iter().map(position)), "{topic}: {ids:?}");
            }
            for message in &messages {
                assert_eq!(message.id().topic(), Some(message.topic()));
                consumer.acknowledge(message.id()).await.unwrap();
            }
            wait_until("the acks reached the broker", || backlog_of_several(&server, SUBSCRIPTION) == 0).await;
            client.close().await.unwrap();
        });
    }
}

/// As in Java, a topic given twice under one name counts once, and a list of one topic makes a consumer of it, whose
/// ids don't have to name it.
#[test]
fn a_topic_given_twice_counts_once() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder(&client, SubscriptionType::Exclusive).topics([TOPIC, &format!(" {TOPIC}\n")]);
        let consumer = consumer.subscribe().await.unwrap();
        assert_eq!((consumer.topic(), server.received(Type::SUBSCRIBE)), (TOPIC, 1));
        let id = producer(&client).await.send("a".into()).await.unwrap();
        consumer.acknowledge(&id).await.unwrap();
        wait_until("the ack reached the broker", || backlog(&server, SUBSCRIPTION) == 0).await;
        client.close().await.unwrap();
    });
}

/// Java `ConsumerAckListTest.testAckMessageInAnotherTopic` and `MultiTopicsConsumerTest.testAcknowledgeWrongMessageId`,
/// and Go `TestMultiTopicAckIDList`: a list of acks acknowledges each message on its own topic, and the others come
/// again to the next consumer. One with an id of a topic that the consumer isn't on, or with one that names none, as a
/// producer's, is refused, and acknowledges nothing. Unlike in Java, the ids of a consumer on one topic name it, and
/// those of a consumer on several do for one on that topic: each acknowledges the other's.
#[test]
fn acks_go_to_their_messages_topics() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let both = || builder_on(&client, [TOPIC, RETURNS], SubscriptionType::Shared);
        let consumer = both().subscribe().await.unwrap();
        let every = builder_on(&client, SEVERAL, SubscriptionType::Shared).subscription_name("every");
        let every = every.subscribe().await.unwrap();
        let alone = builder(&client, SubscriptionType::Shared).subscription_name("alone").subscribe().await.unwrap();
        let sent = send_to_several(&client, &numbered(0..3), false).await;

        let named = |messages: &[Message<String>], topic: &str| by_topic(messages)[topic].1.clone();
        let messages = receive_messages(&consumer, 6).await;
        let (orders, returns) = (named(&messages, TOPIC), named(&messages, RETURNS));
        let acks = [&orders[0], &orders[2], &returns[1], &returns[2]].map(Clone::clone);
        consumer.acknowledge_list(&acks).await.unwrap();
        for stray in [&named(&receive_messages(&every, 15).await, &topics_of_several()[2])[0], &sent[0][1]] {
            let refused = consumer.acknowledge_list(&[orders[1].clone(), stray.clone()]).await.unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::InvalidConfiguration);
            let why = if stray.topic().is_some() { "partitioned-partition-0" } else { "names no topic" };
            assert!(refused.to_string().contains(why), "{refused}");
        }
        consumer.close().await.unwrap();
        let consumer = both().subscribe().await.unwrap();
        let again = receive_messages(&consumer, 2).await;
        let expected = [(TOPIC, "msg-1"), (RETURNS, "msg-0")];
        for (topic, value) in expected {
            assert_eq!(by_topic(&again)[topic].0, [value]);
        }

        let of_alone = receive_messages(&alone, 3).await;
        consumer.acknowledge(of_alone[1].id()).await.unwrap();
        wait_until("the ack reached the broker", || backlog(&server, SUBSCRIPTION) == 0).await;
        alone.acknowledge_list(&orders).await.unwrap();
        wait_until("the acks reached the broker", || backlog(&server, "alone") == 0).await;
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testConsumerUnackedRedelivery`: on several topics too, the messages not acknowledged
/// before the ack timeout come again, from every topic, and those acknowledged don't.
#[test]
fn on_several_topics_the_ack_timeout_has_what_isnt_acknowledged_come_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, SEVERAL, SubscriptionType::Shared).receiver_queue_size(4);
        let consumer = consumer.ack_timeout(Duration::from_secs(1)).ack_timeout_tick_time(Duration::from_millis(100));
        let consumer = consumer.subscribe().await.unwrap();
        let first = send_to_several(&client, &numbered(0..5), false).await.concat();
        let ids = |messages: &[Message<String>]| {
            let ids: BTreeSet<(String, MessageId)> =
                messages.iter().map(|message| (message.topic().to_string(), message.id().clone())).collect();
            assert_eq!(ids.len(), messages.len());
            ids
        };
        let unacknowledged = ids(&receive_messages(&consumer, first.len()).await);
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        let again = receive_messages(&consumer, first.len()).await;
        assert_eq!(ids(&again), unacknowledged);
        send_to_several(&client, &numbered(5..10), false).await;
        let second = receive_messages(&consumer, 25).await;
        for message in again.iter().chain(&second) {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        assert!(consumer.receive_timeout(Duration::from_millis(1500)).await.unwrap().is_none());
        assert_eq!(backlog_of_several(&server, SUBSCRIPTION), 0);
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testExclusiveSubscribe`, and `MultiTopicsConsumerTest.testSubscriptionNotFound`: a
/// subscribe on several topics fails if the broker refuses one of them for good: a partition whose Exclusive
/// subscription has a consumer, or a topic without the subscription, if it isn't to be created. The error names the
/// topic, as Java's and Go's do. The consumers that the broker took on the others are closed, their subscriptions left
/// there.
#[test]
fn a_topic_that_refuses_the_consumer_fails_the_subscribe() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let _first = partitioned(&client, SubscriptionType::Exclusive).subscribe().await.unwrap();
        let [orders, returns, partitions @ ..] = topics_of_several();
        let by_name = partitions.each_ref().map(String::as_str);
        let refused = builder_on(&client, by_name, SubscriptionType::Exclusive).subscribe().await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ConsumerBusy);
        assert!(partitions.iter().any(|partition| refused.to_string().contains(partition)), "{refused}");

        let lost = [ServerError::SubscriptionNotFound].into();
        server.with(|w| w.fail_subscribes_to.insert(returns.clone(), lost));
        let refused = builder_on(&client, [TOPIC, RETURNS], SubscriptionType::Shared).subscribe().await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::NotFound);
        assert!(refused.to_string().contains(&returns), "{refused}");
        assert_eq!(server.with(|w| w.consumer_count(&orders, 0, SUBSCRIPTION)), 0);
        producer(&client).await.send("since".into()).await.unwrap();
        let consumer = builder(&client, SubscriptionType::Shared).subscribe().await.unwrap();
        assert_eq!(receive(&consumer, 1).await, ["since"]);
        client.close().await.unwrap();
    });
}

/// Java `MultiTopicsConsumerImplTest.testConsumerCleanupOnSubscribeFailure`: a subscribe that can't tell how many
/// partitions a topic has fails, and names it. It subscribes on none before it knows them all.
#[test]
fn a_topic_whose_partitions_arent_known_fails_the_subscribe() {
    run(async {
        let server = WorldServer::start(world()).await;
        server.with(|w| w.fail_partition_lookups.push_back(ServerError::AuthorizationError));
        let client = local_client(&server).await;
        let refused = builder_on(&client, SEVERAL, SubscriptionType::Shared).subscribe().await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::Authorization);
        assert!(SEVERAL.iter().any(|topic| refused.to_string().contains(topic)), "{refused}");
        assert_eq!(server.received(Type::SUBSCRIBE), 0);
        client.close().await.unwrap();
    });
}

/// A subscribe waits out a broker's trouble with its metadata, as Java's does, as it asks for the partitions of its
/// topics, or for the topics that match a pattern.
#[test]
fn a_subscribe_waits_out_a_brokers_trouble_with_its_metadata() {
    run(async {
        let server = WorldServer::start(world_to_match(true)).await;
        let client = local_client(&server).await;
        server.with(|w| {
            w.fail_partition_lookups.extend([ServerError::MetadataError; 2]);
            w.fail_topic_lists.extend([ServerError::MetadataError; 2]);
        });
        let named = builder_on(&client, [MATCHING[0].0], SubscriptionType::Shared).subscribe();
        named.await.unwrap();
        assert_eq!(server.received(Type::PARTITIONED_METADATA), 3);
        matching(&client, PATTERN).subscribe().await.unwrap();
        assert!(server.received(Type::GET_TOPICS_OF_NAMESPACE) >= 3);
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testSubscriptionMustCompleteWhenOperationTimeoutOnMultipleTopics`: a subscribe that the
/// broker doesn't answer in time, on one topic or on all, fails with a timeout, and leaves no consumer.
#[test]
fn a_subscribe_on_several_topics_ends_by_the_operation_timeout() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local::PulsarClient::builder().service_url(server.url());
        let client = client.operation_timeout(Duration::from_millis(200)).build().await.unwrap();
        for held in [vec![RETURNS], vec![TOPIC, RETURNS]] {
            server.with(|w| w.hold_subscribes_to = held.iter().map(|topic| topic.to_string()).collect());
            let consumer = builder_on(&client, [TOPIC, RETURNS], SubscriptionType::Shared).subscribe();
            let ends = compio::time::timeout(Duration::from_secs(10), consumer).await;
            let failed = ends.expect("the subscribe ends within 10 seconds").unwrap_err();
            assert_eq!(failed.kind(), ErrorKind::Timeout);
            assert!(held.iter().any(|topic| failed.to_string().contains(topic)), "{failed}");
            assert_eq!(server.with(|w| w.consumer_count(TOPIC, 0, SUBSCRIPTION)), 0);
        }
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testTopicAutoUpdatePartitions`, and `MultiTopicsConsumerImplTest`
/// `testDontCheckForPartitionsUpdatesOnNonPartitionedTopics`: every update interval, a consumer on several topics looks
/// up the partition counts of those that are partitioned, and gets the messages of the partitions added to each. As
/// Java's, only the lookups of its subscribe ask the broker to create a topic it doesn't have.
#[test]
fn the_consumer_follows_the_partitions_added_to_each_topic() {
    const INVOICES: &str = "persistent://acme/billing/invoices";
    run(async {
        let mut world = world();
        world.create_legacy_topic(INVOICES, 2);
        let server = WorldServer::start(world).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, [TOPIC, PARTITIONED, INVOICES], SubscriptionType::Shared);
        let consumer = consumer.auto_update_partitions_interval(Duration::from_millis(20)).subscribe().await.unwrap();
        server.with(|w| {
            w.update_partitions(PARTITIONED, 4);
            w.update_partitions(INVOICES, 3);
        });
        let added = [(PARTITIONED, 3), (INVOICES, 2)];
        let subscribed =
            || added.iter().all(|(topic, p)| server.with(|w| w.consumer_count(topic, *p, SUBSCRIPTION)) == 1);
        wait_until("the consumer subscribes on the new partitions", subscribed).await;
        let mut lookups: Vec<(String, bool)> = server.with(|w| {
            let lookups = w.received(Type::PARTITIONED_METADATA).into_iter().map(|command| &command.partitionMetadata);
            lookups.map(|lookup| (lookup.topic.clone(), lookup.metadata_auto_creation_enabled == Some(true))).collect()
        });
        let updates: BTreeSet<_> = lookups.split_off(3).into_iter().collect();
        assert_eq!(lookups, [TOPIC, PARTITIONED, INVOICES].map(|topic| (topic.to_string(), true)));
        assert_eq!(updates, [PARTITIONED, INVOICES].map(|topic| (topic.to_string(), false)).into());

        for (topic, partition) in added {
            let partition = format!("{topic}-partition-{partition}");
            let producer = client.new_producer(Schema::string()).topic(partition.clone()).create().await.unwrap();
            producer.send(partition.clone()).await.unwrap();
            let message = next(&consumer).await;
            assert_eq!((message.topic(), message.value().unwrap()), (partition.as_str(), partition.clone()));
        }
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testGetLastMessageId`, and Go `TestMultiTopicGetLastMessageIDs`: each topic and each
/// partition has its last message id, which names it, in the order that the topics were given.
#[test]
fn every_topic_has_its_last_message_id() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, SEVERAL, SubscriptionType::Shared).subscribe().await.unwrap();
        for round in 0..2 {
            let sent = send_to_several(&client, &numbered(round * 10..(round + 1) * 10), false).await;
            let last = consumer.last_message_ids().await.unwrap();
            assert_eq!(last.iter().map(|id| id.topic().unwrap()).collect::<Vec<_>>(), topics_of_several());
            assert!(last.iter().map(position).eq(sent.iter().map(|ids| position(&ids[9]))), "{last:?}");
        }
        client.close().await.unwrap();
    });
}

/// Java `TopicsConsumerImplTest.testSeekToNewerPosition`, and master's `ConsumerQueuePermitCompatibilityTest`
/// `testMultiTopicInitialPermitsReconnectAndSeek`: on several topics, a consumer with a small receiver queue gets every
/// message, before and after its connections go. A seek to a time moves the subscription on every topic, and one to the
/// earliest position back to every topic's first message.
#[test]
fn a_seek_without_a_topic_moves_every_topic() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, SEVERAL, SubscriptionType::Exclusive).receiver_queue_size(2);
        let consumer = consumer.subscribe().await.unwrap();
        let received = async |count: usize| {
            let messages = receive_messages(&consumer, count * 5).await;
            let received = by_topic(&messages);
            assert_eq!(received.len(), 5);
            let mut values = received.into_values().map(|(values, _)| values);
            let first = values.next().unwrap();
            assert!(values.all(|others| others == first));
            assert!(consumer.receive_timeout(Duration::from_millis(50)).await.unwrap().is_none());
            first
        };
        send_to_several(&client, &numbered(0..8), false).await;
        assert_eq!(received(8).await, numbered(0..8));
        let subscribes = server.received(Type::SUBSCRIBE);
        server.with(|w| w.open_connections().into_iter().for_each(|conn| w.kill(conn)));
        wait_until("it subscribes again", || server.received(Type::SUBSCRIBE) == subscribes + 5).await;
        // Nothing was acknowledged: it all comes again.
        assert_eq!(received(8).await, numbered(0..8));
        compio::time::sleep(Duration::from_millis(5)).await;
        let since = SystemTime::now();
        send_to_several(&client, &numbered(8..12), false).await;
        assert_eq!(received(4).await, numbered(8..12));
        consumer.seek_by_time(since).await.unwrap();
        assert_eq!(received(4).await, numbered(8..12));
        consumer.seek(&MessageId::earliest()).await.unwrap();
        assert_eq!(received(12).await, numbered(0..12));
        client.close().await.unwrap();
    });
}

/// Java `SubscriptionSeekTest.testSeekByFunctionAndMultiTopic`, with a seek on each topic and partition in place of a
/// function: an inclusive consumer on several topics, sought to the last message of some, and to the earliest position
/// of the others, receives what is there from each one's on. A seek to a producer's id, which names no topic, is
/// refused.
#[test]
fn a_seek_moves_the_topic_that_its_id_names() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, SEVERAL, SubscriptionType::Exclusive).start_message_id_inclusive();
        let consumer = consumer.subscribe().await.unwrap();
        let sent = send_to_several(&client, &numbered(0..5), false).await;
        receive_messages(&consumer, 25).await;
        let last = consumer.last_message_ids().await.unwrap();
        for (at, topic) in topics_of_several().iter().enumerate() {
            let position =
                if at % 2 == 0 { last[at].clone() } else { MessageId::earliest().with_topic(topic).unwrap() };
            consumer.seek(&position).await.unwrap();
        }
        let messages = receive_messages(&consumer, 1 + 5 + 1 + 5 + 1).await;
        let received = by_topic(&messages);
        for (at, topic) in topics_of_several().iter().enumerate() {
            let expected = if at % 2 == 0 { numbered(4..5) } else { numbered(0..5) };
            assert_eq!(received[topic.as_str()].0, expected, "{topic}");
        }
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        let unnamed = consumer.seek(&sent[0][0]).await.unwrap_err();
        assert_eq!(unnamed.kind(), ErrorKind::InvalidConfiguration);
        client.close().await.unwrap();
    });
}

/// Go `TestMultiTopicConsumerUnsubscribe`: an unsubscribe on several topics removes the subscription on each of them,
/// and closes the consumer, which can't unsubscribe again.
#[test]
fn an_unsubscribe_on_several_topics_removes_the_subscription_on_each() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, SEVERAL, SubscriptionType::Exclusive).subscribe().await.unwrap();
        send_to_several(&client, &numbered(0..1), false).await;
        consumer.unsubscribe().await.unwrap();
        assert_eq!(consumer.unsubscribe().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        // Another subscription of its name starts anew, at the latest message.
        let anew = builder_on(&client, SEVERAL, SubscriptionType::Exclusive).subscribe().await.unwrap();
        assert_eq!(backlog_of_several(&server, SUBSCRIPTION), 0);
        assert!(anew.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        client.close().await.unwrap();
    });
}

/// The listener of Java `TopicsConsumerImplTest.testTopicsDistribution`, which asks the consumer it is given for its
/// topic: each topic has its own active consumer on a Failover subscription, and here the listener hears the topic,
/// with its partition's index, or -1 for one that isn't partitioned.
#[test]
fn a_consumer_on_several_topics_hears_which_it_is_active_on() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let events = Events::default();
        let consumer = builder_on(&client, SEVERAL, SubscriptionType::Failover).consumer_event_listener(events.clone());
        let _consumer = consumer.subscribe().await.unwrap();
        let active: BTreeSet<(String, i32)> = topics_of_several().into_iter().zip([-1, -1, 0, 1, 2]).collect();
        wait_until("the consumer is active everywhere", || events.active_on() == active).await;
        client.close().await.unwrap();
    });
}

/// Java `SchemaTest.testMultiTopicSetSchemaProvider` and `testMultiTopicSetSchemaProviderWithKeyValue`, with generic
/// records: each message reads with the schema that its own topic has for its version. The first schemas of two topics
/// are both version 0, and differ. Each is fetched once, for all the partitions of its topic.
#[test]
fn each_topics_messages_read_with_its_own_schemas() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = client.new_consumer(Schema::auto_consume()).topics(SEVERAL).subscription_name(SUBSCRIPTION);
        let consumer = consumer.subscribe().await.unwrap();
        let [orders, returns, partitions @ ..] = topics_of_several();
        for _ in 0..2 {
            let text = client.new_producer(Schema::string()).topic(orders.clone()).create().await.unwrap();
            text.send("text".into()).await.unwrap();
            let number = client.new_producer(Schema::int32()).topic(returns.clone()).create().await.unwrap();
            number.send(5).await.unwrap();
            for partition in &partitions {
                let pair = Schema::key_value(Schema::string(), Schema::int32());
                let pair = client.new_producer(pair).topic(partition.clone()).create().await.unwrap();
                pair.send(KeyValue { key: "k".to_string(), value: 7 }).await.unwrap();
            }
        }
        for _ in 0..10 {
            let message = consumer.receive_timeout(Duration::from_secs(10)).await.unwrap().expect("a message");
            let expected = match message.topic() {
                topic if topic == orders => GenericValue::String("text".into()),
                topic if topic == returns => GenericValue::Int32(5),
                _ => {
                    let (key, value) = (GenericValue::String("k".into()), GenericValue::Int32(7));
                    GenericValue::KeyValue(Box::new(KeyValue { key, value }))
                }
            };
            assert_eq!(message.value().unwrap().into_value(), expected, "{}", message.topic());
        }
        assert_eq!(server.received(Type::GET_SCHEMA), 3);
        client.close().await.unwrap();
    });
}

/// A partitioned topic deleted and created again without partitions leaves the consumer, which goes on with its other
/// topics. Once the topic has partitions again, the consumer gets their messages too.
#[test]
fn a_topic_left_without_partitions_leaves_the_others_and_can_come_back() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = builder_on(&client, SEVERAL, SubscriptionType::Shared);
        let consumer = consumer.auto_update_partitions_interval(Duration::from_millis(20)).subscribe().await.unwrap();
        server.with(|w| {
            (0..3).for_each(|partition| w.delete_segment(PARTITIONED, partition));
            w.create_legacy_topic(PARTITIONED, 0);
        });
        // The calls fail while a topic of the consumer's is closed.
        let deadline = Instant::now() + Duration::from_secs(10);
        let last = loop {
            match consumer.last_message_ids().await {
                Ok(last) if last.len() == 2 => break last,
                _ => assert!(Instant::now() < deadline, "the consumer still counts the deleted topic's partitions"),
            }
            compio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(last.iter().map(|id| id.topic().unwrap()).collect::<Vec<_>>(), [TOPIC, RETURNS]);
        server.with(|w| w.create_legacy_topic(PARTITIONED, 2));
        let subscribed = || (0..2).all(|p| server.with(|w| w.consumer_count(PARTITIONED, p, SUBSCRIPTION)) == 1);
        wait_until("the consumer subscribes on the new partitions", subscribed).await;
        for topic in &topics_of_several()[..4] {
            let producer = client.new_producer(Schema::string()).topic(topic.clone()).create().await.unwrap();
            producer.send("since".into()).await.unwrap();
            assert_eq!(next(&consumer).await.topic(), topic);
        }
        client.close().await.unwrap();
    });
}

/// The thread-safe and the blocking API's consumers take several topics too, as the local one's do above.
#[test]
fn the_other_apis_consume_from_several_topics() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    on_another_thread(&rt, || {
        let client = blocking::PulsarClient::builder().service_url(url.clone()).io_threads(1).build().unwrap();
        let consumer = client.new_consumer(Schema::string()).topics([TOPIC, RETURNS]).subscription_name(SUBSCRIPTION);
        let consumer = consumer.subscribe().unwrap();
        for topic in [TOPIC, RETURNS] {
            let producer = client.new_producer(Schema::string()).topic(topic).create().unwrap();
            producer.send("blocking".into()).unwrap();
            let message = consumer.receive_timeout(Duration::from_secs(10)).unwrap().expect("a message");
            assert_eq!(message.topic(), topic);
            consumer.acknowledge(message.id()).unwrap();
        }
        client.close().unwrap();
        futures_executor::block_on(async {
            let client = PulsarClient::builder().service_url(url).io_threads(1).build().await.unwrap();
            let consumer =
                client.new_consumer(Schema::string()).topics([TOPIC, RETURNS]).subscription_name(SUBSCRIPTION);
            let consumer = consumer.subscribe().await.unwrap();
            for topic in [TOPIC, RETURNS] {
                let producer = client.new_producer(Schema::string()).topic(topic).create().await.unwrap();
                producer.send("async".into()).await.unwrap();
                let message = consumer.receive_timeout(Duration::from_secs(10)).await.unwrap().expect("a message");
                assert_eq!(message.topic(), topic);
                consumer.acknowledge(message.id()).await.unwrap();
            }
            client.close().await.unwrap();
        });
    });
    rt.block_on(wait_until("the acks reached the broker", || backlog(&server, SUBSCRIPTION) == 0));
}

// The topics that match a pattern.

/// Java's topics, each with its partition count: the last isn't persistent.
const MATCHING: [(&str, u32); 4] = [
    ("persistent://acme/sales/pattern-topic-1", 0),
    ("persistent://acme/sales/pattern-topic-2", 2),
    ("persistent://acme/sales/pattern-topic-3", 3),
    ("non-persistent://acme/sales/pattern-topic-4", 0),
];
/// The pattern of [`MATCHING`]'s topics.
const PATTERN: &str = "acme/sales/pattern-topic.*";

/// The topics of [`world`], which don't match, and [`MATCHING`]'s, on a broker that evaluates patterns, or lists every
/// topic.
fn world_to_match(evaluates: bool) -> World {
    let mut world = world();
    for (topic, partitions) in MATCHING {
        world.create_legacy_topic(topic, partitions);
    }
    let matches = |pattern: &str, topic: &str| TopicsPattern::new(pattern).unwrap().matches(topic);
    world.topic_matcher = evaluates.then_some(matches);
    world
}

/// A Shared string consumer of [`SUBSCRIPTION`] on the topics that match `pattern`, which it looks for every second.
fn matching(client: &local::PulsarClient, pattern: &str) -> local::ConsumerBuilder<String> {
    let consumer = client.new_consumer(Schema::string()).topics_pattern(pattern).subscription_name(SUBSCRIPTION);
    consumer.subscription_type(SubscriptionType::Shared).pattern_auto_discovery_period(Duration::from_secs(1))
}

/// A producer of `topic` that sends each message as an entry of its own.
async fn producer_on(client: &local::PulsarClient, topic: &str) -> local::Producer<String> {
    client.new_producer(Schema::string()).topic(topic).enable_batching(false).create().await.unwrap()
}

/// How many consumers [`SUBSCRIPTION`] has on each partition of `topic`.
fn consumers_on(server: &WorldServer, topic: &str, partitions: u64) -> Vec<usize> {
    let world = server.world.borrow();
    (0..partitions).map(|partition| world.consumer_count(topic, partition, SUBSCRIPTION)).collect()
}

/// Java `PatternTopicsConsumerImplTest` `testBinaryProtoToGetTopicsOfNamespacePersistent`,
/// `testBinaryProtoToGetTopicsOfNamespaceNonPersistent` and `testBinaryProtoToGetTopicsOfNamespaceAll`, and
/// `LookupServiceTest.testGetTopicsOfGetTopicsResult`: a consumer on a pattern subscribes on the topics that match, of
/// the domains that its mode says, the persistent ones by default: on a partitioned one's partitions, as the broker
/// lists them, without looking their count up. It gets their messages, and those of no other, also from a broker that
/// lists every topic. A broker that evaluates patterns watches the persistent ones. Its own topic is a name that Java
/// makes up too.
#[test]
fn a_consumer_on_a_pattern_gets_the_messages_of_the_topics_that_match() {
    let by_mode = [
        (RegexSubscriptionMode::PersistentOnly, Mode::PERSISTENT, 6, &MATCHING[..3]),
        (RegexSubscriptionMode::NonPersistentOnly, Mode::NON_PERSISTENT, 1, &MATCHING[3..]),
        (RegexSubscriptionMode::AllTopics, Mode::ALL, 7, &MATCHING[..]),
    ];
    for (evaluates, (mode, asked, consumers, topics)) in [true, false].into_iter().flat_map(|e| by_mode.map(|m| (e, m)))
    {
        run(async {
            let server = WorldServer::start(world_to_match(evaluates)).await;
            let client = local_client(&server).await;
            let mut producers = Vec::new();
            for (topic, _) in MATCHING {
                producers.push(producer_on(&client, topic).await);
            }
            let looked_up = server.received(Type::PARTITIONED_METADATA);
            let consumer = matching(&client, PATTERN).property("team", "audit");
            let consumer = if mode == RegexSubscriptionMode::default() {
                consumer
            } else {
                consumer.subscription_topics_mode(mode)
            };
            let consumer = consumer.subscribe().await.unwrap();
            assert!(consumer.topic().starts_with("MultiTopicsConsumer-"), "{}", consumer.topic());
            assert_eq!(
                (server.received(Type::SUBSCRIBE), server.received(Type::PARTITIONED_METADATA)),
                (consumers, looked_up)
            );
            server.with(|w| {
                let ask = &w.received(Type::GET_TOPICS_OF_NAMESPACE)[0].getTopicsOfNamespace;
                assert_eq!(
                    (&*ask.namespace, ask.mode(), ask.topics_pattern.as_deref()),
                    ("acme/sales", asked, Some(PATTERN))
                );
                assert_eq!((pairs(&ask.properties), &ask.topics_hash), (vec![("team", "audit")], &None));
            });
            for producer in &producers {
                send_each(producer, &numbered(0..10)).await;
            }
            let messages = receive_messages(&consumer, 10 * topics.len()).await;
            assert!(consumer.receive_timeout(Duration::from_millis(50)).await.unwrap().is_none());
            for (topic, partitions) in topics {
                let of_topic = messages.iter().filter(|message| message.topic().starts_with(topic));
                let values = of_topic.map(|message| message.value().unwrap()).collect();
                assert_eq!(sorted(values), numbered(0..10), "{topic}");
                let subscribed = consumers_on(&server, topic, u64::from(*partitions).max(1));
                assert!(subscribed.iter().all(|count| *count == 1), "{topic}: {subscribed:?}");
            }
            let watches = usize::from(evaluates && mode == RegexSubscriptionMode::PersistentOnly);
            wait_until("the broker watches them", || server.with(|w| w.topic_watches()) == watches).await;
            consumer.unsubscribe().await.unwrap();
            client.close().await.unwrap();
        });
    }
}

/// Java `PatternTopicsConsumerImplTest` `testAutoSubscribePatternConsumer`, `testAutoUnsubscribePatternConsumer`,
/// `testSubscribePatterBrokerDisable` and `testPreciseRegexpSubscribeDisabledTopicWatcher`, and Go
/// `TestRegexConsumerDiscover`: with no topic at first, the consumer finds those that come, whichever broker lists
/// them, then a partition added to one, and leaves those that are deleted. It gets the messages of those it has.
#[test]
fn a_consumer_on_a_pattern_follows_the_topics_that_come_and_go() {
    for evaluates in [true, false] {
        run(async {
            let mut world = world();
            world.topic_matcher = world_to_match(evaluates).topic_matcher;
            let server = WorldServer::start(world).await;
            let client = local_client(&server).await;
            let consumer = matching(&client, PATTERN).subscribe().await.unwrap();
            assert_eq!(server.received(Type::SUBSCRIBE), 0);

            let [one, two, three] = [0, 1, 2].map(|at| MATCHING[at].0);
            server.with(|w| {
                MATCHING[..3].iter().for_each(|(topic, partitions)| w.create_legacy_topic(topic, *partitions))
            });
            let all = || server.received(Type::FLOW) == 6;
            wait_until("the consumer is on the topics", all).await;
            for topic in [one, two, three] {
                send_each(&producer_on(&client, topic).await, &numbered(0..10)).await;
            }
            assert_eq!(receive(&consumer, 30).await.len(), 30);

            server.with(|w| {
                w.update_partitions(two, 3);
                w.delete_segment(one, 0);
                (0..3).for_each(|partition| w.delete_segment(three, partition));
            });
            let added = || server.received(Type::FLOW) > 6 && consumers_on(&server, two, 3) == [1, 1, 1];
            wait_until("the consumer is on the partition added", added).await;
            let last = consumer.last_message_ids().await.unwrap();
            let topics = [0, 1, 2].map(|index| format!("{two}-partition-{index}"));
            assert!(last.iter().map(|id| id.topic().unwrap()).eq(topics.iter().map(String::as_str)), "{last:?}");
            send_each(&producer_on(&client, two).await, &numbered(10..40)).await;
            assert_eq!(sorted(receive(&consumer, 30).await), numbered(10..40));
            consumer.unsubscribe().await.unwrap();
            client.close().await.unwrap();
        });
    }
}

/// Java `PatternTopicsConsumerImplAuthTest.testBinaryProtoToGetTopicsOfNamespace`: a client that may not list the
/// namespace's topics doesn't subscribe on a pattern.
#[test]
fn a_subscribe_on_a_pattern_fails_when_the_broker_refuses_the_list() {
    run(async {
        let server = WorldServer::start(world_to_match(true)).await;
        server.with(|w| w.fail_topic_lists.push_back(ServerError::AuthorizationError));
        let client = local_client(&server).await;
        let refused = matching(&client, PATTERN).subscribe().await.unwrap_err();
        assert_eq!((refused.kind(), server.received(Type::SUBSCRIBE)), (ErrorKind::Authorization, 0));
        client.close().await.unwrap();
    });
}

/// Java `PatternMultiTopicsConsumerTest.testFailedSubscribe`: a topic that refuses the consumer fails the subscribe on
/// a pattern too, which leaves no consumer on the others. A topic deleted since the list came doesn't.
#[test]
fn a_topic_that_refuses_the_consumer_fails_the_subscribe_on_a_pattern() {
    run(async {
        let server = WorldServer::start(world_to_match(true)).await;
        let client = local_client(&server).await;
        let [one, two, three] = [0, 1, 2].map(|at| MATCHING[at].0);
        let held = builder_on(&client, [one], SubscriptionType::Exclusive).subscribe().await.unwrap();
        let failover = || matching(&client, PATTERN).subscription_type(SubscriptionType::Failover);
        let refused = failover().subscribe().await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ConsumerBusy);
        assert!(refused.to_string().contains(one), "{refused}");
        assert_eq!((consumers_on(&server, two, 2), consumers_on(&server, three, 3)), (vec![0; 2], vec![0; 3]));

        held.close().await.unwrap();
        server.with(|w| w.fail_subscribes_to.insert(one.into(), [ServerError::TopicNotFound].into()));
        let consumer = failover().subscribe().await.unwrap();
        assert_eq!((consumers_on(&server, two, 2), consumers_on(&server, three, 3)), (vec![1; 2], vec![1; 3]));
        // It is there again the next time.
        wait_until("the consumer is on the topic", || consumers_on(&server, one, 1) == [1]).await;
        consumer.close().await.unwrap();
        client.close().await.unwrap();
    });
}

/// Go `TestMultiTopicAckIDList` and `TestRegexTopicGetLastMessageIDs`, on a pattern: acks go to the topics that their
/// ids name, and the messages left come again to the next consumer. An id that names no topic is refused, though only
/// one matches. Each topic has its last message id, by name.
#[test]
fn a_consumer_on_a_pattern_acknowledges_on_the_topics_that_its_ids_name() {
    run(async {
        let server = WorldServer::start(world_to_match(true)).await;
        let client = local_client(&server).await;
        let [one, two] = [MATCHING[0].0.to_string(), format!("{}-partition-0", MATCHING[1].0)];
        let consumer = matching(&client, "acme/sales/pattern-topic-[12]").subscribe().await.unwrap();
        send_each(&producer_on(&client, &one).await, &numbered(0..3)).await;
        let sent = send_each(&producer_on(&client, &two).await, &numbered(0..2)).await;
        let messages = receive_messages(&consumer, 5).await;
        let received = by_topic(&messages);
        let ((first, on_first), (second, on_second)) = (&received[one.as_str()], &received[two.as_str()]);
        assert_eq!((first, second), (&numbered(0..3), &numbered(0..2)));
        let last = consumer.last_message_ids().await.unwrap();
        let last: Vec<_> = last.iter().map(|id| (id.topic().unwrap(), id.0.entry_id)).collect();
        assert_eq!(last, [(&*one, 2), (&*two, 1), (&*format!("{}-partition-1", MATCHING[1].0), -1)]);
        consumer.acknowledge_list(&[on_first[0].clone(), on_first[2].clone(), on_second[1].clone()]).await.unwrap();
        consumer.close().await.unwrap();

        let consumer = matching(&client, "acme/sales/pattern-topic-[12]").subscribe().await.unwrap();
        let again = receive_messages(&consumer, 2).await;
        let left = by_topic(&again);
        assert_eq!((&left[one.as_str()].0, &left[two.as_str()].0), (&numbered(1..2), &numbered(0..1)));
        consumer.close().await.unwrap();
        let alone = matching(&client, &regex_lite::escape(&one)).subscribe().await.unwrap();
        let refused = alone.acknowledge(&sent[0]).await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::InvalidConfiguration);
        assert!(refused.to_string().contains("names no topic"), "{refused}");
        client.close().await.unwrap();
    });
}

/// Java `TopicGCTest` `testRecreateConsumerAfterOnePartGc` and `testAppendCreateConsumerAfterOnePartGc`, on a pattern:
/// a partitioned topic that lost a partition, as the broker deletes an inactive one, though its metadata still counts
/// it, keeps its other partition's consumer, and a new consumer takes that one.
#[test]
fn a_partition_that_is_gone_keeps_no_consumer_from_the_others() {
    run(async {
        let server = WorldServer::start(world_to_match(true)).await;
        let client = local_client(&server).await;
        let two = MATCHING[1].0;
        let consumer = matching(&client, two).subscribe().await.unwrap();
        let producer = producer_on(&client, &format!("{two}-partition-1")).await;
        send_each(&producer, &numbered(0..2)).await;
        server.with(|w| w.delete_segment(two, 0));
        for message in receive_messages(&consumer, 2).await {
            consumer.acknowledge(message.id()).await.unwrap();
        }
        consumer.close().await.unwrap();
        let consumer = matching(&client, two).subscribe().await.unwrap();
        send_each(&producer, &numbered(2..3)).await;
        assert_eq!(receive(&consumer, 1).await, numbered(2..3));
        client.close().await.unwrap();
    });
}

/// Java `ConsumerBuilderImplTest.testLoadConfNotModified`: a consumer looks for the topics that match its pattern every
/// 60 s by default, and as Java's `setPatternAutoDiscoveryPeriod` has it, every second at most. Java
/// `PulsarClientImplTest.testConsumerIsClosed`: closing the client closes a consumer that found none.
#[test]
fn a_consumer_on_a_pattern_looks_for_its_topics_every_minute_by_default() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let consumer = client.new_consumer(Schema::string()).topics_pattern(PATTERN).subscription_name(SUBSCRIPTION);
        let settings = format!("{consumer:?}");
        assert!(settings.contains("pattern_period: 60s, pattern_mode: PersistentOnly"), "{settings}");
        let consumer = consumer.subscribe().await.unwrap();
        assert!(consumer.last_message_ids().await.unwrap().is_empty());
        let often = matching(&client, PATTERN).pattern_auto_discovery_period(Duration::ZERO).subscribe().await.unwrap();
        assert!(often.receive_timeout(Duration::from_millis(500)).await.unwrap().is_none());
        assert_eq!(server.received(Type::GET_TOPICS_OF_NAMESPACE), 2);
        client.close().await.unwrap();
        assert_eq!(consumer.receive().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
    });
}

/// Java `MultiTopicsConsumerTest.testMultipleIOThreads`: a client with several event loops subscribes on a pattern that
/// matches a topic of 100 partitions and 100 others, in the thread-safe and the blocking API. Then Java
/// `SchemaTest.testGetSchemaWithPatternTopic`: with a schema that reads any message, of whichever topic.
#[test]
fn the_other_apis_consume_from_a_pattern() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let mut world = world_to_match(true);
        world.create_legacy_topic("persistent://acme/billing/many", 100);
        (0..100).for_each(|i| world.create_legacy_topic(&format!("persistent://acme/billing/many-{i}"), 0));
        let server = WorldServer::start(world).await;
        let url = server.url();
        (server, url)
    });
    let topics = ["persistent://acme/billing/many-partition-99", "persistent://acme/billing/many-99"];
    on_another_thread(&rt, || {
        let client = blocking::PulsarClient::builder().service_url(url.clone()).io_threads(4).build().unwrap();
        let consumer = client.new_consumer(Schema::string()).topics_pattern("acme/billing/many.*");
        let consumer = consumer.subscription_name(SUBSCRIPTION).subscribe().unwrap();
        assert_eq!(consumer.last_message_ids().unwrap().len(), 200);
        for topic in topics {
            let producer = client.new_producer(Schema::string()).topic(topic).create().unwrap();
            producer.send("blocking".into()).unwrap();
            let message = consumer.receive_timeout(Duration::from_secs(10)).unwrap().expect("a message");
            assert_eq!(message.topic(), topic);
        }
        client.close().unwrap();
        futures_executor::block_on(async {
            let client = PulsarClient::builder().service_url(url).io_threads(4).build().await.unwrap();
            let consumer = client.new_consumer(Schema::auto_consume()).topics_pattern("acme/billing/many.*");
            let consumer = consumer.subscription_name("any-schema").subscribe().await.unwrap();
            assert_eq!(consumer.last_message_ids().await.unwrap().len(), 200);
            for topic in topics {
                let producer = client.new_producer(Schema::string()).topic(topic).create().await.unwrap();
                producer.send("async".into()).await.unwrap();
                let message = consumer.receive_timeout(Duration::from_secs(10)).await.unwrap().expect("a message");
                assert_eq!(message.topic(), topic);
                assert_eq!(message.value().unwrap().into_value(), GenericValue::String("async".into()));
            }
            client.close().await.unwrap();
        });
    });
    drop(server);
}

// The watch on the topics that match a pattern.

/// A client of a broker that evaluates patterns, with the topics of [`world`], none of which match.
async fn watched_client() -> (WorldServer, local::PulsarClient) {
    let mut world = world();
    world.topic_matcher = world_to_match(true).topic_matcher;
    let server = WorldServer::start(world).await;
    let client = local_client(&server).await;
    (server, client)
}

/// [`matching`], for only the watch to tell the consumer of a topic, as Java's tests have it: it looks for the topics
/// every 1,000 minutes.
fn watching(client: &local::PulsarClient, pattern: &str) -> local::ConsumerBuilder<String> {
    matching(client, pattern).pattern_auto_discovery_period(Duration::from_secs(60_000))
}

/// Waits for `consumer` to be on those partitions of each topic of `topics`, and on no other, for up to 10 seconds.
async fn wait_for_partitions(consumer: &local::Consumer<String>, topics: &[(&str, Range<u64>)]) {
    let names = topics.iter().flat_map(|(topic, on)| on.clone().map(move |i| format!("{topic}-partition-{i}")));
    wait_for_topics(consumer, names.collect()).await;
}

/// Waits for `consumer` to be on `topics`, by their last message ids, and on no other, for up to 10 seconds.
async fn wait_for_topics(consumer: &local::Consumer<String>, topics: BTreeSet<String>) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        // A topic that is going has none.
        let last = consumer.last_message_ids().await;
        let on = last.iter().flatten().map(|id| id.topic().unwrap().to_string()).collect::<BTreeSet<_>>();
        if last.is_ok() && on == topics {
            return;
        }
        assert!(Instant::now() < deadline, "not on {topics:?} after 10 seconds: {last:?}");
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// How many times the client asked for a list of the topics, and for a watch on them.
fn asked_for_topics(server: &WorldServer) -> (usize, usize) {
    (server.received(Type::GET_TOPICS_OF_NAMESPACE), server.received(Type::WATCH_TOPIC_LIST))
}

/// Java `PatternTopicsConsumerImplTest.testSubscribePatterWithOutTopicDomain`, and two that are only in its releases,
/// `testAutoSubscribePatterConsumerFromBrokerWatcher` and `testPreciseRegexpSubscribe`: a consumer on a pattern that
/// matched nothing is on a topic, partitioned or not, once it is created, without another list. The broker tells it,
/// whether the topic came after the watch was open or before, but of no topic that doesn't match.
#[test]
fn a_consumer_on_a_pattern_is_told_of_the_topics_that_come() {
    let topic = MATCHING[0].0;
    let precise = format!("{topic}$");
    for (pattern, partitions) in [(PATTERN, 4), (&precise, 1), (&precise, 0)] {
        for open in [true, false] {
            run(async {
                let (server, client) = watched_client().await;
                let consumer = watching(&client, pattern).subscribe().await.unwrap();
                if open {
                    wait_until("the watch is open", || server.with(|w| w.topic_watches()) == 1).await;
                    server.with(|w| w.create_legacy_topic("persistent://acme/sales/returns", 0));
                }
                server.with(|w| w.create_legacy_topic(topic, partitions));
                match partitions {
                    0 => wait_for_topics(&consumer, [topic.to_string()].into()).await,
                    _ => wait_for_partitions(&consumer, &[(topic, 0..partitions.into())]).await,
                }
                send_each(&producer_on(&client, topic).await, &numbered(0..8)).await;
                assert_eq!(sorted(receive(&consumer, 8).await), numbered(0..8));
                assert_eq!(asked_for_topics(&server), (1, 1));
                client.close().await.unwrap();
            });
        }
    }
}

/// Java `TopicsConsumerImplTest.testPartitionsUpdatesForMultipleTopics`, and `TopicGCTest`, `testPhasePartDeletion` and
/// `testExpandPartitions`: a consumer on a pattern is on the partitions added to each topic, and leaves those that go,
/// one by one, as the broker deletes inactive ones, down to a topic's last. It is on them again once they are back. The
/// broker tells it of each.
#[test]
fn a_consumer_on_a_pattern_is_told_of_the_partitions_that_come_and_go() {
    run(async {
        let (server, client) = watched_client().await;
        let [two, three] = [1, 2].map(|at| MATCHING[at].0);
        server.with(|w| w.create_legacy_topic(two, 2));
        let failover = watching(&client, PATTERN).subscription_type(SubscriptionType::Failover);
        let consumer = failover.subscribe().await.unwrap();
        wait_until("the watch is open", || server.with(|w| w.topic_watches()) == 1).await;
        wait_for_partitions(&consumer, &[(two, 0..2)]).await;
        server.with(|w| w.update_partitions(two, 5));
        wait_for_partitions(&consumer, &[(two, 0..5)]).await;
        server.with(|w| w.create_legacy_topic(three, 3));
        wait_for_partitions(&consumer, &[(two, 0..5), (three, 0..3)]).await;
        server.with(|w| w.update_partitions(three, 5));
        wait_for_partitions(&consumer, &[(two, 0..5), (three, 0..5)]).await;

        for partition in 0..5 {
            server.with(|w| w.delete_segment(two, partition));
            wait_for_partitions(&consumer, &[(two, partition + 1..5), (three, 0..5)]).await;
        }
        server.with(|w| w.create_legacy_topic(two, 2));
        wait_for_partitions(&consumer, &[(two, 0..2), (three, 0..5)]).await;
        server.with(|w| w.update_partitions(two, 3));
        wait_for_partitions(&consumer, &[(two, 0..3), (three, 0..5)]).await;
        assert_eq!((consumers_on(&server, two, 3), consumers_on(&server, three, 5)), (vec![1; 3], vec![1; 5]));
        assert_eq!(asked_for_topics(&server), (1, 1));
        client.close().await.unwrap();
    });
}
