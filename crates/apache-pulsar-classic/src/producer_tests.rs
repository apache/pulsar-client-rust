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

//! Classic producers over real loopback sockets, against the simulated world of `apache-pulsar-testkit`, in the
//! three APIs.
//!
//! The classic producer's decisions are tested deterministically in the protocol crate, and its task in
//! `apache-pulsar`'s tests; these tests check what this crate adds: the builders and their defaults, topic names,
//! ids, the three client models, routing, and the producer on a topic partitioned or not, end to end.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use apache_pulsar_protocol::hash;
use apache_pulsar_protocol::proto;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_testkit::scalable::World;
use apache_pulsar_testkit::server::WorldServer;
use futures_util::FutureExt;
use futures_util::future::{Either, join, select};
use futures_util::stream::{FuturesOrdered, StreamExt};

use crate::{
    CompressionType, ErrorKind, HashingScheme, MessageRouter, MessageRoutingMode, ProducerAccessMode, PulsarClient,
    RoutedMessage, Schema, Token, blocking, local,
};

const TOPIC: &str = "persistent://acme/sales/orders";
const PARTITIONED: &str = "persistent://acme/sales/partitioned";

/// A world with [`TOPIC`], which isn't partitioned, and [`PARTITIONED`], which has three partitions.
fn world() -> World {
    let mut world = World::default();
    world.create_legacy_topic(TOPIC, 0);
    world.create_legacy_topic(PARTITIONED, 3);
    world
}

pub(crate) fn run<F: Future>(f: F) -> F::Output {
    compio::runtime::Runtime::new().unwrap().block_on(f)
}

pub(crate) async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting until {what}");
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(crate) async fn local_client(server: &WorldServer) -> local::PulsarClient {
    local::PulsarClient::builder()
        .service_url(server.url())
        .operation_timeout(Duration::from_secs(5))
        .build()
        .await
        .unwrap()
}

/// A client whose operations time out after 300 ms.
async fn quick_client(server: &WorldServer) -> local::PulsarClient {
    let builder = local::PulsarClient::builder().service_url(server.url());
    builder.operation_timeout(Duration::from_millis(300)).build().await.unwrap()
}

/// The values stored on [`TOPIC`], in order.
fn stored_values(server: &WorldServer) -> Vec<String> {
    let messages = server.world.borrow().messages(TOPIC);
    messages.iter().map(|m| String::from_utf8(m.payload.to_vec()).unwrap()).collect()
}

/// Routes by the `region` property: east to the first partition, west to the last. A message from neither goes to
/// the partition its value's length names, which may not exist, unless it has a key: to the second.
struct ByRegion;

impl MessageRouter for ByRegion {
    fn choose_partition(&self, message: &RoutedMessage<'_>, partitions: u32) -> u32 {
        match (message.property("region"), message.key()) {
            (Some("east"), _) => 0,
            (Some("west"), _) => partitions - 1,
            (_, Some(_)) => 1,
            _ => message.data().len() as u32,
        }
    }
}

/// Runs `test` on a thread of its own, while this thread's runtime serves `server`'s world, for the APIs that block
/// or run their own loops.
pub(crate) fn on_another_thread<R: Send>(rt: &compio::runtime::Runtime, test: impl FnOnce() -> R + Send) -> R {
    std::thread::scope(|scope| {
        let handle = scope.spawn(test);
        rt.block_on(async {
            while !handle.is_finished() {
                compio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        handle.join().unwrap()
    })
}

#[test]
fn a_lone_message_is_an_entry_of_its_own() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        assert!(format!("{client:?}").starts_with("local::PulsarClient"));
        let producer = client.new_producer(Schema::string()).topic("acme/sales/orders").create().await.unwrap();
        assert_eq!(producer.topic(), TOPIC);
        // The broker picked the name.
        assert!(producer.producer_name().starts_with("sim-"), "{}", producer.producer_name());
        let id = producer.send("a".to_string()).await.unwrap();
        // Batching is on, but a message alone in its batch is a plain entry, as Java v4 writes it: its id has no
        // batch index, and the topic no partition.
        assert_eq!((id.0.partition, id.0.batch_index), (-1, -1));
        {
            let world = server.world.borrow();
            let stored = world.stored(TOPIC);
            assert_eq!(stored.len(), 1);
            assert_eq!((stored[0].ledger_id as i64, stored[0].entry_id as i64), (id.0.ledger_id, id.0.entry_id));
            assert_eq!(&stored[0].value[..], b"a");
            assert_eq!(stored[0].metadata.num_messages_in_batch, None);
            assert_eq!(id.to_string(), format!("{}:{}:-1", stored[0].ledger_id, stored[0].entry_id));
            // The migration bridge marks its producers; a classic producer isn't one of them.
            let registration = &world.received(Type::PRODUCER)[0].producer;
            assert!(registration.metadata.iter().all(|kv| kv.key != "__pulsar.v5.managed"));
        }
        producer.close().await.unwrap();
        assert_eq!(producer.send("b".to_string()).await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        client.close().await.unwrap();
    });
}

#[test]
fn messages_sent_together_share_a_batch() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        let (a, b) = futures_util::future::join(producer.send("a".into()), producer.send("b".into())).await;
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!((a.0.ledger_id, a.0.entry_id), (b.0.ledger_id, b.0.entry_id));
        assert_eq!((a.0.batch_index, b.0.batch_index), (0, 1));
        assert!(a < b);
        assert_eq!(b.to_string(), format!("{}:{}:-1:1", b.0.ledger_id, b.0.entry_id));
        assert_eq!(server.world.borrow().stored(TOPIC)[0].metadata.num_messages_in_batch, Some(2));
        producer.new_message().value("c".to_string()).send().now_or_never();
        producer.flush().await.unwrap();
        assert_eq!(stored_values(&server), ["a", "b", "c"]);
        client.close().await.unwrap();
    });
}

#[test]
fn a_non_persistent_topic_takes_messages_too() {
    const NON_PERSISTENT: &str = "non-persistent://acme/sales/clicks";
    run(async {
        let mut world = world();
        world.create_legacy_topic(NON_PERSISTENT, 0);
        let server = WorldServer::start(world).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(NON_PERSISTENT).create().await.unwrap();
        assert_eq!(producer.topic(), NON_PERSISTENT);
        // The broker keeps no ledger for a non-persistent topic: it acknowledges every entry as 0:0.
        assert_eq!(producer.send("a".into()).await.unwrap().to_string(), "0:0:-1");
        let (b, c) = futures_util::future::join(producer.send("b".into()), producer.send("c".into())).await;
        assert_eq!([b.unwrap().to_string(), c.unwrap().to_string()], ["0:0:-1:0", "0:0:-1:1"]);
        let messages = server.world.borrow().messages(NON_PERSISTENT);
        let values: Vec<_> = messages.iter().map(|m| String::from_utf8(m.payload.to_vec()).unwrap()).collect();
        assert_eq!(values, ["a", "b", "c"]);
        client.close().await.unwrap();
    });
}

#[test]
fn the_builders_settings_reach_the_broker() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let builder = client
            .new_producer(Schema::string())
            .topic(TOPIC)
            .producer_name("fields")
            .access_mode(ProducerAccessMode::Exclusive)
            .send_timeout(Duration::from_secs(5))
            .block_if_queue_full(true)
            .initial_sequence_id(41)
            .property("team", "orders")
            .batching_max_publish_delay(Duration::from_millis(2))
            .batching_max_messages(10)
            .batching_max_bytes(1 << 20);
        assert!(format!("{builder:?}").contains("fields"));
        let producer = builder.create().await.unwrap();
        assert_eq!(producer.producer_name(), "fields");
        assert_eq!(producer.last_sequence_id(), 41);
        assert!(format!("{producer:?}").contains(TOPIC));
        let event_time = UNIX_EPOCH + Duration::from_millis(1_700_000_000_123);
        let message = producer
            .new_message()
            .key("k")
            .value("v".to_string())
            .property("a", "1")
            .event_time(event_time)
            .sequence_id(100)
            .deliver_at(UNIX_EPOCH + Duration::from_millis(1_900_000_000_000))
            .replication_clusters(["east", "west"]);
        assert!(format!("{message:?}").contains("\"k\""));
        message.send().await.unwrap();
        let before = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
        producer.new_message().value("later".to_string()).deliver_after(Duration::from_secs(60)).send().await.unwrap();
        {
            let world = server.world.borrow();
            let stored = world.stored(TOPIC);
            // A message with a delivery time is an entry of its own: its fields are the entry's.
            let first = &stored[0].metadata;
            assert_eq!((first.sequence_id, first.partition_key.as_deref()), (100, Some("k")));
            assert_eq!(first.event_time, Some(1_700_000_000_123));
            assert!(first.properties.iter().any(|p| p.key == "a" && p.value == "1"));
            assert_eq!(first.deliver_at_time, Some(1_900_000_000_000));
            assert_eq!(first.replicate_to, ["east", "west"]);
            assert_eq!(first.producer_name, "fields");
            // The application's id doesn't move the counter: the next is the one after the initial.
            assert_eq!(stored[1].metadata.sequence_id, 42);
            assert!(stored[1].metadata.deliver_at_time.unwrap() >= before + 60_000);
            let registration = &world.received(Type::PRODUCER)[0].producer;
            assert_eq!(registration.producer_name.as_deref(), Some("fields"));
            assert!(registration.metadata.iter().any(|kv| kv.key == "team" && kv.value == "orders"));
        }
        // A message needs a value.
        let none = producer.new_message().key("k").send().await.unwrap_err();
        assert_eq!(none.kind(), ErrorKind::InvalidConfiguration);
        client.close().await.unwrap();
    });
}

#[test]
fn create_refuses_what_it_cant_produce_to() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let create = |topic: Option<&str>| {
            let mut builder = client.new_producer(Schema::string());
            if let Some(topic) = topic {
                builder = builder.topic(topic);
            }
            builder.create()
        };
        for topic in [None, Some(" "), Some("topic://acme/sales/orders")] {
            assert_eq!(create(topic).await.unwrap_err().kind(), ErrorKind::InvalidConfiguration, "{topic:?}");
        }
        // Routing settings that Java's builder refuses.
        let producer = || client.new_producer(Schema::string()).topic(TOPIC);
        let routings = [
            producer().message_routing_mode(MessageRoutingMode::CustomPartition),
            producer().message_router(ByRegion).message_routing_mode(MessageRoutingMode::SinglePartition),
            producer().round_robin_router_batching_partition_switch_frequency(0),
            producer().auto_update_partitions_interval(Duration::ZERO),
        ];
        for routing in routings {
            let settings = format!("{routing:?}");
            assert_eq!(routing.create().await.unwrap_err().kind(), ErrorKind::InvalidConfiguration, "{settings}");
        }
        assert_eq!(server.received(Type::PRODUCER), 0);
        // A schema only consumers decode with.
        let auto = client.new_producer(Schema::auto_consume()).topic(TOPIC).create().await.unwrap_err();
        assert_eq!(auto.kind(), ErrorKind::InvalidConfiguration);
        client.close().await.unwrap();
        assert_eq!(create(Some(TOPIC)).await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
    });
}

#[test]
fn payloads_over_the_threshold_are_compressed() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client
            .new_producer(Schema::string())
            .topic(TOPIC)
            .enable_batching(false)
            .compression_type(CompressionType::Lz4)
            .create()
            .await
            .unwrap();
        // Java v4's threshold: a payload of 4 KiB or less stays as it is.
        let (at, over) = ("x".repeat(4096), "x".repeat(4097));
        producer.send(at.clone()).await.unwrap();
        producer.send(over.clone()).await.unwrap();
        let lowered = client
            .new_producer(Schema::string())
            .topic(TOPIC)
            .enable_batching(false)
            .compression_type(CompressionType::Lz4)
            .compression_min_msg_body_size(0)
            .create()
            .await
            .unwrap();
        lowered.send("small".into()).await.unwrap();
        let codecs: Vec<_> = server.world.borrow().stored(TOPIC).iter().map(|s| s.metadata.compression).collect();
        assert_eq!(codecs, [None, Some(proto::CompressionType::LZ4), Some(proto::CompressionType::LZ4)]);
        assert_eq!(stored_values(&server), [at, over, "small".into()]);
        client.close().await.unwrap();
    });
}

#[test]
fn at_the_memory_limit_a_send_fails_by_default() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client =
            local::PulsarClient::builder().service_url(server.url()).memory_limit(4 * 1024).build().await.unwrap();
        let producer = client.new_producer(Schema::bytes()).topic(TOPIC).create().await.unwrap();
        producer.send(vec![0; 10]).await.unwrap();
        server.with(|w| w.hold_receipts = true);
        // Each message counts its payload plus 1 KiB. A reservation succeeds while usage is at or below the limit:
        // the fourth goes over it, and the fifth doesn't fit.
        let mut pending = FuturesOrdered::new();
        for _ in 0..4 {
            pending.push_back(producer.send(vec![0; 10]));
        }
        assert!(pending.next().now_or_never().is_none(), "the receipts are held");
        let full = producer.send(vec![0; 10]).await.unwrap_err();
        assert_eq!(full.kind(), ErrorKind::MemoryBufferFull);
        server.with(|w| {
            w.hold_receipts = false;
            w.release_receipts();
        });
        while let Some(result) = pending.next().await {
            result.unwrap();
        }
        wait_until("the memory is released", || client.core().memory().used() == 0).await;
        client.close().await.unwrap();
    });
}

#[test]
fn an_idle_producer_registers_again_after_its_connection_goes() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        server.with(|w| {
            for conn in w.open_connections() {
                w.kill(conn);
            }
        });
        // As Java v4's producer does, whether or not it has messages to send.
        wait_until("the producer registers again", || server.received(Type::PRODUCER) == 2).await;
        producer.send("after".into()).await.unwrap();
        assert_eq!(stored_values(&server), ["after"]);
        client.close().await.unwrap();
    });
}

/// Java `ClientCnxTest.testCnxReceiveSendError` and
/// `BrokerClientIntegrationTest.testDisconnectClientWithoutClosingConnection`: the broker refuses the sends of a
/// producer, as it can while it unloads the topic. That producer registers again, on the connection that it has, and
/// its messages are stored once each, in order. The producer and the consumer that share the connection go on without a
/// new registration, and the consumer gets no message twice.
#[test]
fn a_refused_send_leaves_the_others_on_the_connection_alone() {
    const OTHER: &str = "persistent://acme/sales/returns";
    run(async {
        let mut world = world();
        world.create_legacy_topic(OTHER, 0);
        let server = WorldServer::start(world).await;
        let client = local_client(&server).await;
        let producer = |topic| client.new_producer(Schema::string()).topic(topic).enable_batching(false).create();
        let (refused, other) = (producer(TOPIC).await.unwrap(), producer(OTHER).await.unwrap());
        let consumer = client.new_consumer(Schema::string()).topic(OTHER).subscription_name("sub").subscribe();
        let consumer = consumer.await.unwrap();
        other.send("a".into()).await.unwrap();
        assert_eq!(consumer.receive().await.unwrap().value().unwrap(), "a");
        refused.send("first".into()).await.unwrap();
        let connections = server.received(Type::CONNECT);
        server.with(|w| w.fail_sends.extend([proto::ServerError::PersistenceError; 2]));
        let (second, third) = join(refused.send("second".into()), refused.send("third".into())).await;
        assert!(second.unwrap() < third.unwrap());
        refused.send("last".into()).await.unwrap();
        assert_eq!(stored_values(&server), ["first", "second", "third", "last"]);
        other.send("b".into()).await.unwrap();
        assert_eq!(consumer.receive().await.unwrap().value().unwrap(), "b");
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        assert_eq!((server.received(Type::PRODUCER), server.received(Type::SUBSCRIBE)), (3, 1));
        assert_eq!(server.received(Type::CONNECT), connections);
        client.close().await.unwrap();
    });
}

/// A receipt for a later message than the oldest on its way tells that the broker lost one. The producer closes its
/// connection, as Java's does, and writes its messages again on a new one.
#[test]
fn a_lost_receipt_closes_the_connection() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        let connections = server.received(Type::CONNECT);
        server.with(|w| w.hold_receipts = true);
        let stored = Box::pin(wait_until("it is stored", || stored_values(&server) == ["first"]));
        let Either::Right(((), first)) = select(Box::pin(producer.send("first".into())), stored).await else {
            panic!("confirmed without a receipt");
        };
        server.with(|w| {
            w.hold_receipts = false;
            w.lose_receipts();
        });
        let (first, second) = join(first, producer.send("second".into())).await;
        assert!(first.unwrap() < second.unwrap());
        assert_eq!(stored_values(&server), ["first", "second", "first", "second"]);
        assert_eq!(server.received(Type::CONNECT), connections + 1);
        client.close().await.unwrap();
    });
}

/// Java `ClientCnxTest.testHandleCloseProducer`: the broker closes a producer, as it unloads the topic, after it
/// refused one of its messages or not. The producer registers again, once, on the connection that it has, and the
/// messages sent meanwhile are stored once each, in order.
#[test]
fn a_producer_comes_back_to_an_unloaded_topic() {
    run(async {
        for refuses in [false, true] {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
            producer.send("before".into()).await.unwrap();
            let connections = server.received(Type::CONNECT);
            server.with(|w| w.fail_sends.extend(refuses.then_some(proto::ServerError::PersistenceError)));
            let mut refused = Box::pin(producer.send("refused".into()));
            let sent = Box::pin(wait_until("it is refused", || server.world.borrow().fail_sends.is_empty()));
            let _ = select(&mut refused, sent).await;
            server.with(|w| w.unload(TOPIC, 0));
            let (refused, meanwhile) = join(refused, producer.send("meanwhile".into())).await;
            assert!(refused.unwrap() < meanwhile.unwrap());
            assert_eq!(stored_values(&server), ["before", "refused", "meanwhile"]);
            assert_eq!((server.received(Type::PRODUCER), server.received(Type::CONNECT)), (2, connections));
            client.close().await.unwrap();
        }
    });
}

/// Java `ClientErrorsTest.testProducerCreateSuccessAfterRetry`: create tries again while the broker isn't ready for the
/// producer.
#[test]
fn create_tries_again_while_the_broker_isnt_ready() {
    run(async {
        let server = WorldServer::start(world()).await;
        server.with(|w| w.fail_producers.push_back(proto::ServerError::ServiceNotReady));
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        producer.send("a".into()).await.unwrap();
        assert_eq!((server.received(Type::PRODUCER), stored_values(&server)), (2, vec!["a".to_string()]));
        client.close().await.unwrap();
    });
}

/// Java's client asks again after any failure that can pass (`PulsarClientImpl.getPartitionedTopicMetadata`): a create
/// waits out a broker's trouble with its metadata, as it asks for the topic's partitions, and for the broker that has
/// it. If that doesn't pass, it fails at the operation timeout, and says why.
#[test]
fn create_waits_out_a_brokers_trouble_with_its_metadata() {
    use proto::ServerError::{MetadataError, PersistenceError, UnknownError};
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        server.with(|w| {
            w.fail_partition_lookups.extend([MetadataError, PersistenceError, UnknownError]);
            w.fail_lookups.extend([MetadataError, PersistenceError, UnknownError]);
        });
        client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        assert_eq!((server.received(Type::PARTITIONED_METADATA), server.received(Type::LOOKUP)), (4, 4));
        client.close().await.unwrap();

        let client = quick_client(&server).await;
        server.with(|w| w.fail_partition_lookups.extend([MetadataError; 10]));
        let error = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap_err();
        let why = format!("Timeout: the partitions of {TOPIC} timed out: Other: broker error MetadataError: {TOPIC}: ");
        assert!(error.to_string().starts_with(&why), "{error}");
        client.close().await.unwrap();
    });
}

/// A broker that isn't ready for a lookup is asked again over another connection. The producer on the first one stays
/// on it, where Java's would register again, and the connection closes with the producer.
#[test]
fn a_broker_that_isnt_ready_for_a_lookup_keeps_its_producers() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let create = || client.new_producer(Schema::string()).topic(TOPIC).create();
        let first = create().await.unwrap();
        server.with(|w| w.fail_partition_lookups.push_back(proto::ServerError::ServiceNotReady));
        let second = create().await.unwrap();
        first.send("first".into()).await.unwrap();
        second.send("second".into()).await.unwrap();
        assert_eq!(server.received(Type::PRODUCER), 2);
        assert_eq!(server.world.borrow().open_connections(), [0, 1]);
        first.close().await.unwrap();
        wait_until("its connection closes", || server.world.borrow().open_connections() == [1]).await;
        second.send("again".into()).await.unwrap();
        assert_eq!((server.received(Type::PRODUCER), stored_values(&server).len()), (2, 3));
        client.close().await.unwrap();
    });
}

/// The broker of a topic has as many connections as it takes: a create and a subscribe fail with that, at once. The
/// producer that the topic had, before it moved there, keeps trying, and its message waits.
#[test]
fn a_topics_broker_that_takes_no_more_connections() {
    run(async {
        let server = WorldServer::start(world()).await;
        let full = WorldServer::start(World::default()).await;
        full.with(|w| w.refuse_connections = Some(proto::ServerError::NotAllowedError));
        let client = local_client(&server).await;
        let create = || client.new_producer(Schema::string()).topic(TOPIC).create();
        let producer = create().await.unwrap();
        let elsewhere = full.world.borrow().lookup.clone();
        let here = server.with(|w| {
            w.unload(TOPIC, 0);
            std::mem::replace(&mut w.lookup, elsewhere)
        });
        let why = "Other: broker refused the connection: NotAllowedError: Reached the maximum number of connections";
        assert_eq!(create().await.unwrap_err().to_string(), why);
        let subscribe = client.new_consumer(Schema::string()).topics([TOPIC, PARTITIONED]).subscription_name("s");
        assert_eq!(subscribe.subscribe().await.unwrap_err().to_string(), why);
        let tries = full.received(Type::CONNECT);
        let twice = Box::pin(wait_until("it tries twice", || full.received(Type::CONNECT) >= tries + 2));
        let Either::Right(((), sent)) = select(Box::pin(producer.send("waits".into())), twice).await else {
            panic!("stored by a broker that takes no connection");
        };
        server.with(|w| w.lookup = here);
        sent.await.unwrap();
        assert_eq!(stored_values(&server), ["waits"]);
        client.close().await.unwrap();
    });
}

/// Java `ClientErrorsTest.testProducerCreateFailAfterRetryTimeout`: a create whose registration gets no answer fails
/// once the operation timeout is over, and closes that registration. The producer's name is free then, though the
/// broker gets to the registration later.
#[test]
fn a_create_that_times_out_frees_its_name() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = quick_client(&server).await;
        let create = || client.new_producer(Schema::string()).topic(TOPIC).producer_name("orders").create();
        server.with(|w| {
            w.fail_producers.push_back(proto::ServerError::ServiceNotReady);
            w.hold_producers = true;
        });
        let error = create().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout, "{error}");
        wait_until("its registration is closed", || server.received(Type::CLOSE_PRODUCER) == 1).await;
        server.with(|w| {
            w.hold_producers = false;
            w.release_producers();
        });
        create().await.unwrap().send("a".into()).await.unwrap();
        assert_eq!(server.received(Type::PRODUCER), 3);
        client.close().await.unwrap();
    });
}

/// Java `ClientErrorsTest.testCreatedProducerSendsCloseProducerAfterTimeout`: a producer that registers again, and gets
/// no answer, closes that registration once the operation timeout is over, and registers again. The broker, which gets
/// to the registration later, has one producer of the name in the end, and a message sent meanwhile is stored once.
#[test]
fn a_registration_without_an_answer_is_closed_and_made_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = quick_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).producer_name("orders").create();
        let producer = producer.await.unwrap();
        server.with(|w| {
            w.hold_producers = true;
            w.unload(TOPIC, 0);
        });
        let closed = Box::pin(wait_until("it is closed", || server.received(Type::CLOSE_PRODUCER) == 1));
        let Either::Right(((), sent)) = select(Box::pin(producer.send("meanwhile".into())), closed).await else {
            panic!("stored without a registration");
        };
        server.with(|w| {
            w.hold_producers = false;
            w.release_producers();
        });
        sent.await.unwrap();
        assert_eq!(stored_values(&server), ["meanwhile"]);
        assert_eq!(server.world.borrow().producers(TOPIC, 0), ["orders"]);
        client.close().await.unwrap();
    });
}

/// Java `ProducerConsumerInternalTest`'s `testSameProducerRegisterTwice` and
/// `testSameProducerRegisterTwiceWithSpecifiedProducerName`: a producer comes back to a topic that has it still, though
/// its connection lost track of it. The broker knows it by its id, which it keeps, its connection and its later epoch,
/// where it refuses another producer of the name.
#[test]
fn a_producer_comes_back_to_a_topic_that_has_it_still() {
    run(async {
        for name in [None, Some("orders")] {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let builder = || client.new_producer(Schema::string()).topic(TOPIC);
            let producer = name.map_or(builder(), |name| builder().producer_name(name)).create().await.unwrap();
            server.with(|w| w.lose_producers(TOPIC, 0));
            let another = builder().producer_name(producer.producer_name()).create().await.unwrap_err();
            assert_eq!(another.kind(), ErrorKind::ProducerBusy, "{another}");
            producer.send("back".into()).await.unwrap();
            assert_eq!(server.world.borrow().producers(TOPIC, 0), [producer.producer_name()]);
            client.close().await.unwrap();
        }
    });
}

/// Go `TestProducerDuplicateNameOnSameTopic`: a topic has one producer of a name. Another name is taken beside it, and
/// the name is free again once its producer closes. Java `ClientErrorsTest.testProducerFailDoesNotFailOtherProducer`:
/// the producer that is there goes on.
#[test]
fn a_topic_has_one_producer_of_a_name() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let named = |name: &str| client.new_producer(Schema::string()).topic(TOPIC).producer_name(name).create();
        let first = named("first").await.unwrap();
        let again = named("first").await.unwrap_err();
        assert_eq!(again.kind(), ErrorKind::ProducerBusy);
        assert!(again.to_string().contains("'first' is already connected to topic"), "{again}");
        named("second").await.unwrap();
        first.send("a".into()).await.unwrap();
        assert_eq!(server.received(Type::PRODUCER), 3);
        first.close().await.unwrap();
        named("first").await.unwrap();
        client.close().await.unwrap();
    });
}

/// Go `TestExclusiveProducer`: while an exclusive producer has the topic, another one is fenced out, and a shared one
/// finds it busy; also after a send that the broker refused. Then Go `TestWaitForExclusiveProducer`: a producer that
/// waits for the topic gets it once the exclusive one closes, though that takes longer than the operation timeout.
#[test]
fn an_exclusive_producer_keeps_the_others_out() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = quick_client(&server).await;
        let create = |mode| client.new_producer(Schema::string()).topic(TOPIC).access_mode(mode).create();
        let holder = create(ProducerAccessMode::Exclusive).await.unwrap();
        let mut waiting = Box::pin(create(ProducerAccessMode::WaitForExclusive));
        let in_line = compio::time::timeout(Duration::from_millis(600), &mut waiting).await;
        assert!(in_line.is_err(), "created beside an exclusive producer");
        server.with(|w| w.fail_sends.push_back(proto::ServerError::PersistenceError));
        holder.send("held".into()).await.unwrap();
        for (mode, kind) in [
            (ProducerAccessMode::Exclusive, ErrorKind::ProducerFenced),
            (ProducerAccessMode::Shared, ErrorKind::ProducerBusy),
        ] {
            assert_eq!(create(mode).await.unwrap_err().kind(), kind);
        }
        holder.close().await.unwrap();
        waiting.await.unwrap().send("mine".into()).await.unwrap();
        assert_eq!(stored_values(&server), ["held", "mine"]);
        client.close().await.unwrap();
    });
}

/// Java `ClientInterruptTest.testCreateProducer` and `PulsarClientImplTest`'s
/// `testCancelledCreationLeavesTheProducerOwnedByTheClient`: a create that is dropped, as by a timeout around it,
/// leaves no producer that keeps the topic: neither while the broker has its registration, nor once it answered it, and
/// nobody took the producer yet. Java's client keeps the producer of a cancelled create until the client closes.
#[test]
fn a_dropped_create_leaves_no_producer() {
    run(async {
        for answered in [false, true] {
            let server = WorldServer::start(world()).await;
            // It is closed long before its registration would time out.
            let client = local::PulsarClient::builder().service_url(server.url());
            let client = client.operation_timeout(Duration::from_secs(60)).build().await.unwrap();
            let builder = || client.new_producer(Schema::string()).topic(TOPIC);
            let create = || builder().access_mode(ProducerAccessMode::Exclusive).create();
            let answer = |w: &mut World| {
                w.hold_producers = false;
                w.release_producers();
            };
            server.with(|w| w.hold_producers = true);
            let mut dropped = Box::pin(create());
            let registers = Box::pin(wait_until("it registers", || server.received(Type::PRODUCER) == 1));
            assert!(matches!(select(&mut dropped, registers).await, Either::Right(_)));
            if answered {
                server.with(answer);
                // The producer hears it, and its create isn't polled.
                compio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(server.world.borrow().producers(TOPIC, 0).len(), 1);
            }
            drop(dropped);
            wait_until("it is closed", || server.received(Type::CLOSE_PRODUCER) == 1).await;
            server.with(answer);
            create().await.unwrap();
            client.close().await.unwrap();
        }
    });
}

/// A create of the thread-safe API that is dropped as it waits for exclusive access leaves the broker's line at once:
/// the topic goes to nobody as the producer that has it closes.
#[test]
fn a_dropped_create_leaves_the_line() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    let (told, news) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        // Dropped if something fails here, so that the test's thread doesn't wait for it.
        let told = told;
        let test = scope.spawn(move || {
            futures_executor::block_on(async {
                let client = PulsarClient::builder().service_url(url).build().await.unwrap();
                let builder = || client.new_producer(Schema::string()).topic(TOPIC);
                let holder = builder().access_mode(ProducerAccessMode::Exclusive).create().await.unwrap();
                let mut waiting = Box::pin(builder().access_mode(ProducerAccessMode::WaitForExclusive).create());
                assert!((&mut waiting).now_or_never().is_none());
                news.recv().expect("it is in line");
                drop(waiting);
                news.recv().expect("it is closed");
                holder.close().await.unwrap();
                builder().access_mode(ProducerAccessMode::Exclusive).create().await.unwrap();
                client.close().await.unwrap();
            })
        });
        rt.block_on(async {
            wait_until("it is in line", || server.received(Type::PRODUCER) == 2).await;
            told.send(()).unwrap();
            wait_until("it is closed", || server.received(Type::CLOSE_PRODUCER) == 1).await;
            told.send(()).unwrap();
            wait_until("the test is over", || test.is_finished()).await;
        });
        test.join().unwrap();
    });
}

/// Go `TestProducerKeepReconnectingAndThenCallClose`: a producer whose broker went keeps registering again, and closes
/// all the same. Then Go `TestProducerConnectError`: a create whose broker can't be reached fails once the operation
/// timeout is over, and tells why.
#[test]
fn a_producer_whose_broker_went_still_closes() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = quick_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        drop(server);
        compio::time::sleep(Duration::from_millis(100)).await;
        compio::time::timeout(Duration::from_secs(10), producer.close()).await.unwrap().unwrap();
        let error = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout, "{error}");
        assert!(error.to_string().contains("can't connect to 127.0.0.1"), "{error}");
        client.close().await.unwrap();
    });
}

#[test]
fn a_terminated_topic_ends_the_producer() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        producer.send("before".into()).await.unwrap();
        server.with(|w| w.terminate(TOPIC, 0));
        for _ in 0..2 {
            let error = producer.send("after".into()).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::TopicTerminated);
        }
        assert_eq!(stored_values(&server), ["before"]);
        client.close().await.unwrap();
    });
}

#[test]
fn the_thread_safe_client_creates_on_its_loops() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    on_another_thread(&rt, || {
        futures_executor::block_on(async {
            let builder = PulsarClient::builder().service_url(url).io_threads(2);
            let client = builder.build().await.unwrap();
            assert!(format!("{client:?}").starts_with("PulsarClient"));
            // A failed create gives its loop back.
            let failed = client.new_producer(Schema::string()).topic("acme/sales/missing").create().await.unwrap_err();
            assert_eq!(failed.kind(), ErrorKind::NotFound);
            assert_eq!(client.core.loads(), [0, 0]);
            let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
            assert_eq!(client.core.loads().iter().sum::<usize>(), 1);
            // Producers are Send + Sync: send from another thread.
            std::thread::scope(|threads| {
                threads.spawn(|| futures_executor::block_on(producer.send("from a thread".into())).unwrap());
            });
            drop(producer);
            assert_eq!(client.core.loads(), [0, 0]);
            client.close().await.unwrap();
            let closed = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap_err();
            assert_eq!(closed.kind(), ErrorKind::AlreadyClosed);
        })
    });
    assert_eq!(rt.block_on(async { stored_values(&server) }), ["from a thread"]);
}

/// Java `PulsarClientImplTest.testCloseClosesConnectionWhenShutdownStartsDuringEventLoopTask`, only on master: a client
/// closes, though a create waits for a broker that took its connection and doesn't answer. The create fails, and the
/// broker sees the connection end.
#[test]
fn closing_the_client_ends_a_create_that_waits_for_its_connection() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let builder = PulsarClient::builder().service_url(format!("pulsar://{}", listener.local_addr().unwrap()));
    let builder = builder.connection_timeout(Duration::from_secs(60));
    let client = futures_executor::block_on(builder.build()).unwrap();
    std::thread::scope(|threads| {
        let create = || client.new_producer(Schema::string()).topic(TOPIC).create();
        let create = threads.spawn(move || futures_executor::block_on(create()).unwrap_err());
        let (mut connection, _) = listener.accept().unwrap();
        let closing = Instant::now();
        futures_executor::block_on(client.close()).unwrap();
        assert!(closing.elapsed() < Duration::from_secs(10), "{:?}", closing.elapsed());
        assert_eq!(create.join().unwrap().kind(), ErrorKind::AlreadyClosed);
        // Reaches the end only if the client closed its end.
        connection.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        std::io::Read::read_to_end(&mut connection, &mut Vec::new()).unwrap();
    });
}

/// A client closes what a broker is registering for it, a consumer on each partition here, and waits for the answers as
/// for any other producer or consumer that closes: for all of them at once, when the broker gives none.
#[test]
fn closing_the_client_closes_what_is_registering_at_once() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(WorldServer::start(world()));
    server.with(|w| w.hold_subscribes = true);
    let timeout = Duration::from_secs(2);
    let builder = PulsarClient::builder().service_url(server.url()).operation_timeout(timeout);
    let client = futures_executor::block_on(builder.build()).unwrap();
    std::thread::scope(|threads| {
        let consumer = || client.new_consumer(Schema::string()).topic(PARTITIONED).subscription_name("s");
        let subscribe = threads.spawn(move || futures_executor::block_on(consumer().subscribe()).unwrap_err());
        rt.block_on(wait_until("the broker has them all", || server.received(Type::SUBSCRIBE) == 3));
        server.hold_output(true);
        let closing = Instant::now();
        let close = threads.spawn(|| futures_executor::block_on(client.close()).unwrap());
        rt.block_on(wait_until("the client is closed", || close.is_finished()));
        assert_eq!(server.received(Type::CLOSE_CONSUMER), 3);
        assert!(closing.elapsed() < timeout * 2, "{:?}", closing.elapsed());
        assert_eq!(subscribe.join().unwrap().kind(), ErrorKind::AlreadyClosed);
    });
}

#[test]
fn the_blocking_api_sends_and_flushes() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    on_another_thread(&rt, || {
        let client = blocking::PulsarClient::builder().service_url(url).io_threads(1).build().unwrap();
        let producer = client.new_producer(Schema::string()).topic(TOPIC).producer_name("blocking").create().unwrap();
        assert_eq!((producer.topic(), producer.producer_name()), (TOPIC, "blocking"));
        assert!(format!("{:?}", producer.clone()).contains("blocking"));
        // Each blocking send goes out at once.
        let first = producer.send("a".into()).unwrap();
        assert_eq!(first.0.batch_index, -1);
        let message = producer
            .new_message()
            .value("b".into())
            .key("k")
            .property("p", "1")
            .event_time(SystemTime::now())
            .sequence_id(100)
            .deliver_at(SystemTime::now());
        assert!(format!("{message:?}").contains("\"k\""));
        message.send().unwrap();
        producer.new_message().value("c".into()).deliver_after(Duration::from_millis(1)).send().unwrap();
        producer.new_message().value("d".into()).replication_clusters(["here"]).send().unwrap();
        producer.flush().unwrap();
        assert_eq!(producer.last_sequence_id(), 100);
        producer.close().unwrap();
        client.close().unwrap();
        let failed = blocking::PulsarClient::builder().service_url("pulsar://localhost:6650").io_threads(0).build();
        assert_eq!(failed.unwrap_err().kind(), ErrorKind::InvalidConfiguration);
    });
    assert_eq!(rt.block_on(async { stored_values(&server) }), ["a", "b", "c", "d"]);
}

/// A thread that panics while it holds a producer unwinds as it would holding anything else: the producer closes on
/// its loop as it drops, and the process lives on. An abort would take the whole test binary with it, so the test runs
/// itself again in a child process, and checks how that one exits.
#[test]
fn a_thread_that_panics_holding_a_producer_unwinds() {
    const CHILD: &str = "APACHE_PULSAR_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let test = "producer_tests::a_thread_that_panics_holding_a_producer_unwinds";
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([test, "--exact", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let output = format!("{}{}", String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
        // A child that ran no test would exit well too.
        let passed = child.status.success() && output.contains("1 passed");
        assert!(passed, "the child process failed: {}\n{output}", child.status);
        return;
    }
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    let client = on_another_thread(&rt, || {
        futures_executor::block_on(async {
            let client = PulsarClient::builder().service_url(url).build().await.unwrap();
            let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let _held = producer;
                panic!("a panic while holding a producer");
            }));
            assert!(panicked.is_err());
            client
        })
    });
    rt.block_on(async {
        wait_until("the dropped producer closed", || server.received(Type::CLOSE_PRODUCER) == 1).await;
        client.close().await.unwrap();
    });
}

#[test]
fn the_client_builder_takes_java_v4s_settings() {
    run(async {
        let server = WorldServer::start(world()).await;
        let builder = local::PulsarClient::builder()
            .service_url(server.url())
            .authentication(Token::new("secret"))
            .operation_timeout(Duration::from_secs(5))
            .connection_timeout(Duration::from_secs(2))
            .keep_alive_interval(Duration::from_secs(10))
            .memory_limit(1 << 20)
            // Read for a `pulsar+ssl://` URL only.
            .tls_trust_certs_file_path("/no/such/file.pem")
            .allow_tls_insecure_connection(true)
            .enable_tls_hostname_verification(false);
        let printed = format!("{builder:?}");
        assert!(printed.contains("token") && !printed.contains("secret"), "{printed}");
        let client = builder.build().await.unwrap();
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        producer.send("authenticated".into()).await.unwrap();
        client.close().await.unwrap();
        let missing = local::PulsarClient::builder().build().await.unwrap_err();
        assert_eq!(missing.kind(), ErrorKind::InvalidConfiguration);
    });
}

/// On a partitioned topic, a message with a key goes to the partition Java's producer sends it to: by the key's
/// `String.hashCode()` by default, or by its Murmur3 hash. Its id carries the partition, and the producers on the
/// partitions share the first one's name.
#[test]
fn a_key_goes_to_the_partition_javas_producer_picks() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(PARTITIONED).create().await.unwrap();
        assert_eq!(producer.topic(), PARTITIONED);
        // "a", "b" and "c" hash to 97, 98 and 99.
        for (key, partition) in [("a", 1), ("b", 2), ("c", 0)] {
            let id = producer.new_message().key(key).value(key.to_string()).send().await.unwrap();
            assert_eq!(id.0.partition, partition, "{key}");
        }
        let murmur =
            client.new_producer(Schema::string()).topic(PARTITIONED).hashing_scheme(HashingScheme::Murmur3_32Hash);
        let murmur = murmur.create().await.unwrap();
        for key in ["a", "b", "c", "d"] {
            let id = murmur.new_message().key(key).value(key.to_string()).send().await.unwrap();
            let partition = hash::HashingScheme::Murmur3_32Hash.partition(key, 3);
            assert_eq!(id.0.partition, partition as i32, "{key}");
        }
        let world = server.world.borrow();
        let stored: Vec<_> = (0..3).flat_map(|partition| world.stored_in(PARTITIONED, partition)).collect();
        assert_eq!(stored.len(), 7);
        let names: Vec<&str> = stored.iter().map(|entry| entry.producer_name.as_str()).collect();
        let [name, other] = [&producer, &murmur].map(|producer| producer.producer_name());
        assert!(names.iter().all(|stored| [name, other].contains(stored)), "{names:?}");
        assert_eq!(names.iter().filter(|stored| **stored == name).count(), 3);
    });
}

/// Messages without a key go to each partition in turn by default, or all to one partition, picked at random.
#[test]
fn messages_without_a_key_go_round_robin_or_to_one_partition() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let round_robin = client.new_producer(Schema::string()).topic(PARTITIONED).enable_batching(false);
        let producer = round_robin.create().await.unwrap();
        let mut partitions = Vec::new();
        for i in 0..6 {
            partitions.push(producer.send(i.to_string()).await.unwrap().0.partition);
        }
        assert_eq!(partitions, (0..6).map(|i| (partitions[0] + i) % 3).collect::<Vec<_>>());
        let single = client.new_producer(Schema::string()).topic(PARTITIONED);
        let single = single.message_routing_mode(MessageRoutingMode::SinglePartition).create().await.unwrap();
        let first = single.send("x".into()).await.unwrap().0.partition;
        for _ in 0..3 {
            assert_eq!(single.send("y".into()).await.unwrap().0.partition, first);
        }
    });
}

/// A message router picks every message's partition, key or not; a partition it picks past the count fails the send.
#[test]
fn a_message_router_picks_the_partitions() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(PARTITIONED).message_router(ByRegion);
        let producer = producer.create().await.unwrap();
        let send = |region: Option<&str>, key: Option<&str>, value: &str| {
            let mut message = producer.new_message().value(value.to_string());
            if let Some(region) = region {
                message = message.property("region", "east").property("region", region);
            }
            if let Some(key) = key {
                message = message.key(key);
            }
            message.send()
        };
        assert_eq!(send(Some("east"), Some("a"), "x").await.unwrap().0.partition, 0);
        // The last value of a property counts.
        assert_eq!(send(Some("west"), None, "x").await.unwrap().0.partition, 2);
        assert_eq!(send(None, Some("a"), "x").await.unwrap().0.partition, 1);
        assert_eq!(send(None, None, "xx").await.unwrap().0.partition, 2);
        let invalid = send(None, None, "xxx").await.unwrap_err();
        assert_eq!(invalid.kind(), ErrorKind::InvalidConfiguration);
        assert!(invalid.to_string().contains("partition 3"), "{invalid}");
    });
}

/// Every update interval, the producer looks the partition count up, and produces on the partitions added since,
/// under its name, once it has registered on them all. A failed lookup waits for the next one. As Java's, only the
/// lookup of `create` asks the broker to create a topic it doesn't have.
#[test]
fn the_producer_follows_partitions_added_later() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        // A router to the last partition.
        let producer = client
            .new_producer(Schema::string())
            .topic(PARTITIONED)
            .message_router(ByRegion)
            .auto_update_partitions_interval(Duration::from_millis(20))
            .create()
            .await
            .unwrap();
        let fixed = client
            .new_producer(Schema::string())
            .topic(PARTITIONED)
            .auto_update_partitions(false)
            .auto_update_partitions_interval(Duration::from_millis(20))
            .create()
            .await
            .unwrap();
        let west = || producer.new_message().property("region", "west").value("w".to_string()).send();
        assert_eq!(west().await.unwrap().0.partition, 2);
        server.world.borrow_mut().fail_partition_lookups.push_back(proto::ServerError::AuthorizationError);
        wait_until("a lookup fails", || server.world.borrow().fail_partition_lookups.is_empty()).await;
        server.world.borrow_mut().update_partitions(PARTITIONED, 5);
        let deadline = Instant::now() + Duration::from_secs(10);
        while west().await.unwrap().0.partition != 4 {
            assert!(Instant::now() < deadline, "timed out waiting for the new partitions");
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        let stored = server.world.borrow().stored_in(PARTITIONED, 4);
        assert_eq!(stored[0].producer_name, producer.producer_name());
        // Closed, the producer looks nothing up any more, and the one that doesn't follow the count never did.
        producer.close().await.unwrap();
        compio::time::sleep(Duration::from_millis(10)).await;
        let lookups = server.received(Type::PARTITIONED_METADATA);
        compio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(server.received(Type::PARTITIONED_METADATA), lookups);
        assert!(fixed.send("x".into()).await.unwrap().0.partition < 3);
        let creating = server.with(|w| {
            let lookups = w.received(Type::PARTITIONED_METADATA).into_iter();
            lookups.filter(|lookup| lookup.partitionMetadata.metadata_auto_creation_enabled == Some(true)).count()
        });
        assert!(creating == 2 && creating < lookups, "{creating} of {lookups} lookups");
    });
}
