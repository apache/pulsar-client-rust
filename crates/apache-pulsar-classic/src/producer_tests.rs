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

/// A send that the broker refuses, as it can while it unloads the topic, is written again once the producer has
/// registered again, and the producer goes on.
#[test]
fn a_refused_send_is_written_again() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        producer.send("first".into()).await.unwrap();
        server.with(|w| w.fail_sends.push_back(proto::ServerError::PersistenceError));
        producer.send("refused once".into()).await.unwrap();
        producer.send("last".into()).await.unwrap();
        assert_eq!(stored_values(&server), ["first", "refused once", "last"]);
        assert_eq!(server.received(Type::PRODUCER), 2, "registered again");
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
