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

//! Producers against real brokers: Java's `ClientCnxTest` and `BrokerClientIntegrationTest`, and Go's producer tests.
//! How a broker takes a producer that comes back, and what it refuses.

use std::io::{Read as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use apache_pulsar_classic::ProducerAccessMode;
use apache_pulsar_protocol::lookup::HostPort;
use apache_pulsar_testkit::LookupAnswer;
use futures::FutureExt;

use super::*;
use crate::reader::read_to_the_end;

pub(super) const TESTS: &[Test] = &[
    (
        "a_refused_send_leaves_the_others_on_the_connection_alone",
        a_refused_send_leaves_the_others_on_the_connection_alone,
    ),
    ("a_busy_producer_goes_on_as_its_topic_is_unloaded", a_busy_producer_goes_on_as_its_topic_is_unloaded),
    ("a_producer_goes_on_through_the_brokers_refusals", a_producer_goes_on_through_the_brokers_refusals),
    ("a_topic_has_one_producer_of_a_name", a_topic_has_one_producer_of_a_name),
    ("an_exclusive_producer_keeps_the_others_out", an_exclusive_producer_keeps_the_others_out),
];

/// The values of all the messages of `topic`.
async fn values_of(client: &PulsarClient, topic: &str) -> Vec<String> {
    let reader = client.new_reader(Schema::string()).topic(topic).start_message_id(MessageId::earliest());
    read_to_the_end(&reader.create().await.unwrap()).await
}

/// A proxy in front of the broker, which passes on what each side writes, but spoils a message: it changes a byte of
/// the first frame that has `spoiled` in it.
#[derive(Default)]
struct Spoiler {
    connections: AtomicUsize,
    done: AtomicBool,
}

impl Spoiler {
    /// Starts it, and returns it with its port. It serves until the tests end.
    fn start(spoiled: &'static [u8]) -> (Arc<Self>, u16) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let spoiler = Arc::new(Self::default());
        let serving = spoiler.clone();
        std::thread::spawn(move || {
            for client in listener.incoming() {
                serving.connections.fetch_add(1, Ordering::Relaxed);
                let (client, spoiler) = (client.unwrap(), serving.clone());
                let broker = TcpStream::connect(env::BROKER_URL.strip_prefix("pulsar://").unwrap()).unwrap();
                let (mut answers, mut back) = (broker.try_clone().unwrap(), client.try_clone().unwrap());
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut answers, &mut back);
                    let _ = back.shutdown(Shutdown::Both);
                });
                std::thread::spawn(move || spoiler.pass_on(client, broker, spoiled));
            }
        });
        (spoiler, port)
    }

    /// Passes on what the client writes, frame by frame: a frame's size, then the rest of it.
    fn pass_on(&self, mut client: TcpStream, mut broker: TcpStream, spoiled: &[u8]) {
        let mut size = [0; 4];
        while client.read_exact(&mut size).is_ok() {
            let mut frame = vec![0; u32::from_be_bytes(size) as usize];
            if client.read_exact(&mut frame).is_err() {
                break;
            }
            let found = frame.windows(spoiled.len()).position(|bytes| bytes == spoiled);
            if let Some(at) = found.filter(|_| !self.done.swap(true, Ordering::Relaxed)) {
                frame[at] ^= 1;
            }
            if broker.write_all(&[&size[..], &frame].concat()).is_err() {
                break;
            }
        }
        let _ = broker.shutdown(Shutdown::Both);
    }
}

/// Java `ClientCnxTest.testCnxReceiveSendError`: the broker refuses a message, whose checksum is wrong as a proxy
/// spoils it on its way, and keeps its producer. That producer registers again, on the connection that it has, and the
/// message is stored once. The producer and the consumer of another topic that share the connection stay registered as
/// they were, and the consumer gets no message twice.
fn a_refused_send_leaves_the_others_on_the_connection_alone(env: &Env) {
    let (refusing, other) = (topic(env, "refusing", 0), topic(env, "beside-a-refusing-one", 0));
    // The broker serves the topics from their first lookup on, which the client below makes elsewhere.
    block_on(async {
        let client = client().await;
        for topic in [&refusing, &other] {
            producer(&client, topic).await;
        }
        client.close().await.unwrap();
    });
    let (spoiler, port) = Spoiler::start(b"spoiled");
    // The lookups are the simulated broker's, which names the proxy as the broker of every topic.
    let rt = compio::runtime::Runtime::new().unwrap();
    let lookups = rt.block_on(WorldServer::start(World::default()));
    let proxy = HostPort { host: "127.0.0.1".into(), port };
    lookups.with(|world| world.lookup = LookupAnswer::Connect { broker: proxy, proxy: false });
    let url = lookups.url();
    let test = || async {
        // An event loop has one connection to a broker.
        let client = PulsarClient::builder().service_url(url).io_threads(1).build().await.unwrap();
        let (refused, beside) = (producer(&client, &refusing).await, producer(&client, &other).await);
        let consumer = consumer(&client, &other).subscribe().await.unwrap();
        // Not acknowledged, it would come again if the consumer subscribed again.
        beside.send("before".into()).await.unwrap();
        next(&consumer).await;
        let registered = || {
            let stats = env.stats(&other);
            let both = [&stats["publishers"][0], &stats["subscriptions"][SUBSCRIPTION]["consumers"][0]];
            both.map(|one| (one["address"].as_str().unwrap().to_string(), one["connectedSince"].to_string()))
        };
        let before = registered();
        let sent = ["before", "spoiled", "after"].map(String::from);
        send_each(&refused, &sent).await;
        assert!(spoiler.done.load(Ordering::Relaxed));
        assert_eq!(values_of(&client, &refusing).await, sent);
        beside.send("after".into()).await.unwrap();
        assert_eq!(next(&consumer).await.value().unwrap(), "after");
        assert!(consumer.receive_timeout(Duration::from_millis(500)).await.unwrap().is_none());
        assert_eq!(registered(), before);
        assert_eq!(spoiler.connections.load(Ordering::Relaxed), 1);
        client.close().await.unwrap();
    };
    std::thread::scope(|scope| {
        let test = scope.spawn(|| block_on(test()));
        rt.block_on(async {
            while !test.is_finished() {
                compio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        test.join().unwrap();
    });
}

/// Java `ClientCnxTest.testHandleCloseProducer`, with messages on their way: a producer goes on as the broker unloads
/// its topic again and again, and closes it each time. Every message is stored, each after the one before it.
fn a_busy_producer_goes_on_as_its_topic_is_unloaded(env: &Env) {
    let topic = topic(env, "busy", 0);
    let (client, producer) = block_on(async {
        let client = client().await;
        let producer = producer(&client, &topic).await;
        (client, producer)
    });
    let ids = std::thread::scope(|scope| {
        let unloads = scope.spawn(|| {
            for _ in 0..3 {
                std::thread::sleep(Duration::from_millis(100));
                env.unload(&topic);
            }
        });
        let mut ids: Vec<MessageId> = Vec::new();
        while !unloads.is_finished() {
            let sends = numbered(0..100).into_iter().map(|value| producer.send(value));
            ids.extend(block_on(join_all(sends)).into_iter().map(Result::unwrap));
        }
        ids
    });
    assert!(ids.is_sorted_by(|id, next| id < next), "not in order: {ids:?}");
    block_on(client.close()).unwrap();
}

/// Java `ClientErrorsTest.testProducerContinuousRetryAfterSendFail`: the broker closes a producer, and refuses it for a
/// while, here as long as its namespace requires encrypted messages. The producer tries again and again, under the same
/// id, on the same connection. Once the broker takes it, the messages sent meanwhile are stored once each, in order.
fn a_producer_goes_on_through_the_brokers_refusals(env: &Env) {
    let namespace = format!("public/{}", unique("refusing"));
    env.create_namespace(&namespace);
    let topic = format!("persistent://{namespace}/topic");
    block_on(async {
        let client = client().await;
        let producer = producer(&client, &topic).await;
        env.require_encryption(&namespace, true);
        // The topic hears of it in its own time. A message that it takes is stored within milliseconds.
        let mut sent = 0;
        let mut waiting = loop {
            let mut send = Box::pin(producer.send(format!("my-message-{sent}")));
            sent += 1;
            assert!((&mut send).now_or_never().is_none());
            std::thread::sleep(Duration::from_millis(500));
            match (&mut send).now_or_never() {
                Some(stored) => drop(stored.unwrap()),
                None => break send,
            }
        };
        let last = producer.send(format!("my-message-{sent}"));
        std::thread::sleep(Duration::from_millis(500));
        assert!((&mut waiting).now_or_never().is_none(), "stored, though it isn't encrypted");
        env.require_encryption(&namespace, false);
        let (waiting, last) = futures::future::join(waiting, last).await;
        assert!(waiting.unwrap() < last.unwrap());
        assert_eq!(values_of(&client, &topic).await, numbered(0..sent + 1));
        client.close().await.unwrap();
    });
}

/// Go `TestProducerDuplicateNameOnSameTopic`: a topic has one producer of a name, on whichever connection. Another name
/// is taken beside it, and the name is free again once its producer closes. Java
/// `ClientErrorsTest.testProducerFailDoesNotFailOtherProducer`: the producer that is there goes on.
fn a_topic_has_one_producer_of_a_name(env: &Env) {
    let topic = topic(env, "names", 0);
    block_on(async {
        let (here, there) = (client().await, client().await);
        let named = |client: &PulsarClient, name: &str| {
            client.new_producer(Schema::string()).topic(&topic).producer_name(name).create()
        };
        let first = named(&here, "first").await.unwrap();
        for client in [&here, &there] {
            let again = named(client, "first").await.unwrap_err();
            assert_eq!(again.kind(), ErrorKind::ProducerBusy, "{again}");
            assert!(again.to_string().contains("'first' is already connected to topic"), "{again}");
        }
        named(&there, "second").await.unwrap();
        first.send("a".into()).await.unwrap();
        first.close().await.unwrap();
        named(&there, "first").await.unwrap();
    });
}

/// Go `TestExclusiveProducer`: while an exclusive producer has the topic, another one is fenced out, and a shared one
/// finds it busy. Go `TestWaitForExclusiveProducer`: a producer that waits for the topic gets it once that one closes.
fn an_exclusive_producer_keeps_the_others_out(env: &Env) {
    let topic = topic(env, "exclusive", 0);
    block_on(async {
        let client = client().await;
        let create = |mode| client.new_producer(Schema::string()).topic(&topic).access_mode(mode).create();
        let holder = create(ProducerAccessMode::Exclusive).await.unwrap();
        for (mode, kind) in [
            (ProducerAccessMode::Exclusive, ErrorKind::ProducerFenced),
            (ProducerAccessMode::Shared, ErrorKind::ProducerBusy),
        ] {
            let refused = create(mode).await.unwrap_err();
            assert_eq!(refused.kind(), kind, "{refused}");
        }
        let mut waiting = Box::pin(create(ProducerAccessMode::WaitForExclusive));
        assert!((&mut waiting).now_or_never().is_none());
        std::thread::sleep(Duration::from_millis(500));
        assert!((&mut waiting).now_or_never().is_none(), "created beside an exclusive producer");
        holder.send("held".into()).await.unwrap();
        holder.close().await.unwrap();
        waiting.await.unwrap().send("mine".into()).await.unwrap();
        assert_eq!(values_of(&client, &topic).await, ["held", "mine"]);
    });
}
