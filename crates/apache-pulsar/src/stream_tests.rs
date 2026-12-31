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

//! Stream consumers over real loopback sockets, against the simulated world of `apache-pulsar-testkit` and its
//! controller.
//!
//! The consumer's decisions are tested deterministically in the testkit; these tests check the driver: the
//! registration with the controller, the segments' subscribes and pushes, timers, receives and their cancellation,
//! the client models and the blocking API.

use std::time::Duration;

use apache_pulsar_protocol::hash::KeyHash;
use apache_pulsar_protocol::lookup::HostPort;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::{FeatureFlags, MessageMetadata, ServerError};
use apache_pulsar_testkit::LookupAnswer;
use apache_pulsar_testkit::scalable::World;
use apache_pulsar_testkit::server::WorldServer;
use bytes::Bytes;
use futures_util::future::Either;
use futures_util::{FutureExt, StreamExt};

use crate::error::ErrorKind;
use crate::producer_tests::{TOPIC, local_client, run, wait_until, world};
use crate::{Message, PulsarClient, Schema, SubscriptionInitialPosition, local};

const SUB: &str = "billing";

/// A Stream consumer of [`TOPIC`] from its start, named `name`.
async fn consumer(client: &local::PulsarClient, name: &str) -> local::StreamConsumer<String> {
    client
        .new_stream_consumer(Schema::string())
        .topic(TOPIC)
        .subscription_name(SUB)
        .consumer_name(name)
        .subscription_initial_position(SubscriptionInitialPosition::Earliest)
        .acknowledgment_group_time(Duration::ZERO)
        .subscribe()
        .await
        .unwrap()
}

/// Stores a one-message entry with `key` in a segment, stamped as a producer stamps it.
fn publish(server: &WorldServer, segment: u64, key: &str, value: &str) {
    let hash = u32::from(KeyHash::of(key.as_bytes()).bucket_hash());
    let metadata = MessageMetadata {
        producer_name: "other".into(),
        publish_time: 1,
        partition_key: Some(key.into()),
        entry_hash_min: Some(hash),
        entry_hash_max: Some(hash),
        ..Default::default()
    };
    server.with(|w| w.publish_raw(TOPIC, segment, metadata, Bytes::copy_from_slice(value.as_bytes())));
}

fn values(messages: &[Message<String>]) -> Vec<String> {
    messages.iter().map(|m| m.value().unwrap()).collect()
}

fn backlog(server: &WorldServer, segment: u64) -> usize {
    server.world.borrow().backlog(TOPIC, segment, SUB)
}

#[test]
fn receives_in_order_and_acknowledges_cumulatively() {
    run(async {
        let server = WorldServer::start(world(2)).await;
        let client = local_client(&server).await;
        publish(&server, 0, "a", "a0");
        publish(&server, 1, "b", "b0");
        publish(&server, 0, "a", "a1");
        let consumer = consumer(&client, "solo").await;
        assert_eq!((consumer.topic(), consumer.subscription(), consumer.consumer_name()), (TOPIC, SUB, "solo"));
        assert!(format!("{:?}", consumer.clone()).starts_with("StreamConsumer {"));
        let mut got = Vec::new();
        for _ in 0..3 {
            got.push(consumer.receive().await.unwrap());
        }
        let mut a: Vec<String> = values(&got).into_iter().filter(|v| v.starts_with('a')).collect();
        assert_eq!(a, ["a0", "a1"], "a key keeps its order");
        a.clear();
        assert_eq!(got[0].topic(), TOPIC);
        // The last message's vector covers both segments.
        consumer.acknowledge_cumulative(got[2].id()).await.unwrap();
        wait_until("the acks are in", || backlog(&server, 0) + backlog(&server, 1) == 0).await;
        consumer.close().await.unwrap();
        consumer.close().await.unwrap();
        assert_eq!(server.received(Type::SCALABLE_TOPIC_UNSUBSCRIBE), 1);
        assert_eq!(consumer.receive().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        assert_eq!(consumer.acknowledge_cumulative(got[0].id()).await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        client.close().await.unwrap();
    });
}

/// An ack doesn't wait for the consumer's task, which has no chance to run here, and goes out before a later close.
#[test]
fn acks_dont_wait_and_go_out_before_a_close() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        publish(&server, 0, "k", "m0");
        publish(&server, 0, "k", "m1");
        let consumer = consumer(&client, "solo").await;
        let messages = consumer.receive_batch(2, Duration::from_secs(5)).await.unwrap();
        assert_eq!((messages.len(), backlog(&server, 0)), (2, 2));
        let ack = consumer.acknowledge_cumulative(messages[1].id());
        ack.now_or_never().expect("an ack that doesn't wait").unwrap();
        consumer.close().await.unwrap();
        assert_eq!(backlog(&server, 0), 0);
        client.close().await.unwrap();
    });
}

/// Without a name, a consumer gets a random one, which it registers under.
#[test]
fn a_consumer_without_a_name_gets_one() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        let builder = client.new_stream_consumer(Schema::bytes()).topic(TOPIC).subscription_name(SUB);
        assert!(format!("{builder:?}").starts_with("StreamConsumerBuilder { settings: Settings { topic: Some("));
        let builder = builder.subscription_property("team", "billing").property("host", "a");
        let consumer = builder.consumer_name("").subscribe().await.unwrap();
        let name = consumer.consumer_name().to_string();
        assert!(name.starts_with("v5-stream-") && name.len() == 18, "{name}");
        assert_eq!(server.world.borrow().assigned(TOPIC, SUB, &name), [(0, false)]);
        let subscribe = server.world.borrow().received(Type::SUBSCRIBE)[0].subscribe.clone();
        assert_eq!(subscribe.consumer_name, Some(format!("{name}-seg-0")));
        assert_eq!(
            (subscribe.subscription_properties[0].key.as_str(), subscribe.metadata[0].key.as_str()),
            ("team", "host")
        );
        client.close().await.unwrap();
    });
}

/// A consumer at the latest position starts at the end of the segments the topic has as it subscribes, though a
/// producer of the topic on the same client holds a layout watch that hasn't heard of the split that made them.
#[test]
fn a_latest_consumer_starts_from_the_layout_of_now_while_a_producer_holds_an_older_one() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        let _producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        // Nothing is awaited from the split to the subscribe: the watch still has the layout from before it.
        let (low, high) = server.with(|w| w.split(TOPIC, 0));
        publish(&server, low, "k", "old-low");
        publish(&server, high, "k", "old-high");
        let builder = client.new_stream_consumer(Schema::string()).topic(TOPIC).subscription_name(SUB);
        let consumer = builder.subscribe().await.unwrap();
        wait_until("it has the children", || {
            let world = server.world.borrow();
            [low, high].iter().all(|id| world.consumer_count(TOPIC, *id, SUB) == 1)
        })
        .await;
        publish(&server, low, "k", "new-low");
        publish(&server, high, "k", "new-high");
        let mut got = values(&consumer.receive_batch(4, Duration::from_millis(200)).await.unwrap());
        got.sort();
        assert_eq!(got, ["new-high", "new-low"]);
        client.close().await.unwrap();
    });
}

/// A consumer subscribing at the latest position gets none of the messages stored before, and the ones stored after.
/// Java's `V5SubscriptionInitialPositionTest.testStreamConsumerLatestSkipsPriorMessages`.
#[test]
fn a_consumer_at_latest_skips_what_was_stored_before() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        for i in 0..5 {
            publish(&server, 0, "k", &format!("pre-{i}"));
        }
        let consumer = client
            .new_stream_consumer(Schema::string())
            .topic(TOPIC)
            .subscription_name(SUB)
            .subscription_initial_position(SubscriptionInitialPosition::Latest)
            .subscribe()
            .await
            .unwrap();
        assert_eq!(backlog(&server, 0), 0, "the subscription starts after what was stored");
        publish(&server, 0, "k", "post");
        assert_eq!(consumer.receive().await.unwrap().value().unwrap(), "post");
        client.close().await.unwrap();
    });
}

#[test]
fn receives_with_a_timeout_and_in_batches() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        let consumer = consumer(&client, "solo").await;
        assert!(consumer.receive_timeout(Duration::from_millis(20)).await.unwrap().is_none());
        for i in 0..3 {
            publish(&server, 0, "k", &format!("m{i}"));
        }
        let batch = consumer.receive_batch(5, Duration::from_millis(200)).await.unwrap();
        assert_eq!(values(&batch), ["m0", "m1", "m2"]);
        assert_eq!(
            consumer.receive_batch(0, Duration::ZERO).await.unwrap_err().kind(),
            ErrorKind::InvalidConfiguration
        );
        publish(&server, 0, "k", "m3");
        let message = consumer.receive_timeout(Duration::from_secs(5)).await.unwrap().unwrap();
        assert_eq!(message.value().unwrap(), "m3");
        client.close().await.unwrap();
    });
}

#[test]
fn a_dropped_receive_loses_no_message() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        let consumer = consumer(&client, "solo").await;
        // Dropped before a message comes: the message goes to the next receive.
        let mut early = Box::pin(consumer.receive());
        assert!((&mut early).now_or_never().is_none());
        drop(early);
        compio::time::sleep(Duration::from_millis(20)).await;
        // Dropped once answered, before it is polled again: it gives the message back.
        let mut answered = Box::pin(consumer.receive());
        assert!((&mut answered).now_or_never().is_none());
        publish(&server, 0, "k", "a");
        compio::time::sleep(Duration::from_millis(100)).await;
        drop(answered);
        assert_eq!(consumer.receive().await.unwrap().value().unwrap(), "a");
        // The stream view ends once the consumer closes.
        publish(&server, 0, "k", "b");
        let mut stream = Box::pin(consumer.stream());
        assert_eq!(stream.next().await.unwrap().value().unwrap(), "b");
        consumer.close().await.unwrap();
        assert!(stream.next().await.is_none());
        client.close().await.unwrap();
    });
}

/// After a split, the consumer reads the parent to its end, acknowledges it, and moves to the children, which kept
/// what producers stored there meanwhile.
#[test]
fn follows_a_split_once_the_parent_is_drained() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        let consumer = consumer(&client, "solo").await;
        publish(&server, 0, "k", "before");
        let first = consumer.receive().await.unwrap();
        let (low, high) = server.with(|w| w.split(TOPIC, 0));
        let key = |segment: u64| {
            let child = |k: &String| (KeyHash::of(k.as_bytes()).segment_hash() >= 0x8000) == (segment == high);
            (0..).map(|i| format!("k{i}")).find(child).unwrap()
        };
        publish(&server, low, &key(low), "low");
        publish(&server, high, &key(high), "high");
        assert!(consumer.receive_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        consumer.acknowledge_cumulative(first.id()).await.unwrap();
        let mut rest = values(&consumer.receive_batch(2, Duration::from_secs(5)).await.unwrap());
        rest.sort();
        assert_eq!(rest, ["high", "low"]);
        wait_until("the parent is let go of", || server.world.borrow().consumer_count(TOPIC, 0, SUB) == 0).await;
        client.close().await.unwrap();
    });
}

/// The controller the layout names is connected to directly; behind a proxy, the consumer pairs with any broker.
#[test]
fn finds_the_controller_the_layout_names_or_any_broker_behind_a_proxy() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        server.with(|w| w.controller.url = Some(server.url()));
        let client = local_client(&server).await;
        consumer(&client, "named").await;
        let proxied = |w: &apache_pulsar_testkit::scalable::World| {
            w.received(Type::CONNECT).iter().filter(|c| c.connect.proxy_to_broker_url.as_deref() == Some("")).count()
        };
        assert_eq!(proxied(&server.world.borrow()), 0);
        client.close().await.unwrap();

        let server = WorldServer::start(world(1)).await;
        let broker = HostPort { host: "broker.internal".into(), port: 6650 };
        server.with(|w| w.lookup = LookupAnswer::Connect { broker, proxy: true });
        let client = local_client(&server).await;
        consumer(&client, "proxied").await;
        assert_eq!(proxied(&server.world.borrow()), 1);
        client.close().await.unwrap();
    });
}

/// The controller the layout names, on another broker than the service URL's, registers the consumer. Once that
/// broker drops its connections, the consumer registers with the controller the layout names then, on a third one.
/// Java's `V5MultiBrokerControllerFailoverTest`, without its split, and the driver's half of
/// `ClientSegmentLayoutTest.testControllerBrokerUrlPropagated`.
#[test]
fn follows_the_controller_the_layout_names_across_brokers() {
    run(controller_failover(false));
}

/// The same with a producer of the topic on the client, as in Java's
/// `V5MultiBrokerControllerFailoverTest.testStreamConsumerFollowsControllerLeaderShutdown`: it holds the loop's layout
/// watch, whose layout still names the old controller.
#[test]
fn follows_the_controller_while_a_producer_holds_the_layout_watch() {
    run(controller_failover(true));
}

/// A first registration too goes to the controller there is now, not to the one named by the layout that a producer's
/// watch has held since before the controller moved: the client's side of Java's
/// `V5MultiBrokerControllerFailoverTest.testStreamConsumerSubscribesAfterControllerFailover`.
#[test]
fn a_new_consumer_finds_the_controller_that_moved_while_a_producer_held_the_layout_watch() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let [leader, follower] = [WorldServer::start(world(1)).await, WorldServer::start(world(1)).await];
        server.with(|w| w.controller.url = Some(leader.url()));
        let client = local_client(&server).await;
        let _producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
        server.with(|w| w.controller.url = Some(follower.url()));
        let consumer = consumer(&client, "solo").await;
        let registered = [&server, &leader, &follower].map(|broker| broker.received(Type::SCALABLE_TOPIC_SUBSCRIBE));
        assert_eq!(registered, [0, 0, 1]);
        // One session for the consumer's first layout and one for its registration. The producer's stays open.
        wait_until("the lookups' sessions close", || server.received(Type::SCALABLE_TOPIC_CLOSE) == 2).await;
        publish(&server, 0, "k", "a");
        assert_eq!(consumer.receive().await.unwrap().value().unwrap(), "a");
        client.close().await.unwrap();
    });
}

/// The broker doesn't answer for the layout that a new consumer starts from, or for the one that its registration asks
/// for next: the subscribe fails at the operation timeout, or as soon as the connection drops.
#[test]
fn a_new_consumer_fails_without_an_answer_for_the_layout() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        for (answered, dropped, kind) in [
            (0, false, ErrorKind::Timeout),
            (0, true, ErrorKind::Connect),
            (1, false, ErrorKind::Timeout),
            (1, true, ErrorKind::Timeout),
        ] {
            let timeout = if dropped { Duration::from_secs(30) } else { Duration::from_millis(500) };
            let client = local::PulsarClient::builder().service_url(server.url()).operation_timeout(timeout);
            let client = client.build().await.unwrap();
            server.with(|w| w.lookups_to_answer = answered);
            let asked = server.received(Type::SCALABLE_TOPIC_LOOKUP) + answered + 1;
            let builder = client.new_stream_consumer(Schema::string()).topic(TOPIC).subscription_name(SUB);
            let drop_connections = async {
                if dropped {
                    wait_until("it asks", || server.received(Type::SCALABLE_TOPIC_LOOKUP) == asked).await;
                    server.with(|w| {
                        for conn in w.open_connections() {
                            w.kill(conn);
                        }
                    });
                }
            };
            let (subscribed, ()) = futures_util::future::join(builder.subscribe(), drop_connections).await;
            let error = subscribed.unwrap_err();
            assert_eq!(error.kind(), kind, "{error}");
            assert_eq!(error.to_string().contains("disconnected"), dropped, "{error}");
            assert_eq!(server.received(Type::SCALABLE_TOPIC_SUBSCRIBE), 0);
            client.close().await.unwrap();
        }
    });
}

/// A consumer registered with the controller the layout names on `leader`; the controller moves to `follower`, and
/// `leader` drops its connections: the consumer registers with `follower`, and keeps receiving. With `producer`, a
/// producer of the topic on the same client holds the loop's layout watch all along.
async fn controller_failover(producer: bool) {
    let server = WorldServer::start(world(1)).await;
    // Brokers that serve only the topic's controller.
    let leader = WorldServer::start(world(1)).await;
    let follower = WorldServer::start(world(1)).await;
    server.with(|w| w.controller.url = Some(leader.url()));
    let client = local_client(&server).await;
    let _producer =
        if producer { Some(client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap()) } else { None };
    let consumer = consumer(&client, "solo").await;
    let registered = || [&server, &leader, &follower].map(|broker| broker.received(Type::SCALABLE_TOPIC_SUBSCRIBE));
    assert_eq!(registered(), [0, 1, 0]);
    // The controller moves to the follower, and the leader's broker drops its connections.
    server.with(|w| w.controller.url = Some(follower.url()));
    leader.with(|w| {
        for conn in w.open_connections() {
            w.kill(conn);
        }
    });
    wait_until("it registers again", || registered().iter().sum::<usize>() == 2).await;
    assert_eq!(registered(), [0, 1, 1]);
    publish(&server, 0, "k", "after");
    assert_eq!(consumer.receive().await.unwrap().value().unwrap(), "after");
    client.close().await.unwrap();
}

/// A refused registration fails the subscribe with the controller's error; a builder missing what it needs fails
/// before anything is sent.
#[test]
fn a_refused_registration_or_a_bad_builder_fails_the_subscribe() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        server.with(|w| w.controller.fail_registrations.push_back(ServerError::AuthorizationError));
        let client = local_client(&server).await;
        let subscribe = client.new_stream_consumer(Schema::bytes()).topic(TOPIC).subscription_name(SUB).subscribe();
        assert_eq!(subscribe.await.unwrap_err().kind(), ErrorKind::Authorization);
        for builder in [
            client.new_stream_consumer(Schema::bytes()).subscription_name(SUB),
            client.new_stream_consumer(Schema::bytes()).topic(TOPIC),
        ] {
            assert_eq!(builder.subscribe().await.unwrap_err().kind(), ErrorKind::InvalidConfiguration);
        }
        assert_eq!(server.received(Type::SCALABLE_TOPIC_SUBSCRIBE), 1);
        client.close().await.unwrap();
    });
}

/// The broker refuses the lookup of the topic, made before its layout: the subscribe fails with the broker's error.
/// Java's `V5AuthErrorTest.testLookupNotAuthorized`, for a Stream consumer.
#[test]
fn a_refused_lookup_fails_the_subscribe() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        server.with(|w| {
            w.lookup = LookupAnswer::Fail { error: ServerError::AuthorizationError, message: "not you".into() }
        });
        let client = local_client(&server).await;
        let subscribe = client.new_stream_consumer(Schema::bytes()).topic(TOPIC).subscription_name(SUB).subscribe();
        let error = subscribe.await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Authorization, "{error}");
        assert_eq!(server.received(Type::SCALABLE_TOPIC_LOOKUP), 0);
        client.close().await.unwrap();
    });
}

/// A missing topic is not found while the broker may not create it; else the subscribe creates it, with one segment,
/// which the consumer reads. Java's `V5ScalableTopicAutoCreateTest.testStreamConsumerAutoCreatesScalableTopic`, and
/// the Stream consumer's part of `V5ScalableTopicAutoCreateTest.testNoAutoCreateWhenNamespaceDisallows`.
#[test]
fn a_missing_topic_is_created_or_not_found() {
    run(async {
        let mut world = World::default();
        world.auto_create = false;
        let server = WorldServer::start(world).await;
        let client = local_client(&server).await;
        let subscribe = client.new_stream_consumer(Schema::string()).topic(TOPIC).subscription_name(SUB).subscribe();
        let error = subscribe.await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound, "{error}");
        assert_eq!(server.received(Type::SCALABLE_TOPIC_SUBSCRIBE), 0);
        server.with(|w| w.auto_create = true);
        let consumer = consumer(&client, "first").await;
        assert_eq!(server.world.borrow().assigned(TOPIC, SUB, "first"), [(0, false)]);
        publish(&server, 0, "k", "a");
        assert_eq!(consumer.receive().await.unwrap().value().unwrap(), "a");
        client.close().await.unwrap();
    });
}

/// A broker without scalable topics fails the subscribe, and is sent nothing scalable (C15), be it the topic's or its
/// controller's.
#[test]
fn a_broker_without_scalable_topics_is_refused() {
    run(async {
        let mut world = world(1);
        world.features = FeatureFlags { supports_scalable_topics: Some(false), ..Default::default() };
        let server = WorldServer::start(world).await;
        let client = local_client(&server).await;
        let subscribe = client.new_stream_consumer(Schema::bytes()).topic(TOPIC).subscription_name(SUB).subscribe();
        let error = subscribe.await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnsupportedBroker, "{error}");
        assert_eq!(server.received(Type::SCALABLE_TOPIC_LOOKUP) + server.received(Type::SCALABLE_TOPIC_SUBSCRIBE), 0);
        client.close().await.unwrap();

        let (controller, server) = (server, WorldServer::start(self::world(1)).await);
        server.with(|w| w.controller.url = Some(controller.url()));
        let client = local_client(&server).await;
        let subscribe = client.new_stream_consumer(Schema::bytes()).topic(TOPIC).subscription_name(SUB).subscribe();
        let error = subscribe.await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnsupportedBroker, "{error}");
        assert_eq!((controller.received(Type::CONNECT), controller.received(Type::SCALABLE_TOPIC_SUBSCRIBE)), (2, 0));
        client.close().await.unwrap();
    });
}

/// After a connection loss the consumer registers again, and its segments subscribe again.
#[test]
fn a_lost_connection_registers_again() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        let consumer = consumer(&client, "solo").await;
        publish(&server, 0, "k", "a");
        let first = consumer.receive().await.unwrap();
        consumer.acknowledge_cumulative(first.id()).await.unwrap();
        wait_until("the ack is in", || backlog(&server, 0) == 0).await;
        server.with(|w| {
            for conn in w.open_connections() {
                w.kill(conn);
            }
        });
        wait_until("it registers again", || server.received(Type::SCALABLE_TOPIC_SUBSCRIBE) == 2).await;
        publish(&server, 0, "k", "b");
        assert_eq!(consumer.receive().await.unwrap().value().unwrap(), "b");
        // The broker closes the segment's consumer: it subscribes again.
        let subscribes = server.received(Type::SUBSCRIBE);
        server.with(|w| w.unload(TOPIC, 0));
        wait_until("it subscribes again", || server.received(Type::SUBSCRIBE) == subscribes + 1).await;
        client.close().await.unwrap();
    });
}

#[test]
fn dropping_the_last_handle_closes_the_consumer() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        let client = local_client(&server).await;
        let consumer = consumer(&client, "solo").await;
        drop(consumer.clone());
        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(server.received(Type::SCALABLE_TOPIC_UNSUBSCRIBE), 0);
        drop(consumer);
        wait_until("it left the group", || server.received(Type::SCALABLE_TOPIC_UNSUBSCRIBE) == 1).await;
        client.close().await.unwrap();
    });
}

/// A subscribe dropped while its registration waits: the consumer leaves the group once registered.
#[test]
fn a_dropped_subscribe_closes_the_consumer() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        server.with(|w| w.controller.hold_registrations = true);
        let client = local_client(&server).await;
        let mut subscribe =
            Box::pin(client.new_stream_consumer(Schema::bytes()).topic(TOPIC).subscription_name(SUB).subscribe());
        let held =
            Box::pin(wait_until("the registration is held", || server.received(Type::SCALABLE_TOPIC_SUBSCRIBE) == 1));
        assert!(matches!(futures_util::future::select(&mut subscribe, held).await, Either::Right(_)));
        drop(subscribe);
        server.with(|w| w.release_registrations());
        wait_until("it left the group", || server.received(Type::SCALABLE_TOPIC_UNSUBSCRIBE) == 1).await;
        wait_until("its segment is closed", || server.received(Type::CLOSE_CONSUMER) == 1).await;
        client.close().await.unwrap();
    });
}

/// Closing while a segment's subscribe is on its way: the consumer leaves the group, and closes the subscribe as it
/// goes, which the broker still had to answer.
#[test]
fn closing_while_subscribing_closes_the_subscribes_on_their_way() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        server.with(|w| w.hold_subscribes = true);
        let client = local_client(&server).await;
        let subscribe = client.new_stream_consumer(Schema::bytes()).topic(TOPIC).subscription_name(SUB).subscribe();
        let mut subscribe = Box::pin(subscribe);
        let held = Box::pin(wait_until("the subscribe is held", || server.received(Type::SUBSCRIBE) == 1));
        assert!(matches!(futures_util::future::select(&mut subscribe, held).await, Either::Right(_)));
        client.close().await.unwrap();
        assert_eq!(subscribe.await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        assert_eq!(server.received(Type::SCALABLE_TOPIC_UNSUBSCRIBE), 1);
        assert_eq!(server.received(Type::CLOSE_CONSUMER), 1);
    });
}

/// A segment's subscribe refused while another member still holds the segment is tried again.
#[test]
fn a_busy_segment_is_subscribed_again() {
    run(async {
        let server = WorldServer::start(world(1)).await;
        server.with(|w| w.fail_subscribes.push_back(ServerError::ConsumerBusy));
        let client = local_client(&server).await;
        consumer(&client, "solo").await;
        assert_eq!(server.received(Type::SUBSCRIBE), 2);
        client.close().await.unwrap();
    });
}

#[test]
fn the_blocking_api_receives_from_a_plain_thread() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world(1)).await;
        let url = server.url();
        (server, url)
    });
    publish(&server, 0, "k", "a");
    publish(&server, 0, "k", "b");
    let worker = std::thread::spawn(move || {
        let client = crate::blocking::PulsarClient::builder().service_url(url).build().unwrap();
        let consumer = client
            .new_stream_consumer(Schema::string())
            .topic(TOPIC)
            .subscription_name(SUB)
            .consumer_name("blocking")
            .subscription_initial_position(SubscriptionInitialPosition::Earliest)
            .subscribe()
            .unwrap();
        assert_eq!((consumer.topic(), consumer.subscription(), consumer.consumer_name()), (TOPIC, SUB, "blocking"));
        assert!(format!("{:?}", consumer.clone()).starts_with("StreamConsumer {"));
        let first = consumer.receive().unwrap();
        let rest = consumer.receive_batch(5, Duration::from_millis(100)).unwrap();
        assert_eq!((first.value().unwrap(), values(&rest)), ("a".to_string(), vec!["b".to_string()]));
        consumer.acknowledge_cumulative(rest[0].id()).unwrap();
        assert!(consumer.receive_timeout(Duration::from_millis(10)).unwrap().is_none());
        consumer.close().unwrap();
        client.close().unwrap();
    });
    rt.block_on(async {
        while !worker.is_finished() {
            compio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    worker.join().unwrap();
    rt.block_on(async { wait_until("the acks are in", || backlog(&server, 0) == 0).await });
}

#[test]
fn thread_safe_consumers_receive_on_any_thread() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world(2)).await;
        let url = server.url();
        (server, url)
    });
    for i in 0..4 {
        publish(&server, i % 2, &format!("k{}", i % 2), &format!("m{i}"));
    }
    let worker = std::thread::spawn(move || {
        futures_executor::block_on(async {
            let client = PulsarClient::builder().service_url(url).event_loops(2).build().await.unwrap();
            let consumer = client
                .new_stream_consumer(Schema::string())
                .topic(TOPIC)
                .subscription_name(SUB)
                .subscription_initial_position(SubscriptionInitialPosition::Earliest)
                .subscribe()
                .await
                .unwrap();
            assert_eq!(client.loads().iter().sum::<usize>(), 1);
            let mut got = Vec::new();
            for _ in 0..4 {
                got.push(consumer.receive().await.unwrap());
            }
            consumer.acknowledge_cumulative(got[3].id()).await.unwrap();
            consumer.close().await.unwrap();
            client.close().await.unwrap();
            values(&got)
        })
    });
    rt.block_on(async {
        while !worker.is_finished() {
            compio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let mut got = worker.join().unwrap();
    got.sort();
    assert_eq!(got, ["m0", "m1", "m2", "m3"]);
}

/// Thread-safe consumers, their messages and their futures can move across threads.
#[allow(dead_code)]
fn thread_safe_types_are_send(consumer: &crate::StreamConsumer<String>, id: &crate::MessageId) {
    fn send_sync<T: Send + Sync>(_: &T) {}
    fn send<T: Send>(_: T) {}
    send_sync(consumer);
    send(consumer.receive());
    send(consumer.receive_batch(1, Duration::ZERO));
    send(consumer.acknowledge_cumulative(id));
    send(consumer.close());
    send(consumer.stream());
}
