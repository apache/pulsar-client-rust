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
//! The consumer task running the classic consumer, over real loopback sockets, against the simulated world of
//! `apache-pulsar-testkit`.
//!
//! The classic consumer's decisions are tested deterministically in the protocol crate, and the task's runs of the V5
//! consumers in `apache-pulsar`'s tests; these tests check what the task does for the classic consumer: its receives,
//! as Java's v4 consumer answers them, its seeks and unsubscribes, whether it has a message to read, the news of
//! Failover's active consumer, the links' subscribe, as Go's tests check its own, the lists of the topics that match a
//! pattern, and the watch on them.

use std::cell::RefCell;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::{Duration, Instant};

use apache_pulsar_core::config::ClientOptions;
use apache_pulsar_core::consumer::handle::Handle;
use apache_pulsar_core::consumer::task::Listener;
use apache_pulsar_core::consumer::writers::Delivered;
use apache_pulsar_core::error::{ErrorKind, Result};
use apache_pulsar_core::links::consumer::Links;
use apache_pulsar_core::local::LocalClient;
use apache_pulsar_protocol::classic_consumer::{ClassicConsumer, Partitioning, Pattern};
use apache_pulsar_protocol::consumer::{ConsumerOptions, LastMessageIdsError, SeekError, SeekTo, UnsubscribeError};
use apache_pulsar_protocol::consumer_machine::{Answer, Ask};
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::command_get_topics_of_namespace::Mode;
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::proto::{BaseCommand, MessageMetadata, ServerError};
use apache_pulsar_protocol::topic_list::{ListTopics, topics_hash};
use apache_pulsar_testkit::LookupAnswer;
use apache_pulsar_testkit::scalable::{ConnId, World};
use apache_pulsar_testkit::server::WorldServer;
use bytes::Bytes;

const TOPIC: &str = "persistent://acme/sales/orders";
/// A topic of two partitions.
const PARTITIONED: &str = "persistent://acme/sales/partitioned";

/// Another topic that isn't partitioned.
const OTHER: &str = "persistent://acme/sales/returns";
const BOTH: [(&str, u32); 2] = [(TOPIC, 0), (OTHER, 0)];

/// A world with [`TOPIC`], which isn't partitioned.
fn world() -> World {
    let mut world = World::default();
    world.create_legacy_topic(TOPIC, 0);
    world
}

/// A world with [`TOPIC`] and [`OTHER`].
fn two_topics() -> World {
    let mut world = world();
    world.create_legacy_topic(OTHER, 0);
    world
}

fn run<F: Future>(f: F) -> F::Output {
    compio::runtime::Runtime::new().unwrap().block_on(f)
}

async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A client of `server`, whose requests time out after `operation_timeout`.
fn client(server: &WorldServer, operation_timeout: Duration) -> LocalClient {
    let options = ClientOptions { service_url: Some(server.url()), operation_timeout, ..Default::default() };
    LocalClient::new(options.into_config().unwrap())
}

/// A consumer of the subscription `sub` that takes two messages in at most, and asks for more after each one it
/// hands out: the flows the world receives count them.
fn options(sub_type: SubType) -> ConsumerOptions {
    ConsumerOptions {
        subscription: "sub".into(),
        sub_type,
        receiver_queue_size: 2,
        operation_timeout: Duration::from_secs(10),
        ..Default::default()
    }
}

/// A classic consumer on [`TOPIC`], subscribed, which passes the news of Failover's active consumer to `listener`.
async fn subscribe(
    client: &LocalClient,
    options: ConsumerOptions,
    listener: Option<Listener>,
) -> Result<Handle<ClassicConsumer>> {
    subscribe_on(client, &[(TOPIC, 0)], options, listener).await
}

/// A classic consumer on `topics`, each with its partition count, as [`subscribe`]'s.
async fn subscribe_on(
    client: &LocalClient,
    topics: &[(&str, u32)],
    options: ConsumerOptions,
    listener: Option<Listener>,
) -> Result<Handle<ClassicConsumer>> {
    let topics = topics.iter().map(|(topic, partitions)| (topic.to_string(), *partitions)).collect();
    let partitioning = Partitioning { total_queue_size: 50_000, update_interval: None };
    let consumer = ClassicConsumer::new(options, topics, partitioning, Instant::now());
    Handle::start(client, consumer, Box::pin(futures_util::stream::pending()), None, listener, false).await
}

/// Stores `value` on [`TOPIC`], published at `time`, as another client would.
fn publish(server: &WorldServer, value: &str, time: u64) {
    publish_to(server, TOPIC, value, time);
}

fn publish_to(server: &WorldServer, topic: &str, value: &str, time: u64) {
    let metadata = MessageMetadata { producer_name: "other".into(), publish_time: time, ..Default::default() };
    server.with(|w| w.publish_raw(topic, 0, metadata, Bytes::copy_from_slice(value.as_bytes())));
}

fn values(messages: &[Delivered]) -> Vec<String> {
    messages.iter().map(|(message, _)| String::from_utf8(message.payload.to_vec()).unwrap()).collect()
}

/// The values of the next `count` messages, which come within a second.
async fn receive(consumer: &Handle<ClassicConsumer>, count: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(1);
    values(&consumer.receive(count, Some(deadline)).await.unwrap())
}

/// Seeks `consumer` to `to`. The seek ends within 10 seconds.
async fn seek(consumer: &Handle<ClassicConsumer>, to: SeekTo) -> std::result::Result<(), SeekError> {
    let seek = consumer.seek(move |consumer, now| consumer.seek(None, to, now));
    compio::time::timeout(Duration::from_secs(10), seek).await.expect("the seek timed out")
}

/// Moves `consumer`'s subscription on [`TOPIC`] back to the first message [`receive_one_of_each`] published there.
async fn seek_topic(consumer: &Handle<ClassicConsumer>) {
    consumer.seek(|consumer, now| consumer.seek(Some(TOPIC), SeekTo::PublishTime(1), now)).await.unwrap();
}

/// The first receive of `consumer`, on [`BOTH`], of `count` messages, for two seconds at most. It has two in: `a` of
/// [`TOPIC`], and `x` of [`OTHER`].
async fn receive_one_of_each(
    server: &WorldServer,
    consumer: &Handle<ClassicConsumer>,
    count: usize,
) -> Pin<Box<impl Future<Output = Result<Vec<Delivered>>>>> {
    let mut receive = Box::pin(consumer.receive(count, Some(Instant::now() + Duration::from_secs(2))));
    begin(&mut receive).await;
    publish_to(server, TOPIC, "a", 1);
    publish_to(server, OTHER, "x", 1);
    // Each topic's first permits, then one for each message handed out.
    wait_until("the receive has both", || server.received(Type::FLOW) == 4).await;
    receive
}

/// Unsubscribes `consumer`. The unsubscribe ends within 10 seconds.
async fn unsubscribe(consumer: &Handle<ClassicConsumer>) -> std::result::Result<(), UnsubscribeError> {
    let unsubscribe = consumer.unsubscribe(|consumer, _| consumer.unsubscribe());
    compio::time::timeout(Duration::from_secs(10), unsubscribe).await.expect("the unsubscribe timed out")
}

/// Polls `future` once, which doesn't complete: a receive is then waiting in the task.
async fn begin<F: Future + Unpin>(future: &mut F) {
    std::future::poll_fn(|cx| {
        assert!(Pin::new(&mut *future).poll(cx).is_pending(), "it completed at once");
        Poll::Ready(())
    })
    .await;
}

/// Passes the news of Failover's active consumer, all on [`TOPIC`], to `heard`.
fn listener(heard: &Rc<RefCell<Vec<bool>>>) -> Option<Listener> {
    let heard = heard.clone();
    Some(Box::new(move |topic, partition, active| {
        assert_eq!((topic, partition), (TOPIC, -1));
        heard.borrow_mut().push(active);
    }))
}

/// Java `ConsumerImplTest.testNotifyPendingReceivedCallback_EmptyQueueNotThrowsException`: a message that comes while
/// no receive waits stays for the next one.
#[test]
fn a_message_stays_for_the_next_receive() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        publish(&server, "a", 1);
        compio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(receive(&consumer, 1).await, ["a"]);
    });
}

/// Java `ConsumerImplTest.testNotifyPendingReceivedCallback_WorkNormally`: a receive waiting gets the next message.
#[test]
fn a_waiting_receive_gets_the_next_message() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let mut waiting = Box::pin(consumer.receive(1, None));
        begin(&mut waiting).await;
        publish(&server, "a", 1);
        assert_eq!(values(&waiting.await.unwrap()), ["a"]);
    });
}

/// Java `ConsumerImplTest.testReceiveAsyncCanBeCancelled`: a receive dropped while it waits is gone, and so is one
/// dropped once answered, which gives its message back. Nothing is lost: the next receive gets it.
#[test]
fn a_dropped_receive_loses_nothing() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let mut dropped = Box::pin(consumer.receive(1, None));
        begin(&mut dropped).await;
        drop(dropped);
        let mut answered = Box::pin(consumer.receive(1, None));
        begin(&mut answered).await;
        publish(&server, "a", 1);
        // The consumer asks for a message more once it hands one out.
        wait_until("the receive has the message", || server.received(Type::FLOW) == 2).await;
        drop(answered);
        assert_eq!(receive(&consumer, 1).await, ["a"]);
    });
}

/// Java `ConsumerImplTest.testClose`: a negative ack of a message the consumer never had doesn't keep it from closing.
#[test]
fn closes_after_a_negative_ack_of_a_message_it_never_had() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let never = EntryId { ledger_id: 0, entry_id: 0, partition: -1, batch_index: -1, batch_size: 0 };
        consumer.apply(move |consumer, now| consumer.negative_acknowledge(None, &never, now).unwrap()).unwrap();
        consumer.close().await.unwrap();
    });
}

/// Java `ConsumerCloseTest.testReceiveWillDoneAfterClosedConsumer`: a receive waiting ends once the consumer closes.
#[test]
fn a_waiting_receive_ends_once_the_consumer_closes() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let mut waiting = Box::pin(consumer.receive(1, None));
        begin(&mut waiting).await;
        consumer.close().await.unwrap();
        assert_eq!(waiting.await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
    });
}

/// Java `ConsumerCloseTest.testReceiveWillDoneAfterTopicDeleted`: a receive waiting ends once the topic is deleted,
/// which closes the consumer.
#[test]
fn a_waiting_receive_ends_once_the_topic_is_deleted() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let mut waiting = Box::pin(consumer.receive(1, None));
        begin(&mut waiting).await;
        server.with(|w| w.delete_segment(TOPIC, 0));
        assert_eq!(waiting.await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
    });
}

/// A seek moves the subscription, to a publish time or after a message: the next receives get what follows it. One
/// more is refused while it is under way, and any once the consumer is closed.
#[test]
fn a_seek_moves_the_subscription() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        for (value, time) in [("a", 1), ("b", 2), ("c", 3)] {
            publish(&server, value, time);
        }
        let first = consumer.receive(3, Some(Instant::now() + Duration::from_secs(1))).await.unwrap();
        assert_eq!(values(&first), ["a", "b", "c"]);
        seek(&consumer, SeekTo::PublishTime(2)).await.unwrap();
        assert_eq!(receive(&consumer, 2).await, ["b", "c"]);

        server.with(|w| w.hold_seeks = true);
        let a = first[0].0.id.entry;
        let mut seeking = Box::pin(seek(&consumer, SeekTo::Message(a)));
        begin(&mut seeking).await;
        let again = seek(&consumer, SeekTo::PublishTime(1)).await;
        assert_eq!(again, Err(SeekError::InProgress));
        wait_until("the broker has the seek", || server.received(Type::SEEK) == 2).await;
        server.with(|w| {
            w.hold_seeks = false;
            w.release_seeks();
        });
        seeking.await.unwrap();
        assert_eq!(receive(&consumer, 2).await, ["b", "c"]);

        consumer.close().await.unwrap();
        let closed = seek(&consumer, SeekTo::PublishTime(1)).await;
        assert_eq!(closed, Err(SeekError::Closed));
    });
}

/// A seek the broker refuses, as it refuses one while it moves the subscription already, leaves the subscription where
/// it was, as Java's v4 consumer does: a receive waiting keeps what it holds, and the next seek moves the subscription.
#[test]
fn a_refused_seek_leaves_the_subscription_where_it_was() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let mut batch = Box::pin(consumer.receive(3, Some(Instant::now() + Duration::from_secs(10))));
        begin(&mut batch).await;
        publish(&server, "a", 1);
        publish(&server, "b", 2);
        wait_until("the receive holds both", || server.received(Type::FLOW) == 3).await;
        server.with(|w| w.fail_seeks.push_back(ServerError::UnknownError));
        let refused = seek(&consumer, SeekTo::PublishTime(1)).await.unwrap_err();
        let failed = matches!(&refused, SeekError::Failed(RegisterError::Server { error, .. })
            if *error == ServerError::UnknownError);
        assert!(failed, "{refused:?}");
        publish(&server, "c", 3);
        assert_eq!(values(&batch.await.unwrap()), ["a", "b", "c"]);
        seek(&consumer, SeekTo::PublishTime(1)).await.unwrap();
        assert_eq!(receive(&consumer, 2).await, ["a", "b"]);
    });
}

/// A seek drops the messages that a receive waiting for more holds: they are from before it. The receive gets what
/// follows the seek instead.
#[test]
fn a_seek_drops_what_a_waiting_receive_holds() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let mut batch = Box::pin(consumer.receive(3, Some(Instant::now() + Duration::from_secs(10))));
        begin(&mut batch).await;
        publish(&server, "a", 1);
        publish(&server, "b", 2);
        wait_until("the receive holds both", || server.received(Type::FLOW) == 3).await;
        seek(&consumer, SeekTo::Message(EntryId::EARLIEST)).await.unwrap();
        publish(&server, "c", 3);
        assert_eq!(values(&batch.await.unwrap()), ["a", "b", "c"]);
    });
}

/// A seek drops the messages that a receive dropped once answered gave back before it: they are from before the seek.
/// The next receive gets what follows the seek.
#[test]
fn a_seek_drops_what_a_dropped_receive_gave_back() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let mut answered = Box::pin(consumer.receive(1, None));
        begin(&mut answered).await;
        publish(&server, "a", 1);
        wait_until("the receive has the message", || server.received(Type::FLOW) == 2).await;
        drop(answered);
        seek(&consumer, SeekTo::Message(EntryId::EARLIEST)).await.unwrap();
        publish(&server, "b", 2);
        assert_eq!(receive(&consumer, 2).await, ["a", "b"]);
    });
}

/// A seek drops the messages that a receive answered before it gives back after it, as the application dropped it:
/// they are from before the seek. The next receive gets what follows the seek.
#[test]
fn a_seek_drops_what_a_receive_answered_before_it_gives_back() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let mut answered = Box::pin(consumer.receive(1, None));
        begin(&mut answered).await;
        publish(&server, "a", 1);
        wait_until("the receive has the message", || server.received(Type::FLOW) == 2).await;
        seek(&consumer, SeekTo::Message(EntryId::EARLIEST)).await.unwrap();
        drop(answered);
        publish(&server, "b", 2);
        assert_eq!(receive(&consumer, 2).await, ["a", "b"]);
    });
}

/// Master's Java `MultiTopicsConsumerImplTest.testSelectiveSeekKeepsMessagesOfSkippedPartition`, for topics: a seek of
/// one topic drops only its messages of those that a receive waiting for more holds. The receive keeps the other
/// topic's, and gets what follows the seek.
#[test]
fn a_seek_of_a_topic_keeps_what_a_waiting_receive_holds_of_the_others() {
    run(async {
        let server = WorldServer::start(two_topics()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe_on(&client, &BOTH, options(SubType::Exclusive), None).await.unwrap();
        let batch = receive_one_of_each(&server, &consumer, 3).await;
        seek_topic(&consumer).await;
        assert_eq!(values(&batch.await.unwrap()), ["x", "a"]);
    });
}

/// As [`a_seek_of_a_topic_keeps_what_a_waiting_receive_holds_of_the_others`], of the messages that a receive dropped
/// once answered gives back, before the seek or after it.
#[test]
fn a_seek_of_a_topic_keeps_what_a_dropped_receive_gives_back_of_the_others() {
    run(async {
        for before in [true, false] {
            let server = WorldServer::start(two_topics()).await;
            let client = client(&server, Duration::from_secs(5));
            let consumer = subscribe_on(&client, &BOTH, options(SubType::Exclusive), None).await.unwrap();
            let answered = receive_one_of_each(&server, &consumer, 2).await;
            if before {
                drop(answered);
                seek_topic(&consumer).await;
            } else {
                seek_topic(&consumer).await;
                drop(answered);
            }
            assert_eq!(receive(&consumer, 2).await, ["x", "a"], "given back before the seek: {before}");
        }
    });
}

/// An unsubscribe removes the subscription and closes the consumer, but the broker refuses it unless the consumer is
/// the subscription's last one: the consumer then goes on as it was. It is refused while the consumer subscribes again.
#[test]
fn an_unsubscribe_removes_the_subscription_once_the_consumer_is_its_last_one() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Shared), None).await.unwrap();
        let other = subscribe(&client, options(SubType::Shared), None).await.unwrap();
        let refused = unsubscribe(&consumer).await.unwrap_err();
        let shared = matches!(&refused, UnsubscribeError::Failed(RegisterError::Server { error, .. })
            if *error == ServerError::MetadataError);
        assert!(shared, "{refused:?}");
        other.close().await.unwrap();
        server.with(|w| {
            w.hold_subscribes = true;
            w.unload(TOPIC, 0);
        });
        wait_until("the consumer subscribes again", || server.received(Type::SUBSCRIBE) == 3).await;
        let subscribing = unsubscribe(&consumer).await;
        assert_eq!(subscribing, Err(UnsubscribeError::NotSubscribed));
        server.with(|w| {
            w.hold_subscribes = false;
            w.release_subscribes();
        });
        publish(&server, "a", 1);
        assert_eq!(receive(&consumer, 1).await, ["a"]);

        unsubscribe(&consumer).await.unwrap();
        assert_eq!(server.with(|w| w.consumer_count(TOPIC, 0, "sub")), 0);
        assert_eq!(consumer.receive(1, None).await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        let again = unsubscribe(&consumer).await;
        assert_eq!(again, Err(UnsubscribeError::Closed));
    });
}

/// A call for the last message ids goes to the machine, and its answer back: here, the id of each partition, with its
/// name, once the broker has given them. A call that the machine refuses fails at once, as one does once a partition is
/// deleted, which closes the partition's consumer.
#[test]
fn a_call_for_the_last_message_ids_gets_the_machines_answer() {
    run(async {
        let mut world = World::default();
        world.create_legacy_topic(PARTITIONED, 2);
        let server = WorldServer::start(world).await;
        let client = client(&server, Duration::from_secs(5));
        let options = options(SubType::Exclusive);
        let consumer = subscribe_on(&client, &[(PARTITIONED, 2)], options, None).await.unwrap();
        let last_ids =
            || consumer.last_message_ids(|consumer: &mut ClassicConsumer, now| consumer.last_message_ids(now));
        let ids = last_ids().await.unwrap();
        let positions = ids.iter().map(|(topic, id)| (&**topic, id.ledger_id, id.entry_id, id.partition));
        let partitions = [0, 1].map(|index| format!("{PARTITIONED}-partition-{index}"));
        assert_eq!(positions.collect::<Vec<_>>(), [(&*partitions[0], -1, -1, 0), (&*partitions[1], -1, -1, 1)]);

        server.with(|w| w.delete_segment(PARTITIONED, 1));
        // Until the partition's consumer hears of it, the broker refuses the calls, as it no longer knows the consumer.
        let deadline = Instant::now() + Duration::from_secs(10);
        while last_ids().await != Err(LastMessageIdsError::Closed) {
            assert!(Instant::now() < deadline, "the partition's consumer didn't close");
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(last_ids().await, Err(LastMessageIdsError::Closed));
        consumer.close().await.unwrap();
    });
}

/// Whether there is a message for the next receive: one that a receive dropped once answered gave back counts, as one
/// that the consumer has in. A closed consumer can't tell.
#[test]
fn a_message_that_a_dropped_receive_gave_back_is_one_to_receive() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let has_message = || consumer.has_message(ClassicConsumer::has_message);
        assert!(!has_message().await.unwrap());
        let mut answered = Box::pin(consumer.receive(1, None));
        begin(&mut answered).await;
        publish(&server, "a", 1);
        wait_until("the receive has the message", || server.received(Type::FLOW) == 2).await;
        assert!(!has_message().await.unwrap());
        drop(answered);
        assert!(has_message().await.unwrap());
        assert_eq!(receive(&consumer, 1).await, ["a"]);
        assert!(!has_message().await.unwrap());
        consumer.close().await.unwrap();
        assert_eq!(has_message().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
    });
}

/// Go `TestGrabConn_HandlerRegisteredBeforeSubscribe` and `TestGrabConn_BrokerFrameDuringSubscribe`: the broker tells a
/// consumer that joins a Failover subscription without becoming its active one so before it answers the subscribe,
/// and the news reaches the application all the same. Then each change reaches the consumers it concerns.
#[test]
fn the_news_of_the_active_consumer_reaches_the_listener() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let failover = |priority| ConsumerOptions { priority_level: Some(priority), ..options(SubType::Failover) };
        let (first_heard, second_heard) = (Rc::default(), Rc::default());
        let first = subscribe(&client, failover(0), listener(&first_heard)).await.unwrap();
        wait_until("the first consumer is active", || *first_heard.borrow() == [true]).await;
        let second = subscribe(&client, failover(1), listener(&second_heard)).await.unwrap();
        assert_eq!(*second_heard.borrow(), [false]);
        first.close().await.unwrap();
        wait_until("the second consumer is active", || *second_heard.borrow() == [false, true]).await;
        assert_eq!(*first_heard.borrow(), [true]);
        second.close().await.unwrap();
    });
}

/// The news of Failover's active consumer goes nowhere for a consumer without a listener, as it does for Java's v4
/// consumer without a `ConsumerEventListener`. The consumer works all the same.
#[test]
fn a_consumer_without_a_listener_works_without_the_news_of_the_active_consumer() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Failover), None).await.unwrap();
        // The broker tells it it is the active consumer before it delivers.
        publish(&server, "a", 1);
        assert_eq!(receive(&consumer, 1).await, ["a"]);
    });
}

/// Go `TestGrabConn_HandlerRemovedOnSubscribeFailure`: a subscribe the broker refuses leaves nothing behind. The
/// consumer subscribes again, as another consumer, and works.
#[test]
fn a_refused_subscribe_leaves_nothing_behind() {
    run(async {
        let server = WorldServer::start(world()).await;
        server.with(|w| w.fail_subscribes.push_back(ServerError::ServiceNotReady));
        let client = client(&server, Duration::from_secs(5));
        let consumer = subscribe(&client, options(SubType::Exclusive), None).await.unwrap();
        let ids: Vec<u64> =
            server.with(|w| w.received(Type::SUBSCRIBE).iter().map(|c| c.subscribe.consumer_id).collect());
        assert!(ids.len() == 2 && ids[0] != ids[1], "{ids:?}");
        assert_eq!(server.with(|w| w.consumer_count(TOPIC, 0, "sub")), 1);
        // Only a subscribe that times out may have created a consumer.
        assert_eq!(server.received(Type::CLOSE_CONSUMER), 0);
        publish(&server, "a", 1);
        assert_eq!(receive(&consumer, 1).await, ["a"]);
    });
}

/// Go `TestGrabConn_HandlerRemovedOnSubscribeTimeout`, as Java's v4 consumer does it: once a subscribe times out, the
/// consumer is closed on the same connection, in case the broker creates it still, and the subscribe it tries next is
/// the only one that holds a consumer.
#[test]
fn a_subscribe_that_times_out_is_closed() {
    run(async {
        let server = WorldServer::start(world()).await;
        server.with(|w| w.hold_subscribes = true);
        // The client's requests time out at once; the consumer keeps trying.
        let client = client(&server, Duration::from_millis(300));
        let release = async {
            wait_until("the subscribe that timed out is closed", || server.received(Type::CLOSE_CONSUMER) == 1).await;
            server.with(|w| {
                w.hold_subscribes = false;
                w.release_subscribes();
            });
        };
        let (consumer, ()) =
            futures_util::future::join(subscribe(&client, options(SubType::Exclusive), None), release).await;
        let consumer = consumer.unwrap();
        let (subscribes, closed) = server.with(|w| {
            let subscribes: Vec<u64> = w.received(Type::SUBSCRIBE).iter().map(|c| c.subscribe.consumer_id).collect();
            (subscribes, w.received(Type::CLOSE_CONSUMER)[0].close_consumer.consumer_id)
        });
        assert!(subscribes.len() == 2 && subscribes[0] == closed, "{subscribes:?}, closed {closed}");
        assert_eq!(server.with(|w| w.consumer_count(TOPIC, 0, "sub")), 1);
        publish(&server, "a", 1);
        assert_eq!(receive(&consumer, 1).await, ["a"]);
    });
}

/// An ask for a consumer whose link is gone, as its connection closed, is answered at once, as Java's v4 consumer fails
/// a seek on a closed connection: nothing waits for an answer that can't come.
#[test]
fn an_ask_without_a_link_is_answered_at_once() {
    run(async {
        let mut links = Links::default();
        links.ask(0, 1, Ask::Unsubscribe);
        let answer = std::future::poll_fn(|cx| links.poll_answer(cx)).await;
        let unavailable = matches!(answer, Some((0, 1, Answer::Unsubscribed(Err(RegisterError::Unavailable(_))))));
        assert!(unavailable, "{answer:?}");
    });
}

// The topics that match a pattern.

/// What asks for the persistent topics of `acme/sales`.
fn listing() -> ListTopics {
    ListTopics {
        namespace: "acme/sales".into(),
        mode: Mode::PERSISTENT,
        pattern: "acme/sales/.*".into(),
        hash: None,
        properties: vec![("team".into(), "billing".into())],
    }
}

const OFTEN: Duration = Duration::from_millis(20);
const MINUTE: Duration = Duration::from_secs(60);

/// A consumer on the topics of [`listing`], which it asks for every `period`.
async fn on_pattern(client: &LocalClient, period: Duration) -> Handle<ClassicConsumer> {
    let options = ConsumerOptions { initial_position: InitialPosition::Earliest, ..options(SubType::Shared) };
    let pattern = Pattern { listing: listing(), matches: Box::new(|_| true), period };
    let topics = client.topics(&pattern.listing).await.unwrap();
    let consumer = ClassicConsumer::with_pattern(options, pattern, topics, 50_000, Instant::now());
    let updates = Box::pin(futures_util::stream::pending());
    Handle::start(client, consumer, updates, None, None, false).await.unwrap()
}

/// Java `BinaryProtoLookupServiceTest.testGetTopicsRetriesAfterConnectionClosedMidRequest`: a list of topics is asked
/// for again when its connection closes before the answer.
#[test]
fn asks_for_the_topics_again_when_the_connection_closes() {
    run(async {
        let server = WorldServer::start(world()).await;
        server.with(|w| w.silent_topic_lists = true);
        let client = client(&server, Duration::from_secs(10));
        let close = async {
            wait_until("it asks", || server.received(Type::GET_TOPICS_OF_NAMESPACE) == 1).await;
            server.with(|w| {
                w.silent_topic_lists = false;
                w.open_connections().into_iter().for_each(|conn| w.kill(conn));
            });
        };
        let listing = listing();
        let (topics, ()) = futures_util::future::join(client.topics(&listing), close).await;
        assert_eq!(topics.unwrap().topics, [TOPIC]);
        server.with(|w| {
            let asked = w.received(Type::GET_TOPICS_OF_NAMESPACE);
            assert_eq!(asked.len(), 2);
            let ask = &asked[1].getTopicsOfNamespace;
            let pattern = ask.topics_pattern.as_deref();
            assert_eq!((&*ask.namespace, ask.mode(), pattern), ("acme/sales", Mode::PERSISTENT, Some("acme/sales/.*")));
            assert_eq!((&*ask.properties[0].key, &*ask.properties[0].value), ("team", "billing"));
        });
    });
}

/// Java `BinaryProtoLookupServiceTest.testGetTopicsFailsWithTimeoutWhenNoTimeIsLeftToRetry`: the operation timeout
/// ends it, and a request that ran out of time leaves none for another.
#[test]
fn a_list_of_topics_times_out() {
    run(async {
        let server = WorldServer::start(world()).await;
        server.with(|w| w.silent_topic_lists = true);
        let client = client(&server, Duration::from_millis(300));
        let error = client.topics(&listing()).await.unwrap_err();
        assert_eq!((error.kind(), server.received(Type::GET_TOPICS_OF_NAMESPACE)), (ErrorKind::Timeout, 1));
        assert!(error.to_string().contains("the topics of acme/sales"), "{error}");
    });
}

/// Java `BinaryProtoLookupServiceTest.testGetTopicsDoesNotRetryNonRetriableError`: a list of topics that the broker
/// refuses fails at once, unless the broker is only busy, or can't read its metadata now.
#[test]
fn a_refused_list_of_topics_fails_at_once() {
    run(async {
        let server = WorldServer::start(world()).await;
        let failures = [ServerError::AuthorizationError, ServerError::TooManyRequests, ServerError::MetadataError];
        server.with(|w| w.fail_topic_lists.extend(failures));
        let client = client(&server, Duration::from_secs(10));
        let error = client.topics(&listing()).await.unwrap_err();
        assert_eq!((error.kind(), server.received(Type::GET_TOPICS_OF_NAMESPACE)), (ErrorKind::Authorization, 1));
        assert_eq!(client.topics(&listing()).await.unwrap().topics, [TOPIC]);
        assert_eq!(server.received(Type::GET_TOPICS_OF_NAMESPACE), 4);
    });
}

/// Java `PatternConsumerUpdateQueueTest.testErrorTask` and `testFailedAddWithQueuedRecheckAfterClose`, only on master,
/// the task's part: every period, it asks a broker for the topics that match the consumer's pattern, though it got none
/// the last time, and the consumer subscribes on those that came, though one refused it the last time. Its close
/// doesn't wait for a list.
#[test]
fn a_consumer_on_a_pattern_asks_for_its_topics_every_period() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = on_pattern(&client, OFTEN).await;
        server.with(|w| {
            w.fail_topic_lists.push_back(ServerError::MetadataError);
            w.fail_subscribes_to.insert(OTHER.into(), [ServerError::AuthorizationError].into());
            w.create_legacy_topic(OTHER, 0);
        });
        publish_to(&server, OTHER, "x", 1);
        publish(&server, "a", 1);
        let mut received = receive(&consumer, 2).await;
        received.sort_unstable();
        assert_eq!(received, ["a", "x"]);
        assert!(server.with(|w| w.fail_topic_lists.is_empty() && w.fail_subscribes_to[OTHER].is_empty()));
        server.with(|w| w.silent_topic_lists = true);
        let asked = server.received(Type::GET_TOPICS_OF_NAMESPACE);
        wait_until("it asks again", || server.received(Type::GET_TOPICS_OF_NAMESPACE) > asked).await;
        compio::time::timeout(Duration::from_secs(1), consumer.close()).await.expect("the close waits").unwrap();
    });
}

// The watch on the topics that match a pattern.

/// The world of [`world`], whose broker watches topics.
fn watching() -> World {
    let mut world = world();
    world.topic_matcher = Some(|pattern, topic| pattern == "acme/sales/.*" && topic.contains("acme/sales/"));
    world
}

/// The watches that the commands of `kind` the client sent name, in order: the connection of each, and its id there.
fn watches(server: &WorldServer, kind: Type) -> Vec<(ConnId, u64)> {
    let id = |command: &BaseCommand| match kind {
        Type::WATCH_TOPIC_LIST => command.watchTopicList.watcher_id,
        _ => command.watchTopicListClose.watcher_id,
    };
    server.with(|w| {
        let sent = w.log.iter().filter(|(_, command)| command.r#type == kind);
        let mut watches: Vec<_> = sent.map(|(conn, command)| (*conn, id(command))).collect();
        watches.dedup();
        watches
    })
}

/// The watches that the client asked for, and those that it closed.
fn opened_and_closed(server: &WorldServer) -> [Vec<(ConnId, u64)>; 2] {
    [Type::WATCH_TOPIC_LIST, Type::WATCH_TOPIC_LIST_CLOSE].map(|kind| watches(server, kind))
}

async fn wait_for_watches(server: &WorldServer, count: usize) {
    wait_until(&format!("{count} watches are open"), || server.with(|w| w.topic_watches()) == count).await;
}

/// Java `TopicListWatcherTest`, `testWatcherGrabsConnection`, `testWatcherCreatesBrokerSideObjectWhenConnected` and
/// `testWatcherCallsListenerOnUpdate`, and `ClientCnxTest`, `testCreateWatcher` and `testUpdateWatcher`: once
/// subscribed, a consumer has a broker that a lookup finds watch its topics, with the hash of those it has. What the
/// broker tells of each watch goes to its consumer, whose close closes it.
#[test]
fn a_broker_watches_the_topics_of_a_consumer_on_a_pattern() {
    run(async {
        let server = WorldServer::start(watching()).await;
        let client = client(&server, Duration::from_secs(5));
        let one = on_pattern(&client, MINUTE).await;
        wait_for_watches(&server, 1).await;
        server.with(|w| {
            let lookups = w.received(Type::LOOKUP).into_iter().map(|command| &*command.lookupTopic.topic);
            assert!(lookups.eq([TOPIC, "persistent://acme/sales/.*"]));
            let watch = &w.received(Type::WATCH_TOPIC_LIST)[0].watchTopicList;
            assert_eq!((&*watch.namespace, &*watch.topics_pattern), ("acme/sales", "acme/sales/.*"));
            assert_eq!(watch.topics_hash, Some(topics_hash([TOPIC])));
        });
        let two = on_pattern(&client, MINUTE).await;
        wait_for_watches(&server, 2).await;
        server.with(|w| w.create_legacy_topic(OTHER, 0));
        // Each topic's first permits, from both: with those of only one, that one would get both messages.
        wait_until("both ask for its messages", || server.received(Type::FLOW) == 4).await;
        publish_to(&server, OTHER, "x", 1);
        publish_to(&server, OTHER, "y", 1);
        assert_eq!([receive(&one, 1).await, receive(&two, 1).await].concat().len(), 2);
        let [opened, closed] = opened_and_closed(&server);
        assert!(opened.len() == 2 && opened[0].0 == opened[1].0 && closed.is_empty(), "{opened:?}, {closed:?}");
        one.close().await.unwrap();
        wait_for_watches(&server, 1).await;
        assert_eq!(opened_and_closed(&server)[1], opened[..1]);
    });
}

/// A topic that the broker tells of right after the watch's first topics, before the consumer read those, stays: they
/// come first, as the broker sent them.
#[test]
fn an_update_that_comes_with_the_watchs_topics_counts() {
    run(async {
        let server = WorldServer::start(watching()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = on_pattern(&client, MINUTE).await;
        wait_until("it looks for a broker", || server.received(Type::LOOKUP) == 2).await;
        server.with(|w| w.create_legacy_topic(OTHER, 0));
        server.hold_output(true);
        wait_until("it asks for a watch", || server.received(Type::WATCH_TOPIC_LIST) == 1).await;
        let told = "persistent://acme/sales/refunds";
        server.with(|w| w.create_legacy_topic(told, 0));
        server.hold_output(false);
        for topic in [OTHER, told] {
            publish_to(&server, topic, "x", 1);
            assert_eq!(receive(&consumer, 1).await, ["x"], "{topic}");
        }
        assert_eq!(server.received(Type::WATCH_TOPIC_LIST), 1);
    });
}

/// So does one that comes with the answer of a check. The consumer makes one a second after an update whose hash isn't
/// that of its topics: here, it lacks one that wasn't there as it subscribed.
#[test]
fn an_update_that_comes_with_the_answer_of_a_check_counts() {
    run(async {
        let server = WorldServer::start(watching()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = on_pattern(&client, MINUTE).await;
        wait_for_watches(&server, 1).await;
        server.with(|w| w.fail_subscribes_to.insert(OTHER.into(), [ServerError::TopicNotFound].into()));
        for (subscribes, topic) in [(2, OTHER), (3, "persistent://acme/sales/invoices")] {
            server.with(|w| w.create_legacy_topic(topic, 0));
            wait_until("it subscribes", || server.received(Type::SUBSCRIBE) == subscribes).await;
        }
        server.hold_output(true);
        wait_until("it asks again", || server.received(Type::WATCH_TOPIC_LIST) == 2).await;
        let told = "persistent://acme/sales/refunds";
        server.with(|w| w.create_legacy_topic(told, 0));
        server.hold_output(false);
        for topic in [OTHER, told] {
            publish_to(&server, topic, "x", 1);
            assert_eq!(receive(&consumer, 1).await, ["x"], "{topic}");
        }
        assert_eq!(server.received(Type::WATCH_TOPIC_LIST), 2);
        // It took the answer first: its topics were the broker's then, and no list had to tell.
        assert_eq!(server.received(Type::GET_TOPICS_OF_NAMESPACE), 1);
    });
}

/// Java `PatternMultiTopicsConsumerImplTest.testPatternSubscribeAndReconcileLoop`, the task's part: every period, it
/// asks through the watch, and finds a topic that the broker didn't tell of.
#[test]
fn a_topic_that_the_watch_missed_is_found_a_period_later() {
    run(async {
        let server = WorldServer::start(watching()).await;
        let client = client(&server, Duration::from_secs(5));
        let consumer = on_pattern(&client, OFTEN).await;
        wait_for_watches(&server, 1).await;
        server.with(|w| {
            w.miss_topic_changes = true;
            w.create_legacy_topic(OTHER, 0);
        });
        publish_to(&server, OTHER, "x", 1);
        assert_eq!(receive(&consumer, 1).await, ["x"]);
        let lists = server.received(Type::GET_TOPICS_OF_NAMESPACE);
        let asked = server.received(Type::WATCH_TOPIC_LIST);
        wait_until("it asks again", || server.received(Type::WATCH_TOPIC_LIST) > asked + 2).await;
        assert_eq!(server.received(Type::GET_TOPICS_OF_NAMESPACE), lists);
        assert_eq!((watches(&server, Type::WATCH_TOPIC_LIST).len(), server.with(|w| w.topic_watches())), (1, 1));
    });
}

/// Master's Java `TopicListWatcherTest`, `testRetriableInitialWatchTimeoutRecoversAfterOperationDeadline`,
/// `testRetriableWatchFailuresReleaseConnections`, `testInitialWatchTimeoutClosesUncertainSharedConnectionAtClose`,
/// `testReconcileTimeoutClosesUncertainSharedConnectionAtClose` and
/// `testCloseRetainsUncertainConnectionAcrossSuccessfulRetry`: a watch that the broker doesn't open in time, or whose
/// topics it doesn't give, is closed there, and another opens. The connection that it shares stays open, where Java's
/// client closes it as the consumer closes.
#[test]
fn a_watch_that_times_out_is_closed_and_another_opens() {
    run(async {
        let server = WorldServer::start(watching()).await;
        server.with(|w| w.silent_topic_watches = true);
        let client = client(&server, Duration::from_millis(200));
        let consumer = on_pattern(&client, OFTEN).await;
        for closes in 1..3 {
            wait_until("it is closed", || watches(&server, Type::WATCH_TOPIC_LIST_CLOSE).len() == closes).await;
            server.with(|w| w.silent_topic_watches = false);
            wait_for_watches(&server, 1).await;
            // Its next check goes without an answer.
            server.with(|w| w.silent_topic_watches = closes == 1);
        }
        let [opened, closed] = opened_and_closed(&server);
        assert_eq!((opened.len(), &closed[..]), (3, &opened[..2]));
        consumer.close().await.unwrap();
        wait_for_watches(&server, 0).await;
        assert_eq!(opened_and_closed(&server), [opened.clone(), opened]);
        assert_eq!(server.with(|w| w.open_connections()).len(), 1);
    });
}

/// Master's Java `TopicListWatcherTest.testRetriableInitialWatchFailureSkipsCloseOnInactiveConnection`: a watch whose
/// connection closes, before the broker answered or after, opens again on another, which gives the topics that came
/// meanwhile. There is none to close.
#[test]
fn a_watch_whose_connection_closes_opens_again() {
    run(async {
        let server = WorldServer::start(watching()).await;
        server.with(|w| w.silent_topic_watches = true);
        let client = client(&server, Duration::from_secs(5));
        let consumer = on_pattern(&client, MINUTE).await;
        wait_until("it asks for a watch", || server.received(Type::WATCH_TOPIC_LIST) == 1).await;
        for topic in [OTHER, "persistent://acme/sales/refunds"] {
            server.with(|w| {
                w.silent_topic_watches = false;
                w.open_connections().into_iter().for_each(|conn| w.kill(conn));
                w.create_legacy_topic(topic, 0);
            });
            publish_to(&server, topic, "x", 1);
            assert_eq!(receive(&consumer, 1).await, ["x"]);
            wait_for_watches(&server, 1).await;
        }
        let [opened, closed] = opened_and_closed(&server);
        let conns: Vec<ConnId> = opened.iter().map(|(conn, _)| *conn).collect();
        assert!(conns.is_sorted_by(|a, b| a < b) && conns.len() == 3 && closed.is_empty(), "{opened:?}, {closed:?}");
    });
}

/// Master's Java `TopicListWatcherTest`, `testNonRetriableInitialWatchFailureDoesNotRetry` and
/// `testKnownReconcileErrorDoesNotMarkSharedConnectionUncertain`: a watch that the broker refuses isn't there to close.
/// Refused for good, it isn't asked for again, and the lists go on. A check that the broker refuses goes by a list, and
/// leaves the watch as it is.
#[test]
fn a_watch_that_the_broker_refuses_is_not_closed() {
    run(async {
        let server = WorldServer::start(watching()).await;
        server.with(|w| w.fail_topic_watches.push_back(ServerError::NotAllowedError));
        let client = client(&server, Duration::from_secs(5));
        let consumer = on_pattern(&client, OFTEN).await;
        server.with(|w| w.create_legacy_topic(OTHER, 0));
        publish_to(&server, OTHER, "x", 1);
        assert_eq!(receive(&consumer, 1).await, ["x"]);
        assert_eq!(server.received(Type::WATCH_TOPIC_LIST), 1);
        consumer.close().await.unwrap();
        // Busy, it has none for now.
        server.with(|w| w.fail_topic_watches.push_back(ServerError::TooManyRequests));
        let consumer = on_pattern(&client, OFTEN).await;
        wait_for_watches(&server, 1).await;
        assert_eq!(watches(&server, Type::WATCH_TOPIC_LIST_CLOSE), []);
        let lists = server.with(|w| {
            w.fail_topic_watches.push_back(ServerError::TooManyRequests);
            w.received(Type::GET_TOPICS_OF_NAMESPACE).len()
        });
        wait_until("it asks for a list", || server.received(Type::GET_TOPICS_OF_NAMESPACE) > lists).await;
        let checks = server.received(Type::WATCH_TOPIC_LIST);
        wait_until("it checks again", || server.received(Type::WATCH_TOPIC_LIST) > checks).await;
        let [opened, closed] = opened_and_closed(&server);
        assert_eq!((opened.len(), closed), (3, vec![]));
        consumer.close().await.unwrap();
        wait_for_watches(&server, 0).await;
        assert_eq!(watches(&server, Type::WATCH_TOPIC_LIST_CLOSE), opened[2..]);
    });
}

/// Java `ClientCnxTest.testNoWatchersWhenNoServerSupport`: a broker that has no topic watches is asked for none, and
/// lists the topics. One of before 4.0.9 watches them, but is asked for a list every period.
#[test]
fn a_broker_is_asked_only_for_what_it_has() {
    run(async {
        for watched in [false, true] {
            let mut world = watching();
            world.features.supports_topic_watchers = Some(watched);
            world.features.supports_topic_watcher_reconcile = None;
            let server = WorldServer::start(world).await;
            let client = client(&server, Duration::from_secs(5));
            let _consumer = on_pattern(&client, OFTEN).await;
            wait_for_watches(&server, usize::from(watched)).await;
            let lists = server.received(Type::GET_TOPICS_OF_NAMESPACE);
            wait_until("it asks for lists", || server.received(Type::GET_TOPICS_OF_NAMESPACE) > lists + 2).await;
            assert_eq!(server.received(Type::WATCH_TOPIC_LIST), usize::from(watched));
        }
    });
}

/// Master's Java `TopicListWatcherTest`, `testCloseCleansUpLateInitialWatchResponse`,
/// `testLateReconcileSuccessClosesOnlyWatcherOnSharedConnection` and
/// `testCloseReleasesLateConnectionWithoutCreatingWatcher`: a consumer that closes before the broker answered closes
/// its watch, once, and doesn't wait. Before it has a connection to open one on, there is none.
#[test]
fn a_consumer_that_closes_leaves_no_watch() {
    run(async {
        for checking in [false, true] {
            let server = WorldServer::start(watching()).await;
            server.with(|w| w.silent_topic_watches = !checking);
            let client = client(&server, Duration::from_secs(5));
            let consumer = on_pattern(&client, OFTEN).await;
            wait_for_watches(&server, usize::from(checking)).await;
            server.with(|w| w.silent_topic_watches = true);
            let asked = server.received(Type::WATCH_TOPIC_LIST);
            let waits = asked.max(1) + usize::from(checking);
            wait_until("it waits for an answer", || server.received(Type::WATCH_TOPIC_LIST) >= waits).await;
            compio::time::timeout(Duration::from_secs(1), consumer.close()).await.expect("the close waits").unwrap();
            wait_until("it is closed", || server.received(Type::WATCH_TOPIC_LIST_CLOSE) == 1).await;
            let [opened, closed] = opened_and_closed(&server);
            assert_eq!((opened.len(), &closed), (1, &opened));
            assert_eq!(server.with(|w| w.open_connections()).len(), 1);
        }
        let mut world = watching();
        world.delete_segment(TOPIC, 0);
        let server = WorldServer::start(world).await;
        let found = server.with(|w| std::mem::replace(&mut w.lookup, LookupAnswer::Silent));
        let client = client(&server, Duration::from_secs(5));
        let consumer = on_pattern(&client, MINUTE).await;
        wait_until("it looks for a broker", || server.received(Type::LOOKUP) == 1).await;
        consumer.close().await.unwrap();
        server.with(|w| w.lookup = found);
        client.lookup(TOPIC).await.unwrap();
        assert_eq!(opened_and_closed(&server), [vec![], vec![]]);
    });
}
