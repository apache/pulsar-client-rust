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

//! Classic readers over real loopback sockets, against the simulated world of `apache-pulsar-testkit`, in the three
//! APIs, with the classic producer: Java's and Go's tests of their readers, on one topic.
//!
//! The reader's decisions are tested deterministically in the protocol crate, and what only a real broker decides in
//! the integration suite.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::command_ack::AckType;
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::proto::{KeyValue, MessageMetadata, ServerError};
use apache_pulsar_testkit::LookupAnswer;
use apache_pulsar_testkit::server::WorldServer;
use futures_util::FutureExt;

use crate::consumer_tests::{
    NON_PERSISTENT, PARTITIONED, RETURNS, SUBSCRIPTION, TOPIC, numbered, producer, send_batch, send_each, world,
};
use crate::producer_tests::{local_client, on_another_thread, run, wait_until};
use crate::{ErrorKind, Message, MessageId, PulsarClient, Schema, blocking, local};

/// A string reader of [`TOPIC`], from `start` on.
fn builder(client: &local::PulsarClient, start: &MessageId) -> local::ReaderBuilder<String> {
    client.new_reader(Schema::string()).topic(TOPIC).start_message_id(start.clone())
}

/// A string reader of [`TOPIC`] that starts after `start`, or at it.
async fn reader(client: &local::PulsarClient, start: &MessageId, inclusive: bool) -> local::Reader<String> {
    let builder = builder(client, start);
    let builder = if inclusive { builder.start_message_id_inclusive() } else { builder };
    builder.create().await.unwrap()
}

/// Sends `values` to [`TOPIC`], in batches of 3 at most, or each as an entry of its own, and returns their ids.
async fn send(client: &local::PulsarClient, values: &[String], batching: bool) -> Vec<MessageId> {
    let producer = client.new_producer(Schema::string()).topic(TOPIC).enable_batching(batching).create().await.unwrap();
    let mut ids = Vec::new();
    for batch in values.chunks(if batching { 3 } else { 1 }) {
        ids.extend(send_batch(&producer, batch).await);
    }
    ids
}

/// The next message, which comes within 10 seconds.
async fn next(reader: &local::Reader<String>) -> Message<String> {
    let message = reader.read_next_timeout(Duration::from_secs(10)).await.unwrap();
    message.expect("a message within 10 seconds")
}

/// The values of the next `count` messages.
async fn read(reader: &local::Reader<String>, count: usize) -> Vec<String> {
    let mut values = Vec::new();
    for _ in 0..count {
        values.push(next(reader).await.value().unwrap());
    }
    values
}

async fn has_message(reader: &local::Reader<String>) -> bool {
    reader.has_message_available().await.unwrap()
}

/// The values of the messages that it reads for as long as [`crate::Reader::has_message_available`] says there is one.
async fn read_to_the_end(reader: &local::Reader<String>) -> Vec<String> {
    let mut values = Vec::new();
    while has_message(reader).await {
        values.push(next(reader).await.value().unwrap());
    }
    values
}

/// No message comes for 50 ms.
async fn assert_quiet(reader: &local::Reader<String>) {
    let message = reader.read_next_timeout(Duration::from_millis(50)).await.unwrap();
    assert!(message.is_none(), "{message:?}");
}

/// Closes every connection of the clients.
fn cut(server: &WorldServer) {
    server.with(|w| w.open_connections().into_iter().for_each(|conn| w.kill(conn)));
}

/// The subscriptions that readers and consumers asked for, in order.
fn subscriptions(server: &WorldServer) -> Vec<String> {
    let world = server.world.borrow();
    world.received(Type::SUBSCRIBE).iter().map(|command| command.subscribe.subscription.clone()).collect()
}

/// Java `BuildersTest.shouldSetOneStartOpt`, Go `TestReaderConfigErrors`, and Java
/// `PulsarClientImplTest.testRejectScalableDomainOnReader`: a reader needs a topic, which isn't a scalable one, and a
/// start. As consumers refuse an id of another topic, it refuses to start there. Then Java
/// `PulsarClientImplTest.testShutdownClosesClient`: a closed client creates no reader.
#[test]
fn create_refuses_invalid_settings() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let earliest = MessageId::earliest();
        let elsewhere = earliest.with_topic(RETURNS).unwrap();
        let invalid = [
            (client.new_reader(Schema::string()).topic(TOPIC), "a start message id is required"),
            (client.new_reader(Schema::string()).start_message_id(earliest.clone()), "a topic is required"),
            (builder(&client, &earliest).topic(" "), "a topic is required"),
            (builder(&client, &earliest).topic("topic://acme/sales/orders"), "a scalable topic"),
            (builder(&client, &earliest).topic("segment://acme/sales/orders/0000-ffff-0"), "not a topic name"),
            (builder(&client, &elsewhere), RETURNS),
            (builder(&client, &earliest).reader_name(" "), "consumer name"),
            (builder(&client, &earliest).receiver_queue_size(0), "receiver queue size"),
        ];
        for (builder, what) in invalid {
            let error = builder.create().await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error}");
            assert!(error.to_string().contains(what), "{what}: {error}");
        }
        assert_eq!((server.received(Type::PARTITIONED_METADATA), server.received(Type::SUBSCRIBE)), (0, 0));
        // The topic last given is the one, as in Java.
        let named = builder(&client, &earliest.with_topic(TOPIC).unwrap()).topic(RETURNS).topic(TOPIC);
        assert_eq!(named.create().await.unwrap().topic(), TOPIC);

        client.close().await.unwrap();
        assert_eq!(builder(&client, &earliest).create().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
    });
}

/// Java's `ReaderImpl`, and Go `TestReaderConfigSubscribeName`: a reader is a consumer of an Exclusive subscription
/// that isn't durable, with a queue of 1000 messages and random names, unless it is given others.
#[test]
fn a_reader_is_created_with_java_v4s_defaults() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let default = client.new_reader(Schema::string()).topic("acme/sales/orders");
        let default = default.start_message_id(MessageId::latest()).subscription_name(" ");
        assert!(format!("{default:?}").starts_with("ReaderBuilder"));
        let default = default.create().await.unwrap();
        assert_eq!(default.topic(), TOPIC);
        assert!(format!("{:?}", default.clone()).starts_with("Reader"));
        let given = builder(&client, &MessageId::earliest()).reader_name("auditor").subscription_name("my-sub");
        let _given = given.receiver_queue_size(7).create().await.unwrap();
        wait_until("both ask for messages", || server.received(Type::FLOW) == 2).await;
        let world = server.world.borrow();
        let subscribes = world.received(Type::SUBSCRIBE);
        let [default, given] = [&subscribes[0].subscribe, &subscribes[1].subscribe];
        for subscribe in [default, given] {
            assert_eq!((subscribe.subType, subscribe.durable), (SubType::Exclusive, Some(false)));
            assert_eq!(subscribe.initialPosition(), InitialPosition::Latest);
        }
        let digits = default.subscription.strip_prefix("reader-").expect("the prefix of a name made up");
        assert!(digits.len() == 10 && digits.bytes().all(|b| b.is_ascii_hexdigit()), "{digits}");
        let name = default.consumer_name.as_deref().unwrap();
        assert!(name.len() == 5 && name.bytes().all(|b| b.is_ascii_alphanumeric()), "{name}");
        assert_eq!((given.subscription.as_str(), given.consumer_name.as_deref()), ("my-sub", Some("auditor")));
        let permits: Vec<u32> = world.received(Type::FLOW).iter().map(|flow| flow.flow.messagePermits).collect();
        assert_eq!(permits, [1000, 7]);
    });
}

/// Java `TopicReaderTest`'s `testSimpleReader`, `testReaderAfterMessagesWerePublished`, `testMultipleReaders` and
/// `testReaderOnLatestMessage`, and Go `TestReader`, `TestReaderOnLatestWithBatching` and `TestReaderReadFromLatest`: a
/// reader at the earliest position reads what the topic had, and what comes. One at the latest reads only what comes,
/// even one that is inclusive, unless it asks whether there is a message. Each reads every message, in order.
#[test]
fn a_reader_starts_at_either_end_of_the_topic() {
    for batching in [false, true] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let before = reader(&client, &MessageId::earliest(), false).await;
            send(&client, &numbered(0..10), batching).await;
            let after = reader(&client, &MessageId::earliest(), false).await;
            let latest = reader(&client, &MessageId::latest(), false).await;
            let inclusive = reader(&client, &MessageId::latest(), true).await;
            for reader in [&before, &after] {
                assert_eq!(read(reader, 10).await, numbered(0..10));
            }
            assert_quiet(&latest).await;
            assert_quiet(&inclusive).await;
            send(&client, &numbered(10..20), batching).await;
            for reader in [&before, &after, &latest, &inclusive] {
                assert_eq!(read(reader, 10).await, numbered(10..20));
                assert_quiet(reader).await;
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `TopicReaderTest`'s `testReaderStartMessageIdAtExpectedPos`, `testReaderStartInMiddleOfBatch`,
/// `testReaderOnSpecificMessage` and `testReaderOnSpecificMessageWithBatches`, and Go `TestReaderOnSpecificMessage` and
/// `TestReaderOnSpecificMessageWithBatching`: a reader that starts at a message's id reads the one after it first, or
/// that one if it is inclusive; then the rest, in order, and nothing more. With 10 or 100 messages, in batches or not.
/// Java starts at a message picked at random: here, at each place in a batch, and at the last message. Then the part of
/// Go's `TestReaderOnSpecificMessageWithCustomMessageID` that isn't about its own type of ids: the id can come from its
/// bytes.
#[test]
fn a_reader_starts_after_a_message_or_at_it() {
    for (batching, count) in [(true, 10), (true, 100), (false, 10), (false, 100)] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let ids = send(&client, &numbered(0..count), batching).await;
            for (at, inclusive) in [0, 4, 5, count - 1].into_iter().flat_map(|at| [(at, false), (at, true)]) {
                let stored = MessageId::from_bytes(&ids[at].to_bytes()).unwrap();
                let reader = reader(&client, &stored, inclusive).await;
                let expected = numbered(at + usize::from(!inclusive)..count);
                assert_eq!(read(&reader, expected.len()).await, expected);
                let more = reader.read_next_timeout(Duration::from_millis(20)).await.unwrap();
                assert!(more.is_none(), "from {at}: {more:?}");
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `ReaderTest`'s `testReadMessageWithoutBatching` and `testReadMessageWithBatching`, `TopicReaderTest`'s
/// `testSimpleReaderReachEndOfTopic` and `testReaderReachEndOfTopicOnMessageWithBatches`, and Go
/// `TestReaderHasNextAgainstEmptyTopic` and `TestReaderHasNext`: a reader that reads for as long as there is a message
/// reads all those the topic has, once and in order, and reads on once more are sent. One made at the latest position
/// has none.
#[test]
fn a_reader_reads_to_the_end_of_the_topic() {
    for batching in [false, true] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let reader = reader(&client, &MessageId::earliest(), false).await;
            assert!(!has_message(&reader).await);
            for start in [0, 100] {
                send(&client, &numbered(start..start + 100), batching).await;
                assert_eq!(read_to_the_end(&reader).await, numbered(start..start + 100));
                assert_quiet(&reader).await;
                let latest = builder(&client, &MessageId::latest()).create().await.unwrap();
                assert!(!has_message(&latest).await);
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `ReaderTest`'s `testReadMessageWithoutBatchingWithMessageInclusive`,
/// `testReadMessageWithBatchingWithMessageInclusive` and `testReaderHasMessageAvailable`, and Go
/// `TestReaderLatestInclusiveHasNext`: a reader at the latest position that is inclusive has the topic's last message,
/// if the topic has one, and reads it alone. A seek by time before it asks puts it there instead. And, not as in Java,
/// so do messages sent since it was made: it has them all, though none of them is in as it asks.
#[test]
fn an_inclusive_reader_at_the_latest_position_has_the_last_message() {
    for batching in [false, true] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let empty = reader(&client, &MessageId::latest(), true).await;
            assert!(!has_message(&empty).await);
            let ids = send(&client, &numbered(0..9), batching).await;
            let last = reader(&client, &MessageId::latest(), true).await;
            assert!(has_message(&last).await);
            assert_eq!(next(&last).await.id(), &ids[8]);
            assert!(!has_message(&last).await && !has_message(&last).await);
            // It has no more to read: what comes next is new.
            send(&client, &numbered(9..10), batching).await;
            assert_eq!(read_to_the_end(&last).await, numbered(9..10));

            let sought = reader(&client, &MessageId::latest(), true).await;
            sought.seek_by_time(UNIX_EPOCH).await.unwrap();
            assert_eq!(read_to_the_end(&sought).await, numbered(0..10));

            let since = reader(&client, &MessageId::latest(), true).await;
            server.with(|w| {
                w.hold_subscribes = true;
                w.unload(TOPIC, 0);
            });
            send(&client, &numbered(10..12), batching).await;
            let mut asking = Box::pin(since.has_message_available());
            assert!(asking.as_mut().now_or_never().is_none());
            server.with(|w| {
                w.hold_subscribes = false;
                w.release_subscribes();
            });
            assert!(asking.await.unwrap());
            assert_eq!(read_to_the_end(&since).await, numbered(10..12));
            client.close().await.unwrap();
        });
    }
}

/// Java `TopicReaderTest.testHasMessageAvailable`, of the readers: one that starts at a message has another to read,
/// but for one at the last that isn't inclusive. In batches or not.
#[test]
fn a_reader_has_a_message_after_each_start_but_the_last() {
    for batching in [false, true] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let ids = send(&client, &numbered(0..10), batching).await;
            for (at, id) in ids.iter().enumerate() {
                let (after, from) = (reader(&client, id, false).await, reader(&client, id, true).await);
                assert_eq!((has_message(&after).await, has_message(&from).await), (at < 9, true), "from {at}");
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `TopicReaderTest.testHasMessageAvailableOnEmptyTopic`, and the readers of
/// `SimpleProducerConsumerTest.testReaderHasMessageAvailableDoesNotThrowBeforeRead` and
/// `testHasMessageAvailableDoesNotThrowOnEmptyTopic`: on an empty topic there is no message, wherever a reader starts.
/// Each sees those sent since it was made, though it never reads.
#[test]
fn readers_of_an_empty_topic_see_the_messages_that_come() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let producer = producer(&client).await;
        let latest = MessageId::latest();
        let mut readers = vec![
            reader(&client, &MessageId::earliest(), false).await,
            reader(&client, &latest, false).await,
            reader(&client, &latest, true).await,
        ];
        for expected in [vec![false; 3], vec![true, true, true, false], vec![true; 4]] {
            for (at, (reader, expected)) in readers.iter().zip(&expected).enumerate() {
                assert_eq!(has_message(reader).await, *expected, "reader {at}");
            }
            producer.send("message".into()).await.unwrap();
            if readers.len() == 3 {
                readers.push(reader(&client, &latest, false).await);
            }
        }
        client.close().await.unwrap();
    });
}

/// Java `ReaderTest`'s `testHasMessageAvailableAfterSeekTimestamp` and
/// `testHasMessageAvailableAfterSeekTimestampWithMessageIdInclusive`, as master has it, and Go
/// `TestReaderWithSeekByTime`: after a seek by time, where a reader started has no say any more, nor whether it was
/// inclusive: past the last message it has none, before it that one. A new message is the next one then, not the one
/// before.
#[test]
fn a_seek_by_time_moves_a_reader_wherever_it_started() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let ids = send(&client, &numbered(0..1), false).await;
        let mut readers = Vec::new();
        for (start, before) in [(MessageId::earliest(), [true, true]), (ids[0].clone(), [false, true])] {
            readers.push((reader(&client, &start, false).await, before[0]));
            readers.push((reader(&client, &start, true).await, before[1]));
        }
        readers.push((reader(&client, &MessageId::latest(), false).await, false));
        readers.push((reader(&client, &MessageId::latest(), true).await, true));
        for (at, (reader, before)) in readers.iter().enumerate() {
            assert_eq!(has_message(reader).await, *before, "reader {at}");
            reader.seek_by_time(SystemTime::now() + Duration::from_secs(1)).await.unwrap();
            assert!(!has_message(reader).await, "reader {at}");
        }
        send(&client, &["marker".into()], false).await;
        for (at, (reader, _)) in readers.iter().enumerate() {
            assert_eq!(read_to_the_end(reader).await, ["marker"], "reader {at}");
            reader.seek_by_time(UNIX_EPOCH).await.unwrap();
            assert_eq!(read_to_the_end(reader).await, ["msg-0", "marker"], "reader {at}");
        }
        client.close().await.unwrap();
    });
}

/// Java `TopicReaderTest`'s `testReaderNonDurableIsAbleToSeekRelativeTime`,
/// `testReaderIsAbleToSeekWithTimeOnBeginningOfTopic`, `testReaderIsAbleToSeekWithTimeOnMiddleOfTopic` and
/// `testReaderIsAbleToSeekWithMessageIdOnMiddleOfTopic`, `ReaderTest.testHasMessageAvailableAfterSeek`, and Go
/// `TestReaderSeek` and `TestReaderWithSeekByID`: a seek moves a reader back to what it read, or on, to the first
/// message of a publish time, after a message, or at it for an inclusive reader, and it reads to the end from there.
/// Then the positions of `ReaderTest.testMultiTopicSeekByFunction`, without its function: past the last message, before
/// the first one, and the earliest. An id of another topic is refused, as a consumer refuses it.
#[test]
fn a_seek_moves_a_reader() {
    // Each seek takes the 100 ms after which the reader subscribes again: the rows run side by side.
    std::thread::scope(|rows| {
        for (batching, inclusive) in [(false, false), (false, true), (true, false), (true, true)] {
            rows.spawn(move || run(seek_around(batching, inclusive)));
        }
    });
}

async fn seek_around(batching: bool, inclusive: bool) {
    let server = WorldServer::start(world()).await;
    let client = local_client(&server).await;
    let ids = send(&client, &numbered(0..10), batching).await;
    let reader = reader(&client, &MessageId::earliest(), inclusive).await;
    assert_eq!(read_to_the_end(&reader).await, numbered(0..10));
    for at in [4, 9, 5, 0] {
        reader.seek(&ids[at]).await.unwrap();
        let expected = numbered(at + usize::from(!inclusive)..10);
        assert_eq!(read_to_the_end(&reader).await, expected, "to {at}");
        assert_quiet(&reader).await;
    }
    reader.seek_by_time(UNIX_EPOCH).await.unwrap();
    assert_eq!(read_to_the_end(&reader).await, numbered(0..10));
    reader.seek_by_time(SystemTime::now() + Duration::from_secs(1)).await.unwrap();
    assert!(!has_message(&reader).await);
    reader.seek(&MessageId::earliest()).await.unwrap();
    assert_eq!(read(&reader, 1).await, numbered(0..1));

    // The reader knows of the last message, still to read. At the latest position, an inclusive one has it.
    reader.seek(&MessageId::latest()).await.unwrap();
    assert_eq!(read_to_the_end(&reader).await, numbered(if inclusive { 9..10 } else { 10..10 }));
    compio::time::sleep(Duration::from_millis(2)).await;
    send(&client, &numbered(10..11), batching).await;
    assert!(has_message(&reader).await);
    let last = next(&reader).await;
    assert_eq!(last.value().unwrap(), "msg-10");
    reader.seek_by_time(last.publish_time()).await.unwrap();
    assert_eq!(read_to_the_end(&reader).await, numbered(10..11));

    let elsewhere = reader.seek(&ids[0].with_topic(RETURNS).unwrap()).await.unwrap_err();
    assert_eq!(elsewhere.kind(), ErrorKind::InvalidConfiguration);
    client.close().await.unwrap();
}

/// Java `ReaderTest`'s `testRemoveSubscriptionForReaderNeedRemoveCursor` and `testSameSubName`,
/// `TopicReaderTest.testTopicStats`, and `NonDurableSubscriptionTest`
/// `testSameSubscriptionNameForDurableAndNonDurableSubscription`: each reader has a subscription of its own, which goes
/// as the reader closes. Another can't have its name before, and no consumer shares one with a reader, whichever came
/// first.
#[test]
fn each_reader_has_its_own_subscription_until_it_closes() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let earliest = MessageId::earliest();
        let readers = [reader(&client, &earliest, false).await, reader(&client, &earliest, false).await];
        let names = subscriptions(&server);
        assert_ne!(names[0], names[1]);
        let count = |name: &str| server.with(|w| w.consumer_count(TOPIC, 0, name));
        for (at, reader) in readers.iter().enumerate() {
            assert_eq!([count(&names[0]), count(&names[1])], [usize::from(at < 1), 1]);
            reader.close().await.unwrap();
        }
        assert_eq!([count(&names[0]), count(&names[1])], [0, 0]);

        let named = || builder(&client, &earliest).subscription_name(SUBSCRIPTION);
        let consumer = || client.new_consumer(Schema::string()).topic(TOPIC).subscription_name(SUBSCRIPTION);
        let first = named().create().await.unwrap();
        assert_eq!(named().create().await.unwrap_err().kind(), ErrorKind::ConsumerBusy);
        assert_eq!(consumer().subscribe().await.unwrap_err().kind(), ErrorKind::Other);
        first.close().await.unwrap();
        named().create().await.unwrap().close().await.unwrap();
        // A consumer's subscription outlives it.
        consumer().subscribe().await.unwrap().close().await.unwrap();
        assert_eq!(named().create().await.unwrap_err().kind(), ErrorKind::Other);
        client.close().await.unwrap();
    });
}

/// Java `ReaderTest.testReaderListenerAcknowledgement`, without the listener: a reader acknowledges what it reads, so
/// that the broker can tell how far it is.
#[test]
fn a_reader_acknowledges_what_it_reads() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        send(&client, &numbered(0..10), false).await;
        let reader = builder(&client, &MessageId::earliest()).subscription_name(SUBSCRIPTION).create().await.unwrap();
        for (count, left) in [(4, 6), (6, 0)] {
            read(&reader, count).await;
            let acknowledged = || server.with(|w| w.backlog(TOPIC, 0, SUBSCRIPTION)) == left;
            wait_until("the broker has the acks", acknowledged).await;
        }
        let world = server.world.borrow();
        let acks = world.received(Type::ACK);
        assert!(acks.len() <= 10 && acks.iter().all(|ack| ack.ack.ack_type == AckType::Cumulative));
    });
}

/// Java `ReaderTest.testReaderReconnectedFromNextEntry`, and `NonDurableSubscriptionTest`'s
/// `testNonDurableSubscription` and `testNonDurableSubscriptionRecovery`, of a reader: whether its topic is unloaded or
/// its connection goes, it reads on after the last message it read, and misses none, with a queue of one message as
/// with a longer one. The broker lost its place each time.
#[test]
fn a_reader_goes_on_after_the_last_message_it_read() {
    for (batching, queue) in [(false, 1), (false, 1000), (true, 1)] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let ids = send(&client, &numbered(0..10), batching).await;
            let reader = builder(&client, &ids[0]).receiver_queue_size(queue).create().await.unwrap();
            for at in 1..5 {
                assert_eq!(read(&reader, 1).await, numbered(at..at + 1));
                if at % 2 == 0 { cut(&server) } else { server.with(|w| w.unload(TOPIC, 0)) }
            }
            assert_eq!(read(&reader, 5).await, numbered(5..10));
            assert!(!has_message(&reader).await);
            client.close().await.unwrap();
        });
    }
}

/// Not as in Java, whose reader then starts at the latest position again: a reader made there, or moved there or to a
/// publish time, that read nothing yet has a place of its own. If its topic is unloaded, it misses nothing of what was
/// published meanwhile.
#[test]
fn a_reader_that_read_nothing_yet_keeps_its_place() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        send(&client, &numbered(0..3), false).await;
        let reader = reader(&client, &MessageId::latest(), false).await;
        for at in 0..3 {
            match at {
                0 => {}
                1 => reader.seek(&MessageId::latest()).await.unwrap(),
                _ => reader.seek_by_time(SystemTime::now()).await.unwrap(),
            }
            let value = format!("meanwhile-{at}");
            server.with(|w| {
                w.hold_subscribes = true;
                w.unload(TOPIC, 0);
                w.publish_raw(TOPIC, 0, MessageMetadata::default(), value.clone().into());
                w.hold_subscribes = false;
                w.release_subscribes();
            });
            assert_eq!(read(&reader, 1).await, [value]);
        }
        client.close().await.unwrap();
    });
}

/// Java `ReaderMessagingTest`'s `testReaderReconnectAndRead` and `testReaderReconnectAndReadBatchMessages`: a reader
/// reads what comes before its topic is unloaded, and after, with batches and without. On a non-persistent topic too,
/// whose messages all have one id; the broker drops those that come while no reader asks for them, so, as at master,
/// the test waits for the reader to come back. There, no last message tells whether there is one to read, and a seek
/// does nothing.
#[test]
fn a_reader_reads_on_once_its_topic_is_unloaded() {
    for (topic, batching) in [(TOPIC, false), (TOPIC, true), (NON_PERSISTENT, false), (NON_PERSISTENT, true)] {
        run(async {
            let server = WorldServer::start(world()).await;
            let client = local_client(&server).await;
            let reader = builder(&client, &MessageId::earliest()).topic(topic).subscription_name("test-sub");
            let reader = reader.create().await.unwrap();
            let producer = client.new_producer(Schema::string()).topic(topic).enable_batching(batching);
            let producer = producer.create().await.unwrap();
            for (subscribes, start) in [(1, 0), (2, 10)] {
                wait_until("the reader asks for messages", || server.received(Type::FLOW) == subscribes).await;
                send_each(&producer, &numbered(start..start + 10)).await;
                assert_eq!(read(&reader, 10).await, numbered(start..start + 10));
                server.with(|w| w.unload(topic, 0));
            }
            if topic == NON_PERSISTENT {
                wait_until("the reader asks for messages", || server.received(Type::FLOW) == 3).await;
                assert_eq!(reader.last_message_ids().await.unwrap_err().kind(), ErrorKind::Other);
                assert_eq!(reader.has_message_available().await.unwrap_err().kind(), ErrorKind::Other);
                reader.seek(&MessageId::earliest()).await.unwrap();
                assert_quiet(&reader).await;
                send_each(&producer, &numbered(20..21)).await;
                assert_eq!(read(&reader, 1).await, numbered(20..21));
            }
            client.close().await.unwrap();
        });
    }
}

/// Go `TestReaderNextReturnsOnClosedConsumer` and `TestReaderHasNextFailed`, as Java's reader fails, with
/// `AlreadyClosedException`: a read waiting fails once the reader closes, and so does what is asked of it after, but
/// another close. Then Java `ReaderImplTest.shouldSupportCancellingReadNextAsync`: a read dropped while it waits loses
/// no message.
#[test]
fn a_closed_reader_fails_what_waits_and_what_follows() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let reader = reader(&client, &MessageId::earliest(), false).await;
        let mut waiting = Box::pin(reader.read_next());
        assert!(waiting.as_mut().now_or_never().is_none());
        drop(waiting);
        let ids = send(&client, &numbered(0..1), false).await;
        assert_eq!(read(&reader, 1).await, numbered(0..1));

        let mut waiting = Box::pin(reader.read_next());
        assert!(waiting.as_mut().now_or_never().is_none());
        reader.clone().close().await.unwrap();
        let closed = ErrorKind::AlreadyClosed;
        let ended = compio::time::timeout(Duration::from_secs(10), waiting).await;
        assert_eq!(ended.expect("the read ends within 10 seconds").unwrap_err().kind(), closed);
        assert_eq!(reader.read_next().await.unwrap_err().kind(), closed);
        assert_eq!(reader.read_next_timeout(Duration::from_secs(1)).await.unwrap_err().kind(), closed);
        assert_eq!(reader.has_message_available().await.unwrap_err().kind(), closed);
        assert_eq!(reader.last_message_ids().await.unwrap_err().kind(), closed);
        assert_eq!(reader.seek(&ids[0]).await.unwrap_err().kind(), closed);
        assert_eq!(reader.seek_by_time(UNIX_EPOCH).await.unwrap_err().kind(), closed);
        reader.close().await.unwrap();
        assert_eq!(server.received(Type::CLOSE_CONSUMER), 1);
        client.close().await.unwrap();
    });
}

/// Java `NonDurableSubscriptionTest.testHasMessageAvailableIfIncomingQueueNotEmpty`: a message that is in counts,
/// whatever the broker would say of its last one. Then Go `TestReaderHasNextRetryFailed`, as Java's reader fails: at
/// the first refusal of the broker.
#[test]
fn a_reader_asks_the_broker_only_if_no_message_is_in() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let reader = reader(&client, &MessageId::earliest(), false).await;
        // Both come at once, in a batch.
        send(&client, &numbered(0..2), true).await;
        assert_eq!(read(&reader, 1).await, numbered(0..1));
        server.with(|w| w.fail_last_message_ids.push_back(ServerError::MetadataError));
        assert!(has_message(&reader).await);
        assert_eq!(read(&reader, 1).await, numbered(1..2));
        assert_eq!(reader.has_message_available().await.unwrap_err().kind(), ErrorKind::Other);
        assert!(!has_message(&reader).await);
        client.close().await.unwrap();
    });
}

/// Where the latest position is, or a publish time, only the broker tells. If it refuses to, a reader is created all
/// the same, but a seek there fails. If the connection closes first, the reader seeks again. If no answer comes, the
/// seek fails at the operation timeout.
#[test]
fn a_seek_ends_once_the_broker_tells_where_it_led() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local::PulsarClient::builder().service_url(server.url());
        let client = client.operation_timeout(Duration::from_secs(1)).build().await.unwrap();
        send(&client, &numbered(0..3), false).await;
        let refuse = || server.with(|w| w.fail_last_message_ids.push_back(ServerError::MetadataError));
        refuse();
        let reader = reader(&client, &MessageId::latest(), false).await;
        refuse();
        assert_eq!(reader.seek(&MessageId::latest()).await.unwrap_err().kind(), ErrorKind::Other);
        // The broker moved it there all the same.
        send(&client, &numbered(3..4), false).await;
        assert_eq!(read(&reader, 1).await, numbered(3..4));

        let asked = server.received(Type::GET_LAST_MESSAGE_ID);
        server.with(|w| w.hold_last_message_ids = true);
        let mut seeking = Box::pin(reader.seek_by_time(UNIX_EPOCH));
        assert!(seeking.as_mut().now_or_never().is_none());
        wait_until("the reader asks for its place", || server.received(Type::GET_LAST_MESSAGE_ID) > asked).await;
        cut(&server);
        server.with(|w| w.hold_last_message_ids = false);
        seeking.await.unwrap();
        assert_eq!((server.received(Type::SEEK), read_to_the_end(&reader).await), (3, numbered(0..4)));

        server.with(|w| w.hold_last_message_ids = true);
        assert_eq!(reader.seek_by_time(UNIX_EPOCH).await.unwrap_err().kind(), ErrorKind::Timeout);
        client.close().await.unwrap();
    });
}

/// Go `TestReaderConnectError`: a reader whose broker can't be reached isn't created. Then
/// `TestReaderWithMultipleHosts`: it is, and reads, if another host of the service URL can.
#[test]
fn a_reader_needs_a_broker_that_can_be_reached() {
    run(async {
        let server = WorldServer::start(world()).await;
        let unreachable = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let unreachable = format!("pulsar://127.0.0.1:{unreachable}");
        let hosts = server.url().replace("pulsar://", &format!("{unreachable},"));
        for (url, reached) in [(unreachable, false), (hosts, true)] {
            let client = local::PulsarClient::builder().service_url(url).operation_timeout(Duration::from_secs(1));
            let client = client.build().await.unwrap();
            let created = builder(&client, &MessageId::earliest()).create().await;
            if reached {
                send(&client, &numbered(0..10), false).await;
                assert_eq!(read_to_the_end(&created.unwrap()).await, numbered(0..10));
            } else {
                assert_eq!(created.unwrap_err().kind(), ErrorKind::Timeout);
            }
        }
    });
}

/// Java `LookupRetryTest`'s `testTooManyRetriesOnPartitionMetadata` and `testTooManyOnLookup`, and the refusals of
/// `testManyFailures`: a broker that has too many lookups refuses some, and the reader is created once it answers. The
/// lookups that the broker leaves unanswered in the class's other tests need Java's `lookupTimeout`, set there to more
/// than the operation timeout, which a lookup has here.
#[test]
fn a_reader_is_created_once_its_lookups_are_answered() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let refused = LookupAnswer::Fail { error: ServerError::TooManyRequests, message: "too many".into() };
        let found = server.with(|w| {
            w.fail_partition_lookups.extend([ServerError::TooManyRequests; 2]);
            std::mem::replace(&mut w.lookup, refused)
        });
        let answer = async {
            wait_until("two lookups are refused", || server.received(Type::LOOKUP) == 2).await;
            server.with(|w| w.lookup = found);
        };
        let latest = MessageId::latest();
        let (reader, ()) = futures_util::join!(reader(&client, &latest, true), answer);
        assert_eq!((server.received(Type::PARTITIONED_METADATA), reader.topic()), (3, TOPIC));
        client.close().await.unwrap();
    });
}

/// Go `TestReaderEmptyPayloadNonemptyPropsNonBatch` and `TestReaderWithSchema`: a message has the payload, empty or
/// not, and the properties that it was sent with. The part of `TestReaderNullValueTombstone` that doesn't tell a null
/// value from an empty one: the null value of a key is read too, and is the topic's last message.
#[test]
fn a_reader_reads_empty_and_null_values() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let reader = reader(&client, &MessageId::earliest(), true).await;
        let producer = producer(&client).await;
        let mut sent = Vec::new();
        for value in ["", "", "v1"] {
            let message = producer.new_message().value(value.into()).key("k1").property("sent", value);
            sent.push((message.send().await.unwrap(), value));
        }
        let null = MessageMetadata {
            partition_key: Some("k1".into()),
            null_value: Some(true),
            properties: vec![KeyValue { key: "sent".into(), value: "".into(), ..Default::default() }],
            ..Default::default()
        };
        server.with(|w| w.publish_raw(TOPIC, 0, null, "".into()));
        let last = reader.last_message_ids().await.unwrap().remove(0);
        sent.push((last, ""));
        for (id, value) in &sent {
            assert!(has_message(&reader).await);
            let message = next(&reader).await;
            assert_eq!((message.id(), message.value().unwrap().as_str(), message.key()), (id, *value, Some("k1")));
            assert_eq!(message.properties().collect::<Vec<_>>(), [("sent", *value)]);
        }
        assert!(!has_message(&reader).await);
        client.close().await.unwrap();
    });
}

/// Java `ReaderTest.testReaderGetLastMessageIds`, its part on one topic, and Go `TestReaderGetLastMessageID`: the last
/// message ids are the one of the topic's last message, which names the topic. Then `ReaderTest.testReadFromPartition`:
/// a partition is a topic of its own, by its name. The whole partitioned topic isn't, yet.
#[test]
fn a_reader_reads_one_topic_or_partition() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let partition = format!("{PARTITIONED}-partition-0");
        for topic in [TOPIC, &partition] {
            let producer = client.new_producer(Schema::string()).topic(topic).enable_batching(false);
            let ids = send_each(&producer.create().await.unwrap(), &numbered(0..10)).await;
            let reader = builder(&client, &MessageId::earliest()).topic(topic).create().await.unwrap();
            assert_eq!((reader.topic(), read_to_the_end(&reader).await), (topic, numbered(0..10)));
            let last = reader.last_message_ids().await.unwrap();
            assert_eq!((last.len(), last[0].topic()), (1, Some(topic)));
            assert_eq!((last[0].0.ledger_id, last[0].0.entry_id), (ids[9].0.ledger_id, ids[9].0.entry_id));
        }
        let whole = builder(&client, &MessageId::earliest()).topic(PARTITIONED).create().await.unwrap_err();
        assert_eq!(whole.kind(), ErrorKind::InvalidConfiguration);
        assert!(whole.to_string().contains("is partitioned"), "{whole}");
        client.close().await.unwrap();
    });
}

/// Java `TopicTerminationTest.testSimpleTerminationReader`, but for `hasReachedEndOfTopic`: a reader reads what a
/// terminated topic has, then nothing.
#[test]
fn a_reader_reads_a_terminated_topic_to_its_end() {
    run(async {
        let server = WorldServer::start(world()).await;
        let client = local_client(&server).await;
        let ids = send(&client, &numbered(0..3), false).await;
        server.with(|w| w.terminate(TOPIC, 0));
        let reader = reader(&client, &MessageId::earliest(), false).await;
        for id in &ids {
            assert_eq!(next(&reader).await.id(), id);
        }
        assert_quiet(&reader).await;
        assert!(!has_message(&reader).await);
        client.close().await.unwrap();
    });
}

/// The thread-safe client creates readers on its loops, as it does consumers. They are `Send + Sync`.
#[test]
fn the_thread_safe_client_reads() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    on_another_thread(&rt, || {
        futures_executor::block_on(async {
            let client = PulsarClient::builder().service_url(url).io_threads(2).build().await.unwrap();
            let builder = || client.new_reader(Schema::string()).topic(TOPIC).start_message_id(MessageId::earliest());
            let refused = builder().receiver_queue_size(0).create().await.unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::InvalidConfiguration);
            let reader = builder().create().await.unwrap();
            assert_eq!(client.core.loads().iter().sum::<usize>(), 1);
            let producer = client.new_producer(Schema::string()).topic(TOPIC).create().await.unwrap();
            producer.send("from a thread".into()).await.unwrap();
            std::thread::scope(|threads| {
                threads.spawn(|| {
                    futures_executor::block_on(async {
                        assert_eq!(reader.read_next().await.unwrap().value().unwrap(), "from a thread");
                        assert!(!reader.has_message_available().await.unwrap());
                    });
                });
            });
            drop((reader, producer));
            assert_eq!(client.core.loads(), [0, 0]);
            client.close().await.unwrap();
        })
    });
    rt.block_on(wait_until("the reader closed", || server.received(Type::CLOSE_CONSUMER) == 1));
}

/// The blocking API's reader does all that the thread-safe one does, blocking.
#[test]
fn the_blocking_api_reads() {
    let rt = compio::runtime::Runtime::new().unwrap();
    let (_server, url) = rt.block_on(async {
        let server = WorldServer::start(world()).await;
        let url = server.url();
        (server, url)
    });
    on_another_thread(&rt, || {
        let client = blocking::PulsarClient::builder().service_url(url).io_threads(1).build().unwrap();
        let builder = || client.new_reader(Schema::string()).topic(TOPIC).start_message_id(MessageId::earliest());
        assert_eq!(builder().topic("").create().unwrap_err().kind(), ErrorKind::InvalidConfiguration);
        let reader = builder().reader_name("blocking").create().unwrap();
        assert_eq!(reader.topic(), TOPIC);
        assert!(format!("{:?}", reader.clone()).contains("blocking"));
        assert!(!reader.has_message_available().unwrap());
        let producer = client.new_producer(Schema::string()).topic(TOPIC).enable_batching(false).create().unwrap();
        let ids: Vec<MessageId> = numbered(0..3).into_iter().map(|value| producer.send(value).unwrap()).collect();
        let read = || {
            let message = reader.read_next_timeout(Duration::from_secs(10)).unwrap();
            message.expect("a message within 10 seconds").value().unwrap()
        };
        assert_eq!(reader.read_next().unwrap().value().unwrap(), "msg-0");
        assert_eq!([read(), read()], ["msg-1", "msg-2"]);
        assert_eq!(reader.last_message_ids().unwrap(), ids[2..]);
        reader.seek(&ids[0]).unwrap();
        assert_eq!(read(), "msg-1");
        reader.seek_by_time(UNIX_EPOCH).unwrap();
        assert_eq!(read(), "msg-0");
        reader.close().unwrap();
        assert_eq!(reader.read_next().unwrap_err().kind(), ErrorKind::AlreadyClosed);
        client.close().unwrap();
    });
}
