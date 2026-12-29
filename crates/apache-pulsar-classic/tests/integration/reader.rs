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

//! Readers against real brokers: Java's `ReaderTest`, `TopicReaderTest`, `ReaderMessagingTest` and
//! `NonDurableSubscriptionTest`, and Go's reader tests. Where a reader is, and whether it has a message to read, follow
//! from what the broker says of its subscription and of the topic's last message.

use super::*;
use apache_pulsar_classic::{GenericValue, Reader, SchemaType};

pub(super) const TESTS: &[Test] = &[
    ("a_reader_has_the_messages_after_its_start", a_reader_has_the_messages_after_its_start),
    ("a_reader_starts_after_a_stored_id_or_at_it", a_reader_starts_after_a_stored_id_or_at_it),
    ("a_seek_moves_a_reader", a_seek_moves_a_reader),
    ("a_reader_reads_on_once_its_topic_is_unloaded", a_reader_reads_on_once_its_topic_is_unloaded),
    ("a_reader_that_read_nothing_yet_keeps_its_place", a_reader_that_read_nothing_yet_keeps_its_place),
    ("each_reader_has_its_own_subscription_until_it_closes", each_reader_has_its_own_subscription_until_it_closes),
    ("a_reader_reads_a_terminated_topic_to_its_end", a_reader_reads_a_terminated_topic_to_its_end),
    ("a_reader_reads_on_once_its_topics_messages_are_gone", a_reader_reads_on_once_its_topics_messages_are_gone),
    ("a_reader_has_no_message_that_only_compaction_kept", a_reader_has_no_message_that_only_compaction_kept),
    ("a_non_persistent_topics_readers_leave_nothing", a_non_persistent_topics_readers_leave_nothing),
    ("a_reader_reads_one_partition", a_reader_reads_one_partition),
    ("a_reader_reads_the_records_of_a_java_producer", a_reader_reads_the_records_of_a_java_producer),
    ("a_reader_reads_what_javas_does_from_each_start", a_reader_reads_what_javas_does_from_each_start),
];

/// A string reader of `topic`, which starts after `start`, or at it.
async fn reader(client: &PulsarClient, topic: &str, start: &MessageId, inclusive: bool) -> Reader<String> {
    let reader = client.new_reader(Schema::string()).topic(topic).start_message_id(start.clone());
    let reader = if inclusive { reader.start_message_id_inclusive() } else { reader };
    reader.create().await.unwrap()
}

/// Sends `values` to `topic`, as one batch or as an entry each, and returns their ids.
async fn send(client: &PulsarClient, topic: &str, values: &[String], batching: bool) -> Vec<MessageId> {
    if batching {
        return send_batch(client, topic, values).await;
    }
    send_each(&producer(client, topic).await, values).await
}

/// Has the broker keep what `topic` gets from now on, for a subscription that reads none of it. Every two minutes, it
/// drops the ledgers, but the last one, that no durable subscription needs, and a reader's isn't durable.
pub(super) async fn keep(client: &PulsarClient, topic: &str) {
    consumer(client, topic).subscribe().await.unwrap().close().await.unwrap();
}

/// The values of the next `count` messages, which come within 30 seconds each.
pub(super) async fn read(reader: &Reader<String>, count: usize) -> Vec<String> {
    let mut messages = Vec::new();
    for _ in 0..count {
        let message = reader.read_next_timeout(Duration::from_secs(30)).await.unwrap();
        messages.push(message.expect("a message within 30 seconds"));
    }
    values(&messages)
}

/// The values of the messages that it reads for as long as it has one.
pub(super) async fn read_to_the_end(reader: &Reader<String>) -> Vec<String> {
    let mut values = Vec::new();
    while reader.has_message_available().await.unwrap() {
        values.extend(read(reader, 1).await);
    }
    values
}

/// Java `TopicReaderTest`'s `testHasMessageAvailableOnEmptyTopic` and `testMessageAvailableAfterRestart`, and
/// `ReaderTest`'s `testReaderHasMessageAvailable`, `testReadMessageWithoutBatching`, `testReadMessageWithBatching`, and
/// those two `WithMessageInclusive`: a reader that starts at the earliest position has all the messages, one at the
/// latest those sent since, and an inclusive one there the topic's last message too. An empty topic has none. Once the
/// topic is unloaded, its last ledger is empty, and what a new reader has is the same.
fn a_reader_has_the_messages_after_its_start(env: &Env) {
    for batching in [false, true] {
        let topic = topic(env, "reader-start", 0);
        block_on(async {
            let client = client().await;
            keep(&client, &topic).await;
            let (earliest, latest) = (MessageId::earliest(), MessageId::latest());
            let mut readers = Vec::new();
            for (start, inclusive) in [(&earliest, false), (&latest, false), (&latest, true)] {
                readers.push((reader(&client, &topic, start, inclusive).await, 0));
            }
            for (at, (reader, _)) in readers.iter().enumerate() {
                assert!(!reader.has_message_available().await.unwrap(), "reader {at} of an empty topic");
            }
            send(&client, &topic, &numbered(0..3), batching).await;
            readers.push((reader(&client, &topic, &latest, false).await, 3));
            readers.push((reader(&client, &topic, &latest, true).await, 2));
            for (at, (reader, first)) in readers.iter().enumerate() {
                assert_eq!(reader.has_message_available().await.unwrap(), *first < 3, "reader {at} of 3 messages");
            }
            send(&client, &topic, &numbered(3..6), batching).await;
            for (at, (reader, first)) in readers.iter().enumerate() {
                assert_eq!(read_to_the_end(reader).await, numbered(*first..6), "reader {at}, batching: {batching}");
            }
            env.unload(&topic);
            for (start, inclusive, first) in [(&earliest, false, 0), (&latest, false, 6), (&latest, true, 5)] {
                let reader = reader(&client, &topic, start, inclusive).await;
                assert_eq!(read_to_the_end(&reader).await, numbered(first..6), "from {start}, unloaded");
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `TopicReaderTest`'s `testReaderStartMessageIdAtExpectedPos`, `testReaderStartInMiddleOfBatch` and
/// `testHasMessageAvailable`, and Go `TestReaderOnSpecificMessage` and `TestReaderOnSpecificMessageWithBatching`: a
/// reader that starts at the id of each message, restored from its bytes, has the messages after it, or from it on if
/// it is inclusive, in order, and no more.
fn a_reader_starts_after_a_stored_id_or_at_it(env: &Env) {
    for batching in [false, true] {
        let topic = topic(env, "reader-id", 0);
        block_on(async {
            let client = client().await;
            let sent = numbered(0..12);
            let mut ids = Vec::new();
            for values in sent.chunks(4) {
                ids.extend(send(&client, &topic, values, batching).await);
            }
            for (at, inclusive) in (0..ids.len()).flat_map(|at| [(at, false), (at, true)]) {
                let stored = MessageId::from_bytes(&ids[at].to_bytes()).unwrap();
                let reader = reader(&client, &topic, &stored, inclusive).await;
                let expected = &sent[if inclusive { at } else { at + 1 }..];
                let what = format!("from {at}, inclusive: {inclusive}, batching: {batching}");
                assert_eq!(read_to_the_end(&reader).await, expected, "{what}");
                reader.close().await.unwrap();
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `TopicReaderTest`'s tests of seeks, `ReaderTest`'s `testHasMessageAvailableAfterSeek`,
/// `testHasMessageAvailableAfterSeekTimestamp` and the same `WithMessageIdInclusive`, and Go `TestReaderSeek`,
/// `TestReaderWithSeekByID` and `TestReaderWithSeekByTime`: a seek to a message leaves the messages after it to read,
/// and that one too for an inclusive reader; one by time, those published since, inclusive or not. Then what is sent
/// after a seek past the last message comes next, and nothing before it.
fn a_seek_moves_a_reader(env: &Env) {
    for inclusive in [false, true] {
        let topic = topic(env, "reader-seek", 0);
        block_on(async {
            let client = client().await;
            let mut sent = numbered(0..10);
            let mut ids = send(&client, &topic, &sent[..5], true).await;
            let producer = producer(&client, &topic).await;
            for value in &sent[5..] {
                // Of a publish time of its own.
                std::thread::sleep(Duration::from_millis(5));
                ids.push(producer.send(value.clone()).await.unwrap());
            }
            let reader = reader(&client, &topic, &MessageId::latest(), inclusive).await;
            for at in [9, 2, 7, 4, 0] {
                reader.seek(&ids[at]).await.unwrap();
                let expected = &sent[if inclusive { at } else { at + 1 }..];
                assert_eq!(read_to_the_end(&reader).await, expected, "to {at}, inclusive: {inclusive}");
            }
            reader.seek(&MessageId::earliest()).await.unwrap();
            let mut times = Vec::new();
            while reader.has_message_available().await.unwrap() {
                times.push(reader.read_next().await.unwrap().publish_time());
            }
            assert_eq!(times.len(), 10);
            for (time, first) in [(times[7], 7), (UNIX_EPOCH, 0), (times[4], 0), (times[9], 9)] {
                reader.seek_by_time(time).await.unwrap();
                assert_eq!(read_to_the_end(&reader).await, sent[first..], "to the time of {first}");
            }
            for past in ["latest", "now"] {
                std::thread::sleep(Duration::from_millis(5));
                if past == "now" {
                    reader.seek_by_time(SystemTime::now()).await.unwrap();
                    assert!(!reader.has_message_available().await.unwrap());
                } else {
                    reader.seek(&MessageId::latest()).await.unwrap();
                }
                sent.push(format!("past the {past}"));
                producer.send(sent.last().unwrap().clone()).await.unwrap();
                assert_eq!(read(&reader, 1).await, sent[sent.len() - 1..], "inclusive: {inclusive}");
                assert!(!reader.has_message_available().await.unwrap());
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `ReaderMessagingTest`'s `testReaderReconnectAndRead` and `testReaderReconnectAndReadBatchMessages`, and
/// `ReaderTest.testReaderReconnectedFromNextEntry`: a reader reads what comes before the broker unloads its topic, and
/// after, without missing a message or reading one twice; also with room for one message, between two reads. The broker
/// drops what a non-persistent topic gets while no reader asks for messages, so there it is waited for.
fn a_reader_reads_on_once_its_topic_is_unloaded(env: &Env) {
    for (domain, batching) in
        [("persistent", false), ("persistent", true), ("non-persistent", false), ("non-persistent", true)]
    {
        let topic = format!("{domain}://public/default/{}", unique("reader-unload"));
        let permits = || {
            // While no client is back, the broker answers that there is no such topic, which `Env::stats` refuses.
            let url = format!("http://localhost:8080/admin/v2/{}/stats", topic.replacen("://", "/", 1));
            let stats: serde_json::Value = serde_json::from_str(&env.exec(&["curl", "-sS", &url])).unwrap();
            stats["subscriptions"][SUBSCRIPTION]["consumers"][0]["availablePermits"].as_i64()
        };
        block_on(async {
            let client = client().await;
            let builder = client.new_reader(Schema::string()).topic(&topic).start_message_id(MessageId::earliest());
            let reader = builder.subscription_name(SUBSCRIPTION).create().await.unwrap();
            let producer = client.new_producer(Schema::string()).topic(&topic).enable_batching(batching);
            let producer = producer.create().await.unwrap();
            for start in [0, 10] {
                if start > 0 {
                    env.unload(&topic);
                }
                if domain == "non-persistent" {
                    wait_for("the reader asks for messages", permits, |permits| permits.is_some_and(|n| n > 0));
                }
                send_each(&producer, &numbered(start..start + 10)).await;
                assert_eq!(read(&reader, 10).await, numbered(start..start + 10), "{topic}, batching: {batching}");
            }
            client.close().await.unwrap();
        });
    }
    let topic = topic(env, "reader-next", 0);
    block_on(async {
        let client = client().await;
        keep(&client, &topic).await;
        send(&client, &topic, &numbered(0..3), false).await;
        let builder = client.new_reader(Schema::string()).topic(&topic).start_message_id(MessageId::earliest());
        let reader = builder.receiver_queue_size(1).create().await.unwrap();
        for at in 0..3 {
            assert_eq!(read(&reader, 1).await, numbered(at..at + 1));
            env.unload(&topic);
        }
        assert!(!reader.has_message_available().await.unwrap());
        client.close().await.unwrap();
    });
}

/// Not as Java's reader, which starts at the latest position again: one that read nothing yet reads what was sent while
/// its topic was unloaded, after it was made at the latest position, moved there, or moved to the present.
fn a_reader_that_read_nothing_yet_keeps_its_place(env: &Env) {
    let topic = topic(env, "reader-place", 0);
    block_on(async {
        let client = client().await;
        let producer = producer(&client, &topic).await;
        producer.send("before".into()).await.unwrap();
        let reader = reader(&client, &topic, &MessageId::latest(), false).await;
        for moved in ["", "to the latest", "to now"] {
            std::thread::sleep(Duration::from_millis(5));
            match moved {
                "" => {}
                "to now" => reader.seek_by_time(SystemTime::now()).await.unwrap(),
                _ => reader.seek(&MessageId::latest()).await.unwrap(),
            }
            env.unload(&topic);
            let values = numbered(0..3);
            send_each(&producer, &values).await;
            assert_eq!(read_to_the_end(&reader).await, values, "moved {moved}");
        }
        client.close().await.unwrap();
    });
}

/// Java `ReaderTest`'s `testRemoveSubscriptionForReaderNeedRemoveCursor`, `testReaderListenerAcknowledgement`, without
/// its listener, and `testSameSubName`, and `NonDurableSubscriptionTest`'s
/// `testSameSubscriptionNameForDurableAndNonDurableSubscription`: each reader has a subscription and a cursor, which
/// follows what it reads, and which go when it closes. Another reader can't take its name before, and no consumer
/// shares one with a reader.
fn each_reader_has_its_own_subscription_until_it_closes(env: &Env) {
    let topic = topic(env, "reader-sub", 0);
    block_on(async {
        let client = client().await;
        let earliest = MessageId::earliest();
        let first = reader(&client, &topic, &earliest, false).await;
        let second = reader(&client, &topic, &earliest, false).await;
        let subscriptions = || {
            let count = |stats: serde_json::Value, what| stats[what].as_object().map_or(0, |all| all.len());
            (count(env.stats(&topic), "subscriptions"), count(env.internal_stats(&topic), "cursors"))
        };
        assert_eq!(subscriptions(), (2, 2));
        first.close().await.unwrap();
        wait_for("the first reader's are gone", subscriptions, |count| *count == (1, 1));
        let last = send(&client, &topic, &numbered(0..3), false).await.remove(2);
        assert_eq!(read_to_the_end(&second).await, numbered(0..3));
        let positions = || {
            let stats = env.internal_stats(&topic);
            let cursors = stats["cursors"].as_object().unwrap();
            let marks = cursors.values().map(|cursor| cursor["markDeletePosition"].as_str().unwrap().to_string());
            marks.collect::<Vec<_>>()
        };
        wait_for("the cursor is at the last message", positions, |positions| *positions == [entry(&last)]);
        second.close().await.unwrap();
        wait_for("the second reader's are gone", subscriptions, |count| *count == (0, 0));

        let named = || {
            let reader = client.new_reader(Schema::string()).topic(&topic).start_message_id(earliest.clone());
            reader.subscription_name(SUBSCRIPTION).create()
        };
        let reader = named().await.unwrap();
        let busy = named().await.unwrap_err();
        assert_eq!(busy.kind(), ErrorKind::ConsumerBusy, "{busy}");
        assert!(busy.to_string().contains("Exclusive consumer is already connected"), "{busy}");
        let refused = consumer(&client, &topic).subscribe().await.unwrap_err();
        assert!(refused.to_string().contains("NonDurable subscription with the same name"), "{refused}");
        reader.close().await.unwrap();
        named().await.unwrap().close().await.unwrap();
        wait_for("the reader's subscription is gone", subscriptions, |count| *count == (0, 0));
        consumer(&client, &topic).subscribe().await.unwrap().close().await.unwrap();
        let refused = named().await.unwrap_err();
        assert!(refused.to_string().contains("Durable subscription with the same name"), "{refused}");
        client.close().await.unwrap();
    });
}

/// Java `TopicTerminationTest.testSimpleTerminationReader`, but for `hasReachedEndOfTopic`: a reader reads the messages
/// of a terminated topic, then nothing.
fn a_reader_reads_a_terminated_topic_to_its_end(env: &Env) {
    let topic = topic(env, "reader-terminated", 0);
    block_on(async {
        let client = client().await;
        send(&client, &topic, &numbered(0..3), false).await;
        env.admin(&["topics", "terminate", &topic]);
        let reader = reader(&client, &topic, &MessageId::earliest(), false).await;
        assert_eq!(read(&reader, 3).await, numbered(0..3));
        assert!(reader.read_next_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        assert!(!reader.has_message_available().await.unwrap());
        client.close().await.unwrap();
    });
}

/// Java `GetLastMessageIdCompactedTest.testGetLastMessageIdWhenNoNonEmptyLedgerExists`,
/// `AdminApiGetLastMessageIdTest.testGetLastMessageIdWhenTopicWithoutData`, and `NonDurableSubscriptionTest`'s
/// `testReaderInitAtDeletedPosition` and `testTrimLedgerIfNoDurableCursor`: once the broker dropped a topic's messages,
/// its last message id is the earliest position, and a reader has no message but those it has in: not one that had read
/// them all, nor one that was in the middle, nor one that starts then, at either end of the topic or at a message that
/// is gone, inclusive or not. The broker has them all past the messages dropped, and each reads what is sent next.
fn a_reader_reads_on_once_its_topics_messages_are_gone(env: &Env) {
    for batching in [false, true] {
        let topic = topic(env, "reader-trimmed", 0);
        block_on(async {
            let client = client().await;
            let earliest = MessageId::earliest();
            let ids = send(&client, &topic, &numbered(0..5), batching).await;
            let done = reader(&client, &topic, &earliest, false).await;
            assert_eq!(read_to_the_end(&done).await, numbered(0..5));
            let builder = client.new_reader(Schema::string()).topic(&topic).start_message_id(earliest.clone());
            let halfway = builder.receiver_queue_size(1).create().await.unwrap();
            assert_eq!(read(&halfway, 1).await, numbered(0..1));

            env.unload(&topic);
            let backlogs = || {
                let stats = env.stats(&topic);
                let subscriptions = stats["subscriptions"].as_object().unwrap().values();
                let backlogs = subscriptions.map(|one| one["msgBacklog"].as_i64().unwrap());
                backlogs.collect::<Vec<_>>()
            };
            wait_for("both are back", backlogs, |backlogs| backlogs.len() == 2);
            env.trim(&topic);
            assert_eq!(done.last_message_ids().await.unwrap(), [MessageId::earliest()]);
            assert!(!done.has_message_available().await.unwrap());
            let rest = read_to_the_end(&halfway).await;
            assert_eq!(rest, numbered(1..1 + rest.len()), "batching: {batching}");

            let mut readers = vec![done, halfway];
            let starts = [&earliest, &MessageId::latest(), &ids[3]];
            for (start, inclusive) in starts.into_iter().flat_map(|start| [(start, false), (start, true)]) {
                let reader = reader(&client, &topic, start, inclusive).await;
                assert!(!reader.has_message_available().await.unwrap(), "from {start}, batching: {batching}");
                readers.push(reader);
            }
            wait_for("they have nothing left", backlogs, |backlogs| *backlogs == [0; 8]);
            let position = |position: &str| {
                let (ledger, entry) = position.split_once(':').unwrap();
                (ledger.parse::<i64>().unwrap(), entry.parse::<i64>().unwrap())
            };
            let positions = || {
                let stats = env.internal_stats(&topic);
                let cursors = stats["cursors"].as_object().unwrap().values();
                cursors.map(|cursor| position(cursor["markDeletePosition"].as_str().unwrap())).collect::<Vec<_>>()
            };
            let gone = position(&entry(&ids[4]));
            wait_for("they are past what is gone", positions, |positions| positions.iter().all(|at| *at >= gone));
            send(&client, &topic, &numbered(5..8), batching).await;
            for (at, reader) in readers.iter().enumerate() {
                assert_eq!(read_to_the_end(reader).await, numbered(5..8), "reader {at}, batching: {batching}");
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `GetLastMessageIdCompactedTest.testReaderStuckWithCompaction`: once the broker compacted a topic, then dropped
/// its messages, a reader has none, as it doesn't read the topic compacted. The last message is still there for a
/// consumer that does.
fn a_reader_has_no_message_that_only_compaction_kept(env: &Env) {
    for batching in [false, true] {
        let topic = topic(env, "reader-compacted", 0);
        block_on(async {
            let client = client().await;
            let producer = client.new_producer(Schema::string()).topic(&topic).enable_batching(batching);
            let producer = producer.create().await.unwrap();
            let sent = ["v0", "v1"].map(|value| producer.new_message().key("k0").value(value.into()).send());
            let ids: Vec<MessageId> = join_all(sent).await.into_iter().map(Result::unwrap).collect();
            env.compact(&topic);
            env.unload(&topic);
            env.trim(&topic);
            let reader = reader(&client, &topic, &MessageId::earliest(), false).await;
            assert_eq!(read_to_the_end(&reader).await, numbered(0..0), "batching: {batching}");
            assert_eq!(reader.last_message_ids().await.unwrap(), [MessageId::earliest()]);
            let compacted = consumer(&client, &topic).read_compacted(true).subscribe().await.unwrap();
            assert_eq!(compacted.last_message_ids().await.unwrap(), ids[1..], "batching: {batching}");
            client.close().await.unwrap();
        });
    }
}

/// Java `ReaderTest.removeNonPersistentTopicReaderTest`: a non-persistent topic's subscriptions go as their readers and
/// consumers close. The broker has no last message to tell of there, and nowhere to move a reader to: one reads what is
/// sent from then on, wherever it starts or seeks to, and has a message available only once it is in.
fn a_non_persistent_topics_readers_leave_nothing(env: &Env) {
    let topic = format!("non-persistent://public/default/{}", unique("reader-gone"));
    let subscriptions = || env.stats(&topic)["subscriptions"].as_object().map_or(0, |all| all.len());
    block_on(async {
        let client = client().await;
        let (earliest, latest) = (MessageId::earliest(), MessageId::latest());
        let first = reader(&client, &topic, &earliest, false).await;
        let second = reader(&client, &topic, &latest, false).await;
        assert_eq!(subscriptions(), 2);
        let unknown = first.has_message_available().await.unwrap_err();
        assert_eq!(unknown.kind(), ErrorKind::Other, "{unknown}");
        let producer = producer(&client, &topic).await;
        for (at, sought) in ["", "earliest", "latest", "now"].into_iter().enumerate() {
            match sought {
                "earliest" => first.seek(&earliest).await.unwrap(),
                "latest" => first.seek(&latest).await.unwrap(),
                "now" => first.seek_by_time(SystemTime::now()).await.unwrap(),
                _ => {}
            }
            send_each(&producer, &numbered(at..at + 1)).await;
            assert_eq!(read(&first, 1).await, numbered(at..at + 1), "sought {sought}");
        }
        assert!(second.has_message_available().await.unwrap());
        assert_eq!(read(&second, 4).await, numbered(0..4));
        first.close().await.unwrap();
        second.close().await.unwrap();
        wait_for("the readers' subscriptions are gone", subscriptions, |count| *count == 0);
        consumer(&client, &topic).subscribe().await.unwrap().close().await.unwrap();
        wait_for("the consumer's subscription is gone", subscriptions, |count| *count == 0);
        client.close().await.unwrap();
    });
}

/// Java `ReaderTest.testReadFromPartition` and `testReaderGetLastMessageIds`, its part on one topic, and Go
/// `TestReaderGetLastMessageID`: a reader reads one partition by its name, whose last message id names it.
fn a_reader_reads_one_partition(env: &Env) {
    let topic = topic(env, "reader-partitioned", 4);
    let partitions = partitions(&topic, 4);
    block_on(async {
        let client = client().await;
        let mut ids = Vec::new();
        for (at, partition) in partitions.iter().enumerate() {
            ids.push(send(&client, partition, &numbered(10 * at..10 * at + 10), false).await);
        }
        for at in [0, 3] {
            let whole = reader(&client, &partitions[at], &MessageId::earliest(), false).await;
            assert_eq!(read_to_the_end(&whole).await, numbered(10 * at..10 * at + 10));
            let last = whole.last_message_ids().await.unwrap();
            assert_eq!((last.len(), last[0].topic()), (1, Some(partitions[at].as_str())));
            assert_eq!(entry(&last[0]), entry(&ids[at][9]));
            let rest = reader(&client, &partitions[at], &ids[at][6], false).await;
            assert_eq!(read_to_the_end(&rest).await, numbered(10 * at + 7..10 * at + 10));
        }
        client.close().await.unwrap();
    });
}

/// Java `SimpleTypedProducerConsumerTest.testAvroProducerAndAutoSchemaReader`, with the blocking API: a reader reads
/// the records of a Java producer with an Avro schema as generic records, in order.
fn a_reader_reads_the_records_of_a_java_producer(env: &Env) {
    let topic = topic(env, "reader-records", 0);
    env.produce_records(&topic, 10);
    let client = blocking::PulsarClient::builder().service_url(env::BROKER_URL).build().unwrap();
    let reader = client.new_reader(Schema::auto_consume()).topic(&topic).start_message_id(MessageId::earliest());
    let reader = reader.create().unwrap();
    let mut read = Vec::new();
    while reader.has_message_available().unwrap() {
        let message = reader.read_next_timeout(Duration::from_secs(30)).unwrap().expect("a message within 30 seconds");
        let record = message.value().unwrap();
        assert_eq!((record.schema_type(), record.fields()), (SchemaType::Avro, &["message".to_string()][..]));
        read.push(record.field("message").unwrap());
    }
    let expected: Vec<GenericValue> = (0..10).map(|i| GenericValue::Avro(format!("java-{i}").into())).collect();
    assert_eq!(read, expected);
    client.close().unwrap();
}

/// A reader reads the messages that Java v4's does from each start, of the same ids, byte for byte: from either end of
/// the topic, and at each message or after it, those that the broker dropped among them. Also from ids of no message,
/// as Java `NonDurableSubscriptionTest.testInitReaderAtSpecifiedPosition` starts at: before a ledger's first entry, at
/// it, without an index in its batch, or past its last one, whether the topic has the ledger, had it, or never did.
fn a_reader_reads_what_javas_does_from_each_start(env: &Env) {
    for batching in [false, true] {
        let topic = topic(env, "reader-java", 0);
        block_on(async {
            let client = client().await;
            let mut ids = send(&client, &topic, &numbered(0..3), batching).await;
            env.unload(&topic);
            env.trim(&topic);
            keep(&client, &topic).await;
            for first in [3, 6] {
                ids.extend(send(&client, &topic, &numbered(first..first + 3), batching).await);
                env.unload(&topic);
            }
            let ledgers = ids.iter().map(|id| EntryId::from_bytes(&id.to_bytes()).unwrap().ledger_id);
            let mut starts = BTreeSet::from([MessageId::earliest(), MessageId::latest()]);
            for ledger_id in ledgers.chain([0, 1 << 40]) {
                starts.extend([-1, 0, i64::MAX].map(|entry_id| {
                    let id = EntryId { ledger_id, entry_id, partition: -1, batch_index: -1, batch_size: 0 };
                    MessageId::from_bytes(&id.to_bytes()).unwrap()
                }));
            }
            starts.extend(ids);
            let starts: Vec<_> = starts.iter().flat_map(|start| [(start, false), (start, true)]).collect();
            let java: Vec<_> = starts.iter().map(|(start, inclusive)| (start.to_bytes(), *inclusive)).collect();
            let java = env.readers(&topic, &java);
            assert_eq!(java.len(), starts.len());
            for ((start, inclusive), java) in starts.into_iter().zip(java) {
                let reader = reader(&client, &topic, start, inclusive).await;
                let mut read = Vec::new();
                while reader.has_message_available().await.unwrap() {
                    let message = reader.read_next_timeout(Duration::from_secs(30)).await.unwrap();
                    let message = message.expect("a message within 30 seconds");
                    read.push((message.value().unwrap(), message.id().to_bytes()));
                }
                let java = java.into_iter().map(|read| (String::from_utf8(read.value).unwrap(), read.id));
                let java: Vec<_> = java.collect();
                assert_eq!(read, java, "from {start}, inclusive: {inclusive}, batching: {batching}");
                reader.close().await.unwrap();
            }
            client.close().await.unwrap();
        });
    }
}
