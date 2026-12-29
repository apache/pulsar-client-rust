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

//! Reading compacted topics against real brokers, which `pulsar-admin topics compact` compacts: Java's
//! `CompactionTest`, `CompactedTopicTest` and `GetLastMessageIdCompactedTest`.

use super::reader::{keep, read, read_to_the_end};
use super::*;
use apache_pulsar_classic::Reader;
use futures::future::join;

pub(super) const TESTS: &[Test] = &[
    ("a_compacted_read_gets_the_last_message_of_each_key", a_compacted_read_gets_the_last_message_of_each_key),
    ("a_compacted_read_gets_every_message_before_compaction", a_compacted_read_gets_every_message_before_compaction),
    ("the_last_message_id_skips_what_compaction_removed", the_last_message_id_skips_what_compaction_removed),
    (
        "the_last_message_id_skips_what_compaction_removed_from_batches",
        the_last_message_id_skips_what_compaction_removed_from_batches,
    ),
    ("a_compacted_reader_has_the_last_message_of_each_key", a_compacted_reader_has_the_last_message_of_each_key),
    ("a_compacted_reader_has_what_only_compaction_kept", a_compacted_reader_has_what_only_compaction_kept),
    ("a_compacted_reader_has_no_message_of_a_deleted_key", a_compacted_reader_has_no_message_of_a_deleted_key),
    ("a_compacted_reader_reads_on_once_its_topic_is_unloaded", a_compacted_reader_reads_on_once_its_topic_is_unloaded),
];

/// A consumer of [`SUBSCRIPTION`] of `topic` that reads it compacted, or not.
async fn reader(client: &PulsarClient, topic: &str, compacted: bool) -> Consumer<String> {
    consumer(client, topic).read_compacted(compacted).subscribe().await.unwrap()
}

/// Java `CompactionTest.testCompaction`: once the broker has compacted a topic, a consumer that reads it compacted gets
/// the last message of each key, in order, from a compacted ledger of an entry for each key, and one that doesn't gets
/// every message.
fn a_compacted_read_gets_the_last_message_of_each_key(env: &Env) {
    let topic = topic(env, "compaction", 0);
    block_on(async {
        let client = client().await;
        // The subscription keeps every message for the consumers below.
        reader(&client, &topic, true).await.close().await.unwrap();
        let producer = producer(&client, &topic).await;
        for (i, value) in numbered(0..20).into_iter().enumerate() {
            producer.new_message().key(format!("key-{}", i % 7)).value(value).send().await.unwrap();
        }
        env.compact(&topic);
        let stats = env.internal_stats(&topic);
        let ledger = &stats["compactedLedger"];
        assert_eq!(ledger["entries"], 7, "{ledger}");
        assert!(ledger["ledgerId"].as_i64() > Some(-1), "{ledger}");
        let compacted = reader(&client, &topic, true).await;
        assert_eq!(values(&receive_messages(&compacted, 7).await), numbered(13..20));
        assert_quiet(&compacted, Duration::from_secs(1)).await;
        compacted.close().await.unwrap();
        let whole = reader(&client, &topic, false).await;
        assert_eq!(values(&receive_messages(&whole, 20).await), numbered(0..20));
        client.close().await.unwrap();
    });
}

/// Java `CompactionTest.testReadCompactedBeforeCompaction`: before the broker compacts a topic, a consumer that reads
/// it compacted gets every message; after, the last of its key.
fn a_compacted_read_gets_every_message_before_compaction(env: &Env) {
    let topic = topic(env, "before-compaction", 0);
    block_on(async {
        let client = client().await;
        reader(&client, &topic, true).await.close().await.unwrap();
        let producer = producer(&client, &topic).await;
        let sent = ["content0", "content1", "content2"].map(String::from);
        for value in &sent {
            producer.new_message().key("key0").value(value.clone()).send().await.unwrap();
        }
        let before = reader(&client, &topic, true).await;
        let messages = receive_messages(&before, 3).await;
        assert_eq!(values(&messages), sent);
        assert!(messages.iter().all(|message| message.key() == Some("key0")), "{messages:?}");
        before.close().await.unwrap();
        env.compact(&topic);
        let after = reader(&client, &topic, true).await;
        let message = next(&after).await;
        assert_eq!((message.key(), message.value().unwrap().as_str()), (Some("key0"), "content2"));
        assert_quiet(&after, Duration::from_millis(500)).await;
        client.close().await.unwrap();
    });
}

/// Java `GetLastMessageIdCompactedTest`, each message an entry of its own.
fn the_last_message_id_skips_what_compaction_removed(env: &Env) {
    the_last_message_id_is_that_of_the_last_message_left(env, false);
}

/// Java `GetLastMessageIdCompactedTest`, in batches.
fn the_last_message_id_skips_what_compaction_removed_from_batches(env: &Env) {
    the_last_message_id_is_that_of_the_last_message_left(env, true);
}

/// Java `GetLastMessageIdCompactedTest`: to a consumer that reads the topic compacted, the last message id is that of
/// the last message, before the broker compacts the topic and after, the messages compressed or not. Compaction removes
/// a key whose last value is null, as an empty one is to it: then the last message id is that of the last message left,
/// in the middle of its batch too, and the position before every message where none is left.
fn the_last_message_id_is_that_of_the_last_message_left(env: &Env, batching: bool) {
    let two_keys = [[("k0", "v0"), ("k0", "v1"), ("k0", "v2")], [("k1", "v0"), ("k1", "v1"), ("k1", "v2")]];
    let two_keys = two_keys.map(|batch| batch.to_vec()).to_vec();
    let two_deleted = vec![
        vec![("k0", "v0"), ("k0", "v1"), ("k0", "v2")],
        vec![("k1", "v0"), ("k1", "v1"), ("k1", ""), ("k2", "v0"), ("k2", "v1"), ("k2", "")],
    ];
    let last_deleted = vec![
        vec![("k0", "v0"), ("k0", "v1")],
        vec![("k1", "v0"), ("k1", "v1"), ("k1", "v2"), ("k2", "v0"), ("k2", "v1"), ("k2", "")],
    ];
    let all_deleted = vec![vec![("k0", "v0"), ("k0", "")], vec![("k1", "v0"), ("k1", ""), ("k2", "v0"), ("k2", "")]];
    for (what, batches, codec, compacted, last) in [
        ("WhenLedgerEmpty", Vec::new(), CompressionType::None, false, None),
        ("BeforeCompaction", two_keys.clone(), CompressionType::None, false, Some(5)),
        ("AfterCompaction", two_keys.clone(), CompressionType::None, true, Some(5)),
        ("AfterCompactionWithCompression", two_keys, CompressionType::Zstd, true, Some(5)),
        ("AfterCompactionEndWithNullMsg", two_deleted, CompressionType::None, true, Some(2)),
        ("AfterCompactionEndWithNullMsg2", last_deleted, CompressionType::None, true, Some(4)),
        ("AfterCompactionAllNullMsg", all_deleted, CompressionType::None, true, None),
    ] {
        let topic = topic(env, "last-id-compacted", 0);
        block_on(async {
            let client = client().await;
            let consumer = reader(&client, &topic, true).await;
            let producer = client.new_producer(Schema::string()).topic(&topic).compression_type(codec);
            let producer = producer.enable_batching(batching).batching_max_publish_delay(Duration::from_secs(3600));
            let producer = producer.create().await.unwrap();
            let mut ids = Vec::new();
            for batch in batches {
                let sends = batch.iter().map(|(key, value)| producer.new_message().key(*key).value(value.to_string()));
                let (sent, flushed) = join(join_all(sends.map(|message| message.send())), producer.flush()).await;
                flushed.unwrap();
                ids.extend(sent.into_iter().map(Result::unwrap));
            }
            assert!(ids.iter().all(|id| batch_index(id).is_some() == batching), "{what}: {ids:?}");
            if compacted {
                env.compact(&topic);
            }
            let expected = last.map_or(MessageId::earliest(), |last: usize| ids[last].clone());
            assert_eq!(consumer.last_message_ids().await.unwrap(), [expected], "{what}, batching: {batching}");
            client.close().await.unwrap();
        });
    }
}

/// A reader of `topic` that reads it compacted, which starts after `start`, or at it.
async fn compacted_reader(client: &PulsarClient, topic: &str, start: MessageId, inclusive: bool) -> Reader<String> {
    let reader = client.new_reader(Schema::string()).topic(topic).start_message_id(start).read_compacted(true);
    let reader = if inclusive { reader.start_message_id_inclusive() } else { reader };
    reader.create().await.unwrap()
}

/// Sends messages of these keys and values to `topic`, as a batch or as an entry each, and returns their ids.
async fn send_keyed(client: &PulsarClient, topic: &str, of: &[(String, String)], batching: bool) -> Vec<MessageId> {
    let producer = client.new_producer(Schema::string()).topic(topic).enable_batching(batching);
    let producer = producer.batching_max_publish_delay(Duration::from_secs(3600)).create().await.unwrap();
    let sends = of.iter().map(|(key, value)| producer.new_message().key(key).value(value.clone()).send());
    let (ids, flushed) = join(join_all(sends), producer.flush()).await;
    flushed.unwrap();
    ids.into_iter().map(Result::unwrap).collect()
}

/// Java `CompactionTest.testCompactionWithReader`, `CompactedTopicTest.testReadMessageFromCompactedLedger` and
/// `MissingCompactedLedgerTest.testNeverCompactedTopicStillReadsOriginalEntries`: a reader that reads a topic compacted
/// has every message until the broker compacts it, then the last one of each key, and those sent since. One that
/// doesn't has them all. As Java's, here of a partitioned topic, of one partition.
fn a_compacted_reader_has_the_last_message_of_each_key(env: &Env) {
    let topic = topic(env, "compacted-reader", 1);
    block_on(async {
        let client = client().await;
        keep(&client, &topic).await;
        let keyed = |values: Range<usize>, key: fn(usize) -> usize| -> Vec<(String, String)> {
            numbered(values.clone())
                .into_iter()
                .zip(values)
                .map(|(value, i)| (format!("key-{}", key(i)), value))
                .collect()
        };
        send_keyed(&client, &topic, &keyed(0..20, |i| i % 7), false).await;
        let earliest = MessageId::earliest;
        let before = compacted_reader(&client, &topic, earliest(), false).await;
        assert_eq!(read_to_the_end(&before).await, numbered(0..20));
        env.compact(&format!("{topic}-partition-0"));
        send_keyed(&client, &topic, &keyed(20..30, |_| 8), false).await;
        assert_eq!(read_to_the_end(&before).await, numbered(20..30));
        let after = compacted_reader(&client, &topic, earliest(), false).await;
        assert_eq!(read_to_the_end(&after).await, numbered(13..30));
        let whole = client.new_reader(Schema::string()).topic(&topic).start_message_id(earliest());
        assert_eq!(read_to_the_end(&whole.create().await.unwrap()).await, numbered(0..30));
        client.close().await.unwrap();
    });
}

/// Java `CompactedTopicTest`'s `testLastMessageIdForCompactedLedger` and `testReadCompactedLatestMessageWithInclusive`:
/// once the broker dropped the messages that it compacted, a reader that reads them compacted has the one left, whose
/// id is the topic's last one, from the earliest position, and from the latest for an inclusive one. It has it again
/// once the topic is loaded anew, without an entry of its own.
fn a_compacted_reader_has_what_only_compaction_kept(env: &Env) {
    for batching in [false, true] {
        let topic = topic(env, "compacted-reader-last", 0);
        block_on(async {
            let client = client().await;
            let keyed: Vec<_> = numbered(0..10).into_iter().map(|value| ("1".to_string(), value)).collect();
            let ids = send_keyed(&client, &topic, &keyed, batching).await;
            env.compact(&topic);
            env.unload(&topic);
            env.trim(&topic);
            for _ in 0..2 {
                for (start, inclusive) in [(MessageId::earliest(), false), (MessageId::latest(), true)] {
                    let reader = compacted_reader(&client, &topic, start, inclusive).await;
                    assert_eq!(read_to_the_end(&reader).await, numbered(9..10), "batching: {batching}");
                    assert_eq!(reader.last_message_ids().await.unwrap(), ids[9..]);
                }
                let latest = compacted_reader(&client, &topic, MessageId::latest(), false).await;
                assert!(!latest.has_message_available().await.unwrap());
                env.unload(&topic);
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `CompactedTopicTest`'s `testReader` and `testHasMessageAvailableWithNullValueMessage`: compaction removes the
/// keys whose last value is null. An inclusive reader from the earliest position has the messages of the other keys,
/// and none after them, though the topic's last entries are the deletions; and none at all if every key is deleted.
fn a_compacted_reader_has_no_message_of_a_deleted_key(env: &Env) {
    for keys in [10, 1] {
        let topic = topic(env, "compacted-reader-deleted", 0);
        block_on(async {
            let client = client().await;
            let mut keyed: Vec<_> =
                numbered(0..keys).into_iter().enumerate().map(|(i, v)| (i.to_string(), v)).collect();
            keyed.extend((keys / 2..keys).map(|key| (key.to_string(), String::new())));
            send_keyed(&client, &topic, &keyed, false).await;
            env.compact(&topic);
            for _ in 0..2 {
                let reader = compacted_reader(&client, &topic, MessageId::earliest(), true).await;
                assert_eq!(read_to_the_end(&reader).await, numbered(0..keys / 2), "of {keys} keys");
                assert!(reader.read_next_timeout(Duration::from_millis(500)).await.unwrap().is_none());
                env.unload(&topic);
                env.trim(&topic);
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `CompactedTopicTest.testReadCompleteMessagesDuringTopicUnloading`: an inclusive reader that reads compacted
/// misses no message and has none twice, though its topic is unloaded as it is among the messages that compaction left,
/// and as it is done with them.
fn a_compacted_reader_reads_on_once_its_topic_is_unloaded(env: &Env) {
    let topic = topic(env, "compacted-reader-unloaded", 0);
    block_on(async {
        let client = client().await;
        keep(&client, &topic).await;
        let reader = compacted_reader(&client, &topic, MessageId::earliest(), true).await;
        let keyed = |values: Range<usize>| -> Vec<(String, String)> {
            values.clone().map(|key| key.to_string()).zip(numbered(values)).collect()
        };
        send_keyed(&client, &topic, &keyed(0..1000), false).await;
        env.compact(&topic);
        env.unload(&topic);
        send_keyed(&client, &topic, &keyed(1000..2000), false).await;
        for values in [0..500, 500..1000, 1000..2000] {
            assert_eq!(read(&reader, values.len()).await, numbered(values));
            env.unload(&topic);
        }
        assert!(!reader.has_message_available().await.unwrap());
        client.close().await.unwrap();
    });
}
