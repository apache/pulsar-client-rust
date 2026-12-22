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
//! `CompactionTest` and `GetLastMessageIdCompactedTest`.

use super::*;
use futures::future::join;

pub(super) const TESTS: &[Test] = &[
    ("a_compacted_read_gets_the_last_message_of_each_key", a_compacted_read_gets_the_last_message_of_each_key),
    ("a_compacted_read_gets_every_message_before_compaction", a_compacted_read_gets_every_message_before_compaction),
    ("the_last_message_id_skips_what_compaction_removed", the_last_message_id_skips_what_compaction_removed),
    (
        "the_last_message_id_skips_what_compaction_removed_from_batches",
        the_last_message_id_skips_what_compaction_removed_from_batches,
    ),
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
