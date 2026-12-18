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
//! `CompactionTest`.

use super::*;

pub(super) const TESTS: &[Test] = &[
    ("a_compacted_read_gets_the_last_message_of_each_key", a_compacted_read_gets_the_last_message_of_each_key),
    ("a_compacted_read_gets_every_message_before_compaction", a_compacted_read_gets_every_message_before_compaction),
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
