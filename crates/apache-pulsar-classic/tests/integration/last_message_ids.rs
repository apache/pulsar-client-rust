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

//! The last message ids against real brokers: Java's `TopicReaderTest`, and Go's consumer tests. `compaction.rs` has
//! those of compacted topics.

use super::*;
use apache_pulsar_classic::SubscriptionType::Shared;

pub(super) const TESTS: &[Test] = &[
    ("the_last_message_id_is_the_last_messages", the_last_message_id_is_the_last_messages),
    ("each_partition_has_its_last_message_id", each_partition_has_its_last_message_id),
    ("a_non_persistent_topic_has_no_last_message_id", a_non_persistent_topic_has_no_last_message_id),
];

fn topics(ids: &[MessageId]) -> Vec<&str> {
    ids.iter().map(|id| id.topic().expect("a last message id names its topic")).collect()
}

/// Go `TestConsumerGetLastMessageIDs`, and what Java `TopicReaderTest.testHasMessageAvailable` checks of a last message
/// id: it is the id of the last message, sent alone by a producer that batches, in a batch, or by one that doesn't
/// batch, as the producer's receipt and the message received have it, and it names the topic. While there is no
/// message, it is the earliest position.
fn the_last_message_id_is_the_last_messages(env: &Env) {
    let topic = topic(env, "last-id", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_type(Shared).subscribe().await.unwrap();
        let last = async || {
            let ids = consumer.last_message_ids().await.unwrap();
            assert_eq!(topics(&ids), [topic.as_str()]);
            ids[0].clone()
        };
        assert_eq!(last().await, MessageId::earliest());
        let batching = client.new_producer(Schema::string()).topic(&topic).create().await.unwrap();
        let alone = batching.send("msg".into()).await.unwrap();
        assert_eq!(last().await, alone);
        let batch = send_batch(&client, &topic, &numbered(0..10)).await;
        assert_eq!((last().await, batch_index(&batch[9])), (batch[9].clone(), Some(9)));
        let unbatched = send_each(&producer(&client, &topic).await, &numbered(10..20)).await;
        assert_eq!(last().await, unbatched[9]);
        assert_eq!(receive_messages(&consumer, 21).await[20].id(), &unbatched[9]);
        client.close().await.unwrap();
    });
}

/// Go `TestPartitionConsumerGetLastMessageIDs`: on a partitioned topic, each partition has its last message id, in
/// their order, which names it. That of a partition without messages is the position before its first one: a seek there
/// moves that partition alone.
fn each_partition_has_its_last_message_id(env: &Env) {
    let topic = topic(env, "last-ids", 3);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscription_type(Shared).subscribe().await.unwrap();
        let empty = consumer.last_message_ids().await.unwrap();
        assert_eq!(empty.iter().map(MessageId::to_string).collect::<Vec<_>>(), ["-1:-1:0", "-1:-1:1", "-1:-1:2"]);
        assert_eq!(topics(&empty), partitions(&topic, 3));

        // Round robin, a message at a time.
        let sent = send_each(&producer(&client, &topic).await, &numbered(0..30)).await;
        let mut expected = sent[27..].to_vec();
        expected.sort_by_key(partition);
        let last = consumer.last_message_ids().await.unwrap();
        assert_eq!(last, expected);
        assert!(last.iter().all(|id| entry(id).ends_with(":9")), "{last:?}");
        assert_eq!(topics(&last), partitions(&topic, 3));

        receive_messages(&consumer, 30).await;
        consumer.seek(&empty[1]).await.unwrap();
        let again = receive_messages(&consumer, 10).await;
        assert!(again.iter().all(|message| partition(message.id()) == 1), "{again:?}");
        assert_quiet(&consumer, Duration::from_millis(500)).await;
        client.close().await.unwrap();
    });
}

/// A non-persistent topic keeps no message: the broker refuses to name the last one.
fn a_non_persistent_topic_has_no_last_message_id(_env: &Env) {
    let topic = format!("non-persistent://public/default/{}", unique("no-last-id"));
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscribe().await.unwrap();
        let error = consumer.last_message_ids().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Other, "{error}");
        client.close().await.unwrap();
    });
}
