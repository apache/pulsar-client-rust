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

//! Integration tests against a real broker, which the harness starts in Docker (`env.rs`), beside the Java v4 client of
//! the broker's image: what the Rust producer stores, the Java consumer reads; keys go to the partitions the Java
//! producer sends them to; and message ids pass between the two as bytes (docs/9-classic-api.md §9). CI runs them
//! against a broker of each supported release line (docs/9-classic-api.md §8), with `PULSAR_IMAGE`.
//!
//! `cargo test` skips this target; run it with `cargo test -p apache-pulsar-classic --test integration`. The broker
//! starts before the first test, serves them all, and is removed when the run ends. On a failure, the last lines of
//! its log are printed.

mod env;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use apache_pulsar_classic::{
    CompressionType, HashingScheme, MessageId, MessageRoutingMode, PulsarClient, Schema, blocking,
};
use env::{Env, Read};
use futures::executor::block_on;
use futures::future::join_all;
use libtest_mimic::{Arguments, Trial};

/// A test's name, and the test.
type Test = (&'static str, fn(&Env));

const TESTS: &[Test] = &[
    ("a_java_consumer_reads_what_was_produced", a_java_consumer_reads_what_was_produced),
    ("a_java_consumer_reads_compressed_batches", a_java_consumer_reads_compressed_batches),
    ("keys_go_to_the_partitions_javas_producer_picks", keys_go_to_the_partitions_javas_producer_picks),
    ("message_ids_round_trip_with_java", message_ids_round_trip_with_java),
    ("the_producer_follows_partitions_added_later", the_producer_follows_partitions_added_later),
    ("a_non_persistent_topic_takes_messages", a_non_persistent_topic_takes_messages),
];

fn main() {
    let args = Arguments::from_args();
    // Listing the tests needs no environment.
    let env = (!args.list).then(|| Arc::new(Env::start()));
    let trials = TESTS.iter().map(|&(name, test)| {
        let env = env.clone();
        Trial::test(name, move || {
            test(env.as_deref().expect("the environment is started unless listing"));
            Ok(())
        })
    });
    let conclusion = libtest_mimic::run(&args, trials.collect());
    if conclusion.has_failed()
        && let Some(env) = &env
    {
        env.print_logs();
    }
    // Remove the container before exiting: `exit` runs no destructors.
    drop(env);
    std::process::exit(if conclusion.has_failed() { 101 } else { 0 });
}

/// A name of its own for each test and run.
fn unique(name: &str) -> String {
    use std::hash::{BuildHasher, RandomState};
    format!("{name}-{:x}", RandomState::new().hash_one(Instant::now()) & 0xff_ffff)
}

/// A `persistent://public/default` topic of its own, with `partitions` partitions, or, for 0, one that the first
/// producer creates.
fn topic(env: &Env, name: &str, partitions: u32) -> String {
    let topic = format!("persistent://public/default/{}", unique(name));
    if partitions > 0 {
        env.admin(&["topics", "create-partitioned-topic", "-p", &partitions.to_string(), &topic]);
    }
    topic
}

async fn client() -> PulsarClient {
    let builder = PulsarClient::builder().service_url(env::BROKER_URL).operation_timeout(Duration::from_secs(20));
    builder.build().await.unwrap()
}

/// The partition of an id: -1 for none.
fn partition(id: &MessageId) -> i32 {
    partition_in(&id.to_string())
}

/// The partition in an id's text, `ledger:entry:partition[:index]`, as both clients print it.
fn partition_in(text: &str) -> i32 {
    text.split(':').nth(2).unwrap_or_else(|| panic!("no partition in {text}")).parse().unwrap()
}

/// The index in its batch of a message, from its id's text.
fn batch_index(id: &MessageId) -> Option<i32> {
    id.to_string().split(':').nth(3).map(|index| index.parse().unwrap())
}

/// The partition a message was read from, from its topic's name: -1 for a topic that isn't partitioned.
fn read_from(message: &Read) -> i32 {
    message.topic.rsplit_once("-partition-").map_or(-1, |(_, partition)| partition.parse().unwrap())
}

/// A message the Rust producer sent.
struct Sent {
    id: MessageId,
    key: Option<String>,
    value: Vec<u8>,
    event_time: u64,
    sequence_id: u64,
}

/// What the Rust producer sends, to a topic partitioned or not, a Java v4 consumer reads: the values, the keys, the
/// properties, the event times, the sequence ids and the producer's name, each at the id of the producer's receipt,
/// in Java's bytes and Java's text, and from the partition the receipt names.
fn a_java_consumer_reads_what_was_produced(env: &Env) {
    for partitions in [0, 3] {
        let topic = topic(env, "plain", partitions);
        let (producer_name, sent) = block_on(async {
            let client = client().await;
            let create = client.new_producer(Schema::bytes()).topic(&topic).enable_batching(false).create();
            let producer = create.await.unwrap();
            let mut sent = Vec::new();
            for i in 0..12 {
                let key = (i % 3 != 0).then(|| format!("key-{i}"));
                let value = format!("value-{i}").into_bytes();
                let (event_time, sequence_id) = (1_700_000_000_000 + i, 100 + i);
                let mut message = producer
                    .new_message()
                    .value(value.clone())
                    .property("index", i.to_string())
                    .property("ключ", "значение")
                    .event_time(UNIX_EPOCH + Duration::from_millis(event_time))
                    .sequence_id(sequence_id);
                if let Some(key) = &key {
                    message = message.key(key);
                }
                let id = message.send().await.unwrap();
                sent.push(Sent { id, key, value, event_time, sequence_id });
            }
            let name = producer.producer_name().to_string();
            client.close().await.unwrap();
            (name, sent)
        });
        let read = env.consume(&topic, sent.len());
        let mut ids = BTreeSet::new();
        for message in &read {
            let sent = sent.iter().find(|sent| sent.id.to_bytes() == message.id);
            let sent = sent.unwrap_or_else(|| panic!("{topic}: Java read {message:?}, at no receipt's id"));
            assert!(ids.insert(sent.id.clone()), "{topic}: Java read {} twice", sent.id);
            assert_eq!(MessageId::from_bytes(&message.id).unwrap(), sent.id);
            assert_eq!(message.id_text, sent.id.to_string());
            assert_eq!(read_from(message), partition(&sent.id), "{topic}: {}", sent.id);
            assert_eq!(message.key, sent.key);
            assert_eq!(message.value, sent.value);
            assert_eq!(message.event_time, sent.event_time);
            assert_eq!(message.sequence_id, sent.sequence_id as i64);
            assert_eq!(message.producer, producer_name);
            let index = (sent.sequence_id - 100).to_string();
            let properties = BTreeMap::from([("index".into(), index), ("ключ".into(), "значение".into())]);
            assert_eq!(message.properties, properties);
        }
        assert_eq!(ids.len(), sent.len(), "{topic}");
    }
}

/// Batches, with each codec: a Java v4 consumer reads every message at the id of the producer's receipt, its index in
/// its batch included, and the broker stores them compressed.
fn a_java_consumer_reads_compressed_batches(env: &Env) {
    use CompressionType::{Lz4, None, Snappy, Zlib, Zstd};
    for codec in [None, Lz4, Zlib, Zstd, Snappy] {
        let topic = topic(env, &format!("batches-{codec:?}").to_lowercase(), 0);
        let values: Vec<Vec<u8>> = (0..100).map(|i| format!("{i:03}-{}", "x".repeat(1024)).into_bytes()).collect();
        let ids: Vec<MessageId> = block_on(async {
            let client = client().await;
            let producer = client.new_producer(Schema::bytes()).topic(&topic).compression_type(codec).create();
            let producer = producer.await.unwrap();
            let ids = join_all(values.iter().map(|value| producer.send(value.clone()))).await;
            client.close().await.unwrap();
            ids.into_iter().map(Result::unwrap).collect()
        });
        assert!(ids.iter().any(|id| batch_index(id).is_some()), "{codec:?}: no batch in {ids:?}");
        let read = env.consume(&topic, values.len());
        assert_eq!(read.len(), values.len());
        for message in &read {
            let sent = ids.iter().position(|id| id.to_bytes() == message.id);
            let sent = sent.unwrap_or_else(|| panic!("{codec:?}: Java read {}, at no receipt's id", message.id_text));
            assert_eq!(message.id_text, ids[sent].to_string());
            assert_eq!(message.value, values[sent], "{codec:?}");
        }
        // Without a codec, the broker stores all 100 KiB, which shows that it counts what it stores.
        let stored = env.stats(&topic)["storageSize"].as_u64().unwrap();
        if codec == None {
            assert!(stored >= 100 * 1024, "{stored} bytes stored for 100 KiB of messages, uncompressed");
        } else {
            assert!(stored < 100 * 1024 / 4, "{codec:?}: {stored} bytes stored for 100 KiB of messages");
        }
    }
}

/// Keys go to the partitions Java v4's producer sends them to, with either hashing scheme, whether the Rust producer
/// routes the messages without a key round robin or to a single partition, keys outside ASCII included. The Java
/// consumer reads every message, Java's and Rust's, from its key's partition.
fn keys_go_to_the_partitions_javas_producer_picks(env: &Env) {
    let mut keys: Vec<String> = (0..40).map(|i| format!("key-{i}")).collect();
    keys.extend(["ключ", "鍵", "🔑 key", "a\u{0}b"].map(String::from));
    keys.push("long".repeat(64));
    let schemes =
        [(HashingScheme::JavaStringHash, "JavaStringHash"), (HashingScheme::Murmur3_32Hash, "Murmur3_32Hash")];
    for (scheme, java_scheme) in schemes {
        let topic = topic(env, "keys", 5);
        let routed = env.route(&topic, java_scheme, &keys);
        let expected: BTreeMap<String, i32> =
            routed.into_iter().map(|routed| (routed.key, partition_in(&routed.id_text))).collect();
        assert_eq!(expected.len(), keys.len());
        // Every partition takes keys, so that the check means something.
        assert_eq!(expected.values().collect::<BTreeSet<_>>().len(), 5, "{java_scheme}: {expected:?}");
        for mode in [MessageRoutingMode::RoundRobinPartition, MessageRoutingMode::SinglePartition] {
            let routed = block_on(async {
                let client = client().await;
                let producer = client.new_producer(Schema::bytes()).topic(&topic);
                let producer = producer.hashing_scheme(scheme).message_routing_mode(mode).create().await.unwrap();
                let mut routed = BTreeMap::new();
                for key in &keys {
                    let message = producer.new_message().key(key).value(format!("rust-{key}").into_bytes());
                    routed.insert(key.clone(), partition(&message.send().await.unwrap()));
                }
                client.close().await.unwrap();
                routed
            });
            assert_eq!(routed, expected, "{java_scheme}, {mode:?}");
        }
        let read = env.consume(&topic, 3 * keys.len());
        for message in &read {
            let key = message.key.as_ref().expect("every message has a key");
            assert_eq!(read_from(message), expected[key], "{java_scheme}: {key:?}");
        }
    }
}

/// Message ids pass between the clients as bytes. Java restores the ids of the Rust producer's receipts, for a message
/// alone, in a batch and on a partition, and the earliest and latest positions; it writes them back to the same bytes,
/// and prints them as Rust does. Rust does the same with the Java producer's receipts.
fn message_ids_round_trip_with_java(env: &Env) {
    let plain = topic(env, "ids", 0);
    let partitioned = topic(env, "ids", 2);
    let mut ids = block_on(async {
        let client = client().await;
        let alone = client.new_producer(Schema::bytes()).topic(&plain).enable_batching(false).create().await.unwrap();
        // Two messages to a batch, which waits for them.
        let batched = client.new_producer(Schema::bytes()).topic(&plain).batching_max_messages(2);
        let batched = batched.batching_max_publish_delay(Duration::from_secs(1)).create().await.unwrap();
        let keyed = client.new_producer(Schema::bytes()).topic(&partitioned).enable_batching(false).create();
        let keyed = keyed.await.unwrap();
        let mut ids = vec![alone.send(b"alone".to_vec()).await.unwrap()];
        let pair = join_all([batched.send(b"first".to_vec()), batched.send(b"second".to_vec())]).await;
        ids.extend(pair.into_iter().map(Result::unwrap));
        ids.push(keyed.new_message().key("k").value(b"keyed".to_vec()).send().await.unwrap());
        client.close().await.unwrap();
        ids
    });
    assert_eq!((batch_index(&ids[1]), batch_index(&ids[2])), (Some(0), Some(1)), "{ids:?}");
    assert!(partition(&ids[3]) >= 0, "{ids:?}");
    ids.extend([MessageId::earliest(), MessageId::latest()]);
    let restored = env.ids(&ids.iter().map(MessageId::to_bytes).collect::<Vec<_>>());
    assert_eq!(restored.len(), ids.len());
    for (id, (bytes, text)) in ids.iter().zip(&restored) {
        assert_eq!(*bytes, id.to_bytes(), "{id}");
        assert_eq!(*text, id.to_string());
    }
    for routed in env.route(&partitioned, "JavaStringHash", &["k".into(), "l".into()]) {
        let id = MessageId::from_bytes(&routed.id).unwrap();
        assert_eq!(id.to_bytes(), routed.id, "{}", routed.id_text);
        assert_eq!(id.to_string(), routed.id_text);
    }
}

/// Partitions added with `pulsar-admin topics update-partitioned-topic` take messages once the producer has looked
/// the count up again, and the Java consumer reads them there.
fn the_producer_follows_partitions_added_later(env: &Env) {
    let topic = topic(env, "grown", 2);
    let sent = block_on(async {
        let client = client().await;
        let producer = client.new_producer(Schema::bytes()).topic(&topic).enable_batching(false);
        let producer = producer.auto_update_partitions_interval(Duration::from_secs(1)).create().await.unwrap();
        let mut partitions = BTreeSet::new();
        for _ in 0..4 {
            partitions.insert(partition(&producer.send(b"before".to_vec()).await.unwrap()));
        }
        assert_eq!(partitions, BTreeSet::from([0, 1]));
        env.admin(&["topics", "update-partitioned-topic", "-p", "4", &topic]);
        let mut sent = 4;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !(partitions.contains(&2) && partitions.contains(&3)) {
            assert!(Instant::now() < deadline, "no message went to the partitions added: {partitions:?}");
            partitions.insert(partition(&producer.send(b"after".to_vec()).await.unwrap()));
            sent += 1;
            std::thread::sleep(Duration::from_millis(50));
        }
        client.close().await.unwrap();
        sent
    });
    let read = env.consume(&topic, sent);
    assert_eq!(read.iter().map(read_from).collect::<BTreeSet<_>>(), BTreeSet::from([0, 1, 2, 3]));
}

/// On a non-persistent topic, a Java v4 consumer subscribed first gets what the Rust producer sends, here through the
/// blocking API.
fn a_non_persistent_topic_takes_messages(env: &Env) {
    let topic = format!("non-persistent://public/default/{}", unique("transient"));
    let consumer = env.consume_later(&topic, 10);
    let client = blocking::PulsarClient::builder().service_url(env::BROKER_URL).build().unwrap();
    let producer = client.new_producer(Schema::bytes()).topic(&topic).enable_batching(false).create().unwrap();
    let sent: Vec<Vec<u8>> = (0..10).map(|i| format!("transient-{i}").into_bytes()).collect();
    for value in &sent {
        producer.send(value.clone()).unwrap();
    }
    client.close().unwrap();
    let read: Vec<Vec<u8>> = env.read(consumer).into_iter().map(|message| message.value).collect();
    assert_eq!(read, sent);
}
