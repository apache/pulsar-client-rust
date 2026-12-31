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
//! producer sends them to; and message ids pass between the two as bytes (docs/9-classic-api.md §9). And the broker
//! treats the Rust consumer as the simulated broker of `apache-pulsar-testkit`, which the crate's own tests run
//! against, does: Failover's pick, `Key_Shared`'s keys, the redeliveries, the batch acks and the seeks. The modules
//! port Java's and Go's consumer, reader and producer tests by area (tests/PORTING-classic.md §4b, §5a, §5b, and
//! steps 4 and 5). CI runs them against a broker of each supported release line (docs/9-classic-api.md §8), with
//! `PULSAR_IMAGE`.
//!
//! `cargo test` skips this target; run it with `cargo test -p apache-pulsar-classic --test integration`. The broker
//! starts before the first test, serves them all, and is removed when the run ends. On a failure, the last lines of
//! its log are printed.

mod acks;
mod compaction;
mod connections;
mod env;
mod key_shared;
mod last_message_ids;
mod partitioned;
mod pattern;
mod producers;
mod reader;
mod reader_topics;
mod redelivery;
mod seek;
mod several_topics;
mod subscriptions;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use apache_pulsar_classic::{
    CompressionType, Consumer, ConsumerBuilder, ConsumerEventListener, ErrorKind, HashingScheme, Message, MessageId,
    MessageRoutingMode, Producer, PulsarClient, Schema, SubscriptionType, blocking,
};
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_testkit::scalable::World;
use apache_pulsar_testkit::server::WorldServer;
use env::{Env, Read};
use futures::executor::block_on;
use futures::future::join_all;
use libtest_mimic::{Arguments, Completion, Trial};

/// A test's name, and the test.
type Test = (&'static str, fn(&Env));

const TESTS: &[Test] = &[
    ("a_java_consumer_reads_what_was_produced", a_java_consumer_reads_what_was_produced),
    ("a_java_consumer_reads_compressed_batches", a_java_consumer_reads_compressed_batches),
    ("keys_go_to_the_partitions_javas_producer_picks", keys_go_to_the_partitions_javas_producer_picks),
    ("message_ids_round_trip_with_java", message_ids_round_trip_with_java),
    ("the_producer_follows_partitions_added_later", the_producer_follows_partitions_added_later),
    ("a_non_persistent_topic_takes_messages", a_non_persistent_topic_takes_messages),
    ("failover_hands_over_as_the_simulated_broker_does", failover_hands_over_as_the_simulated_broker_does),
    ("key_shared_keeps_each_key_on_one_consumer", key_shared_keeps_each_key_on_one_consumer),
    ("the_ack_timeout_redelivers_everything_on_exclusive", the_ack_timeout_redelivers_everything_on_exclusive),
    ("a_batch_comes_again_unless_all_its_messages_were_acked", a_batch_comes_again_unless_all_its_messages_were_acked),
    ("a_seek_moves_the_subscription_by_id_and_by_time", a_seek_moves_the_subscription_by_id_and_by_time),
];

fn main() {
    let args = Arguments::from_args();
    // Listing the tests needs no environment.
    let env = (!args.list).then(|| Arc::new(Env::start()));
    let modules = [
        subscriptions::TESTS,
        key_shared::TESTS,
        seek::TESTS,
        acks::TESTS,
        redelivery::TESTS,
        compaction::TESTS,
        partitioned::TESTS,
        last_message_ids::TESTS,
        several_topics::TESTS,
        pattern::TESTS,
        reader::TESTS,
        reader_topics::TESTS,
        producers::TESTS,
        connections::TESTS,
    ];
    let tests = TESTS.iter().chain(modules.into_iter().flatten()).map(|&(name, test)| {
        let env = env.clone();
        Trial::test(name, move || {
            test(env.as_deref().expect("the environment is started unless listing"));
            Ok(())
        })
    });
    // Ignored on a broker that doesn't keep the acks of a batch's messages, as 4.0's doesn't by default.
    let with_batch_acks = acks::ON_BROKERS_KEEPING_BATCH_ACKS.iter().map(|&(name, test)| {
        let env = env.clone();
        Trial::ignorable_test(name, move || {
            let env = env.as_deref().expect("the environment is started unless listing");
            if !env.acks_batch_indexes() {
                return Ok(Completion::ignored_with("the broker doesn't keep the acks of a batch's messages"));
            }
            test(env);
            Ok(Completion::Completed)
        })
    });
    let conclusion = libtest_mimic::run(&args, tests.chain(with_batch_acks).collect());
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

/// The topics that hold the messages of `topic`, of `count` partitions: its partitions, or itself for none.
fn partitions(topic: &str, count: u32) -> Vec<String> {
    if count == 0 {
        return vec![topic.to_string()];
    }
    (0..count).map(|partition| format!("{topic}-partition-{partition}")).collect()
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

/// The ledger and the entry of a message, as `ledger:entry`, as the broker's internal stats write a position.
fn entry(id: &MessageId) -> String {
    let text = id.to_string();
    let mut fields = text.split(':');
    format!("{}:{}", fields.next().unwrap(), fields.next().unwrap())
}

/// Sends `values` to `topic` as one batch, of two messages at least, and returns their ids.
async fn send_batch(client: &PulsarClient, topic: &str, values: &[String]) -> Vec<MessageId> {
    let producer = client.new_producer(Schema::string()).topic(topic).batching_max_messages(values.len());
    let producer = producer.batching_max_publish_delay(Duration::from_secs(3600)).create().await.unwrap();
    let ids = join_all(values.iter().map(|value| producer.send(value.clone()))).await;
    let ids: Vec<MessageId> = ids.into_iter().map(Result::unwrap).collect();
    let one = ids.iter().all(|id| batch_index(id).is_some() && entry(id) == entry(&ids[0]));
    assert!(one, "not one batch: {ids:?}");
    ids
}

/// The partition a message was read from, from its topic's name: -1 for a topic that isn't partitioned.
fn read_from(message: &Read) -> i32 {
    partition_named(&message.topic)
}

/// The index of the partition that `topic` names: -1 for a topic that isn't partitioned.
fn partition_named(topic: &str) -> i32 {
    topic.rsplit_once("-partition-").map_or(-1, |(_, partition)| partition.parse().unwrap())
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

/// The subscription of the consumer tests.
const SUBSCRIPTION: &str = "sub";

/// A string consumer of `topic`'s [`SUBSCRIPTION`], Exclusive and from the latest message, as by default.
fn consumer(client: &PulsarClient, topic: &str) -> ConsumerBuilder<String> {
    client.new_consumer(Schema::string()).topic(topic).subscription_name(SUBSCRIPTION)
}

/// A string producer of `topic` that sends each message as an entry of its own.
async fn producer(client: &PulsarClient, topic: &str) -> Producer<String> {
    client.new_producer(Schema::string()).topic(topic).enable_batching(false).create().await.unwrap()
}

/// `my-message-i`, for each `i` of `range`, as Java's tests name their messages.
fn numbered(range: Range<usize>) -> Vec<String> {
    range.map(|i| format!("my-message-{i}")).collect()
}

/// The `i` of a message `my-message-i`, as [`numbered`] names them, or `java-i`, as [`Env::produce`] does.
fn index(value: &str) -> usize {
    let i = value.strip_prefix("my-message-").or_else(|| value.strip_prefix("java-"));
    i.and_then(|i| i.parse().ok()).unwrap_or_else(|| panic!("not a numbered message: {value}"))
}

/// Sends `values`, one after the other, and returns their ids.
async fn send_each(producer: &Producer<String>, values: &[String]) -> Vec<MessageId> {
    let mut ids = Vec::new();
    for value in values {
        ids.push(producer.send(value.clone()).await.unwrap());
    }
    ids
}

/// The next message, which comes within 30 seconds.
async fn next(consumer: &Consumer<String>) -> Message<String> {
    let message = consumer.receive_timeout(Duration::from_secs(30)).await.unwrap();
    message.expect("a message within 30 seconds")
}

/// The next `count` messages.
async fn receive_messages(consumer: &Consumer<String>, count: usize) -> Vec<Message<String>> {
    let mut messages = Vec::new();
    for _ in 0..count {
        messages.push(next(consumer).await);
    }
    messages
}

fn values(messages: &[Message<String>]) -> Vec<String> {
    messages.iter().map(|message| message.value().unwrap()).collect()
}

/// Checks that `consumer` gets no message within `time`.
async fn assert_quiet(consumer: &Consumer<String>, time: Duration) {
    let message = consumer.receive_timeout(time).await.unwrap();
    assert!(message.is_none(), "{message:?} came");
}

/// Probes until `done` holds, for up to 30 seconds, and returns the last probe.
fn wait_for<T: Debug>(what: &str, probe: impl Fn() -> T, done: impl Fn(&T) -> bool) -> T {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let probed = probe();
        if done(&probed) {
            return probed;
        }
        assert!(Instant::now() < deadline, "{what}: still {probed:?} after 30 seconds");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The entries that [`SUBSCRIPTION`] of `topic` has not acknowledged, as the broker counts them.
fn backlog(env: &Env, topic: &str) -> u64 {
    let stats = env.stats(topic);
    let backlog = stats["subscriptions"][SUBSCRIPTION]["msgBacklog"].as_u64();
    backlog.unwrap_or_else(|| panic!("no backlog of {SUBSCRIPTION} in {stats}"))
}

/// Waits for the acks to reach the broker, until [`SUBSCRIPTION`] of `topic` has `expected` entries to acknowledge.
fn wait_for_backlog(env: &Env, topic: &str, expected: u64) {
    wait_for(&format!("the backlog of {topic}"), || backlog(env, topic), |backlog| *backlog == expected);
}

/// The stats of each consumer of [`SUBSCRIPTION`] of `topic`, from [`Env::stats`], by the consumer's name.
fn consumer_stats(env: &Env, topic: &str) -> BTreeMap<String, serde_json::Value> {
    let stats = env.stats(topic);
    let consumers = stats["subscriptions"][SUBSCRIPTION]["consumers"].as_array().cloned().unwrap_or_default();
    let named =
        consumers.into_iter().map(|consumer| (consumer["consumerName"].as_str().unwrap().to_string(), consumer));
    named.collect()
}

/// A number of the stats of consumer `name` of [`SUBSCRIPTION`] of `topic`, as `unackedMessages`: none while the broker
/// doesn't list the consumer.
fn consumer_stat(env: &Env, topic: &str, name: &str, stat: &str) -> Option<i64> {
    consumer_stats(env, topic).get(name).and_then(|stats| stats[stat].as_i64())
}

/// The consumers of [`SUBSCRIPTION`] of `topic`, as the broker counts them.
fn consumer_count(env: &Env, topic: &str) -> usize {
    env.stats(topic)["subscriptions"][SUBSCRIPTION]["consumers"].as_array().map_or(0, Vec::len)
}

/// What a consumer's listener heard: whether it became the active consumer, and of which topic, each time.
#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<(bool, String)>>>);

impl Events {
    fn hear(&self, active: bool, topic: &str, partition: i32) {
        assert_eq!(partition, partition_named(topic), "the news is of {topic}");
        self.0.lock().unwrap().push((active, topic.to_string()));
    }

    /// The last news, with the partition's index.
    fn last(&self) -> Option<(bool, i32)> {
        self.0.lock().unwrap().last().map(|(active, topic)| (*active, partition_named(topic)))
    }

    fn take(&self) -> Vec<(bool, String)> {
        std::mem::take(&mut self.0.lock().unwrap())
    }

    /// The topics where the consumer is active, as the last news of each said.
    fn active_topics(&self) -> BTreeSet<String> {
        let latest: BTreeMap<String, bool> =
            self.0.lock().unwrap().iter().map(|(active, topic)| (topic.clone(), *active)).collect();
        latest.into_iter().filter_map(|(topic, active)| active.then_some(topic)).collect()
    }

    /// As [`Events::active_topics`], the indexes of the partitions of one topic.
    fn active_on(&self) -> BTreeSet<i32> {
        self.active_topics().iter().map(|topic| partition_named(topic)).collect()
    }
}

impl ConsumerEventListener for Events {
    fn became_active(&mut self, topic: &str, partition: i32) {
        self.hear(true, topic, partition);
    }

    fn became_inactive(&mut self, topic: &str, partition: i32) {
        self.hear(false, topic, partition);
    }
}

/// Failover consumers `c1` and `c2` of `topic`, each with a listener, once one has heard that it is the active
/// consumer and the other that it isn't: the active one first. A stock broker tells them a second after it picks.
async fn failover_pair(client: &PulsarClient, topic: &str) -> [(Consumer<String>, Events); 2] {
    let subscribe = async |name: &str| {
        let events = Events::default();
        let failover = consumer(client, topic).subscription_type(SubscriptionType::Failover).consumer_name(name);
        (failover.consumer_event_listener(events.clone()).subscribe().await.unwrap(), events)
    };
    let (c1, c2) = (subscribe("c1").await, subscribe("c2").await);
    let heard = wait_for(
        "one consumer active and the other not",
        || [c1.1.last(), c2.1.last()],
        |heard| matches!(heard, [Some((true, -1)), Some((false, -1))] | [Some((false, -1)), Some((true, -1))]),
    );
    if heard[0] == Some((true, -1)) { [c1, c2] } else { [c2, c1] }
}

/// The consumer of [`failover_pair`] that the simulated broker of `apache-pulsar-testkit` makes active on `topic`. It
/// serves the topic on this thread, while the consumers subscribe on another.
fn simulated_pick(topic: &str) -> String {
    let rt = compio::runtime::Runtime::new().unwrap();
    let mut world = World::default();
    world.create_legacy_topic(topic, 0);
    let server = rt.block_on(WorldServer::start(world));
    let url = server.url();
    std::thread::scope(|scope| {
        let pick = scope.spawn(|| {
            block_on(async {
                let client = PulsarClient::builder().service_url(url).build().await.unwrap();
                let [(active, _), _] = failover_pair(&client, topic).await;
                let name = active.consumer_name().to_string();
                client.close().await.unwrap();
                name
            })
        });
        rt.block_on(async {
            while !pick.is_finished() {
                compio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        pick.join().unwrap()
    })
}

/// Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition`: of two Failover consumers, the broker
/// makes active the one the simulated broker does, and tells each whether it is the active one; only that one
/// receives. When it closes, the other hears that it is active now, and gets what the first didn't acknowledge, then
/// the rest, in order. A closed consumer can't unsubscribe; the last one can, which removes the subscription.
fn failover_hands_over_as_the_simulated_broker_does(env: &Env) {
    let topic = topic(env, "failover", 0);
    let picked = simulated_pick(&topic);
    block_on(async {
        let client = client().await;
        let [(first, first_events), (second, second_events)] = failover_pair(&client, &topic).await;
        assert_eq!(first.consumer_name(), picked, "{topic}");
        first_events.take();
        second_events.take();
        let producer = producer(&client, &topic).await;
        send_each(&producer, &numbered(0..20)).await;
        assert_quiet(&second, Duration::from_millis(100)).await;
        for value in numbered(0..20) {
            let message = next(&first).await;
            assert_eq!(message.value().unwrap(), value);
            first.acknowledge(message.id()).await.unwrap();
        }
        wait_for_backlog(env, &topic, 0);

        send_each(&producer, &numbered(0..20)).await;
        for (i, value) in numbered(0..10).into_iter().enumerate() {
            let message = next(&first).await;
            assert_eq!(message.value().unwrap(), value);
            if i < 5 {
                first.acknowledge(message.id()).await.unwrap();
            }
        }
        // A broker that hands over while it still writes to the consumer that goes can start its next read, for the
        // new one, before the delayed rewind, from past the end, and wait there for a message that doesn't come.
        // Neither 4.0.14 nor 5.0.1 has apache/pulsar#27093, which fixes that: the consumer goes once the broker has
        // written everything and waits for more.
        let position = |value: &serde_json::Value| {
            let (ledger, entry) = value.as_str().unwrap().split_once(':').unwrap();
            (ledger.parse::<i64>().unwrap(), entry.parse::<i64>().unwrap())
        };
        let written = || {
            let stats = env.internal_stats(&topic);
            let cursor = &stats["cursors"][SUBSCRIPTION];
            cursor["waitingReadOp"] == true
                && position(&cursor["readPosition"]) > position(&stats["lastConfirmedEntry"])
        };
        wait_for("the broker done writing to the first consumer", written, |written| *written);
        first.close().await.unwrap();
        wait_for("the second consumer's news", || second_events.last(), |last| *last == Some((true, -1)));
        assert_eq!(first_events.take(), []);
        for value in numbered(5..20) {
            let message = next(&second).await;
            assert_eq!(message.value().unwrap(), value);
            second.acknowledge(message.id()).await.unwrap();
        }
        assert_quiet(&second, Duration::from_millis(100)).await;
        wait_for_backlog(env, &topic, 0);

        assert_eq!(first.unsubscribe().await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        second.unsubscribe().await.unwrap();
        let stats = env.stats(&topic);
        assert!(stats["subscriptions"].get(SUBSCRIPTION).is_none(), "{stats}");
        client.close().await.unwrap();
    });
}

/// The messages that `consumers` get, each with its consumer's index, until they got `count` of them, within 30
/// seconds.
async fn receive_from(consumers: &[Consumer<String>], count: usize) -> Vec<(usize, Message<String>)> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut received = Vec::new();
    while received.len() < count {
        assert!(Instant::now() < deadline, "{} messages of {count} within 30 seconds", received.len());
        for (at, consumer) in consumers.iter().enumerate() {
            while let Some(message) = consumer.receive_timeout(Duration::from_millis(10)).await.unwrap() {
                received.push((at, message));
            }
        }
    }
    received
}

/// Java `KeySharedSubscriptionTest.testSendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`: the consumers of
/// an auto-split `Key_Shared` subscription get each message once, all those of a key going to the same consumer. The
/// stock brokers place each consumer at points of a ring, where the simulated one splits the hashes evenly, so the
/// test doesn't check which consumer gets a key, nor how many each gets.
fn key_shared_keeps_each_key_on_one_consumer(env: &Env) {
    let topic = topic(env, "key-shared", 0);
    block_on(async {
        let client = client().await;
        let mut consumers = Vec::new();
        for _ in 0..3 {
            consumers.push(consumer(&client, &topic).subscription_type(SubscriptionType::KeyShared).subscribe().await);
        }
        let consumers: Vec<Consumer<String>> = consumers.into_iter().map(Result::unwrap).collect();
        let producer = producer(&client, &topic).await;
        for (i, value) in numbered(0..300).into_iter().enumerate() {
            producer.new_message().key(format!("key-{}", i % 100)).value(value).send().await.unwrap();
        }
        let mut by_key: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        let mut received = BTreeSet::new();
        for (at, message) in receive_from(&consumers, 300).await {
            consumers[at].acknowledge(message.id()).await.unwrap();
            by_key.entry(message.key().unwrap().to_string()).or_default().insert(at);
            assert!(received.insert(message.value().unwrap()), "{message:?} came twice");
        }
        assert_eq!(received, numbered(0..300).into_iter().collect());
        let shared: Vec<_> = by_key.iter().filter(|(_, consumers)| consumers.len() > 1).collect();
        assert!(shared.is_empty(), "keys on more than one consumer: {shared:?}");
        // Every consumer gets keys, so that the check means something.
        assert_eq!(by_key.values().flatten().collect::<BTreeSet<_>>().len(), 3, "{by_key:?}");
        client.close().await.unwrap();
    });
}

/// Java `PerMessageUnAcknowledgedRedeliveryTest.testExclusiveAckedNormalTopic`, shortened: on an Exclusive
/// subscription, once a message isn't acknowledged within the ack timeout, every message not acknowledged comes again,
/// in order, the ones still queued behind it too, but not one acknowledged.
fn the_ack_timeout_redelivers_everything_on_exclusive(env: &Env) {
    let topic = topic(env, "ack-timeout", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).ack_timeout(Duration::from_secs(1));
        let consumer = consumer.ack_timeout_tick_time(Duration::from_millis(100)).subscribe().await.unwrap();
        let producer = producer(&client, &topic).await;
        send_each(&producer, &numbered(0..10)).await;
        let received = receive_messages(&consumer, 2).await;
        assert_eq!(values(&received), numbered(0..2));
        consumer.acknowledge(received[1].id()).await.unwrap();
        // The first message times out within 1.1 seconds, while the last eight wait in the receiver queue.
        std::thread::sleep(Duration::from_secs(3));
        let again = receive_messages(&consumer, 9).await;
        let expected: Vec<String> = numbered(0..10).into_iter().filter(|value| value != "my-message-1").collect();
        assert_eq!(values(&again), expected);
        consumer.acknowledge_cumulative(again[8].id()).await.unwrap();
        assert_quiet(&consumer, Duration::from_millis(2500)).await;
        wait_for_backlog(env, &topic, 0);
        client.close().await.unwrap();
    });
}

/// Java `ConsumerRedeliveryTest.testAckNotSent`, with the client's batch-index acks off: once all the messages of a
/// batch are acknowledged, here over two ack groups, the batch doesn't come again on a redelivery, and one of which
/// only some are comes again whole, whether the acks are individual or cumulative.
fn a_batch_comes_again_unless_all_its_messages_were_acked(env: &Env) {
    for cumulative in [false, true] {
        let topic = topic(env, "ack-not-sent", 0);
        block_on(async {
            let client = client().await;
            let consumer = consumer(&client, &topic).enable_batch_index_acknowledgment(false).subscribe().await;
            let consumer = consumer.unwrap();
            let producer = client.new_producer(Schema::string()).topic(&topic).batching_max_messages(5);
            let producer = producer.batching_max_publish_delay(Duration::from_secs(3600)).create().await.unwrap();
            for batch in [0..5, 5..10] {
                let ids = join_all(numbered(batch).into_iter().map(|value| producer.send(value))).await;
                let ids: Vec<MessageId> = ids.into_iter().map(Result::unwrap).collect();
                assert!(ids.iter().all(|id| batch_index(id).is_some()), "a batch: {ids:?}");
            }
            let messages = receive_messages(&consumer, 10).await;
            assert_eq!(values(&messages), numbered(0..10));
            if cumulative {
                // The first batch whole, and the second up to its third message.
                consumer.acknowledge_cumulative(messages[7].id()).await.unwrap();
            } else {
                // The first batch over two ack groups, and three messages of the second.
                for message in &messages[..3] {
                    consumer.acknowledge(message.id()).await.unwrap();
                }
                std::thread::sleep(Duration::from_millis(300));
                for message in &messages[3..8] {
                    consumer.acknowledge(message.id()).await.unwrap();
                }
            }
            consumer.redeliver_unacknowledged_messages().unwrap();
            assert_eq!(values(&receive_messages(&consumer, 5).await), numbered(5..10), "cumulative: {cumulative}");
            assert_quiet(&consumer, Duration::from_secs(2)).await;
            client.close().await.unwrap();
        });
    }
}

/// Java `SubscriptionSeekTest.testSeek` and `testSeekTime`: a seek moves the subscription to the latest message, the
/// earliest, a message's id, an id before the topic's first ledger and one after its last, or a time, as the backlog
/// shows. After a seek to a message's id, the consumer receives the message after it, as Java's does.
fn a_seek_moves_the_subscription_by_id_and_by_time(env: &Env) {
    let topic = topic(env, "seek", 0);
    block_on(async {
        let client = client().await;
        let consumer = consumer(&client, &topic).subscribe().await.unwrap();
        let producer = producer(&client, &topic).await;
        let ids = send_each(&producer, &numbered(0..10)).await;
        // A time after every message's publish time, which the broker compares in milliseconds, keeping those at the
        // time.
        std::thread::sleep(Duration::from_millis(10));
        let sent = SystemTime::now();
        assert_eq!(backlog(env, &topic), 10);
        consumer.seek(&MessageId::latest()).await.unwrap();
        assert_eq!(backlog(env, &topic), 0);
        consumer.seek(&MessageId::earliest()).await.unwrap();
        assert_eq!(backlog(env, &topic), 10);
        consumer.seek(&ids[5]).await.unwrap();
        assert_eq!(backlog(env, &topic), 5);
        assert_eq!(next(&consumer).await.value().unwrap(), "my-message-6");
        // The id of the sixth message, in the ledger before or after its own.
        let in_ledger = |shift: i64| {
            let mut entry = EntryId::from_bytes(&ids[5].to_bytes()).unwrap();
            entry.ledger_id += shift;
            MessageId::from_bytes(&entry.to_bytes()).unwrap()
        };
        consumer.seek(&in_ledger(-1)).await.unwrap();
        assert_eq!(backlog(env, &topic), 10);
        consumer.seek(&in_ledger(1)).await.unwrap();
        assert_eq!(backlog(env, &topic), 0);

        consumer.seek_by_time(sent).await.unwrap();
        assert_eq!(backlog(env, &topic), 0);
        consumer.seek_by_time(sent - Duration::from_secs(100)).await.unwrap();
        assert_eq!(backlog(env, &topic), 10);
        client.close().await.unwrap();
    });
}
