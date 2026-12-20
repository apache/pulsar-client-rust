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

//! `Key_Shared` subscriptions against real brokers: Java's `KeySharedSubscriptionTest` and Go's `Key_Shared` tests.
//!
//! The stock brokers place each auto-split consumer at 100 points of a ring, from its name, so which consumer gets a
//! key depends on the names: the tests name their consumers, and read the ranges each got from the topic's stats where
//! they need them.

use std::ops::RangeInclusive;

use super::*;
use apache_pulsar_classic::KeySharedPolicy;
use apache_pulsar_classic::SubscriptionType::KeyShared;
use apache_pulsar_protocol::hash::murmur3_32;

pub(super) const TESTS: &[Test] = &[
    ("sticky_ranges_take_the_keys_whose_hash_they_hold", sticky_ranges_take_the_keys_whose_hash_they_hold),
    ("a_sticky_range_that_overlaps_another_is_refused", a_sticky_range_that_overlaps_another_is_refused),
    ("auto_split_shares_the_keys_and_hands_them_over", auto_split_shares_the_keys_and_hands_them_over),
    ("auto_split_shares_messages_without_a_key", auto_split_shares_messages_without_a_key),
    ("auto_split_goes_by_the_ordering_key", auto_split_goes_by_the_ordering_key),
    ("a_key_shared_consumer_reads_compressed_batches", a_key_shared_consumer_reads_compressed_batches),
    ("consumers_may_share_a_name", consumers_may_share_a_name),
    ("a_consumer_that_joins_waits_for_the_keys_it_takes", a_consumer_that_joins_waits_for_the_keys_it_takes),
    ("a_consumer_that_comes_back_waits_for_its_keys", a_consumer_that_comes_back_waits_for_its_keys),
    ("delayed_messages_come_at_their_time", delayed_messages_come_at_their_time),
    ("out_of_order_delivery_hands_a_key_over_at_once", out_of_order_delivery_hands_a_key_over_at_once),
    ("a_seek_delivers_each_key_in_order_again", a_seek_delivers_each_key_in_order_again),
];

/// A key's hash as the broker's sticky-range selector takes it: in `0..=65535`, with 1 for 0.
pub(super) fn sticky_hash(key: &[u8]) -> u16 {
    let hash = ((murmur3_32(key) & 0x7fff_ffff) % 0x1_0000).max(1);
    u16::try_from(hash).unwrap()
}

/// A key's hash as the broker's auto-split selector takes it: in `1..=65535`.
fn auto_split_hash(key: &[u8]) -> u32 {
    (murmur3_32(key) & 0x7fff_ffff) % 0xffff + 1
}

/// The hash ranges the broker gave each consumer of [`SUBSCRIPTION`] of `topic`, by the consumer's name.
fn hash_ranges(env: &Env, topic: &str) -> BTreeMap<String, Vec<RangeInclusive<u32>>> {
    let ranges = consumer_stats(env, topic).into_iter().map(|(name, consumer)| {
        let ranges = consumer["keyHashRangeArrays"].as_array();
        let ranges = ranges.unwrap_or_else(|| panic!("no ranges in {consumer}")).iter().map(|range| {
            let bound = |at: usize| u32::try_from(range[at].as_u64().unwrap()).unwrap();
            bound(0)..=bound(1)
        });
        (name, ranges.collect())
    });
    ranges.collect()
}

/// A `Key_Shared` consumer named `name` of [`SUBSCRIPTION`] of `topic`, auto-split.
async fn key_shared(client: &PulsarClient, topic: &str, name: &str) -> Consumer<String> {
    consumer(client, topic).subscription_type(KeyShared).consumer_name(name).subscribe().await.unwrap()
}

/// Checks that each key's messages went to one consumer, in order: `received` holds each message's consumer, its key
/// and its index.
fn assert_each_key_on_one_consumer(what: &str, received: &[(usize, String, usize)]) {
    let mut by_key: BTreeMap<&str, Vec<(usize, usize)>> = BTreeMap::new();
    for (at, key, i) in received {
        by_key.entry(key).or_default().push((*at, *i));
    }
    for (key, messages) in &by_key {
        assert!(messages.iter().all(|&(at, _)| at == messages[0].0), "{what}: {key} went to more than one consumer");
        assert!(messages.is_sorted_by_key(|&(_, i)| i), "{what}: {key} out of order: {messages:?}");
    }
}

/// Checks that each of `counts` is within 40% of an even share of their total, as Java's `receiveAndCheckDistribution`.
fn assert_spread(what: &str, counts: &[usize]) {
    let even = counts.iter().sum::<usize>() as f64 / counts.len() as f64;
    let spread = counts.iter().all(|&count| (count as f64 - even).abs() <= even * 0.4);
    assert!(spread, "{what}: not spread evenly: {counts:?}");
}

/// What decides where a message of [`sticky_ranges_take_the_keys_whose_hash_they_hold`] goes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum StickyKey {
    Key,
    OrderingKey,
    None,
}

/// Java `KeySharedSubscriptionTest.testSendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector`, and its twins
/// for an ordering key and for no key: each of three consumers with sticky ranges gets the messages whose hash its
/// ranges hold, each key's in order. Those it doesn't acknowledge come again once its ack timeout passes, in order too,
/// and nothing more. The hash is the ordering key's, else the key's, else `producerName-sequenceId`'s. The Java
/// producer sends the ordering keys.
fn sticky_ranges_take_the_keys_whose_hash_they_hold(env: &Env) {
    let ranges = [("c1", 0..=20_000), ("c2", 20_001..=40_000), ("c3", 40_001..=65_535)];
    for sticky in [StickyKey::Key, StickyKey::OrderingKey, StickyKey::None] {
        let topic = topic(env, "sticky", 0);
        block_on(async {
            let client = client().await;
            let mut consumers = Vec::new();
            for (name, range) in &ranges {
                let consumer = consumer(&client, &topic).subscription_type(KeyShared).consumer_name(*name);
                let consumer = consumer.key_shared_policy(KeySharedPolicy::sticky_hash_range([range.clone()]));
                let consumer = consumer.ack_timeout(Duration::from_secs(3));
                consumers.push(consumer.ack_timeout_tick_time(Duration::from_millis(100)).subscribe().await.unwrap());
            }
            // The key each message is sent with, `key-<i % 10>`, which decides where it goes.
            let mut keys = Vec::new();
            if sticky == StickyKey::OrderingKey {
                env.produce(&topic, 100, &["keys=10", "ordering-keys"]);
                keys.extend((0..100).map(|i| format!("key-{}", i % 10)));
            } else {
                let producer = client.new_producer(Schema::string()).topic(&topic).enable_batching(false);
                let producer = producer.create().await.unwrap();
                for (i, value) in numbered(0..100).into_iter().enumerate() {
                    let key = format!("key-{}", i % 10);
                    if sticky == StickyKey::Key {
                        producer.new_message().key(&key).value(value).send().await.unwrap();
                        keys.push(key);
                    } else {
                        producer.new_message().value(value).send().await.unwrap();
                        keys.push(format!("{}-{}", producer.producer_name(), producer.last_sequence_id()));
                    }
                }
            }
            let checks = consumers.iter().zip(&ranges).map(async |(consumer, (name, range))| {
                let what = format!("{sticky:?}, {name}");
                let mine: Vec<usize> = (0..100).filter(|&i| range.contains(&sticky_hash(keys[i].as_bytes()))).collect();
                let received = receive_messages(consumer, mine.len()).await;
                let indexes: Vec<usize> = received.iter().map(|message| index(&message.value().unwrap())).collect();
                assert_eq!(indexes.iter().copied().collect::<BTreeSet<_>>(), mine.iter().copied().collect(), "{what}");
                let order: Vec<(usize, String, usize)> = indexes.iter().map(|&i| (0, keys[i].clone(), i)).collect();
                assert_each_key_on_one_consumer(&what, &order);
                // Every other message is acknowledged; the others come again once the ack timeout passes.
                let mut unacknowledged = Vec::new();
                for (at, message) in received.iter().enumerate() {
                    if at % 2 == 0 {
                        consumer.acknowledge(message.id()).await.unwrap();
                    } else {
                        unacknowledged.push(indexes[at]);
                    }
                }
                let again = receive_messages(consumer, unacknowledged.len()).await;
                for message in &again {
                    consumer.acknowledge(message.id()).await.unwrap();
                }
                let again: Vec<usize> = again.iter().map(|message| index(&message.value().unwrap())).collect();
                assert_eq!(again, unacknowledged, "{what}: what came again");
                assert_quiet(consumer, Duration::from_secs(1)).await;
            });
            join_all(checks).await;
            client.close().await.unwrap();
        });
    }
}

/// Java `KeySharedSubscriptionTest.testHashRangeConflict`: the broker refuses a consumer whose sticky ranges overlap
/// another consumer's, with `ConsumerBusy`, and takes ranges that a consumer that went left free.
fn a_sticky_range_that_overlaps_another_is_refused(env: &Env) {
    let topic = topic(env, "range-conflict", 0);
    block_on(async {
        let client = client().await;
        // Each range as its first and last hash.
        let sticky = async |ranges: &[(u16, u16)]| {
            let policy = KeySharedPolicy::sticky_hash_range(ranges.iter().map(|&(first, last)| first..=last));
            consumer(&client, &topic).subscription_type(KeyShared).key_shared_policy(policy).subscribe().await
        };
        let first = sticky(&[(0, 99), (400, 65_535)]).await.unwrap();
        let second = sticky(&[(100, 399)]).await.unwrap();
        assert_eq!(consumer_count(env, &topic), 2);
        for ranges in [[(0, 65_535)], [(1, 1)]] {
            let error = sticky(&ranges).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ConsumerBusy, "{ranges:?}: {error}");
        }
        assert_eq!(consumer_count(env, &topic), 2);
        first.close().await.unwrap();
        wait_for("one consumer left", || consumer_count(env, &topic), |count| *count == 1);
        for ranges in [[(0, 65_535)], [(50, 100)], [(399, 500)]] {
            let error = sticky(&ranges).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ConsumerBusy, "{ranges:?}: {error}");
        }
        let third = sticky(&[(400, 600)]).await.unwrap();
        let fourth = sticky(&[(50, 99)]).await.unwrap();
        assert_eq!(consumer_count(env, &topic), 3);
        for consumer in [second, third, fourth] {
            consumer.close().await.unwrap();
        }
        wait_for("no consumer left", || consumer_count(env, &topic), |count| *count == 0);
        client.close().await.unwrap();
    });
}

/// Java `KeySharedSubscriptionTest.testConsumerCrashSendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`
/// and Go `TestConsumerKeyShared`: three auto-split consumers each get a share of a thousand messages over 300 keys,
/// each key's on one of them, in order; once two of them have acknowledged theirs and gone, the third gets what comes
/// next, and nothing more. On a persistent topic and a non-persistent one.
fn auto_split_shares_the_keys_and_hands_them_over(env: &Env) {
    for persistence in ["persistent", "non-persistent"] {
        let topic = format!("{persistence}://public/default/{}", unique("auto-split"));
        block_on(async {
            let client = client().await;
            let mut consumers = Vec::new();
            for name in ["c1", "c2", "c3"] {
                consumers.push(key_shared(&client, &topic, name).await);
            }
            let producer = producer(&client, &topic).await;
            for (i, value) in numbered(0..1000).into_iter().enumerate() {
                producer.new_message().key((i % 300).to_string()).value(value).send().await.unwrap();
            }
            let mut received = Vec::new();
            let mut counts = [0; 3];
            for (at, message) in receive_from(&consumers, 1000).await {
                consumers[at].acknowledge(message.id()).await.unwrap();
                counts[at] += 1;
                received.push((at, message.key().unwrap().to_string(), index(&message.value().unwrap())));
            }
            let indexes: BTreeSet<usize> = received.iter().map(|&(_, _, i)| i).collect();
            assert_eq!(indexes, (0..1000).collect(), "{persistence}: each message once");
            assert_each_key_on_one_consumer(persistence, &received);
            assert_spread(persistence, &counts);
            if persistence == "persistent" {
                wait_for_backlog(env, &topic, 0);
            }
            let last = consumers.pop().unwrap();
            for consumer in consumers {
                consumer.close().await.unwrap();
            }
            for (i, value) in numbered(1000..1010).into_iter().enumerate() {
                producer.new_message().key((i % 300).to_string()).value(value).send().await.unwrap();
            }
            assert_eq!(values(&receive_messages(&last, 10).await), numbered(1000..1010), "{persistence}");
            assert_quiet(&last, Duration::from_secs(1)).await;
            client.close().await.unwrap();
        });
    }
}

/// Java `KeySharedSubscriptionTest.testNoKeySendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`: messages
/// without a key go by their producer's name and sequence id, which spreads them over three auto-split consumers.
fn auto_split_shares_messages_without_a_key(env: &Env) {
    let topic = topic(env, "no-key", 0);
    block_on(async {
        let client = client().await;
        let mut consumers = Vec::new();
        for name in ["c1", "c2", "c3"] {
            consumers.push(key_shared(&client, &topic, name).await);
        }
        let producer = producer(&client, &topic).await;
        send_each(&producer, &numbered(0..300)).await;
        let mut counts = [0; 3];
        let mut indexes = BTreeSet::new();
        for (at, message) in receive_from(&consumers, 300).await {
            consumers[at].acknowledge(message.id()).await.unwrap();
            counts[at] += 1;
            assert!(indexes.insert(index(&message.value().unwrap())), "{message:?} came twice");
        }
        assert_eq!(indexes.len(), 300);
        assert_spread("no key", &counts);
        client.close().await.unwrap();
    });
}

/// Java `KeySharedSubscriptionTest.testOrderingKeyWithHashRangeAutoSplitStickyKeyConsumerSelector`, Go
/// `TestConsumerKeySharedWithOrderingKey`, and the ordering keys of Go
/// `TestOrderingOfKeyBasedBatchProducerConsumerKeyShared`: the messages of an ordering key, which the Java producer
/// sends with no other key, one by one or batched by key, go to one auto-split consumer, in order, and the keys spread
/// over the consumers.
fn auto_split_goes_by_the_ordering_key(env: &Env) {
    for options in [&["keys=300", "ordering-keys"][..], &["keys=300", "ordering-keys", "batch=1000", "key-based"]] {
        let topic = topic(env, "ordering-key", 0);
        block_on(async {
            let client = client().await;
            let mut consumers = Vec::new();
            for name in ["c1", "c2", "c3"] {
                consumers.push(key_shared(&client, &topic, name).await);
            }
            env.produce(&topic, 1000, options);
            let mut received = Vec::new();
            let mut counts = [0; 3];
            for (at, message) in receive_from(&consumers, 1000).await {
                consumers[at].acknowledge(message.id()).await.unwrap();
                assert_eq!(message.key(), None, "{message:?}");
                counts[at] += 1;
                let i = index(&message.value().unwrap());
                received.push((at, format!("key-{}", i % 300), i));
            }
            let what = format!("{options:?}");
            assert_eq!(received.iter().map(|&(_, _, i)| i).collect::<BTreeSet<_>>(), (0..1000).collect(), "{what}");
            assert_each_key_on_one_consumer(&what, &received);
            assert_spread(&what, &counts);
            client.close().await.unwrap();
        });
    }
}

/// Java `KeySharedSubscriptionTest.testWithMessageCompression`: a `Key_Shared` consumer reads the batches of a Java
/// producer compressed with each codec.
fn a_key_shared_consumer_reads_compressed_batches(env: &Env) {
    for codec in ["LZ4", "ZLIB", "ZSTD", "SNAPPY"] {
        let topic = topic(env, "compressed", 0);
        block_on(async {
            let client = client().await;
            let consumer = key_shared(&client, &topic, "c1").await;
            env.produce(&topic, 10, &["batch=10", &format!("compression={codec}")]);
            let messages = receive_messages(&consumer, 10).await;
            let expected: Vec<String> = (0..10).map(|i| format!("java-{i}")).collect();
            assert_eq!(values(&messages), expected, "{codec}");
            assert!(messages.iter().all(|message| batch_index(message.id()).is_some()), "{codec}: not a batch");
            client.close().await.unwrap();
        });
    }
}

/// Java `KeySharedSubscriptionTest.testCheckConsumersWithSameName`: consumers of one subscription may share a name.
/// When one of three goes with messages it received but didn't acknowledge, the other two get every message between
/// them.
fn consumers_may_share_a_name(env: &Env) {
    let topic = topic(env, "same-name", 0);
    block_on(async {
        let client = client().await;
        let first = key_shared(&client, &topic, "name").await;
        let others = [key_shared(&client, &topic, "name").await, key_shared(&client, &topic, "name").await];
        let producer = producer(&client, &topic).await;
        for (i, value) in numbered(0..100).into_iter().enumerate() {
            producer.new_message().key(i.to_string()).value(value).send().await.unwrap();
        }
        receive_messages(&first, 5).await;
        first.close().await.unwrap();
        let mut indexes = BTreeSet::new();
        for (at, message) in receive_from(&others, 100).await {
            others[at].acknowledge(message.id()).await.unwrap();
            assert!(indexes.insert(index(&message.value().unwrap())), "{message:?} came twice");
        }
        assert_eq!(indexes, (0..100).collect());
        client.close().await.unwrap();
    });
}

/// Java `KeySharedSubscriptionTest.testOrderingWhenAddingConsumers` and `testRemoveFirstConsumer`: a consumer that
/// joins gets no message of the keys it takes while the consumer that had them holds messages of them unacknowledged,
/// the later ones included; once that consumer goes, it gets them all, in order. With a large receiver queue and with
/// one that the first messages fill.
fn a_consumer_that_joins_waits_for_the_keys_it_takes(env: &Env) {
    for queue in [1000, 10] {
        let topic = topic(env, "joining", 0);
        block_on(async {
            let client = client().await;
            let subscribe = async |name: &str| {
                let consumer = consumer(&client, &topic).subscription_type(KeyShared).consumer_name(name);
                consumer.receiver_queue_size(queue).subscribe().await.unwrap()
            };
            let first = subscribe("c1").await;
            let producer = producer(&client, &topic).await;
            for (i, value) in numbered(0..10).into_iter().enumerate() {
                producer.new_message().key((i % 10).to_string()).value(value).send().await.unwrap();
            }
            // The messages wait in the first consumer's queue, unacknowledged.
            let unacknowledged = || consumer_stat(env, &topic, "c1", "unackedMessages");
            wait_for("the first consumer's messages", unacknowledged, |count| *count == Some(10));
            let second = subscribe("c2").await;
            let ranges = hash_ranges(env, &topic);
            let taken = (0..10).filter(|key| {
                ranges["c2"].iter().any(|range| range.contains(&auto_split_hash(key.to_string().as_bytes())))
            });
            assert!(taken.count() > 0, "the second consumer took none of the keys: {ranges:?}");
            for (i, value) in numbered(10..20).into_iter().enumerate() {
                producer.new_message().key((i % 10).to_string()).value(value).send().await.unwrap();
            }
            assert_quiet(&second, Duration::from_secs(1)).await;
            first.close().await.unwrap();
            let messages = receive_messages(&second, 20).await;
            assert_eq!(values(&messages), numbered(0..20), "queue {queue}");
            for message in &messages {
                second.acknowledge(message.id()).await.unwrap();
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `KeySharedSubscriptionTest.testDeliveryOfRemainingMessagesWithoutDeadlock`, without its race: while one of
/// three consumers is away, the other two get the messages of its keys too. When it comes back, it gets none of them
/// until they have acknowledged those it would have had, the later ones included; then it gets them, each key's in
/// order, as each key frees up.
fn a_consumer_that_comes_back_waits_for_its_keys(env: &Env) {
    let topic = topic(env, "comes-back", 0);
    block_on(async {
        let client = client().await;
        let first = key_shared(&client, &topic, "c1").await;
        let away = key_shared(&client, &topic, "c2").await;
        let third = key_shared(&client, &topic, "c3").await;
        // The keys of the second consumer, from the ranges the broker gave it, which it gets back when it comes back.
        let ranges = hash_ranges(env, &topic);
        let keys: Vec<String> = (0..100).map(|key| key.to_string()).collect();
        let its: BTreeSet<&String> = keys
            .iter()
            .filter(|key| ranges["c2"].iter().any(|range| range.contains(&auto_split_hash(key.as_bytes()))))
            .collect();
        assert!(!its.is_empty() && its.len() < 100, "{ranges:?}");
        away.close().await.unwrap();
        wait_for("two consumers left", || consumer_count(env, &topic), |count| *count == 2);
        let producer = producer(&client, &topic).await;
        for (i, value) in numbered(0..1000).into_iter().enumerate() {
            producer.new_message().key(keys[i % 100].clone()).value(value).send().await.unwrap();
        }
        // The other two get every message, and hold those of the second consumer's keys.
        let others = [first, third];
        let mut held = Vec::new();
        let mut received = Vec::new();
        for (at, message) in receive_from(&others, 1000).await {
            let key = message.key().unwrap().to_string();
            received.push((at, key.clone(), index(&message.value().unwrap())));
            if its.contains(&key) {
                held.push((at, message));
            } else {
                others[at].acknowledge(message.id()).await.unwrap();
            }
        }
        assert_eq!(received.iter().map(|&(_, _, i)| i).collect::<BTreeSet<_>>(), (0..1000).collect());
        assert_each_key_on_one_consumer("while away", &received);
        let back = key_shared(&client, &topic, "c2").await;
        let its_keys: Vec<&String> = its.iter().copied().collect();
        for (i, value) in numbered(1000..1100).into_iter().enumerate() {
            producer.new_message().key(its_keys[i % its_keys.len()].clone()).value(value).send().await.unwrap();
        }
        assert_quiet(&back, Duration::from_secs(1)).await;
        for (at, message) in &held {
            others[*at].acknowledge(message.id()).await.unwrap();
        }
        let messages = receive_messages(&back, 100).await;
        let order: Vec<(usize, String, usize)> = messages
            .iter()
            .map(|message| (0, message.key().unwrap().to_string(), index(&message.value().unwrap())))
            .collect();
        assert_eq!(order.iter().map(|&(_, _, i)| i).collect::<BTreeSet<_>>(), (1000..1100).collect());
        assert_each_key_on_one_consumer("back", &order);
        for message in &messages {
            back.acknowledge(message.id()).await.unwrap();
        }
        for consumer in &others {
            assert_quiet(consumer, Duration::from_millis(100)).await;
        }
        wait_for_backlog(env, &topic, 0);
        client.close().await.unwrap();
    });
}

/// Go `TestConsumerKeySharedWithDelayedMessages`: the broker holds messages sent for later until their time, then
/// gives each to the consumer of its key, which is each of the two for some. A stock broker may let a message go up to
/// a second before its time, as it sees the time on its ticks, so the test allows that. The messages wait five seconds,
/// where Go's wait three, so that the broker's count of those it holds is read before it lets them go.
fn delayed_messages_come_at_their_time(env: &Env) {
    let topic = topic(env, "delayed", 0);
    block_on(async {
        let client = client().await;
        let names = ["consumer-1", "consumer-2"];
        let consumers = [key_shared(&client, &topic, names[0]).await, key_shared(&client, &topic, names[1]).await];
        let ranges = hash_ranges(env, &topic);
        let owner = |key: &str| {
            let owns = |name: &&str| ranges[*name].iter().any(|range| range.contains(&auto_split_hash(key.as_bytes())));
            names.iter().position(owns).unwrap()
        };
        let producer = producer(&client, &topic).await;
        let sent = Instant::now();
        for (i, value) in numbered(0..100).into_iter().enumerate() {
            let message = producer.new_message().key(format!("key-shared-{}", i % 3)).value(value);
            message.deliver_after(Duration::from_secs(5)).send().await.unwrap();
        }
        let delayed = || env.stats(&topic)["subscriptions"][SUBSCRIPTION]["msgDelayed"].as_u64();
        wait_for("the messages held for later", delayed, |delayed| *delayed == Some(100));
        let mut received = receive_from(&consumers, 1).await;
        let waited = sent.elapsed();
        assert!(waited >= Duration::from_secs(4), "the first message came {waited:?} after it was sent");
        received.extend(receive_from(&consumers, 100 - received.len()).await);
        let mut order = Vec::new();
        for (at, message) in &received {
            consumers[*at].acknowledge(message.id()).await.unwrap();
            let key = message.key().unwrap();
            assert_eq!(*at, owner(key), "{message:?}");
            order.push((*at, key.to_string(), index(&message.value().unwrap())));
        }
        assert_eq!(order.iter().map(|&(_, _, i)| i).collect::<BTreeSet<_>>(), (0..100).collect());
        assert_each_key_on_one_consumer("delayed", &order);
        let on: BTreeSet<usize> = order.iter().map(|&(at, _, _)| at).collect();
        assert_eq!(on.len(), 2, "the keys all went to consumer {on:?}");
        wait_for_backlog(env, &topic, 0);
        client.close().await.unwrap();
    });
}

/// `allowOutOfOrderDelivery`, which no Java or Go test checks against a broker: when a second consumer takes keys from
/// the first, which holds messages of them unacknowledged, the broker holds the later messages of those keys back until
/// the first acknowledges them, unless the subscription allows delivery out of order; then the second gets them at
/// once. A consumer that asks otherwise than the subscription is refused.
fn out_of_order_delivery_hands_a_key_over_at_once(env: &Env) {
    for allow in [false, true] {
        let topic = topic(env, "out-of-order", 0);
        block_on(async {
            let client = client().await;
            let subscribe = async |name: &str, allow: bool| {
                let policy = KeySharedPolicy::auto_split_hash_range().allow_out_of_order_delivery(allow);
                let consumer = consumer(&client, &topic).subscription_type(KeyShared).consumer_name(name);
                consumer.key_shared_policy(policy).subscribe().await
            };
            let keys: Vec<String> = (0..32).map(|key| format!("k{key}")).collect();
            let producer = producer(&client, &topic).await;
            let send_round = async |round: usize| {
                for (i, key) in keys.iter().enumerate() {
                    let value = format!("my-message-{}", round * keys.len() + i);
                    producer.new_message().key(key).value(value).send().await.unwrap();
                }
            };
            let first = subscribe("c1", allow).await.unwrap();
            send_round(0).await;
            let held = receive_messages(&first, keys.len()).await;
            let unacknowledged = || consumer_stat(env, &topic, "c1", "unackedMessages");
            wait_for("the first consumer's messages", unacknowledged, |count| *count == Some(32));
            let second = subscribe("c2", allow).await.unwrap();
            let refused = subscribe("c3", !allow).await.unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::ConsumerBusy, "{refused}");
            assert!(refused.to_string().contains("out of order delivery"), "{refused}");
            let ranges = hash_ranges(env, &topic);
            let taken: BTreeSet<&str> = keys
                .iter()
                .map(String::as_str)
                .filter(|key| ranges["c2"].iter().any(|range| range.contains(&auto_split_hash(key.as_bytes()))))
                .collect();
            assert!(!taken.is_empty() && taken.len() < keys.len(), "{ranges:?}");
            let draining = || {
                let stats = env.stats(&topic);
                let subscription = &stats["subscriptions"][SUBSCRIPTION];
                assert_eq!(subscription["allowOutOfOrderDelivery"], allow, "{subscription}");
                subscription["drainingHashesCount"].as_u64().unwrap_or_else(|| panic!("{subscription}"))
            };
            assert_eq!(draining() > 0, !allow, "allowed: {allow}");
            send_round(1).await;
            // The first consumer gets the next messages of the keys it kept either way.
            let kept = receive_messages(&first, keys.len() - taken.len()).await;
            assert!(kept.iter().all(|message| !taken.contains(message.key().unwrap())), "allowed: {allow}");
            if !allow {
                assert_quiet(&second, Duration::from_secs(1)).await;
                for message in &held {
                    first.acknowledge(message.id()).await.unwrap();
                }
            }
            let moved = receive_messages(&second, taken.len()).await;
            let moved_keys: BTreeSet<&str> = moved.iter().map(|message| message.key().unwrap()).collect();
            assert_eq!(moved_keys, taken, "allowed: {allow}");
            assert!(moved.iter().all(|message| index(&message.value().unwrap()) >= keys.len()), "allowed: {allow}");
            if allow {
                for message in &held {
                    first.acknowledge(message.id()).await.unwrap();
                }
            }
            for message in &kept {
                first.acknowledge(message.id()).await.unwrap();
            }
            for message in &moved {
                second.acknowledge(message.id()).await.unwrap();
            }
            wait_for_backlog(env, &topic, 0);
            wait_for("no hash draining", draining, |count| *count == 0);
            client.close().await.unwrap();
        });
    }
}

/// A seek on a `Key_Shared` subscription, which no Java or Go test checks: the broker disconnects both consumers and
/// delivers every message again, each key's in order. A key may start on the consumer that subscribes again first and
/// go on on the other once that one is back; all its messages on the first come before those on the other.
fn a_seek_delivers_each_key_in_order_again(env: &Env) {
    let topic = topic(env, "seek", 0);
    block_on(async {
        let client = client().await;
        let consumers = [key_shared(&client, &topic, "c1").await, key_shared(&client, &topic, "c2").await];
        let producer = producer(&client, &topic).await;
        for (i, value) in numbered(0..40).into_iter().enumerate() {
            producer.new_message().key(format!("key-{}", i % 8)).value(value).send().await.unwrap();
        }
        for (at, message) in receive_from(&consumers, 40).await {
            consumers[at].acknowledge(message.id()).await.unwrap();
        }
        wait_for_backlog(env, &topic, 0);
        consumers[0].seek(&MessageId::earliest()).await.unwrap();
        assert_eq!(backlog(env, &topic), 40);
        // Each message is acknowledged as it comes, which lets a key go on to its own consumer.
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut received = Vec::new();
        while received.len() < 40 {
            assert!(Instant::now() < deadline, "{} messages of 40 within 30 seconds", received.len());
            for (at, consumer) in consumers.iter().enumerate() {
                while let Some(message) = consumer.receive_timeout(Duration::from_millis(10)).await.unwrap() {
                    consumer.acknowledge(message.id()).await.unwrap();
                    received.push((at, message.key().unwrap().to_string(), index(&message.value().unwrap())));
                }
            }
        }
        let indexes: BTreeSet<usize> = received.iter().map(|&(_, _, i)| i).collect();
        assert_eq!((received.len(), indexes), (40, (0..40).collect()));
        let mut by_key: BTreeMap<&str, [Vec<usize>; 2]> = BTreeMap::new();
        for (at, key, i) in &received {
            by_key.entry(key).or_default()[*at].push(*i);
        }
        for (key, [on_first, on_second]) in &by_key {
            assert!(on_first.is_sorted() && on_second.is_sorted(), "{key}: out of order: {on_first:?}, {on_second:?}");
            let interleaved = on_first.last() > on_second.first() && on_second.last() > on_first.first();
            assert!(!interleaved, "{key}: on both consumers at once: {on_first:?}, {on_second:?}");
        }
        wait_for_backlog(env, &topic, 0);
        client.close().await.unwrap();
    });
}
