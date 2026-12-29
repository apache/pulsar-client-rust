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

//! Readers of several topics and partitions, and their other settings, against real brokers: Java's
//! `MultiTopicsReaderTest`, and the tests of such readers in its `TopicReaderTest`, `ReaderTest` and
//! `TopicAutoCreationTest`. `compaction.rs` has those that read a topic compacted.

use super::reader::{keep, read, read_to_the_end};
use super::*;
use apache_pulsar_classic::{MessageRouter, Reader, ReaderBuilder, RoutedMessage};
use apache_pulsar_protocol::hash::murmur3_32;
use futures::future::join;

pub(super) const TESTS: &[Test] = &[
    ("a_reader_reads_every_topic_and_partition", a_reader_reads_every_topic_and_partition),
    ("a_seek_moves_a_reader_on_every_partition_or_one", a_seek_moves_a_reader_on_every_partition_or_one),
    ("a_reader_has_one_subscription_on_every_partition", a_reader_has_one_subscription_on_every_partition),
    ("a_reader_starts_some_time_back", a_reader_starts_some_time_back),
    ("a_reader_reads_the_keys_of_its_ranges", a_reader_reads_the_keys_of_its_ranges),
    ("a_reader_reads_partitions_added_later", a_reader_reads_partitions_added_later),
    ("a_reader_leaves_a_deleted_topic_deleted", a_reader_leaves_a_deleted_topic_deleted),
];

/// Topics, each with its partition count, or 0.
type Topics = [(String, u32)];

/// The messages of each topic or partition, by its name: each one's value and id, in order.
type ByTopic = BTreeMap<String, Vec<(String, MessageId)>>;

/// Routes a message to the partition that its key names.
struct ByKey;

impl MessageRouter for ByKey {
    fn choose_partition(&self, message: &RoutedMessage<'_>, _partitions: u32) -> u32 {
        message.key().expect("a key").parse().expect("a partition")
    }
}

/// Sends the messages of `range` to each of `topics`, and of their partitions, as a batch each or one by one.
async fn send_to_each(client: &PulsarClient, topics: &Topics, range: Range<usize>, batching: bool) -> ByTopic {
    let mut sent = ByTopic::new();
    for (topic, count) in topics {
        let producer = client.new_producer(Schema::string()).topic(topic).message_router(ByKey);
        let producer = producer.enable_batching(batching).batching_max_publish_delay(Duration::from_secs(3600));
        let producer = producer.create().await.unwrap();
        for (partition, name) in partitions(topic, *count).into_iter().enumerate() {
            let message = |value: &String| producer.new_message().key(partition.to_string()).value(value.clone());
            let values = numbered(range.clone());
            let (ids, flushed) =
                join(join_all(values.iter().map(|value| message(value).send())), producer.flush()).await;
            flushed.unwrap();
            sent.insert(name, values.into_iter().zip(ids.into_iter().map(Result::unwrap)).collect());
        }
    }
    sent
}

/// The messages of `first` and then those of `second`, topic by topic.
fn joined(first: &ByTopic, second: &ByTopic) -> ByTopic {
    let mut joined = first.clone();
    for (topic, messages) in second {
        joined.entry(topic.clone()).or_default().extend(messages.iter().cloned());
    }
    joined
}

/// The messages of each topic, but for its first `count`.
fn without_first(messages: &ByTopic, count: usize) -> ByTopic {
    messages.iter().map(|(topic, messages)| (topic.clone(), messages[count..].to_vec())).collect()
}

/// A string reader of `topics`, without a start yet.
fn builder(client: &PulsarClient, topics: &Topics) -> ReaderBuilder<String> {
    client.new_reader(Schema::string()).topics(topics.iter().map(|(topic, _)| topic))
}

/// The messages that it reads for as long as it has one. Each one's id names its topic.
async fn read_each(reader: &Reader<String>) -> ByTopic {
    let mut read = ByTopic::new();
    while reader.has_message_available().await.unwrap() {
        let message = reader.read_next_timeout(Duration::from_secs(30)).await.unwrap();
        let message = message.expect("a message within 30 seconds");
        assert_eq!(message.id().topic(), Some(message.topic()));
        read.entry(message.topic().to_string()).or_default().push((message.value().unwrap(), message.id().clone()));
    }
    read
}

/// Java `TopicReaderTest`'s `testSimpleMultiReader`, `testMultiReaderAfterMessagesWerePublished`,
/// `testMultiMultipleReaders`, `testMultiReaderOnLatestMessage`, `testSimpleMultiReaderReachEndOfTopic`,
/// `testMultiReaderReachEndOfTopicOnMessageWithBatches` and `testMultiReaderMessageAvailableAfterRestart`,
/// `MultiTopicsReaderTest`'s `testReadMessageWithoutBatching`, `testReadMessageWithBatching`, those two
/// `WithMessageInclusive`, `testHasMessageAvailableAsync`, `testMultiTopic` and
/// `testMultiNonPartitionedTopicWithStartMessageId`, and Go `TestReaderOnPartitionedTopic`: a reader of a topic and of
/// a partitioned one has the messages of each from where it starts, in order, and those that come later: all of them,
/// none, or for an inclusive one at the latest position, the last of each. So has one that reads them compacted, which
/// they never were. `ReaderTest.testReaderGetLastMessageIds`, its part on several topics: each has its last message id.
/// Once the topics are unloaded, those readers go on, and new ones start as they did. A Java v4 reader of the
/// partitioned topic reads the same from each start.
fn a_reader_reads_every_topic_and_partition(env: &Env) {
    for batching in [false, true] {
        let topics = [("readers", 0), ("readers-partitioned", 3)].map(|(name, count)| (topic(env, name, count), count));
        block_on(async {
            let client = client().await;
            for (topic, _) in &topics {
                keep(&client, topic).await;
            }
            let (earliest, latest) = (MessageId::earliest(), MessageId::latest());
            let reader = |start: &MessageId, inclusive| {
                let reader = builder(&client, &topics).start_message_id(start.clone());
                if inclusive { reader.start_message_id_inclusive() } else { reader }
            };
            let whole = reader(&earliest, false).create().await.unwrap();
            let compacted = reader(&earliest, false).read_compacted(true).create().await.unwrap();
            for reader in [&whole, &compacted] {
                assert_eq!(read_each(reader).await, ByTopic::new());
            }
            let first = send_to_each(&client, &topics, 0..5, batching).await;
            let since = reader(&latest, false).create().await.unwrap();
            let last = reader(&latest, true).create().await.unwrap();
            for (reader, expected) in [(&whole, 0), (&compacted, 0), (&last, 4)] {
                assert_eq!(read_each(reader).await, without_first(&first, expected), "batching: {batching}");
            }
            assert_eq!(read_each(&since).await, ByTopic::new());

            for (topic, _) in &topics {
                env.unload(topic);
            }
            let second = send_to_each(&client, &topics, 5..10, batching).await;
            for reader in [&whole, &compacted, &since, &last] {
                assert_eq!(read_each(reader).await, second, "batching: {batching}");
            }
            let ids = whole.last_message_ids().await.unwrap();
            let ids: BTreeMap<_, _> = ids.into_iter().map(|id| (id.topic().unwrap().to_string(), id)).collect();
            let last_sent = second.iter().map(|(topic, messages)| (topic.clone(), messages[4].1.clone()));
            assert_eq!(ids, last_sent.collect());
            let all = joined(&first, &second);
            let starts = [(&earliest, false), (&earliest, true), (&latest, false), (&latest, true)];
            let expected = [all.clone(), all.clone(), ByTopic::new(), without_first(&all, 9)];
            let java: Vec<_> = starts.iter().map(|(start, inclusive)| (start.to_bytes(), *inclusive)).collect();
            let java = env.readers(&topics[1].0, &java);
            for (((start, inclusive), mut expected), java) in starts.into_iter().zip(expected).zip(java) {
                let reader = reader(start, inclusive).create().await.unwrap();
                assert_eq!(read_each(&reader).await, expected, "from {start}, inclusive: {inclusive}");
                let mut by_java = ByTopic::new();
                for read in java {
                    let message = (String::from_utf8(read.value).unwrap(), MessageId::from_bytes(&read.id).unwrap());
                    by_java.entry(read.topic).or_default().push(message);
                }
                expected.remove(&topics[0].0);
                assert_eq!(by_java, expected, "Java's from {start}, inclusive: {inclusive}");
            }
            client.close().await.unwrap();
        });
    }
}

/// Java `TopicReaderTest`'s `testMultiReaderNonDurableIsAbleToSeekRelativeTime`,
/// `testMultiReaderIsAbleToSeekWithTimeOnBeginningOfTopic` and `testMultiReaderIsAbleToSeekWithTimeOnMiddleOfTopic`: a
/// seek by time moves a reader on every partition. `MultiTopicsReaderTest.testMultiTopicSeekByFunction`, with a seek
/// for each partition: it moves the partition that its id names. So a reader goes on where another stopped, from the
/// ids of the last message that it read of each partition, restored from their bytes.
fn a_seek_moves_a_reader_on_every_partition_or_one(env: &Env) {
    let topics = [(topic(env, "readers-seek", 3), 3)];
    let partition = |index: usize| partitions(&topics[0].0, 3)[index].clone();
    block_on(async {
        let client = client().await;
        let first = send_to_each(&client, &topics, 0..5, false).await;
        std::thread::sleep(Duration::from_millis(10));
        let half = SystemTime::now();
        let second = send_to_each(&client, &topics, 5..10, false).await;
        let all = joined(&first, &second);
        let reader = || builder(&client, &topics).start_message_id(MessageId::earliest()).create();
        let sought = reader().await.unwrap();
        assert_eq!(read_each(&sought).await, all);
        for (time, expected) in [(half - Duration::from_secs(60), &all), (half, &second)] {
            sought.seek_by_time(time).await.unwrap();
            assert_eq!(read_each(&sought).await, *expected);
        }
        std::thread::sleep(Duration::from_millis(10));
        sought.seek_by_time(SystemTime::now()).await.unwrap();
        assert_eq!(read_each(&sought).await, ByTopic::new());
        let third = send_to_each(&client, &topics, 10..11, false).await;
        assert_eq!(read_each(&sought).await, third);

        let all = joined(&all, &third);
        let positions = [MessageId::latest(), MessageId::earliest(), all[&partition(2)][6].1.clone()];
        for (index, position) in positions.iter().enumerate() {
            sought.seek(&position.with_topic(&partition(index)).unwrap()).await.unwrap();
        }
        let rest = [(1, 0), (2, 7)].map(|(index, first)| (partition(index), all[&partition(index)][first..].to_vec()));
        assert_eq!(read_each(&sought).await, rest.into());

        let stopped = reader().await.unwrap();
        let mut read = ByTopic::new();
        for _ in 0..17 {
            let message = stopped.read_next_timeout(Duration::from_secs(30)).await.unwrap().expect("a message");
            read.entry(message.topic().to_string()).or_default().push((message.value().unwrap(), message.id().clone()));
        }
        let resumed = reader().await.unwrap();
        for (partition, messages) in &read {
            let last = MessageId::from_bytes(&messages.last().unwrap().1.to_bytes()).unwrap();
            resumed.seek(&last.with_topic(partition).unwrap()).await.unwrap();
        }
        assert_eq!(joined(&read, &read_each(&resumed).await), all);
        client.close().await.unwrap();
    });
}

/// Java `ReaderTest.testReaderSubName`, `TopicReaderTest.testMultiTopicStats` and `MultiTopicsReaderTest`
/// `testRemoveSubscriptionForReaderNeedRemoveCursor`: a reader of a partitioned topic has a subscription, and a cursor,
/// of one name on every partition: its own, which starts with the role prefix, or the one that it is given. They go
/// when it closes.
fn a_reader_has_one_subscription_on_every_partition(env: &Env) {
    let topic = topic(env, "readers-sub", 3);
    let subscriptions = || {
        let names = |stats: serde_json::Value, what| -> BTreeSet<String> {
            stats[what].as_object().into_iter().flat_map(|all| all.keys().cloned()).collect()
        };
        let every = partitions(&topic, 3).into_iter().map(|partition| {
            let cursors = names(env.internal_stats(&partition), "cursors");
            (names(env.stats(&partition), "subscriptions"), cursors.len())
        });
        every.collect::<BTreeSet<_>>()
    };
    block_on(async {
        let client = client().await;
        let reader = || client.new_reader(Schema::string()).topic(&topic).start_message_id(MessageId::earliest());
        let role = reader().subscription_role_prefix("auditor");
        let given = role.subscription_name("my-sub-name").create().await.unwrap();
        let of_role = reader().subscription_role_prefix("auditor").create().await.unwrap();
        let unnamed = reader().create().await.unwrap();
        assert_eq!(unnamed.topic(), topic);
        let mut every = subscriptions().into_iter();
        let (names, cursors) = every.next().unwrap();
        assert_eq!((every.next(), names.len(), cursors), (None, 3, 3), "{names:?}");
        let names: Vec<String> = names.into_iter().collect();
        let starts = ["auditor-multiTopicsReader-", "multiTopicsReader-", "my-sub-name"];
        assert!(names.iter().zip(starts).all(|(name, start)| name.starts_with(start)), "{names:?}");
        for (at, reader) in [of_role, unnamed, given].into_iter().enumerate() {
            reader.close().await.unwrap();
            let left = BTreeSet::from([(names[at + 1..].iter().cloned().collect(), 2 - at)]);
            wait_for("the reader's subscriptions are gone", subscriptions, |now| *now == left);
        }
        client.close().await.unwrap();
    });
}

/// Java `testReaderWithTimeLong`, in `ReaderTest` and `MultiTopicsReaderTest`, and `MultiTopicsReaderTest`
/// `testMultiNonPartitionedTopicWithRollbackDuration`: of messages published five hours ago, and one hour ago, a reader
/// that starts two hours back has only the later ones: of a topic, of every partition, or of several topics. Then none
/// is left, also once the topics are unloaded, where Java's tests start the broker again. One that starts six hours
/// back has them all. And one that starts half an hour back has none, as Java's doesn't know, but those that come.
fn a_reader_starts_some_time_back(env: &Env) {
    let topics = [("readers-back-1", 0), ("readers-back-2", 3), ("readers-back-3", 0)];
    let topics = topics.map(|(name, count)| (topic(env, name, count), count));
    let hour = Duration::from_secs(3600);
    block_on(async {
        let client = client().await;
        let mut published: Vec<Vec<Vec<u8>>> = Vec::new();
        for (topic, _) in &topics {
            keep(&client, topic).await;
            let published_at = env.produce(topic, 20, &["hours-ago=5,1"]);
            published.push(published_at.into_iter().map(|message| message.id).collect());
        }
        for of in [vec![0], vec![1], vec![0, 2]] {
            let read: Vec<(String, u32)> = of.iter().map(|&at| topics[at].clone()).collect();
            let back = |duration| builder(&client, &read).start_message_from_rollback_duration(duration).create();
            for (duration, first) in [(6 * hour, 0), (2 * hour, 10), (hour / 2, 20)] {
                let reader = back(duration).await.unwrap();
                let messages = read_each(&reader).await;
                let ids = messages.values().map(|messages| messages.iter().map(|(_, id)| id.to_bytes()));
                let expected = of.iter().flat_map(|&at| &published[at][first..]);
                assert_eq!(ids.flatten().collect::<BTreeSet<_>>(), expected.cloned().collect(), "{read:?}");
                assert!(messages.values().all(|messages| messages.is_sorted_by_key(|(_, id)| id)), "{messages:?}");
                read.iter().for_each(|(topic, _)| env.unload(topic));
                assert_eq!(read_each(&reader).await, ByTopic::new(), "{duration:?} back, on {read:?}");
                let since = send_to_each(&client, &read, 0..1, false).await;
                assert_eq!(read_each(&reader).await, since);
                // They are the topic's from now on.
                for &at in &of {
                    let names = partitions(&topics[at].0, topics[at].1);
                    published[at].extend(names.iter().map(|name| since[name][0].1.to_bytes()));
                }
            }
        }
        client.close().await.unwrap();
    });
}

/// Java `testKeyHashRangeReader`, in `ReaderTest` and `MultiTopicsReaderTest`: the broker gives a reader with key
/// ranges the messages of the keys whose hash is in them, on a topic and on every partition. It doesn't tell of the
/// others: as long as the topic's last message is one of them, the reader still has one available, as Java's has. On a
/// non-persistent topic, it leaves none out.
fn a_reader_reads_the_keys_of_its_ranges(env: &Env) {
    let keys: Vec<String> = (0..50).map(|key| key.to_string()).collect();
    let is_low = |key: &str| (murmur3_32(key.as_bytes()) & 0x7fff_ffff) % 0x1_0000 <= 0x8000;
    let kept = [topic(env, "readers-keys", 0), topic(env, "readers-keys", 3)];
    let unkept = format!("non-persistent://public/default/{}", unique("readers-keys"));
    block_on(async {
        let client = client().await;
        for topic in kept.iter().chain([&unkept]) {
            let reader = |range| {
                let reader = client.new_reader(Schema::string()).topic(topic).start_message_id(MessageId::earliest());
                reader.key_hash_range([range]).create()
            };
            let (low, high) = (reader(0..=0x8000).await.unwrap(), reader(0x8001..=0xffff).await.unwrap());
            let producer = producer(&client, topic).await;
            for key in &keys {
                producer.new_message().key(key).value(key.clone()).send().await.unwrap();
            }
            for (reader, is_of) in [(&low, true), (&high, false)] {
                let of: Vec<String> =
                    keys.iter().filter(|key| *topic == unkept || is_low(key) == is_of).cloned().collect();
                let mut messages = read(reader, of.len()).await;
                messages.sort_by_key(|key| key.parse::<u32>().unwrap());
                assert_eq!(messages, of, "{topic}");
                assert!(reader.read_next_timeout(Duration::from_millis(500)).await.unwrap().is_none());
                if *topic == kept[0] {
                    assert_eq!(reader.has_message_available().await.unwrap(), is_low(&keys[49]) != is_of);
                }
            }
        }
        client.close().await.unwrap();
    });
}

/// Master's Java `MultiTopicsReaderTest.testReaderAutoUpdatePartitionsDisabled`, by what comes of it: a reader reads a
/// partition added later, from where the reader started, though the message came before it found the partition. One
/// that doesn't follow the partition count has no subscription there.
fn a_reader_reads_partitions_added_later(env: &Env) {
    let topic = topic(env, "readers-grown", 2);
    let added = format!("{topic}-partition-2");
    block_on(async {
        let client = client().await;
        let reader = |update, name| {
            let reader = client.new_reader(Schema::string()).topic(&topic).start_message_id(MessageId::earliest());
            let reader = reader.auto_update_partitions(update).auto_update_partitions_interval(Duration::from_secs(1));
            reader.subscription_name(name).create()
        };
        let (follows, fixed) = (reader(true, "follows").await.unwrap(), reader(false, "fixed").await.unwrap());
        env.admin(&["topics", "update-partitioned-topic", "-p", "3", &topic]);
        let sent = send_each(&producer(&client, &added).await, &numbered(0..3)).await;
        assert_eq!(read(&follows, 3).await, numbered(0..3));
        let last = follows.last_message_ids().await.unwrap();
        assert_eq!((last.len(), last[2].topic(), entry(&last[2])), (3, Some(added.as_str()), entry(&sent[2])));
        std::thread::sleep(Duration::from_secs(1));
        assert_eq!(read_to_the_end(&fixed).await, numbered(0..0));
        let subscriptions = env.stats(&added)["subscriptions"].as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(subscriptions, ["follows"]);
        client.close().await.unwrap();
    });
}

/// Java `TopicAutoCreationTest.testPartitionsNotCreatedAfterDeletion`, its reader: a partitioned topic that is
/// terminated and deleted stays deleted, though a reader of it, still open, looks its partitions up every second. As in
/// Java's test, a 4.0 broker can have the partition again.
fn a_reader_leaves_a_deleted_topic_deleted(env: &Env) {
    let topic = topic(env, "readers-deleted", 1);
    let partition = format!("{topic}-partition-0");
    let left = || {
        let url = "http://localhost:8080/admin/v2/persistent/public/default";
        let topics: Vec<String> = serde_json::from_str(&env.exec(&["curl", "-sSf", url])).unwrap();
        topics.into_iter().filter(|name| name.starts_with(&topic)).collect::<Vec<_>>()
    };
    block_on(async {
        let client = client().await;
        let reader = client.new_reader(Schema::string()).topic(&topic).start_message_id(MessageId::earliest());
        let _reader = reader.auto_update_partitions_interval(Duration::from_secs(1)).create().await.unwrap();
        assert_eq!(left(), std::slice::from_ref(&partition));
        env.admin(&["topics", "partitioned-terminate", &topic]);
        env.admin(&["topics", "delete-partitioned-topic", "-f", &topic]);
        std::thread::sleep(Duration::from_millis(1500));
        let (left, version) = (left(), env.exec(&["curl", "-sSf", "http://localhost:8080/admin/v2/brokers/version"]));
        assert!(left.is_empty() || version.starts_with("4.0.") && left == [partition], "on {version}: {left:?}");
        client.close().await.unwrap();
    });
}
