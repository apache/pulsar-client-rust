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

//! The consumer, on one topic or several, partitioned or not, given by name or found by a pattern, with the builder of
//! Java's v4 client (docs/9-classic-api.md §6.2, §6.3). Each consumer's task runs a `ClassicConsumer` of the protocol
//! crate, on a loop, through the consumer handle of `apache-pulsar-core`.

use std::collections::HashSet;
use std::marker::PhantomData;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use apache_pulsar_core::client::LoopSlot;
use apache_pulsar_core::config::bounded;
use apache_pulsar_core::consumer::handle::Handle;
use apache_pulsar_core::consumer::task::{Listener, subscribe_error};
use apache_pulsar_core::consumer::writers::{self, Delivered, Writer};
use apache_pulsar_core::local::LocalClient;
use apache_pulsar_core::schema::SchemaInfo;
use apache_pulsar_protocol::classic_consumer::{ClassicConsumer, Partitioning, Pattern};
use apache_pulsar_protocol::consumer::{
    ConsumerOptions, KeyShared, LastMessageIdsError, NotOwned, SeekError, SeekTo, StickyRanges, UnsubscribeError,
};
use apache_pulsar_protocol::entry::ReceivedMessage;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::command_get_topics_of_namespace::Mode;
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::topic_list::{ListTopics, partition_of};
use futures_util::future::try_join_all;

use crate::config::{Blocking, Local, ThreadSafe};
use crate::pattern::TopicsPattern;
use crate::producer::{ApiClient, invalid, millis, normalize_topic};
use crate::reader::Reading;
use crate::{Error, ErrorKind, MessageId, PulsarClient, Result, Schema, local};

/// How the consumers of a subscription share its messages: Java's `SubscriptionType`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum SubscriptionType {
    /// One consumer: the broker refuses another while it is attached. The default.
    #[default]
    Exclusive,
    /// Every consumer gets messages, in turn. Each message is acknowledged on its own.
    Shared,
    /// One consumer at a time gets the messages: the one the broker makes active. Another takes over when it goes
    /// ([`ConsumerBuilder::consumer_event_listener`]).
    Failover,
    /// Every consumer gets messages, all those of a key going to one consumer ([`KeySharedPolicy`]). Java's
    /// `Key_Shared`.
    KeyShared,
}

/// Where a new subscription starts: Java's `SubscriptionInitialPosition`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum SubscriptionInitialPosition {
    /// After the newest message: only the messages published from then on. The default.
    #[default]
    Latest,
    /// At the oldest message the topic has.
    Earliest,
}

/// Which topics a consumer on a pattern takes ([`ConsumerBuilder::topics_pattern`]): Java's `RegexSubscriptionMode`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum RegexSubscriptionMode {
    /// The persistent ones, the only ones that a broker tells the consumer of as they come and go. The default.
    #[default]
    PersistentOnly,
    /// The non-persistent ones. A broker knows only those that it serves, and that a producer or a subscription is on.
    /// With several brokers, the consumer asks one, then maybe another: topics can come and go with its answers.
    NonPersistentOnly,
    /// Both, as each says.
    AllTopics,
}

/// How a [`SubscriptionType::KeyShared`] consumer takes its share of the keys: Java's `KeySharedPolicy`. Every consumer
/// of a subscription takes them the same way: the broker refuses one that doesn't.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeySharedPolicy {
    /// The sticky ranges; none for auto-split.
    ranges: Option<Vec<RangeInclusive<u16>>>,
    allow_out_of_order_delivery: bool,
}

impl KeySharedPolicy {
    /// The broker splits the key hashes over the subscription's consumers, again each time one comes or goes. The
    /// default.
    pub fn auto_split_hash_range() -> Self {
        Self::default()
    }

    /// The consumer takes the keys whose hash, in `0..=65535`, is in one of `ranges`, which no other consumer of the
    /// subscription may share: the broker refuses a consumer whose ranges overlap another's, with
    /// [`ConsumerBusy`](ErrorKind::ConsumerBusy). `subscribe` checks them first: at least one range, none empty, no
    /// two sharing a hash.
    pub fn sticky_hash_range(ranges: impl IntoIterator<Item = RangeInclusive<u16>>) -> Self {
        Self { ranges: Some(ranges.into_iter().collect()), ..Self::default() }
    }

    /// Whether the broker may give a consumer the messages of a key before the consumer that had the key, which went,
    /// acknowledged that key's earlier messages: no by default, so that each key's messages are processed in order.
    pub fn allow_out_of_order_delivery(mut self, allow: bool) -> Self {
        self.allow_out_of_order_delivery = allow;
        self
    }
}

/// Hears which consumer of a [`SubscriptionType::Failover`] subscription the broker makes active: Java's
/// `ConsumerEventListener`, which gets the consumer too. The consumer calls it on its event loop, as the broker tells,
/// so it must return quickly.
pub trait ConsumerEventListener: Send + 'static {
    /// The broker made the consumer the active one on `topic`: it gets its messages. On a partitioned topic, `topic` is
    /// the partition's name, and `partition` its index; elsewhere `partition` is -1.
    fn became_active(&mut self, topic: &str, partition: i32);

    /// Another consumer of the subscription is the active one on `topic`.
    fn became_inactive(&mut self, topic: &str, partition: i32);
}

/// Builds a consumer: `client.new_consumer(schema)`. `Api` is [`ThreadSafe`], [`Local`] or [`Blocking`], as for the
/// client. The settings and their defaults are Java's v4 `ConsumerBuilder`'s; `subscribe` checks them.
#[must_use = "a builder does nothing until `subscribe` is called"]
pub struct ConsumerBuilder<T, Api = ThreadSafe> {
    client: ApiClient,
    schema: Schema<T>,
    settings: Settings,
    listener: Option<Box<dyn ConsumerEventListener>>,
    _api: PhantomData<Api>,
}

#[derive(Debug, Clone)]
struct Settings {
    topics: Vec<String>,
    pattern: Option<String>,
    pattern_period: Duration,
    pattern_mode: RegexSubscriptionMode,
    subscription: Option<String>,
    subscription_type: SubscriptionType,
    initial_position: SubscriptionInitialPosition,
    consumer_name: Option<String>,
    receiver_queue_size: u32,
    total_queue_size: u32,
    ack_timeout: Duration,
    ack_timeout_tick: Duration,
    ack_group_time: Duration,
    max_ack_group_size: usize,
    negative_ack_delay: Duration,
    priority_level: Option<i32>,
    properties: Vec<(String, String)>,
    subscription_properties: Vec<(String, String)>,
    key_shared_policy: Option<KeySharedPolicy>,
    read_compacted: bool,
    start_inclusive: bool,
    /// For a reader's consumer, what the reader asks of it.
    reading: Option<Reading>,
    batch_index_acks: bool,
    auto_update_partitions: bool,
    auto_update_partitions_interval: Duration,
}

impl Default for Settings {
    /// Java v4's defaults, with batch-index acks on, as from 4.1.
    fn default() -> Self {
        let options = ConsumerOptions::default();
        Self {
            topics: Vec::new(),
            pattern: None,
            pattern_period: Duration::from_secs(60),
            pattern_mode: RegexSubscriptionMode::PersistentOnly,
            subscription: None,
            subscription_type: SubscriptionType::Exclusive,
            initial_position: SubscriptionInitialPosition::Latest,
            consumer_name: None,
            receiver_queue_size: options.receiver_queue_size,
            total_queue_size: 50_000,
            ack_timeout: options.ack_timeout,
            ack_timeout_tick: options.ack_timeout_tick,
            ack_group_time: options.ack_group_time,
            max_ack_group_size: options.max_ack_group_size,
            negative_ack_delay: options.negative_ack_delay,
            priority_level: None,
            properties: Vec::new(),
            subscription_properties: Vec::new(),
            key_shared_policy: None,
            read_compacted: false,
            start_inclusive: false,
            reading: None,
            batch_index_acks: true,
            auto_update_partitions: true,
            auto_update_partitions_interval: Duration::from_secs(60),
        }
    }
}

impl<T, Api> std::fmt::Debug for ConsumerBuilder<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerBuilder").field("settings", &self.settings).finish_non_exhaustive()
    }
}

impl<T: 'static, Api> ConsumerBuilder<T, Api> {
    fn with(client: ApiClient, schema: Schema<T>) -> Self {
        Self { client, schema, settings: Settings::default(), listener: None, _api: PhantomData }
    }

    /// A topic to consume: `persistent://tenant/namespace/name` or `non-persistent://tenant/namespace/name`. The short
    /// forms `tenant/namespace/name`, and `name` in `public/default`, name persistent topics. On a partitioned topic,
    /// the consumer subscribes on every partition.
    ///
    /// At least one is required, or a [pattern](Self::topics_pattern). Each call adds one, as in Java: the consumer
    /// subscribes on them all, and receives the messages of its topics, and of their partitions, in turn. The same name
    /// again counts once. `subscribe` refuses a topic given under two names, or along with one of its own partitions.
    pub fn topic(mut self, topic: impl Into<String>) -> Self {
        self.settings.topics.push(topic.into());
        self
    }

    /// Topics to consume, each as [`topic`](Self::topic) adds it.
    pub fn topics(mut self, topics: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.settings.topics.extend(topics.into_iter().map(Into::into));
        self
    }

    /// Consumes the topics of a namespace whose names match a regular expression, instead of topics given by name:
    /// those that exist as the consumer subscribes, then those that come later. A broker tells it at once of the
    /// persistent ones, if it evaluates patterns, for one of up to 50 characters by default. The consumer also looks
    /// for them all every [`pattern_auto_discovery_period`](Self::pattern_auto_discovery_period). It creates none. With
    /// no topic, the consumer waits for one.
    ///
    /// A topic's whole name must match, `tenant/namespace/name`, and the pattern starts with the namespace, as is:
    /// `acme/sales/orders-.*` has the topics of `acme/sales` that start with `orders-`, and `acme/sales/.*` all of
    /// them. `persistent://` or `non-persistent://` can come before, and changes nothing: see
    /// [`subscription_topics_mode`](Self::subscription_topics_mode). A partitioned topic matches by its own name, and
    /// the consumer takes the partitions that exist. Without a namespace, the topics are those of `public/default`,
    /// whose whole names must still match, as in Java: `.*` has them all, but `orders-.*` none.
    ///
    /// The syntax is that of the `regex-lite` crate: Java's most common one, less look-around, backreferences,
    /// `\p{…}`, `\Q…\E` and operations on character classes, which `subscribe` refuses. A `+` after another quantifier
    /// repeats it, where Java's makes it possessive.
    ///
    /// The consumer leaves a topic that is deleted, or that the broker no longer lists. As in Java, it doesn't remove
    /// the subscription there. A new subscription starts where
    /// [`subscription_initial_position`](Self::subscription_initial_position) says: from the latest message, it leaves
    /// out what a topic got before the consumer found it. A topic found later that refuses the consumer is logged, and
    /// tried again the next time.
    pub fn topics_pattern(mut self, pattern: impl Into<String>) -> Self {
        self.settings.pattern = Some(pattern.into());
        self
    }

    /// How often the consumer looks for the topics that match its [pattern](Self::topics_pattern), beside those that a
    /// broker tells it of: every 60 s by default, and every second at most.
    pub fn pattern_auto_discovery_period(mut self, period: Duration) -> Self {
        self.settings.pattern_period = period;
        self
    }

    /// Which topics can match the [pattern](Self::topics_pattern): [`RegexSubscriptionMode::PersistentOnly`] by
    /// default.
    pub fn subscription_topics_mode(mut self, mode: RegexSubscriptionMode) -> Self {
        self.settings.pattern_mode = mode;
        self
    }

    /// The subscription: consumers with the same subscription share its messages, as its type says. Required.
    pub fn subscription_name(mut self, name: impl Into<String>) -> Self {
        self.settings.subscription = Some(name.into());
        self
    }

    /// How the subscription's consumers share its messages: [`SubscriptionType::Exclusive`] by default.
    pub fn subscription_type(mut self, subscription_type: SubscriptionType) -> Self {
        self.settings.subscription_type = subscription_type;
        self
    }

    /// Where a new subscription starts: [`SubscriptionInitialPosition::Latest`] by default. An existing subscription
    /// goes on from where it is.
    pub fn subscription_initial_position(mut self, position: SubscriptionInitialPosition) -> Self {
        self.settings.initial_position = position;
        self
    }

    /// The consumer's name. Without one, the consumer is named with five random letters and digits, as in Java.
    pub fn consumer_name(mut self, name: impl Into<String>) -> Self {
        self.settings.consumer_name = Some(name.into());
        self
    }

    /// How many messages the broker may push ahead of the application on each topic: 1000 by default, at least 1.
    /// Java's consumer without a queue, of size 0, isn't supported.
    pub fn receiver_queue_size(mut self, size: u32) -> Self {
        self.settings.receiver_queue_size = size;
        self
    }

    /// How many messages the broker may push ahead of the application on all the partitions of a partitioned topic,
    /// each such topic by itself: 50,000 by default. Each partition takes the
    /// [`receiver_queue_size`](Self::receiver_queue_size), or its share of this if less, though at least 1. One that
    /// comes later takes its share of the count by then, and the others keep theirs, so that they can have more in all.
    pub fn max_total_receiver_queue_size_across_partitions(mut self, size: u32) -> Self {
        self.settings.total_queue_size = size;
        self
    }

    /// How long the application has to acknowledge a message it received before the broker is asked to deliver it
    /// again: [`Duration::ZERO`], the default, for as long as it wants; otherwise 1 s at least. On an Exclusive or
    /// Failover subscription, everything not acknowledged comes again, in order.
    pub fn ack_timeout(mut self, timeout: Duration) -> Self {
        self.settings.ack_timeout = timeout;
        self
    }

    /// How often the consumer looks for messages past the ack timeout, which can thus come that much later: every
    /// second by default, at least every 100 ms.
    pub fn ack_timeout_tick_time(mut self, tick: Duration) -> Self {
        self.settings.ack_timeout_tick = tick;
        self
    }

    /// How long acknowledgments wait to go out together: 100 ms by default. [`Duration::ZERO`] sends each at once.
    pub fn acknowledgment_group_time(mut self, time: Duration) -> Self {
        self.settings.ack_group_time = time;
        self
    }

    /// How many acknowledgments go out together at most, whatever the group time: 1000 by default, at least 1.
    pub fn max_acknowledgment_group_size(mut self, size: usize) -> Self {
        self.settings.max_ack_group_size = size;
        self
    }

    /// How long a negatively acknowledged message waits before the broker is asked to deliver it again: 60 s by
    /// default, 100 ms at least.
    pub fn negative_ack_redelivery_delay(mut self, delay: Duration) -> Self {
        self.settings.negative_ack_delay = delay;
        self
    }

    /// The consumer's priority in a Shared or `Key_Shared` subscription, 0 or more: the broker gives messages to the
    /// consumers of the lowest level first, as long as they have room.
    pub fn priority_level(mut self, level: i32) -> Self {
        self.settings.priority_level = Some(level);
        self
    }

    /// A property sent to the broker with the consumer. Neither the key nor the value may be blank.
    pub fn property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.properties.push((key.into(), value.into()));
        self
    }

    /// A property of the subscription, set when the broker creates it.
    pub fn subscription_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.subscription_properties.push((key.into(), value.into()));
        self
    }

    /// How a [`SubscriptionType::KeyShared`] consumer takes its share of the keys:
    /// [`KeySharedPolicy::auto_split_hash_range`] by default. Only for a `Key_Shared` subscription.
    pub fn key_shared_policy(mut self, policy: KeySharedPolicy) -> Self {
        self.settings.key_shared_policy = Some(policy);
        self
    }

    /// Hears which consumer of a [`SubscriptionType::Failover`] subscription is the active one, on each topic. Only for
    /// a Failover subscription.
    pub fn consumer_event_listener(mut self, listener: impl ConsumerEventListener) -> Self {
        self.listener = Some(Box::new(listener));
        self
    }

    /// Whether the consumer reads the topic as compaction left it: the last message of each key, up to where
    /// compaction got, then every message. Off by default. Only for an Exclusive or Failover subscription of persistent
    /// topics: with a pattern, of [those only](RegexSubscriptionMode::PersistentOnly).
    pub fn read_compacted(mut self, read_compacted: bool) -> Self {
        self.settings.read_compacted = read_compacted;
        self
    }

    /// The next message after a [`seek`](Consumer::seek) to a message is that one, rather than the one after it. After
    /// a seek to the latest position, it is still the first one published from then on.
    pub fn start_message_id_inclusive(mut self) -> Self {
        self.settings.start_inclusive = true;
        self
    }

    /// Whether the broker hears of the messages acknowledged in a batch before all of them are, and then delivers again
    /// only the others, if it keeps track of them: 4.0's brokers don't by default, and ignore such acks. On by
    /// default, as in Java from 4.1. Either way, a batch is acknowledged whole once all its messages are.
    pub fn enable_batch_index_acknowledgment(mut self, enable: bool) -> Self {
        self.settings.batch_index_acks = enable;
        self
    }

    /// Whether the consumer looks up the partition count of each partitioned topic every
    /// [`auto_update_partitions_interval`](Self::auto_update_partitions_interval), and subscribes on the partitions
    /// added since. On by default. With a pattern, it finds them as it does topics, whatever this says.
    pub fn auto_update_partitions(mut self, update: bool) -> Self {
        self.settings.auto_update_partitions = update;
        self
    }

    /// How often the consumer looks up the partition count of each partitioned topic: every 60 s by default.
    pub fn auto_update_partitions_interval(mut self, interval: Duration) -> Self {
        self.settings.auto_update_partitions_interval = interval;
        self
    }

    /// Makes it a reader's consumer: its subscription isn't durable, and needs no name.
    pub(crate) fn reading(mut self, reading: Reading) -> Self {
        self.settings.reading = Some(reading);
        self
    }

    fn options(&self, operation_timeout: Duration) -> Result<(Topics, ConsumerOptions)> {
        self.schema.check_consumer()?;
        consumer_options(&self.settings, self.schema.info(), self.listener.is_some(), operation_timeout)
    }

    fn partitioning(&self) -> Partitioning {
        let Settings { total_queue_size, auto_update_partitions, auto_update_partitions_interval, .. } = self.settings;
        let update_interval = auto_update_partitions.then_some(auto_update_partitions_interval);
        Partitioning { total_queue_size, update_interval }
    }
}

/// What a consumer is on.
enum Topics {
    /// These, by their full names.
    Named(Vec<String>),
    /// Those that a pattern finds.
    Matching(Pattern),
}

/// The pattern that finds the consumer's topics.
fn topics_pattern(pattern: &str, settings: &Settings) -> Result<Pattern> {
    let pattern = TopicsPattern::new(pattern)?;
    let listing = ListTopics {
        namespace: pattern.namespace.clone(),
        mode: match settings.pattern_mode {
            RegexSubscriptionMode::PersistentOnly => Mode::PERSISTENT,
            RegexSubscriptionMode::NonPersistentOnly => Mode::NON_PERSISTENT,
            RegexSubscriptionMode::AllTopics => Mode::ALL,
        },
        pattern: pattern.text.clone(),
        hash: None,
        properties: settings.properties.clone(),
    };
    let period = bounded(settings.pattern_period).max(Duration::from_secs(1));
    Ok(Pattern { listing, matches: Box::new(move |topic| pattern.matches(topic)), period })
}

/// The topics' full names, in the order given. The same name twice counts once, as in the set that Java's builder
/// keeps. Fails if two name the same topic, as Java's consumer does, or a topic and one of its partitions, whose
/// messages the consumer would get twice.
pub(crate) fn topic_names(given: &[String]) -> Result<Vec<String>> {
    if given.is_empty() {
        return Err(invalid("a topic is required, or a pattern".into()));
    }
    let mut once = HashSet::new();
    let given = given.iter().map(|name| name.trim()).filter(|name| once.insert(*name));
    let topics = given.map(|name| normalize_topic(Some(name))).collect::<Result<Vec<_>>>()?;
    let mut names = HashSet::new();
    if let Some(topic) = topics.iter().find(|topic| !names.insert(topic.as_str())) {
        return Err(invalid(format!("the topics have {topic} twice, under two names")));
    }
    let both = topics.iter().find(|topic| partition_of(topic).is_some_and(|(topic, _)| names.contains(topic)));
    if let Some(partition) = both {
        return Err(invalid(format!("the topics have {partition}, and the topic it is a partition of")));
    }
    Ok(topics)
}

/// The topics and the consumer's options, checked as Java's v4 `ConsumerBuilderImpl` and `PulsarClientImpl` check them,
/// though as `subscribe` is called, not as each setting is set. Not generic: one copy serves every schema and client.
fn consumer_options(
    settings: &Settings,
    schema: &SchemaInfo,
    listener: bool,
    operation_timeout: Duration,
) -> Result<(Topics, ConsumerOptions)> {
    let topics = match &settings.pattern {
        None => Topics::Named(topic_names(&settings.topics)?),
        Some(pattern) if settings.topics.is_empty() => Topics::Matching(topics_pattern(pattern, settings)?),
        Some(_) => return Err(invalid("a consumer takes topics by name or a pattern, not both".into())),
    };
    let blank = |text: &str| text.trim().is_empty();
    let subscription = settings.subscription.clone().filter(|name| !blank(name));
    if subscription.is_none() && settings.reading.is_none() {
        return Err(invalid("a subscription name is required".into()));
    }
    let kind = settings.subscription_type;
    // A reader's names the keys that it reads.
    if settings.key_shared_policy.is_some() && kind != SubscriptionType::KeyShared && settings.reading.is_none() {
        return Err(invalid("a Key_Shared policy needs a Key_Shared subscription".into()));
    }
    let single_consumer = matches!(kind, SubscriptionType::Exclusive | SubscriptionType::Failover);
    let persistent = match &topics {
        Topics::Named(topics) => topics.iter().all(|topic| topic.starts_with("persistent://")),
        Topics::Matching(_) => settings.pattern_mode == RegexSubscriptionMode::PersistentOnly,
    };
    if settings.read_compacted && !(single_consumer && persistent) {
        return Err(invalid(
            "reading compacted takes an Exclusive or Failover subscription of persistent topics".into(),
        ));
    }
    if listener && kind != SubscriptionType::Failover {
        return Err(invalid("a consumer event listener needs a Failover subscription".into()));
    }
    if settings.consumer_name.as_deref().is_some_and(blank) {
        return Err(invalid("the consumer name can't be blank".into()));
    }
    if settings.receiver_queue_size == 0 {
        return Err(invalid("the receiver queue size must be at least 1".into()));
    }
    if !settings.ack_timeout.is_zero() && settings.ack_timeout < Duration::from_secs(1) {
        return Err(invalid("the ack timeout must be 0, for none, or at least 1 s".into()));
    }
    if settings.ack_timeout_tick < Duration::from_millis(100) {
        return Err(invalid("the ack timeout tick time must be at least 100 ms".into()));
    }
    if settings.max_ack_group_size == 0 {
        return Err(invalid("the acknowledgment group size must be at least 1".into()));
    }
    if settings.priority_level.is_some_and(|level| level < 0) {
        return Err(invalid("the priority level must be 0 or more".into()));
    }
    if settings.properties.iter().any(|(key, value)| blank(key) || blank(value)) {
        return Err(invalid("a property's key and value can't be blank".into()));
    }
    if settings.auto_update_partitions_interval.is_zero() {
        return Err(invalid("the interval of the partition updates must be above zero".into()));
    }
    let policy = settings.key_shared_policy.clone().unwrap_or_default();
    let key_shared = match policy.ranges {
        None => KeyShared::AutoSplit,
        Some(ranges) => KeyShared::Sticky(StickyRanges::new(ranges).map_err(|e| invalid(e.to_string()))?),
    };
    let options = ConsumerOptions {
        // A reader without one gets it once its topics' partitions are known.
        subscription: subscription.unwrap_or_default(),
        sub_type: match kind {
            SubscriptionType::Exclusive => SubType::Exclusive,
            SubscriptionType::Shared => SubType::Shared,
            SubscriptionType::Failover => SubType::Failover,
            SubscriptionType::KeyShared => SubType::Key_Shared,
        },
        consumer_name: Some(settings.consumer_name.clone().unwrap_or_else(random_name)),
        initial_position: match settings.initial_position {
            SubscriptionInitialPosition::Latest => InitialPosition::Latest,
            SubscriptionInitialPosition::Earliest => InitialPosition::Earliest,
        },
        read_compacted: settings.read_compacted,
        receiver_queue_size: settings.receiver_queue_size,
        ack_group_time: bounded(settings.ack_group_time),
        max_ack_group_size: settings.max_ack_group_size,
        batch_index_acks: settings.batch_index_acks,
        negative_ack_delay: bounded(settings.negative_ack_delay),
        ack_timeout: bounded(settings.ack_timeout),
        ack_timeout_tick: bounded(settings.ack_timeout_tick),
        priority_level: settings.priority_level,
        subscription_properties: settings.subscription_properties.clone(),
        properties: settings.properties.clone(),
        schema: schema.to_proto(),
        operation_timeout,
        start_inclusive: settings.start_inclusive,
        reader_start: settings.reading.as_ref().map(|reading| reading.start),
        key_shared,
        allow_out_of_order_delivery: policy.allow_out_of_order_delivery,
        ..ConsumerOptions::default()
    };
    Ok((topics, options))
}

/// Random bits, to make up a name.
pub(crate) fn random_bits() -> u64 {
    use std::hash::{BuildHasher, RandomState};
    RandomState::new().hash_one(Instant::now())
}

/// Five random letters and digits: the name of a consumer that wasn't given one, as Java's.
fn random_name() -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut bits = random_bits();
    (0..5)
        .map(|_| {
            let char = ALPHABET[(bits % ALPHABET.len() as u64) as usize];
            bits /= ALPHABET.len() as u64;
            char::from(char)
        })
        .collect()
}

impl<T: 'static> ConsumerBuilder<T, ThreadSafe> {
    pub(crate) fn new(client: PulsarClient, schema: Schema<T>) -> Self {
        Self::with(ApiClient::ThreadSafe(client), schema)
    }

    /// Subscribes, on the client's least loaded event loop, and completes once the brokers have taken the consumer: on
    /// every topic, and on every partition of a partitioned one. If one fails, the subscribe does, as the first that
    /// failed, once they have all answered and the consumers of the others are closed. Their subscriptions stay, as in
    /// Java. The error names the topic, or the partition. With a pattern, the topics are those that match now, but for
    /// one deleted meanwhile: there may be none.
    ///
    /// # Errors
    ///
    /// - [`InvalidConfiguration`](ErrorKind::InvalidConfiguration): a setting is invalid, as each setting says: a topic
    ///   is missing, malformed, given under two names or along with one of its own partitions, or a scalable one
    ///   (`topic://`); the pattern doesn't parse, names no namespace, or comes with topics; the subscription name is
    ///   missing; the schema is a key/value schema with a part of [`Schema::auto_consume`], which reads key/value
    ///   messages whole; or the broker refuses the client's certificate.
    /// - [`NotFound`](ErrorKind::NotFound): a topic doesn't exist, and the broker doesn't create it.
    /// - [`Authentication`](ErrorKind::Authentication), [`Authorization`](ErrorKind::Authorization) and
    ///   [`IncompatibleSchema`](ErrorKind::IncompatibleSchema): the broker refused the consumer, or, with a pattern, to
    ///   list the namespace's topics.
    /// - [`ConsumerBusy`](ErrorKind::ConsumerBusy): the subscription doesn't take the consumer: another consumer holds
    ///   an Exclusive subscription, a consumer of another type holds it, or sticky `Key_Shared` ranges overlap another
    ///   consumer's.
    /// - [`Other`](ErrorKind::Other): the broker takes no more connections, or failed otherwise.
    /// - [`Timeout`](ErrorKind::Timeout): the broker didn't take the consumer within the operation timeout, and kept
    ///   failing with errors worth retrying.
    /// - [`AlreadyClosed`](ErrorKind::AlreadyClosed): the client is closed.
    pub async fn subscribe(mut self) -> Result<Consumer<T>> {
        let ApiClient::ThreadSafe(client) = &self.client else { unreachable!() };
        let (topics, options) = self.options(client.core.operation_timeout())?;
        let (partitioning, listener, reading) = (self.partitioning(), self.listener.take(), self.settings.reading);
        let (slot, index) = client.core.place();
        let subscribe = move |local: LocalClient| {
            Box::pin(async move { subscribe_on(&local, topics, options, partitioning, listener, reading).await }) as _
        };
        let (handle, names) = client.core.run_on(index, subscribe).await?;
        Ok(Consumer::new(handle, names, self.schema, Some(slot)))
    }
}

impl<T: 'static> ConsumerBuilder<T, Blocking> {
    pub(crate) fn new_blocking(client: PulsarClient, schema: Schema<T>) -> Self {
        Self::with(ApiClient::ThreadSafe(client), schema)
    }

    /// Subscribes, on the client's least loaded event loop, and blocks until the brokers have taken the consumer: on
    /// every topic, and on every partition of a partitioned one, as the thread-safe API's `subscribe` says.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `subscribe`, above.
    pub fn subscribe(self) -> Result<crate::blocking::Consumer<T>> {
        let builder = ConsumerBuilder::<T, ThreadSafe> {
            client: self.client,
            schema: self.schema,
            settings: self.settings,
            listener: self.listener,
            _api: PhantomData,
        };
        futures_executor::block_on(builder.subscribe()).map(crate::blocking::Consumer::new)
    }
}

impl<T: 'static> ConsumerBuilder<T, Local> {
    pub(crate) fn new_local(client: local::PulsarClient, schema: Schema<T>) -> Self {
        Self::with(ApiClient::Local(client), schema)
    }

    /// Subscribes, on the local client's loop, and completes once the brokers have taken the consumer: on every topic,
    /// and on every partition of a partitioned one, as the thread-safe API's `subscribe` says.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `subscribe`, above.
    pub async fn subscribe(mut self) -> Result<local::Consumer<T>> {
        let ApiClient::Local(client) = &self.client else { unreachable!() };
        let (topics, options) = self.options(client.core().operation_timeout())?;
        let (partitioning, listener, reading) = (self.partitioning(), self.listener.take(), self.settings.reading);
        let (handle, names) = subscribe_on(client.core(), topics, options, partitioning, listener, reading).await?;
        Ok(Consumer::new(handle, names, self.schema, None))
    }
}

/// Subscribes a consumer on `client`'s loop: looks up how many partitions each topic has, or the topics that match the
/// pattern, starts the consumer's task, and waits for the brokers to take the consumer, on every topic and partition.
/// Returns its handle, and its names.
async fn subscribe_on(
    client: &LocalClient,
    topics: Topics,
    mut options: ConsumerOptions,
    partitioning: Partitioning,
    listener: Option<Box<dyn ConsumerEventListener>>,
    reading: Option<Reading>,
) -> Result<(Handle<ClassicConsumer>, Names)> {
    let schemas = writers::wanted(&options);
    let (names, consumer) = match topics {
        Topics::Named(topics) => {
            let partitions = try_join_all(topics.iter().map(|topic| client.partitions(topic, true))).await?;
            let topics: Vec<_> = topics.into_iter().zip(partitions).collect();
            if let Some(reading) = reading {
                reading.settle(&mut options, !matches!(topics[..], [(_, 0)]))?;
            }
            let names = Names::new(&topics, &options);
            (names, ClassicConsumer::new(options, topics, partitioning, Instant::now()))
        }
        Topics::Matching(pattern) => {
            let topics = client.topics(&pattern.listing).await?;
            let (names, total) = (Names::new(&[], &options), partitioning.total_queue_size);
            (names, ClassicConsumer::with_pattern(options, pattern, topics, total, Instant::now()))
        }
    };
    let listener = listener.map(|mut listener| -> Listener {
        Box::new(move |topic, partition, active| {
            if active {
                listener.became_active(topic, partition);
            } else {
                listener.became_inactive(topic, partition);
            }
        })
    });
    // A classic consumer follows no layout: it takes no updates.
    let updates = Box::pin(futures_util::stream::pending());
    let handle = Handle::start(client, consumer, updates, None, listener, schemas).await?;
    Ok((handle, names))
}

/// What a consumer is called: its topic, its subscription and its name.
struct Names {
    topic: String,
    subscription: String,
    consumer_name: String,
    subscription_type: SubType,
    /// Whether it is on several topics, on a partitioned one, or on a pattern: then a message's id must name its topic.
    several: bool,
}

impl Names {
    /// Those of a consumer on `topics`, each with its partition count; none for a pattern, which can find any number.
    /// On several, its own topic is a generated name, as Java's is.
    fn new(topics: &[(String, u32)], options: &ConsumerOptions) -> Self {
        let (topic, several) = match topics {
            [(topic, partitions)] => (topic.clone(), *partitions > 0),
            _ => (format!("MultiTopicsConsumer-{}", random_name()), true),
        };
        Self {
            topic,
            subscription: options.subscription.clone(),
            consumer_name: options.consumer_name.clone().unwrap_or_default(),
            subscription_type: options.sub_type,
            several,
        }
    }
}

/// A consumer on one topic or several. Cheap to clone: clones are the same consumer. `Api` is [`ThreadSafe`] (the
/// default), whose consumer is `Send + Sync`, or [`Local`].
///
/// Dropping the last clone closes the consumer in the background; [`Consumer::close`] waits for the close.
pub struct Consumer<T, Api = ThreadSafe> {
    shared: Arc<Shared>,
    schema: Schema<T>,
    _api: PhantomData<Api>,
}

struct Shared {
    /// Its task's handle, which closes the task as it drops.
    handle: Handle<ClassicConsumer>,
    names: Names,
    /// The thread-safe client's loop, to count the consumer off its load.
    _slot: Option<LoopSlot>,
}

impl<T, Api> Clone for Consumer<T, Api> {
    fn clone(&self) -> Self {
        Self { shared: self.shared.clone(), schema: self.schema.clone(), _api: PhantomData }
    }
}

impl<T, Api> std::fmt::Debug for Consumer<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names = &self.shared.names;
        f.debug_struct("Consumer")
            .field("topic", &names.topic)
            .field("subscription", &names.subscription)
            .field("name", &names.consumer_name)
            .finish_non_exhaustive()
    }
}

impl<T: 'static, Api> Consumer<T, Api> {
    fn new(handle: Handle<ClassicConsumer>, names: Names, schema: Schema<T>, slot: Option<LoopSlot>) -> Self {
        Self { shared: Arc::new(Shared { handle, names, _slot: slot }), schema, _api: PhantomData }
    }

    /// The topic: `persistent://tenant/namespace/name`, partitioned or not. On several topics, or a pattern, a
    /// generated name, as in Java: `MultiTopicsConsumer-` and five random letters and digits. [`Message::topic`] tells
    /// each message's.
    pub fn topic(&self) -> &str {
        &self.shared.names.topic
    }

    pub fn subscription(&self) -> &str {
        &self.shared.names.subscription
    }

    /// The consumer's name: the one it was given, or the one it picked.
    pub fn consumer_name(&self) -> &str {
        &self.shared.names.consumer_name
    }

    /// The next message. Fails only with [`AlreadyClosed`](ErrorKind::AlreadyClosed), once the consumer is closed.
    ///
    /// Receives are answered in the order they are first polled. A receive dropped before it completes loses no
    /// message: the next receive gets it. On several topics, or a partitioned one, they take the messages of each topic
    /// and partition in turn, one at a time.
    pub async fn receive(&self) -> Result<Message<T>> {
        let mut messages = self.shared.handle.receive(1, None).await?;
        Ok(self.message(messages.pop().expect("a receive without a deadline gets its message")))
    }

    /// The next message, or `None` if none comes within `timeout`. Fails only with
    /// [`AlreadyClosed`](ErrorKind::AlreadyClosed), once the consumer is closed.
    pub async fn receive_timeout(&self, timeout: Duration) -> Result<Option<Message<T>>> {
        let deadline = Instant::now() + bounded(timeout);
        let messages = self.shared.handle.receive(1, Some(deadline)).await?;
        Ok(messages.into_iter().next().map(|message| self.message(message)))
    }

    /// Acknowledges a message: the broker won't deliver it again. The ack goes out with the others of its group; the
    /// broker doesn't confirm it.
    ///
    /// The id tells which topic the message is of ([`MessageId::topic`]), as those that the consumer hands out do. On
    /// several topics, a partitioned one or a pattern, one from a producer, or restored from its bytes, must name it
    /// first ([`MessageId::with_topic`]).
    ///
    /// # Errors
    ///
    /// - [`InvalidConfiguration`](ErrorKind::InvalidConfiguration): the id names a topic that the consumer gets no
    ///   messages from, or no longer does, as one of its pattern that was deleted; or it names none, on several topics,
    ///   a partitioned one or a pattern.
    /// - [`AlreadyClosed`](ErrorKind::AlreadyClosed): the consumer is closed.
    pub async fn acknowledge(&self, id: &MessageId) -> Result<()> {
        let MessageId(id, topic) = id.clone();
        let acknowledge = move |consumer: &mut ClassicConsumer, now| consumer.acknowledge(topic.as_deref(), &id, now);
        self.shared.handle.call(acknowledge).await?.map_err(not_owned)
    }

    /// Acknowledges messages, as [`Consumer::acknowledge`] each, with the same errors: then it acknowledges none.
    pub async fn acknowledge_list(&self, ids: &[MessageId]) -> Result<()> {
        let ids: Vec<_> = ids.iter().map(|MessageId(id, topic)| (topic.clone(), *id)).collect();
        let acknowledge = move |consumer: &mut ClassicConsumer, now| consumer.acknowledge_list(&ids, now);
        self.shared.handle.call(acknowledge).await?.map_err(not_owned)
    }

    /// Acknowledges every message up to and including `id`, of its topic, or of its partition on a partitioned topic.
    /// Not on a Shared or `Key_Shared` subscription, whose consumers get messages out of order: there it fails with
    /// [`InvalidConfiguration`](ErrorKind::InvalidConfiguration). Otherwise fails as [`Consumer::acknowledge`].
    pub async fn acknowledge_cumulative(&self, id: &MessageId) -> Result<()> {
        if matches!(self.shared.names.subscription_type, SubType::Shared | SubType::Key_Shared) {
            return Err(invalid("cumulative acks take an Exclusive or Failover subscription".into()));
        }
        let MessageId(id, topic) = id.clone();
        let acknowledge =
            move |consumer: &mut ClassicConsumer, now| consumer.acknowledge_cumulative(topic.as_deref(), &id, now);
        self.shared.handle.call(acknowledge).await?.map_err(not_owned)
    }

    /// Asks for a message again after the negative ack delay: the broker delivers its whole batch again. On an
    /// Exclusive or Failover subscription, everything not acknowledged comes again, in order: everything of the
    /// message's topic, or of its partition on a partitioned topic.
    ///
    /// An id that names a topic the consumer gets no messages from is ignored.
    ///
    /// # Errors
    ///
    /// - [`InvalidConfiguration`](ErrorKind::InvalidConfiguration): on several topics, a partitioned one or a pattern,
    ///   the id names no topic.
    /// - [`AlreadyClosed`](ErrorKind::AlreadyClosed): the consumer is closed.
    pub fn negative_acknowledge(&self, id: &MessageId) -> Result<()> {
        let MessageId(id, topic) = id.clone();
        if topic.is_none() && self.shared.names.several {
            return Err(not_owned(NotOwned::Unnamed));
        }
        let negative_acknowledge = move |consumer: &mut ClassicConsumer, now| {
            let _ = consumer.negative_acknowledge(topic.as_deref(), &id, now);
        };
        self.shared.handle.apply(negative_acknowledge)
    }

    /// Asks the brokers to deliver again every message not acknowledged, on every topic and partition. Fails only with
    /// [`AlreadyClosed`](ErrorKind::AlreadyClosed), once the consumer is closed.
    pub fn redeliver_unacknowledged_messages(&self) -> Result<()> {
        self.shared.handle.apply(|consumer: &mut ClassicConsumer, _| consumer.redeliver_unacknowledged())
    }

    /// Moves the subscription after the message `id`, for all its consumers: the next message received is the one
    /// after it, or is that message itself
    /// ([`start_message_id_inclusive`](ConsumerBuilder::start_message_id_inclusive)). [`MessageId::earliest`] moves it
    /// before the first message, and [`MessageId::latest`] after the last.
    /// The messages received before the seek and not acknowledged yet may come again. See [`Consumer::seek_by_time`]
    /// for the errors.
    ///
    /// On several topics, or a partitioned one, it moves the subscription on the message's topic or partition, which
    /// the id names ([`MessageId::topic`]). The earliest and the latest positions move it on every one, or on the one
    /// they name ([`MessageId::with_topic`]). The messages of the others are kept: Java's client drops them, as of 5.0.
    ///
    /// Fails with [`InvalidConfiguration`](ErrorKind::InvalidConfiguration) too, for an id that
    /// [`Consumer::acknowledge`] refuses.
    pub async fn seek(&self, id: &MessageId) -> Result<()> {
        let MessageId(id, topic) = id.clone();
        self.seek_to(topic, SeekTo::Message(id)).await
    }

    /// Moves the subscription to the first message published at `time` or after, for all its consumers: on every topic
    /// and partition.
    ///
    /// The broker closes the subscription's consumers, then moves it, and they subscribe again. If the consumer isn't
    /// subscribed, the seek waits until it is, up to the operation timeout. On several topics or partitions, the seek
    /// completes once each has, and fails as the first that failed.
    ///
    /// # Errors
    ///
    /// - [`Timeout`](ErrorKind::Timeout): the consumer didn't subscribe within the operation timeout: the seek never
    ///   went out.
    /// - [`Other`](ErrorKind::Other): another seek is under way, or the broker refused the seek.
    /// - [`NotConnected`](ErrorKind::NotConnected): the connection closed before the broker answered: the subscription
    ///   may have moved or not.
    /// - [`AlreadyClosed`](ErrorKind::AlreadyClosed): the consumer is closed, or closed before the broker answered.
    pub async fn seek_by_time(&self, time: SystemTime) -> Result<()> {
        self.seek_to(None, SeekTo::PublishTime(millis(time))).await
    }

    async fn seek_to(&self, topic: Option<Arc<str>>, to: SeekTo) -> Result<()> {
        let seek = move |consumer: &mut ClassicConsumer, now| consumer.seek(topic.as_deref(), to, now);
        self.shared.handle.seek(seek).await.map_err(seek_error)
    }

    /// The id of the last message of each topic, or of each partition of a partitioned one, as Java's
    /// `getLastMessageIds` gives them: in the order the topics were given, or by name with a pattern, and a topic's
    /// partitions by index, but for the topics and partitions added since, which come last. Each names its topic
    /// ([`MessageId::topic`]). Where no message is left, its ledger and its entry are -1, as [`MessageId::earliest`]'s.
    ///
    /// Where the consumer isn't subscribed, as its connection went, it asks once it is again.
    ///
    /// # Errors
    ///
    /// - [`Timeout`](ErrorKind::Timeout): the broker didn't give them all within the operation timeout.
    /// - [`NotConnected`](ErrorKind::NotConnected): a connection closed before the broker answered.
    /// - The broker's refusal, as on a non-persistent topic, which keeps no message.
    /// - [`AlreadyClosed`](ErrorKind::AlreadyClosed): the consumer is closed, or a topic's or a partition's is, as when
    ///   that was deleted.
    pub async fn last_message_ids(&self) -> Result<Vec<MessageId>> {
        let ids =
            self.shared.handle.last_message_ids(|consumer: &mut ClassicConsumer, now| consumer.last_message_ids(now));
        let ids = ids.await.map_err(|error| match error {
            LastMessageIdsError::Closed => closed(),
            LastMessageIdsError::Timeout => {
                Error::new(ErrorKind::Timeout, "the last message ids didn't come within the operation timeout")
            }
            LastMessageIdsError::Failed(error) => failed(error),
        })?;
        Ok(ids.into_iter().map(|(topic, id)| MessageId(id, Some(topic))).collect())
    }

    /// Whether a reader's consumer has a message to read, as [`Reader::has_message_available`] says.
    ///
    /// [`Reader::has_message_available`]: crate::Reader::has_message_available
    pub(crate) async fn has_message_available(&self) -> Result<bool> {
        let handle = &self.shared.handle;
        if handle.has_message(ClassicConsumer::has_message).await? {
            return Ok(true);
        }
        self.last_message_ids().await?;
        if handle.has_message(ClassicConsumer::has_message).await? {
            return Ok(true);
        }
        // An inclusive reader at the latest position moves to the last message of each topic, to read it.
        let last = handle.call(|consumer: &mut ClassicConsumer, _| consumer.last_messages_to_read()).await?;
        if last.is_empty() {
            return Ok(false);
        }
        handle.seek(|consumer: &mut ClassicConsumer, now| consumer.seek_each(last, now)).await.map_err(seek_error)?;
        Ok(true)
    }

    /// Removes the subscription, on every topic and partition, and closes the consumer. The broker lets only the
    /// subscription's last consumer do it. If it is refused on some, the subscription goes on there, and so does the
    /// consumer, and the unsubscribe fails as the first refusal; the others' subscriptions are removed, and their
    /// consumers close.
    ///
    /// # Errors
    ///
    /// - [`NotConnected`](ErrorKind::NotConnected): the consumer isn't subscribed, as it lost its connection and hasn't
    ///   subscribed again yet, or the connection closed before the broker answered.
    /// - The broker's refusal, as when other consumers hold the subscription. The consumer goes on as it was.
    /// - [`AlreadyClosed`](ErrorKind::AlreadyClosed): the consumer is closed, or closed before the broker answered.
    pub async fn unsubscribe(&self) -> Result<()> {
        let unsubscribe = self.shared.handle.unsubscribe(|consumer: &mut ClassicConsumer, _| consumer.unsubscribe());
        unsubscribe.await.map_err(|error| match error {
            UnsubscribeError::Closed => closed(),
            UnsubscribeError::NotSubscribed => Error::new(ErrorKind::NotConnected, "the consumer isn't subscribed"),
            UnsubscribeError::Failed(error) => failed(error),
        })
    }

    /// Closes the consumer: sends the acks waiting, then closes the consumer on the broker. The receives waiting fail
    /// with [`ErrorKind::AlreadyClosed`], and the messages not acknowledged go to the subscription's other consumers,
    /// or to the next one. Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.shared.handle.close().await
    }

    fn message(&self, (message, writer): Delivered) -> Message<T> {
        let id = MessageId(message.id.entry, Some(message.entry.topic.clone()));
        Message { id, message, schema: self.schema.clone(), writer }
    }
}

/// The error of a seek that failed.
fn seek_error(error: SeekError) -> Error {
    match error {
        SeekError::Closed => closed(),
        SeekError::InProgress => Error::new(ErrorKind::Other, "another seek is under way"),
        SeekError::Timeout => {
            Error::new(ErrorKind::Timeout, "the consumer didn't subscribe within the operation timeout")
        }
        SeekError::Failed(error) => failed(error),
        SeekError::NotOwned(error) => not_owned(error),
    }
}

/// The error of an id whose topic the consumer doesn't have.
fn not_owned(error: NotOwned) -> Error {
    invalid(error.to_string())
}

/// The error of a request that the broker refused, or didn't answer: a seek, an unsubscribe, a last message id.
fn failed(error: RegisterError) -> Error {
    match error {
        RegisterError::Unavailable(reason) => Error::new(ErrorKind::NotConnected, reason),
        refused => subscribe_error(refused),
    }
}

fn closed() -> Error {
    Error::new(ErrorKind::AlreadyClosed, "the consumer is closed")
}

/// A message a consumer received, or a reader read. Immutable, and cheap to clone.
pub struct Message<T> {
    /// It names the topic.
    id: MessageId,
    message: ReceivedMessage,
    schema: Schema<T>,
    /// The schema the message was written with, for a schema that decodes with it.
    writer: Writer,
}

impl<T> Clone for Message<T> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            message: self.message.clone(),
            schema: self.schema.clone(),
            writer: self.writer.clone(),
        }
    }
}

impl<T> std::fmt::Debug for Message<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Message")
            .field("id", &self.id)
            .field("key", &self.message.key)
            .field("size", &self.size())
            .finish_non_exhaustive()
    }
}

impl<T> Message<T> {
    /// The value, decoded with the consumer's schema each time. [`Schema::auto_consume`] decodes it with the schema
    /// it was written with, which the consumer fetched before delivering it: a fetch that failed fails here.
    ///
    /// # Errors
    ///
    /// [`Other`](ErrorKind::Other) if the payload doesn't decode with the schema, or the schema it was written with
    /// isn't one this build reads; and the failure of the schema's fetch, such as a [`Timeout`](ErrorKind::Timeout).
    pub fn value(&self) -> Result<T> {
        let writer = self.writer.as_ref().map_err(Clone::clone)?;
        self.schema.decode_with(&self.message.payload, writer.as_deref())
    }

    /// The payload as it came, without a copy.
    pub fn data(&self) -> &[u8] {
        &self.message.payload
    }

    /// The message's id, to acknowledge it or seek to it. It names its topic ([`MessageId::topic`]).
    pub fn id(&self) -> &MessageId {
        &self.id
    }

    pub fn key(&self) -> Option<&str> {
        self.message.key.as_deref()
    }

    /// The properties the producer set, in the order it set them.
    pub fn properties(&self) -> impl Iterator<Item = (&str, &str)> {
        self.message.properties.iter().map(|property| (property.key.as_str(), property.value.as_str()))
    }

    /// When the producer published the message.
    pub fn publish_time(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.message.entry.metadata.publish_time)
    }

    /// The event time the producer set, if any.
    pub fn event_time(&self) -> Option<SystemTime> {
        self.message.event_time.map(|millis| UNIX_EPOCH + Duration::from_millis(millis))
    }

    pub fn sequence_id(&self) -> u64 {
        self.message.sequence_id
    }

    /// The name of the producer that published the message.
    pub fn producer_name(&self) -> &str {
        &self.message.entry.metadata.producer_name
    }

    /// The topic the message came from: `persistent://tenant/namespace/name`, or, on a partitioned topic, its
    /// partition's: `persistent://tenant/namespace/name-partition-<index>`.
    pub fn topic(&self) -> &str {
        self.id.topic().expect("a received message's id names its topic")
    }

    /// How many times the broker delivered the message before, as far as it counted.
    pub fn redelivery_count(&self) -> u32 {
        self.message.redelivery_count
    }

    /// The payload's size, in bytes.
    pub fn size(&self) -> usize {
        self.message.payload.len()
    }

    /// The cluster the message was replicated from, for a replicated message.
    pub fn replicated_from(&self) -> Option<&str> {
        self.message.entry.metadata.replicated_from.as_deref()
    }
}
