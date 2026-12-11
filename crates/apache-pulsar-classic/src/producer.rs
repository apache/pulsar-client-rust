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

//! The producer, on a topic that isn't partitioned, with the builder of Java's v4 client (docs/9-classic-api.md
//! §6.1). Each producer's task runs a `ClassicProducer` of the protocol crate, on a loop, through the producer handle
//! of `apache-pulsar-core`.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use apache_pulsar_core::client::LoopSlot;
use apache_pulsar_core::config::bounded;
use apache_pulsar_core::local::LocalClient;
use apache_pulsar_core::producer::handle::Handle;
use apache_pulsar_protocol::classic_producer::ClassicProducer;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::{Batching, OutgoingMessage, ProducerOptions};

use crate::config::{Blocking, Local, ThreadSafe};
use crate::{CompressionType, Error, ErrorKind, MessageId, ProducerAccessMode, PulsarClient, Result, Schema, local};

/// Builds a producer: `client.new_producer(schema)`. `Api` is [`ThreadSafe`], [`Local`] or [`Blocking`], as for the
/// client. The settings and their defaults are Java's v4 `ProducerBuilder`'s.
#[must_use = "a builder does nothing until `create` is called"]
pub struct ProducerBuilder<T, Api = ThreadSafe> {
    client: ApiClient,
    schema: Schema<T>,
    settings: Settings,
    _api: PhantomData<Api>,
}

/// The client a builder creates its producer with.
enum ApiClient {
    ThreadSafe(PulsarClient),
    Local(local::PulsarClient),
}

#[derive(Debug, Clone)]
struct Settings {
    topic: Option<String>,
    name: Option<String>,
    access_mode: ProducerAccessMode,
    send_timeout: Option<Duration>,
    block_if_queue_full: bool,
    initial_sequence_id: Option<i64>,
    properties: Vec<(String, String)>,
    batching: bool,
    batching_max_publish_delay: Duration,
    batching_max_messages: usize,
    batching_max_bytes: usize,
    compression: CompressionType,
    compression_min_size: usize,
}

impl Default for Settings {
    /// Java v4's defaults.
    fn default() -> Self {
        Self {
            topic: None,
            name: None,
            access_mode: ProducerAccessMode::Shared,
            send_timeout: Some(Duration::from_secs(30)),
            block_if_queue_full: false,
            initial_sequence_id: None,
            properties: Vec::new(),
            batching: true,
            batching_max_publish_delay: Duration::from_millis(1),
            batching_max_messages: 1000,
            batching_max_bytes: 128 << 10,
            compression: CompressionType::None,
            compression_min_size: 4 << 10,
        }
    }
}

impl<T, Api> std::fmt::Debug for ProducerBuilder<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProducerBuilder").field("settings", &self.settings).finish_non_exhaustive()
    }
}

impl<T: 'static, Api> ProducerBuilder<T, Api> {
    /// The topic: `persistent://tenant/namespace/name` or `non-persistent://tenant/namespace/name`. Required. The short
    /// forms `tenant/namespace/name`, and `name` in `public/default`, name persistent topics. A partitioned topic fails
    /// `create`: partitioned topics come next.
    ///
    /// The broker keeps no ledger for a non-persistent topic, so the ids of its messages have ledger and entry 0.
    pub fn topic(mut self, topic: impl Into<String>) -> Self {
        self.settings.topic = Some(topic.into());
        self
    }

    /// The producer's name. Without one, the broker picks one ([`Producer::producer_name`]).
    pub fn producer_name(mut self, name: impl Into<String>) -> Self {
        self.settings.name = Some(name.into());
        self
    }

    /// Who may write to the topic: [`ProducerAccessMode::Shared`], the default, or an exclusive mode.
    pub fn access_mode(mut self, mode: ProducerAccessMode) -> Self {
        self.settings.access_mode = mode;
        self
    }

    /// How long a message may wait to be stored; [`Duration::ZERO`] for no limit. 30 s by default. A message that
    /// times out fails alone: the producer stays usable.
    pub fn send_timeout(mut self, timeout: Duration) -> Self {
        self.settings.send_timeout = (!timeout.is_zero()).then_some(bounded(timeout));
        self
    }

    /// At the client's memory limit, whether a send waits for room, or fails with
    /// [`ErrorKind::MemoryBufferFull`], as it does by default. The memory limit is the only bound on what producers
    /// hold.
    pub fn block_if_queue_full(mut self, block: bool) -> Self {
        self.settings.block_if_queue_full = block;
        self
    }

    /// The sequence id before the first message's, for deduplication.
    pub fn initial_sequence_id(mut self, sequence_id: i64) -> Self {
        self.settings.initial_sequence_id = Some(sequence_id);
        self
    }

    /// A property sent to the broker with the producer.
    pub fn property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.properties.push((key.into(), value.into()));
        self
    }

    /// Whether messages are grouped into batches, which the broker stores as one entry. On by default. A batch goes
    /// out once it holds [`batching_max_messages`](Self::batching_max_messages) messages or
    /// [`batching_max_bytes`](Self::batching_max_bytes) of payload, or
    /// [`batching_max_publish_delay`](Self::batching_max_publish_delay) after its first message. A message alone in
    /// its batch is stored as an entry of its own, as are messages with a delivery time or replication clusters.
    pub fn enable_batching(mut self, enable: bool) -> Self {
        self.settings.batching = enable;
        self
    }

    /// How long the first message of a batch waits for others: 1 ms by default.
    pub fn batching_max_publish_delay(mut self, delay: Duration) -> Self {
        self.settings.batching_max_publish_delay = delay;
        self
    }

    /// The most messages in a batch: 1000 by default, 0 for no limit.
    pub fn batching_max_messages(mut self, messages: usize) -> Self {
        self.settings.batching_max_messages = messages;
        self
    }

    /// The most payload bytes in a batch: 128 KiB by default, and at most the broker's largest message, which 0
    /// stands for.
    pub fn batching_max_bytes(mut self, bytes: usize) -> Self {
        self.settings.batching_max_bytes = bytes;
        self
    }

    /// The codec entries are compressed with: [`CompressionType::None`] by default. A codec this build leaves out
    /// fails `create` with [`ErrorKind::InvalidConfiguration`].
    pub fn compression_type(mut self, codec: CompressionType) -> Self {
        self.settings.compression = codec;
        self
    }

    /// The size, in bytes, that an entry's payload must exceed to be compressed: 4 KiB by default.
    pub fn compression_min_msg_body_size(mut self, bytes: usize) -> Self {
        self.settings.compression_min_size = bytes;
        self
    }

    fn options(&self, operation_timeout: Duration) -> Result<ProducerOptions> {
        self.schema.check_producer()?;
        let settings = &self.settings;
        let compression = settings.compression.to_proto();
        #[cfg(not(all(feature = "lz4", feature = "zlib", feature = "zstd", feature = "snappy")))]
        if !apache_pulsar_protocol::compression::supports(compression) {
            let message = format!("this build leaves out the {:?} codec", settings.compression);
            return Err(Error::new(ErrorKind::InvalidConfiguration, message));
        }
        let batching = settings.batching.then_some(Batching {
            max_messages: settings.batching_max_messages,
            max_bytes: settings.batching_max_bytes,
            max_delay: bounded(settings.batching_max_publish_delay),
        });
        Ok(ProducerOptions {
            name: settings.name.clone(),
            access_mode: settings.access_mode.to_proto(),
            send_timeout: settings.send_timeout,
            initial_sequence_id: settings.initial_sequence_id,
            properties: settings.properties.clone(),
            schema: self.schema.info().to_proto(),
            operation_timeout,
            batching,
            compression,
            compression_min_size: settings.compression_min_size,
            // The classic producer sets these.
            classic_entries: true,
            classic_reconnects: true,
        })
    }
}

impl<T: 'static> ProducerBuilder<T, ThreadSafe> {
    pub(crate) fn new(client: PulsarClient, schema: Schema<T>) -> Self {
        Self { client: ApiClient::ThreadSafe(client), schema, settings: Settings::default(), _api: PhantomData }
    }

    /// Creates the producer, on the client's least loaded event loop, once the broker has registered it.
    ///
    /// # Errors
    ///
    /// - [`InvalidConfiguration`](ErrorKind::InvalidConfiguration): the topic is missing, malformed, partitioned or a
    ///   scalable topic's (`topic://`); the schema is one only consumers decode with ([`Schema::auto_consume`]); or
    ///   this build leaves the codec out.
    /// - [`NotFound`](ErrorKind::NotFound): the topic doesn't exist, and the broker doesn't create it.
    /// - [`Authentication`](ErrorKind::Authentication), [`Authorization`](ErrorKind::Authorization),
    ///   [`ProducerBusy`](ErrorKind::ProducerBusy), [`ProducerFenced`](ErrorKind::ProducerFenced),
    ///   [`IncompatibleSchema`](ErrorKind::IncompatibleSchema) and [`TopicTerminated`](ErrorKind::TopicTerminated):
    ///   the broker refused the producer.
    /// - [`Timeout`](ErrorKind::Timeout): the broker didn't register the producer within the operation timeout, and
    ///   kept failing with errors worth retrying.
    /// - [`AlreadyClosed`](ErrorKind::AlreadyClosed): the client is closed.
    pub async fn create(self) -> Result<Producer<T>> {
        let ApiClient::ThreadSafe(client) = &self.client else { unreachable!() };
        let topic = normalize_topic(self.settings.topic.as_deref())?;
        let options = self.options(client.core.operation_timeout())?;
        let block = self.settings.block_if_queue_full;
        let (slot, index) = client.core.place();
        let on_loop = topic.clone();
        let handle = client
            .core
            .run_on(index, move |local| Box::pin(async move { create_on(&local, on_loop, options, block).await }))
            .await?;
        Ok(Producer::new(handle, topic, self.schema, Some(slot)))
    }
}

impl<T: 'static> ProducerBuilder<T, Blocking> {
    pub(crate) fn new_blocking(client: PulsarClient, schema: Schema<T>) -> Self {
        Self { client: ApiClient::ThreadSafe(client), schema, settings: Settings::default(), _api: PhantomData }
    }

    /// Creates the producer, on the client's least loaded event loop, and blocks until the broker has registered it.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `create`, above.
    pub fn create(self) -> Result<crate::blocking::Producer<T>> {
        let builder = ProducerBuilder::<T, ThreadSafe> {
            client: self.client,
            schema: self.schema,
            settings: self.settings,
            _api: PhantomData,
        };
        futures_executor::block_on(builder.create()).map(crate::blocking::Producer::new)
    }
}

impl<T: 'static> ProducerBuilder<T, Local> {
    pub(crate) fn new_local(client: local::PulsarClient, schema: Schema<T>) -> Self {
        Self { client: ApiClient::Local(client), schema, settings: Settings::default(), _api: PhantomData }
    }

    /// Creates the producer, on the local client's loop, once the broker has registered it.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `create`, above.
    pub async fn create(self) -> Result<local::Producer<T>> {
        let ApiClient::Local(client) = &self.client else { unreachable!() };
        let topic = normalize_topic(self.settings.topic.as_deref())?;
        let options = self.options(client.core().operation_timeout())?;
        let handle = create_on(client.core(), topic.clone(), options, self.settings.block_if_queue_full).await?;
        Ok(Producer::new(handle, topic, self.schema, None))
    }
}

/// Creates a producer on `client`'s loop: checks that the topic isn't partitioned, starts the producer's task, and
/// waits for the broker to register it.
async fn create_on(
    client: &LocalClient,
    topic: String,
    options: ProducerOptions,
    block_if_queue_full: bool,
) -> Result<Handle<EntryId>> {
    let partitions = client.partitions(&topic).await?;
    if partitions > 0 {
        let message = format!("{topic} has {partitions} partitions: partitioned topics are not supported yet");
        return Err(Error::new(ErrorKind::InvalidConfiguration, message));
    }
    let producer = ClassicProducer::new(options, topic, Instant::now());
    // A classic producer follows no layout: it takes no updates.
    Handle::start(client, producer, Box::pin(futures_util::stream::pending()), block_if_queue_full).await
}

/// A producer on one topic. Cheap to clone: clones are the same producer. `Api` is [`ThreadSafe`] (the default),
/// whose producer is `Send + Sync`, or [`Local`].
pub struct Producer<T, Api = ThreadSafe> {
    shared: Arc<Shared>,
    schema: Schema<T>,
    _api: PhantomData<Api>,
}

struct Shared {
    /// Its task's handle, which closes the task as it drops.
    handle: Handle<EntryId>,
    topic: String,
    /// The thread-safe client's loop, to count the producer off its load.
    _slot: Option<LoopSlot>,
}

impl<T, Api> Clone for Producer<T, Api> {
    fn clone(&self) -> Self {
        Self { shared: self.shared.clone(), schema: self.schema.clone(), _api: PhantomData }
    }
}

impl<T, Api> std::fmt::Debug for Producer<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Producer")
            .field("topic", &self.shared.topic)
            .field("name", &self.shared.handle.name())
            .finish_non_exhaustive()
    }
}

impl<T: 'static, Api> Producer<T, Api> {
    fn new(handle: Handle<EntryId>, topic: String, schema: Schema<T>, slot: Option<LoopSlot>) -> Self {
        let shared = Shared { handle, topic, _slot: slot };
        Self { shared: Arc::new(shared), schema, _api: PhantomData }
    }

    /// The topic: `persistent://tenant/namespace/name`.
    pub fn topic(&self) -> &str {
        &self.shared.topic
    }

    /// The producer's name, as the broker confirmed it: the one it was given, or one the broker picked.
    pub fn producer_name(&self) -> &str {
        self.shared.handle.name().unwrap_or_default()
    }

    /// The highest sequence id the broker confirmed so far, or the initial one; -1 before any.
    pub fn last_sequence_id(&self) -> i64 {
        self.shared.handle.last_sequence_id()
    }

    /// A message to fill in and send.
    pub fn new_message(&self) -> MessageBuilder<'_, T, Api> {
        MessageBuilder { producer: self, value: None, message: OutgoingMessage::default() }
    }

    /// Sends a message with only a value. See [`MessageBuilder::send`], which fails the same ways.
    pub async fn send(&self, value: T) -> Result<MessageId> {
        self.new_message().value(value).send().await
    }

    /// Waits for every message sent before the call to be stored, and fails if one of them failed. The open batch
    /// goes out at once, without waiting out the batching delay.
    ///
    /// # Errors
    ///
    /// The first failure among those messages, as their sends have it ([`MessageBuilder::send`]), or
    /// [`AlreadyClosed`](ErrorKind::AlreadyClosed) once the producer is closed.
    pub async fn flush(&self) -> Result<()> {
        self.shared.handle.flush().await
    }

    /// Closes the producer: waits for the messages the broker already has, fails those it doesn't have yet with
    /// [`ErrorKind::AlreadyClosed`], and closes the producer on the broker. Later sends fail. Can be called again.
    /// Call [`Producer::flush`] first to publish everything. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.shared.handle.close().await
    }

    async fn dispatch(&self, value: Option<T>, mut message: OutgoingMessage, flush: bool) -> Result<MessageId> {
        let value = value.ok_or_else(|| Error::new(ErrorKind::InvalidConfiguration, "a message needs a value"))?;
        message.payload = self.schema.encode(&value)?;
        self.shared.handle.send(message, flush).await.map(MessageId)
    }
}

/// A message being built: [`Producer::new_message`].
#[must_use = "a message is sent only when `send` is awaited"]
pub struct MessageBuilder<'a, T, Api = ThreadSafe> {
    producer: &'a Producer<T, Api>,
    value: Option<T>,
    message: OutgoingMessage,
}

impl<T, Api> std::fmt::Debug for MessageBuilder<'_, T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MessageBuilder").field("key", &self.message.key).finish_non_exhaustive()
    }
}

impl<T: 'static, Api> MessageBuilder<'_, T, Api> {
    /// The value, encoded with the producer's schema. Required.
    pub fn value(mut self, value: T) -> Self {
        self.value = Some(value);
        self
    }

    /// The key, which a partitioned topic routes by, and a `Key_Shared` subscription dispatches by.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.message.key = Some(key.into());
        self
    }

    pub fn property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.message.properties.push((key.into(), value.into()));
        self
    }

    pub fn event_time(mut self, time: SystemTime) -> Self {
        self.message.event_time = Some(millis(time));
        self
    }

    /// A sequence id for deduplication, instead of the producer's next one.
    pub fn sequence_id(mut self, sequence_id: u64) -> Self {
        self.message.sequence_id = Some(sequence_id);
        self
    }

    /// Delivers the message to consumers no sooner than `delay` from now. Only a Shared or `Key_Shared` subscription
    /// delays it.
    pub fn deliver_after(mut self, delay: Duration) -> Self {
        // As late as the field holds, for a longer delay.
        self.message.deliver_at = Some(i64::try_from(u128::from(now_millis()) + delay.as_millis()).unwrap_or(i64::MAX));
        self
    }

    /// Delivers the message to consumers no sooner than `time`. Only a Shared or `Key_Shared` subscription delays
    /// it.
    pub fn deliver_at(mut self, time: SystemTime) -> Self {
        self.message.deliver_at = Some(millis(time) as i64);
        self
    }

    /// The clusters to replicate the message to, instead of the namespace's.
    pub fn replication_clusters(mut self, clusters: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.message.replicate_to = Some(clusters.into_iter().map(Into::into).collect());
        self
    }

    /// Sends the message, and completes with its id once it is stored.
    ///
    /// The message is queued when the future is first polled, so sends are published in the order their futures are
    /// first polled, which is call order for code that awaits each one or drives them with `buffered`, `FuturesOrdered`
    /// or `join_all`. Dropping the future after its first poll doesn't recall the message: it may still be published.
    /// With batching, on by default, the message waits up to the batching delay (1 ms by default) for others to join
    /// its batch.
    ///
    /// # Errors
    ///
    /// A failed send fails that message only, unless the producer is closed, or ended by its topic.
    ///
    /// - [`InvalidConfiguration`](ErrorKind::InvalidConfiguration): the message has no value.
    /// - [`Other`](ErrorKind::Other): the schema can't encode the value.
    /// - [`MemoryBufferFull`](ErrorKind::MemoryBufferFull): the client's memory limit is reached, and the producer
    ///   doesn't wait for room, as by default ([`ProducerBuilder::block_if_queue_full`]).
    /// - [`MessageTooLarge`](ErrorKind::MessageTooLarge): the message is larger than the broker takes.
    /// - [`Timeout`](ErrorKind::Timeout): the message wasn't stored within the send timeout.
    /// - [`TopicTerminated`](ErrorKind::TopicTerminated) or [`ProducerFenced`](ErrorKind::ProducerFenced): the topic
    ///   was terminated, or a newer exclusive producer took it. That ends the producer: every later send fails the
    ///   same way.
    /// - [`AlreadyClosed`](ErrorKind::AlreadyClosed): the producer is closed, or closed before the broker had the
    ///   message.
    /// - The broker's error, when it deletes the topic, which closes the producer, or refuses the producer for a
    ///   backlog quota as it registers again.
    pub async fn send(self) -> Result<MessageId> {
        self.producer.dispatch(self.value, self.message, false).await
    }

    /// Sends the message with its batch at once, as Java's blocking send does.
    pub(crate) async fn send_and_flush(self) -> Result<MessageId> {
        self.producer.dispatch(self.value, self.message, true).await
    }
}

/// The canonical form of a topic name, as Java's `TopicName.get` gives it: a short name is a `persistent://` topic in
/// `public/default`, or in the namespace given.
fn normalize_topic(topic: Option<&str>) -> Result<String> {
    let topic = topic.ok_or_else(|| invalid("a topic is required".into()))?;
    if let Some((domain, rest)) = topic.split_once("://") {
        return match domain {
            "persistent" | "non-persistent" if rest.split('/').count() >= 3 && !rest.split('/').any(str::is_empty) => {
                Ok(topic.to_string())
            }
            "topic" => Err(invalid(format!("a scalable topic, which the apache-pulsar crate serves: {topic}"))),
            _ => Err(invalid(format!("not a topic name: {topic}"))),
        };
    }
    match topic.split('/').collect::<Vec<_>>()[..] {
        [name] if !name.is_empty() => Ok(format!("persistent://public/default/{name}")),
        [tenant, namespace, name] if ![tenant, namespace, name].contains(&"") => {
            Ok(format!("persistent://{tenant}/{namespace}/{name}"))
        }
        _ => Err(invalid(format!("not a topic name: {topic}"))),
    }
}

fn invalid(message: String) -> Error {
    Error::new(ErrorKind::InvalidConfiguration, message)
}

fn millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

fn now_millis() -> u64 {
    millis(SystemTime::now())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_names() {
        let n = |t: &str| normalize_topic(Some(t));
        assert_eq!(n("persistent://a/b/c").unwrap(), "persistent://a/b/c");
        assert_eq!(n("non-persistent://a/b/c").unwrap(), "non-persistent://a/b/c");
        assert_eq!(n("orders").unwrap(), "persistent://public/default/orders");
        assert_eq!(n("acme/sales/orders").unwrap(), "persistent://acme/sales/orders");
        let bad = ["topic://a/b/c", "segment://a/b/c", "persistent://a/b", "non-persistent://a/b", "persistent://a//c"];
        for bad in bad.into_iter().chain(["a/b", ""]) {
            assert_eq!(n(bad).unwrap_err().kind(), ErrorKind::InvalidConfiguration, "{bad}");
        }
        assert_eq!(normalize_topic(None).unwrap_err().kind(), ErrorKind::InvalidConfiguration);
    }
}
