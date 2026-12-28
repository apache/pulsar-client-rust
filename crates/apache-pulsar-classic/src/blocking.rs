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

//! The blocking API: the thread-safe client, its producers, its consumers and its readers, for code without an async
//! runtime (docs/7-api.md §1).
//!
//! Each call blocks the calling thread until its operation completes. Don't call them from inside an event loop
//! or an async task: block on the thread-safe API's futures there instead.

use std::time::{Duration, SystemTime};

use futures_executor::block_on;

use crate::config::{Blocking, ClientBuilder};
use crate::{Message, MessageId, Result, Schema};

/// A blocking Pulsar client. `Send + Sync`, and cheap to clone.
#[derive(Clone, Debug)]
pub struct PulsarClient {
    inner: crate::PulsarClient,
}

impl PulsarClient {
    pub fn builder() -> ClientBuilder<Blocking> {
        ClientBuilder::default()
    }

    /// A producer that publishes values with `schema`. See [`crate::ProducerBuilder`].
    pub fn new_producer<T: 'static>(&self, schema: Schema<T>) -> crate::ProducerBuilder<T, Blocking> {
        crate::ProducerBuilder::new_blocking(self.inner.clone(), schema)
    }

    /// A consumer that decodes values with `schema`. See [`crate::ConsumerBuilder`].
    pub fn new_consumer<T: 'static>(&self, schema: Schema<T>) -> crate::ConsumerBuilder<T, Blocking> {
        crate::ConsumerBuilder::new_blocking(self.inner.clone(), schema)
    }

    /// A reader that decodes values with `schema`. See [`crate::ReaderBuilder`].
    pub fn new_reader<T: 'static>(&self, schema: Schema<T>) -> crate::ReaderBuilder<T, Blocking> {
        crate::ReaderBuilder::new_blocking(self.inner.clone(), schema)
    }

    /// Closes the client, its producers, its consumers and its readers first. Can be called again.
    pub fn close(&self) -> Result<()> {
        block_on(self.inner.close())
    }
}

impl ClientBuilder<Blocking> {
    /// How many event loops the client runs, each on a thread of its own: Java's I/O threads. 1 by default, where
    /// Java runs one per processor.
    pub fn io_threads(mut self, threads: usize) -> Self {
        self.options.event_loops = threads;
        self
    }

    /// Starts the event loops and creates the client.
    pub fn build(self) -> Result<PulsarClient> {
        let inner = block_on(self.retype::<crate::ThreadSafe>().build())?;
        Ok(PulsarClient { inner })
    }
}

/// A blocking producer. `Send + Sync`, and cheap to clone. See [`crate::Producer`].
pub struct Producer<T> {
    inner: crate::Producer<T>,
}

impl<T> Clone for Producer<T> {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone() }
    }
}

impl<T> std::fmt::Debug for Producer<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl<T: 'static> Producer<T> {
    pub(crate) fn new(inner: crate::Producer<T>) -> Self {
        Self { inner }
    }

    pub fn topic(&self) -> &str {
        self.inner.topic()
    }

    pub fn producer_name(&self) -> &str {
        self.inner.producer_name()
    }

    pub fn last_sequence_id(&self) -> i64 {
        self.inner.last_sequence_id()
    }

    pub fn new_message(&self) -> MessageBuilder<'_, T> {
        MessageBuilder { inner: self.inner.new_message() }
    }

    /// Sends a message with only a value, and returns its id once it is stored. Its batch goes out at once, as with
    /// Java's blocking send: a loop of blocking sends doesn't wait out the batching delay for each.
    pub fn send(&self, value: T) -> Result<MessageId> {
        block_on(self.inner.new_message().value(value).send_and_flush())
    }

    /// Waits for every message sent before the call to be stored.
    pub fn flush(&self) -> Result<()> {
        block_on(self.inner.flush())
    }

    /// See [`crate::Producer::close`].
    pub fn close(&self) -> Result<()> {
        block_on(self.inner.close())
    }
}

/// A message being built: [`Producer::new_message`]. See [`crate::MessageBuilder`].
#[must_use = "a message is sent only by `send`"]
pub struct MessageBuilder<'a, T> {
    inner: crate::MessageBuilder<'a, T>,
}

impl<T> std::fmt::Debug for MessageBuilder<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl<T: 'static> MessageBuilder<'_, T> {
    pub fn value(self, value: T) -> Self {
        Self { inner: self.inner.value(value) }
    }

    pub fn key(self, key: impl Into<String>) -> Self {
        Self { inner: self.inner.key(key) }
    }

    pub fn property(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        Self { inner: self.inner.property(key, value) }
    }

    pub fn event_time(self, time: SystemTime) -> Self {
        Self { inner: self.inner.event_time(time) }
    }

    pub fn sequence_id(self, sequence_id: u64) -> Self {
        Self { inner: self.inner.sequence_id(sequence_id) }
    }

    pub fn deliver_after(self, delay: Duration) -> Self {
        Self { inner: self.inner.deliver_after(delay) }
    }

    pub fn deliver_at(self, time: SystemTime) -> Self {
        Self { inner: self.inner.deliver_at(time) }
    }

    pub fn replication_clusters(self, clusters: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self { inner: self.inner.replication_clusters(clusters) }
    }

    /// Sends the message, and returns its id once it is stored. Its batch goes out at once, as with
    /// [`Producer::send`].
    pub fn send(self) -> Result<MessageId> {
        block_on(self.inner.send_and_flush())
    }
}

/// A blocking consumer. `Send + Sync`, and cheap to clone. See [`crate::Consumer`].
pub struct Consumer<T> {
    inner: crate::Consumer<T>,
}

impl<T> Clone for Consumer<T> {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone() }
    }
}

impl<T> std::fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl<T: 'static> Consumer<T> {
    pub(crate) fn new(inner: crate::Consumer<T>) -> Self {
        Self { inner }
    }

    pub fn topic(&self) -> &str {
        self.inner.topic()
    }

    pub fn subscription(&self) -> &str {
        self.inner.subscription()
    }

    pub fn consumer_name(&self) -> &str {
        self.inner.consumer_name()
    }

    /// Blocks until the next message. See [`crate::Consumer::receive`].
    pub fn receive(&self) -> Result<Message<T>> {
        block_on(self.inner.receive())
    }

    /// Blocks until the next message, or `timeout`. See [`crate::Consumer::receive_timeout`].
    pub fn receive_timeout(&self, timeout: Duration) -> Result<Option<Message<T>>> {
        block_on(self.inner.receive_timeout(timeout))
    }

    /// See [`crate::Consumer::acknowledge`].
    pub fn acknowledge(&self, id: &MessageId) -> Result<()> {
        block_on(self.inner.acknowledge(id))
    }

    /// See [`crate::Consumer::acknowledge_list`].
    pub fn acknowledge_list(&self, ids: &[MessageId]) -> Result<()> {
        block_on(self.inner.acknowledge_list(ids))
    }

    /// See [`crate::Consumer::acknowledge_cumulative`].
    pub fn acknowledge_cumulative(&self, id: &MessageId) -> Result<()> {
        block_on(self.inner.acknowledge_cumulative(id))
    }

    /// See [`crate::Consumer::negative_acknowledge`].
    pub fn negative_acknowledge(&self, id: &MessageId) -> Result<()> {
        self.inner.negative_acknowledge(id)
    }

    /// See [`crate::Consumer::redeliver_unacknowledged_messages`].
    pub fn redeliver_unacknowledged_messages(&self) -> Result<()> {
        self.inner.redeliver_unacknowledged_messages()
    }

    /// Blocks until the subscription moved. See [`crate::Consumer::seek`].
    pub fn seek(&self, id: &MessageId) -> Result<()> {
        block_on(self.inner.seek(id))
    }

    /// Blocks until the subscription moved. See [`crate::Consumer::seek_by_time`].
    pub fn seek_by_time(&self, time: SystemTime) -> Result<()> {
        block_on(self.inner.seek_by_time(time))
    }

    /// Blocks until the broker gave them all. See [`crate::Consumer::last_message_ids`].
    pub fn last_message_ids(&self) -> Result<Vec<MessageId>> {
        block_on(self.inner.last_message_ids())
    }

    /// Blocks until the subscription is removed. See [`crate::Consumer::unsubscribe`].
    pub fn unsubscribe(&self) -> Result<()> {
        block_on(self.inner.unsubscribe())
    }

    /// See [`crate::Consumer::close`].
    pub fn close(&self) -> Result<()> {
        block_on(self.inner.close())
    }
}

/// A blocking reader. `Send + Sync`, and cheap to clone. See [`crate::Reader`].
pub struct Reader<T> {
    consumer: Consumer<T>,
}

impl<T> Clone for Reader<T> {
    fn clone(&self) -> Self {
        Self { consumer: self.consumer.clone() }
    }
}

impl<T> std::fmt::Debug for Reader<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Reader").field(&self.consumer).finish()
    }
}

impl<T: 'static> Reader<T> {
    pub(crate) fn new(consumer: Consumer<T>) -> Self {
        Self { consumer }
    }

    pub fn topic(&self) -> &str {
        self.consumer.topic()
    }

    /// Blocks until the next message. See [`crate::Reader::read_next`].
    pub fn read_next(&self) -> Result<Message<T>> {
        self.consumer.receive()
    }

    /// Blocks until the next message, or `timeout`. See [`crate::Reader::read_next_timeout`].
    pub fn read_next_timeout(&self, timeout: Duration) -> Result<Option<Message<T>>> {
        self.consumer.receive_timeout(timeout)
    }

    /// Blocks until the broker answered, if it has to be asked. See [`crate::Reader::has_message_available`].
    pub fn has_message_available(&self) -> Result<bool> {
        block_on(self.consumer.inner.has_message_available())
    }

    /// Blocks until the reader moved. See [`crate::Reader::seek`].
    pub fn seek(&self, id: &MessageId) -> Result<()> {
        self.consumer.seek(id)
    }

    /// Blocks until the reader moved. See [`crate::Reader::seek_by_time`].
    pub fn seek_by_time(&self, time: SystemTime) -> Result<()> {
        self.consumer.seek_by_time(time)
    }

    /// Blocks until the broker answered. See [`crate::Reader::last_message_ids`].
    pub fn last_message_ids(&self) -> Result<Vec<MessageId>> {
        self.consumer.last_message_ids()
    }

    /// See [`crate::Reader::close`].
    pub fn close(&self) -> Result<()> {
        self.consumer.close()
    }
}
