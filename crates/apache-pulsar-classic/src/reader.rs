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

//! The reader, on one topic, with the builder of Java's v4 client (docs/9-classic-api.md §6.4). As Java's `ReaderImpl`,
//! it is a consumer whose subscription isn't durable, and which acknowledges what it reads.

use std::time::{Duration, SystemTime};

use apache_pulsar_protocol::consumer::NotOwned;

use crate::config::{Blocking, Local, ThreadSafe};
use crate::consumer::{not_owned, random_bits};
use crate::producer::{invalid, normalize_topic};
use crate::{Consumer, ConsumerBuilder, Message, MessageId, PulsarClient, Result, Schema, local};

/// Builds a reader: `client.new_reader(schema)`. `Api` is [`ThreadSafe`], [`Local`] or [`Blocking`], as for the client.
/// The settings and their defaults are Java's v4 `ReaderBuilder`'s; `create` checks them.
#[must_use = "a builder does nothing until `create` is called"]
pub struct ReaderBuilder<T, Api = ThreadSafe> {
    /// The consumer that the reader reads with, but for what follows.
    consumer: ConsumerBuilder<T, Api>,
    topic: Option<String>,
    start: Option<MessageId>,
    subscription: Option<String>,
}

impl<T, Api> std::fmt::Debug for ReaderBuilder<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderBuilder").field("topic", &self.topic).field("start", &self.start).finish_non_exhaustive()
    }
}

impl<T: 'static, Api> ReaderBuilder<T, Api> {
    fn with(consumer: ConsumerBuilder<T, Api>) -> Self {
        Self { consumer, topic: None, start: None, subscription: None }
    }

    /// The topic to read: `persistent://tenant/namespace/name` or `non-persistent://tenant/namespace/name`. Required.
    /// The short forms `tenant/namespace/name`, and `name` in `public/default`, name persistent topics.
    ///
    /// A partitioned topic isn't supported yet, but each of its partitions is, by its name: that of the topic, then
    /// `-partition-<index>`.
    pub fn topic(mut self, topic: impl Into<String>) -> Self {
        self.topic = Some(topic.into());
        self
    }

    /// Where the reader starts: after the message with this id, or at it
    /// ([`start_message_id_inclusive`](Self::start_message_id_inclusive)). [`MessageId::earliest`] is before the first
    /// message that the topic has, and [`MessageId::latest`] after the last: the reader then reads those published from
    /// then on. Required.
    ///
    /// `create` refuses an id that names another topic ([`MessageId::topic`]). If the topic no longer has the message,
    /// the reader starts at the first one after it.
    pub fn start_message_id(mut self, id: MessageId) -> Self {
        self.start = Some(id);
        self
    }

    /// The first message read is the one that the reader starts at, rather than the one after it. So is the next one
    /// after a [`seek`](Reader::seek) to a message.
    ///
    /// For a reader at [`MessageId::latest`], that is the topic's last message, if the application asks for it: see
    /// [`Reader::has_message_available`].
    pub fn start_message_id_inclusive(mut self) -> Self {
        self.consumer = self.consumer.start_message_id_inclusive();
        self
    }

    /// The reader's name, which the topic's stats show. Without one, the reader is named with five random letters and
    /// digits, as in Java.
    pub fn reader_name(mut self, name: impl Into<String>) -> Self {
        self.consumer = self.consumer.consumer_name(name);
        self
    }

    /// The name of the reader's subscription, which lasts as long as the reader: meanwhile, no other reader or consumer
    /// can have it. Without one, it is `reader-` and ten random hexadecimal digits, as in Java.
    pub fn subscription_name(mut self, name: impl Into<String>) -> Self {
        self.subscription = Some(name.into());
        self
    }

    /// How many messages the broker may push ahead of the application: 1000 by default, at least 1. Java's reader
    /// without a queue, of size 0, isn't supported.
    pub fn receiver_queue_size(mut self, size: u32) -> Self {
        self.consumer = self.consumer.receiver_queue_size(size);
        self
    }

    /// The consumer that the reader reads with.
    fn into_consumer(self) -> Result<ConsumerBuilder<T, Api>> {
        let topic = normalize_topic(self.topic.as_deref())?;
        let MessageId(start, named) = self.start.ok_or_else(|| invalid("a start message id is required".into()))?;
        if let Some(named) = named.filter(|named| **named != *topic) {
            return Err(not_owned(NotOwned::Topic(named.to_string())));
        }
        let given = self.subscription.filter(|name| !name.trim().is_empty());
        let subscription = given.unwrap_or_else(|| format!("reader-{:010x}", random_bits() >> 24));
        Ok(self.consumer.topic(topic).subscription_name(subscription).reading_from(start))
    }
}

impl<T: 'static> ReaderBuilder<T, ThreadSafe> {
    pub(crate) fn new(client: PulsarClient, schema: Schema<T>) -> Self {
        Self::with(ConsumerBuilder::new(client, schema))
    }

    /// Creates the reader, on the client's least loaded event loop, and completes once the broker has taken it.
    ///
    /// # Errors
    ///
    /// - [`InvalidConfiguration`](crate::ErrorKind::InvalidConfiguration): a setting is invalid, as each setting says:
    ///   the topic or the start is missing, the topic is malformed, a scalable one (`topic://`) or a partitioned one,
    ///   or the start's id names another topic; or the schema is a key/value schema with a part of
    ///   [`Schema::auto_consume`], which reads key/value messages whole.
    /// - [`NotFound`](crate::ErrorKind::NotFound): the topic doesn't exist, and the broker doesn't create it.
    /// - [`Authentication`](crate::ErrorKind::Authentication), [`Authorization`](crate::ErrorKind::Authorization) and
    ///   [`IncompatibleSchema`](crate::ErrorKind::IncompatibleSchema): the broker refused the reader.
    /// - [`ConsumerBusy`](crate::ErrorKind::ConsumerBusy): another reader has the subscription's name.
    /// - [`Other`](crate::ErrorKind::Other): a consumer's subscription has that name, or the broker failed otherwise.
    /// - [`Timeout`](crate::ErrorKind::Timeout): the broker didn't take the reader within the operation timeout, and
    ///   kept failing with errors worth retrying.
    /// - [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed): the client is closed.
    pub async fn create(self) -> Result<Reader<T>> {
        Ok(Reader { consumer: self.into_consumer()?.subscribe().await? })
    }
}

impl<T: 'static> ReaderBuilder<T, Blocking> {
    pub(crate) fn new_blocking(client: PulsarClient, schema: Schema<T>) -> Self {
        Self::with(ConsumerBuilder::new_blocking(client, schema))
    }

    /// Creates the reader, on the client's least loaded event loop, and blocks until the broker has taken it.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `create`, above.
    pub fn create(self) -> Result<crate::blocking::Reader<T>> {
        self.into_consumer()?.subscribe().map(crate::blocking::Reader::new)
    }
}

impl<T: 'static> ReaderBuilder<T, Local> {
    pub(crate) fn new_local(client: local::PulsarClient, schema: Schema<T>) -> Self {
        Self::with(ConsumerBuilder::new_local(client, schema))
    }

    /// Creates the reader, on the local client's loop, and completes once the broker has taken it.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `create`, above.
    pub async fn create(self) -> Result<local::Reader<T>> {
        Ok(Reader { consumer: self.into_consumer()?.subscribe().await? })
    }
}

/// Reads the messages of a topic, from where the application chooses, without a subscription that outlives it: to go on
/// later from where it stopped, the application keeps the id of the last message it read. Cheap to clone: clones are
/// the same reader. `Api` is [`ThreadSafe`] (the default), whose reader is `Send + Sync`, or [`Local`].
///
/// A reader that loses its connection goes on after the last message that it read, or from where it started if it read
/// none yet: at [`MessageId::latest`], it still reads what was published meanwhile, which Java's client skips.
///
/// Dropping the last clone closes the reader in the background; [`Reader::close`] waits for the close.
pub struct Reader<T, Api = ThreadSafe> {
    pub(crate) consumer: Consumer<T, Api>,
}

impl<T, Api> Clone for Reader<T, Api> {
    fn clone(&self) -> Self {
        Self { consumer: self.consumer.clone() }
    }
}

impl<T, Api> std::fmt::Debug for Reader<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Reader").field(&self.consumer).finish()
    }
}

impl<T: 'static, Api> Reader<T, Api> {
    /// The topic: `persistent://tenant/namespace/name`.
    pub fn topic(&self) -> &str {
        self.consumer.topic()
    }

    /// The next message, once there is one. Fails only with [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed), once
    /// the reader is closed.
    ///
    /// As in Java, the broker hears how far the reader is, and shows it in the topic's stats. Reads are answered in the
    /// order they are first polled. A read dropped before it completes loses no message: the next one gets it.
    pub async fn read_next(&self) -> Result<Message<T>> {
        self.consumer.receive().await
    }

    /// The next message, or `None` if none comes within `timeout`. Fails only with
    /// [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed), once the reader is closed.
    pub async fn read_next_timeout(&self, timeout: Duration) -> Result<Option<Message<T>>> {
        self.consumer.receive_timeout(timeout).await
    }

    /// Whether the topic has a message for the next read: one that came already, or, as the broker tells, one after the
    /// last message read, or after where the reader started or was moved to since. Reading until there is none reads
    /// what the topic had as the broker was last asked. As in Java, a read may have to wait all the same: the broker
    /// keeps no message for a reader, and may have dropped that one since.
    ///
    /// A reader at [`MessageId::latest`], as it started or was moved there, that starts at a message rather than after
    /// it ([`ReaderBuilder::start_message_id_inclusive`]), has the topic's last message to read, as in Java: if it read
    /// nothing since, this moves it there. Without this call, it reads only what is published from then on.
    ///
    /// # Errors
    ///
    /// - [`Timeout`](crate::ErrorKind::Timeout): the broker didn't answer within the operation timeout.
    /// - [`NotConnected`](crate::ErrorKind::NotConnected): the connection closed before the broker answered.
    /// - The broker's refusal: a non-persistent topic, which keeps no message, has no last one to compare with. There,
    ///   this only tells of a message that came already.
    /// - [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed): the reader is closed.
    pub async fn has_message_available(&self) -> Result<bool> {
        self.consumer.has_message_available().await
    }

    /// Moves the reader after the message `id`: the next message read is the one after it, or is that message itself
    /// ([`start_message_id_inclusive`](ReaderBuilder::start_message_id_inclusive)). [`MessageId::earliest`] moves it
    /// before the first message, and [`MessageId::latest`] after the last. See [`Reader::seek_by_time`] for the errors.
    ///
    /// Fails with [`InvalidConfiguration`](crate::ErrorKind::InvalidConfiguration) too, for an id that names another
    /// topic ([`MessageId::topic`]).
    pub async fn seek(&self, id: &MessageId) -> Result<()> {
        self.consumer.seek(id).await
    }

    /// Moves the reader to the first message published at `time` or after.
    ///
    /// If the reader isn't connected, the seek waits until it is, up to the operation timeout. A non-persistent topic
    /// keeps no message to go back to: there, a seek does nothing.
    ///
    /// # Errors
    ///
    /// - [`Timeout`](crate::ErrorKind::Timeout): the seek couldn't go out within the operation timeout, or the reader
    ///   couldn't learn where it led.
    /// - [`Other`](crate::ErrorKind::Other): another seek is under way, or the broker refused the seek.
    /// - [`NotConnected`](crate::ErrorKind::NotConnected): the connection closed before the broker answered: the reader
    ///   may have moved or not.
    /// - [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed): the reader is closed, or closed before the broker
    ///   answered.
    pub async fn seek_by_time(&self, time: SystemTime) -> Result<()> {
        self.consumer.seek_by_time(time).await
    }

    /// The id of the topic's last message, the only one in the list, as Java's `getLastMessageIds` gives it. It names
    /// the topic ([`MessageId::topic`]). If the topic has no message, its ledger and its entry are -1, as
    /// [`MessageId::earliest`]'s.
    ///
    /// # Errors
    ///
    /// As [`Reader::has_message_available`]. On a non-persistent topic, it always fails.
    pub async fn last_message_ids(&self) -> Result<Vec<MessageId>> {
        self.consumer.last_message_ids().await
    }

    /// Closes the reader, and its subscription with it. The reads waiting fail with
    /// [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed). Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.consumer.close().await
    }
}
