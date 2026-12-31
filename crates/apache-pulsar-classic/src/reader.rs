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

//! The reader, on one topic or several, partitioned or not, with the builder of Java's v4 client
//! (docs/9-classic-api.md §6.4). As Java's `ReaderImpl` and `MultiTopicsReaderImpl`, it is a consumer whose
//! subscription isn't durable, and which acknowledges what it reads.

use std::ops::RangeInclusive;
use std::time::{Duration, SystemTime};

use apache_pulsar_protocol::consumer::{ConsumerOptions, ReaderStart};
use apache_pulsar_protocol::message_id::EntryId;

use crate::config::{Blocking, Local, ThreadSafe};
use crate::consumer::{random_bits, topic_names};
use crate::producer::invalid;
use crate::{Consumer, ConsumerBuilder, KeySharedPolicy, Message, MessageId, PulsarClient, Result, Schema, local};

/// Builds a reader: `client.new_reader(schema)`. `Api` is [`ThreadSafe`], [`Local`] or [`Blocking`], as for the client.
/// The settings and their defaults are Java's v4 `ReaderBuilder`'s; `create` checks them.
#[must_use = "a builder does nothing until `create` is called"]
pub struct ReaderBuilder<T, Api = ThreadSafe> {
    /// The consumer that the reader reads with, but for what follows.
    consumer: ConsumerBuilder<T, Api>,
    topics: Vec<String>,
    start: Option<MessageId>,
    rollback: Option<Duration>,
    role_prefix: Option<String>,
}

impl<T, Api> std::fmt::Debug for ReaderBuilder<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderBuilder")
            .field("topics", &self.topics)
            .field("start", &self.start)
            .finish_non_exhaustive()
    }
}

impl<T: 'static, Api> ReaderBuilder<T, Api> {
    fn with(consumer: ConsumerBuilder<T, Api>) -> Self {
        Self { consumer, topics: Vec::new(), start: None, rollback: None, role_prefix: None }
    }

    /// The topic to read: `persistent://tenant/namespace/name` or `non-persistent://tenant/namespace/name`. The short
    /// forms `tenant/namespace/name`, and `name` in `public/default`, name persistent topics. Of a partitioned topic,
    /// the reader reads every partition, or a single one by its name: that of the topic, then `-partition-<index>`.
    ///
    /// Required, or [`topics`](Self::topics). As in Java, it takes the place of the topics given before.
    pub fn topic(mut self, topic: impl Into<String>) -> Self {
        self.topics = vec![topic.into()];
        self
    }

    /// Topics to read, beside those given before: the reader reads the messages of them all, and of their partitions,
    /// in turn, each topic's or partition's in order. The same name again counts once. `create` refuses a topic given
    /// under two names, or along with one of its own partitions.
    pub fn topics(mut self, topics: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.topics.extend(topics.into_iter().map(Into::into));
        self
    }

    /// Where the reader starts: after the message with this id, or at it
    /// ([`start_message_id_inclusive`](Self::start_message_id_inclusive)). [`MessageId::earliest`] is before the first
    /// message that the topic has, and [`MessageId::latest`] after the last: the reader then reads those published from
    /// then on. Required, unless the reader starts
    /// [some time back](Self::start_message_from_rollback_duration).
    ///
    /// On several topics, or a partitioned one, the reader starts at the earliest or the latest position of each topic
    /// and partition: `create` refuses a message's id, which is of one of them. To go on from where it stopped, an
    /// application [seeks](Reader::seek) with the id of the last message that it read of each.
    ///
    /// `create` refuses an id that names another topic too ([`MessageId::topic`]). If the topic no longer has the
    /// message, the reader starts at the first one after it.
    pub fn start_message_id(mut self, id: MessageId) -> Self {
        self.start = Some(id);
        self
    }

    /// The reader starts some time back, instead of at a [message id](Self::start_message_id): at the first message
    /// published `duration` ago or since, of each topic and partition. The broker counts back from when it takes the
    /// reader, in whole seconds, at least 1: what `duration` has beyond them is left out.
    ///
    /// A non-persistent topic keeps no message to go back to.
    pub fn start_message_from_rollback_duration(mut self, duration: Duration) -> Self {
        self.rollback = Some(duration);
        self
    }

    /// The first message read is the one that the reader starts at, rather than the one after it. So is the next one
    /// after a [`seek`](Reader::seek) to a message.
    ///
    /// For a reader at [`MessageId::latest`], that is the last message of each topic and partition, if the application
    /// asks for it: see [`Reader::has_message_available`].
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
    /// can have it. Without one, it is `reader-` and ten random hexadecimal digits, or `multiTopicsReader-` and those
    /// for a reader of several topics, or of a partitioned one, as in Java.
    pub fn subscription_name(mut self, name: impl Into<String>) -> Self {
        self.consumer = self.consumer.subscription_name(name);
        self
    }

    /// What the name of the reader's subscription starts with, before a `-`, if the reader is given
    /// [none](Self::subscription_name). A namespace can require that a role's subscriptions have names that start with
    /// the role's.
    pub fn subscription_role_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.role_prefix = Some(prefix.into());
        self
    }

    /// How many messages the broker may push ahead of the application on each topic: 1000 by default, at least 1. The
    /// partitions of a partitioned topic share 50,000, if that is less. Java's reader without a queue, of size 0, isn't
    /// supported.
    pub fn receiver_queue_size(mut self, size: u32) -> Self {
        self.consumer = self.consumer.receiver_queue_size(size);
        self
    }

    /// Whether the reader reads the topics as compaction left them: the last message of each key, up to where
    /// compaction got, then every message. Off by default. Only for persistent topics.
    pub fn read_compacted(mut self, read_compacted: bool) -> Self {
        self.consumer = self.consumer.read_compacted(read_compacted);
        self
    }

    /// The reader reads only the messages whose key has its hash, in `0..=65535`, in one of `ranges`: those that a
    /// [`KeySharedPolicy::sticky_hash_range`] takes. `create` checks the ranges first: at least one, none empty, no two
    /// sharing a hash.
    ///
    /// The broker leaves the other messages out, as it reads them, by the entry: a batch goes by the key of its first
    /// message, and a message without a key by its producer's name and its sequence id. The reader can't tell that
    /// those left are none of its own: while the topic's last message is one, [`Reader::has_message_available`] is true
    /// and the read after it waits, as in Java. [`Reader::read_next_timeout`] ends such a wait. On a non-persistent
    /// topic, the broker leaves none out.
    pub fn key_hash_range(mut self, ranges: impl IntoIterator<Item = RangeInclusive<u16>>) -> Self {
        self.consumer = self.consumer.key_shared_policy(KeySharedPolicy::sticky_hash_range(ranges));
        self
    }

    /// Whether the reader looks up the partition count of each partitioned topic every
    /// [`auto_update_partitions_interval`](Self::auto_update_partitions_interval), and reads the partitions added
    /// since. It [starts](Self::start_message_id) there as it did on the others, but as of when it finds them: at the
    /// latest position, or some time back, it leaves out what they got before. On by default.
    pub fn auto_update_partitions(mut self, update: bool) -> Self {
        self.consumer = self.consumer.auto_update_partitions(update);
        self
    }

    /// How often the reader looks up the partition count of each partitioned topic: every 60 s by default.
    pub fn auto_update_partitions_interval(mut self, interval: Duration) -> Self {
        self.consumer = self.consumer.auto_update_partitions_interval(interval);
        self
    }

    /// The consumer that the reader reads with.
    fn into_consumer(self) -> Result<ConsumerBuilder<T, Api>> {
        if self.topics.is_empty() {
            return Err(invalid("a topic is required".into()));
        }
        let topics = topic_names(&self.topics)?;
        if self.start.is_none() && self.rollback.is_none() {
            return Err(invalid("a start message id is required, or a rollback duration".into()));
        }
        let MessageId(id, named) = self.start.unwrap_or(MessageId::earliest());
        if let Some(named) = named.filter(|named| !matches!(&topics[..], [topic] if **topic == **named)) {
            return Err(invalid(format!("the start message id names {named}, which isn't the reader's only topic")));
        }
        let start = match self.rollback.map(|duration| duration.as_secs()) {
            None => ReaderStart::Message(id),
            // As Java's, it takes the earliest position beside, which says nothing more.
            Some(_) if id != EntryId::EARLIEST => {
                return Err(invalid("a reader starts at a message id, or some time back, not both".into()));
            }
            Some(0) => return Err(invalid("the rollback duration must be at least 1 s".into())),
            Some(seconds) => ReaderStart::Ago { seconds },
        };
        let role = self.role_prefix.filter(|role| !role.trim().is_empty());
        let reading = Reading { start, name_prefix: role.map_or(String::new(), |role| role + "-") };
        Ok(self.consumer.topics(topics).reading(reading))
    }
}

/// What a reader asks of its consumer.
#[derive(Debug, Clone)]
pub(crate) struct Reading {
    pub(crate) start: ReaderStart,
    /// What the subscription's name starts with, if the reader was given none.
    name_prefix: String,
}

impl Reading {
    /// Completes the options of the consumer, once it is known whether it is on several topics or partitions.
    pub(crate) fn settle(self, options: &mut ConsumerOptions, several: bool) -> Result<()> {
        let message = |id| id != EntryId::EARLIEST && id != EntryId::LATEST;
        if several && matches!(self.start, ReaderStart::Message(id) if message(id)) {
            let at = "the earliest or the latest position, or some time back, not at a message";
            return Err(invalid(format!("a reader of several topics, or of a partitioned one, starts at {at}")));
        }
        if options.subscription.is_empty() {
            let kind = if several { "multiTopicsReader" } else { "reader" };
            options.subscription = format!("{}{kind}-{:010x}", self.name_prefix, random_bits() >> 24);
        }
        Ok(())
    }
}

impl<T: 'static> ReaderBuilder<T, ThreadSafe> {
    pub(crate) fn new(client: PulsarClient, schema: Schema<T>) -> Self {
        Self::with(ConsumerBuilder::new(client, schema))
    }

    /// Creates the reader, on the client's least loaded event loop, and completes once the brokers have taken it: on
    /// every topic, and on every partition of a partitioned one. If one fails, the create does, as the first that
    /// failed, once they have all answered and nothing of the reader is left on the others. The error names the topic,
    /// or the partition.
    ///
    /// # Errors
    ///
    /// - [`InvalidConfiguration`](crate::ErrorKind::InvalidConfiguration): a setting is invalid, as each setting says:
    ///   a topic or the start is missing; a topic is malformed, given under two names or along with one of its own
    ///   partitions, or a scalable one (`topic://`); the start is a message on several topics, or on a partitioned one;
    ///   the schema is a key/value schema with a part of [`Schema::auto_consume`], which reads key/value messages
    ///   whole; or the broker refuses the client's certificate.
    /// - [`NotFound`](crate::ErrorKind::NotFound): a topic doesn't exist, and the broker doesn't create it.
    /// - [`Authentication`](crate::ErrorKind::Authentication), [`Authorization`](crate::ErrorKind::Authorization) and
    ///   [`IncompatibleSchema`](crate::ErrorKind::IncompatibleSchema): the broker refused the reader.
    /// - [`ConsumerBusy`](crate::ErrorKind::ConsumerBusy): another reader has the subscription's name.
    /// - [`Other`](crate::ErrorKind::Other): a consumer's subscription has that name, or the broker takes no more
    ///   connections, or failed otherwise.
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

    /// Creates the reader, on the client's least loaded event loop, and blocks until the brokers have taken it.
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

    /// Creates the reader, on the local client's loop, and completes once the brokers have taken it.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `create`, above.
    pub async fn create(self) -> Result<local::Reader<T>> {
        Ok(Reader { consumer: self.into_consumer()?.subscribe().await? })
    }
}

/// Reads the messages of a topic, or of several, from where the application chooses, without a subscription that
/// outlives it: to go on later from where it stopped, the application keeps the id of the last message it read, of each
/// topic, and of each partition of a partitioned one. Cheap to clone: clones are the same reader. `Api` is
/// [`ThreadSafe`] (the default), whose reader is `Send + Sync`, or [`Local`].
///
/// A reader that loses its connection to a topic goes on there after the last message that it read, or from where it
/// started if it read none yet: at [`MessageId::latest`], it still reads what was published meanwhile, which Java's
/// client skips.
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
    /// The topic: `persistent://tenant/namespace/name`, partitioned or not. On several topics, a generated name, as in
    /// Java: `MultiTopicsConsumer-` and five random letters and digits. [`Message::topic`] tells each message's.
    pub fn topic(&self) -> &str {
        self.consumer.topic()
    }

    /// The next message, once there is one. Fails only with [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed), once
    /// the reader is closed.
    ///
    /// As in Java, the broker hears how far the reader is, and shows it in the topic's stats. Reads are answered in the
    /// order they are first polled. A read dropped before it completes loses no message: the next one gets it. On
    /// several topics, or a partitioned one, they take the messages of each topic and partition in turn, one at a time.
    pub async fn read_next(&self) -> Result<Message<T>> {
        self.consumer.receive().await
    }

    /// The next message, or `None` if none comes within `timeout`. Fails only with
    /// [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed), once the reader is closed.
    pub async fn read_next_timeout(&self, timeout: Duration) -> Result<Option<Message<T>>> {
        self.consumer.receive_timeout(timeout).await
    }

    /// Whether there is a message for the next read: one that came already, or, as the broker tells, one after the last
    /// message read, or after where the reader started or was moved to since, on one of its topics or partitions.
    /// Reading until there is none reads what they had as the broker was last asked. As in Java, a read may have to
    /// wait all the same: the broker keeps no message for a reader, and may have dropped that one since, or left it
    /// out, as one that isn't of the reader's [keys](ReaderBuilder::key_hash_range).
    ///
    /// A reader at [`MessageId::latest`], as it started or was moved there, that starts at a message rather than after
    /// it ([`ReaderBuilder::start_message_id_inclusive`]), has the last message to read of each topic and partition, as
    /// in Java: where it read nothing since, this moves it there. Without this call, it reads only what is published
    /// from then on.
    ///
    /// # Errors
    ///
    /// - [`Timeout`](crate::ErrorKind::Timeout): the broker didn't answer for each within the operation timeout.
    /// - [`NotConnected`](crate::ErrorKind::NotConnected): the connection closed before the broker answered.
    /// - The broker's refusal: a non-persistent topic, which keeps no message, has no last one to compare with. With
    ///   such a topic, this only tells of a message that came already.
    /// - [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed): the reader is closed.
    pub async fn has_message_available(&self) -> Result<bool> {
        self.consumer.has_message_available().await
    }

    /// Moves the reader after the message `id`: the next message read is the one after it, or is that message itself
    /// ([`start_message_id_inclusive`](ReaderBuilder::start_message_id_inclusive)). [`MessageId::earliest`] moves it
    /// before the first message, and [`MessageId::latest`] after the last. See [`Reader::seek_by_time`] for the errors.
    ///
    /// On several topics, or a partitioned one, it moves the reader on the message's topic or partition, which the id
    /// names ([`MessageId::topic`]), as those of the messages read do. The earliest and the latest positions move it on
    /// every one, or on the one they name ([`MessageId::with_topic`]). To go on from an id that it kept of each, an
    /// application makes these seeks one after the other: while one is under way, another fails.
    ///
    /// Fails with [`InvalidConfiguration`](crate::ErrorKind::InvalidConfiguration) too, for an id that names a topic
    /// that isn't the reader's, or that names none where it must.
    pub async fn seek(&self, id: &MessageId) -> Result<()> {
        self.consumer.seek(id).await
    }

    /// Moves the reader to the first message published at `time` or after, on every topic and partition.
    ///
    /// If the reader isn't connected, the seek waits until it is, up to the operation timeout. On several topics or
    /// partitions, it completes once each is done, and fails as the first that failed. A non-persistent topic keeps no
    /// message to go back to: there, a seek does nothing.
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

    /// The id of the last message of each topic, or of each partition of a partitioned one, as Java's
    /// `getLastMessageIds` gives them: in the order the topics were given, and a topic's partitions by index, but for
    /// those added since, which come last. Each names its topic ([`MessageId::topic`]). Where there is no message, its
    /// ledger and its entry are -1, as [`MessageId::earliest`]'s.
    ///
    /// # Errors
    ///
    /// As [`Reader::has_message_available`]. With a non-persistent topic, it always fails.
    pub async fn last_message_ids(&self) -> Result<Vec<MessageId>> {
        self.consumer.last_message_ids().await
    }

    /// Closes the reader, and its subscription with it, on every topic. The reads waiting fail with
    /// [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed). Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.consumer.close().await
    }
}
