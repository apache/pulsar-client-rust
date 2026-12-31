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

//! The Checkpoint consumer (docs/7-api.md §4, docs/6-scalable-topics.md §6).

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use apache_pulsar_core::consumer::handle::Handle;
use apache_pulsar_core::consumer::task::{Controller, Updates};
use apache_pulsar_core::consumer::writers::{self, Delivered};
use apache_pulsar_protocol::checkpoint as wire;
use apache_pulsar_protocol::checkpoint_consumer::CheckpointConsumer as Reader;
use apache_pulsar_protocol::consumer::ConsumerOptions;
use futures_util::Stream;

use super::membership::Membership;
use super::stream::random_name;
use super::{Link, Message, deadline, invalid};
use crate::checkpoint::Checkpoint;
use crate::client::{LoopSlot, PulsarClient};
use crate::config::{Blocking, Local, ThreadSafe};
use crate::error::Result;
use crate::local;
use crate::producer::{ApiClient, normalize_topic};
use crate::schema::{Schema, SchemaInfo};
use crate::watch;

/// Builds a Checkpoint consumer: `client.new_checkpoint_consumer(schema)`. `Api` is [`ThreadSafe`] or [`Local`], as
/// for the client.
#[must_use = "a builder does nothing until `create` is awaited"]
pub struct CheckpointConsumerBuilder<T, Api = ThreadSafe> {
    client: ApiClient,
    schema: Schema<T>,
    settings: Settings,
    _api: PhantomData<Api>,
}

#[derive(Debug, Clone)]
struct Settings {
    topic: Option<String>,
    start: Checkpoint,
    consumer_name: Option<String>,
    group: Option<String>,
}

impl Default for Settings {
    fn default() -> Self {
        // Java's default start.
        Self { topic: None, start: Checkpoint::latest(), consumer_name: None, group: None }
    }
}

/// A member of a group: the group, and the name the member registers under.
type Member = (String, String);

impl<T, Api> std::fmt::Debug for CheckpointConsumerBuilder<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointConsumerBuilder").field("settings", &self.settings).finish_non_exhaustive()
    }
}

impl<T: 'static, Api> CheckpointConsumerBuilder<T, Api> {
    /// The topic: `topic://tenant/namespace/name` for a scalable topic. A `persistent://` name, or the short forms
    /// `tenant/namespace/name` and `name`, address a regular topic through the migration bridge. Required.
    pub fn topic(mut self, topic: impl Into<String>) -> Self {
        self.settings.topic = Some(topic.into());
        self
    }

    /// Where to start reading: [`Checkpoint::latest`] by default, [`Checkpoint::earliest`], or a checkpoint taken
    /// with [`CheckpointConsumer::checkpoint`], which the consumer reads on from.
    ///
    /// At the latest position, the consumer starts at the end of each segment the topic has when it is created. The
    /// segments a split or a merge adds later are read from their start, as are those a restored checkpoint doesn't
    /// name: they hold only messages newer than the start.
    ///
    /// So does a member of a group, with the segments the controller assigns it. It finds the end of a segment when it
    /// gets it: one the topic had when the member was created, but moved to it later, starts after what was published
    /// before the move. One added later is read from its start each time the member gets it, also what this member or
    /// another read of it before. A checkpoint names only the member's segments: restored, it reads the others from
    /// their start.
    pub fn start_position(mut self, start: Checkpoint) -> Self {
        self.settings.start = start;
        self
    }

    /// The consumer's name. Each segment's reader is named `<name>-seg-<id>`; without a name, the brokers pick them.
    ///
    /// A member of a group registers under it with the topic's controller, which gives one that comes back under the
    /// same name within its grace period the same segments. A member without a name gets a random one,
    /// `v5-checkpoint-` and 8 letters and digits, as in Java.
    pub fn consumer_name(mut self, name: impl Into<String>) -> Self {
        self.settings.consumer_name = Some(name.into());
        self
    }

    /// Makes the consumer a member of the group `group` (*client-api* §4.3). The topic's controller spreads the topic's
    /// segments over the members of the group, each segment whole to one member, and moves them as members come and
    /// go. The group keeps nothing on the brokers: each member reads from its own start, and keeps its own checkpoint,
    /// which names only its segments. A key's messages keep their order within a segment, but not across a split or a
    /// merge: nothing orders a group's segments. An empty name is no group.
    pub fn consumer_group(mut self, group: impl Into<String>) -> Self {
        self.settings.group = Some(group.into()).filter(|group| !group.is_empty());
        self
    }

    /// The topic, the readers' options, the start and, for a member of a group, the group and the member's name, once
    /// checked. A member without a name gets one here, which the consumer then reports.
    fn options(
        &mut self,
        operation_timeout: Duration,
    ) -> Result<(String, ConsumerOptions, wire::Checkpoint, Option<Member>)> {
        if self.settings.group.is_some() {
            let name = self.settings.consumer_name.take().filter(|name| !name.is_empty());
            self.settings.consumer_name = Some(name.unwrap_or_else(|| random_name("checkpoint")));
        }
        self.schema.check_consumer()?;
        let (topic, options) = reader_options(&self.settings, self.schema.info(), operation_timeout)?;
        let member = self.settings.group.clone().zip(self.settings.consumer_name.clone());
        Ok((topic, options, self.settings.start.0.clone(), member))
    }
}

/// The topic and the readers' options, once checked. Not generic: one copy serves every schema and client.
fn reader_options(
    settings: &Settings,
    schema: &SchemaInfo,
    operation_timeout: Duration,
) -> Result<(String, ConsumerOptions)> {
    let topic = normalize_topic(settings.topic.as_deref())?;
    let options = ConsumerOptions {
        subscription: reader_subscription(),
        consumer_name: settings.consumer_name.clone(),
        schema: schema.to_proto(),
        operation_timeout,
        ..ConsumerOptions::default()
    };
    Ok((topic, options))
}

/// The name of the readers' subscriptions, which don't outlive them: `reader-` and ten random hex digits, as Java's
/// v4 reader picks one.
fn reader_subscription() -> String {
    use std::hash::{BuildHasher, RandomState};
    let random = RandomState::new().hash_one(Instant::now());
    format!("reader-{:010x}", random & 0xff_ffff_ffff)
}

impl<T: 'static> CheckpointConsumerBuilder<T, ThreadSafe> {
    pub(crate) fn new(client: PulsarClient, schema: Schema<T>) -> Self {
        Self { client: ApiClient::ThreadSafe(client), schema, settings: Settings::default(), _api: PhantomData }
    }

    /// Creates the consumer, on the client's least loaded event loop, with a reader on every segment of the topic, or,
    /// in a group, on every segment the topic's controller assigns it.
    ///
    /// # Errors
    ///
    /// - [`InvalidConfiguration`](crate::ErrorKind::InvalidConfiguration): the topic is missing or malformed, the
    ///   schema is a key/value schema with a part of [`Schema::auto_consume`], which reads key/value messages whole, or
    ///   the broker refuses the client's certificate.
    /// - [`NotFound`](crate::ErrorKind::NotFound): the topic doesn't exist, and the broker doesn't create it.
    /// - [`Authentication`](crate::ErrorKind::Authentication), [`Authorization`](crate::ErrorKind::Authorization) and
    ///   [`UnsupportedBroker`](crate::ErrorKind::UnsupportedBroker), from the brokers.
    /// - [`IncompatibleSchema`](crate::ErrorKind::IncompatibleSchema): the schema isn't compatible with the topic's.
    /// - [`Timeout`](crate::ErrorKind::Timeout): no layout, no answer from the controller, or a segment's reader not
    ///   subscribed, within the operation timeout; [`Connect`](crate::ErrorKind::Connect): the broker that serves the
    ///   topic can't be reached.
    /// - [`Other`](crate::ErrorKind::Other): the controller refused a member of a group, as a 5.0.1 broker does for a
    ///   regular `persistent://` topic until the topic migrates; or the broker takes no more connections.
    /// - [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed): the client is closed.
    pub async fn create(mut self) -> Result<CheckpointConsumer<T>> {
        let ApiClient::ThreadSafe(client) = &self.client else { unreachable!() };
        let client = client.clone();
        let (topic, options, start, member) = self.options(client.operation_timeout())?;
        let (slot, index) = client.place();
        let link = client
            .run_on(index, move |local| Box::pin(async move { create_on(local, topic, options, start, member).await }))
            .await?;
        Ok(CheckpointConsumer::from_link(link, self.schema, self.settings.consumer_name, Some(slot)))
    }
}

impl<T: 'static> CheckpointConsumerBuilder<T, Blocking> {
    pub(crate) fn new_blocking(client: PulsarClient, schema: Schema<T>) -> Self {
        Self { client: ApiClient::ThreadSafe(client), schema, settings: Settings::default(), _api: PhantomData }
    }

    /// Creates the consumer, on the client's least loaded event loop, and blocks until every segment's reader is
    /// subscribed.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `create`, above.
    pub fn create(self) -> Result<crate::blocking::CheckpointConsumer<T>> {
        let builder = CheckpointConsumerBuilder::<T, ThreadSafe> {
            client: self.client,
            schema: self.schema,
            settings: self.settings,
            _api: PhantomData,
        };
        futures_executor::block_on(builder.create()).map(crate::blocking::CheckpointConsumer::new)
    }
}

impl<T: 'static> CheckpointConsumerBuilder<T, Local> {
    pub(crate) fn new_local(client: local::PulsarClient, schema: Schema<T>) -> Self {
        Self { client: ApiClient::Local(client), schema, settings: Settings::default(), _api: PhantomData }
    }

    /// Creates the consumer, on the local client's loop, with a reader on every segment of the topic, or, in a group,
    /// on every segment the topic's controller assigns it.
    ///
    /// # Errors
    ///
    /// As the thread-safe API's `create`, above.
    pub async fn create(mut self) -> Result<CheckpointConsumer<T, Local>> {
        let ApiClient::Local(client) = &self.client else { unreachable!() };
        let client = client.clone();
        let (topic, options, start, member) = self.options(client.operation_timeout())?;
        let link = create_on(client, topic, options, start, member).await?;
        Ok(CheckpointConsumer::from_link(link, self.schema, self.settings.consumer_name, None))
    }
}

/// Creates a Checkpoint consumer on `client`'s loop: opens the topic's layout watch, starts the consumer's task on the
/// first layout, and waits for every segment's reader to be subscribed. A member of a group follows its assignments,
/// not the layouts: it asks for the layout before it registers, and holds no watch.
async fn create_on(
    client: local::PulsarClient,
    topic: String,
    options: ConsumerOptions,
    start: wire::Checkpoint,
    member: Option<Member>,
) -> Result<Link<Reader>> {
    let schemas = writers::wanted(&options);
    let (machine, updates, controller): (_, Updates<Reader>, Option<Box<dyn Controller<Reader>>>) = match member {
        Some((group, name)) => {
            // Not from the loop's watch, which may hold an older layout: at the latest position, the segments made
            // since then would be read from their start, though they were there before the member.
            let layout = watch::latest(&client, &topic, &client.lookup(&topic).await?).await?;
            let reader = Reader::grouped(options, start, &layout, group, name);
            let membership = Membership::new(client.clone(), topic);
            (reader, Box::pin(futures_util::stream::pending()), Some(Box::new(membership)))
        }
        None => {
            let watch = client.watches().open_fresh(&client, &topic).await?;
            (Reader::new(options, start, watch.current(), Instant::now()), Box::pin(watch), None)
        }
    };
    let topic = Arc::from(machine.topic());
    let handle = Handle::start(client.core(), machine, updates, controller, None, schemas).await?;
    Ok(Link { handle, topic })
}

/// A Checkpoint consumer: a reader on every segment of a topic, and no subscription on the brokers (*client-api*
/// §4.3). The application keeps where it is as a [`Checkpoint`] ([`CheckpointConsumer::checkpoint`]), and restores
/// the consumer from it. The messages of a key come in the order they were published, across splits and merges.
/// A member of a group ([`CheckpointConsumerBuilder::consumer_group`]) reads the segments the topic's controller
/// assigns it, and keeps a key's order within a segment only. Cheap to clone: clones are the same consumer. `Api` is
/// [`ThreadSafe`] (the default), whose consumer is `Send + Sync`, or [`Local`].
///
/// Dropping the last clone closes the consumer in the background; [`CheckpointConsumer::close`] waits for the close.
pub struct CheckpointConsumer<T, Api = ThreadSafe> {
    shared: Arc<Shared>,
    schema: Schema<T>,
    _api: PhantomData<Api>,
}

struct Shared {
    link: Link<Reader>,
    consumer_name: Option<String>,
    /// The thread-safe client's loop, to count the consumer off its load.
    _slot: Option<LoopSlot>,
}

impl<T, Api> Clone for CheckpointConsumer<T, Api> {
    fn clone(&self) -> Self {
        Self { shared: self.shared.clone(), schema: self.schema.clone(), _api: PhantomData }
    }
}

impl<T, Api> std::fmt::Debug for CheckpointConsumer<T, Api> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointConsumer").field("topic", &self.shared.link.topic).finish_non_exhaustive()
    }
}

impl<T: 'static, Api> CheckpointConsumer<T, Api> {
    fn from_link(link: Link<Reader>, schema: Schema<T>, consumer_name: Option<String>, slot: Option<LoopSlot>) -> Self {
        let shared = Shared { link, consumer_name, _slot: slot };
        Self { shared: Arc::new(shared), schema, _api: PhantomData }
    }

    /// The topic, as the broker resolved it: `topic://tenant/namespace/name`.
    pub fn topic(&self) -> &str {
        &self.shared.link.topic
    }

    /// The name the consumer was given, if any. A member of a group always has one: the one it was given, or a
    /// random one, which it registered under.
    pub fn consumer_name(&self) -> Option<&str> {
        self.shared.consumer_name.as_deref()
    }

    /// The next message. Fails only with [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed), once the consumer is
    /// closed.
    ///
    /// Receives are answered in the order they are first polled. A receive dropped before it completes loses no
    /// message: the next receive gets it, and checkpoints taken meanwhile don't count it as received.
    pub async fn receive(&self) -> Result<Message<T>> {
        let mut messages = self.shared.link.handle.receive(1, None).await?;
        Ok(self.message(messages.pop().expect("a receive without a deadline gets its message")))
    }

    /// The next message, or `None` if none comes within `timeout`. Fails only with
    /// [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed), once the consumer is closed.
    pub async fn receive_timeout(&self, timeout: Duration) -> Result<Option<Message<T>>> {
        let messages = self.shared.link.handle.receive(1, Some(deadline(timeout))).await?;
        Ok(messages.into_iter().next().map(|message| self.message(message)))
    }

    /// Up to `max` messages: as soon as there are `max`, or once `timeout` passes with those there are, none
    /// included. Fails with [`InvalidConfiguration`](crate::ErrorKind::InvalidConfiguration) if `max` is 0, and with
    /// [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed) once the consumer is closed.
    pub async fn receive_batch(&self, max: usize, timeout: Duration) -> Result<Vec<Message<T>>> {
        if max == 0 {
            return Err(invalid("a batch receive takes at least one message"));
        }
        let messages = self.shared.link.handle.receive(max, Some(deadline(timeout))).await?;
        Ok(messages.into_iter().map(|message| self.message(message)).collect())
    }

    /// The messages, as a stream that ends once the consumer is closed.
    pub fn stream(&self) -> impl Stream<Item = Message<T>> + '_ {
        futures_util::stream::unfold(self, |consumer| async move {
            consumer.receive().await.ok().map(|message| (message, consumer))
        })
    }

    /// Where the application is: for each segment, the last message a receive returned, or where the segment's
    /// reading starts. A consumer created at it reads on from there. It asks nothing of the brokers. Fails only with
    /// [`AlreadyClosed`](crate::ErrorKind::AlreadyClosed), once the consumer is closed.
    pub async fn checkpoint(&self) -> Result<Checkpoint> {
        self.shared.link.handle.call(|reader: &mut Reader, _| Checkpoint(reader.checkpoint())).await
    }

    /// Closes the consumer: closes every segment's reader, and leaves the group. The receives waiting fail with
    /// [`ErrorKind::AlreadyClosed`](crate::ErrorKind::AlreadyClosed). Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.shared.link.handle.close().await
    }

    fn message(&self, message: Delivered) -> Message<T> {
        self.shared.link.message(message, &self.schema)
    }
}
