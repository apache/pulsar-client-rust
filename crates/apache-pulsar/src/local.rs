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

//! The local client: one event loop's client, `!Send`, for applications that run their own compio loops
//! (docs/2-architecture.md §4.2).
//!
//! Create it inside a compio runtime. It spawns its tasks on that runtime only.

use std::future::Future;
use std::rc::Rc;
#[cfg(test)]
use std::sync::Arc;

use apache_pulsar_core::local::LocalClient;
use apache_pulsar_protocol::lookup::{BrokerAddress, ServiceUrl};
use apache_pulsar_protocol::proto;

use crate::config::{ClientBuilder, Local};
use crate::conn::ConnHandle;
#[cfg(doc)]
use crate::error::ErrorKind;
use crate::error::Result;
#[cfg(test)]
use crate::memory::MemoryLimit;
#[cfg(test)]
use crate::pool::Pool;
use crate::schema::Schema;
use crate::watch::Watches;

/// A producer on this loop. See [`crate::Producer`].
pub type Producer<T> = crate::Producer<T, Local>;
/// Builds a producer on this loop: [`PulsarClient::new_producer`].
pub type ProducerBuilder<T> = crate::ProducerBuilder<T, Local>;
/// A message being built: [`Producer::new_message`].
pub type MessageBuilder<'a, T> = crate::MessageBuilder<'a, T, Local>;
/// A Queue consumer on this loop. See [`crate::QueueConsumer`].
pub type QueueConsumer<T> = crate::QueueConsumer<T, Local>;
/// Builds a Queue consumer on this loop: [`PulsarClient::new_queue_consumer`].
pub type QueueConsumerBuilder<T> = crate::QueueConsumerBuilder<T, Local>;
/// A Stream consumer on this loop. See [`crate::StreamConsumer`].
pub type StreamConsumer<T> = crate::StreamConsumer<T, Local>;
/// Builds a Stream consumer on this loop: [`PulsarClient::new_stream_consumer`].
pub type StreamConsumerBuilder<T> = crate::StreamConsumerBuilder<T, Local>;
/// A Checkpoint consumer on this loop. See [`crate::CheckpointConsumer`].
pub type CheckpointConsumer<T> = crate::CheckpointConsumer<T, Local>;
/// Builds a Checkpoint consumer on this loop: [`PulsarClient::new_checkpoint_consumer`].
pub type CheckpointConsumerBuilder<T> = crate::CheckpointConsumerBuilder<T, Local>;

/// The client of one event loop. Cheap to clone; clones are the same client.
#[derive(Clone)]
pub struct PulsarClient {
    core: LocalClient,
}

impl std::fmt::Debug for PulsarClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("local::PulsarClient").field(&self.core).finish()
    }
}

impl PulsarClient {
    pub fn builder() -> ClientBuilder<Local> {
        ClientBuilder::default()
    }

    /// A handle on `core`, the loop's client in `apache-pulsar-core`.
    pub(crate) fn from_core(core: LocalClient) -> Self {
        Self { core }
    }

    /// The loop's client in `apache-pulsar-core`, which this one is a handle on.
    pub(crate) fn core(&self) -> &LocalClient {
        &self.core
    }

    /// A producer, in the topic's layout, that publishes values with `schema`, on this loop. See
    /// [`ProducerBuilder`](crate::ProducerBuilder).
    pub fn new_producer<T: 'static>(&self, schema: Schema<T>) -> ProducerBuilder<T> {
        crate::ProducerBuilder::new_local(self.clone(), schema)
    }

    /// A Queue consumer, on every segment of the topic's layout, that reads values with `schema`, on this loop. See
    /// [`QueueConsumerBuilder`](crate::QueueConsumerBuilder).
    pub fn new_queue_consumer<T: 'static>(&self, schema: Schema<T>) -> QueueConsumerBuilder<T> {
        crate::QueueConsumerBuilder::new_local(self.clone(), schema)
    }

    /// A Stream consumer, on the segments the topic's controller assigns it, that reads values with `schema`, on this
    /// loop. See [`StreamConsumerBuilder`](crate::StreamConsumerBuilder).
    pub fn new_stream_consumer<T: 'static>(&self, schema: Schema<T>) -> StreamConsumerBuilder<T> {
        crate::StreamConsumerBuilder::new_local(self.clone(), schema)
    }

    /// A Checkpoint consumer, with a reader on every segment of the topic's layout, that reads values with `schema`,
    /// on this loop. See [`CheckpointConsumerBuilder`](crate::CheckpointConsumerBuilder).
    pub fn new_checkpoint_consumer<T: 'static>(&self, schema: Schema<T>) -> CheckpointConsumerBuilder<T> {
        crate::CheckpointConsumerBuilder::new_local(self.clone(), schema)
    }

    /// Closes the producers and consumers, then every connection. Later operations fail with
    /// [`ErrorKind::AlreadyClosed`]. Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.core.close().await
    }

    /// Runs a producer's or consumer's task on this loop, owned by the client, which calls `close` to close it on
    /// close.
    pub(crate) fn adopt(&self, close: impl Fn() + 'static, task: impl Future<Output = ()> + 'static) -> Result<()> {
        self.core.adopt(close, task)
    }

    #[cfg(test)]
    pub(crate) fn memory(&self) -> &Arc<MemoryLimit> {
        self.core.memory()
    }

    pub fn is_closed(&self) -> bool {
        self.core.is_closed()
    }

    /// Finds the broker that serves `topic`, retrying connection failures with backoff, across the service URL's
    /// hosts, until the operation timeout.
    pub(crate) async fn lookup(&self, topic: &str) -> Result<BrokerAddress> {
        self.core.lookup(topic).await
    }

    /// The schema of `topic` at `version`, from a broker of the service URL: `None` if the topic has no schema of
    /// that version.
    pub(crate) async fn schema(&self, topic: &str, version: &[u8]) -> Result<Option<proto::Schema>> {
        self.core.schema(topic, version).await
    }

    /// The loop's layout watches, which this API keeps in the loop's client (docs/9-classic-api.md §4).
    pub(crate) fn watches(&self) -> Rc<Watches> {
        self.core.extension()
    }

    pub(crate) fn operation_timeout(&self) -> std::time::Duration {
        self.core.operation_timeout()
    }

    /// The service URL the client was built with.
    pub(crate) fn service(&self) -> &ServiceUrl {
        self.core.service()
    }

    /// A ready connection to `address`, from the pool.
    pub(crate) async fn connection(&self, address: &BrokerAddress) -> Result<ConnHandle> {
        self.core.connection(address).await
    }

    #[cfg(test)]
    pub(crate) fn pool(&self) -> &Pool {
        self.core.pool()
    }
}

impl ClientBuilder<Local> {
    /// Creates the client. Must be called inside a compio runtime, which the client's tasks then run on. It connects
    /// to no broker yet: the first producer or consumer does.
    ///
    /// # Errors
    ///
    /// - [`InvalidServiceUrl`](ErrorKind::InvalidServiceUrl): the service URL doesn't parse.
    /// - [`InvalidConfiguration`](ErrorKind::InvalidConfiguration): the service URL is missing, a TLS file can't be
    ///   read or holds no valid certificate or key, or TLS authentication is set without a `pulsar+ssl://` URL.
    pub async fn build(self) -> Result<PulsarClient> {
        Ok(PulsarClient::from_core(LocalClient::new(self.into_config()?)))
    }
}
