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

//! The thread-safe client: N event loops, each on its own thread with its own local client
//! (docs/2-architecture.md §4.1). The loops are `apache-pulsar-core`'s; this client is a handle on them.
//!
//! Every operation is sent to a loop as a job and completes through a oneshot, so its future runs on any
//! executor.

use std::future::Future;

use apache_pulsar_core::client::Client;
pub(crate) use apache_pulsar_core::client::{LoopSlot, LoopStarter};
use futures_util::future::LocalBoxFuture;

use crate::config::{ClientBuilder, ThreadSafe};
use crate::consumer::{CheckpointConsumerBuilder, QueueConsumerBuilder, StreamConsumerBuilder};
#[cfg(doc)]
use crate::error::ErrorKind;
use crate::error::Result;
use crate::local;
use crate::producer::ProducerBuilder;
use crate::schema::Schema;

/// A Pulsar client. `Send + Sync`, and cheap to clone: clones are the same client.
///
/// Its futures, and those of its producers and consumers, run on any executor and are `Send`, as its builders are: a
/// task that the application spawns can create producers and consumers, and use them, with a clone of the client.
///
/// ```no_run
/// # use apache_pulsar::{PulsarClient, Schema};
/// # async fn publish(client: &PulsarClient) {
/// let client = client.clone();
/// let stored = tokio::spawn(async move {
///     let producer = client.new_producer(Schema::string()).topic("topic://acme/orders/events").create().await?;
///     producer.send("hello".to_string()).await
/// });
/// # }
/// ```
#[derive(Clone)]
pub struct PulsarClient {
    core: Client,
}

impl std::fmt::Debug for PulsarClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("PulsarClient").field(&self.core).finish()
    }
}

impl PulsarClient {
    pub fn builder() -> ClientBuilder<ThreadSafe> {
        ClientBuilder::default()
    }

    /// Closes the client: every loop closes its producers, its consumers and its connections, then its thread exits.
    /// Later operations fail with [`ErrorKind::AlreadyClosed`]. Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.core.close().await
    }

    /// A producer, in the topic's layout, that publishes values with `schema`. See [`ProducerBuilder`].
    pub fn new_producer<T: 'static>(&self, schema: Schema<T>) -> ProducerBuilder<T> {
        ProducerBuilder::new(self.clone(), schema)
    }

    /// A Queue consumer, on every segment of the topic's layout, that reads values with `schema`. See
    /// [`QueueConsumerBuilder`].
    pub fn new_queue_consumer<T: 'static>(&self, schema: Schema<T>) -> QueueConsumerBuilder<T> {
        QueueConsumerBuilder::new(self.clone(), schema)
    }

    /// A Stream consumer, on the segments the topic's controller assigns it, that reads values with `schema`. See
    /// [`StreamConsumerBuilder`].
    pub fn new_stream_consumer<T: 'static>(&self, schema: Schema<T>) -> StreamConsumerBuilder<T> {
        StreamConsumerBuilder::new(self.clone(), schema)
    }

    /// A Checkpoint consumer, with a reader on every segment of the topic's layout, that reads values with `schema`.
    /// See [`CheckpointConsumerBuilder`].
    pub fn new_checkpoint_consumer<T: 'static>(&self, schema: Schema<T>) -> CheckpointConsumerBuilder<T> {
        CheckpointConsumerBuilder::new(self.clone(), schema)
    }

    /// The loop for a new producer or consumer: the least loaded, by count. The slot counts it there until dropped.
    pub(crate) fn place(&self) -> (LoopSlot, usize) {
        self.core.place()
    }

    pub(crate) fn operation_timeout(&self) -> std::time::Duration {
        self.core.operation_timeout()
    }

    #[cfg(test)]
    pub(crate) fn loads(&self) -> Vec<usize> {
        self.core.loads()
    }

    /// Runs `job` on loop `index`, with that loop's local client, and returns its result.
    pub(crate) fn run_on<T, F>(&self, index: usize, job: F) -> impl Future<Output = Result<T>> + Send + 'static
    where
        T: Send + 'static,
        F: FnOnce(local::PulsarClient) -> LocalBoxFuture<'static, Result<T>> + Send + 'static,
    {
        self.core.run_on(index, move |client| job(local::PulsarClient::from_core(client)))
    }

    #[cfg(test)]
    pub(crate) fn take_threads(&self) -> Vec<std::thread::JoinHandle<()>> {
        self.core.take_threads()
    }

    #[cfg(test)]
    pub(crate) fn threads_finished(&self) -> bool {
        self.core.threads_finished()
    }
}

impl ClientBuilder<ThreadSafe> {
    /// Starts the event loops and creates the client. It connects to no broker yet: the first producer or consumer
    /// does.
    ///
    /// # Errors
    ///
    /// - [`InvalidServiceUrl`](ErrorKind::InvalidServiceUrl): the service URL doesn't parse.
    /// - [`InvalidConfiguration`](ErrorKind::InvalidConfiguration): the service URL is missing, a TLS file can't be
    ///   read or holds no valid certificate or key, a client certificate is set without its key or without a
    ///   `pulsar+ssl://` URL, or the client has no event loop.
    /// - [`Other`](ErrorKind::Other): an event loop's thread or runtime can't start.
    pub async fn build(self) -> Result<PulsarClient> {
        self.build_with(LoopStarter::SYSTEM).await
    }

    /// [`ClientBuilder::build`], starting the event loops with `starter`.
    pub(crate) async fn build_with(self, starter: LoopStarter) -> Result<PulsarClient> {
        let loops = self.options.event_loops;
        let config = self.into_config()?;
        Ok(PulsarClient { core: Client::start(config, loops, starter).await? })
    }
}
