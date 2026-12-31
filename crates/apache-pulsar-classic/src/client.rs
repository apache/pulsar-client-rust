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

//! The thread-safe client: event loops, each on a thread of its own with its own local client, which are
//! `apache-pulsar-core`'s (docs/2-architecture.md §4.1). Every operation runs on a loop, and completes through a
//! oneshot, so its future runs on any executor.

use apache_pulsar_core::client::{Client, LoopStarter};

#[cfg(doc)]
use crate::ErrorKind;
use crate::config::{ClientBuilder, ThreadSafe};
use crate::consumer::ConsumerBuilder;
use crate::producer::ProducerBuilder;
use crate::reader::ReaderBuilder;
use crate::{Result, Schema};

/// A Pulsar client. `Send + Sync`, and cheap to clone: clones are the same client.
///
/// Its futures, and those of its producers, consumers and readers, run on any executor and are `Send`, as its builders
/// are: a task that the application spawns, as with `tokio::spawn`, can create producers, consumers and readers, and
/// use them, with a clone of the client.
#[derive(Clone)]
pub struct PulsarClient {
    pub(crate) core: Client,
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

    /// A producer that publishes values with `schema`. See [`ProducerBuilder`].
    pub fn new_producer<T: 'static>(&self, schema: Schema<T>) -> ProducerBuilder<T> {
        ProducerBuilder::new(self.clone(), schema)
    }

    /// A consumer that decodes values with `schema`. See [`ConsumerBuilder`].
    pub fn new_consumer<T: 'static>(&self, schema: Schema<T>) -> ConsumerBuilder<T> {
        ConsumerBuilder::new(self.clone(), schema)
    }

    /// A reader that decodes values with `schema`. See [`ReaderBuilder`].
    pub fn new_reader<T: 'static>(&self, schema: Schema<T>) -> ReaderBuilder<T> {
        ReaderBuilder::new(self.clone(), schema)
    }

    /// Closes the client: every loop closes its producers, its consumers, its readers and its connections, then its
    /// thread exits. Later operations fail with [`ErrorKind::AlreadyClosed`]. Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.core.close().await
    }
}

impl ClientBuilder<ThreadSafe> {
    /// Starts the event loops and creates the client. It connects to no broker yet: the first producer or
    /// consumer does.
    ///
    /// # Errors
    ///
    /// - [`InvalidServiceUrl`](ErrorKind::InvalidServiceUrl): the service URL doesn't parse.
    /// - [`InvalidConfiguration`](ErrorKind::InvalidConfiguration): the service URL is missing, a TLS file can't be
    ///   read or holds no valid certificate or key, TLS authentication is set without a `pulsar+ssl://` URL, or the
    ///   client has no I/O thread.
    /// - [`Other`](ErrorKind::Other): an event loop's thread or runtime can't start.
    pub async fn build(self) -> Result<PulsarClient> {
        let loops = self.options.event_loops;
        let config = self.into_config()?;
        Ok(PulsarClient { core: Client::start(config, loops, LoopStarter::SYSTEM).await? })
    }
}
