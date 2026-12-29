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

use apache_pulsar_core::local::LocalClient;

#[cfg(doc)]
use crate::ErrorKind;
use crate::config::{ClientBuilder, Local};
use crate::{Result, Schema};

/// A producer on this loop. See [`crate::Producer`].
pub type Producer<T> = crate::Producer<T, Local>;
/// Builds a producer on this loop: [`PulsarClient::new_producer`].
pub type ProducerBuilder<T> = crate::ProducerBuilder<T, Local>;
/// A message being built: [`Producer::new_message`].
pub type MessageBuilder<'a, T> = crate::MessageBuilder<'a, T, Local>;
/// A consumer on this loop. See [`crate::Consumer`].
pub type Consumer<T> = crate::Consumer<T, Local>;
/// Builds a consumer on this loop: [`PulsarClient::new_consumer`].
pub type ConsumerBuilder<T> = crate::ConsumerBuilder<T, Local>;
/// A reader on this loop. See [`crate::Reader`].
pub type Reader<T> = crate::Reader<T, Local>;
/// Builds a reader on this loop: [`PulsarClient::new_reader`].
pub type ReaderBuilder<T> = crate::ReaderBuilder<T, Local>;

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

    /// The loop's client in `apache-pulsar-core`, which this one is a handle on.
    pub(crate) fn core(&self) -> &LocalClient {
        &self.core
    }

    /// A producer that publishes values with `schema`, on this loop. See [`crate::ProducerBuilder`].
    pub fn new_producer<T: 'static>(&self, schema: Schema<T>) -> ProducerBuilder<T> {
        crate::ProducerBuilder::new_local(self.clone(), schema)
    }

    /// A consumer that decodes values with `schema`, on this loop. See [`crate::ConsumerBuilder`].
    pub fn new_consumer<T: 'static>(&self, schema: Schema<T>) -> ConsumerBuilder<T> {
        crate::ConsumerBuilder::new_local(self.clone(), schema)
    }

    /// A reader that decodes values with `schema`, on this loop. See [`crate::ReaderBuilder`].
    pub fn new_reader<T: 'static>(&self, schema: Schema<T>) -> ReaderBuilder<T> {
        crate::ReaderBuilder::new_local(self.clone(), schema)
    }

    /// Closes the producers, the consumers and the readers, then every connection. Later operations fail with
    /// [`ErrorKind::AlreadyClosed`]. Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        self.core.close().await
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
        Ok(PulsarClient { core: LocalClient::new(self.into_config()?) })
    }
}
