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

//! Client options and their builder, shared by the three APIs, with the names of Java's v4 `ClientBuilder`.

use std::fmt;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use apache_pulsar_core::config::{ClientConfig, ClientOptions};

use crate::{Authentication, PulsarClient, Result, local};

// Each marker holds its API's client. A builder of producers or consumers has the marker of its API as its client, and
// so is `Send` if that client is. A type that only names its API has a `PhantomData<fn() -> Api>`, which is always
// `Send` and `Sync`: a `PhantomData<Api>` wouldn't be for the local API, whose client stays on one thread.

/// Marks a builder for the thread-safe client.
#[derive(Debug, Clone)]
pub struct ThreadSafe(pub(crate) PulsarClient);

/// Marks a builder for the local client.
#[derive(Debug, Clone)]
pub struct Local(pub(crate) local::PulsarClient);

/// Marks a builder for the blocking client, which wraps the thread-safe one.
#[derive(Debug, Clone)]
pub struct Blocking(pub(crate) PulsarClient);

/// Builds a client: `PulsarClient::builder()`, `local::PulsarClient::builder()` or `blocking::PulsarClient::builder()`.
/// The type parameter only decides which client `build` makes.
pub struct ClientBuilder<Api> {
    pub(crate) options: ClientOptions,
    _api: PhantomData<fn() -> Api>,
}

impl<Api> fmt::Debug for ClientBuilder<Api> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("service_url", &self.options.service_url)
            .field("authentication", &self.options.authentication.as_ref().map(|a| a.method_name().to_string()))
            .field("io_threads", &self.options.event_loops)
            .finish_non_exhaustive()
    }
}

impl<Api> Default for ClientBuilder<Api> {
    fn default() -> Self {
        Self { options: ClientOptions::default(), _api: PhantomData }
    }
}

impl<Api> ClientBuilder<Api> {
    /// `pulsar://host:port[,host:port…]` or `pulsar+ssl://…`. Required.
    pub fn service_url(mut self, url: impl Into<String>) -> Self {
        self.options.service_url = Some(url.into());
        self
    }

    /// How the client authenticates to the brokers: with a [`Token`](crate::Token), a client certificate
    /// ([`TlsAuthentication`](crate::TlsAuthentication)), or the application's own [`Authentication`].
    pub fn authentication(mut self, authentication: impl Authentication) -> Self {
        self.options.authentication = Some(Arc::new(authentication));
        self
    }

    /// How long a request to a broker may take, such as a lookup or a producer's registration, with the tries that
    /// follow a failure. 30 s by default.
    pub fn operation_timeout(mut self, timeout: Duration) -> Self {
        self.options.operation_timeout = timeout;
        self
    }

    /// How long connecting to a broker may take: the TCP connect, the TLS handshake and `CONNECT`, together. 10 s by
    /// default. If its host name has several addresses, each has that long, in turn, until one connects.
    pub fn connection_timeout(mut self, timeout: Duration) -> Self {
        self.options.connect_timeout = timeout;
        self
    }

    /// How often to ping an idle broker: 30 s by default, [`Duration::ZERO`] for never.
    pub fn keep_alive_interval(mut self, interval: Duration) -> Self {
        self.options.keepalive_interval = interval;
        self
    }

    /// How many bytes the client's producers may hold, waiting to be sent and stored: each message counts its
    /// payload plus 1 KiB. 64 MiB by default; 0 for no limit. See
    /// [`ProducerBuilder::block_if_queue_full`](crate::ProducerBuilder::block_if_queue_full).
    pub fn memory_limit(mut self, bytes: u64) -> Self {
        self.options.memory_limit = bytes;
        self
    }

    /// A PEM file of the CA certificates to trust, for a `pulsar+ssl://` URL. Without it, the platform's roots are
    /// trusted.
    pub fn tls_trust_certs_file_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.options.tls.trust_certs_file_path = Some(path.into());
        self
    }

    /// Accept any server certificate. For tests only.
    pub fn allow_tls_insecure_connection(mut self, allow: bool) -> Self {
        self.options.tls.allow_insecure_connection = allow;
        self
    }

    /// Check that the server certificate names the host. On by default.
    pub fn enable_tls_hostname_verification(mut self, enable: bool) -> Self {
        self.options.tls.enable_hostname_verification = enable;
        self
    }

    /// The same settings, for another client model.
    pub(crate) fn retype<Other>(self) -> ClientBuilder<Other> {
        ClientBuilder { options: self.options, _api: PhantomData }
    }

    pub(crate) fn into_config(self) -> Result<ClientConfig> {
        self.options.into_config()
    }
}

impl ClientBuilder<ThreadSafe> {
    /// How many event loops the client runs, each on a thread of its own: Java's I/O threads. 1 by default, where
    /// Java runs one per processor.
    pub fn io_threads(mut self, threads: usize) -> Self {
        self.options.event_loops = threads;
        self
    }
}
