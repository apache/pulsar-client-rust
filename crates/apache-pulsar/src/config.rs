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

//! Client options and their builder, shared by the thread-safe and the local client.

use std::fmt;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use apache_pulsar_core::config::ClientOptions;
pub(crate) use apache_pulsar_core::config::{ClientConfig, bounded};

use crate::auth::Authentication;
use crate::error::Result;

/// Marks a builder for the thread-safe client.
#[derive(Debug, Clone, Copy)]
pub enum ThreadSafe {}

/// Marks a builder for the local client.
#[derive(Debug, Clone, Copy)]
pub enum Local {}

/// Marks a builder for the blocking client.
#[derive(Debug, Clone, Copy)]
pub enum Blocking {}

/// Builds a client. `PulsarClient::builder()` and `local::PulsarClient::builder()` both return one; the type
/// parameter only decides which client `build` makes.
pub struct ClientBuilder<Api> {
    pub(crate) options: ClientOptions,
    _api: PhantomData<Api>,
}

impl<Api> fmt::Debug for ClientBuilder<Api> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("service_url", &self.options.service_url)
            .field("authentication", &self.options.authentication.as_ref().map(|a| a.method_name().to_string()))
            .field("event_loops", &self.options.event_loops)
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

    pub fn authentication(mut self, authentication: impl Authentication) -> Self {
        self.options.authentication = Some(Arc::new(authentication));
        self
    }

    /// PEM file of CA certificates to trust. Without it the platform's roots are trusted.
    pub fn tls_trust_certs_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.options.tls_trust_certs_file = Some(path.into());
        self
    }

    /// Whether to trust the platform's roots too. Defaults to `true` without a trust file, `false` with one.
    pub fn tls_trust_platform_roots(mut self, trust: bool) -> Self {
        self.options.tls_trust_platform_roots = Some(trust);
        self
    }

    /// Accept any server certificate. For tests only.
    pub fn allow_insecure_connection(mut self, allow: bool) -> Self {
        self.options.allow_insecure_connection = allow;
        self
    }

    /// Check that the server certificate names the host. On by default.
    pub fn tls_hostname_verification(mut self, verify: bool) -> Self {
        self.options.tls_hostname_verification = verify;
        self
    }

    /// TCP connect, TLS handshake and `CONNECT`, together. 10 s by default.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.options.connect_timeout = timeout;
        self
    }

    /// How long a request may wait for its response, such as a lookup. 30 s by default.
    pub fn operation_timeout(mut self, timeout: Duration) -> Self {
        self.options.operation_timeout = timeout;
        self
    }

    /// How often to ping an idle broker. 30 s by default.
    pub fn keepalive_interval(mut self, interval: Duration) -> Self {
        self.options.keepalive_interval = interval;
        self
    }

    /// How many bytes the client's producers may hold, waiting to be sent and stored: each message counts its
    /// payload plus 1 KiB. 64 MiB by default; 0 for no limit. It is the only bound on what producers hold
    /// (see [`crate::ProducerBuilder::block_if_queue_full`]).
    pub fn memory_limit(mut self, bytes: u64) -> Self {
        self.options.memory_limit = bytes;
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
    /// How many event loops, each on its own thread, the client runs. 1 by default.
    pub fn event_loops(mut self, loops: usize) -> Self {
        self.options.event_loops = loops;
        self
    }
}
