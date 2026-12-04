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

use apache_pulsar_core::config::tls_config;
pub(crate) use apache_pulsar_core::config::{ClientConfig, bounded};
use apache_pulsar_protocol::lookup::ServiceUrl;

use crate::auth::Authentication;
use crate::error::{Error, ErrorKind, Result};
use crate::memory::MemoryLimit;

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
    service_url: Option<String>,
    authentication: Option<Arc<dyn Authentication>>,
    tls_trust_certs_file: Option<PathBuf>,
    tls_trust_platform_roots: Option<bool>,
    allow_insecure_connection: bool,
    tls_hostname_verification: bool,
    connect_timeout: Duration,
    operation_timeout: Duration,
    keepalive_interval: Duration,
    memory_limit: u64,
    pub(crate) event_loops: usize,
    _api: PhantomData<Api>,
}

impl<Api> fmt::Debug for ClientBuilder<Api> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("service_url", &self.service_url)
            .field("authentication", &self.authentication.as_ref().map(|a| a.method_name().to_string()))
            .field("event_loops", &self.event_loops)
            .finish_non_exhaustive()
    }
}

impl<Api> Default for ClientBuilder<Api> {
    fn default() -> Self {
        Self {
            service_url: None,
            authentication: None,
            tls_trust_certs_file: None,
            tls_trust_platform_roots: None,
            allow_insecure_connection: false,
            tls_hostname_verification: true,
            connect_timeout: Duration::from_secs(10),
            operation_timeout: Duration::from_secs(30),
            keepalive_interval: Duration::from_secs(30),
            // Java's default.
            memory_limit: 64 << 20,
            // Leaning: one loop until benchmarks say otherwise (docs/2-architecture.md §5).
            event_loops: 1,
            _api: PhantomData,
        }
    }
}

impl<Api> ClientBuilder<Api> {
    /// `pulsar://host:port[,host:port…]` or `pulsar+ssl://…`. Required.
    pub fn service_url(mut self, url: impl Into<String>) -> Self {
        self.service_url = Some(url.into());
        self
    }

    pub fn authentication(mut self, authentication: impl Authentication) -> Self {
        self.authentication = Some(Arc::new(authentication));
        self
    }

    /// PEM file of CA certificates to trust. Without it the platform's roots are trusted.
    pub fn tls_trust_certs_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls_trust_certs_file = Some(path.into());
        self
    }

    /// Whether to trust the platform's roots too. Defaults to `true` without a trust file, `false` with one.
    pub fn tls_trust_platform_roots(mut self, trust: bool) -> Self {
        self.tls_trust_platform_roots = Some(trust);
        self
    }

    /// Accept any server certificate. For tests only.
    pub fn allow_insecure_connection(mut self, allow: bool) -> Self {
        self.allow_insecure_connection = allow;
        self
    }

    /// Check that the server certificate names the host. On by default.
    pub fn tls_hostname_verification(mut self, verify: bool) -> Self {
        self.tls_hostname_verification = verify;
        self
    }

    /// TCP connect, TLS handshake and `CONNECT`, together. 10 s by default.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// How long a request may wait for its response, such as a lookup. 30 s by default.
    pub fn operation_timeout(mut self, timeout: Duration) -> Self {
        self.operation_timeout = timeout;
        self
    }

    /// How often to ping an idle broker. 30 s by default.
    pub fn keepalive_interval(mut self, interval: Duration) -> Self {
        self.keepalive_interval = interval;
        self
    }

    /// How many bytes the client's producers may hold, waiting to be sent and stored: each message counts its
    /// payload plus 1 KiB. 64 MiB by default; 0 for no limit. It is the only bound on what producers hold
    /// (see [`crate::ProducerBuilder::block_if_queue_full`]).
    pub fn memory_limit(mut self, bytes: u64) -> Self {
        self.memory_limit = bytes;
        self
    }

    /// The same settings, for another client model.
    pub(crate) fn retype<Other>(self) -> ClientBuilder<Other> {
        ClientBuilder {
            service_url: self.service_url,
            authentication: self.authentication,
            tls_trust_certs_file: self.tls_trust_certs_file,
            tls_trust_platform_roots: self.tls_trust_platform_roots,
            allow_insecure_connection: self.allow_insecure_connection,
            tls_hostname_verification: self.tls_hostname_verification,
            connect_timeout: self.connect_timeout,
            operation_timeout: self.operation_timeout,
            keepalive_interval: self.keepalive_interval,
            memory_limit: self.memory_limit,
            event_loops: self.event_loops,
            _api: PhantomData,
        }
    }

    pub(crate) fn into_config(self) -> Result<ClientConfig> {
        let url =
            self.service_url.ok_or_else(|| Error::new(ErrorKind::InvalidConfiguration, "a service URL is required"))?;
        let service = ServiceUrl::parse(&url)?;
        let tls = if service.tls {
            Some(Arc::new(tls_config(
                self.tls_trust_certs_file.as_deref(),
                self.tls_trust_platform_roots,
                self.allow_insecure_connection,
                self.tls_hostname_verification,
                self.authentication.as_deref(),
            )?))
        } else {
            if self.authentication.as_ref().is_some_and(|a| a.client_certificate().is_some()) {
                return Err(Error::new(
                    ErrorKind::InvalidConfiguration,
                    "TLS authentication needs a pulsar+ssl:// URL",
                ));
            }
            None
        };
        if self.event_loops == 0 {
            return Err(Error::new(ErrorKind::InvalidConfiguration, "at least one event loop is needed"));
        }
        Ok(ClientConfig {
            service,
            authentication: self.authentication,
            tls,
            connect_timeout: bounded(self.connect_timeout),
            operation_timeout: bounded(self.operation_timeout),
            keepalive_interval: bounded(self.keepalive_interval),
            memory: Arc::new(MemoryLimit::new(self.memory_limit)),
        })
    }
}

impl ClientBuilder<ThreadSafe> {
    /// How many event loops, each on its own thread, the client runs. 1 by default.
    pub fn event_loops(mut self, loops: usize) -> Self {
        self.event_loops = loops;
        self
    }
}
