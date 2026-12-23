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

//! The client's options as its builders set them, validated into the config its connections read, and the TLS setup
//! they connect with.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use apache_pulsar_protocol::lookup::ServiceUrl;
use compio::rustls::{self, pki_types};

use crate::auth::{Authentication, ClientCertificate, TlsAuthentication};
use crate::error::{Error, ErrorKind, Result};
use crate::memory::MemoryLimit;

/// The longest duration the client waits. A longer one, as `Duration::MAX`, counts as a year: as good as forever, and
/// short enough for every timer and event loop to take (macOS's refuses a wait of 68 years or more).
pub const LONGEST: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// `duration`, at most [`LONGEST`].
pub fn bounded(duration: Duration) -> Duration {
    duration.min(LONGEST)
}

/// Validated client options.
#[derive(Clone)]
pub struct ClientConfig {
    pub service: ServiceUrl,
    pub authentication: Option<Arc<dyn Authentication>>,
    pub tls: Option<Arc<rustls::ClientConfig>>,
    pub connect_timeout: Duration,
    pub operation_timeout: Duration,
    pub keepalive_interval: Duration,
    /// Shared by every loop of a thread-safe client.
    pub memory: Arc<MemoryLimit>,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConfig").field("service", &self.service).finish_non_exhaustive()
    }
}

/// How a client connects to a `pulsar+ssl://` URL (Java's `TlsPolicy`): it trusts the platform's roots, and checks that
/// the broker's certificate names its host, by default. A policy doesn't turn TLS on, as it does in Java: a `pulsar://`
/// URL connects without it, and is refused with a client certificate.
///
/// The files are PEM, and are read once, as the client is built: a renewed certificate needs a new client.
///
/// ```
/// # use apache_pulsar_core::config::TlsPolicy;
/// let policy = TlsPolicy { trust_certs_file_path: Some("ca.pem".into()), ..Default::default() };
/// assert!(policy.enable_hostname_verification);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsPolicy {
    /// The CA certificates to trust.
    pub trust_certs_file_path: Option<PathBuf>,
    /// Whether to trust the platform's roots; by default, only without a `trust_certs_file_path`.
    pub trust_platform_roots: Option<bool>,
    /// The client's certificate chain, for a broker that asks for one; it needs a `key_file_path`. It goes with any
    /// authentication, such as a token. An authentication that brings its own certificate, as [`TlsAuthentication`]
    /// does, presents that one instead, and these files aren't read.
    pub certificate_file_path: Option<PathBuf>,
    /// The private key of the client's certificate.
    pub key_file_path: Option<PathBuf>,
    /// Whether to accept any broker certificate, whatever host it names. For tests only.
    pub allow_insecure_connection: bool,
    /// Whether to check that the broker's certificate names its host; on by default.
    pub enable_hostname_verification: bool,
}

impl Default for TlsPolicy {
    /// Java's defaults: the platform's roots, no client certificate, and hostname verification.
    fn default() -> Self {
        Self {
            trust_certs_file_path: None,
            trust_platform_roots: None,
            certificate_file_path: None,
            key_file_path: None,
            allow_insecure_connection: false,
            enable_hostname_verification: true,
        }
    }
}

impl TlsPolicy {
    /// Mutual TLS: the CA certificates to trust, and the client's certificate chain and private key.
    pub fn pem(trust_certs: impl Into<PathBuf>, certificate: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        Self {
            trust_certs_file_path: Some(trust_certs.into()),
            certificate_file_path: Some(certificate.into()),
            key_file_path: Some(key.into()),
            ..Self::default()
        }
    }

    /// Accepts any broker certificate, whatever host it names. For tests only.
    pub fn insecure() -> Self {
        Self { allow_insecure_connection: true, enable_hostname_verification: false, ..Self::default() }
    }

    /// The certificate to present: the authentication's, or else the policy's.
    fn client_certificate(&self, authenticating: Option<ClientCertificate>) -> Result<Option<ClientCertificate>> {
        match (&self.certificate_file_path, &self.key_file_path) {
            (Some(_), None) | (None, Some(_)) => Err(Error::new(
                ErrorKind::InvalidConfiguration,
                "a TLS policy needs both a client certificate and its key, or neither",
            )),
            (Some(certificate), Some(key)) if authenticating.is_none() => {
                Ok(TlsAuthentication::from_pem_files(certificate, key)?.client_certificate())
            }
            _ => Ok(authenticating),
        }
    }
}

/// The client's options, which each API's `ClientBuilder` sets and documents, with their defaults.
#[allow(missing_debug_implementations, reason = "its authentication has no `Debug`, and the builders print their own")]
pub struct ClientOptions {
    pub service_url: Option<String>,
    pub authentication: Option<Arc<dyn Authentication>>,
    pub tls: TlsPolicy,
    pub connect_timeout: Duration,
    pub operation_timeout: Duration,
    pub keepalive_interval: Duration,
    pub memory_limit: u64,
    /// How many event loops a thread-safe or blocking client runs.
    pub event_loops: usize,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            service_url: None,
            authentication: None,
            tls: TlsPolicy::default(),
            connect_timeout: Duration::from_secs(10),
            operation_timeout: Duration::from_secs(30),
            keepalive_interval: Duration::from_secs(30),
            // Java's default.
            memory_limit: 64 << 20,
            // Leaning: one loop until benchmarks say otherwise (docs/2-architecture.md §5).
            event_loops: 1,
        }
    }
}

impl ClientOptions {
    /// Checks the options, and sets up TLS for a `pulsar+ssl://` service URL.
    pub fn into_config(self) -> Result<ClientConfig> {
        let url =
            self.service_url.ok_or_else(|| Error::new(ErrorKind::InvalidConfiguration, "a service URL is required"))?;
        let service = ServiceUrl::parse(&url)?;
        let authenticating = self.authentication.as_ref().and_then(|a| a.client_certificate());
        let certificate = self.tls.client_certificate(authenticating)?;
        let tls = if service.tls {
            Some(Arc::new(tls_config(&self.tls, certificate)?))
        } else {
            if certificate.is_some() {
                return Err(Error::new(
                    ErrorKind::InvalidConfiguration,
                    "a client certificate needs a pulsar+ssl:// URL",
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

fn invalid(message: impl Into<String>) -> impl FnOnce(rustls::Error) -> Error {
    let message = message.into();
    move |e| Error::with_source(ErrorKind::InvalidConfiguration, message, e)
}

/// A file that isn't the PEM it should be. The parser's own error is left out: it can quote the line at fault, which is
/// the whole private key in a key file that lost its line breaks.
fn not_pem(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::InvalidConfiguration, message)
}

fn tls_config(policy: &TlsPolicy, certificate: Option<ClientCertificate>) -> Result<rustls::ClientConfig> {
    use pki_types::pem::PemObject;
    use pki_types::{CertificateDer, PrivateKeyDer};

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    if let Some(path) = &policy.trust_certs_file_path {
        let pem = std::fs::read(path).map_err(|e| {
            Error::with_source(ErrorKind::InvalidConfiguration, format!("can't read {}", path.display()), e)
        })?;
        for cert in CertificateDer::pem_slice_iter(&pem) {
            let cert = cert.map_err(|_| not_pem(format!("bad certificate in {}", path.display())))?;
            roots.add(cert).map_err(invalid(format!("bad certificate in {}", path.display())))?;
        }
        if roots.is_empty() {
            return Err(not_pem(format!("no certificate in {}", path.display())));
        }
    }
    if policy.trust_platform_roots.unwrap_or(policy.trust_certs_file_path.is_none()) {
        for cert in rustls_native_certs::load_native_certs().certs {
            // Some platform roots don't parse; skip them, as browsers do.
            let _ = roots.add(cert);
        }
    }

    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(invalid("TLS protocol versions"))?;
    let builder = if policy.allow_insecure_connection {
        builder.dangerous().with_custom_certificate_verifier(Arc::new(verify::AcceptAny(provider)))
    } else if !policy.enable_hostname_verification {
        let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .map_err(|e| Error::new(ErrorKind::InvalidConfiguration, format!("TLS trust: {e}")))?;
        builder.dangerous().with_custom_certificate_verifier(Arc::new(verify::AnyName(inner)))
    } else {
        builder.with_root_certificates(roots)
    };

    match certificate {
        None => Ok(builder.with_no_client_auth()),
        Some(certificate) => {
            let chain = CertificateDer::pem_slice_iter(&certificate.chain_pem)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| not_pem("bad client certificate"))?;
            let key =
                PrivateKeyDer::from_pem_slice(&certificate.key_pem).map_err(|_| not_pem("no valid client key"))?;
            builder.with_client_auth_cert(chain, key).map_err(invalid("client certificate"))
        }
    }
}

mod verify {
    use std::sync::Arc;

    use compio::rustls::client::WebPkiServerVerifier;
    use compio::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use compio::rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
    use compio::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use compio::rustls::{CertificateError, DigitallySignedStruct, Error, SignatureScheme};

    /// Accepts any certificate (`allow_insecure_connection`), still checking the handshake signatures.
    #[derive(Debug)]
    pub struct AcceptAny(pub Arc<CryptoProvider>);

    impl ServerCertVerifier for AcceptAny {
        fn verify_server_cert(
            &self,
            _: &CertificateDer<'_>,
            _: &[CertificateDer<'_>],
            _: &ServerName<'_>,
            _: &[u8],
            _: UnixTime,
        ) -> Result<ServerCertVerified, Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.signature_verification_algorithms.supported_schemes()
        }
    }

    /// Verifies the chain against the trusted roots, but not the host name.
    #[derive(Debug)]
    pub struct AnyName(pub Arc<WebPkiServerVerifier>);

    impl ServerCertVerifier for AnyName {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            intermediates: &[CertificateDer<'_>],
            server_name: &ServerName<'_>,
            ocsp: &[u8],
            now: UnixTime,
        ) -> Result<ServerCertVerified, Error> {
            match self.0.verify_server_cert(end_entity, intermediates, server_name, ocsp, now) {
                Err(Error::InvalidCertificate(CertificateError::NotValidForName))
                | Err(Error::InvalidCertificate(CertificateError::NotValidForNameContext { .. })) => {
                    Ok(ServerCertVerified::assertion())
                }
                other => other,
            }
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            self.0.verify_tls12_signature(message, cert, dss)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            self.0.verify_tls13_signature(message, cert, dss)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.supported_verify_schemes()
        }
    }
}
