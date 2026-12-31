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

//! TCP and TLS transport, through compio's poll-based adapters.
//!
//! The connection task polls reads and writes of one stream from one future, so a read can stay parked while
//! frames go out, and nothing is ever dropped in flight (docs/2-architecture.md §4.4, rule 5). The adapters keep
//! the in-flight operation and its buffer inside the stream between polls.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use apache_pulsar_protocol::connection::ConnectionError;
use apache_pulsar_protocol::lookup::HostPort;
use compio::io::compat::AsyncStream;
use compio::net::{TcpStream, ToSocketAddrsAsync};
use compio::rustls;
use compio::rustls::AlertDescription;
use compio::rustls::pki_types::ServerName;
use compio::time::{timeout, timeout_at};
use compio::tls::{TlsConnector, TlsStream};
use futures_util::io::{AsyncRead, AsyncWrite};

/// A connected stream, plain or TLS.
pub enum Stream {
    Plain(Pin<Box<AsyncStream<TcpStream>>>),
    Tls(Pin<Box<TlsStream<TcpStream>>>),
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Plain(_) => "Stream::Plain",
            Self::Tls(_) => "Stream::Tls",
        })
    }
}

/// Connects to `address`, with TLS if `tls` is given, and returns when the time for the rest of the handshake is over.
/// A host name can have several addresses, resolved on compio's blocking pool: each has `time` to connect, as in Java,
/// and the one that does has the rest of it for the handshakes.
pub async fn connect(
    address: &HostPort,
    tls: Option<&Arc<rustls::ClientConfig>>,
    time: Duration,
) -> io::Result<(Stream, Instant)> {
    let addresses = timeout(time, (address.host.as_str(), address.port).to_socket_addrs_async()).await;
    let (tcp, deadline) = first_to_connect(addresses.map_err(timed_out)??, time, TcpStream::connect).await?;
    tcp.set_nodelay(true)?;
    let stream = match tls {
        None => Stream::Plain(Box::pin(AsyncStream::new(tcp))),
        Some(config) => {
            ServerName::try_from(address.host.as_str()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            let connector = TlsConnector::from(config.clone());
            let stream = timeout_at(deadline, connector.connect(&address.host, tcp)).await.map_err(timed_out)??;
            Stream::Tls(Box::pin(stream))
        }
    };
    Ok((stream, deadline))
}

/// Connects to the addresses in turn, each within `time`, until one does, and returns when its time is over. Fails as
/// the last one did.
async fn first_to_connect<T, F: Future<Output = io::Result<T>>>(
    addresses: impl Iterator<Item = SocketAddr>,
    time: Duration,
    connect: impl Fn(SocketAddr) -> F,
) -> io::Result<(T, Instant)> {
    let mut failure = io::Error::new(io::ErrorKind::NotFound, "the host has no address");
    for address in addresses {
        let deadline = Instant::now() + time;
        match timeout_at(deadline, connect(address)).await.map_err(timed_out).flatten() {
            Ok(connected) => return Ok((connected, deadline)),
            Err(error) => failure = error,
        }
    }
    Err(failure)
}

fn timed_out(_: compio::time::Elapsed) -> io::Error {
    io::ErrorKind::TimedOut.into()
}

/// The TLS alert with which the broker refused the client's certificate, or its lack of one, if that is what `error`
/// is. Trying again doesn't help then, unlike after any other failure, as Java's
/// `ClientCnx.failOnTlsAuthenticationError` has it. In TLS 1.3, the alert can come once the client's handshake is over.
pub fn refused_certificate(error: &io::Error) -> Option<ConnectionError> {
    let error: &rustls::Error = error.get_ref()?.downcast_ref()?;
    let rustls::Error::AlertReceived(alert) = error else { return None };
    let refused = matches!(
        alert,
        AlertDescription::CertificateRequired
            | AlertDescription::BadCertificate
            | AlertDescription::UnsupportedCertificate
            | AlertDescription::CertificateRevoked
            | AlertDescription::CertificateExpired
            | AlertDescription::CertificateUnknown
            | AlertDescription::UnknownCA
    );
    refused.then(|| ConnectionError::Certificate(error.to_string()))
}

impl Stream {
    pub fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        match self {
            Self::Plain(s) => s.as_mut().poll_read(cx, buf),
            Self::Tls(s) => s.as_mut().poll_read(cx, buf),
        }
    }

    pub fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        match self {
            Self::Plain(s) => s.as_mut().poll_write(cx, buf),
            Self::Tls(s) => s.as_mut().poll_write(cx, buf),
        }
    }

    pub fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self {
            Self::Plain(s) => s.as_mut().poll_flush(cx),
            Self::Tls(s) => s.as_mut().poll_flush(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use super::*;

    const TIME: Duration = Duration::from_millis(100);

    /// Connects to `count` addresses, whose ports are 1, 2 and so on, as `connect` does.
    fn connecting<F: Future<Output = io::Result<u16>>>(
        count: u16,
        connect: impl Fn(u16) -> F,
    ) -> io::Result<(u16, Instant)> {
        let addresses = (1..=count).map(|port| SocketAddr::from(([127, 0, 0, 1], port)));
        let connecting = first_to_connect(addresses, TIME, |address| connect(address.port()));
        compio::runtime::Runtime::new().unwrap().block_on(connecting)
    }

    /// Java `ConnectionPoolTest.testDoubleIpAddress`: nothing answers at the host's first address. The second one has
    /// as long, and then the rest of it for the handshakes.
    #[test]
    fn an_address_that_doesnt_answer_doesnt_hide_the_next() {
        let started = Instant::now();
        let second = connecting(3, |port| async move { if port == 1 { pending().await } else { Ok(port) } });
        let (connected, deadline) = second.unwrap();
        assert_eq!(connected, 2);
        assert!(deadline >= started + TIME * 2, "{:?}", deadline - started);
    }

    /// A host none of whose addresses connects fails as the last one does, and one without any fails too.
    #[test]
    fn a_host_that_cant_be_reached_says_why() {
        let refused = |port| async move { Err(io::Error::other(format!("{port} refused"))) };
        assert_eq!(connecting(2, refused).unwrap_err().to_string(), "2 refused");
        assert_eq!(connecting(1, |_| pending()).unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(connecting(0, refused).unwrap_err().kind(), io::ErrorKind::NotFound);
    }
}
