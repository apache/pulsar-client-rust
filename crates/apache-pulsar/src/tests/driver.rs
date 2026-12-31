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

//! The connection driver: writes the socket takes only in part, a read that fails, connect timeouts, requests
//! that fail before reaching the broker, authentication challenges, pushed commands and refusals.

use apache_pulsar_protocol::proto::ServerError;

use super::*;

#[test]
fn burst_larger_than_the_socket_buffers_goes_out_in_parts() {
    // The broker runs on the client's thread, so it reads nothing while the driver writes: a burst larger than
    // what the loopback socket buffers hold must be written in parts, with the rest parked until the broker
    // drains it.
    run(async {
        let (acceptor, ca_file) = tls_fixture();
        let server = SimServer::start(Some(acceptor), self_serving).await;
        let url = format!("pulsar+ssl://localhost:{}", server.address.port);
        let client =
            local::PulsarClient::builder().service_url(url).tls_policy(trusting(ca_file.path())).build().await.unwrap();
        client.lookup(TOPIC).await.unwrap();
        // 256 lookups of 128 KiB topic names: 32 MiB, sent from one poll of the driver.
        let topic = "t".repeat(128 * 1024);
        let lookups: Vec<_> = (0..256).map(|_| client.lookup(&topic)).collect();
        let results = futures_util::future::join_all(lookups).await;
        assert!(results.iter().all(|r| r.is_ok()));
        assert_eq!(server.received(Type::LOOKUP).len(), 257);
        assert_eq!(server.connections.get(), 1);
        client.close().await.unwrap();
    });
}

#[test]
fn tls_connection_dropped_without_close_notify_is_replaced() {
    // A broker that drops the TCP connection without a TLS close_notify makes the read fail, rather than end.
    run(async {
        let (acceptor, ca_file) = tls_fixture();
        let server =
            SimServer::start(Some(acceptor), |address| Behavior { close_after: Some(2), ..self_serving(address) })
                .await;
        let url = format!("pulsar+ssl://localhost:{}", server.address.port);
        let client =
            local::PulsarClient::builder().service_url(url).tls_policy(trusting(ca_file.path())).build().await.unwrap();
        for _ in 0..3 {
            client.lookup(TOPIC).await.unwrap();
        }
        assert_eq!(server.connections.get(), 3);
        client.close().await.unwrap();
    });
}

fn connect_to(server: &SimServer) -> BrokerAddress {
    BrokerAddress::direct(server.address.clone())
}

fn lookup_request(server: &SimServer) -> impl FnOnce(u64) -> BaseCommand + 'static {
    let lookup = apache_pulsar_protocol::lookup::Lookup::new(TOPIC, server.address.clone(), false);
    move |id| lookup.command(id)
}

fn behavior(broker: SimBroker) -> Behavior {
    Behavior { broker, close_after: None, push_after_connect: vec![] }
}

#[test]
fn requests_on_a_closed_connection_fail() {
    run(async {
        let server = SimServer::start(None, self_serving).await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        assert!(format!("{connection:?}").contains("closed: false"));
        connection.close().await;
        connection.close().await;
        assert!(connection.is_closed());
        let error = connection.request(lookup_request(&server)).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotConnected, "{error}");
        client.close().await.unwrap();
    });
}

#[test]
fn the_connect_timeout_covers_the_tls_handshake() {
    run(async {
        // TCP connects through the listener's backlog, but nothing ever answers the TLS handshake.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let client = local::PulsarClient::builder()
            .service_url(format!("pulsar+ssl://127.0.0.1:{port}"))
            .tls_policy(TlsPolicy::insecure())
            .connect_timeout(Duration::from_millis(200))
            .build()
            .await
            .unwrap();
        let address = BrokerAddress::direct(HostPort { host: "127.0.0.1".into(), port });
        let error = client.connection(&address).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout, "{error}");
        client.close().await.unwrap();
    });
}

#[test]
fn the_connect_timeout_covers_the_authentication_provider() {
    run(async {
        let server = SimServer::start(None, self_serving).await;
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .authentication(Token::from_fn(std::future::pending))
            .connect_timeout(Duration::from_millis(200))
            .build()
            .await
            .unwrap();
        let error = client.connection(&connect_to(&server)).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout, "{error}");
        assert!(server.received(Type::CONNECT).is_empty());
        client.close().await.unwrap();
    });
}

/// A provider that can't supply credentials fails the connection with an authentication failure, whatever its own
/// error's kind, which comes as the source: not retried, as the provider's kind here would be.
#[test]
fn a_failing_authentication_provider_is_an_authentication_failure() {
    run(async {
        let server = SimServer::start(None, self_serving).await;
        let provider = || async { Err(crate::Error::new(ErrorKind::Connect, "the token service is down")) };
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .authentication(Token::from_fn(provider))
            .build()
            .await
            .unwrap();
        let error = client.lookup(TOPIC).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
        let source = std::error::Error::source(&error).map(ToString::to_string);
        assert_eq!(source.as_deref(), Some("Connect: the token service is down"));
        assert!(server.received(Type::CONNECT).is_empty());
        client.close().await.unwrap();
    });
}

#[test]
fn a_request_the_broker_does_not_support_fails_at_once() {
    run(async {
        let features = apache_pulsar_protocol::proto::FeatureFlags::default();
        let server = SimServer::start(None, move |_| behavior(SimBroker::with_features(features.clone()))).await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        let error = connection
            .request(|id| BaseCommand {
                r#type: Type::SCALABLE_TOPIC_LOOKUP.into(),
                scalableTopicLookup: apache_pulsar_protocol::proto::CommandScalableTopicLookup {
                    session_id: id,
                    topic: "topic://t/n/x".into(),
                    ..Default::default()
                }
                .into(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnsupportedBroker, "{error}");
        assert!(!connection.is_closed());
        client.close().await.unwrap();
    });
}

#[test]
fn a_request_past_its_deadline_before_the_timer_runs_times_out() {
    run(async {
        let server = SimServer::start(None, |address| {
            let mut behavior = self_serving(address);
            behavior.broker.default_lookup = LookupAnswer::Silent;
            behavior
        })
        .await;
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .operation_timeout(Duration::ZERO)
            .build()
            .await
            .unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        let error = connection.request(lookup_request(&server)).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Timeout, "{error}");
        client.close().await.unwrap();
    });
}

#[test]
fn challenges_are_answered_by_the_provider() {
    run(async {
        let challenge = reply::auth_challenge(b"next-round");
        let server = SimServer::start(None, move |address| Behavior {
            push_after_connect: vec![challenge.clone()],
            ..self_serving(address)
        })
        .await;
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .authentication(Token::new("token"))
            .build()
            .await
            .unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        wait_until("the challenge is answered", || !server.received(Type::AUTH_RESPONSE).is_empty()).await;
        let response = server.received(Type::AUTH_RESPONSE)[0].authResponse.as_option().unwrap().clone();
        assert_eq!(response.response.as_option().unwrap().auth_data.as_deref(), Some(&b"token"[..]));
        assert!(!connection.is_closed());
        client.close().await.unwrap();
    });
}

/// A refresh is answered by the provider's `auth_data`, and any other challenge by its `challenge`: an empty
/// payload, an absent one and `PulsarAuthInit` too. Java's `BinaryAuthenticationExchangeTest`'s
/// `refreshSentinelRoutesToCredentialProviderNotChallengeHandler`,
/// `emptyChallengeRoutesToChallengeHandlerNotCredentialProvider` and
/// `initPayloadRoutesToChallengeHandlerNotCredentialProvider`.
#[test]
fn only_a_refresh_is_answered_with_fresh_auth_data() {
    /// Answers `CONNECT` and refreshes with its credential, and a challenge with what it asked.
    struct TwoAnswers;
    impl crate::Authentication for TwoAnswers {
        fn method_name(&self) -> &str {
            "two-answers"
        }
        fn auth_data(&self) -> crate::auth::AuthFuture {
            Box::pin(async { Ok(b"credential".to_vec()) })
        }
        fn challenge(&self, challenge: &[u8]) -> crate::auth::AuthFuture {
            let answer = [&b"response-to:"[..], challenge].concat();
            Box::pin(async move { Ok(answer) })
        }
    }

    run(async {
        let absent = BaseCommand {
            r#type: Type::AUTH_CHALLENGE.into(),
            authChallenge: apache_pulsar_protocol::proto::CommandAuthChallenge::default().into(),
            ..Default::default()
        };
        let challenges = vec![
            reply::auth_challenge(AUTH_REFRESH_SENTINEL),
            reply::auth_challenge(b""),
            absent,
            // Java's `AuthData.INIT_AUTH_DATA`.
            reply::auth_challenge(b"PulsarAuthInit"),
        ];
        let server = SimServer::start(None, move |address| challenging(address, challenges.clone())).await;
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .authentication(TwoAnswers)
            .build()
            .await
            .unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        wait_until("every challenge is answered", || server.auth_responses().len() >= 4).await;
        let answers = ["credential", "response-to:", "response-to:", "response-to:PulsarAuthInit"];
        assert_eq!(server.auth_responses(), answers);
        assert!(!connection.is_closed());
        client.close().await.unwrap();
    });
}

#[test]
fn a_provider_failing_a_refresh_closes_the_connection() {
    run(async {
        let refresh = reply::auth_challenge(AUTH_REFRESH_SENTINEL);
        let server = SimServer::start(None, move |address| Behavior {
            push_after_connect: vec![refresh.clone()],
            ..self_serving(address)
        })
        .await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let token = Token::from_fn(move || {
            let first = counter.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                if first { Ok("token".into()) } else { Err(crate::Error::new(ErrorKind::Authentication, "expired")) }
            }
        });
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .authentication(token)
            .build()
            .await
            .unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        wait_until("the connection closes", || connection.is_closed()).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(server.received(Type::AUTH_RESPONSE).is_empty());
        client.close().await.unwrap();
    });
}

/// A second refresh comes while the provider's answer to the first is still pending: only the second's answer goes
/// out, and the first's, when it comes, is dropped. Java's `ClientCnxAsyncAuthTest.staleRoundCompletionIsIgnored`.
#[test]
fn a_refresh_supersedes_one_still_pending() {
    /// Answers its call `n` with `token-n`, but call 1, the first refresh's, only once `gate` opens. It counts its
    /// calls as they are made, whether or not their futures ever run.
    struct Gated {
        calls: Arc<AtomicUsize>,
        gate: std::sync::Mutex<Option<futures_channel::oneshot::Receiver<()>>>,
    }
    impl crate::Authentication for Gated {
        fn method_name(&self) -> &str {
            "token"
        }
        fn auth_data(&self) -> crate::auth::AuthFuture {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            let gate = if n == 1 { self.gate.lock().unwrap().take() } else { None };
            Box::pin(async move {
                if let Some(gate) = gate {
                    let _ = gate.await;
                }
                Ok(format!("token-{n}").into_bytes())
            })
        }
    }

    run(async {
        let refresh = reply::auth_challenge(AUTH_REFRESH_SENTINEL);
        let server = SimServer::start(None, move |address| Behavior {
            push_after_connect: vec![refresh.clone(), refresh.clone()],
            ..self_serving(address)
        })
        .await;
        let calls = Arc::new(AtomicUsize::new(0));
        let (release, gate) = futures_channel::oneshot::channel();
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .authentication(Gated { calls: calls.clone(), gate: std::sync::Mutex::new(Some(gate)) })
            .build()
            .await
            .unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        wait_until("a refresh is answered", || !server.auth_responses().is_empty()).await;
        // The first refresh's answer comes late. A late answer would go out before the lookup's comes back.
        let _ = release.send(());
        connection.request(lookup_request(&server)).await.unwrap();
        assert_eq!(server.auth_responses(), ["token-2"]);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(!connection.is_closed());
        client.close().await.unwrap();
    });
}

/// A provider whose first answer fails is asked again for the next connection, which it then answers: a failed
/// attempt leaves nothing behind. Java's
/// `AuthInitializationRetryTest.anImmediatelyFailedInitializationIsRetriedOnTheNextConnection`.
#[test]
fn a_provider_that_failed_is_asked_again_for_the_next_connection() {
    run(async {
        let server = SimServer::start(None, self_serving).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let token = Token::from_fn(move || {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    Err(crate::Error::new(ErrorKind::Authentication, "the identity provider is not reachable yet"))
                } else {
                    Ok(format!("token-{n}"))
                }
            }
        });
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .authentication(token)
            .build()
            .await
            .unwrap();
        assert!(client.connection(&connect_to(&server)).await.is_err());
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        assert!(!connection.is_closed());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let connect = server.received(Type::CONNECT);
        assert_eq!(connect.len(), 1, "the failed attempt sent no CONNECT");
        assert_eq!(connect[0].connect.as_option().unwrap().auth_data.as_deref(), Some(&b"token-1"[..]));
        client.close().await.unwrap();
    });
}

/// The broker closes the socket while the provider is still fetching the credential for `CONNECT`: once it comes,
/// the connection fails on the closed socket, rather than waiting out the handshake. Java's
/// `ClientCnxAsyncAuthTest.continuationAfterChannelCloseDoesNotWrite`; Rust learns of the close from the socket, and
/// may still write the `CONNECT`, which goes nowhere.
#[test]
fn a_socket_closed_while_the_credential_is_fetched_fails_the_connection() {
    run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (closed, on_close) = futures_channel::oneshot::channel();
        // The broker takes the connection and closes it at once.
        let broker = compio::runtime::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            tcp.close().await.unwrap();
            closed.send(()).unwrap();
        });
        let on_close = std::sync::Mutex::new(Some(on_close));
        let token = Token::from_fn(move || {
            let on_close = on_close.lock().unwrap().take().unwrap();
            async move {
                let _ = on_close.await;
                Ok("token".to_string())
            }
        });
        let client = local::PulsarClient::builder()
            .service_url(format!("pulsar://127.0.0.1:{port}"))
            .authentication(token)
            .build()
            .await
            .unwrap();
        let address = BrokerAddress::direct(HostPort { host: "127.0.0.1".into(), port });
        let error = client.connection(&address).await.unwrap_err();
        // A connection that missed the close would wait out the connect timeout, and fail with `Timeout`.
        assert_eq!(error.kind(), ErrorKind::Connect, "{error}");
        broker.await.unwrap();
        client.close().await.unwrap();
    });
}

#[test]
fn a_challenge_without_a_provider_closes_the_connection() {
    run(async {
        let challenge = reply::auth_challenge(b"credentials?");
        let server = SimServer::start(None, move |address| Behavior {
            push_after_connect: vec![challenge.clone()],
            ..self_serving(address)
        })
        .await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        wait_until("the connection closes", || connection.is_closed()).await;
        client.close().await.unwrap();
    });
}

#[test]
fn pushed_commands_leave_the_connection_open() {
    run(async {
        let close_producer = BaseCommand {
            r#type: Type::CLOSE_PRODUCER.into(),
            close_producer: apache_pulsar_protocol::proto::CommandCloseProducer {
                producer_id: 1,
                request_id: 0,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let server = SimServer::start(None, move |address| Behavior {
            push_after_connect: vec![close_producer.clone()],
            ..self_serving(address)
        })
        .await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        // The lookup goes out after the pushed command came in, on the same connection.
        client.lookup(TOPIC).await.unwrap();
        assert_eq!(server.connections.get(), 1);
        client.close().await.unwrap();
    });
}

#[test]
fn a_refused_connection_says_why() {
    run(async {
        let server = SimServer::start(None, |address| {
            let mut behavior = self_serving(address);
            behavior.broker.refuse = Some(apache_pulsar_protocol::proto::ServerError::AuthorizationError);
            behavior
        })
        .await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let error = client.connection(&connect_to(&server)).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Authorization, "{error}");
        client.close().await.unwrap();
    });
}

/// A broker that has as many connections as it takes.
fn full(address: &HostPort) -> Behavior {
    let mut behavior = self_serving(address);
    behavior.broker.refuse = Some(ServerError::NotAllowedError);
    behavior
}

/// A broker that has as many connections as it takes says so as the client connects: the lookup fails with that at
/// once.
#[test]
fn a_broker_at_its_limit_of_connections_isnt_asked_again() {
    run(async {
        let server = SimServer::start(None, full).await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let error = client.lookup(TOPIC).await.unwrap_err();
        assert_eq!(error.to_string(), "Other: broker refused the connection: NotAllowedError: refused");
        assert_eq!(server.connections.get(), 1);
        client.close().await.unwrap();
    });
}

/// With several hosts in the service URL, a broker that takes no more connections leaves the lookup to the next one,
/// where the client stays, once that one is ready. The lookup fails once they all refuse it, one after the other.
#[test]
fn a_broker_at_its_limit_of_connections_leaves_a_lookup_to_the_next_host() {
    run(async {
        let refusing = SimServer::start(None, full).await;
        let connections = Cell::new(0);
        let server = SimServer::start(None, move |address| {
            connections.set(connections.get() + 1);
            let mut behavior = self_serving(address);
            if connections.get() == 1 {
                behavior.broker.default_lookup =
                    LookupAnswer::Fail { error: ServerError::ServiceNotReady, message: "starting".into() };
            }
            behavior
        })
        .await;
        let url = format!("pulsar://{},{}", refusing.address, server.address);
        let client = local::PulsarClient::builder().service_url(url).build().await.unwrap();
        for _ in 0..3 {
            client.lookup(TOPIC).await.unwrap();
        }
        assert_eq!((refusing.connections.get(), server.connections.get()), (2, 2));
        client.close().await.unwrap();

        let url = format!("pulsar://{0},{0}", refusing.address);
        let client = local::PulsarClient::builder().service_url(url).build().await.unwrap();
        let error = client.lookup(TOPIC).await.unwrap_err();
        assert_eq!(error.to_string(), "Other: broker refused the connection: NotAllowedError: refused");
        assert_eq!(refusing.connections.get(), 4);
        client.close().await.unwrap();
    });
}

/// Java `MutualAuthenticationTest.testAuthentication`: a broker can challenge the client before it is connected. It is
/// once it answered, over the same connection.
#[test]
fn a_challenge_can_come_before_the_client_is_connected() {
    /// Answers `CONNECT`, then the broker's challenge.
    struct Mutual;
    impl crate::Authentication for Mutual {
        fn method_name(&self) -> &str {
            "MutualAuthentication"
        }
        fn auth_data(&self) -> crate::auth::AuthFuture {
            Box::pin(async { Ok(b"MutualClientAuthInit".to_vec()) })
        }
        fn challenge(&self, challenge: &[u8]) -> crate::auth::AuthFuture {
            assert_eq!(challenge, b"ResponseMutualClientAuthInit");
            Box::pin(async { Ok(b"MutualClientStep1".to_vec()) })
        }
    }

    run(async {
        let server = SimServer::start(None, |address| {
            let mut behavior = self_serving(address);
            behavior.push_after_connect = vec![reply::auth_challenge(b"ResponseMutualClientAuthInit")];
            // It doesn't answer CONNECT, but the client's answer to its challenge, the only other command.
            behavior.broker.mute = true;
            let connected = reply::connected(behavior.broker.features.clone());
            behavior.broker.on_command = Some(Box::new(move |_| vec![connected.clone()]));
            behavior
        })
        .await;
        let client = local::PulsarClient::builder()
            .service_url(server.service_url("pulsar"))
            .authentication(Mutual)
            .build()
            .await
            .unwrap();
        client.lookup(TOPIC).await.unwrap();
        let connects = server.received(Type::CONNECT);
        assert_eq!(connects.len(), 1);
        let connect = connects[0].connect.as_option().unwrap();
        assert_eq!(connect.auth_method_name.as_deref(), Some("MutualAuthentication"));
        assert_eq!(connect.auth_data.as_deref(), Some(&b"MutualClientAuthInit"[..]));
        assert_eq!(server.auth_responses(), ["MutualClientStep1"]);
        client.close().await.unwrap();
    });
}

#[test]
fn streams_print_whether_they_are_encrypted() {
    run(async {
        let server = SimServer::start(None, self_serving).await;
        let (plain, _) = crate::net::connect(&server.address, None, Duration::from_secs(10)).await.unwrap();
        assert_eq!(format!("{plain:?}"), "Stream::Plain");

        let (acceptor, _) = tls_fixture();
        let server = SimServer::start(Some(acceptor), self_serving).await;
        let config = local::PulsarClient::builder()
            .service_url("pulsar+ssl://localhost:6651")
            .tls_policy(TlsPolicy::insecure())
            .into_config()
            .unwrap();
        let (tls, _) =
            crate::net::connect(&server.address, config.tls.as_ref(), Duration::from_secs(10)).await.unwrap();
        assert_eq!(format!("{tls:?}"), "Stream::Tls");
    });
}

#[test]
fn a_request_queued_behind_a_close_fails() {
    run(async {
        let server = SimServer::start(None, self_serving).await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let connection = client.connection(&connect_to(&server)).await.unwrap();
        // The close is queued first: the driver stops before it takes the request.
        let ((), result) = futures_util::join!(connection.close(), connection.request(lookup_request(&server)));
        assert_eq!(result.unwrap_err().kind(), ErrorKind::NotConnected);
        client.close().await.unwrap();
    });
}

#[test]
fn connections_through_a_proxy_name_the_broker() {
    run(async {
        let proxy = SimServer::start(None, self_serving).await;
        let client = local::PulsarClient::builder().service_url(proxy.service_url("pulsar")).build().await.unwrap();
        let broker = HostPort { host: "broker-1.internal".into(), port: 6650 };
        let address = BrokerAddress { logical: broker, physical: proxy.address.clone() };
        let connection = client.connection(&address).await.unwrap();
        assert_eq!(connection.address(), &address);
        let connect = proxy.received(Type::CONNECT)[0].connect.as_option().unwrap().clone();
        assert_eq!(connect.proxy_to_broker_url.as_deref(), Some("broker-1.internal:6650"));
        client.close().await.unwrap();
    });
}
