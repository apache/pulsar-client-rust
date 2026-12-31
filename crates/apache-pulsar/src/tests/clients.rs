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

//! The local client's lookups and partition counts, its pool closing under a connection attempt, and how the clients
//! print.

use apache_pulsar_protocol::proto::ServerError;

use super::*;

/// A broker that answers every lookup with `answer`.
fn answering(answer: LookupAnswer) -> impl Fn(&HostPort) -> Behavior + 'static {
    move |_| {
        let mut broker = SimBroker::new();
        broker.default_lookup = answer.clone();
        Behavior { broker, close_after: None, push_after_connect: vec![] }
    }
}

#[test]
fn a_lookup_the_broker_refuses_is_not_retried() {
    run(async {
        let refusal = LookupAnswer::Fail { error: ServerError::TopicNotFound, message: "no such topic".into() };
        let server = SimServer::start(None, answering(refusal)).await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let error = client.lookup(TOPIC).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound, "{error}");
        assert_eq!(server.received(Type::LOOKUP).len(), 1);
        client.close().await.unwrap();
    });
}

/// Java `BrokerClientIntegrationTest.testCloseConnectionOnInternalServerError`: a broker that isn't ready isn't asked
/// again over the same connection, since the next one can reach another broker behind the same address. Those who have
/// the first one keep it, where Java closes it. However many lookups fail on it, they share the next one, and so does
/// one that hears of it late.
#[test]
fn a_broker_that_isnt_ready_is_asked_again_over_another_connection() {
    const LATE: &str = "persistent://public/default/late";
    run(async {
        let brokers = Cell::new(0);
        let server = SimServer::start(None, move |address| {
            brokers.set(brokers.get() + 1);
            let mut behavior = self_serving(address);
            if brokers.get() == 1 {
                let message = "Failed due to pulsar service is not ready".into();
                let not_ready = LookupAnswer::Fail { error: ServerError::ServiceNotReady, message };
                behavior.broker.default_lookup = not_ready.clone();
                behavior.broker.lookups.insert(LATE.into(), LookupAnswer::Silent);
                // Once it is sent anything else, it answers that one too.
                let late = move |_: &BaseCommand| (0..9).map(|request| reply::lookup(request, &not_ready)).collect();
                behavior.broker.on_command = Some(Box::new(late));
            }
            behavior
        })
        .await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let address = BrokerAddress::direct(server.address.clone());
        let first = client.connection(&address).await.unwrap();
        let lookups = futures_util::future::join_all((0..8).map(|_| client.lookup(TOPIC)));
        let first_to_end = futures_util::future::select(Box::pin(client.lookup(LATE)), Box::pin(lookups)).await;
        let futures_util::future::Either::Right((lookups, late)) = first_to_end else { panic!("answered too soon") };
        assert!(lookups.iter().all(|found| found.as_ref().is_ok_and(|found| *found == address)));
        first.send(BaseCommand { r#type: Type::FLOW.into(), ..Default::default() }).unwrap();
        assert_eq!(late.await.unwrap(), address);
        assert_eq!((server.connections.get(), first.is_closed()), (2, false));
        client.close().await.unwrap();
    });
}

/// Java `LookupRetryTest`, its failures by a busy broker, and what `PulsarClientException.isRetriableError` has for the
/// others: a lookup waits out what can pass at the broker, such as trouble with its metadata, with a last try just
/// before the operation timeout, which then says what went wrong.
#[test]
fn a_lookup_is_tried_again_until_the_operation_timeout() {
    let ms = Duration::from_millis;
    let looked_up = async |error| {
        let refusal = LookupAnswer::Fail { error, message: "try later".into() };
        let server = SimServer::start(None, answering(refusal)).await;
        let builder = local::PulsarClient::builder().service_url(server.service_url("pulsar"));
        let client = builder.operation_timeout(ms(3000)).build().await.unwrap();
        let started = std::time::Instant::now();
        let failed = client.lookup(TOPIC).await.unwrap_err();
        let elapsed = started.elapsed();
        assert_eq!(failed.kind(), ErrorKind::Timeout, "{failed}");
        assert!(failed.to_string().ends_with(&format!("{error:?}: try later")), "{failed}");
        assert!((ms(3000)..ms(4000)).contains(&elapsed), "{elapsed:?}");
        // After 0, 0.1, 0.3, 0.7 and 1.5 s, and once more within the last half second.
        assert_eq!((server.received(Type::LOOKUP).len(), server.connections.get()), (6, 1), "{error:?}");
        client.close().await.unwrap();
    };
    let errors = [ServerError::MetadataError, ServerError::PersistenceError, ServerError::TooManyRequests];
    run(futures_util::future::join_all(errors.map(looked_up)));
}

#[test]
fn lookups_follow_redirects() {
    run(async {
        let owner = SimServer::start(None, self_serving).await;
        let redirect = LookupAnswer::Redirect { broker: owner.address.clone(), authoritative: true };
        let service = SimServer::start(None, answering(redirect)).await;
        let client = local::PulsarClient::builder().service_url(service.service_url("pulsar")).build().await.unwrap();
        let found = client.lookup(TOPIC).await.unwrap();
        assert_eq!(found, BrokerAddress::direct(owner.address.clone()));
        let asked = owner.received(Type::LOOKUP)[0].lookupTopic.as_option().unwrap().clone();
        assert_eq!(asked.authoritative, Some(true));
        client.close().await.unwrap();
    });
}

/// A topic's partition count comes from a broker of the service URL, which the classic API asks before it creates a
/// producer or consumer: 0 for a topic that isn't partitioned.
#[test]
fn partition_counts_come_from_the_service() {
    run(async {
        let server = SimServer::start(None, |_| {
            let mut broker = SimBroker::new();
            broker.partitions.insert(TOPIC.into(), 4);
            Behavior { broker, close_after: None, push_after_connect: vec![] }
        })
        .await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        assert_eq!(client.core().partitions(TOPIC, true).await.unwrap(), 4);
        assert_eq!(client.core().partitions("persistent://public/default/other", true).await.unwrap(), 0);
        let asked = server.received(Type::PARTITIONED_METADATA)[0].partitionMetadata.as_option().unwrap().clone();
        assert_eq!(asked.topic, TOPIC);
        client.close().await.unwrap();
    });
}

#[test]
fn closing_while_a_connection_is_being_made() {
    run(async {
        let server = SimServer::start(None, self_serving).await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let address = BrokerAddress::direct(server.address.clone());
        // The connection attempt starts, then the client closes before it completes.
        let (connected, closed) = futures_util::join!(client.connection(&address), client.close());
        closed.unwrap();
        assert_eq!(connected.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        // The pool refuses later requests itself, too.
        assert_eq!(client.pool().get(&address).await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
        assert_eq!(server.connections.get(), 1);
    });
}

#[test]
fn closing_while_a_connection_attempt_fails() {
    run(async {
        let server = SimServer::start(None, |address| {
            let mut behavior = self_serving(address);
            behavior.broker.refuse = Some(ServerError::ServiceNotReady);
            behavior
        })
        .await;
        let client = local::PulsarClient::builder().service_url(server.service_url("pulsar")).build().await.unwrap();
        let address = BrokerAddress::direct(server.address.clone());
        let (connected, closed) = futures_util::join!(client.connection(&address), client.close());
        closed.unwrap();
        assert_eq!(connected.unwrap_err().kind(), ErrorKind::AlreadyClosed);
    });
}

#[test]
fn clients_print_their_loops_and_connections() {
    run(async {
        let local = local::PulsarClient::builder().service_url("pulsar://127.0.0.1:1").build().await.unwrap();
        let printed = format!("{local:?}");
        assert!(printed.contains("local::PulsarClient") && printed.contains("connections: 0"), "{printed}");
    });
    let client =
        futures_executor::block_on(PulsarClient::builder().service_url("pulsar://127.0.0.1:1").event_loops(2).build())
            .unwrap();
    assert!(format!("{client:?}").contains("event_loops: 2"));
    // With nothing placed yet, the first loop is the least loaded; the slot counts on it until dropped.
    let (slot, index) = client.place();
    assert_eq!((index, client.loads()), (0, vec![1, 0]));
    drop(slot);
    assert_eq!(client.loads(), [0, 0]);
    futures_executor::block_on(client.close()).unwrap();
}

fn lookup_job(
    local: local::PulsarClient,
) -> futures_util::future::LocalBoxFuture<'static, crate::Result<BrokerAddress>> {
    Box::pin(async move { local.lookup(TOPIC).await })
}

#[test]
fn jobs_run_on_their_loop_until_the_client_closes() {
    // The broker runs on its own thread and runtime; the client's futures are driven by a plain executor.
    let (address_tx, address_rx) = std::sync::mpsc::channel();
    let (stop_tx, stop_rx) = futures_channel::oneshot::channel::<()>();
    let broker = std::thread::spawn(move || {
        run(async move {
            let server = SimServer::start(None, self_serving).await;
            address_tx.send(server.address.clone()).unwrap();
            let _ = stop_rx.await;
        })
    });
    let address = address_rx.recv().unwrap();
    futures_executor::block_on(async {
        let client =
            PulsarClient::builder().service_url(format!("pulsar://{address}")).event_loops(2).build().await.unwrap();
        assert!(!client.threads_finished());
        assert_eq!(client.run_on(1, lookup_job).await.unwrap(), BrokerAddress::direct(address.clone()));
        client.close().await.unwrap();
        assert_eq!(client.run_on(1, lookup_job).await.unwrap_err().kind(), ErrorKind::AlreadyClosed);
    });
    stop_tx.send(()).unwrap();
    broker.join().unwrap();
}

/// Builds a thread-safe client with two event loops, started by `starter`, and returns why it failed.
fn build_failure(starter: crate::client::LoopStarter) -> crate::Error {
    let builder = PulsarClient::builder().service_url("pulsar://127.0.0.1:1").event_loops(2);
    match futures_executor::block_on(builder.build_with(starter)) {
        Ok(_) => panic!("the client started"),
        Err(error) => error,
    }
}

#[test]
fn a_loop_thread_that_cannot_be_spawned_fails_the_build() {
    use crate::client::LoopStarter;
    let starter = LoopStarter {
        // The first loop starts; the second one's thread can't be spawned.
        spawn: |name, run| {
            if name.ends_with("-1") {
                Err(std::io::Error::other("no more threads"))
            } else {
                (LoopStarter::SYSTEM.spawn)(name, run)
            }
        },
        ..LoopStarter::SYSTEM
    };
    let error = build_failure(starter);
    assert_eq!(error.kind(), ErrorKind::Other);
    assert!(error.to_string().contains("can't start an event loop thread"), "{error}");
}

/// More loops than threads can start: the build fails as they run out, without reserving room for them all first.
#[test]
fn a_loop_count_too_large_to_start_fails_the_build() {
    use crate::client::LoopStarter;
    let starter = LoopStarter { spawn: |_, _| Err(std::io::Error::other("no more threads")), ..LoopStarter::SYSTEM };
    let builder = PulsarClient::builder().service_url("pulsar://127.0.0.1:1").event_loops(usize::MAX);
    let error = futures_executor::block_on(builder.build_with(starter)).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Other, "{error}");
}

#[test]
fn a_loop_without_a_runtime_fails_the_build() {
    use crate::client::LoopStarter;
    let starter = LoopStarter { runtime: || Err(std::io::Error::other("no I/O driver")), ..LoopStarter::SYSTEM };
    let error = build_failure(starter);
    assert_eq!(error.kind(), ErrorKind::Other);
    assert!(error.to_string().contains("can't start an event loop"), "{error}");
    assert!(std::error::Error::source(&error).unwrap().to_string().contains("no I/O driver"));
}

#[test]
fn a_loop_thread_that_exits_without_answering_fails_the_build() {
    use crate::client::LoopStarter;
    let starter = LoopStarter {
        spawn: |name, run| {
            drop(run);
            std::thread::Builder::new().name(name).spawn(|| {})
        },
        ..LoopStarter::SYSTEM
    };
    let error = build_failure(starter);
    assert_eq!(error.kind(), ErrorKind::Other);
    assert!(error.to_string().contains("an event loop failed to start"), "{error}");
}
