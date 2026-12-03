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

//! The links of a task's segment producers to their brokers (docs/5-segment-engine.md §1).
//!
//! For each segment producer its task asks for, [`Links`] looks up the topic, connects, and registers the producer
//! there. It then writes the producer's frames on that connection, hands back what the broker pushes for it, and
//! closes it. It knows nothing of layouts: a producer is known by its segment and the generation of its registration,
//! whatever the task follows to decide on them.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use apache_pulsar_protocol::connection::IdKind;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::{
    BaseCommand, CommandCloseProducer, CommandProducerSuccess, MessageMetadata, ServerError,
};
use buffa::MessageView;
use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::stream::{FuturesUnordered, SelectAll};
use futures_util::{Stream, StreamExt};

use crate::conn::{ConnHandle, Push};
use crate::error::{Error, ErrorKind};
use crate::local;

/// A registration under way.
type Attempt = Pin<Box<dyn Future<Output = Registered>>>;
type Closing = Pin<Box<dyn Future<Output = (u64, u64)>>>;
type Pushes = Pin<Box<dyn Stream<Item = (u64, u64, Push)>>>;
/// Where a registration in flight registered its producer id, once it did.
type Registering = Rc<RefCell<Option<(ConnHandle, u64)>>>;
/// A registered producer: its link, the commands pushed for it, and the broker's answer.
type Linked = (Link, mpsc::UnboundedReceiver<Push>, CommandProducerSuccess);

/// The outcome of registering a segment's producer.
struct Registered {
    segment: u64,
    generation: u64,
    outcome: std::result::Result<Linked, RegisterError>,
}

/// A segment's producer as registered on a connection. Dropping it unregisters the producer id there.
struct Link {
    generation: u64,
    connection: ConnHandle,
    producer_id: u64,
}

impl Drop for Link {
    fn drop(&mut self) {
        self.connection.unregister(IdKind::Producer, self.producer_id);
    }
}

/// A segment's producer, registered: its id on its connection, the largest message the connection takes, and the
/// broker's answer.
pub(crate) struct Registration {
    pub(crate) producer_id: u64,
    pub(crate) max_message_size: usize,
    pub(crate) success: CommandProducerSuccess,
}

/// How a registration went: its segment and generation, and the registered producer or why it failed.
pub(crate) type Outcome = (u64, u64, std::result::Result<Registration, RegisterError>);

/// See the module documentation.
#[derive(Default)]
pub(crate) struct Links {
    links: HashMap<u64, Link>,
    registrations: FuturesUnordered<Attempt>,
    /// Registrations in flight, and where they registered, once they did: to close them if the task goes before
    /// they complete.
    registering: HashMap<(u64, u64), Registering>,
    /// Closes and disconnects in flight.
    closes: FuturesUnordered<Closing>,
    pushes: SelectAll<Pushes>,
}

impl Links {
    /// Looks up `topic`, connects, and registers the segment's producer there with `command`, a `CommandProducer`
    /// whose ids are set here. [`Links::poll_registered`] tells how it went.
    pub(crate) fn connect(
        &mut self,
        client: &local::PulsarClient,
        segment: u64,
        generation: u64,
        topic: String,
        command: BaseCommand,
    ) {
        let client = client.clone();
        let registered = Rc::new(RefCell::new(None));
        self.registering.insert((segment, generation), registered.clone());
        self.registrations.push(Box::pin(async move {
            let outcome = register(&client, &topic, generation, command, &registered).await;
            Registered { segment, generation, outcome }
        }));
    }

    /// A registration that completed. A registered producer is linked: its frames go out on its connection, and the
    /// commands pushed for it come from [`Links::poll_push`].
    pub(crate) fn poll_registered(&mut self, cx: &mut Context<'_>) -> Poll<Option<Outcome>> {
        let Poll::Ready(registered) = self.registrations.poll_next_unpin(cx) else { return Poll::Pending };
        let Some(Registered { segment, generation, outcome }) = registered else { return Poll::Ready(None) };
        self.registering.remove(&(segment, generation));
        let registration = match outcome {
            Ok((link, pushes, success)) => {
                let producer_id = link.producer_id;
                let max_message_size = link.connection.broker().max_message_size.map_or(5 << 20, |size| size as usize);
                self.pushes.push(Box::pin(pushes.map(move |push| (segment, generation, push))));
                self.links.insert(segment, link);
                Ok(Registration { producer_id, max_message_size, success })
            }
            Err(error) => Err(error),
        };
        Poll::Ready(Some((segment, generation, registration)))
    }

    /// A command a broker pushed for a segment's producer, or the end of its connection, with its segment and
    /// generation.
    pub(crate) fn poll_push(&mut self, cx: &mut Context<'_>) -> Poll<Option<(u64, u64, Push)>> {
        self.pushes.poll_next_unpin(cx)
    }

    /// A close that the broker answered, or whose connection went, with its segment and generation.
    pub(crate) fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Option<(u64, u64)>> {
        self.closes.poll_next_unpin(cx)
    }

    /// Whether a close or a disconnect is still under way.
    pub(crate) fn is_closing(&self) -> bool {
        !self.closes.is_empty()
    }

    /// The segment's producer of `generation` is gone from its connection: forgets its link, if it is still the
    /// current one.
    pub(crate) fn unlink(&mut self, segment: u64, generation: u64) {
        self.links.retain(|&s, link| (s, link.generation) != (segment, generation));
    }

    /// Writes a message on its segment's connection. Without a link, the connection just went: the task heard it
    /// from the pushes, and its producer writes the message again once registered anew. A connection that is going
    /// is noticed from the pushes too.
    pub(crate) fn write(
        &self,
        segment: u64,
        command: Box<BaseCommand>,
        metadata: Box<MessageMetadata>,
        payload: Bytes,
    ) {
        let Some(link) = self.links.get(&segment) else { return };
        let _ = link.connection.send_payload(command, metadata, payload);
    }

    /// Closes the segment's producer. Without a link, the connection just went: the task heard it from the pushes.
    pub(crate) fn close(&mut self, segment: u64, generation: u64) {
        let Some(link) = self.links.remove(&segment) else { return };
        debug_assert_eq!(link.generation, generation);
        self.closes.push(Box::pin(async move {
            // Its receipts keep coming until the answer: the broker answers once its pending writes are done.
            let producer_id = link.producer_id;
            let _ = link.connection.request(move |request_id| close_command(producer_id, request_id)).await;
            (segment, generation)
        }));
    }

    /// The broker and the segment's producer disagree on what was sent: ends the connection, so that the producer
    /// registers again and writes everything again. Its owners hear about it from their pushes.
    pub(crate) fn disconnect(&mut self, segment: u64, generation: u64) {
        let Some(link) = self.links.get(&segment).filter(|link| link.generation == generation) else { return };
        tracing::warn!(segment, "a receipt did not match the producer's queue: reconnecting");
        let connection = link.connection.clone();
        self.closes.push(Box::pin(async move {
            connection.close().await;
            (u64::MAX, u64::MAX)
        }));
    }

    /// Closes the registrations that never completed, so a queued wait-for-exclusive producer leaves the broker's
    /// line. Dropping them unregisters their producer ids.
    pub(crate) async fn close_unfinished(&mut self) {
        let pending: Vec<(ConnHandle, u64)> =
            self.registering.values().filter_map(|registered| registered.borrow().clone()).collect();
        self.registrations = FuturesUnordered::new();
        for (connection, producer_id) in pending {
            let _ = connection.request(move |request_id| close_command(producer_id, request_id)).await;
        }
    }
}

/// Looks up a segment's topic, connects, and registers a producer for it.
async fn register(
    client: &local::PulsarClient,
    topic: &str,
    generation: u64,
    mut command: BaseCommand,
    registered: &RefCell<Option<(ConnHandle, u64)>>,
) -> std::result::Result<Linked, RegisterError> {
    let address = client.lookup(topic).await?;
    let connection = client.connection(&address).await?;
    let (producer_id, pushes) = connection.register(IdKind::Producer).await?;
    // From here, a failure unregisters the producer id as the link drops.
    let link = Link { generation, connection, producer_id };
    command.producer.get_or_insert_default().producer_id = producer_id;
    *registered.borrow_mut() = Some((link.connection.clone(), producer_id));
    let frame = link
        .connection
        .request(move |request_id| {
            let mut command = command;
            command.producer.get_or_insert_default().request_id = request_id;
            command
        })
        .await?;
    let success = frame
        .command_view()
        .ok()
        .and_then(|c| c.producer_success.as_option().and_then(|s| s.to_owned_message().ok()))
        .ok_or(RegisterError::Unavailable("not a producer success".into()))?;
    Ok((link, pushes, success))
}

/// Why a producer or a consumer couldn't register: the broker's refusal, or no broker to ask. Credentials the broker
/// refused, or the provider couldn't supply, count as the broker's `AuthenticationError`, which isn't retried, as a
/// lookup doesn't retry them.
impl From<Error> for RegisterError {
    fn from(error: Error) -> Self {
        match error.server_error() {
            Some((error, message)) => RegisterError::Server { error, message },
            None if error.kind() == ErrorKind::Authentication => {
                RegisterError::Server { error: ServerError::AuthenticationError, message: error.message().to_string() }
            }
            None => RegisterError::Unavailable(error.to_string()),
        }
    }
}

fn close_command(producer_id: u64, request_id: u64) -> BaseCommand {
    BaseCommand {
        r#type: Type::CLOSE_PRODUCER.into(),
        close_producer: CommandCloseProducer { producer_id, request_id, ..Default::default() }.into(),
        ..Default::default()
    }
}
