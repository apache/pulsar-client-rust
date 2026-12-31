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
//! whatever the task follows to decide on them. To the brokers, it has one id for good.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use apache_pulsar_protocol::connection::IdKind;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::{BaseCommand, CommandCloseProducer, CommandProducerSuccess, MessageMetadata};
use buffa::MessageView;
use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::future::join_all;
use futures_util::stream::{FuturesUnordered, SelectAll};
use futures_util::{Stream, StreamExt};

use crate::conn::{ConnHandle, Push};
use crate::error::ErrorKind;
use crate::local::LocalClient;

/// A registration under way.
type Attempt = Pin<Box<dyn Future<Output = Registered>>>;
/// A close under way, which gives its segment and generation once done, or a disconnect, which gives none.
type Closing = Pin<Box<dyn Future<Output = Option<(u64, u64)>>>>;
type Pushes = Pin<Box<dyn Stream<Item = (u64, u64, Push)>>>;
/// Where a registration in flight registers its producer id, once it does.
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
#[derive(Debug)]
pub struct Registration {
    pub producer_id: u64,
    pub max_message_size: usize,
    pub success: CommandProducerSuccess,
}

/// How a registration went: its segment and generation, and the registered producer or why it failed.
pub type Outcome = (u64, u64, std::result::Result<Registration, RegisterError>);

/// See the module documentation.
#[allow(missing_debug_implementations, reason = "its futures and streams have no `Debug`, and nothing prints it")]
#[derive(Default)]
pub struct Links {
    /// The id of each segment's producer, which it keeps for good.
    ids: HashMap<u64, u64>,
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
    pub fn connect(
        &mut self,
        client: &LocalClient,
        segment: u64,
        generation: u64,
        topic: String,
        command: BaseCommand,
    ) {
        let producer_id = *self.ids.entry(segment).or_insert_with(|| client.new_producer_id());
        // After a refused message, the registration before is linked still, under the same id.
        self.links.remove(&segment);
        let client = client.clone();
        let registered = Rc::new(RefCell::new(None));
        self.registering.insert((segment, generation), registered.clone());
        self.registrations.push(Box::pin(async move {
            let outcome = register(&client, &topic, generation, producer_id, command, &registered).await;
            Registered { segment, generation, outcome }
        }));
    }

    /// A registration that completed. A registered producer is linked: its frames go out on its connection, and the
    /// commands pushed for it come from [`Links::poll_push`].
    pub fn poll_registered(&mut self, cx: &mut Context<'_>) -> Poll<Option<Outcome>> {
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
    pub fn poll_push(&mut self, cx: &mut Context<'_>) -> Poll<Option<(u64, u64, Push)>> {
        self.pushes.poll_next_unpin(cx)
    }

    /// A close that the broker answered, or whose connection went, with its segment and generation.
    pub fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Option<(u64, u64)>> {
        loop {
            let Some(closed) = ready!(self.closes.poll_next_unpin(cx)) else { return Poll::Ready(None) };
            // The producers of a connection that ended with a disconnect hear about it from their pushes.
            if closed.is_some() {
                return Poll::Ready(closed);
            }
        }
    }

    /// Whether a close or a disconnect is still under way.
    pub fn is_closing(&self) -> bool {
        !self.closes.is_empty()
    }

    /// The segment's producer of `generation` is gone from its connection: forgets its link, if it is still the
    /// current one.
    pub fn unlink(&mut self, segment: u64, generation: u64) {
        self.links.retain(|&s, link| (s, link.generation) != (segment, generation));
    }

    /// Writes a message on its segment's connection. Without a link, the connection just went: the task heard it
    /// from the pushes, and its producer writes the message again once registered anew. A connection that is going
    /// is noticed from the pushes too.
    pub fn write(&self, segment: u64, command: Box<BaseCommand>, metadata: Box<MessageMetadata>, payload: Bytes) {
        let Some(link) = self.links.get(&segment) else { return };
        let _ = link.connection.send_payload(command, metadata, payload);
    }

    /// Closes the segment's producer. Without a link, the connection just went: the task heard it from the pushes.
    pub fn close(&mut self, segment: u64, generation: u64) {
        let Some(link) = self.links.remove(&segment) else { return };
        debug_assert_eq!(link.generation, generation);
        self.closes.push(Box::pin(async move {
            // Its receipts keep coming until the answer: the broker answers once its pending writes are done.
            let producer_id = link.producer_id;
            let _ = link.connection.request(move |request_id| close_command(producer_id, request_id)).await;
            Some((segment, generation))
        }));
    }

    /// The broker and the segment's producer disagree on what was sent: ends the connection, so that the producer
    /// registers again and writes everything again. Its owners hear about it from their pushes.
    pub fn disconnect(&mut self, segment: u64, generation: u64) {
        let Some(link) = self.links.get(&segment).filter(|link| link.generation == generation) else { return };
        tracing::warn!(segment, "a receipt did not match the producer's queue: reconnecting");
        let connection = link.connection.clone();
        self.closes.push(Box::pin(async move {
            connection.close().await;
            None
        }));
    }

    /// Closes the registrations that never completed, all at once, so a queued wait-for-exclusive producer leaves the
    /// broker's line. Dropping them unregisters their producer ids.
    pub async fn close_unfinished(&mut self) {
        let pending: Vec<(ConnHandle, u64)> =
            self.registering.values().filter_map(|registered| registered.borrow().clone()).collect();
        self.registrations = FuturesUnordered::new();
        let close = async |(connection, producer_id): (ConnHandle, u64)| {
            let _ = connection.request(move |request_id| close_command(producer_id, request_id)).await;
        };
        join_all(pending.into_iter().map(close)).await;
    }
}

/// Looks up a segment's topic, connects, and registers its producer there as `producer_id`.
async fn register(
    client: &LocalClient,
    topic: &str,
    generation: u64,
    producer_id: u64,
    mut command: BaseCommand,
    registered: &RefCell<Option<(ConnHandle, u64)>>,
) -> std::result::Result<Linked, RegisterError> {
    let address = client.lookup(topic).await?;
    let connection = client.connection(&address).await?;
    let pushes = connection.register_producer(producer_id)?;
    // From here, a failure unregisters the producer id as the link drops.
    let link = Link { generation, connection, producer_id };
    command.producer.get_or_insert_default().producer_id = producer_id;
    *registered.borrow_mut() = Some((link.connection.clone(), producer_id));
    let response = link
        .connection
        .request(move |request_id| {
            let mut command = command;
            command.producer.get_or_insert_default().request_id = request_id;
            command
        })
        .await;
    if let Err(error) = &response
        && error.kind() == ErrorKind::Timeout
    {
        // The broker may still create the producer, and one it keeps would refuse any other of its name. Java's v4
        // producer closes it on the same connection, without waiting.
        link.connection.send_request(move |request_id| close_command(producer_id, request_id));
    }
    let success = response?
        .command_view()
        .ok()
        .and_then(|c| c.producer_success.as_option().and_then(|s| s.to_owned_message().ok()))
        .ok_or(RegisterError::Unavailable("not a producer success".into()))?;
    Ok((link, pushes, success))
}

fn close_command(producer_id: u64, request_id: u64) -> BaseCommand {
    BaseCommand {
        r#type: Type::CLOSE_PRODUCER.into(),
        close_producer: CommandCloseProducer { producer_id, request_id, ..Default::default() }.into(),
        ..Default::default()
    }
}
