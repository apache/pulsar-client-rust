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

//! The links of a task's segment consumers to their brokers (docs/5-segment-engine.md §1).
//!
//! For each segment consumer its task asks for, [`Links`] looks up the topic, connects, and subscribes the consumer
//! there. It then sends the consumer's commands on that connection, asks the broker what the consumer asks (the
//! segment's last message id, where the subscription is, a seek, an unsubscribe), hands back what the broker pushes for
//! it, and closes it. It knows nothing of layouts or assignments: a consumer is known by its segment and the generation
//! of its subscription, whatever the task follows to decide on them.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::{self, Future};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use apache_pulsar_protocol::connection::IdKind;
use apache_pulsar_protocol::consumer_machine::{Answer, Ask};
use apache_pulsar_protocol::frame::Frame;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::{
    BaseCommand, CommandCloseConsumer, CommandGetLastMessageId, CommandGetLastMessageIdResponse, CommandUnsubscribe,
};
use buffa::MessageView;
use futures_channel::mpsc;
use futures_util::future::join_all;
use futures_util::stream::{FuturesUnordered, SelectAll};
use futures_util::{Stream, StreamExt};

use crate::conn::{ConnHandle, Push};
use crate::error::{Error, ErrorKind, Result};
use crate::local::LocalClient;

/// A subscribe under way.
type Attempt = Pin<Box<dyn Future<Output = Subscribed>>>;
type Closing = Pin<Box<dyn Future<Output = (u64, u64)>>>;
/// What a segment's subscription of a generation was asked: the broker's answer.
type Asking = Pin<Box<dyn Future<Output = (u64, u64, Answer)>>>;
type Pushes = Pin<Box<dyn Stream<Item = (u64, u64, Push)>>>;
/// Where a subscribe in flight registered its consumer id, once it did.
type Registering = Rc<RefCell<Option<(ConnHandle, u64)>>>;
/// A subscribed consumer: its link, and the commands pushed for it.
type Linked = (Link, mpsc::UnboundedReceiver<Push>);

/// How a subscribe went: its segment and generation, and the consumer's id on its connection or why it failed.
pub type Outcome = (u64, u64, std::result::Result<u64, RegisterError>);

/// The outcome of subscribing a segment's consumer.
struct Subscribed {
    segment: u64,
    generation: u64,
    outcome: std::result::Result<Linked, RegisterError>,
}

/// A consumer as registered on a connection: a segment's, or a registration with the topic's controller. Dropping it
/// unregisters the consumer id there.
#[derive(Debug)]
pub struct Link {
    pub generation: u64,
    pub connection: ConnHandle,
    pub consumer_id: u64,
}

impl Drop for Link {
    fn drop(&mut self) {
        self.connection.unregister(IdKind::Consumer, self.consumer_id);
    }
}

/// See the module documentation.
#[allow(missing_debug_implementations, reason = "its futures and streams have no `Debug`, and nothing prints it")]
#[derive(Default)]
pub struct Links {
    links: HashMap<u64, Link>,
    subscriptions: FuturesUnordered<Attempt>,
    /// Subscribes in flight, and where they registered, once they did: to close them if the task goes before they
    /// complete.
    registering: HashMap<(u64, u64), Registering>,
    closes: FuturesUnordered<Closing>,
    asks: FuturesUnordered<Asking>,
    pushes: SelectAll<Pushes>,
}

impl Links {
    /// Looks up `topic`, connects, and subscribes the segment's consumer there with `command`, a `CommandSubscribe`
    /// whose ids are set here. [`Links::poll_subscribed`] tells how it went.
    pub fn subscribe(
        &mut self,
        client: &LocalClient,
        segment: u64,
        generation: u64,
        topic: String,
        command: BaseCommand,
    ) {
        let client = client.clone();
        let registered = Rc::new(RefCell::new(None));
        self.registering.insert((segment, generation), registered.clone());
        self.subscriptions.push(Box::pin(async move {
            let outcome = subscribe(&client, &topic, generation, command, &registered).await;
            Subscribed { segment, generation, outcome }
        }));
    }

    /// A subscribe that completed. A subscribed consumer is linked: its commands go out on its connection, and the
    /// commands pushed for it come from [`Links::poll_push`].
    pub fn poll_subscribed(&mut self, cx: &mut Context<'_>) -> Poll<Option<Outcome>> {
        let Poll::Ready(subscribed) = self.subscriptions.poll_next_unpin(cx) else { return Poll::Pending };
        let Some(Subscribed { segment, generation, outcome }) = subscribed else { return Poll::Ready(None) };
        self.registering.remove(&(segment, generation));
        let subscription = match outcome {
            Ok((link, pushes)) => {
                let consumer_id = link.consumer_id;
                self.pushes.push(Box::pin(pushes.map(move |push| (segment, generation, push))));
                self.links.insert(segment, link);
                Ok(consumer_id)
            }
            Err(error) => Err(error),
        };
        Poll::Ready(Some((segment, generation, subscription)))
    }

    /// A command a broker pushed for a segment's consumer, or the end of its connection, with its segment and
    /// generation.
    pub fn poll_push(&mut self, cx: &mut Context<'_>) -> Poll<Option<(u64, u64, Push)>> {
        self.pushes.poll_next_unpin(cx)
    }

    /// A close that the broker answered, or whose connection went, with its segment and generation.
    pub fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Option<(u64, u64)>> {
        self.closes.poll_next_unpin(cx)
    }

    /// The answer to what a segment consumer's subscription was asked, with its segment and generation.
    pub fn poll_answer(&mut self, cx: &mut Context<'_>) -> Poll<Option<(u64, u64, Answer)>> {
        self.asks.poll_next_unpin(cx)
    }

    /// Whether a close is still under way.
    pub fn is_closing(&self) -> bool {
        !self.closes.is_empty()
    }

    /// The generation of the segment consumer's link, if it has one.
    pub fn generation(&self, segment: u64) -> Option<u64> {
        self.links.get(&segment).map(|link| link.generation)
    }

    /// The segment's consumer of `generation` is gone from its connection: forgets its link, if it is still the
    /// current one.
    pub fn unlink(&mut self, segment: u64, generation: u64) {
        self.links.retain(|&s, link| (s, link.generation) != (segment, generation));
    }

    /// Sends a flow, an ack or a redelivery request on the segment consumer's connection. Without a link, the
    /// connection just went: the task heard it from the pushes. A connection that is going is noticed from the pushes
    /// too.
    pub fn send(&self, segment: u64, command: BaseCommand) {
        let Some(link) = self.links.get(&segment) else { return };
        let _ = link.connection.send(command);
    }

    /// Asks the broker `ask` for the segment consumer's subscription of `generation`, on its connection. Without that
    /// link, the connection just went, as the task heard from the pushes: the answer is at once that there is none.
    pub fn ask(&mut self, segment: u64, generation: u64, ask: Ask) {
        let Some(link) = self.links.get(&segment).filter(|link| link.generation == generation) else {
            let gone = Err(Error::new(ErrorKind::NotConnected, "the consumer's connection closed"));
            self.asks.push(Box::pin(future::ready((segment, generation, answer(&ask, gone)))));
            return;
        };
        let (connection, consumer_id) = (link.connection.clone(), link.consumer_id);
        self.asks.push(Box::pin(async move {
            let command = ask.clone();
            let response = connection.request(move |request_id| ask_command(command, consumer_id, request_id)).await;
            (segment, generation, answer(&ask, response))
        }));
    }

    /// Closes the segment's consumer on the broker. Without a link, the connection just went: the task heard it from
    /// the pushes.
    pub fn close(&mut self, segment: u64, generation: u64) {
        let Some(link) = self.links.remove(&segment) else { return };
        self.closes.push(Box::pin(async move {
            let consumer_id = link.consumer_id;
            let _ = link.connection.request(move |request_id| close_command(consumer_id, request_id)).await;
            (segment, generation)
        }));
    }

    /// Closes the subscribes that never completed, all at once, so that the broker doesn't keep a consumer nobody
    /// reads. Dropping them unregisters their consumer ids.
    pub async fn close_unfinished(&mut self) {
        let pending: Vec<(ConnHandle, u64)> =
            self.registering.values().filter_map(|registered| registered.borrow().clone()).collect();
        self.subscriptions = FuturesUnordered::new();
        let close = async |(connection, consumer_id): (ConnHandle, u64)| {
            let _ = connection.request(move |request_id| close_command(consumer_id, request_id)).await;
        };
        join_all(pending.into_iter().map(close)).await;
    }
}

/// Looks up a segment's topic, connects, and subscribes a consumer there.
async fn subscribe(
    client: &LocalClient,
    topic: &str,
    generation: u64,
    mut command: BaseCommand,
    registered: &RefCell<Option<(ConnHandle, u64)>>,
) -> std::result::Result<Linked, RegisterError> {
    let address = client.lookup(topic).await?;
    let connection = client.connection(&address).await?;
    let (consumer_id, pushes) = connection.register(IdKind::Consumer).await?;
    // From here, a failure unregisters the consumer id as the link drops.
    let link = Link { generation, connection, consumer_id };
    command.subscribe.get_or_insert_default().consumer_id = consumer_id;
    *registered.borrow_mut() = Some((link.connection.clone(), consumer_id));
    let response = link
        .connection
        .request(move |request_id| {
            let mut command = command;
            command.subscribe.get_or_insert_default().request_id = request_id;
            command
        })
        .await;
    if let Err(error) = &response
        && error.kind() == ErrorKind::Timeout
    {
        // The broker may still create the consumer, and one it keeps would refuse the next subscribe to an Exclusive
        // subscription. Java's v4 consumer closes it on the same connection, without waiting.
        link.connection.send_request(move |request_id| close_command(consumer_id, request_id));
    }
    response?;
    Ok((link, pushes))
}

fn close_command(consumer_id: u64, request_id: u64) -> BaseCommand {
    BaseCommand {
        r#type: Type::CLOSE_CONSUMER.into(),
        close_consumer: CommandCloseConsumer { consumer_id, request_id, ..Default::default() }.into(),
        ..Default::default()
    }
}

/// The request that asks the broker `ask` for the consumer `consumer_id`.
fn ask_command(ask: Ask, consumer_id: u64, request_id: u64) -> BaseCommand {
    match ask {
        Ask::LastMessageId { .. } | Ask::Position => BaseCommand {
            r#type: Type::GET_LAST_MESSAGE_ID.into(),
            getLastMessageId: CommandGetLastMessageId { consumer_id, request_id, ..Default::default() }.into(),
            ..Default::default()
        },
        Ask::Seek(mut command) => {
            command.seek.get_or_insert_default().request_id = request_id;
            *command
        }
        Ask::Unsubscribe => BaseCommand {
            r#type: Type::UNSUBSCRIBE.into(),
            unsubscribe: CommandUnsubscribe { consumer_id, request_id, ..Default::default() }.into(),
            ..Default::default()
        },
    }
}

/// The answer to `ask`, from the broker's response or the request's failure.
fn answer(ask: &Ask, response: Result<Frame>) -> Answer {
    match ask {
        Ask::LastMessageId { call } => {
            let id = response.map(|frame| EntryId::from_proto(&last_message_id(&frame).last_message_id));
            Answer::LastMessageId { call: *call, id: id.map_err(RegisterError::from) }
        }
        Ask::Position => Answer::Position(response.and_then(|frame| position(&frame)).map_err(RegisterError::from)),
        Ask::Seek(_) => Answer::Sought(response.map(drop).map_err(RegisterError::from)),
        Ask::Unsubscribe => Answer::Unsubscribed(response.map(drop).map_err(RegisterError::from)),
    }
}

/// The response to a `CommandGetLastMessageId`.
fn last_message_id(frame: &Frame) -> CommandGetLastMessageIdResponse {
    // It decoded once already, as the connection matched it to its request.
    let command = frame.command_view().ok().and_then(|view| view.to_owned_message().ok()).unwrap_or_default();
    command.getLastMessageIdResponse.into_option().unwrap_or_default()
}

/// The mark-delete position of the subscription, which the brokers give for one on a persistent topic.
fn position(frame: &Frame) -> Result<EntryId> {
    let position = last_message_id(frame).consumer_mark_delete_position;
    let position = position.as_option().map(EntryId::from_proto);
    position.ok_or_else(|| Error::new(ErrorKind::Other, "the broker didn't tell where the subscription is"))
}

#[cfg(test)]
mod tests {
    use apache_pulsar_protocol::proto::MessageIdData;
    use buffa::Message;

    use super::*;

    /// The answer for the last message id has the subscription's position too, unless the broker leaves it out, as it
    /// can.
    #[test]
    fn a_broker_that_doesnt_tell_where_the_subscription_is_fails_the_ask() {
        let answered = |position: Option<MessageIdData>| {
            let response = CommandGetLastMessageIdResponse {
                consumer_mark_delete_position: position.into(),
                ..Default::default()
            };
            let command = BaseCommand {
                r#type: Type::GET_LAST_MESSAGE_ID_RESPONSE.into(),
                getLastMessageIdResponse: response.into(),
                ..Default::default()
            };
            answer(&Ask::Position, Ok(Frame { command: command.encode_to_vec().into(), payload: None }))
        };
        let position = MessageIdData { ledgerId: 10, entryId: 4, ..Default::default() };
        assert_eq!(answered(Some(position.clone())), Answer::Position(Ok(EntryId::from_proto(&position))));
        let untold = answered(None);
        let Answer::Position(Err(RegisterError::Unavailable(why))) = &untold else { panic!("{untold:?}") };
        assert!(why.contains("didn't tell where the subscription is"), "{why}");
    }
}
