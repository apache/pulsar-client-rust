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

//! The task that runs one producer on its loop: `apache-pulsar`'s scalable producer, or the classic one
//! (docs/9-classic-api.md §7).
//!
//! It owns the sans-IO producer, a [`Machine`], and the stream of its updates (a scalable producer's layouts), and
//! does what the producer asks: the producers of its topics are looked up, connected, registered, written to and
//! closed through their [`Links`]. It feeds back the outcome, the commands the brokers push for each, the updates, the
//! partition counts a classic producer asks for, and the passing of time, and answers the application's sends,
//! flushes and close. Everything is polled from one future.

use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::task::{Context, Poll};
use std::time::Instant;

use apache_pulsar_protocol::frame::Frame;
use apache_pulsar_protocol::producer::{Action, Machine, OutgoingMessage, SendError, SendId};
use apache_pulsar_protocol::proto::ServerError;
use apache_pulsar_protocol::proto::base_command::Type;
use buffa::{EnumValue, MessageView};
use futures_channel::{mpsc, oneshot};
use futures_util::{Stream, StreamExt};

use crate::conn::Push;
use crate::error::{Error, ErrorKind, Result, server_error_kind};
use crate::links::producer::{Links, Registration};
use crate::local::LocalClient;
use crate::memory::Reservation;

/// What a producer handle asks of its task. `Id` is what a send completes with: the producer's [`Machine::Id`].
#[derive(Debug)]
pub enum Request<Id> {
    Send {
        message: OutgoingMessage,
        publish_time: u64,
        /// The message's room under the memory limit. It goes back when the message completes, or when the
        /// request drops untaken.
        room: Reservation,
        /// Whether its batch goes out at once, as for a blocking send.
        flush: bool,
        reply: oneshot::Sender<Result<Id>>,
    },
    Flush {
        reply: oneshot::Sender<Result<()>>,
    },
    /// `None` when the last handle dropped, or the client is closing: close in the background.
    Close {
        reply: Option<oneshot::Sender<Result<()>>>,
    },
}

type Sleep = Pin<Box<dyn Future<Output = ()>>>;

/// Where to answer a send, and the room its message holds.
type Reply<Id> = (oneshot::Sender<Result<Id>>, Reservation);

/// What a producer's updates come from: a scalable producer's layout watch.
pub type Updates<M> = Pin<Box<dyn Stream<Item = <M as Machine>::Update>>>;

/// See the module documentation.
#[allow(missing_debug_implementations, reason = "its futures and streams have no `Debug`, and nothing prints it")]
pub struct Task<M: Machine> {
    producer: M,
    client: LocalClient,
    updates: Updates<M>,
    /// The client keeps a sender of its own, to close the producer: the channel doesn't end while the task runs.
    requests: mpsc::UnboundedReceiver<Request<M::Id>>,
    last_sequence: Arc<AtomicI64>,
    links: Links,
    /// Sends in flight: where to answer each, and the room it holds.
    replies: HashMap<SendId, Reply<M::Id>>,
    /// Flushes: the last send each waits for, the first failure among them, and where to answer.
    flushes: Vec<(SendId, Option<Error>, oneshot::Sender<Result<()>>)>,
    last_send: Option<SendId>,
    /// Answered with the producer's name once it is created.
    created: Option<oneshot::Sender<Result<Option<String>>>>,
    close_replies: Vec<oneshot::Sender<Result<()>>>,
    closed: bool,
    timer: Option<(Instant, Sleep)>,
    /// The partition count the producer asked for, being looked up.
    lookup: Option<Pin<Box<dyn Future<Output = Option<u32>>>>>,
    /// The last registration whose sends were refused, its segment and generation: the log tells of each once.
    refused: Option<(u64, u64)>,
}

impl<M: Machine> Task<M>
where
    M::Id: Clone,
{
    /// A task for `producer` on `client`'s loop. It answers `created` once the producer is created, with its name,
    /// and keeps `last_sequence` at the highest sequence id the brokers confirmed.
    pub fn new(
        producer: M,
        client: LocalClient,
        updates: Updates<M>,
        requests: mpsc::UnboundedReceiver<Request<M::Id>>,
        last_sequence: Arc<AtomicI64>,
        created: oneshot::Sender<Result<Option<String>>>,
    ) -> Self {
        last_sequence.store(producer.last_sequence_id(), Ordering::Release);
        Self {
            producer,
            client,
            updates,
            requests,
            last_sequence,
            links: Links::default(),
            replies: HashMap::new(),
            flushes: Vec::new(),
            last_send: None,
            created: Some(created),
            close_replies: Vec::new(),
            closed: false,
            timer: None,
            lookup: None,
            refused: None,
        }
    }

    /// Runs the producer until it is closed.
    pub async fn run(mut self) {
        poll_fn(|cx| self.poll(cx)).await;
        // Requests that came in as the producer closed fail as they drop: their senders see no answer coming, and
        // their room goes back.
        self.requests.close();
        while self.requests.try_recv().is_ok() {}
        self.links.close_unfinished().await;
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            let mut progressed = false;
            progressed |= self.poll_requests(cx);
            progressed |= self.poll_updates(cx);
            progressed |= self.poll_registrations(cx);
            // Pushes before close answers: a receipt read with the answer to a close came before it on the wire,
            // and must complete its message before the close fails what is left.
            progressed |= self.poll_pushes(cx);
            progressed |= self.poll_closes(cx);
            progressed |= self.poll_timer(cx);
            progressed |= self.poll_lookup(cx);
            // An action may start a future (a registration, a close) that must be polled before going to sleep.
            progressed |= self.drain_actions();
            if self.closed && !self.links.is_closing() {
                return Poll::Ready(());
            }
            if !progressed {
                return Poll::Pending;
            }
        }
    }

    fn poll_requests(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some(request)) = self.requests.poll_next_unpin(cx) {
            progressed = true;
            let now = Instant::now();
            match request {
                Request::Send { message, publish_time, room, flush, reply } => {
                    match self.producer.send(message, publish_time, now) {
                        Ok(send) => {
                            self.last_send = Some(send);
                            self.replies.insert(send, (reply, room));
                            if flush {
                                self.producer.flush();
                            }
                        }
                        // Its room goes back as it drops.
                        Err(error) => {
                            let _ = reply.send(Err(send_error(error)));
                        }
                    }
                }
                Request::Flush { reply } => {
                    self.producer.flush();
                    match self.last_send {
                        Some(last) if self.producer.oldest_outstanding().is_some_and(|oldest| oldest <= last) => {
                            self.flushes.push((last, None, reply));
                        }
                        _ => {
                            let _ = reply.send(Ok(()));
                        }
                    }
                }
                // The task ends once closed, so a close comes before that; closing again is a no-op.
                Request::Close { reply } => {
                    self.close_replies.extend(reply);
                    self.producer.close(now);
                }
            }
        }
        progressed
    }

    fn poll_updates(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some(update)) = self.updates.poll_next_unpin(cx) {
            progressed = true;
            self.producer.on_update(update, Instant::now());
        }
        progressed
    }

    fn poll_registrations(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some((segment, generation, outcome))) = self.links.poll_registered(cx) {
            progressed = true;
            let now = Instant::now();
            match outcome {
                Ok(Registration { producer_id, max_message_size, success }) => {
                    self.producer.on_registered(segment, generation, producer_id, &success, max_message_size, now);
                    self.last_sequence.store(self.producer.last_sequence_id(), Ordering::Release);
                }
                Err(error) => self.producer.on_register_failed(segment, generation, error, now),
            }
        }
        progressed
    }

    fn poll_closes(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some((segment, generation))) = self.links.poll_closed(cx) {
            progressed = true;
            self.producer.on_producer_closed(segment, generation, Instant::now());
        }
        progressed
    }

    fn poll_pushes(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some((segment, generation, push))) = self.links.poll_push(cx) {
            progressed = true;
            match push {
                Push::Command(frame) => self.on_push(segment, generation, &frame),
                // The connection closed, and the producer with it.
                Push::Closed(_) => self.unlink(segment, generation),
            }
        }
        progressed
    }

    fn on_push(&mut self, segment: u64, generation: u64, frame: &Frame) {
        let Ok(command) = frame.command_view() else { return };
        let Ok(command) = command.to_owned_message() else { return };
        let now = Instant::now();
        match command.r#type {
            EnumValue::Known(Type::SEND_RECEIPT) => {
                self.producer.on_receipt(segment, generation, &command.send_receipt, now);
                self.last_sequence.store(self.producer.last_sequence_id(), Ordering::Release);
            }
            EnumValue::Known(Type::SEND_ERROR) => {
                let refused = &command.send_error;
                // A message that isn't allowed fails with the error, and a terminated topic has its own way.
                let again = !matches!(refused.error, ServerError::NotAllowedError | ServerError::TopicTerminatedError);
                let registration = Some((segment, generation));
                if again && self.refused != registration {
                    self.refused = registration;
                    let (producer, error) = (self.producer.producer_name(), refused.error);
                    tracing::warn!(producer, segment, ?error, "a send was refused, trying again: {}", refused.message);
                }
                self.producer.on_send_error(segment, generation, refused, now);
            }
            // The broker closed the producer (an unload, a terminated topic) or moved the topic: the only other
            // commands it pushes to a producer.
            _ => self.unlink(segment, generation),
        }
    }

    /// The segment's producer of `generation` is gone from its connection: forget its link, if it is still the
    /// current one, and tell the producer.
    fn unlink(&mut self, segment: u64, generation: u64) {
        self.links.unlink(segment, generation);
        self.producer.on_disconnected(segment, generation, Instant::now());
    }

    fn poll_timer(&mut self, cx: &mut Context<'_>) -> bool {
        let Some(deadline) = self.producer.poll_timeout() else {
            self.timer = None;
            return false;
        };
        // A sleep only completes once its deadline has passed: either way, the deadline is reached.
        if deadline > Instant::now() && self.poll_sleep(deadline, cx).is_pending() {
            return false;
        }
        self.timer = None;
        self.producer.handle_timeout(Instant::now());
        true
    }

    /// Looks up the partition count the producer asks for, one lookup at a time, and passes it on.
    fn poll_lookup(&mut self, cx: &mut Context<'_>) -> bool {
        if self.lookup.is_none()
            && let Some(topic) = self.producer.poll_partition_lookup()
        {
            let client = self.client.clone();
            self.lookup = Some(Box::pin(async move {
                let partitions = client.partitions(&topic, false).await;
                partitions.inspect_err(|error| tracing::warn!(%topic, %error, "looking up the partitions failed")).ok()
            }));
        }
        let Some(lookup) = &mut self.lookup else { return false };
        let Poll::Ready(partitions) = lookup.as_mut().poll(cx) else { return false };
        self.lookup = None;
        self.producer.on_partition_count(partitions, Instant::now());
        true
    }

    /// Polls the sleep until `deadline`, starting a new one when the deadline changed.
    fn poll_sleep(&mut self, deadline: Instant, cx: &mut Context<'_>) -> Poll<()> {
        if self.timer.as_ref().is_none_or(|(at, _)| *at != deadline) {
            self.timer = Some((deadline, Box::pin(compio::time::sleep_until(deadline))));
        }
        let (_, sleep) = self.timer.as_mut().unwrap();
        sleep.as_mut().poll(cx)
    }

    fn drain_actions(&mut self) -> bool {
        let mut progressed = false;
        while let Some(action) = self.producer.poll_action() {
            progressed = true;
            match action {
                Action::Connect { segment, generation, topic } => self.connect(segment, generation, topic),
                Action::Send { segment, command, metadata, payload } => {
                    self.links.write(segment, command, metadata, payload);
                }
                Action::CloseProducer { segment, generation } => self.links.close(segment, generation),
                Action::Disconnect { segment, generation } => self.links.disconnect(segment, generation),
                Action::Done { send, result } => self.done(send, result),
                Action::Created(result) => {
                    let created = self.created.take().expect("a producer is created once");
                    let name = self.producer.producer_name().map(str::to_string);
                    let _ = created.send(result.map(|()| name).map_err(send_error));
                }
                Action::Closed => {
                    self.closed = true;
                    for reply in self.close_replies.drain(..) {
                        let _ = reply.send(Ok(()));
                    }
                }
            }
        }
        progressed
    }

    fn connect(&mut self, segment: u64, generation: u64, topic: String) {
        let Some(command) = self.producer.register_command(segment, 0) else { return };
        self.links.connect(&self.client, segment, generation, topic, command);
    }

    fn done(&mut self, send: SendId, result: std::result::Result<M::Id, SendError>) {
        let result = result.map_err(send_error);
        let (reply, room) = self.replies.remove(&send).expect("a send in flight");
        // The room goes back first, so a send chained on this one finds it.
        drop(room);
        let _ = reply.send(result.clone());
        // A flush fails if a send it waits for failed, as Java's does.
        if let Err(error) = &result {
            for (_, failure, _) in self.flushes.iter_mut().filter(|(last, ..)| send <= *last) {
                failure.get_or_insert_with(|| error.clone());
            }
        }
        // A flush is done once none of the sends it waits for is outstanding.
        let oldest = self.producer.oldest_outstanding();
        let (finished, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.flushes)
            .into_iter()
            .partition(|(last, ..)| oldest.is_none_or(|oldest| oldest > *last));
        self.flushes = waiting;
        for (_, failure, reply) in finished {
            let _ = reply.send(failure.map_or(Ok(()), Err));
        }
    }
}

/// The public error for a send's failure.
pub fn send_error(error: SendError) -> Error {
    let kind = match &error {
        SendError::Connection(refused) => return refused.clone().into(),
        SendError::AlreadyClosed => ErrorKind::AlreadyClosed,
        SendError::Timeout | SendError::TimedOutRetrying(_) | SendError::Unavailable(_) => ErrorKind::Timeout,
        SendError::Server { error, .. } => server_error_kind(EnumValue::Known(*error)),
        SendError::TooLarge { .. } => ErrorKind::MessageTooLarge,
        SendError::Routing(_) => ErrorKind::Other,
        SendError::InvalidPartition { .. } => ErrorKind::InvalidConfiguration,
    };
    Error::with_source(kind, error.to_string(), error)
}

#[cfg(test)]
mod tests {
    use apache_pulsar_protocol::connection::ConnectionError;
    use apache_pulsar_protocol::layout::LayoutError;

    use super::*;

    #[test]
    fn send_failures_map_to_kinds() {
        let terminated = SendError::Server { error: ServerError::TopicTerminatedError, message: "sealed".into() };
        let refused = SendError::Connection(ConnectionError::Certificate("expired".into()));
        let cases = [
            (refused, ErrorKind::InvalidConfiguration),
            (SendError::AlreadyClosed, ErrorKind::AlreadyClosed),
            (SendError::Timeout, ErrorKind::Timeout),
            (SendError::TimedOutRetrying("no broker".into()), ErrorKind::Timeout),
            (SendError::Unavailable("no broker".into()), ErrorKind::Timeout),
            (terminated, ErrorKind::TopicTerminated),
            (SendError::TooLarge { size: 6, limit: 5 }, ErrorKind::MessageTooLarge),
            (SendError::Routing(LayoutError::NoActiveSegment), ErrorKind::Other),
            (SendError::InvalidPartition { partition: 3, partitions: 3 }, ErrorKind::InvalidConfiguration),
        ];
        for (failure, kind) in cases {
            let message = failure.to_string();
            let error = send_error(failure);
            assert_eq!(error.kind(), kind, "{message}");
            assert_eq!(error.to_string(), format!("{kind:?}: {message}"));
        }
    }
}
