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

//! The task that runs one consumer on its loop: `apache-pulsar`'s Queue or Checkpoint consumer, or the classic
//! consumer (docs/9-classic-api.md §7).
//!
//! It owns the sans-IO consumer, a [`Machine`], and the stream of its updates (the layouts it follows), and does what
//! the consumer asks: its segments' consumers are looked up, connected, subscribed, sent their flows, acks and
//! redelivery requests, asked for their last message ids, seeks and unsubscribes, and closed through their [`Links`].
//! It feeds back the outcome, the commands the brokers push for each segment's consumer, the broker's answers, the
//! updates and the passing of time. It hands the application its messages as receives ask for them, in the order they
//! asked, and does on the consumer what the application asks: its acks, its checkpoints, its seeks, its unsubscribes,
//! its close. It tells the application how each seek and unsubscribe went, the last message ids it asked for, and
//! whether there is a message to read, and passes the news of Failover's active consumer to its [`Listener`]. It looks
//! up the partition counts that a classic consumer asks for, of its partitioned topics, or the topics that match its
//! pattern, which it has a broker watch. Everything is polled from one future.
//!
//! A consumer that registers with the topic's controller, a Checkpoint consumer in a group, does it through the
//! [`Controller`] that `apache-pulsar` gives its task, as it finds the controller with the topic's layout.

use std::collections::{HashMap, VecDeque};
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use apache_pulsar_protocol::consumer::{LastMessageIdsError, SeekError, UnsubscribeError};
use apache_pulsar_protocol::consumer_machine::{Action, Machine};
use apache_pulsar_protocol::entry::ReceivedMessage;
use apache_pulsar_protocol::frame::Frame;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::topic_list::{ListTopics, TopicList};
use buffa::{EnumValue, MessageView};
use futures_channel::{mpsc, oneshot};
use futures_util::stream::FuturesUnordered;
use futures_util::{Stream, StreamExt};

use crate::conn::Push;
use crate::consumer::topic_watch::TopicWatch;
use crate::consumer::writers::{Delivered, Writers};
use crate::error::{Error, ErrorKind, Result, server_error_kind};
use crate::links::consumer::Links;
use crate::local::LocalClient;

/// What a consumer's handle asks of its task.
pub(crate) enum Request<M> {
    /// Up to `max` messages: answered once it has them, or at the deadline with what it has.
    Receive { max: usize, deadline: Option<Instant>, reply: oneshot::Sender<Delivery> },
    /// Messages a receive was answered with, and went away without taking: the next receives get them first.
    Return(Delivery),
    /// Something to do on the consumer, with the time: an ack, a negative ack, a checkpoint.
    Apply(Work<M>),
    /// A seek to start on the consumer, answered once [`Action::Sought`] tells how it went, or at once if refused.
    Seek { seek: Start<M, SeekError>, reply: oneshot::Sender<std::result::Result<(), SeekError>> },
    /// An unsubscribe to start on the consumer, answered once [`Action::Unsubscribed`] tells how it went, or at once if
    /// refused.
    Unsubscribe {
        unsubscribe: Start<M, UnsubscribeError>,
        reply: oneshot::Sender<std::result::Result<(), UnsubscribeError>>,
    },
    /// A call for the last message ids to start on the consumer, which numbers it: answered once
    /// [`Action::LastMessageIds`] comes with that number, or at once if refused.
    LastMessageIds { call: Start<M, LastMessageIdsError, u64>, reply: oneshot::Sender<LastMessageIds> },
    /// Whether there is a message for the next receive: one that another gave back, or one of the consumer's, as `has`
    /// tells.
    HasMessage { has: fn(&M) -> bool, reply: oneshot::Sender<bool> },
    /// `None` when the last handle dropped, or the client is closing: close in the background.
    Close { reply: Option<oneshot::Sender<Result<()>>> },
}

/// What the application does on the consumer `M`.
pub(crate) type Work<M> = Box<dyn FnOnce(&mut M, Instant) + Send>;

/// What starts an operation on the consumer `M` whose end comes later, as an action, or refuses it.
pub(crate) type Start<M, E, T = ()> = Box<dyn FnOnce(&mut M, Instant) -> std::result::Result<T, E> + Send>;

/// The last message ids, each with its topic, or why there are none.
pub(crate) type LastMessageIds = std::result::Result<Vec<(Arc<str>, EntryId)>, LastMessageIdsError>;

/// What hears the news of Failover's active consumer, for a consumer that passes it on
/// ([`Action::ActiveConsumerChange`]): the topic, its partition index, or -1 for a topic that isn't partitioned, and
/// whether the consumer is the active one there.
pub type Listener = Box<dyn FnMut(&str, i32, bool)>;

/// The answer to a receive: its messages, and what to undo on the consumer if they come back
/// ([`Machine::undeliver`]).
pub(crate) struct Delivery {
    pub(crate) messages: Vec<Delivered>,
    undo: Vec<(i64, u64, EntryId)>,
}

/// What a consumer's updates come from: the layout watch of a consumer that follows the topic's layouts.
pub type Updates<M> = Pin<Box<dyn Stream<Item = <M as Machine>::Update>>>;

/// What registers a consumer with the topic's controller and follows it there, for a consumer that asks to
/// ([`Action::Register`]): a Checkpoint consumer in a group, whose controller `apache-pulsar` finds.
pub trait Controller<M> {
    /// Registers the consumer, which asked with [`Action::Register`].
    fn register(&mut self, consumer: &M, generation: u64);

    /// Leaves the controller, as the consumer asked with [`Action::Unregister`].
    fn unregister(&mut self, generation: u64);

    /// Tells the consumer how its registrations went, what the controller pushes, and the ends of its unregisters.
    /// True if it told it anything.
    fn poll(&mut self, consumer: &mut M, cx: &mut Context<'_>) -> bool;
}

type Sleep = Pin<Box<dyn Future<Output = ()>>>;
/// A topic's partition count being looked up: `None` if that fails.
type Lookup = Pin<Box<dyn Future<Output = (String, Option<u32>)>>>;
/// The topics that match a pattern being asked for: `None` if that fails.
type Listing = Pin<Box<dyn Future<Output = Option<TopicList>>>>;

/// A receive waiting for its messages.
struct Waiter {
    max: usize,
    deadline: Option<Instant>,
    got: Vec<Delivered>,
    reply: oneshot::Sender<Delivery>,
}

/// See the module documentation.
pub(crate) struct Task<M: Machine> {
    consumer: M,
    client: LocalClient,
    updates: Updates<M>,
    controller: Option<Box<dyn Controller<M>>>,
    listener: Option<Listener>,
    /// The client keeps a sender of its own, to close the consumer: the channel doesn't end while the task runs.
    requests: mpsc::UnboundedReceiver<Request<M>>,
    links: Links,
    /// Receives, in the order they came.
    waiters: VecDeque<Waiter>,
    /// Messages given back by receives that went away, for the next ones, and messages waiting for their schema.
    returned: VecDeque<ReceivedMessage>,
    /// The schemas the messages were written with, for a consumer that decodes with them.
    writers: Writers,
    subscribed: Option<oneshot::Sender<Result<()>>>,
    /// The seeks and unsubscribes under way, in the order they started.
    seeking: VecDeque<oneshot::Sender<std::result::Result<(), SeekError>>>,
    unsubscribing: VecDeque<oneshot::Sender<std::result::Result<(), UnsubscribeError>>>,
    /// The calls for the last message ids under way, by the number the consumer gave each.
    last_ids: HashMap<u64, oneshot::Sender<LastMessageIds>>,
    close_replies: Vec<oneshot::Sender<Result<()>>>,
    closed: bool,
    timer: Option<(Instant, Sleep)>,
    /// The lookups of partition counts under way.
    lookups: FuturesUnordered<Lookup>,
    listing: Option<Listing>,
    /// The watch on the topics that match a pattern, once the consumer asked for it.
    watch: Option<TopicWatch>,
}

impl<M: Machine> Task<M> {
    pub(crate) fn new(
        consumer: M,
        client: LocalClient,
        updates: Updates<M>,
        controller: Option<Box<dyn Controller<M>>>,
        requests: mpsc::UnboundedReceiver<Request<M>>,
        subscribed: oneshot::Sender<Result<()>>,
        writers: Writers,
    ) -> Self {
        Self {
            consumer,
            client,
            updates,
            controller,
            listener: None,
            requests,
            links: Links::default(),
            waiters: VecDeque::new(),
            returned: VecDeque::new(),
            writers,
            subscribed: Some(subscribed),
            seeking: VecDeque::new(),
            unsubscribing: VecDeque::new(),
            last_ids: HashMap::new(),
            close_replies: Vec::new(),
            closed: false,
            timer: None,
            lookups: FuturesUnordered::new(),
            listing: None,
            watch: None,
        }
    }

    /// Passes the news of Failover's active consumer to `listener`, for a consumer that passes it on.
    pub(crate) fn with_listener(mut self, listener: Option<Listener>) -> Self {
        self.listener = listener;
        self
    }

    /// Runs the consumer until it is closed.
    pub(crate) async fn run(mut self) {
        poll_fn(|cx| self.poll(cx)).await;
        // Requests that came in as the consumer closed fail as they drop: their senders see no answer coming.
        while self.requests.try_recv().is_ok() {}
        self.links.close_unfinished().await;
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            let mut progressed = false;
            progressed |= self.poll_requests(cx);
            progressed |= self.poll_updates(cx);
            progressed |= self.poll_controller(cx);
            progressed |= self.poll_subscriptions(cx);
            progressed |= self.poll_pushes(cx);
            progressed |= self.poll_closes(cx);
            // After the pushes: what the broker sent before an answer reaches the consumer first, as the messages from
            // before a seek must.
            progressed |= self.poll_answers(cx);
            // Before the timer: a receive whose time is up takes the messages in first.
            progressed |= self.serve();
            // After serving, which may start a fetch.
            progressed |= self.writers.poll(cx);
            // Before the timer and the watch: either can have the consumer ask for its topics again, and a list that
            // it asked for before that isn't the answer.
            progressed |= self.poll_lookups(cx);
            progressed |= self.poll_timer(cx);
            progressed |= self.poll_watch(cx);
            // An action may start a future (a subscribe, a close) that must be polled before going to sleep.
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
        // Once closing, requests wait for the end of the task, which fails them.
        while !self.consumer.is_closed()
            && let Poll::Ready(Some(request)) = self.requests.poll_next_unpin(cx)
        {
            progressed = true;
            match request {
                Request::Receive { max, deadline, reply } => {
                    self.waiters.push_back(Waiter { max, deadline, got: Vec::new(), reply });
                }
                Request::Return(delivery) => self.take_back(delivery),
                Request::Apply(apply) => apply(&mut self.consumer, Instant::now()),
                Request::Seek { seek, reply } => match seek(&mut self.consumer, Instant::now()) {
                    Ok(()) => self.seeking.push_back(reply),
                    Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                },
                Request::Unsubscribe { unsubscribe, reply } => match unsubscribe(&mut self.consumer, Instant::now()) {
                    Ok(()) => self.unsubscribing.push_back(reply),
                    Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                },
                Request::LastMessageIds { call, reply } => match call(&mut self.consumer, Instant::now()) {
                    Ok(call) => drop(self.last_ids.insert(call, reply)),
                    Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                },
                Request::HasMessage { has, reply } => {
                    let _ = reply.send(!self.returned.is_empty() || has(&self.consumer));
                }
                Request::Close { reply } => {
                    self.close_replies.extend(reply);
                    self.consumer.close();
                }
            }
        }
        progressed
    }

    fn poll_updates(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some(update)) = self.updates.poll_next_unpin(cx) {
            progressed = true;
            self.consumer.on_update(update, Instant::now());
        }
        progressed
    }

    /// A member's registrations, what the controller pushes to it, and the ends of its unregisters.
    fn poll_controller(&mut self, cx: &mut Context<'_>) -> bool {
        let Some(controller) = &mut self.controller else { return false };
        controller.poll(&mut self.consumer, cx)
    }

    fn poll_subscriptions(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some((segment, generation, outcome))) = self.links.poll_subscribed(cx) {
            progressed = true;
            match outcome {
                Ok(consumer_id) => self.consumer.on_subscribed(segment, generation, consumer_id),
                Err(error) => self.consumer.on_subscribe_failed(segment, generation, error, Instant::now()),
            }
        }
        progressed
    }

    fn poll_pushes(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some((segment, generation, push))) = self.links.poll_push(cx) {
            progressed = true;
            match push {
                Push::Command(frame) => self.on_push(segment, generation, &frame),
                // The connection closed, and the consumer with it.
                Push::Closed(_) => self.unlink(segment, generation),
            }
        }
        progressed
    }

    fn on_push(&mut self, segment: u64, generation: u64, frame: &Frame) {
        let Ok(command) = frame.command_view() else { return };
        let Ok(command) = command.to_owned_message() else { return };
        match command.r#type {
            EnumValue::Known(Type::MESSAGE) => {
                // A message comes with its payload: the connection decodes it.
                let Some(section) = &frame.payload else { return };
                self.consumer.on_message(segment, generation, &command.message, section);
            }
            EnumValue::Known(Type::REACHED_END_OF_TOPIC) => self.consumer.on_reached_end_of_topic(segment, generation),
            EnumValue::Known(Type::ACTIVE_CONSUMER_CHANGE) => {
                let active = command.active_consumer_change.is_active == Some(true);
                self.consumer.on_active_consumer_change(segment, generation, active);
            }
            // The broker closed the consumer (an unload, a deleted segment) or moved the topic: the only other
            // commands it pushes to a consumer.
            _ => self.unlink(segment, generation),
        }
    }

    /// The segment's consumer of `generation` is gone from its connection: forget its link, if it is still the
    /// current one, and tell the consumer.
    fn unlink(&mut self, segment: u64, generation: u64) {
        self.links.unlink(segment, generation);
        self.consumer.on_disconnected(segment, generation, Instant::now());
    }

    fn poll_closes(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some((segment, generation))) = self.links.poll_closed(cx) {
            progressed = true;
            self.consumer.on_closed(segment, generation, Instant::now());
        }
        progressed
    }

    fn poll_answers(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some((segment, generation, answer))) = self.links.poll_answer(cx) {
            progressed = true;
            self.consumer.on_answer(segment, generation, answer, Instant::now());
        }
        progressed
    }

    fn poll_timer(&mut self, cx: &mut Context<'_>) -> bool {
        let receive = self.waiters.iter().filter_map(|waiter| waiter.deadline).min();
        let Some(deadline) = self.consumer.poll_timeout().into_iter().chain(receive).min() else {
            self.timer = None;
            return false;
        };
        // A sleep only completes once its deadline has passed: either way, the deadline is reached.
        if deadline > Instant::now() && self.poll_sleep(deadline, cx).is_pending() {
            return false;
        }
        self.timer = None;
        let now = Instant::now();
        self.consumer.handle_timeout(now);
        // The receives whose time is up get what they have.
        let (due, waiting): (VecDeque<Waiter>, VecDeque<Waiter>) = std::mem::take(&mut self.waiters)
            .into_iter()
            .partition(|waiter| waiter.deadline.is_some_and(|deadline| deadline <= now));
        self.waiters = waiting;
        for waiter in due {
            self.answer(waiter);
        }
        true
    }

    /// Looks up the partition counts the consumer asks for, all at once, and passes each on as it comes.
    fn poll_lookups(&mut self, cx: &mut Context<'_>) -> bool {
        while let Some(topic) = self.consumer.poll_partition_lookup() {
            let client = self.client.clone();
            self.lookups.push(Box::pin(async move {
                let partitions = client.partitions(&topic, false).await;
                let partitions = partitions.inspect_err(|error| tracing::warn!(%error, "looking up partitions failed"));
                (topic, partitions.ok())
            }));
        }
        let mut progressed = false;
        // Most consumers never have any, and polling none would cost them each pass.
        while !self.lookups.is_empty()
            && let Poll::Ready(Some((topic, partitions))) = self.lookups.poll_next_unpin(cx)
        {
            progressed = true;
            self.consumer.on_partition_count(&topic, partitions, Instant::now());
        }
        if let Some(listing) = &mut self.listing
            && let Poll::Ready(topics) = listing.as_mut().poll(cx)
        {
            progressed = true;
            self.listing = None;
            self.consumer.on_topics(topics, Instant::now());
        }
        progressed
    }

    /// Asks a broker for the topics that match the consumer's pattern.
    fn list_topics(&mut self, listing: ListTopics) {
        let client = self.client.clone();
        self.listing = Some(Box::pin(async move {
            let topics = client.topics(&listing).await;
            let namespace = &listing.namespace;
            topics.inspect_err(|error| tracing::warn!(%namespace, %error, "listing the topics failed")).ok()
        }));
    }

    /// Passes on what the watch tells.
    fn poll_watch(&mut self, cx: &mut Context<'_>) -> bool {
        let Some(watch) = &mut self.watch else { return false };
        let mut progressed = false;
        while let Poll::Ready(event) = watch.poll(cx) {
            progressed = true;
            self.consumer.on_watch(event, Instant::now());
        }
        progressed
    }

    /// Polls the sleep until `deadline`, starting a new one when the deadline changed.
    fn poll_sleep(&mut self, deadline: Instant, cx: &mut Context<'_>) -> Poll<()> {
        if self.timer.as_ref().is_none_or(|(at, _)| *at != deadline) {
            self.timer = Some((deadline, Box::pin(compio::time::sleep_until(deadline))));
        }
        let (_, sleep) = self.timer.as_mut().unwrap();
        sleep.as_mut().poll(cx)
    }

    /// Hands the messages in to the receives, in the order they came: each takes what it asked for before the next
    /// gets any. A message is taken from the consumer only for a receive, so that the broker's permits follow what
    /// the application takes.
    fn serve(&mut self) -> bool {
        if self.consumer.is_closed() {
            // The receives fail: their answer never comes. The broker delivers again the messages they had, and those
            // given back.
            self.waiters.clear();
            self.returned.clear();
            return false;
        }
        let mut progressed = false;
        while let Some(waiter) = self.waiters.front_mut() {
            // A receive that went away is answered at once: its answer comes back, with whatever it had.
            let gone = waiter.reply.is_canceled();
            while !gone && waiter.got.len() < waiter.max {
                let Some(message) = self.returned.pop_front().or_else(|| self.consumer.next_message()) else { break };
                // A message whose schema is on its way waits for it, and the messages after it.
                let Some(writer) = self.writers.resolve(&message) else {
                    self.returned.push_front(message);
                    break;
                };
                waiter.got.push((message, writer));
                progressed = true;
            }
            if !gone && waiter.got.len() < waiter.max {
                break;
            }
            let waiter = self.waiters.pop_front().expect("the first receive");
            self.answer(waiter);
            progressed = true;
        }
        progressed
    }

    /// Answers a receive: its messages reach the application. One that went away gives its messages back, for the
    /// next ones.
    fn answer(&mut self, waiter: Waiter) {
        let undo = self.deliver(&waiter.got);
        if let Err(delivery) = waiter.reply.send(Delivery { messages: waiter.got, undo }) {
            self.take_back(delivery);
        }
    }

    /// Tells the consumer that `messages` reach the application. Returns what to undo if they come back: for each of
    /// their segments, the attachment of its messages and what [`Machine::deliver`] returned for the first one.
    fn deliver(&mut self, messages: &[Delivered]) -> Vec<(i64, u64, EntryId)> {
        let mut undo: Vec<(i64, u64, EntryId)> = Vec::new();
        for (message, _) in messages {
            let segment = message.id.segment_id;
            if let Some(before) = self.consumer.deliver(message, Instant::now)
                && !undo.iter().any(|(s, _, _)| *s == segment)
            {
                undo.push((segment, message.attachment, before));
            }
        }
        undo
    }

    /// Takes back messages that didn't reach the application, for the next receives, but for those that a seek
    /// overtook. A Checkpoint consumer's checkpoint names what it named before them again.
    fn take_back(&mut self, delivery: Delivery) {
        self.consumer.undeliver(&delivery.undo);
        for (message, _) in delivery.messages.into_iter().rev() {
            if !self.consumer.is_outdated(&message) {
                self.returned.push_front(message);
            }
        }
    }

    fn drain_actions(&mut self) -> bool {
        let mut progressed = false;
        while let Some(action) = self.consumer.poll_action() {
            progressed = true;
            match action {
                Action::Register { generation } => self.register(generation),
                Action::Unregister { generation } => self.unregister(generation),
                Action::Connect { segment, generation, topic } => self.connect(segment, generation, topic),
                Action::Send { segment, command } => self.links.send(segment, *command),
                Action::CloseConsumer { segment, generation } => self.close_consumer(segment, generation),
                Action::Ask { segment, generation, ask } => self.links.ask(segment, generation, ask),
                Action::ListTopics(listing) => self.list_topics(listing),
                Action::WatchTopics(listing) => self.watch.get_or_insert_default().ask(&self.client, listing),
                Action::Subscribed(result) => self.subscribed(result),
                Action::Refused(error) => {
                    tracing::warn!(error = %subscribe_error(error), "a topic found later refused the consumer");
                }
                Action::Sought(result) => self.sought(result),
                Action::Unsubscribed(result) => self.unsubscribed(result),
                Action::LastMessageIds { call, ids } => self.last_message_ids(call, ids),
                Action::ActiveConsumerChange { topic, partition, active } => {
                    self.active_consumer_changed(&topic, partition, active);
                }
                Action::Closed => {
                    self.closed = true;
                    // Before the answers: what the application asks after them must fail.
                    self.requests.close();
                    for reply in self.close_replies.drain(..) {
                        let _ = reply.send(Ok(()));
                    }
                }
            }
        }
        progressed
    }

    /// Registers the consumer with its controller: a Checkpoint consumer in a group.
    fn register(&mut self, generation: u64) {
        let controller = self.controller.as_mut().expect("a consumer that registers has a controller");
        controller.register(&self.consumer, generation);
    }

    /// Leaves the controller.
    fn unregister(&mut self, generation: u64) {
        let controller = self.controller.as_mut().expect("a consumer that registers has a controller");
        controller.unregister(generation);
    }

    /// Tells whoever waits for the subscribe how it went.
    fn subscribed(&mut self, result: std::result::Result<(), RegisterError>) {
        let subscribed = self.subscribed.take().expect("a consumer subscribes once");
        let _ = subscribed.send(result.map_err(subscribe_error));
    }

    /// Tells whoever waits for the seek how it went. The messages it overtook go, of those that came back and those
    /// that the receives hold: all but those of the topics that it didn't move.
    fn sought(&mut self, result: std::result::Result<(), SeekError>) {
        self.returned.retain(|message| !self.consumer.is_outdated(message));
        for waiter in &mut self.waiters {
            waiter.got.retain(|(message, _)| !self.consumer.is_outdated(message));
        }
        let reply = self.seeking.pop_front().expect("a seek waits for its answer");
        let _ = reply.send(result);
    }

    /// Tells whoever waits for the unsubscribe how it went.
    fn unsubscribed(&mut self, result: std::result::Result<(), UnsubscribeError>) {
        let reply = self.unsubscribing.pop_front().expect("an unsubscribe waits for its answer");
        let _ = reply.send(result);
    }

    /// Gives the last message ids to whoever called for them.
    fn last_message_ids(&mut self, call: u64, ids: LastMessageIds) {
        let reply = self.last_ids.remove(&call).expect("a call for the last message ids waits for them");
        let _ = reply.send(ids);
    }

    /// Passes the news of Failover's active consumer to the listener, if there is one.
    fn active_consumer_changed(&mut self, topic: &str, partition: i32, active: bool) {
        if let Some(listener) = &mut self.listener {
            listener(topic, partition, active);
        }
    }

    fn connect(&mut self, segment: u64, generation: u64, topic: String) {
        let Some(command) = self.consumer.subscribe_command(segment, 0) else { return };
        self.links.subscribe(&self.client, segment, generation, topic, command);
    }

    /// Closes the segment's consumer on the broker: the one of `generation`, if it is linked.
    fn close_consumer(&mut self, segment: u64, generation: u64) {
        debug_assert!(self.links.generation(segment).is_none_or(|linked| linked == generation));
        self.links.close(segment, generation);
    }
}

/// The public error for a subscribe that failed.
pub fn subscribe_error(error: RegisterError) -> Error {
    match error {
        RegisterError::Server { error, message } => Error::new(server_error_kind(EnumValue::Known(error)), message),
        RegisterError::Connection(refused) => refused.into(),
        // Retried until the operation timeout.
        RegisterError::Unavailable(reason) => Error::new(ErrorKind::Timeout, reason),
    }
}

#[cfg(test)]
mod tests {
    use apache_pulsar_protocol::connection::ConnectionError;
    use apache_pulsar_protocol::proto::ServerError;

    use super::*;

    #[test]
    fn subscribe_failures_map_to_kinds() {
        let refused = RegisterError::Server { error: ServerError::AuthorizationError, message: "no".into() };
        assert_eq!(subscribe_error(refused).kind(), ErrorKind::Authorization);
        let refused = RegisterError::Connection(ConnectionError::Certificate("expired".into()));
        assert_eq!(subscribe_error(refused).kind(), ErrorKind::InvalidConfiguration);
        let unavailable = subscribe_error(RegisterError::Unavailable("no broker".into()));
        assert_eq!((unavailable.kind(), unavailable.to_string()), (ErrorKind::Timeout, "Timeout: no broker".into()));
    }
}
