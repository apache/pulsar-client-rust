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

//! A Checkpoint consumer's membership of its group (docs/6-scalable-topics.md §6): its task registers it with the
//! topic's controller and leaves, as the Stream consumer's task does, and feeds it what the controller pushes.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use apache_pulsar_core::consumer::task::Controller;
use apache_pulsar_core::links::consumer::Link;
use apache_pulsar_protocol::assignment::AssignmentSession;
use apache_pulsar_protocol::checkpoint_consumer::CheckpointConsumer;
use apache_pulsar_protocol::producer::RegisterError;
use buffa::MessageView;
use futures_util::stream::{FuturesUnordered, SelectAll};
use futures_util::{Stream, StreamExt};

use super::stream_task::{Session, register};
use crate::conn::Push;
use crate::local;

type Registration = Pin<Box<dyn Future<Output = (u64, std::result::Result<Session, RegisterError>)>>>;
type Ending = Pin<Box<dyn Future<Output = u64>>>;
type Pushes = Pin<Box<dyn Stream<Item = (u64, Push)>>>;

/// See the module documentation.
pub(super) struct Membership {
    client: local::PulsarClient,
    /// The topic as the application named it, to find its controller.
    topic: String,
    /// The registrations with the controller, in flight.
    registrations: FuturesUnordered<Registration>,
    /// The last registration: its generation and link, kept after its connection closes until a newer one replaces
    /// it.
    session: Option<(u64, Link)>,
    pushes: SelectAll<Pushes>,
    /// Unsubscribes in flight.
    endings: FuturesUnordered<Ending>,
}

impl Membership {
    pub(super) fn new(client: local::PulsarClient, topic: String) -> Self {
        Self {
            client,
            topic,
            registrations: FuturesUnordered::new(),
            session: None,
            pushes: SelectAll::new(),
            endings: FuturesUnordered::new(),
        }
    }
}

impl Controller<CheckpointConsumer> for Membership {
    /// Registers a member of a group with the topic's controller.
    fn register(&mut self, reader: &CheckpointConsumer, generation: u64) {
        let Some(command) = reader.register_command(0) else { return };
        let client = self.client.clone();
        let topic = self.topic.clone();
        self.registrations.push(Box::pin(async move { (generation, register(&client, &topic, command).await) }));
    }

    /// Leaves the controller's group on the registration's connection.
    fn unregister(&mut self, generation: u64) {
        let (_, link) = self.session.take().expect("the registration that unregisters");
        self.endings.push(Box::pin(async move {
            let consumer_id = link.consumer_id;
            let command = move |request_id| {
                let mut command = AssignmentSession::unregister_command(consumer_id);
                command.scalableTopicUnsubscribe.get_or_insert_default().request_id = request_id;
                command
            };
            // Best effort: on any failure, the controller's grace period takes over.
            let _ = link.connection.request(command).await;
            generation
        }));
    }

    /// The member's registrations, what the controller pushes to it, and the ends of its unsubscribes.
    fn poll(&mut self, reader: &mut CheckpointConsumer, cx: &mut Context<'_>) -> bool {
        let mut progressed = false;
        while let Poll::Ready(Some((generation, outcome))) = self.registrations.poll_next_unpin(cx) {
            progressed = true;
            match outcome {
                Ok(Session { link, pushes, assignment }) => {
                    // Its pushes, from here: none of them goes before the answer.
                    self.pushes.push(Box::pin(pushes.map(move |push| (generation, push))));
                    self.session = Some((generation, link));
                    reader.on_registered(generation, &assignment, Instant::now());
                }
                Err(error) => reader.on_register_failed(generation, error, Instant::now()),
            }
        }
        while let Poll::Ready(Some((generation, push))) = self.pushes.poll_next_unpin(cx) {
            progressed = true;
            let now = Instant::now();
            let update = match &push {
                Push::Command(frame) => frame.command_view().ok().and_then(|command| {
                    let update = command.scalableTopicAssignmentUpdate.as_option()?;
                    update.assignment.as_option()?.to_owned_message().ok()
                }),
                Push::Closed(_) => None,
            };
            match update {
                Some(assignment) => reader.on_assignment(generation, &assignment, now),
                // The connection closed. The link stays until a new registration replaces it: an unsubscribe asked
                // meanwhile fails on it, and is done all the same.
                None => reader.on_session_lost(generation, now),
            }
        }
        while let Poll::Ready(Some(generation)) = self.endings.poll_next_unpin(cx) {
            progressed = true;
            reader.on_unregistered(generation);
        }
        progressed
    }
}
