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

//! Drives [`SegmentConsumer`]s against a simulated [`World`], doing what the driver does for each [`Action`], on a
//! clock the test moves by hand. Each consumer has its own connection. Deterministic: no sockets, no sleeps.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use apache_pulsar_protocol::consumer::{Action, ConsumerOptions, SeekError, SeekTo, SegmentConsumer, UnsubscribeError};
use apache_pulsar_protocol::entry::ReceivedMessage;
use apache_pulsar_protocol::frame::{FrameDecoder, encode_command};
use apache_pulsar_protocol::message_id::{EntryId, MessageId};
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::{
    BaseCommand, CommandCloseConsumer, CommandConnect, CommandGetLastMessageId, CommandUnsubscribe,
};
use buffa::{EnumValue, Message};
use bytes::BytesMut;

use crate::Clock;
use crate::scalable::{ConnId, World};

/// See the module documentation.
#[derive(Debug)]
pub struct ConsumerHarness {
    pub world: World,
    pub clock: Clock,
    /// The consumers, in the order they came.
    pub members: Vec<Member>,
}

/// A consumer of the harness, and what its driver keeps.
#[derive(Debug)]
pub struct Member {
    pub consumer: SegmentConsumer,
    conn: ConnId,
    next_id: u64,
    /// Subscribes waiting for an answer: request id to `(generation, consumer id)`.
    subscribing: HashMap<u64, (u64, u64)>,
    /// Registered consumers, until the answer to their close: consumer id to generation.
    registered: HashMap<u64, u64>,
    /// Closes waiting for an answer: request id to consumer id.
    closing: HashMap<u64, u64>,
    /// Seeks, requests for a reader's place, and unsubscribes waiting for an answer: request id to generation.
    seeking: HashMap<u64, u64>,
    locating: HashMap<u64, u64>,
    unsubscribing: HashMap<u64, u64>,
    /// How the first subscribe went.
    pub subscribed: Option<Result<(), RegisterError>>,
    /// How each seek went, in order.
    pub sought: Vec<Result<(), SeekError>>,
    /// How each unsubscribe went, in order.
    pub unsubscribed: Vec<Result<(), RegisterError>>,
    pub closed: bool,
    /// Each time the broker told it whether it is its Failover subscription's active consumer, what it said.
    pub active: Vec<bool>,
}

impl ConsumerHarness {
    /// A consumer of segment `segment`, whose topic is `segment_topic`, subscribing now.
    pub fn new(world: World, segment_topic: &str, segment: u64, options: ConsumerOptions) -> ConsumerHarness {
        let mut harness = ConsumerHarness { world, clock: Clock::default(), members: Vec::new() };
        harness.join(segment_topic, segment, options);
        harness
    }

    /// Another consumer, on a connection of its own, subscribing now. Returns its index.
    pub fn join(&mut self, segment_topic: &str, segment: u64, options: ConsumerOptions) -> usize {
        let conn = self.world.connect();
        handshake(&mut self.world, conn);
        let consumer = SegmentConsumer::new(options, segment as i64, segment_topic.to_string(), self.clock.now());
        self.members.push(Member {
            consumer,
            conn,
            next_id: 1,
            subscribing: HashMap::new(),
            registered: HashMap::new(),
            closing: HashMap::new(),
            seeking: HashMap::new(),
            locating: HashMap::new(),
            unsubscribing: HashMap::new(),
            subscribed: None,
            sought: Vec::new(),
            unsubscribed: Vec::new(),
            closed: false,
            active: Vec::new(),
        });
        self.pump();
        self.members.len() - 1
    }

    /// Every message the member has in, as the application takes them, after what the world has for it.
    pub fn take(&mut self, member: usize) -> Vec<ReceivedMessage> {
        self.pump();
        let consumer = &mut self.members[member].consumer;
        let taken = std::iter::from_fn(|| consumer.next_message()).collect();
        self.pump();
        taken
    }

    /// The values of every message the member has in, as text.
    pub fn take_values(&mut self, member: usize) -> Vec<String> {
        self.take(member).iter().map(|m| String::from_utf8(m.payload.to_vec()).unwrap()).collect()
    }

    pub fn ack(&mut self, member: usize, id: &MessageId) {
        self.members[member].consumer.acknowledge(&id.entry, self.clock.now());
        self.pump();
    }

    pub fn ack_cumulative(&mut self, member: usize, id: &MessageId) {
        self.members[member].consumer.acknowledge_cumulative(&id.entry, self.clock.now());
        self.pump();
    }

    pub fn nack(&mut self, member: usize, id: &MessageId) {
        self.members[member].consumer.negative_acknowledge(&id.entry, self.clock.now());
        self.pump();
    }

    pub fn redeliver_unacknowledged(&mut self, member: usize) {
        self.members[member].consumer.redeliver_unacknowledged();
        self.pump();
    }

    pub fn seek(&mut self, member: usize, to: SeekTo) -> Result<(), SeekError> {
        let result = self.members[member].consumer.seek(to, self.clock.now());
        self.pump();
        result
    }

    pub fn unsubscribe(&mut self, member: usize) -> Result<(), UnsubscribeError> {
        let result = self.members[member].consumer.unsubscribe();
        self.pump();
        result
    }

    pub fn close(&mut self, member: usize) {
        self.members[member].consumer.close();
        self.pump();
    }

    /// Moves the clock, lets every member act on each deadline that passes, in order, and pumps.
    pub fn advance(&mut self, by: Duration) {
        let until = self.clock.now() + by;
        loop {
            let next = self.members.iter().filter_map(|m| m.consumer.poll_timeout()).min().filter(|at| *at <= until);
            self.clock.advance(next.unwrap_or(until).saturating_duration_since(self.clock.now()));
            for member in &mut self.members {
                member.consumer.handle_timeout(self.clock.now());
            }
            self.pump();
            if next.is_none() {
                return;
            }
        }
    }

    /// Drops a member's connection, as a network failure would.
    pub fn drop_connection(&mut self, member: usize) {
        self.world.kill(self.members[member].conn);
        self.pump();
    }

    /// Does what the members and the world ask until none has anything left to do.
    pub fn pump(&mut self) {
        let now = self.clock.now();
        loop {
            let mut progressed = false;
            for member in &mut self.members {
                while let Some(action) = member.consumer.poll_action() {
                    progressed = true;
                    member.act(&mut self.world, action);
                }
                let output = self.world.output(member.conn);
                if !output.is_empty() {
                    progressed = true;
                    member.answer(&output, now);
                }
                // The world closed the connection, or the test did: connect again.
                if !self.world.is_open(member.conn) {
                    progressed = true;
                    member.reconnect(&mut self.world, now);
                }
            }
            if !progressed {
                return;
            }
        }
    }
}

impl Member {
    fn reconnect(&mut self, world: &mut World, now: Instant) {
        world.disconnected(self.conn);
        self.conn = world.connect();
        handshake(world, self.conn);
        // What was registered or subscribing on the old connection is gone with it, a consumer being closed too.
        self.closing.clear();
        self.locating.clear();
        for (_, generation) in std::mem::take(&mut self.registered) {
            self.consumer.on_disconnected(generation, now);
        }
        let gone = || RegisterError::Unavailable("disconnected".into());
        for (_, (generation, _)) in std::mem::take(&mut self.subscribing) {
            self.consumer.on_subscribe_failed(generation, gone(), now);
        }
        for (_, generation) in std::mem::take(&mut self.seeking) {
            self.consumer.on_sought(generation, Err(gone()));
        }
    }

    fn act(&mut self, world: &mut World, action: Action) {
        match action {
            Action::Connect { generation } => {
                let (consumer_id, request_id) = (self.next_id, self.next_id + 1);
                self.next_id += 2;
                let mut command = self.consumer.subscribe_command(consumer_id);
                command.subscribe.get_or_insert_default().request_id = request_id;
                self.subscribing.insert(request_id, (generation, consumer_id));
                write(world, self.conn, &command);
            }
            Action::Send(command) => write(world, self.conn, &command),
            Action::Seek { generation, mut command } => {
                let request_id = self.request_id();
                command.seek.get_or_insert_default().request_id = request_id;
                self.seeking.insert(request_id, generation);
                write(world, self.conn, &command);
            }
            Action::Locate { generation } => {
                let (consumer_id, request_id) = (self.consumer_id(generation), self.request_id());
                self.locating.insert(request_id, generation);
                let locate = CommandGetLastMessageId { consumer_id, request_id, ..Default::default() };
                let locate = BaseCommand {
                    r#type: Type::GET_LAST_MESSAGE_ID.into(),
                    getLastMessageId: locate.into(),
                    ..Default::default()
                };
                write(world, self.conn, &locate);
            }
            Action::Unsubscribe { generation } => {
                let (consumer_id, request_id) = (self.consumer_id(generation), self.request_id());
                self.unsubscribing.insert(request_id, generation);
                let unsubscribe = CommandUnsubscribe { consumer_id, request_id, ..Default::default() };
                let unsubscribe = BaseCommand {
                    r#type: Type::UNSUBSCRIBE.into(),
                    unsubscribe: unsubscribe.into(),
                    ..Default::default()
                };
                write(world, self.conn, &unsubscribe);
            }
            Action::CloseConsumer { generation } => {
                let (consumer_id, request_id) = (self.consumer_id(generation), self.request_id());
                self.closing.insert(request_id, consumer_id);
                let close = CommandCloseConsumer { consumer_id, request_id, ..Default::default() };
                let close = BaseCommand {
                    r#type: Type::CLOSE_CONSUMER.into(),
                    close_consumer: close.into(),
                    ..Default::default()
                };
                write(world, self.conn, &close);
            }
            Action::Subscribed(result) => self.subscribed = Some(result),
            Action::Sought(result) => self.sought.push(result),
            Action::Closed => self.closed = true,
        }
    }

    fn request_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id - 1
    }

    /// The id that the consumer of `generation` is registered with.
    fn consumer_id(&self, generation: u64) -> u64 {
        *self.registered.iter().find(|(_, g)| **g == generation).expect("a registered consumer").0
    }

    fn answer(&mut self, output: &[u8], now: Instant) {
        let decoder = FrameDecoder::default();
        let mut buf = BytesMut::from(output);
        while let Some(frame) = decoder.decode(&mut buf).expect("the world sent a bad frame") {
            let command = BaseCommand::decode_from_slice(&frame.command).expect("undecodable command");
            let EnumValue::Known(kind) = command.r#type else { panic!("unknown command {command:?}") };
            // What the world sends on a connection answers what the harness wrote on it, or concerns a consumer still
            // registered there.
            match kind {
                Type::SUCCESS => {
                    let request = command.success.request_id;
                    if let Some((generation, consumer_id)) = self.subscribing.remove(&request) {
                        self.registered.insert(consumer_id, generation);
                        self.consumer.on_subscribed(generation, consumer_id);
                    } else if let Some(generation) = self.seeking.remove(&request) {
                        self.consumer.on_sought(generation, Ok(()));
                    } else if let Some(generation) = self.unsubscribing.remove(&request) {
                        self.registered.retain(|_, g| *g != generation);
                        self.consumer.on_unsubscribed(generation);
                        self.unsubscribed.push(Ok(()));
                    } else {
                        let consumer_id = self.closing.remove(&request).expect("an answer to a close");
                        let generation = self.registered.remove(&consumer_id).unwrap();
                        self.consumer.on_closed(generation);
                    }
                }
                Type::ERROR => {
                    let error = &command.error;
                    let refused = RegisterError::Server { error: error.error, message: error.message.clone() };
                    if let Some((generation, _)) = self.subscribing.remove(&error.request_id) {
                        self.consumer.on_subscribe_failed(generation, refused, now);
                    } else {
                        let unsubscribe = self.unsubscribing.remove(&error.request_id);
                        unsubscribe.expect("an answer to a subscribe or an unsubscribe");
                        self.unsubscribed.push(Err(refused));
                    }
                }
                Type::GET_LAST_MESSAGE_ID_RESPONSE => {
                    let response = &command.getLastMessageIdResponse;
                    let generation = self.locating.remove(&response.request_id).expect("an answer to a request");
                    let position = EntryId::from_proto(&response.consumer_mark_delete_position);
                    self.consumer.on_located(generation, Ok(position));
                }
                Type::MESSAGE => {
                    let generation = self.registered[&command.message.consumer_id];
                    let section = frame.payload.as_ref().expect("a message without a payload");
                    self.consumer.on_message(generation, &command.message, section);
                }
                // The consumer is registered, or still subscribing: the broker can tell it before it answers.
                Type::ACTIVE_CONSUMER_CHANGE => {
                    let change = &command.active_consumer_change;
                    let subscribing = self.subscribing.values().find(|(_, id)| *id == change.consumer_id);
                    let generation = self.registered.get(&change.consumer_id).or(subscribing.map(|(g, _)| g));
                    let generation = *generation.expect("news for a consumer of the connection");
                    let active = self.consumer.on_active_consumer_change(generation, change.is_active == Some(true));
                    self.active.extend(active);
                }
                Type::REACHED_END_OF_TOPIC => {
                    let generation = self.registered[&command.reachedEndOfTopic.consumer_id];
                    self.consumer.on_reached_end_of_topic(generation);
                }
                // The broker closed the consumer: an unload, or the topic moved.
                _ => {
                    assert_eq!(kind, Type::CLOSE_CONSUMER, "{command:?}");
                    let generation = self.registered.remove(&command.close_consumer.consumer_id).unwrap();
                    self.consumer.on_disconnected(generation, now);
                }
            }
        }
    }
}

fn handshake(world: &mut World, conn: ConnId) {
    let connect = CommandConnect { client_version: "testkit".into(), protocol_version: Some(21), ..Default::default() };
    write(world, conn, &BaseCommand { r#type: Type::CONNECT.into(), connect: connect.into(), ..Default::default() });
    let _connected = world.output(conn);
}

fn write(world: &mut World, conn: ConnId, command: &BaseCommand) {
    let mut buf = BytesMut::new();
    encode_command(command, &mut buf).unwrap();
    world.input(conn, &buf);
}
