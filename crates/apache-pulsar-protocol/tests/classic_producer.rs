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

//! The classic producer, driven by hand as its task drives it.

use std::time::{Duration, Instant};

use apache_pulsar_protocol::classic_producer::{ClassicProducer, Partitioning, Routing};
use apache_pulsar_protocol::hash::HashingScheme;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::{
    Action, Batching, Machine, OutgoingMessage, ProducerOptions, RegisterError, SendError, SendId,
};
use apache_pulsar_protocol::proto::{
    CommandProducerSuccess, CommandSendError, CommandSendReceipt, CompressionType, MessageIdData, ProducerAccessMode,
    ServerError,
};
use bytes::Bytes;

const TOPIC: &str = "persistent://public/default/t";

fn options(batching: Option<Batching>) -> ProducerOptions {
    ProducerOptions {
        name: None,
        access_mode: ProducerAccessMode::Shared,
        send_timeout: None,
        initial_sequence_id: None,
        properties: Vec::new(),
        schema: None,
        operation_timeout: Duration::from_secs(30),
        batching,
        compression: CompressionType::NONE,
        compression_min_size: 0,
        // The classic producer sets both.
        classic_entries: false,
        classic_reconnects: false,
    }
}

fn message(value: &'static str) -> OutgoingMessage {
    OutgoingMessage { payload: Bytes::from_static(value.as_bytes()), ..Default::default() }
}

/// The broker's refusal with `error`, and the failure it gives.
fn refusal(error: ServerError) -> (RegisterError, SendError) {
    let message = format!("{error:?}");
    (RegisterError::Server { error, message: message.clone() }, SendError::Server { error, message })
}

fn terminated_send() -> CommandSendError {
    let message = format!("{:?}", ServerError::TopicTerminatedError);
    CommandSendError { sequence_id: 5, error: ServerError::TopicTerminatedError, message, ..Default::default() }
}

/// A message stored in entry `entry_id` of ledger 1, at `batch_index` of `batch_size`, on a topic that isn't
/// partitioned.
fn id(entry_id: i64, batch_index: i32, batch_size: i32) -> EntryId {
    EntryId { ledger_id: 1, entry_id, partition: -1, batch_index, batch_size }
}

struct Test {
    producer: ClassicProducer,
    now: Instant,
}

impl Test {
    fn new(batching: Option<Batching>) -> Self {
        let now = Instant::now();
        let mut t = Self { producer: ClassicProducer::new(options(batching), TOPIC.into(), now), now };
        t.connects(0);
        t
    }

    /// A producer created as producer 7, whose broker had stored up to sequence id 4.
    fn created(batching: Option<Batching>) -> Self {
        let mut t = Self::new(batching);
        t.register(0);
        assert_eq!(t.actions(), [Action::Created(Ok(()))]);
        t
    }

    fn register(&mut self, generation: u64) {
        let success = CommandProducerSuccess {
            producer_name: "standalone-0-1".into(),
            last_sequence_id: Some(4),
            ..Default::default()
        };
        self.producer.on_registered(0, generation, 7, &success, usize::MAX, self.now);
    }

    fn actions(&mut self) -> Vec<Action<EntryId>> {
        std::iter::from_fn(|| self.producer.poll_action()).collect()
    }

    fn connects(&mut self, generation: u64) {
        assert_eq!(self.actions(), [Action::Connect { segment: 0, generation, topic: TOPIC.into() }]);
    }

    fn send(&mut self, value: &'static str) -> SendId {
        self.producer.send(message(value), 0, self.now).unwrap()
    }

    /// The sequence ids of the entries written among `actions`, all on segment 0.
    fn written(actions: &[Action<EntryId>]) -> Vec<u64> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Send { segment: 0, command, .. } => Some(command.send.sequence_id),
                _ => None,
            })
            .collect()
    }

    fn receipt(&mut self, generation: u64, sequence_id: u64, entry: u64) {
        let receipt = CommandSendReceipt {
            sequence_id,
            message_id: MessageIdData { ledgerId: 1, entryId: entry, ..Default::default() }.into(),
            ..Default::default()
        };
        self.producer.on_receipt(0, generation, &receipt, self.now);
    }

    /// Lets the backoff pass: it registers again, as `generation`.
    fn backoff(&mut self, generation: u64) {
        self.now = self.producer.poll_timeout().expect("a backoff");
        self.producer.handle_timeout(self.now);
        self.connects(generation);
    }

    /// Its registration `generation` loses its connection, and it registers again after its backoff.
    fn reconnect(&mut self, generation: u64) {
        self.producer.on_disconnected(0, generation, self.now);
        self.backoff(generation + 1);
    }
}

/// Create waits for the registration. Sends complete with the position the broker stored them at: a lone message is
/// a plain entry, whose id has no batch index.
#[test]
fn creates_once_registered_and_completes_sends() {
    let mut t = Test::new(None);
    assert_eq!(t.producer.topic(), TOPIC);
    let register = t.producer.register_command(0, 7).unwrap();
    let command = register.producer.as_option().unwrap();
    assert_eq!((command.topic.as_str(), command.producer_id, command.producer_name.as_deref()), (TOPIC, 7, None));
    assert_eq!(t.producer.producer_name(), None);
    t.register(0);
    assert_eq!(t.actions(), [Action::Created(Ok(()))]);
    // Without a name of its own, it has the one the broker picked.
    assert_eq!(t.producer.producer_name(), Some("standalone-0-1"));
    assert_eq!(t.producer.last_sequence_id(), 4);
    let (a, b) = (t.send("a"), t.send("b"));
    assert_eq!(Test::written(&t.actions()), [5, 6]);
    assert_eq!(t.producer.oldest_outstanding(), Some(a));
    t.receipt(0, 5, 2);
    t.receipt(0, 6, 3);
    assert_eq!(
        t.actions(),
        [Action::Done { send: a, result: Ok(id(2, -1, 0)) }, Action::Done { send: b, result: Ok(id(3, -1, 0)) }]
    );
    assert_eq!((t.producer.oldest_outstanding(), t.producer.last_sequence_id()), (None, 6));
}

/// A flush writes the open batch at once, and its messages complete with their indexes in it.
#[test]
fn a_flush_writes_the_open_batch() {
    let batching = Batching { max_messages: 10, max_bytes: 0, max_delay: Duration::from_secs(1) };
    let mut t = Test::created(Some(batching));
    let (a, b) = (t.send("a"), t.send("b"));
    assert!(t.actions().is_empty());
    t.producer.flush();
    assert_eq!(Test::written(&t.actions()), [6]);
    t.receipt(0, 6, 3);
    assert_eq!(
        t.actions(),
        [Action::Done { send: a, result: Ok(id(3, 0, 2)) }, Action::Done { send: b, result: Ok(id(3, 1, 2)) }]
    );
}

/// A registration the broker refuses for good fails create, and so does a terminated topic: the producer closes.
#[test]
fn a_refused_registration_fails_create() {
    for error in [ServerError::ProducerBusy, ServerError::TopicTerminatedError] {
        let mut t = Test::new(None);
        let (refused, failure) = refusal(error);
        t.producer.on_register_failed(0, 0, refused, t.now);
        assert_eq!(t.actions(), [Action::Created(Err(failure)), Action::Closed]);
        assert_eq!(t.producer.send(message("a"), 0, t.now), Err(SendError::AlreadyClosed));
    }
}

/// Create retries a registration that fails with errors worth retrying, though it has nothing to send yet, until the
/// operation timeout: the backoff would go on to 51 s, but the last try comes as the time is up.
#[test]
fn create_retries_until_the_operation_timeout() {
    let mut t = Test::new(None);
    let (started, mut generation) = (t.now, 0);
    let unavailable = || RegisterError::Unavailable("no broker".into());
    while t.now < started + Duration::from_secs(30) {
        t.producer.on_register_failed(0, generation, unavailable(), t.now);
        assert!(t.actions().is_empty());
        generation += 1;
        t.backoff(generation);
    }
    assert_eq!((generation, t.now - started), (9, Duration::from_secs(30)));
    t.producer.on_register_failed(0, generation, unavailable(), t.now);
    let failure = SendError::Unavailable("no broker".into());
    assert_eq!(t.actions(), [Action::Created(Err(failure)), Action::Closed]);
}

/// Once created, it registers again through the broker's refusals, and its messages wait for it: they go out again
/// once it is registered.
#[test]
fn it_registers_again_through_refusals() {
    let mut t = Test::created(None);
    let a = t.send("a");
    assert_eq!(Test::written(&t.actions()), [5]);
    t.reconnect(0);
    t.producer.on_register_failed(0, 1, refusal(ServerError::ProducerBusy).0, t.now);
    assert!(t.actions().is_empty());
    t.backoff(2);
    t.register(2);
    assert_eq!(Test::written(&t.actions()), [5]);
    t.receipt(2, 5, 2);
    assert_eq!(t.actions(), [Action::Done { send: a, result: Ok(id(2, -1, 0)) }]);
}

/// A newer exclusive producer that fences it out, or a terminated topic, as it registers again, ends it: what it
/// holds fails, and so does every later send.
#[test]
fn a_fence_or_a_terminated_topic_ends_it() {
    for error in [ServerError::ProducerFenced, ServerError::TopicTerminatedError] {
        let mut t = Test::created(None);
        let a = t.send("a");
        t.actions();
        t.reconnect(0);
        let (refused, failure) = refusal(error);
        t.producer.on_register_failed(0, 1, refused, t.now);
        assert_eq!(t.actions(), [Action::Done { send: a, result: Err(failure.clone()) }]);
        assert_eq!(t.producer.send(message("b"), 0, t.now), Err(failure));
        t.producer.close(t.now);
        assert_eq!(t.actions(), [Action::Closed]);
    }
}

/// A send error for a terminated topic ends it too.
#[test]
fn a_terminated_topic_ends_it() {
    let mut t = Test::created(None);
    let (a, b) = (t.send("a"), t.send("b"));
    t.actions();
    t.producer.on_send_error(0, 0, &terminated_send(), t.now);
    let terminated = refusal(ServerError::TopicTerminatedError).1;
    assert_eq!(
        t.actions(),
        [
            Action::Done { send: a, result: Err(terminated.clone()) },
            Action::Done { send: b, result: Err(terminated.clone()) },
        ]
    );
    assert_eq!(t.producer.send(message("c"), 0, t.now), Err(terminated));
    assert_eq!(t.producer.oldest_outstanding(), None);
}

/// A deleted topic closes it, as in Java: what it holds fails, and so do later sends, as closed.
#[test]
fn a_deleted_topic_closes_it() {
    let mut t = Test::created(None);
    let a = t.send("a");
    t.actions();
    t.reconnect(0);
    let (deleted, not_found) = refusal(ServerError::TopicNotFound);
    t.producer.on_register_failed(0, 1, deleted, t.now);
    assert_eq!(t.actions(), [Action::Done { send: a, result: Err(not_found) }, Action::Closed]);
    assert_eq!(t.producer.send(message("b"), 0, t.now), Err(SendError::AlreadyClosed));
}

/// Close waits for the broker's answer: a receipt that comes before it completes its message.
#[test]
fn close_waits_for_the_broker() {
    let mut t = Test::created(None);
    let a = t.send("a");
    t.actions();
    t.producer.close(t.now);
    t.producer.close(t.now);
    assert_eq!(t.actions(), [Action::CloseProducer { segment: 0, generation: 0 }]);
    assert_eq!(t.producer.send(message("b"), 0, t.now), Err(SendError::AlreadyClosed));
    t.receipt(0, 5, 2);
    assert_eq!(t.actions(), [Action::Done { send: a, result: Ok(id(2, -1, 0)) }]);
    t.producer.on_producer_closed(0, 0, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}

/// A connection lost as it closes completes the close: what the broker didn't confirm fails.
#[test]
fn a_connection_lost_as_it_closes() {
    let mut t = Test::created(None);
    let a = t.send("a");
    t.actions();
    t.producer.close(t.now);
    assert_eq!(t.actions(), [Action::CloseProducer { segment: 0, generation: 0 }]);
    t.producer.on_disconnected(0, 0, t.now);
    assert_eq!(t.actions(), [Action::Done { send: a, result: Err(SendError::AlreadyClosed) }, Action::Closed]);
}

/// A topic terminated as it closes fails what it holds, and the close completes.
#[test]
fn a_topic_terminated_as_it_closes() {
    let mut t = Test::created(None);
    let a = t.send("a");
    t.actions();
    t.producer.close(t.now);
    assert_eq!(t.actions(), [Action::CloseProducer { segment: 0, generation: 0 }]);
    t.producer.on_send_error(0, 0, &terminated_send(), t.now);
    let terminated = refusal(ServerError::TopicTerminatedError).1;
    assert_eq!(t.actions(), [Action::Done { send: a, result: Err(terminated) }, Action::Closed]);
}

/// Closed as it is created: create fails, and a registration that completes after is closed unused.
#[test]
fn closed_as_it_is_created() {
    let mut t = Test::new(None);
    t.producer.close(t.now);
    assert_eq!(t.actions(), [Action::Created(Err(SendError::AlreadyClosed)), Action::Closed]);
    t.register(0);
    assert_eq!(t.actions(), [Action::CloseProducer { segment: 0, generation: 0 }]);
}

/// A receipt for an entry it didn't write next means the two sides disagree: it drops the connection, and writes the
/// entry again once registered again.
#[test]
fn a_receipt_out_of_order_disconnects() {
    let mut t = Test::created(None);
    t.send("a");
    t.actions();
    t.receipt(0, 9, 2);
    assert_eq!(t.actions(), [Action::Disconnect { segment: 0, generation: 0 }]);
    t.reconnect(0);
    t.register(1);
    assert_eq!(Test::written(&t.actions()), [5]);
}

/// A send error that isn't for a terminated topic fails its entry alone: the producer goes on.
#[test]
fn a_send_error_fails_its_entry_alone() {
    let mut t = Test::created(None);
    let (a, b) = (t.send("a"), t.send("b"));
    t.actions();
    let message = "not allowed".to_string();
    let error = CommandSendError { sequence_id: 5, error: ServerError::NotAllowedError, message, ..Default::default() };
    t.producer.on_send_error(0, 0, &error, t.now);
    let failure = SendError::Server { error: ServerError::NotAllowedError, message: "not allowed".into() };
    assert_eq!(t.actions(), [Action::Done { send: a, result: Err(failure) }]);
    t.receipt(0, 6, 3);
    assert_eq!(t.actions(), [Action::Done { send: b, result: Ok(id(3, -1, 0)) }]);
}

const PARTITIONED: &str = "persistent://public/default/p";

fn keyed(value: &'static str, key: &str) -> OutgoingMessage {
    OutgoingMessage { key: Some(key.into()), ..message(value) }
}

fn partitioning(partitions: u32, routing: Routing) -> Partitioning {
    Partitioning { partitions, routing, hashing: HashingScheme::JavaStringHash, update_interval: None }
}

fn round_robin(start: u32) -> Routing {
    Routing::RoundRobin { start, switch_frequency: 10 }
}

/// A router that sends each message to the partition its value's first digit names.
fn by_digit() -> Routing {
    Routing::Custom(Box::new(|message, _| u32::from(message.payload[0] - b'0')))
}

/// The connection of partition `partition`'s producer, as `generation`.
fn connect(partition: u64, generation: u64) -> Action<EntryId> {
    Action::Connect { segment: partition, generation, topic: format!("{PARTITIONED}-partition-{partition}") }
}

/// The partition written to, and its entry's message count, of each entry written among `actions`.
fn entries(actions: &[Action<EntryId>]) -> Vec<(u64, Option<i32>)> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::Send { segment, metadata, .. } => Some((*segment, metadata.num_messages_in_batch)),
            _ => None,
        })
        .collect()
}

/// A producer on a partitioned topic, driven by hand.
struct Parts {
    producer: ClassicProducer,
    now: Instant,
}

impl Parts {
    fn new(batching: Option<Batching>, partitioning: Partitioning) -> Self {
        let now = Instant::now();
        let producer = ClassicProducer::partitioned(options(batching), PARTITIONED.into(), partitioning, now);
        let mut t = Self { producer, now };
        assert_eq!(t.actions(), [connect(0, 0)]);
        t
    }

    /// Created: the first partition's producer registers, then the others'.
    fn created(batching: Option<Batching>, partitioning: Partitioning) -> Self {
        let partitions = u64::from(partitioning.partitions);
        let mut t = Self::new(batching, partitioning);
        t.register(0, 0);
        assert_eq!(t.actions(), (1..partitions).map(|p| connect(p, 0)).collect::<Vec<_>>());
        for partition in 1..partitions {
            t.register(partition, 0);
        }
        assert_eq!(t.actions(), [Action::Created(Ok(()))]);
        t
    }

    /// Partition `partition`'s producer registers as `generation`, as producer `7 + partition`; its broker had stored
    /// up to sequence id 4.
    fn register(&mut self, partition: u64, generation: u64) {
        let success = CommandProducerSuccess {
            producer_name: "standalone-0-1".into(),
            last_sequence_id: Some(4),
            ..Default::default()
        };
        self.producer.on_registered(partition, generation, 7 + partition, &success, usize::MAX, self.now);
    }

    fn actions(&mut self) -> Vec<Action<EntryId>> {
        std::iter::from_fn(|| self.producer.poll_action()).collect()
    }

    /// The partition a message sent at `publish_time` is written to.
    fn route(&mut self, message: OutgoingMessage, publish_time: u64) -> u64 {
        self.producer.send(message, publish_time, self.now).unwrap();
        let written = entries(&self.actions());
        assert_eq!(written.len(), 1, "{written:?}");
        written[0].0
    }

    fn receipt(&mut self, partition: u64, generation: u64, sequence_id: u64, entry: u64) {
        let receipt = CommandSendReceipt {
            sequence_id,
            message_id: MessageIdData { ledgerId: 1, entryId: entry, ..Default::default() }.into(),
            ..Default::default()
        };
        self.producer.on_receipt(partition, generation, &receipt, self.now);
    }

    /// Partition `partition`'s producer loses its connection, and connects again after its backoff, as `generation`.
    fn reconnect(&mut self, partition: u64, generation: u64) {
        self.producer.on_disconnected(partition, generation - 1, self.now);
        self.now = self.producer.poll_timeout().expect("a backoff");
        self.producer.handle_timeout(self.now);
        assert_eq!(self.actions(), [connect(partition, generation)]);
    }

    /// Lets the update interval pass: the partition count is to be looked up.
    fn lookup_due(&mut self) {
        self.now = self.producer.poll_timeout().expect("a lookup");
        self.producer.handle_timeout(self.now);
        assert_eq!(self.producer.poll_partition_lookup().as_deref(), Some(PARTITIONED));
    }
}

/// On a partitioned topic, the first partition's producer registers, then the others', under the name the broker
/// confirmed for the first, as Java's do; create completes once all have, and sends fail until then, as in Java.
#[test]
fn partitions_register_under_the_first_ones_name() {
    let mut t = Parts::new(None, partitioning(3, round_robin(0)));
    assert_eq!(t.producer.topic(), PARTITIONED);
    let first = t.producer.register_command(0, 7).unwrap();
    let first = first.producer.as_option().unwrap();
    assert_eq!((first.topic.as_str(), first.producer_name.as_deref()), (&*format!("{PARTITIONED}-partition-0"), None));
    let unavailable = SendError::Unavailable("the producer is not created yet".into());
    assert_eq!(t.producer.send(message("a"), 0, t.now), Err(unavailable));
    t.register(0, 0);
    assert_eq!(t.actions(), [connect(1, 0), connect(2, 0)]);
    let second = t.producer.register_command(1, 8).unwrap();
    let second = second.producer.as_option().unwrap();
    // The name is the first one's, not the application's.
    assert_eq!(
        (second.producer_name.as_deref(), second.user_provided_producer_name),
        (Some("standalone-0-1"), Some(false))
    );
    t.register(1, 0);
    assert!(t.actions().is_empty());
    // Each partition counts its sequence ids: the producer's last is the highest.
    let success = CommandProducerSuccess {
        producer_name: "standalone-0-1".into(),
        last_sequence_id: Some(9),
        ..Default::default()
    };
    t.producer.on_registered(2, 0, 9, &success, usize::MAX, t.now);
    assert_eq!(t.actions(), [Action::Created(Ok(()))]);
    assert_eq!((t.producer.producer_name(), t.producer.last_sequence_id()), (Some("standalone-0-1"), 9));
    // Without an update interval, nothing is looked up.
    assert_eq!(t.producer.poll_timeout(), None);
}

/// A partition whose producer the broker refuses fails create, as in Java: the producers on the others close.
#[test]
fn a_partition_refused_fails_create() {
    let mut t = Parts::new(None, partitioning(3, round_robin(0)));
    t.register(0, 0);
    t.actions();
    let (refused, failure) = refusal(ServerError::ProducerBusy);
    t.producer.on_register_failed(1, 0, refused, t.now);
    assert_eq!(t.actions(), [Action::Created(Err(failure)), Action::CloseProducer { segment: 0, generation: 0 }]);
    // A registration that completes after is closed unused.
    t.register(2, 0);
    assert_eq!(t.actions(), [Action::CloseProducer { segment: 2, generation: 0 }]);
    t.producer.on_producer_closed(0, 0, t.now);
    t.producer.on_producer_closed(2, 0, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}

/// A message with a key goes to its key's partition, by the hashing scheme, whatever the routing mode.
#[test]
fn a_key_picks_its_partition() {
    for hashing in [HashingScheme::JavaStringHash, HashingScheme::Murmur3_32Hash] {
        for routing in [round_robin(1), Routing::Single { partition: 2 }] {
            let mut t = Parts::created(None, Partitioning { hashing, ..partitioning(5, routing) });
            for key in ["a", "key-1", "order-42", "über"] {
                assert_eq!(t.route(keyed("v", key), 0), u64::from(hashing.partition(key, 5)), "{hashing:?} {key}");
            }
        }
    }
}

/// Without batching, round robin sends each message without a key to the next partition, from the one it starts
/// at.
#[test]
fn round_robin_takes_each_partition_in_turn() {
    let mut t = Parts::created(None, partitioning(3, round_robin(1)));
    assert_eq!([0; 4].map(|_| t.route(message("v"), 0)), [1, 2, 0, 1]);
}

/// With batching, round robin keeps to a partition for `switch_frequency` batching delays of the publish time, so
/// that batches fill, as Java's does.
#[test]
fn round_robin_with_batching_switches_partitions_on_the_clock() {
    let batching = Batching { max_messages: 100, max_bytes: 0, max_delay: Duration::from_millis(2) };
    let mut t = Parts::created(Some(batching), partitioning(3, round_robin(2)));
    // A partition for 10 delays of 2 ms: 20 ms each, from partition 2.
    for publish_time in [0, 19, 20, 45, 60] {
        t.producer.send(message("v"), publish_time, t.now).unwrap();
    }
    t.producer.flush();
    assert_eq!(entries(&t.actions()), [(0, None), (1, None), (2, Some(3))]);
}

/// A single partition takes every message without a key.
#[test]
fn a_single_partition_takes_the_messages_without_a_key() {
    let mut t = Parts::created(None, partitioning(3, Routing::Single { partition: 1 }));
    assert_eq!([t.route(message("a"), 0), t.route(message("b"), 1_000)], [1, 1]);
}

/// A custom router routes every message, key or not, and a partition it picks past the count fails the send.
#[test]
fn a_custom_router_routes_every_message() {
    let mut t = Parts::created(None, partitioning(3, by_digit()));
    assert_eq!([t.route(keyed("2", "a"), 0), t.route(message("0"), 0)], [2, 0]);
    let invalid = SendError::InvalidPartition { partition: 3, partitions: 3 };
    assert_eq!(t.producer.send(message("3"), 0, t.now), Err(invalid));
}

/// A send completes with the position its partition stored it at: its id has the partition's index.
#[test]
fn ids_carry_their_partition() {
    let mut t = Parts::created(None, partitioning(3, by_digit()));
    let a = t.producer.send(message("2"), 0, t.now).unwrap();
    t.actions();
    t.receipt(2, 0, 5, 3);
    assert_eq!(t.actions(), [Action::Done { send: a, result: Ok(EntryId { partition: 2, ..id(3, -1, 0) }) }]);
}

/// A partition whose topic is terminated or deleted, or whose producer is fenced, ends alone: the messages it holds
/// fail, and so do later sends routed to it, while the other partitions go on. A deleted partition fails them as
/// closed.
#[test]
fn a_partition_ends_alone() {
    let mut t = Parts::created(None, partitioning(5, by_digit()));
    let sends: Vec<SendId> =
        ["0", "1", "2", "3"].map(|value| t.producer.send(message(value), 0, t.now).unwrap()).into();
    t.actions();
    let failure = |error| refusal(error).1;
    // Partition 0's topic is terminated, as it writes.
    t.producer.on_send_error(0, 0, &terminated_send(), t.now);
    let terminated = failure(ServerError::TopicTerminatedError);
    assert_eq!(t.actions(), [Action::Done { send: sends[0], result: Err(terminated.clone()) }]);
    // Partitions 1, 2 and 3 as they register again: terminated, fenced, deleted.
    let ends =
        [(1, ServerError::TopicTerminatedError), (2, ServerError::ProducerFenced), (3, ServerError::TopicNotFound)];
    for (partition, error) in ends {
        t.reconnect(partition, 1);
        t.producer.on_register_failed(partition, 1, refusal(error).0, t.now);
        let done = Action::Done { send: sends[partition as usize], result: Err(failure(error)) };
        assert_eq!(t.actions(), [done]);
    }
    let later = ["0", "1", "2", "3"].map(|value| t.producer.send(message(value), 0, t.now));
    let ended = [terminated.clone(), terminated, failure(ServerError::ProducerFenced), SendError::AlreadyClosed];
    assert_eq!(later, ended.map(Err));
    assert_eq!(t.route(message("4"), 0), 4);
}

/// A partition whose broker refuses a message registers again alone, and writes the message again: the other partitions
/// go on, and nothing asks for a disconnect.
#[test]
fn a_partition_registers_again_alone() {
    let mut t = Parts::created(None, partitioning(3, by_digit()));
    let refused = t.producer.send(message("1"), 0, t.now).unwrap();
    t.actions();
    let (error, message_text) = (ServerError::PersistenceError, "unloading".to_string());
    let error = CommandSendError { sequence_id: 5, error, message: message_text, ..Default::default() };
    t.producer.on_send_error(1, 0, &error, t.now);
    assert!(t.actions().is_empty());
    assert_eq!([t.route(message("0"), 0), t.route(message("2"), 0)], [0, 2]);
    t.now = t.producer.poll_timeout().expect("a backoff");
    t.producer.handle_timeout(t.now);
    assert_eq!(t.actions(), [connect(1, 1)]);
    t.register(1, 1);
    assert_eq!(entries(&t.actions()), [(1, None)]);
    t.receipt(1, 1, 5, 3);
    let id = EntryId { partition: 1, ..id(3, -1, 0) };
    assert_eq!(t.actions(), [Action::Done { send: refused, result: Ok(id) }]);
}

/// Flush writes every partition's open batch, and close closes every partition's producer: it completes once all
/// have closed.
#[test]
fn flush_and_close_reach_every_partition() {
    let batching = Batching { max_messages: 10, max_bytes: 0, max_delay: Duration::from_secs(1) };
    let mut t = Parts::created(Some(batching), partitioning(3, by_digit()));
    let (a, b) = (t.producer.send(message("0"), 0, t.now).unwrap(), t.producer.send(message("2"), 0, t.now).unwrap());
    assert!(t.actions().is_empty());
    t.producer.flush();
    assert_eq!(entries(&t.actions()), [(0, None), (2, None)]);
    t.receipt(0, 0, 5, 1);
    t.receipt(2, 0, 5, 2);
    let done = |send, partition, entry| Action::Done { send, result: Ok(EntryId { partition, ..id(entry, -1, 0) }) };
    assert_eq!(t.actions(), [done(a, 0, 1), done(b, 2, 2)]);
    t.producer.close(t.now);
    let closes: Vec<_> = (0..3).map(|segment| Action::CloseProducer { segment, generation: 0 }).collect();
    assert_eq!(t.actions(), closes);
    t.producer.on_producer_closed(0, 0, t.now);
    t.producer.on_producer_closed(1, 0, t.now);
    assert!(t.actions().is_empty());
    t.producer.on_producer_closed(2, 0, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}

/// Once created, it looks the partition count up every update interval, one lookup at a time: an interval that
/// passes as a lookup runs is skipped. A failed lookup, and a count that shrank, change nothing.
#[test]
fn it_looks_the_partition_count_up_every_interval() {
    let interval = Duration::from_secs(60);
    let mut t =
        Parts::created(None, Partitioning { update_interval: Some(interval), ..partitioning(3, round_robin(0)) });
    let start = t.now;
    assert_eq!((t.producer.poll_timeout(), t.producer.poll_partition_lookup()), (Some(start + interval), None));
    t.lookup_due();
    assert_eq!(t.producer.poll_partition_lookup(), None);
    t.now = start + 2 * interval;
    assert_eq!(t.producer.poll_timeout(), Some(t.now));
    t.producer.handle_timeout(t.now);
    assert_eq!(t.producer.poll_partition_lookup(), None);
    t.producer.on_partition_count(None, t.now);
    t.lookup_due();
    assert_eq!(t.now, start + 3 * interval);
    t.producer.on_partition_count(Some(2), t.now);
    assert!(t.actions().is_empty());
    assert_eq!([0; 3].map(|_| t.route(message("v"), 0)), [0, 1, 2]);
    // Closed, it looks nothing up, and a lookup's late answer changes nothing.
    t.lookup_due();
    t.producer.close(t.now);
    t.actions();
    t.producer.on_partition_count(Some(5), t.now);
    assert!(t.actions().is_empty());
    t.producer.handle_timeout(start + 10 * interval);
    assert_eq!(t.producer.poll_partition_lookup(), None);
}

/// Partitions added since the last count get producers, under the first partition's name, and messages once all of
/// them have registered. One that the broker refuses tries again after the next lookup.
#[test]
fn partitions_added_later_take_messages_once_registered() {
    let interval = Duration::from_secs(60);
    let mut t =
        Parts::created(None, Partitioning { update_interval: Some(interval), ..partitioning(2, round_robin(0)) });
    t.lookup_due();
    t.producer.on_partition_count(Some(4), t.now);
    assert_eq!(t.actions(), [connect(2, 0), connect(3, 0)]);
    let register = t.producer.register_command(2, 9).unwrap();
    assert_eq!(register.producer.as_option().unwrap().producer_name.as_deref(), Some("standalone-0-1"));
    t.register(2, 0);
    t.producer.on_register_failed(3, 0, refusal(ServerError::ProducerBusy).0, t.now);
    assert!(t.actions().is_empty());
    // Until all have registered, messages go to the first two.
    assert_eq!([0; 3].map(|_| t.route(message("v"), 0)), [0, 1, 0]);
    t.lookup_due();
    t.producer.on_partition_count(Some(4), t.now);
    assert_eq!(t.actions(), [connect(3, 1)]);
    t.register(3, 1);
    assert_eq!([0; 4].map(|_| t.route(message("v"), 0)), [3, 0, 1, 2]);
}
