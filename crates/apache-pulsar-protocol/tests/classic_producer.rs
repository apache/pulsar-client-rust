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

use apache_pulsar_protocol::classic_producer::ClassicProducer;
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
/// operation timeout.
#[test]
fn create_retries_until_the_operation_timeout() {
    let mut t = Test::new(None);
    let unavailable = || RegisterError::Unavailable("no broker".into());
    t.producer.on_register_failed(0, 0, unavailable(), t.now);
    assert!(t.actions().is_empty());
    t.backoff(1);
    t.now += Duration::from_secs(30);
    t.producer.on_register_failed(0, 1, unavailable(), t.now);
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
