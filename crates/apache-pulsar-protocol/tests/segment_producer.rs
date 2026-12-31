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

//! The producer of one topic, driven by hand without a layout, as a classic producer drives it. The scalable
//! producer's scenarios, which run it on each segment, are in the testkit.

use std::time::{Duration, Instant};

use apache_pulsar_protocol::connection::ConnectionError;
use apache_pulsar_protocol::entry::decode;
use apache_pulsar_protocol::frame::PayloadSection;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::proto::{
    CommandMessage, CommandProducerSuccess, CommandSendError, CommandSendReceipt, CompressionType, MessageIdData,
    ProducerAccessMode, ServerError,
};
use apache_pulsar_protocol::segment_producer::{
    Action, Batching, Outcome, OutgoingMessage, ProducerOptions, Queued, RegisterError, SegmentProducer, SendError,
    SendId,
};
use buffa::{EnumValue, Message};
use bytes::Bytes;

const TOPIC: &str = "persistent://public/default/t";

fn options(batching: Option<Batching>) -> ProducerOptions {
    ProducerOptions {
        name: Some("p".into()),
        access_mode: ProducerAccessMode::Shared,
        send_timeout: None,
        initial_sequence_id: None,
        properties: vec![("app".into(), "test".into())],
        schema: None,
        operation_timeout: Duration::from_secs(30),
        batching,
        compression: CompressionType::NONE,
        compression_min_size: 0,
        classic_entries: false,
        classic_reconnects: false,
    }
}

fn message(send: SendId, value: &'static str) -> Queued {
    let message = OutgoingMessage { payload: Bytes::from_static(value.as_bytes()), ..Default::default() };
    Queued { send, message, publish_time: 0 }
}

struct Test {
    producer: SegmentProducer,
    now: Instant,
}

impl Test {
    fn new(batching: Option<Batching>) -> Self {
        Self::with(options(batching))
    }

    fn with(options: ProducerOptions) -> Self {
        let now = Instant::now();
        Self { producer: SegmentProducer::new(options, TOPIC.into(), Vec::new(), now), now }
    }

    /// A producer registered as producer 7, whose broker had stored up to sequence id 4, with its first actions
    /// taken.
    fn registered(batching: Option<Batching>) -> Self {
        Self::registered_with(options(batching))
    }

    fn registered_with(options: ProducerOptions) -> Self {
        let mut t = Self::with(options);
        assert_eq!(t.actions(), [Action::Connect { generation: 0 }]);
        let success =
            CommandProducerSuccess { producer_name: "p".into(), last_sequence_id: Some(4), ..Default::default() };
        assert_eq!(t.producer.on_registered(0, 7, &success, usize::MAX, t.now), Outcome::Registered);
        t
    }

    fn actions(&mut self) -> Vec<Action> {
        std::iter::from_fn(|| self.producer.poll_action()).collect()
    }

    /// The sequence ids of the entries written among `actions`.
    fn written(actions: &[Action]) -> Vec<u64> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Send { command, .. } => Some(command.send.sequence_id),
                _ => None,
            })
            .collect()
    }

    fn receipt(&mut self, sequence_id: u64, entry: u64) -> Outcome {
        self.receipt_on(0, sequence_id, entry)
    }

    fn receipt_on(&mut self, generation: u64, sequence_id: u64, entry: u64) -> Outcome {
        let receipt = CommandSendReceipt {
            sequence_id,
            message_id: MessageIdData { ledgerId: 1, entryId: entry, ..Default::default() }.into(),
            ..Default::default()
        };
        self.producer.on_receipt(generation, &receipt)
    }

    /// The broker refuses a message of the first registration, as while it unloads the topic.
    fn refuse(&mut self, sequence_id: u64) {
        let (error, message) = (ServerError::PersistenceError, "unloading".into());
        let error = CommandSendError { sequence_id, error, message, ..Default::default() };
        assert_eq!(self.producer.on_send_error(0, &error, self.now), Outcome::Nothing);
    }

    /// Lets the backoff pass: it registers again, as `generation`.
    fn backoff(&mut self, generation: u64) {
        self.now = self.producer.poll_timeout().expect("a backoff");
        self.producer.handle_timeout(self.now);
        assert_eq!(self.actions(), [Action::Connect { generation }]);
    }

    /// The broker answers the registration `generation` for a producer that it still has: without its last sequence id,
    /// nor its topic epoch.
    fn register(&mut self, generation: u64) {
        let success =
            CommandProducerSuccess { producer_name: "p".into(), last_sequence_id: Some(-1), ..Default::default() };
        let outcome = self.producer.on_registered(generation, 7, &success, usize::MAX, self.now);
        assert_eq!(outcome, Outcome::Registered);
    }
}

/// The sends whose messages are stored among `actions`.
fn stored(actions: &[Action]) -> Vec<SendId> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::Done { send, result: Ok(_) } => Some(*send),
            _ => None,
        })
        .collect()
}

/// A classic producer's messages are timed here, as Java v4's are: one that waited for the first registration from
/// then on, an entry's together, at its first message's deadline, and one that waits for a reconnect at once.
#[test]
fn the_send_timeout_starts_once_registered_and_fails_an_entry_whole() {
    let ms = Duration::from_millis;
    let batching = Batching { max_messages: 100, max_bytes: 0, max_delay: ms(10) };
    let options = ProducerOptions { classic_reconnects: true, ..options(Some(batching)) };
    let mut t = Test::with(ProducerOptions { send_timeout: Some(ms(100)), ..options });
    t.producer.push(message(0, "a"), false, t.now);
    let registered = t.now + Duration::from_secs(60);
    t.producer.handle_timeout(registered);
    assert_eq!(t.actions(), [Action::Connect { generation: 0 }]);
    let success = CommandProducerSuccess { producer_name: "p".into(), ..Default::default() };
    assert_eq!(t.producer.on_registered(0, 7, &success, usize::MAX, registered), Outcome::Registered);
    t.producer.push(message(1, "b"), false, registered + ms(5));
    t.producer.handle_timeout(registered + ms(10));
    assert_eq!(Test::written(&t.actions()).len(), 1);
    t.producer.handle_timeout(registered + ms(99));
    assert!(t.actions().is_empty());
    t.producer.handle_timeout(registered + ms(100));
    let timed_out = |send| Action::Done { send, result: Err(SendError::Timeout) };
    assert_eq!(t.actions(), [timed_out(0), timed_out(1)]);
    let lost = registered + ms(100);
    assert_eq!(t.producer.on_disconnected(0, lost), Outcome::Nothing);
    t.producer.push(message(2, "c"), false, lost);
    t.producer.handle_timeout(lost + ms(100));
    assert!(t.actions().contains(&timed_out(2)));
}

#[test]
fn registers_writes_and_completes_on_its_topic() {
    let mut t = Test::new(None);
    assert_eq!(t.actions(), [Action::Connect { generation: 0 }]);
    let register = t.producer.register_command(7);
    let command = register.producer.as_option().unwrap();
    assert_eq!((command.topic.as_str(), command.producer_id), (TOPIC, 7));
    assert_eq!((command.producer_name.as_deref(), command.user_provided_producer_name), (Some("p"), Some(true)));
    assert_eq!(
        command.metadata.iter().map(|kv| (kv.key.as_str(), kv.value.as_str())).collect::<Vec<_>>(),
        [("app", "test")]
    );
    // Messages wait for the registration, then go out after the broker's last sequence id.
    t.producer.push(message(0, "a"), false, t.now);
    t.producer.push(message(1, "b"), false, t.now);
    assert!(t.actions().is_empty());
    let success = CommandProducerSuccess { producer_name: "p".into(), last_sequence_id: Some(4), ..Default::default() };
    assert_eq!(t.producer.on_registered(0, 7, &success, usize::MAX, t.now), Outcome::Registered);
    assert_eq!(Test::written(&t.actions()), [5, 6]);
    // A receipt completes its entry at its position, which leaves the partition to the layer above.
    assert_eq!(t.receipt(5, 2), Outcome::Completed);
    let stored = EntryId { ledger_id: 1, entry_id: 2, partition: -1, batch_index: 0, batch_size: 1 };
    assert_eq!(t.actions(), [Action::Done { send: 0, result: Ok(stored) }]);
    assert_eq!(t.producer.last_sequence_id(), 5);
    assert!(!t.producer.is_empty());
}

#[test]
fn a_refused_registration_fails_its_messages_until_woken() {
    let mut t = Test::new(None);
    t.actions();
    t.producer.push(message(0, "a"), false, t.now);
    let denied = RegisterError::Server { error: ServerError::AuthorizationError, message: "no".into() };
    let refused = SendError::Server { error: ServerError::AuthorizationError, message: "no".into() };
    assert_eq!(t.producer.on_register_failed(0, denied, t.now), Outcome::Refused(refused.clone()));
    assert_eq!(t.actions(), [Action::Done { send: 0, result: Err(refused) }]);
    assert!(t.producer.is_detached());
    t.producer.wake();
    assert_eq!(t.actions(), [Action::Connect { generation: 1 }]);
}

#[test]
fn a_terminated_topic_hands_its_messages_back() {
    let mut t = Test::registered(None);
    t.producer.push(message(0, "a"), false, t.now);
    t.producer.push(message(1, "b"), false, t.now);
    assert_eq!(Test::written(&t.actions()), [5, 6]);
    let error = CommandSendError {
        sequence_id: 5,
        error: ServerError::TopicTerminatedError,
        message: "terminated".into(),
        ..Default::default()
    };
    let terminated = SendError::Server { error: ServerError::TopicTerminatedError, message: "terminated".into() };
    assert_eq!(t.producer.on_send_error(0, &error, t.now), Outcome::Terminated(terminated));
    assert!(t.producer.is_gone());
    assert!(t.actions().is_empty(), "nothing fails: the layer above decides");
    let back: Vec<(SendId, Bytes)> = t.producer.take_all().into_iter().map(|q| (q.send, q.message.payload)).collect();
    assert_eq!(back, [(0, Bytes::from_static(b"a")), (1, Bytes::from_static(b"b"))]);
    assert!(t.producer.is_empty());
}

#[test]
fn close_fails_what_the_broker_did_not_store() {
    let batching = Batching { max_messages: 10, max_bytes: 0, max_delay: Duration::from_secs(1) };
    let mut t = Test::registered(Some(batching));
    t.producer.push(message(0, "written"), false, t.now);
    t.producer.flush();
    assert_eq!(Test::written(&t.actions()), [5]);
    t.producer.push(message(1, "batched"), false, t.now);
    assert!(t.actions().is_empty());
    // What the open batch holds was never written; the entry waits for the close's answer.
    t.producer.close();
    assert_eq!(
        t.actions(),
        [Action::CloseProducer { generation: 0 }, Action::Done { send: 1, result: Err(SendError::AlreadyClosed) }]
    );
    assert!(t.producer.is_closing());
    assert_eq!(t.producer.on_closed(0), Outcome::Closed);
    assert_eq!(t.actions(), [Action::Done { send: 0, result: Err(SendError::AlreadyClosed) }]);
    assert!(t.producer.is_empty() && t.producer.is_detached());
}

#[test]
fn an_abandoned_producer_hands_its_messages_back() {
    let batching = Batching { max_messages: 10, max_bytes: 0, max_delay: Duration::from_secs(1) };
    let mut t = Test::registered(Some(batching));
    t.producer.push(message(0, "written"), false, t.now);
    t.producer.flush();
    t.producer.push(message(1, "batched"), false, t.now);
    t.actions();
    // The open batch comes back now, the written entry once the broker answers the close.
    let unwritten: Vec<SendId> = t.producer.abandon().into_iter().map(|q| q.send).collect();
    assert_eq!(unwritten, [1]);
    assert_eq!(t.actions(), [Action::CloseProducer { generation: 0 }]);
    assert_eq!(t.producer.on_closed(0), Outcome::Closed);
    assert!(t.actions().is_empty());
    assert_eq!(t.producer.take_all().into_iter().map(|q| q.send).collect::<Vec<_>>(), [0]);
}

/// A classic producer's entries are Java v4's: a batch of several messages carries no entry-bucket stamp, and an entry
/// of one message is that message alone, with its own metadata and payload, and an id without a batch index.
#[test]
fn classic_entries_are_java_v4s() {
    let batching = Batching { max_messages: 2, max_bytes: 0, max_delay: Duration::from_secs(1) };
    let options =
        ProducerOptions { classic_entries: true, compression: CompressionType::LZ4, ..options(Some(batching)) };
    let mut t = Test::registered_with(options);
    let keyed = |send, value| {
        let mut queued = message(send, value);
        queued.message.key = Some("k".into());
        queued.message.properties = vec![("a".into(), "1".into())];
        queued
    };
    // Two messages fill a batch; a third, flushed, goes alone, and so does a fourth, which is delayed.
    t.producer.push(keyed(0, "a"), false, t.now);
    t.producer.push(keyed(1, "b"), false, t.now);
    t.producer.push(keyed(2, "c"), true, t.now);
    let mut delayed = message(3, "d");
    delayed.message.deliver_at = Some(1000);
    delayed.message.replicate_to = Some(vec!["r".into()]);
    delayed.message.event_time = Some(5);
    t.producer.push(delayed, false, t.now);
    // Each entry, and its messages as a consumer decodes them.
    let actions = t.actions();
    let entries: Vec<_> = actions
        .iter()
        .filter_map(|a| match a {
            Action::Send { metadata, payload, .. } => {
                let section = PayloadSection {
                    broker_entry_metadata: None,
                    checksum_valid: Some(true),
                    metadata: metadata.encode_to_vec().into(),
                    payload: payload.clone(),
                };
                let message = CommandMessage { message_id: MessageIdData::default().into(), ..Default::default() };
                Some((metadata, decode(0, &"".into(), &message, &section).unwrap().messages))
            }
            _ => None,
        })
        .collect();
    let [(batch, ab), (plain, c), (alone, d)] = &entries[..] else { panic!("three entries expected: {actions:?}") };
    assert_eq!((batch.num_messages_in_batch, batch.entry_hash_min, batch.entry_hash_max), (Some(2), None, None));
    assert_eq!(ab.iter().map(|m| m.payload.as_ref()).collect::<Vec<_>>(), [b"a", b"b"]);
    for entry in [plain, alone] {
        assert_eq!((entry.num_messages_in_batch, entry.highest_sequence_id, entry.entry_hash_min), (None, None, None));
        assert_eq!(entry.compression, Some(CompressionType::LZ4));
    }
    let [c] = &c[..] else { panic!("one message expected: {c:?}") };
    assert_eq!((c.payload.as_ref(), c.key.as_deref(), c.sequence_id), (&b"c"[..], Some("k"), 7));
    assert_eq!(c.properties.iter().map(|kv| (kv.key.as_str(), kv.value.as_str())).collect::<Vec<_>>(), [("a", "1")]);
    let [d] = &d[..] else { panic!("one message expected: {d:?}") };
    assert_eq!((d.payload.as_ref(), d.event_time, d.sequence_id), (&b"d"[..], Some(5), 8));
    assert_eq!((alone.deliver_at_time, alone.replicate_to.as_slice()), (Some(1000), &["r".to_string()][..]));
    // The batch's messages have their batch indexes; the lone messages have none.
    assert_eq!(t.receipt(6, 3), Outcome::Completed);
    assert_eq!(t.receipt(7, 4), Outcome::Completed);
    assert_eq!(t.receipt(8, 5), Outcome::Completed);
    let id =
        |entry_id, batch_index, batch_size| EntryId { ledger_id: 1, entry_id, partition: -1, batch_index, batch_size };
    assert_eq!(
        t.actions(),
        [
            Action::Done { send: 0, result: Ok(id(3, 0, 2)) },
            Action::Done { send: 1, result: Ok(id(3, 1, 2)) },
            Action::Done { send: 2, result: Ok(id(4, -1, 0)) },
            Action::Done { send: 3, result: Ok(id(5, -1, 0)) },
        ]
    );
}

/// An entry's payload is compressed once it is larger than the minimum size, as in Java v4.
#[test]
fn payloads_over_the_minimum_size_are_compressed() {
    let options = ProducerOptions {
        compression: CompressionType::LZ4,
        compression_min_size: 4,
        classic_entries: true,
        ..options(None)
    };
    let mut t = Test::registered_with(options);
    t.producer.push(message(0, "four"), false, t.now);
    t.producer.push(message(1, "fives"), false, t.now);
    let codecs: Vec<Option<CompressionType>> = t
        .actions()
        .iter()
        .filter_map(|a| match a {
            Action::Send { metadata, .. } => Some(metadata.compression),
            _ => None,
        })
        .collect();
    assert_eq!(codecs, [None, Some(CompressionType::LZ4)]);
}

/// A classic producer registers again as Java v4's does: with nothing to send, and, once registered, through the
/// broker's refusals, but for a fence or a deleted topic. Its messages wait for it, unless the refusal is for a
/// backlog quota.
#[test]
fn a_classic_producer_registers_again_as_java_v4s() {
    let mut t = Test::registered_with(ProducerOptions { classic_reconnects: true, ..options(None) });
    assert_eq!(t.producer.on_disconnected(0, t.now), Outcome::Nothing);
    let backoff = |t: &mut Test, generation| {
        t.now = t.producer.poll_timeout().expect("a backoff");
        t.producer.handle_timeout(t.now);
        assert_eq!(t.actions(), [Action::Connect { generation }]);
    };
    backoff(&mut t, 1);
    t.producer.push(message(0, "a"), false, t.now);
    let refusal = |error| RegisterError::Server { error, message: "no".into() };
    assert_eq!(t.producer.on_register_failed(1, refusal(ServerError::ProducerBusy), t.now), Outcome::Nothing);
    assert!(t.actions().is_empty());
    backoff(&mut t, 2);
    let quota = ServerError::ProducerBlockedQuotaExceededException;
    assert_eq!(t.producer.on_register_failed(2, refusal(quota), t.now), Outcome::Nothing);
    let failure = |error| SendError::Server { error, message: "no".into() };
    assert_eq!(t.actions(), [Action::Done { send: 0, result: Err(failure(quota)) }]);
    backoff(&mut t, 3);
    let fenced = ServerError::ProducerFenced;
    assert_eq!(t.producer.on_register_failed(3, refusal(fenced), t.now), Outcome::Refused(failure(fenced)));
    t.producer.wake();
    assert_eq!(t.actions(), [Action::Connect { generation: 4 }]);
    let deleted = ServerError::TopicNotFound;
    assert_eq!(t.producer.on_register_failed(4, refusal(deleted), t.now), Outcome::Refused(failure(deleted)));
}

/// Java `ClientCnxTest.testCnxReceiveSendError`: once the broker refuses a message, as while it unloads the topic, the
/// producer registers again after its backoff, and doesn't ask for a disconnect. What the broker took before the
/// refusal is still confirmed meanwhile; the rest is written again, before what was sent since.
#[test]
fn a_refused_message_makes_it_register_again() {
    let mut t = Test::registered(None);
    for (send, value) in [(0, "a"), (1, "b"), (2, "c")] {
        t.producer.push(message(send, value), false, t.now);
    }
    assert_eq!(Test::written(&t.actions()), [5, 6, 7]);
    // The refusals can overtake the receipts of what is still being stored.
    t.refuse(6);
    t.refuse(7);
    t.producer.push(message(3, "d"), false, t.now);
    assert!(t.actions().is_empty());
    assert_eq!(t.receipt(5, 1), Outcome::Completed);
    assert_eq!(stored(&t.actions()), [0]);
    t.backoff(1);
    t.register(1);
    assert_eq!(Test::written(&t.actions()), [6, 7, 8]);
    assert_eq!(t.receipt_on(1, 6, 2), Outcome::Completed);
    assert_eq!(stored(&t.actions()), [1]);
}

/// What the broker took after a message it refused is written again with that one, in their order, and its receipt
/// closes no connection.
#[test]
fn what_follows_a_refused_message_is_written_again() {
    let mut t = Test::registered(None);
    t.producer.push(message(0, "a"), false, t.now);
    t.producer.push(message(1, "b"), false, t.now);
    t.actions();
    t.refuse(5);
    assert_eq!(t.receipt(6, 1), Outcome::Nothing);
    assert!(t.actions().is_empty());
    // The broker closes the producer too, as it unloads the topic: that changes nothing.
    let backoff = t.producer.poll_timeout();
    assert_eq!(t.producer.on_disconnected(0, t.now), Outcome::Nothing);
    assert_eq!(t.producer.poll_timeout(), backoff);
    // Nothing more counts from the registration that is gone.
    assert_eq!(t.receipt(5, 1), Outcome::Nothing);
    t.backoff(1);
    t.register(1);
    assert_eq!(Test::written(&t.actions()), [5, 6]);
}

/// Closed, or let go of, before it registers again after a refused message, it closes the registration that the broker
/// may still have. What it wrote waits for its receipts, or the close's answer; what it didn't comes back at once.
#[test]
fn it_closes_the_registration_of_a_refused_message() {
    let batching = Batching { max_messages: 2, max_bytes: 0, max_delay: Duration::from_secs(1) };
    for abandon in [false, true] {
        let mut t = Test::registered(Some(batching));
        // An entry that is written, one that isn't, and a message that waits for the next registration.
        for send in 0..2 {
            t.producer.push(message(send, "written"), false, t.now);
        }
        t.producer.push(message(2, "batched"), false, t.now);
        assert_eq!(Test::written(&t.actions()), [6]);
        t.refuse(6);
        t.producer.flush();
        t.producer.push(message(3, "waiting"), false, t.now);
        assert!(t.actions().is_empty());
        let mut unwritten = Vec::new();
        if abandon {
            unwritten.extend(t.producer.abandon().into_iter().map(|queued| queued.send));
        } else {
            t.producer.close();
        }
        let actions = t.actions();
        assert_eq!(actions[0], Action::CloseProducer { generation: 0 });
        let failed = |action: &Action| match action {
            Action::Done { send, result: Err(SendError::AlreadyClosed) } => *send,
            other => panic!("{other:?}"),
        };
        unwritten.extend(actions[1..].iter().map(failed));
        assert_eq!(unwritten, [2, 3]);
        assert_eq!(t.receipt(6, 1), Outcome::Completed);
        assert_eq!(stored(&t.actions()), [0, 1]);
        assert_eq!(t.producer.on_closed(0), Outcome::Closed);
        assert!(t.producer.is_empty() && t.actions().is_empty());
    }
}

/// An exclusive producer that comes back to a broker that still has it isn't told its topic epoch again. It keeps the
/// one it was given, by which the broker knows, on its next connection, that no other took the topic since.
#[test]
fn it_keeps_its_topic_epoch() {
    let mut t = Test::with(ProducerOptions { access_mode: ProducerAccessMode::Exclusive, ..options(None) });
    t.actions();
    let success = CommandProducerSuccess { producer_name: "p".into(), topic_epoch: Some(3), ..Default::default() };
    assert_eq!(t.producer.on_registered(0, 7, &success, usize::MAX, t.now), Outcome::Registered);
    t.producer.push(message(0, "a"), false, t.now);
    t.actions();
    t.refuse(0);
    t.backoff(1);
    t.register(1);
    assert_eq!(t.producer.register_command(7).producer.topic_epoch, Some(3));
}

/// Java `ProducerCreationTest.testGeneratedNameProducerReconnect`: a producer without a name of its own registers again
/// under the one that the broker gave it, which isn't the application's, with an epoch one higher each time.
#[test]
fn it_registers_again_under_the_name_the_broker_gave() {
    let mut t = Test::with(ProducerOptions { name: None, classic_reconnects: true, ..options(None) });
    let registration = |t: &Test| {
        let command = t.producer.register_command(7).producer;
        (command.producer_name.clone(), command.user_provided_producer_name, command.epoch)
    };
    assert_eq!(t.actions(), [Action::Connect { generation: 0 }]);
    assert_eq!(registration(&t), (None, Some(false), Some(0)));
    t.register(0);
    assert_eq!(t.producer.on_disconnected(0, t.now), Outcome::Nothing);
    t.backoff(1);
    assert_eq!(registration(&t), (Some("p".into()), Some(false), Some(1)));
    let busy = RegisterError::Server { error: ServerError::ProducerBusy, message: "no".into() };
    assert_eq!(t.producer.on_register_failed(1, busy, t.now), Outcome::Nothing);
    t.backoff(2);
    assert_eq!(registration(&t), (Some("p".into()), Some(false), Some(2)));
}

/// A broker that refuses the connection, and would again, such as one that has as many as it takes, fails a first
/// registration at once, with the messages that wait for it. One that comes back tries again, and its messages wait.
#[test]
fn a_refused_connection_fails_the_first_registration_only() {
    let refused = ConnectionError::Refused {
        error: EnumValue::Known(ServerError::NotAllowedError),
        message: "Reached the maximum number of connections".into(),
    };
    let failed = || RegisterError::Connection(refused.clone());
    let mut t = Test::new(None);
    t.producer.push(message(0, "a"), false, t.now);
    t.actions();
    let error = SendError::Connection(refused.clone());
    assert_eq!(t.producer.on_register_failed(0, failed(), t.now), Outcome::Refused(error.clone()));
    assert_eq!(t.actions(), [Action::Done { send: 0, result: Err(error) }]);

    let mut t = Test::registered(None);
    t.producer.push(message(0, "a"), false, t.now);
    assert_eq!(Test::written(&t.actions()), [5]);
    assert_eq!(t.producer.on_disconnected(0, t.now), Outcome::Nothing);
    t.backoff(1);
    assert_eq!(t.producer.on_register_failed(1, failed(), t.now), Outcome::Nothing);
    assert_eq!(t.producer.registration_failure(), Some(refused.to_string().as_str()));
    t.backoff(2);
    t.register(2);
    assert_eq!(Test::written(&t.actions()), [5]);
}

/// While its registrations fail, it tries once more just before the send timeout, as Java's does, though its backoff
/// goes past it, so that a message sent as its connection went is stored if the broker is back by then. If it isn't,
/// the backoff goes on.
#[test]
fn it_tries_once_more_before_the_send_timeout() {
    let ms = Duration::from_millis;
    for back in [true, false] {
        let options = ProducerOptions { classic_reconnects: true, ..options(None) };
        let mut t = Test::registered_with(ProducerOptions { send_timeout: Some(ms(30_000)), ..options });
        let lost = t.now;
        assert_eq!(t.producer.on_disconnected(0, lost), Outcome::Nothing);
        t.producer.push(message(0, "a"), false, lost);
        let not_ready = || RegisterError::Server { error: ServerError::ServiceNotReady, message: "no".into() };
        // After 0.1, 0.3, 0.7 seconds and so on.
        for generation in 1..=8 {
            t.backoff(generation);
            assert_eq!(t.producer.on_register_failed(generation, not_ready(), t.now), Outcome::Nothing);
        }
        assert!((ms(24_000)..ms(27_000)).contains(&(t.now - lost)), "{:?}", t.now - lost);
        t.backoff(9);
        assert!((ms(29_500)..=ms(29_900)).contains(&(t.now - lost)), "{:?}", t.now - lost);
        if back {
            t.register(9);
            assert_eq!(Test::written(&t.actions()), [5]);
            continue;
        }
        assert_eq!(t.producer.on_register_failed(9, not_ready(), t.now), Outcome::Nothing);
        t.now = lost + ms(30_000);
        t.producer.handle_timeout(t.now);
        assert_eq!(t.actions(), [Action::Done { send: 0, result: Err(SendError::Timeout) }]);
        t.backoff(10);
        assert!((ms(77_000)..ms(85_000)).contains(&(t.now - lost)), "{:?}", t.now - lost);
    }
}
