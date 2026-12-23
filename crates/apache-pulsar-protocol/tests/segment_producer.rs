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
use buffa::Message;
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
        let receipt = CommandSendReceipt {
            sequence_id,
            message_id: MessageIdData { ledgerId: 1, entryId: entry, ..Default::default() }.into(),
            ..Default::default()
        };
        self.producer.on_receipt(0, &receipt)
    }
}

/// A classic producer's messages are timed here, as Java v4's are: one that waited for the first registration from
/// then on, an entry's together, at its first message's deadline, and one that waits for a reconnect at once.
#[test]
fn the_send_timeout_starts_once_registered_and_fails_an_entry_whole() {
    let ms = Duration::from_millis;
    let batching = Batching { max_messages: 100, max_bytes: 0, max_delay: ms(10) };
    let mut t = Test::with(ProducerOptions { send_timeout: Some(ms(100)), ..options(Some(batching)) });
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
    assert_eq!(t.producer.on_send_error(0, &error), Outcome::Terminated(terminated));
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
