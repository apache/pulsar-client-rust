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

use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::proto::{
    CommandProducerSuccess, CommandSendError, CommandSendReceipt, CompressionType, MessageIdData, ProducerAccessMode,
    ServerError,
};
use apache_pulsar_protocol::segment_producer::{
    Action, Batching, Outcome, OutgoingMessage, ProducerOptions, Queued, RegisterError, SegmentProducer, SendError,
    SendId,
};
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
        let now = Instant::now();
        Self { producer: SegmentProducer::new(options(batching), TOPIC.into(), Vec::new(), now), now }
    }

    /// A producer registered as producer 7, whose broker had stored up to sequence id 4, with its first actions
    /// taken.
    fn registered(batching: Option<Batching>) -> Self {
        let mut t = Self::new(batching);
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
