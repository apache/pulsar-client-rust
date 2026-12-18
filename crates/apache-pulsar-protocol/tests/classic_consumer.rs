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
//! The classic consumer's state machine, driven by hand: what it adds to the segment consumer it runs, which
//! `consumer.rs` tests. Its task runs it against a simulated broker in `apache-pulsar-core`'s tests.

use std::time::{Duration, Instant};

use apache_pulsar_protocol::classic_consumer::ClassicConsumer;
use apache_pulsar_protocol::consumer::{ConsumerOptions, SeekError, SeekTo, UnsubscribeError};
use apache_pulsar_protocol::consumer_machine::{Action, Answer, Ask, Machine};
use apache_pulsar_protocol::frame::PayloadSection;
use apache_pulsar_protocol::message_id::EntryId;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::command_subscribe::SubType;
use apache_pulsar_protocol::proto::{BaseCommand, CommandMessage, MessageIdData, MessageMetadata, ServerError};
use buffa::{EnumValue, Message};
use bytes::Bytes;

const TOPIC: &str = "persistent://acme/sales/orders";

fn options() -> ConsumerOptions {
    ConsumerOptions {
        subscription: "sub".into(),
        sub_type: SubType::Exclusive,
        receiver_queue_size: 4,
        ack_group_time: Duration::ZERO,
        operation_timeout: Duration::from_secs(1),
        ..Default::default()
    }
}

/// A one-message entry at `entry` of ledger 10.
fn single(entry: u64) -> (CommandMessage, PayloadSection) {
    let message = CommandMessage {
        consumer_id: 7,
        message_id: MessageIdData { ledgerId: 10, entryId: entry, ..Default::default() }.into(),
        ..Default::default()
    };
    let section = PayloadSection {
        broker_entry_metadata: None,
        checksum_valid: Some(true),
        metadata: MessageMetadata::default().encode_to_vec().into(),
        payload: Bytes::from_static(b"m"),
    };
    (message, section)
}

fn id(entry: i64) -> EntryId {
    EntryId { ledger_id: 10, entry_id: entry, partition: -1, batch_index: -1, batch_size: 0 }
}

fn is(command: &BaseCommand, kind: Type) -> bool {
    command.r#type == EnumValue::Known(kind)
}

struct Test {
    consumer: ClassicConsumer,
    now: Instant,
}

impl Test {
    fn new(options: ConsumerOptions) -> Self {
        let now = Instant::now();
        Self { consumer: ClassicConsumer::new(options, TOPIC.into(), now), now }
    }

    /// A consumer subscribed as consumer 7, with its first actions taken.
    fn subscribed(options: ConsumerOptions) -> Self {
        let mut test = Self::new(options);
        test.actions();
        test.consumer.on_subscribed(0, 1, 7);
        test.actions();
        test
    }

    fn actions(&mut self) -> Vec<Action> {
        std::iter::from_fn(|| self.consumer.poll_action()).collect()
    }

    /// The commands it sends, all on segment 0.
    fn sent(&mut self) -> Vec<BaseCommand> {
        let actions = self.actions();
        actions
            .into_iter()
            .map(|action| match action {
                Action::Send { segment: 0, command } => *command,
                other => panic!("not a command sent on segment 0: {other:?}"),
            })
            .collect()
    }

    fn deliver(&mut self, generation: u64, entry: u64) {
        let (message, section) = single(entry);
        self.consumer.on_message(0, generation, &message, &section);
    }

    fn advance(&mut self, by: Duration) {
        self.now += by;
        self.consumer.handle_timeout(self.now);
    }
}

/// It subscribes on segment 0 as the segment consumer does, and its messages' ids carry segment 0, for its driver to
/// find their topic.
#[test]
fn subscribes_on_segment_0() {
    let mut t = Test::new(options());
    assert_eq!(t.consumer.topic(), TOPIC);
    assert_eq!(t.actions(), [Action::Connect { segment: 0, generation: 1, topic: TOPIC.into() }]);
    let subscribe = t.consumer.subscribe_command(0, 7).unwrap();
    assert_eq!((subscribe.subscribe.topic.as_str(), subscribe.subscribe.consumer_id), (TOPIC, 7));
    t.consumer.on_subscribed(0, 1, 7);
    let actions = t.actions();
    assert_eq!(actions[0], Action::Subscribed(Ok(())));
    assert!(matches!(&actions[1], Action::Send { segment: 0, command } if is(command, Type::FLOW)));
    t.deliver(1, 3);
    let message = t.consumer.next_message().unwrap();
    assert_eq!((message.id.segment_id, message.id.entry), (0, id(3)));
}

/// Once subscribed, it subscribes again through the broker's refusals, as Java's v4 consumer does
/// (`ConsumerOptions::classic_reconnects`), until the topic is gone, which closes it. Java
/// `ConsumerImplTest.testCorrectBackoffConfiguration`: it waits 100 ms first, then twice as long each time, give or
/// take 5%.
#[test]
fn subscribes_again_through_refusals_until_the_topic_is_gone() {
    let mut t = Test::subscribed(options());
    t.consumer.on_disconnected(0, 1, t.now);
    t.advance(Duration::from_millis(94));
    assert_eq!(t.actions(), []);
    t.advance(Duration::from_millis(12));
    assert_eq!(t.actions(), [Action::Connect { segment: 0, generation: 2, topic: TOPIC.into() }]);
    let busy = RegisterError::Server { error: ServerError::ConsumerBusy, message: "held".into() };
    t.consumer.on_subscribe_failed(0, 2, busy, t.now);
    assert!(!t.consumer.is_closed());
    t.advance(Duration::from_millis(189));
    assert_eq!(t.actions(), []);
    t.advance(Duration::from_millis(22));
    assert_eq!(t.actions(), [Action::Connect { segment: 0, generation: 3, topic: TOPIC.into() }]);
    let gone = RegisterError::Server { error: ServerError::TopicNotFound, message: "deleted".into() };
    t.consumer.on_subscribe_failed(0, 3, gone, t.now);
    assert!(t.consumer.is_closed());
    assert_eq!(t.actions(), [Action::Closed]);
}

/// Go `TestGrabConn_BrokerFrameDuringSubscribe`, the consumer's part: what the broker says of Failover's active
/// consumer goes to the application, even before the subscribe's answer, each time it comes. News for an earlier
/// subscription doesn't.
#[test]
fn passes_on_the_news_of_the_active_consumer() {
    let mut t = Test::new(ConsumerOptions { sub_type: SubType::Failover, ..options() });
    t.actions();
    t.consumer.on_active_consumer_change(0, 1, false);
    assert_eq!(t.actions(), [Action::ActiveConsumerChange { segment: 0, active: false }]);
    t.consumer.on_subscribed(0, 1, 7);
    t.actions();
    t.consumer.on_active_consumer_change(0, 1, true);
    t.consumer.on_active_consumer_change(0, 1, true);
    let news = Action::ActiveConsumerChange { segment: 0, active: true };
    assert_eq!(t.actions(), [news.clone(), news]);
    t.consumer.on_active_consumer_change(0, 0, false);
    assert_eq!(t.actions(), []);
}

/// A seek goes out as a request on the subscription, and ends with the broker's answer. Another one is refused
/// meanwhile.
#[test]
fn a_seek_asks_the_broker_and_ends_with_its_answer() {
    let mut t = Test::subscribed(options());
    assert_eq!(t.consumer.seek(SeekTo::Message(id(3)), t.now), Ok(()));
    let actions = t.actions();
    let [Action::Ask { segment: 0, generation: 1, ask: Ask::Seek(command) }] = &actions[..] else {
        panic!("not a seek: {actions:?}")
    };
    assert!(is(command, Type::SEEK));
    assert_eq!(t.consumer.seek(SeekTo::PublishTime(1), t.now), Err(SeekError::InProgress));
    t.consumer.on_answer(0, 1, Answer::Sought(Ok(())), t.now);
    assert!(t.actions().contains(&Action::Sought(Ok(()))));
}

/// An unsubscribe goes out as a request on the subscription. Once the broker removed the subscription, the application
/// hears it and the consumer closes; a refusal leaves the consumer as it was.
#[test]
fn an_unsubscribe_closes_the_consumer_once_the_broker_removed_the_subscription() {
    let mut t = Test::subscribed(options());
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    assert_eq!(t.actions(), [Action::Ask { segment: 0, generation: 1, ask: Ask::Unsubscribe }]);
    let refused = RegisterError::Server { error: ServerError::MetadataError, message: "other consumers".into() };
    t.consumer.on_answer(0, 1, Answer::Unsubscribed(Err(refused.clone())), t.now);
    assert_eq!(t.actions(), [Action::Unsubscribed(Err(UnsubscribeError::Failed(refused)))]);
    assert!(!t.consumer.is_closed());
    assert_eq!(t.consumer.unsubscribe(), Ok(()));
    t.actions();
    t.consumer.on_answer(0, 1, Answer::Unsubscribed(Ok(())), t.now);
    assert_eq!(t.actions(), [Action::Unsubscribed(Ok(())), Action::Closed]);
    assert!(t.consumer.is_closed());
    assert_eq!(t.consumer.unsubscribe(), Err(UnsubscribeError::Closed));
}

/// Java `ConsumerImplTest.testMessageEnqueuedAfterCloseIsDiscarded`, only on master: a message that comes once the
/// consumer is closing is dropped, and asks for no permit. The close completes with the broker's answer.
#[test]
fn a_message_that_comes_after_close_is_discarded() {
    let mut t = Test::subscribed(options());
    t.consumer.close();
    assert!(t.consumer.is_closed());
    assert_eq!(t.actions(), [Action::CloseConsumer { segment: 0, generation: 1 }]);
    for entry in 0..4 {
        t.deliver(1, entry);
    }
    assert!(t.consumer.next_message().is_none());
    t.consumer.on_closed(0, 1, t.now);
    assert_eq!(t.actions(), [Action::Closed]);
}

/// Its acks, negative acks and requests to deliver everything again go out on segment 0, as the segment consumer
/// sends them.
#[test]
fn acks_and_redeliveries_go_out_on_segment_0() {
    let mut t = Test::subscribed(options());
    for entry in 0..3 {
        t.deliver(1, entry);
        t.consumer.next_message().unwrap();
    }
    assert!(t.sent().iter().all(|command| is(command, Type::FLOW)));
    t.consumer.acknowledge(&id(0), t.now);
    t.consumer.acknowledge_cumulative(&id(1), t.now);
    t.consumer.negative_acknowledge(&id(2), t.now);
    let sent = t.sent();
    assert!(sent.len() == 2 && sent.iter().all(|command| is(command, Type::ACK)));
    assert!(t.consumer.poll_timeout().is_some());
    t.advance(Duration::from_secs(60));
    let sent = t.sent();
    assert!(is(&sent[0], Type::REDELIVER_UNACKNOWLEDGED_MESSAGES));
    t.consumer.redeliver_unacknowledged();
    assert!(t.sent().iter().any(|command| is(command, Type::REDELIVER_UNACKNOWLEDGED_MESSAGES)));
    t.consumer.on_reached_end_of_topic(0, 1);
}
