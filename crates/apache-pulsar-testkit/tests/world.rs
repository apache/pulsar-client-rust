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

//! The simulated cluster's own behavior, on raw frames: what the tests of the producer and the consumer rely on.

use std::time::{SystemTime, UNIX_EPOCH};

use apache_pulsar_protocol::frame::{FrameDecoder, encode_command, encode_payload_command};
use apache_pulsar_protocol::hash::KeyHash;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::command_ack::{AckType, ValidationError};
use apache_pulsar_protocol::proto::command_subscribe::{InitialPosition, SubType};
use apache_pulsar_protocol::proto::{
    BaseCommand, CommandAck, CommandCloseConsumer, CommandCloseProducer, CommandConnect, CommandConsumerStats,
    CommandFlow, CommandGetLastMessageId, CommandPartitionedTopicMetadata, CommandPing, CommandProducer,
    CommandRedeliverUnacknowledgedMessages, CommandScalableTopicSubscribe, CommandScalableTopicUnsubscribe,
    CommandSeek, CommandSend, CommandSubscribe, CommandUnsubscribe, CompressionType, IntRange, KeySharedMeta,
    KeySharedMode, MessageIdData, MessageMetadata, ScalableConsumerType, ServerError, SingleMessageMetadata,
};
use apache_pulsar_testkit::decode_all;
use apache_pulsar_testkit::scalable::World;
use buffa::{EnumValue, Message};
use bytes::{BufMut, Bytes, BytesMut};

const TOPIC: &str = "topic://acme/orders/events";
/// The only segment of [`TOPIC`], created with one.
const SEGMENT: &str = "segment://acme/orders/events/0000-ffff-0";
/// The ledger of [`SEGMENT`].
const LEDGER: u64 = 101;
const SUB: &str = "sub";

fn write(world: &mut World, conn: usize, command: &BaseCommand) {
    let mut buf = BytesMut::new();
    encode_command(command, &mut buf).unwrap();
    world.input(conn, &buf);
}

fn connected(world: &mut World) -> usize {
    let conn = world.connect();
    let connect = BaseCommand {
        r#type: Type::CONNECT.into(),
        connect: CommandConnect { client_version: "raw".into(), protocol_version: Some(21), ..Default::default() }
            .into(),
        ..Default::default()
    };
    write(world, conn, &connect);
    assert_eq!(decode_all(&world.output(conn))[0].r#type, EnumValue::Known(Type::CONNECTED));
    conn
}

fn register(world: &mut World, conn: usize, topic: &str, producer_id: u64) -> BaseCommand {
    let producer = BaseCommand {
        r#type: Type::PRODUCER.into(),
        producer: CommandProducer { topic: topic.into(), producer_id, request_id: producer_id, ..Default::default() }
            .into(),
        ..Default::default()
    };
    write(world, conn, &producer);
    decode_all(&world.output(conn)).remove(0)
}

/// Registers the producer named `p` on [`SEGMENT`] as `producer_id`, with `epoch`, and returns what the broker sent
/// since.
fn register_named(world: &mut World, conn: usize, producer_id: u64, epoch: u64) -> Vec<BaseCommand> {
    let producer = CommandProducer {
        topic: SEGMENT.into(),
        producer_id,
        request_id: 100 + producer_id,
        producer_name: Some("p".into()),
        epoch: Some(epoch),
        ..Default::default()
    };
    write(world, conn, &BaseCommand { r#type: Type::PRODUCER.into(), producer: producer.into(), ..Default::default() });
    decode_all(&world.output(conn))
}

/// Closes a producer, and returns what the broker sent since.
fn close_producer(world: &mut World, conn: usize, producer_id: u64) -> Vec<BaseCommand> {
    let close = CommandCloseProducer { producer_id, request_id: 200 + producer_id, ..Default::default() };
    let kind = Type::CLOSE_PRODUCER.into();
    write(world, conn, &BaseCommand { r#type: kind, close_producer: close.into(), ..Default::default() });
    decode_all(&world.output(conn))
}

/// A Shared subscription to [`SEGMENT`], at the default position.
fn shared(subscription: &str, consumer_id: u64) -> CommandSubscribe {
    CommandSubscribe {
        topic: SEGMENT.into(),
        subscription: subscription.into(),
        subType: SubType::Shared,
        consumer_id,
        request_id: 100 + consumer_id,
        ..Default::default()
    }
}

/// Sends a subscribe, and returns what the broker sent since.
fn subscribe(world: &mut World, conn: usize, subscribe: CommandSubscribe) -> Vec<BaseCommand> {
    let command = BaseCommand { r#type: Type::SUBSCRIBE.into(), subscribe: subscribe.into(), ..Default::default() };
    write(world, conn, &command);
    decode_all(&world.output(conn))
}

fn flow(world: &mut World, conn: usize, consumer_id: u64, permits: u32) {
    let flow = CommandFlow { consumer_id, messagePermits: permits, ..Default::default() };
    write(world, conn, &BaseCommand { r#type: Type::FLOW.into(), flow: flow.into(), ..Default::default() });
}

/// An individual ack of `ids`.
fn acks(consumer_id: u64, ids: Vec<MessageIdData>) -> CommandAck {
    CommandAck { consumer_id, message_id: ids, ..Default::default() }
}

fn ack(world: &mut World, conn: usize, ack: CommandAck) {
    write(world, conn, &BaseCommand { r#type: Type::ACK.into(), ack: ack.into(), ..Default::default() });
}

fn redeliver(world: &mut World, conn: usize, consumer_id: u64, ids: Vec<MessageIdData>) {
    redeliver_from(world, conn, consumer_id, ids, None);
}

/// A redelivery request that raises the consumer's epoch.
fn redeliver_from(world: &mut World, conn: usize, consumer_id: u64, ids: Vec<MessageIdData>, epoch: Option<u64>) {
    let redeliver = CommandRedeliverUnacknowledgedMessages {
        consumer_id,
        message_ids: ids,
        consumer_epoch: epoch,
        ..Default::default()
    };
    let command = BaseCommand {
        r#type: Type::REDELIVER_UNACKNOWLEDGED_MESSAGES.into(),
        redeliverUnacknowledgedMessages: redeliver.into(),
        ..Default::default()
    };
    write(world, conn, &command);
}

/// Closes a consumer, and returns what the broker sent since.
fn close(world: &mut World, conn: usize, consumer_id: u64) -> Vec<BaseCommand> {
    let close = CommandCloseConsumer { consumer_id, request_id: 200 + consumer_id, ..Default::default() };
    let command =
        BaseCommand { r#type: Type::CLOSE_CONSUMER.into(), close_consumer: close.into(), ..Default::default() };
    write(world, conn, &command);
    decode_all(&world.output(conn))
}

/// The id of an entry of [`SEGMENT`].
fn id(entry: u64) -> MessageIdData {
    MessageIdData { ledgerId: LEDGER, entryId: entry, ..Default::default() }
}

/// The id of a batch entry, with the bits of the indexes left unacked set.
fn indexes(entry: u64, ack_set: &[i64]) -> MessageIdData {
    MessageIdData { ack_set: ack_set.to_vec(), ..id(entry) }
}

/// An uncompressed batch of `values`, as a producer writes it.
fn batch(values: &[&str]) -> (MessageMetadata, Bytes) {
    let mut payload = BytesMut::new();
    for value in values {
        let single = SingleMessageMetadata { payload_size: value.len() as i32, ..Default::default() }.encode_to_vec();
        payload.put_u32(single.len() as u32);
        payload.put_slice(&single);
        payload.put_slice(value.as_bytes());
    }
    let metadata = MessageMetadata {
        producer_name: "other".into(),
        num_messages_in_batch: Some(values.len() as i32),
        ..Default::default()
    };
    (metadata, payload.freeze())
}

/// Stores a batch of `values` in [`SEGMENT`], and returns its entry id.
fn publish(world: &mut World, values: &[&str]) -> u64 {
    let (metadata, payload) = batch(values);
    world.publish_raw(TOPIC, 0, metadata, payload).1
}

/// A message's `(consumer id, entry id, redelivery count)`.
fn message(command: &BaseCommand) -> (u64, u64, u32) {
    assert_eq!(command.r#type, Type::MESSAGE, "not a message: {command:?}");
    let message = &command.message;
    (message.consumer_id, message.message_id.entryId, message.redelivery_count.unwrap_or(0))
}

/// The messages the broker sent on `conn`, as [`message`] shows them. Anything else fails.
fn delivered(world: &mut World, conn: usize) -> Vec<(u64, u64, u32)> {
    decode_all(&world.output(conn)).iter().map(message).collect()
}

fn types(commands: &[BaseCommand]) -> Vec<Type> {
    commands.iter().map(|c| c.r#type.as_known().unwrap()).collect()
}

#[test]
fn answers_pings_and_ignores_what_it_doesnt_simulate() {
    let mut world = World::default();
    let conn = connected(&mut world);
    write(
        &mut world,
        conn,
        &BaseCommand { r#type: Type::PING.into(), ping: CommandPing::default().into(), ..Default::default() },
    );
    assert_eq!(decode_all(&world.output(conn))[0].r#type, EnumValue::Known(Type::PONG));
    let stats = BaseCommand {
        r#type: Type::CONSUMER_STATS.into(),
        consumerStats: CommandConsumerStats::default().into(),
        ..Default::default()
    };
    write(&mut world, conn, &stats);
    assert!(world.output(conn).is_empty());
    assert_eq!(world.received(Type::CONSUMER_STATS).len(), 1);
}

#[test]
fn a_producer_on_an_unknown_segment_is_not_found() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    let answer = register(&mut world, conn, "segment://acme/orders/events/0000-ffff-9", 1);
    assert_eq!(answer.error.error, ServerError::TopicNotFound);
}

#[test]
fn a_send_for_an_unknown_producer_closes_the_connection() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    let send = BaseCommand {
        r#type: Type::SEND.into(),
        send: CommandSend { producer_id: 42, sequence_id: 0, ..Default::default() }.into(),
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_payload_command(&send, &MessageMetadata::default(), b"x", &mut buf).unwrap();
    world.input(conn, &buf);
    assert!(!world.is_open(conn));
    assert!(world.open_connections().is_empty());
}

/// A name has one producer on a segment, until it closes or its connection goes. Another of its name is refused, unless
/// it is the same one come back: of the same id, on the same connection, with a later epoch, where the connection lost
/// track of it. A connection that has it still answers for it, without its topic epoch.
#[test]
fn a_name_has_one_producer() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let (here, there) = (connected(&mut world), connected(&mut world));
    let busy = |world: &mut World, conn, id, epoch| {
        let answers = register_named(world, conn, id, epoch);
        assert_eq!((types(&answers), answers[0].error.error), (vec![Type::ERROR], ServerError::ProducerBusy));
    };
    let taken = |world: &mut World, conn, id, epoch| {
        let answers = register_named(world, conn, id, epoch);
        assert_eq!(types(&answers), [Type::PRODUCER_SUCCESS]);
        assert_eq!(world.producers(TOPIC, 0), ["p"]);
        answers[0].producer_success.clone()
    };
    taken(&mut world, here, 1, 0);
    busy(&mut world, here, 2, 9);
    busy(&mut world, there, 1, 9);
    let again = taken(&mut world, here, 1, 1);
    assert_eq!((again.producer_name.as_str(), again.last_sequence_id, again.topic_epoch), ("p", Some(-1), None));
    world.lose_producers(TOPIC, 0);
    assert_eq!(types(&decode_all(&world.output(here))), [Type::CLOSE_PRODUCER]);
    busy(&mut world, here, 1, 0);
    busy(&mut world, here, 2, 9);
    busy(&mut world, there, 1, 9);
    taken(&mut world, here, 1, 2);
    assert_eq!(types(&close_producer(&mut world, here, 1)), [Type::SUCCESS]);
    taken(&mut world, there, 1, 0);
    world.disconnected(there);
    taken(&mut world, here, 2, 0);
}

/// Registrations of producers fail or wait for their answer as told. While one waits, another of its id is refused, and
/// a close discards it.
#[test]
fn registrations_fail_or_wait_as_told() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    world.fail_producers.push_back(ServerError::MetadataError);
    world.hold_producers = true;
    let refused = register_named(&mut world, conn, 1, 0);
    assert_eq!((refused[0].error.request_id, refused[0].error.error), (101, ServerError::MetadataError));
    assert!(register_named(&mut world, conn, 1, 1).is_empty());
    assert_eq!(register_named(&mut world, conn, 1, 2)[0].error.error, ServerError::ServiceNotReady);
    assert_eq!(types(&close_producer(&mut world, conn, 1)), [Type::SUCCESS]);
    world.release_producers();
    assert!(world.output(conn).is_empty() && world.producers(TOPIC, 0).is_empty());
    let gone = connected(&mut world);
    assert!(register_named(&mut world, gone, 1, 0).is_empty());
    world.disconnected(gone);
    assert!(register_named(&mut world, conn, 2, 0).is_empty());
    world.hold_producers = false;
    world.release_producers();
    let answers = decode_all(&world.output(conn));
    assert_eq!((types(&answers), answers[0].producer_success.request_id), (vec![Type::PRODUCER_SUCCESS], 102));
    assert_eq!(world.producers(TOPIC, 0), ["p"]);
}

/// An entry that isn't a batch, as other clients send a lone message: its key and value are the entry's own.
#[test]
fn stores_plain_entries_too() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    let success = register(&mut world, conn, "segment://acme/orders/events/0000-ffff-0", 1);
    assert_eq!(success.producer_success.producer_name, "sim-1");
    let send = BaseCommand {
        r#type: Type::SEND.into(),
        send: CommandSend { producer_id: 1, sequence_id: 0, ..Default::default() }.into(),
        ..Default::default()
    };
    let metadata =
        MessageMetadata { producer_name: "sim-1".into(), partition_key: Some("k".into()), ..Default::default() };
    let mut buf = BytesMut::new();
    encode_payload_command(&send, &metadata, b"plain", &mut buf).unwrap();
    world.input(conn, &buf);
    let stored = world.stored_in(TOPIC, 0);
    assert_eq!((stored[0].key.as_deref(), &stored[0].value[..]), (Some("k"), &b"plain"[..]));
    assert!(stored[0].single.is_none());
    assert_eq!(&stored[0].payload[..], b"plain");
}

/// A new subscription starts after the last entry, by default, or at the first. One that exists stays where it is.
#[test]
fn a_subscription_starts_at_the_latest_or_the_earliest_entry() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    publish(&mut world, &["a"]);
    publish(&mut world, &["b"]);
    assert_eq!(types(&subscribe(&mut world, conn, shared("latest", 1))), [Type::SUCCESS]);
    let earliest = CommandSubscribe { initialPosition: Some(InitialPosition::Earliest), ..shared("earliest", 2) };
    assert_eq!(types(&subscribe(&mut world, conn, earliest)), [Type::SUCCESS]);
    assert_eq!((world.backlog(TOPIC, 0, "latest"), world.backlog(TOPIC, 0, "earliest")), (0, 2));
    publish(&mut world, &["c"]);
    assert_eq!((world.backlog(TOPIC, 0, "latest"), world.backlog(TOPIC, 0, "earliest")), (1, 3));
    flow(&mut world, conn, 1, 10);
    assert_eq!(delivered(&mut world, conn), [(1, 2, 0)]);
    flow(&mut world, conn, 2, 10);
    assert_eq!(delivered(&mut world, conn), [(2, 0, 0), (2, 1, 0), (2, 2, 0)]);
    // Joining from the earliest doesn't move a subscription back.
    let again = CommandSubscribe { initialPosition: Some(InitialPosition::Earliest), ..shared("latest", 3) };
    assert_eq!(types(&subscribe(&mut world, conn, again)), [Type::SUCCESS]);
    flow(&mut world, conn, 3, 10);
    assert!(world.output(conn).is_empty());
    assert_eq!((world.backlog(TOPIC, 0, "latest"), world.consumer_count(TOPIC, 0, "latest")), (1, 2));
}

/// Each entry goes to the next consumer with permits, round robin. One without permits is skipped until a flow
/// gives it some.
#[test]
fn dispatches_round_robin_to_the_consumers_with_permits() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, shared(SUB, 1));
    subscribe(&mut world, conn, shared(SUB, 2));
    for value in ["a", "b", "c", "d", "e"] {
        publish(&mut world, &[value]);
    }
    // Nobody has permits yet.
    assert!(world.output(conn).is_empty());
    flow(&mut world, conn, 1, 2);
    assert_eq!(delivered(&mut world, conn), [(1, 0, 0), (1, 1, 0)]);
    flow(&mut world, conn, 2, 5);
    assert_eq!(delivered(&mut world, conn), [(2, 2, 0), (2, 3, 0), (2, 4, 0)]);
    flow(&mut world, conn, 1, 5);
    for value in ["f", "g", "h", "i"] {
        publish(&mut world, &[value]);
    }
    assert_eq!(delivered(&mut world, conn), [(1, 5, 0), (2, 6, 0), (1, 7, 0), (2, 8, 0)]);
}

/// The consumers of the highest priority level, the lowest number, get the entries while they have permits.
#[test]
fn the_highest_priority_level_is_served_first() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, CommandSubscribe { priority_level: Some(1), ..shared(SUB, 1) });
    subscribe(&mut world, conn, shared(SUB, 2));
    subscribe(&mut world, conn, CommandSubscribe { priority_level: Some(0), ..shared(SUB, 3) });
    for consumer in 1..=3 {
        flow(&mut world, conn, consumer, 2);
    }
    for value in ["a", "b", "c", "d", "e"] {
        publish(&mut world, &[value]);
    }
    let to: Vec<u64> = delivered(&mut world, conn).iter().map(|&(consumer, ..)| consumer).collect();
    assert_eq!(to, [2, 3, 2, 3, 1]);
}

/// A batch costs its messages in permits, and a consumer with any permit gets a whole one: the broker gives each
/// consumer it picks at least one entry.
#[test]
fn a_batch_costs_its_messages_in_permits() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, shared(SUB, 1));
    flow(&mut world, conn, 1, 2);
    publish(&mut world, &["a", "b", "c"]);
    publish(&mut world, &["d"]);
    // The batch takes the consumer to -1.
    assert_eq!(delivered(&mut world, conn), [(1, 0, 0)]);
    flow(&mut world, conn, 1, 1);
    assert!(world.output(conn).is_empty());
    flow(&mut world, conn, 1, 1);
    assert_eq!(delivered(&mut world, conn), [(1, 1, 0)]);
    assert_eq!(world.backlog(TOPIC, 0, SUB), 4);
}

/// Acks are per message: a whole entry, or the batch indexes an `ack_set` clears. A batch with indexes acked goes
/// out again with the bitset of the ones left, in the layout of Java's `BitSet.toLongArray`, and costs only those.
#[test]
fn acks_whole_entries_and_batch_indexes() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, shared(SUB, 1));
    flow(&mut world, conn, 1, 68);
    publish(&mut world, &["a"]);
    publish(&mut world, &["x"; 66]);
    let first = decode_all(&world.output(conn));
    assert_eq!(first.iter().map(message).collect::<Vec<_>>(), [(1, 0, 0), (1, 1, 0)]);
    assert!(first[1].message.ack_set.is_empty());
    assert_eq!(world.backlog(TOPIC, 0, SUB), 67);
    ack(&mut world, conn, acks(1, vec![id(0)]));
    // Acking it again changes nothing, nor does acking indexes of it.
    ack(&mut world, conn, acks(1, vec![id(0), indexes(0, &[0])]));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 66);
    // Index 65 acked: bits 0 to 64 are left.
    ack(&mut world, conn, acks(1, vec![indexes(1, &[-1, 1])]));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 65);
    // The consumer has 1 permit left, and the batch costs it 65.
    redeliver(&mut world, conn, 1, vec![]);
    let again = decode_all(&world.output(conn));
    assert_eq!((message(&again[0]), &again[0].message.ack_set[..]), ((1, 1, 1), &[-1, 1][..]));
    flow(&mut world, conn, 1, 65);
    // The words an ack_set leaves out are zeros: index 64 is acked, and the last word goes.
    ack(&mut world, conn, acks(1, vec![indexes(1, &[-1])]));
    redeliver(&mut world, conn, 1, vec![]);
    let again = decode_all(&world.output(conn));
    assert_eq!((message(&again[0]), &again[0].message.ack_set[..]), ((1, 1, 2), &[-1][..]));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 64);
    ack(&mut world, conn, acks(1, vec![id(1)]));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 0);
    // Nothing is left to redeliver.
    redeliver(&mut world, conn, 1, vec![]);
    assert!(world.output(conn).is_empty());
}

/// As a 4.0 broker by default, one that doesn't keep track of the messages acked in a batch ignores an individual ack
/// of a part of it, takes a cumulative one as an ack of the entries before, and delivers the batch whole again.
#[test]
fn acks_whole_entries_alone_without_batch_index_acks() {
    let mut world = World::default();
    world.batch_index_acks = false;
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, exclusive(1));
    flow(&mut world, conn, 1, 20);
    publish(&mut world, &["a", "b"]);
    publish(&mut world, &["c", "d", "e"]);
    assert_eq!(delivered(&mut world, conn), [(1, 0, 0), (1, 1, 0)]);
    ack(&mut world, conn, acks(1, vec![indexes(0, &[0b10]), indexes(0, &[0b01])]));
    let cumulative = |entry: MessageIdData| CommandAck { ack_type: AckType::Cumulative, ..acks(1, vec![entry]) };
    ack(&mut world, conn, cumulative(indexes(0, &[0b10])));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 5);
    ack(&mut world, conn, cumulative(indexes(1, &[0b100])));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 3);
    redeliver(&mut world, conn, 1, vec![]);
    let again = decode_all(&world.output(conn));
    assert_eq!((again.len(), message(&again[0]), &again[0].message.ack_set[..]), (1, (1, 1, 0), &[][..]));
    ack(&mut world, conn, acks(1, vec![id(1)]));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 0);
}

/// A corrupt entry is acked whole, whatever its `ack_set` says: the client drops it. A cumulative ack is ignored, as
/// the broker does on a Shared subscription.
#[test]
fn a_corrupt_entry_is_acked_whole_and_a_cumulative_ack_ignored() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, shared(SUB, 1));
    flow(&mut world, conn, 1, 10);
    publish(&mut world, &["a", "b"]);
    assert_eq!(delivered(&mut world, conn), [(1, 0, 0)]);
    ack(&mut world, conn, CommandAck { ack_type: AckType::Cumulative, ..acks(1, vec![id(0)]) });
    assert_eq!(world.backlog(TOPIC, 0, SUB), 2);
    let corrupt = acks(1, vec![indexes(0, &[0b10])]);
    ack(&mut world, conn, CommandAck { validation_error: Some(ValidationError::DecompressionError), ..corrupt });
    assert_eq!(world.backlog(TOPIC, 0, SUB), 0);
}

/// A redeliver request sends the entries it names again, if pending on the consumer, or all of them without ids,
/// a redelivery more each, to the next consumers with permits.
#[test]
fn redelivers_on_request_with_a_count_more() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, shared(SUB, 1));
    flow(&mut world, conn, 1, 10);
    for value in ["a", "b", "c"] {
        publish(&mut world, &[value]);
    }
    let first = decode_all(&world.output(conn));
    assert_eq!(first.iter().map(message).collect::<Vec<_>>(), [(1, 0, 0), (1, 1, 0), (1, 2, 0)]);
    // No count until there is one, as the broker sends.
    assert!(first.iter().all(|m| m.message.redelivery_count.is_none()));
    // There is no entry 7.
    redeliver(&mut world, conn, 1, vec![id(1), id(7)]);
    assert_eq!(delivered(&mut world, conn), [(1, 1, 1)]);
    subscribe(&mut world, conn, shared(SUB, 2));
    flow(&mut world, conn, 2, 10);
    // Entry 0 is pending on consumer 1, not 2.
    redeliver(&mut world, conn, 2, vec![id(0)]);
    assert!(world.output(conn).is_empty());
    redeliver(&mut world, conn, 1, vec![]);
    assert_eq!(delivered(&mut world, conn), [(2, 0, 1), (1, 1, 2), (2, 2, 1)]);
    // Acks are the subscription's: consumer 1 acks what is now pending on 2.
    ack(&mut world, conn, acks(1, vec![id(0)]));
    redeliver(&mut world, conn, 2, vec![]);
    assert_eq!(delivered(&mut world, conn), [(1, 2, 2)]);
}

/// A consumer that closes, or whose connection drops, leaves what it had pending to the others. As in the broker,
/// that counts no redelivery, and a subscription forgets its counts once its last consumer goes; it keeps the
/// entries.
#[test]
fn a_consumer_that_goes_leaves_its_entries_to_the_others() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let (a, b) = (connected(&mut world), connected(&mut world));
    subscribe(&mut world, a, shared(SUB, 1));
    subscribe(&mut world, a, shared(SUB, 2));
    flow(&mut world, a, 1, 2);
    publish(&mut world, &["a"]);
    publish(&mut world, &["b"]);
    assert_eq!(delivered(&mut world, a), [(1, 0, 0), (1, 1, 0)]);
    flow(&mut world, a, 2, 2);
    let closed = close(&mut world, a, 1);
    assert_eq!(closed[0].success.request_id, 201);
    assert_eq!(closed[1..].iter().map(message).collect::<Vec<_>>(), [(2, 0, 0), (2, 1, 0)]);
    // Consumer 3 goes with the connection too: the entries skip it.
    subscribe(&mut world, a, shared(SUB, 3));
    flow(&mut world, a, 3, 5);
    subscribe(&mut world, b, shared(SUB, 4));
    flow(&mut world, b, 4, 5);
    world.disconnected(a);
    assert_eq!(delivered(&mut world, b), [(4, 0, 0), (4, 1, 0)]);
    assert_eq!(world.consumer_count(TOPIC, 0, SUB), 1);
    // Asked for again: one redelivery each.
    redeliver(&mut world, b, 4, vec![]);
    assert_eq!(delivered(&mut world, b), [(4, 0, 1), (4, 1, 1)]);
    assert_eq!(types(&close(&mut world, b, 4)), [Type::SUCCESS]);
    assert_eq!((world.consumer_count(TOPIC, 0, SUB), world.backlog(TOPIC, 0, SUB)), (0, 2));
    subscribe(&mut world, b, shared(SUB, 5));
    flow(&mut world, b, 5, 5);
    assert_eq!(delivered(&mut world, b), [(5, 0, 0), (5, 1, 0)]);
}

/// A subscription that acked everything of a terminated segment tells each of its consumers, once, that the topic
/// ended, the ones that join later too.
#[test]
fn the_end_of_topic_comes_once_everything_is_acked() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, shared(SUB, 1));
    flow(&mut world, conn, 1, 10);
    publish(&mut world, &["a"]);
    assert_eq!(delivered(&mut world, conn), [(1, 0, 0)]);
    // One with nothing to ack hears it at once.
    subscribe(&mut world, conn, shared("idle", 2));
    world.terminate(TOPIC, 0);
    let ended = decode_all(&world.output(conn));
    assert_eq!((types(&ended), ended[0].reachedEndOfTopic.consumer_id), (vec![Type::REACHED_END_OF_TOPIC], 2));
    ack(&mut world, conn, acks(1, vec![id(0)]));
    let ended = decode_all(&world.output(conn));
    assert_eq!((types(&ended), ended[0].reachedEndOfTopic.consumer_id), (vec![Type::REACHED_END_OF_TOPIC], 1));
    flow(&mut world, conn, 1, 10);
    assert!(world.output(conn).is_empty());
    // One that joins hears it after its subscribe succeeds.
    let joined = subscribe(&mut world, conn, shared(SUB, 3));
    assert_eq!(types(&joined), [Type::SUCCESS, Type::REACHED_END_OF_TOPIC]);
    assert_eq!(joined[1].reachedEndOfTopic.consumer_id, 3);
    // A new subscription after the last entry has nothing to ack.
    assert_eq!(types(&subscribe(&mut world, conn, shared("late", 4))), [Type::SUCCESS, Type::REACHED_END_OF_TOPIC]);
    assert_eq!(world.backlog(TOPIC, 0, "late"), 0);
    // One from the earliest drains the segment first.
    let early = CommandSubscribe { initialPosition: Some(InitialPosition::Earliest), ..shared("early", 5) };
    assert_eq!(types(&subscribe(&mut world, conn, early)), [Type::SUCCESS]);
    flow(&mut world, conn, 5, 10);
    assert_eq!(delivered(&mut world, conn), [(5, 0, 0)]);
    ack(&mut world, conn, acks(5, vec![id(0)]));
    assert_eq!(types(&decode_all(&world.output(conn))), [Type::REACHED_END_OF_TOPIC]);
}

/// Subscribes fail on an unknown segment, for a type the world doesn't simulate, or as told, and wait for their answer
/// while held. Commands for a consumer the broker doesn't have are ignored, and closing one succeeds.
#[test]
fn subscribes_fail_or_wait_as_told() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    world.create_legacy_topic("persistent://acme/orders/legacy", 0);
    let conn = connected(&mut world);
    let unknown = CommandSubscribe { topic: "segment://acme/orders/events/0000-ffff-9".into(), ..shared(SUB, 1) };
    assert_eq!(subscribe(&mut world, conn, unknown)[0].error.error, ServerError::TopicNotFound);
    world.fail_subscribes.push_back(ServerError::ServiceNotReady);
    let refused = subscribe(&mut world, conn, shared(SUB, 1));
    assert_eq!((refused[0].error.request_id, refused[0].error.error), (101, ServerError::ServiceNotReady));
    assert_eq!(world.consumer_count(TOPIC, 0, SUB), 0);
    publish(&mut world, &["a"]);
    flow(&mut world, conn, 1, 10);
    ack(&mut world, conn, acks(1, vec![id(0)]));
    redeliver(&mut world, conn, 1, vec![]);
    assert!(world.output(conn).is_empty());
    assert_eq!(types(&close(&mut world, conn, 1)), [Type::SUCCESS]);
    // A legacy segment goes by the topic's own name.
    let legacy = CommandSubscribe { topic: "persistent://acme/orders/legacy".into(), ..shared(SUB, 1) };
    assert_eq!(types(&subscribe(&mut world, conn, legacy)), [Type::SUCCESS]);

    world.hold_subscribes = true;
    assert!(subscribe(&mut world, conn, shared(SUB, 2)).is_empty());
    assert!(subscribe(&mut world, conn, shared(SUB, 3)).is_empty());
    // Closed before the broker created it: discarded, its subscribe never answered.
    assert_eq!(types(&close(&mut world, conn, 3)), [Type::SUCCESS]);
    let gone = connected(&mut world);
    assert!(subscribe(&mut world, gone, shared(SUB, 4)).is_empty());
    world.disconnected(gone);
    assert_eq!(world.consumer_count(TOPIC, 0, SUB), 0);
    world.hold_subscribes = false;
    world.release_subscribes();
    let answers = decode_all(&world.output(conn));
    assert_eq!((types(&answers), answers[0].success.request_id), (vec![Type::SUCCESS], 102));
    assert_eq!(world.consumer_count(TOPIC, 0, SUB), 1);
}

/// An entry another client produced goes to consumers as it came. The world doesn't decompress: a compressed entry
/// shows no first message.
#[test]
fn publish_raw_dispatches_an_entry_as_it_came() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, shared(SUB, 1));
    flow(&mut world, conn, 1, 10);
    let metadata = MessageMetadata {
        producer_name: "other".into(),
        sequence_id: 7,
        compression: Some(CompressionType::LZ4),
        uncompressed_size: Some(64),
        num_messages_in_batch: Some(2),
        ..Default::default()
    };
    let payload = Bytes::from_static(b"\x04\x22\x4d\x18 not really lz4");
    assert_eq!(world.publish_raw(TOPIC, 0, metadata.clone(), payload.clone()), (LEDGER, 0));
    let stored = &world.stored_in(TOPIC, 0)[0];
    assert!(stored.key.is_none() && stored.value.is_empty() && stored.single.is_none());
    assert_eq!((&stored.producer_name[..], stored.sequence_id, &stored.payload), ("other", 7, &payload));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 2);
    let mut out = BytesMut::from(&world.output(conn)[..]);
    let frame = FrameDecoder::default().decode(&mut out).unwrap().unwrap();
    assert!(out.is_empty());
    assert_eq!(message(&BaseCommand::decode_from_slice(&frame.command).unwrap()), (1, 0, 0));
    let section = frame.payload.unwrap();
    assert_eq!(section.checksum_valid, Some(true));
    assert_eq!(MessageMetadata::decode_from_slice(&section.metadata).unwrap(), metadata);
    assert_eq!(section.payload, payload);
}

/// What a producer sends goes to the consumers once stored, after its receipt.
#[test]
fn a_producers_entries_reach_the_consumers() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    register(&mut world, conn, SEGMENT, 1);
    subscribe(&mut world, conn, shared(SUB, 1));
    flow(&mut world, conn, 1, 10);
    let send = BaseCommand {
        r#type: Type::SEND.into(),
        send: CommandSend { producer_id: 1, sequence_id: 0, ..Default::default() }.into(),
        ..Default::default()
    };
    let (metadata, payload) = batch(&["hello"]);
    let mut buf = BytesMut::new();
    encode_payload_command(&send, &metadata, &payload, &mut buf).unwrap();
    world.input(conn, &buf);
    assert_eq!(types(&decode_all(&world.output(conn))), [Type::SEND_RECEIPT, Type::MESSAGE]);
    let stored = &world.stored_in(TOPIC, 0)[0];
    assert_eq!((&stored.value[..], &stored.payload), (&b"hello"[..], &payload));
}

fn exclusive(consumer_id: u64) -> CommandSubscribe {
    CommandSubscribe { subType: SubType::Exclusive, ..shared(SUB, consumer_id) }
}

/// A Key_Shared subscription by entry bucket, named `name`, declaring `ranges`.
fn by_bucket(name: &str, consumer_id: u64, ranges: &[(i32, i32)]) -> CommandSubscribe {
    let ranges = ranges.iter().map(|&(start, end)| IntRange { start, end, ..Default::default() }).collect();
    let meta = KeySharedMeta {
        keySharedMode: KeySharedMode::STICKY,
        hashRanges: ranges,
        entryBucketDispatch: Some(true),
        ..Default::default()
    };
    CommandSubscribe {
        subType: SubType::Key_Shared,
        consumer_name: Some(name.into()),
        keySharedMeta: meta.into(),
        ..shared(SUB, consumer_id)
    }
}

const FOUR: [(i32, i32); 4] = [(0, 0x3fff), (0x4000, 0x7fff), (0x8000, 0xbfff), (0xc000, 0xffff)];

/// Stores a one-message entry in [`SEGMENT`] stamped with `hash`, or with `key` and no stamp.
fn publish_stamped(world: &mut World, hash: Option<u32>, key: Option<&str>) -> u64 {
    let metadata = MessageMetadata {
        producer_name: "other".into(),
        entry_hash_min: hash,
        entry_hash_max: hash,
        partition_key: key.map(str::to_string),
        ..Default::default()
    };
    world.publish_raw(TOPIC, 0, metadata, Bytes::from_static(b"v")).1
}

#[test]
fn an_exclusive_subscription_has_one_consumer_and_takes_cumulative_acks() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    assert_eq!(types(&subscribe(&mut world, conn, exclusive(1))), [Type::SUCCESS]);
    assert_eq!(subscribe(&mut world, conn, exclusive(2))[0].error.error, ServerError::ConsumerBusy);
    assert_eq!(subscribe(&mut world, conn, shared(SUB, 3))[0].error.error, ServerError::ConsumerBusy);
    flow(&mut world, conn, 1, 10);
    publish(&mut world, &["a"]);
    publish(&mut world, &["b"]);
    publish(&mut world, &["c", "d", "e"]);
    assert_eq!(delivered(&mut world, conn), [(1, 0, 0), (1, 1, 0), (1, 2, 0)]);
    let cumulative = |entry: MessageIdData| CommandAck { ack_type: AckType::Cumulative, ..acks(1, vec![entry]) };
    ack(&mut world, conn, cumulative(id(1)));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 3);
    // Inside a batch: the indexes the ack set keeps stay.
    ack(&mut world, conn, cumulative(indexes(2, &[0b110])));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 2);
    // Another ledger's position, the one before the ledger's first entry, or another consumer's ack, does nothing.
    ack(&mut world, conn, cumulative(MessageIdData { ledgerId: 7, ..id(2) }));
    ack(&mut world, conn, cumulative(id(u64::MAX)));
    ack(&mut world, conn, CommandAck { consumer_id: 9, ..cumulative(id(2)) });
    assert_eq!(world.backlog(TOPIC, 0, SUB), 2);
    ack(&mut world, conn, cumulative(id(2)));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 0);
    // Once its consumer is gone, the subscription takes another type.
    assert_eq!(types(&close(&mut world, conn, 1)), [Type::SUCCESS]);
    assert_eq!(types(&subscribe(&mut world, conn, shared(SUB, 4))), [Type::SUCCESS]);
}

#[test]
fn a_key_shared_subscription_takes_consumers_declaring_the_same_buckets() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    let refused = |world: &mut World, command| subscribe(world, conn, command)[0].error.error;
    // Ranges that don't tile the ring.
    assert_eq!(
        refused(&mut world, by_bucket("a", 1, &[(0, 0x7fff), (0x8001, 0xffff)])),
        ServerError::ConsumerAssignError
    );
    assert_eq!(refused(&mut world, by_bucket("a", 1, &[(0, 0x7fff)])), ServerError::ConsumerAssignError);
    assert_eq!(types(&subscribe(&mut world, conn, by_bucket("a", 1, &FOUR))), [Type::SUCCESS]);
    // Others must declare the same buckets, and be Key_Shared by bucket.
    assert_eq!(refused(&mut world, by_bucket("b", 2, &[(0, 0xffff)])), ServerError::ConsumerAssignError);
    assert_eq!(refused(&mut world, exclusive(2)), ServerError::ConsumerBusy);
    let by_key = CommandSubscribe { keySharedMeta: KeySharedMeta::default().into(), ..by_bucket("b", 2, &FOUR) };
    assert_eq!(refused(&mut world, by_key), ServerError::ConsumerBusy);
    assert_eq!(types(&subscribe(&mut world, conn, by_bucket("b", 2, &FOUR))), [Type::SUCCESS]);
}

/// The buckets go to the consumers by name: with two of four buckets each, `a` owns 0 and 1, `b` 2 and 3. An entry
/// goes by its stamp, else its key's bucket hash, else to bucket 0.
#[test]
fn a_key_shared_subscription_dispatches_by_bucket() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, by_bucket("b", 1, &FOUR));
    subscribe(&mut world, conn, by_bucket("a", 2, &FOUR));
    flow(&mut world, conn, 1, 10);
    flow(&mut world, conn, 2, 10);
    publish_stamped(&mut world, Some(0x0001), None);
    publish_stamped(&mut world, Some(0xc000), None);
    publish_stamped(&mut world, None, None);
    let key = (0..).map(|i| format!("k{i}")).find(|k| KeyHash::of(k.as_bytes()).bucket_hash() >= 0x8000).unwrap();
    publish_stamped(&mut world, None, Some(&key));
    assert_eq!(delivered(&mut world, conn), [(2, 0, 0), (1, 1, 0), (2, 2, 0), (1, 3, 0)]);
}

/// When consumers join, the buckets that move wait until the consumers that had them acknowledge what they hold of
/// them, and the entries after a held one in its bucket wait with it. A bucket with no consumer, or whose owner has no
/// permits, waits too; the other buckets flow.
#[test]
fn a_bucket_that_moves_waits_for_its_entries_in_flight() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, by_bucket("a", 1, &FOUR));
    close(&mut world, conn, 1);
    // No consumer: the entry waits.
    publish_stamped(&mut world, Some(0x4000), None);
    subscribe(&mut world, conn, by_bucket("a", 2, &FOUR));
    flow(&mut world, conn, 2, 10);
    assert_eq!(delivered(&mut world, conn), [(2, 0, 0)]);
    // With three consumers, `a` keeps bucket 0, `b` takes 1, and `c` 2 and 3. Bucket 1 is in flight on `a`.
    subscribe(&mut world, conn, by_bucket("b", 3, &FOUR));
    subscribe(&mut world, conn, by_bucket("c", 4, &FOUR));
    flow(&mut world, conn, 3, 10);
    publish_stamped(&mut world, Some(0x4001), None);
    publish_stamped(&mut world, Some(0x8000), None);
    publish_stamped(&mut world, Some(0x4002), None);
    // `c` has no permits yet: bucket 2 waits; bucket 1 waits for `a`'s ack.
    assert!(delivered(&mut world, conn).is_empty());
    ack(&mut world, conn, acks(2, vec![id(0)]));
    assert_eq!(delivered(&mut world, conn), [(3, 1, 0), (3, 3, 0)]);
    flow(&mut world, conn, 4, 10);
    assert_eq!(delivered(&mut world, conn), [(4, 2, 0)]);
}

/// A rewind closes the subscription's consumers and makes everything unacknowledged again; the segment's other
/// subscriptions keep theirs.
#[test]
fn a_rewind_delivers_everything_again() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, exclusive(1));
    subscribe(&mut world, conn, shared("other", 2));
    flow(&mut world, conn, 1, 10);
    publish(&mut world, &["a"]);
    publish(&mut world, &["b"]);
    assert_eq!(delivered(&mut world, conn), [(1, 0, 0), (1, 1, 0)]);
    ack(&mut world, conn, CommandAck { ack_type: AckType::Cumulative, ..acks(1, vec![id(1)]) });
    world.rewind(TOPIC, 0, SUB);
    let closed = decode_all(&world.output(conn));
    assert_eq!((types(&closed), closed[0].close_consumer.consumer_id), (vec![Type::CLOSE_CONSUMER], 1));
    assert_eq!((world.backlog(TOPIC, 0, SUB), world.consumer_count(TOPIC, 0, "other")), (2, 1));
    subscribe(&mut world, conn, exclusive(3));
    flow(&mut world, conn, 3, 10);
    assert_eq!(delivered(&mut world, conn), [(3, 0, 0), (3, 1, 0)]);
}

/// Sends a seek, and returns what the broker sent since.
fn seek(world: &mut World, conn: usize, consumer_id: u64, id: MessageIdData) -> Vec<BaseCommand> {
    let seek = CommandSeek { consumer_id, request_id: 300 + consumer_id, message_id: id.into(), ..Default::default() };
    write(world, conn, &BaseCommand { r#type: Type::SEEK.into(), seek: seek.into(), ..Default::default() });
    decode_all(&world.output(conn))
}

/// A seek closes the consumer, then answers. The subscription starts again at the entry named, and within a batch at the
/// message named, if the broker keeps track of the messages acknowledged in one.
#[test]
fn a_seek_starts_a_subscription_again_at_an_entry() {
    for batch_index_acks in [true, false] {
        let mut world = World::default();
        world.batch_index_acks = batch_index_acks;
        world.create_topic(TOPIC, 1);
        let conn = connected(&mut world);
        subscribe(&mut world, conn, shared(SUB, 1));
        flow(&mut world, conn, 1, 10);
        publish(&mut world, &["a"]);
        publish(&mut world, &["b", "c", "d"]);
        publish(&mut world, &["e"]);
        assert_eq!(delivered(&mut world, conn), [(1, 0, 0), (1, 1, 0), (1, 2, 0)]);
        ack(&mut world, conn, acks(1, vec![id(0), id(1), id(2)]));
        let answer = seek(&mut world, conn, 1, indexes(1, &[0b100]));
        assert_eq!(types(&answer), [Type::CLOSE_CONSUMER, Type::SUCCESS]);
        assert_eq!((answer[0].close_consumer.consumer_id, answer[1].success.request_id), (1, 301));
        let (in_batch, ack_set) = if batch_index_acks { (1, vec![0b100]) } else { (3, vec![]) };
        assert_eq!(world.backlog(TOPIC, 0, SUB), in_batch + 1);
        subscribe(&mut world, conn, shared(SUB, 2));
        flow(&mut world, conn, 2, 10);
        let again = decode_all(&world.output(conn));
        assert_eq!(again.iter().map(message).collect::<Vec<_>>(), [(2, 1, 0), (2, 2, 0)]);
        assert_eq!(again[0].message.ack_set, ack_set);
    }
}

/// A seek the broker fails moves nothing: the consumer stays, and the next seek moves the subscription.
#[test]
fn a_failed_seek_moves_nothing() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, shared(SUB, 1));
    world.fail_seeks.push_back(ServerError::UnknownError);
    let refused = seek(&mut world, conn, 1, id(0));
    assert_eq!((types(&refused), refused[0].error.error), (vec![Type::ERROR], ServerError::UnknownError));
    assert_eq!(world.consumer_count(TOPIC, 0, SUB), 1);
    let moved = seek(&mut world, conn, 1, id(0));
    assert_eq!(types(&moved), [Type::CLOSE_CONSUMER, Type::SUCCESS]);
}

/// The broker refuses a seek or an unsubscribe of a consumer that the connection doesn't have.
#[test]
fn an_unknown_consumer_neither_seeks_nor_unsubscribes() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    let refused = seek(&mut world, conn, 1, id(0));
    assert_eq!((types(&refused), refused[0].error.error), (vec![Type::ERROR], ServerError::MetadataError));
    assert_eq!(refused[0].error.request_id, 301);
    let unsubscribe = CommandUnsubscribe { consumer_id: 1, request_id: 401, ..Default::default() };
    let unsubscribe =
        BaseCommand { r#type: Type::UNSUBSCRIBE.into(), unsubscribe: unsubscribe.into(), ..Default::default() };
    write(&mut world, conn, &unsubscribe);
    let refused = decode_all(&world.output(conn));
    assert_eq!((types(&refused), refused[0].error.error), (vec![Type::ERROR], ServerError::MetadataError));
    assert_eq!(refused[0].error.request_id, 401);
}

/// A reader's subscription to [`SEGMENT`], from `start` on.
fn reader(subscription: &str, consumer_id: u64, start: MessageIdData) -> CommandSubscribe {
    CommandSubscribe {
        subType: SubType::Exclusive,
        durable: Some(false),
        start_message_id: start.into(),
        ..shared(subscription, consumer_id)
    }
}

const EARLIEST: u64 = u64::MAX;
const LATEST: u64 = i64::MAX as u64;

/// The ledger and the entry of the topic's last message id and of the subscription's mark-delete position, as the
/// broker tells them to a consumer.
fn positions(world: &mut World, conn: usize, consumer_id: u64) -> [(u64, u64); 2] {
    let get = CommandGetLastMessageId { consumer_id, request_id: 500, ..Default::default() };
    let get =
        BaseCommand { r#type: Type::GET_LAST_MESSAGE_ID.into(), getLastMessageId: get.into(), ..Default::default() };
    write(world, conn, &get);
    let answer = decode_all(&world.output(conn)).remove(0);
    assert_eq!(answer.r#type, Type::GET_LAST_MESSAGE_ID_RESPONSE, "{answer:?}");
    let answer = &answer.getLastMessageIdResponse;
    [&answer.last_message_id, &answer.consumer_mark_delete_position].map(|id| (id.ledgerId, id.entryId))
}

/// A reader's subscription starts at the entry it names, and goes with its consumer. No consumer of the other kind can
/// have its name meanwhile, whichever came first.
#[test]
fn a_readers_subscription_lasts_as_long_as_its_consumer() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    for _ in 0..3 {
        publish(&mut world, &["a"]);
    }
    let everywhere = |id| MessageIdData { ledgerId: id, entryId: id, ..Default::default() };
    let refused = |answer: Vec<BaseCommand>| {
        assert_eq!((types(&answer), answer[0].error.error), (vec![Type::ERROR], ServerError::NotAllowedError));
    };
    // The entry after the last one is the next to come.
    for (start, backlog) in [(everywhere(EARLIEST), 3), (id(1), 2), (id(3), 0), (everywhere(LATEST), 0)] {
        assert_eq!(types(&subscribe(&mut world, conn, reader(SUB, 1, start))), [Type::SUCCESS]);
        assert_eq!(world.backlog(TOPIC, 0, SUB), backlog);
        refused(subscribe(&mut world, conn, shared(SUB, 2)));
        close(&mut world, conn, 1);
    }
    assert_eq!(types(&subscribe(&mut world, conn, shared(SUB, 2))), [Type::SUCCESS]);
    close(&mut world, conn, 2);
    refused(subscribe(&mut world, conn, reader(SUB, 1, id(0))));
}

/// The broker tells where a subscription is with the topic's last message id. The place that a seek moves a reader's to
/// stays there for it, wherever it asks to start as it comes back, until the segment is unloaded.
#[test]
fn a_readers_subscription_waits_for_it_after_a_seek() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    for _ in 0..3 {
        publish(&mut world, &["a"]);
    }
    subscribe(&mut world, conn, reader(SUB, 1, id(2)));
    assert_eq!(positions(&mut world, conn, 1), [(LEDGER, 2), (LEDGER, 1)]);
    ack(&mut world, conn, acks(1, vec![id(2)]));
    assert_eq!(positions(&mut world, conn, 1), [(LEDGER, 2), (LEDGER, 2)]);
    for (unloaded, mark_delete) in [(false, 0), (true, 1)] {
        assert_eq!(types(&seek(&mut world, conn, 1, id(1))), [Type::CLOSE_CONSUMER, Type::SUCCESS]);
        if unloaded {
            world.unload(TOPIC, 0);
        }
        assert_eq!(types(&subscribe(&mut world, conn, reader(SUB, 1, id(2)))), [Type::SUCCESS]);
        assert_eq!(positions(&mut world, conn, 1)[1], (LEDGER, mark_delete), "unloaded: {unloaded}");
    }
}

/// A subscribe with a rollback duration starts at the first entry published since, or at the end if there is none. The
/// broker counts back at each one, over the place that a seek gave the subscription.
#[test]
fn a_readers_subscription_goes_back_as_far_as_each_subscribe_says() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    for hours in [5, 3, 1] {
        let metadata = MessageMetadata { publish_time: now - hours * 3_600_000, ..Default::default() };
        world.publish_raw(TOPIC, 0, metadata, "a".into());
    }
    let back = |seconds| {
        let earliest = MessageIdData { ledgerId: EARLIEST, entryId: EARLIEST, ..Default::default() };
        CommandSubscribe { start_message_rollback_duration_sec: Some(seconds), ..reader(SUB, 1, earliest) }
    };
    for (seconds, backlog) in [(6 * 3600, 3), (4 * 3600, 2), (2 * 3600, 1), (60, 0), (0, 3), (u64::MAX, 3)] {
        assert_eq!(types(&subscribe(&mut world, conn, back(seconds))), [Type::SUCCESS]);
        assert_eq!(world.backlog(TOPIC, 0, SUB), backlog, "{seconds} s back");
        close(&mut world, conn, 1);
    }
    subscribe(&mut world, conn, back(2 * 3600));
    assert_eq!(types(&seek(&mut world, conn, 1, id(0))), [Type::CLOSE_CONSUMER, Type::SUCCESS]);
    assert_eq!(world.backlog(TOPIC, 0, SUB), 3);
    subscribe(&mut world, conn, back(2 * 3600));
    assert_eq!(world.backlog(TOPIC, 0, SUB), 1);
}

/// A non-persistent topic keeps no message: each entry goes, with the id 0:0, to the consumers that have permits as it
/// comes. A seek moves nothing there, and closes no consumer, and there is no last message id.
#[test]
fn a_non_persistent_topic_gives_each_entry_as_it_comes() {
    const TOPIC: &str = "non-persistent://acme/orders/clicks";
    let mut world = World::default();
    world.create_legacy_topic(TOPIC, 0);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, CommandSubscribe { topic: TOPIC.into(), ..reader(SUB, 1, id(0)) });
    let publish = |world: &mut World| world.publish_raw(TOPIC, 0, MessageMetadata::default(), "a".into());
    publish(&mut world);
    flow(&mut world, conn, 1, 2);
    assert!(world.output(conn).is_empty(), "it came before the permits");
    for _ in 0..2 {
        publish(&mut world);
        let message = decode_all(&world.output(conn)).remove(0).message;
        assert_eq!((message.message_id.ledgerId, message.message_id.entryId), (0, 0));
    }
    assert_eq!(types(&seek(&mut world, conn, 1, id(0))), [Type::SUCCESS]);
    let get = CommandGetLastMessageId { consumer_id: 1, request_id: 500, ..Default::default() };
    let get =
        BaseCommand { r#type: Type::GET_LAST_MESSAGE_ID.into(), getLastMessageId: get.into(), ..Default::default() };
    write(&mut world, conn, &get);
    let refused = decode_all(&world.output(conn));
    assert_eq!((types(&refused), refused[0].error.error), (vec![Type::ERROR], ServerError::UnknownError));
}

fn failover(name: &str, consumer_id: u64, priority: i32) -> CommandSubscribe {
    CommandSubscribe {
        subType: SubType::Failover,
        consumer_name: Some(name.into()),
        priority_level: Some(priority),
        ..shared(SUB, consumer_id)
    }
}

/// What a Failover subscription told its consumers, in order: `(consumer id, whether it is the active one)`.
fn notices(commands: &[BaseCommand]) -> Vec<(u64, bool)> {
    let notices = commands.iter().filter(|c| c.r#type == EnumValue::Known(Type::ACTIVE_CONSUMER_CHANGE));
    notices.map(|c| (c.active_consumer_change.consumer_id, c.active_consumer_change.is_active == Some(true))).collect()
}

/// A Failover subscription feeds its active consumer alone. A consumer that joins without changing it hears so before
/// the answer to its subscribe; a change, every consumer hears after it, and the new active consumer gets everything
/// not acknowledged, what the one before had in flight included. The active consumer acknowledges cumulatively.
#[test]
fn a_failover_subscription_feeds_its_active_consumer() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    let answer = subscribe(&mut world, conn, failover("b", 1, 1));
    assert_eq!(
        (types(&answer), notices(&answer)),
        (vec![Type::SUCCESS, Type::ACTIVE_CONSUMER_CHANGE], vec![(1, true)])
    );
    flow(&mut world, conn, 1, 10);
    for value in ["a", "b", "c"] {
        publish(&mut world, &[value]);
    }
    assert_eq!(delivered(&mut world, conn), [(1, 0, 0), (1, 1, 0), (1, 2, 0)]);
    ack(&mut world, conn, CommandAck { ack_type: AckType::Cumulative, ..acks(1, vec![id(0)]) });
    assert_eq!(world.backlog(TOPIC, 0, SUB), 2);
    // One of a higher level takes over.
    let answer = subscribe(&mut world, conn, failover("a", 2, 0));
    assert_eq!((types(&answer)[0], notices(&answer)), (Type::SUCCESS, vec![(1, false), (2, true)]));
    flow(&mut world, conn, 2, 10);
    assert_eq!(delivered(&mut world, conn), [(2, 1, 0), (2, 2, 0)]);
    // One of a lower level changes nothing.
    let answer = subscribe(&mut world, conn, failover("c", 3, 2));
    assert_eq!(
        (types(&answer), notices(&answer)),
        (vec![Type::ACTIVE_CONSUMER_CHANGE, Type::SUCCESS], vec![(3, false)])
    );
    ack(&mut world, conn, CommandAck { ack_type: AckType::Cumulative, ..acks(2, vec![id(2)]) });
    assert_eq!(world.backlog(TOPIC, 0, SUB), 0);
    // When the active one goes, the next takes over; the last one goes without a word, and the next to come is active.
    assert_eq!(notices(&close(&mut world, conn, 2)), [(1, true), (3, false)]);
    assert_eq!(notices(&close(&mut world, conn, 1)), [(3, true)]);
    assert_eq!(types(&close(&mut world, conn, 3)), [Type::SUCCESS]);
    assert_eq!(notices(&subscribe(&mut world, conn, failover("d", 4, 5))), [(4, true)]);
}

/// A seek closes a Failover subscription's active consumer alone, and nobody takes its place. When it comes back, even
/// with the id it had, as Java's does, every consumer hears that it is the active one.
#[test]
fn a_seek_leaves_a_failover_subscription_without_an_active_consumer() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, failover("a", 1, 0));
    subscribe(&mut world, conn, failover("b", 2, 1));
    let answer = seek(&mut world, conn, 2, id(0));
    assert_eq!(types(&answer), [Type::CLOSE_CONSUMER, Type::SUCCESS]);
    assert_eq!(answer[0].close_consumer.consumer_id, 1);
    assert_eq!(notices(&subscribe(&mut world, conn, failover("a", 1, 0))), [(2, false), (1, true)]);
}

/// A sticky consumer's own ranges are checked as the broker checks them: at least one, none empty, none sharing a
/// hash. A `Key_Shared` subscribe without metadata is auto-split, in order.
#[test]
fn a_key_shared_consumer_by_key_declares_its_mode() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    let sticky = |consumer_id, ranges: &[(i32, i32)]| {
        let ranges = ranges.iter().map(|&(start, end)| IntRange { start, end, ..Default::default() }).collect();
        let meta = KeySharedMeta { keySharedMode: KeySharedMode::STICKY, hashRanges: ranges, ..Default::default() };
        CommandSubscribe { subType: SubType::Key_Shared, keySharedMeta: meta.into(), ..shared(SUB, consumer_id) }
    };
    for ranges in [&[][..], &[(5, 4)], &[(0, 10), (10, 20)]] {
        assert_eq!(subscribe(&mut world, conn, sticky(1, ranges))[0].error.error, ServerError::ConsumerAssignError);
    }
    let auto_split = CommandSubscribe { subType: SubType::Key_Shared, ..shared(SUB, 1) };
    assert_eq!(types(&subscribe(&mut world, conn, auto_split.clone())), [Type::SUCCESS]);
    assert_eq!(subscribe(&mut world, conn, sticky(2, &[(0, 0xffff)]))[0].error.error, ServerError::ConsumerBusy);
    let meta = KeySharedMeta {
        keySharedMode: KeySharedMode::AUTO_SPLIT,
        allowOutOfOrderDelivery: Some(false),
        ..Default::default()
    };
    let declared = CommandSubscribe { consumer_id: 3, request_id: 103, keySharedMeta: meta.into(), ..auto_split };
    assert_eq!(types(&subscribe(&mut world, conn, declared)), [Type::SUCCESS]);
}

/// On an Exclusive or Failover subscription a redelivery request, whatever entries it names, has everything not acked
/// delivered again in order, with no redelivery count. The messages carry the epoch of their consumer: the one it
/// subscribed with, or a later one that a request of its brought.
#[test]
fn an_ordered_subscription_redelivers_everything_from_a_new_epoch() {
    // What a message shows, and the epoch it carries.
    let epochs = |world: &mut World, conn: usize| -> Vec<((u64, u64, u32), Option<u64>)> {
        let commands = decode_all(&world.output(conn));
        commands.iter().map(|command| (message(command), command.message.consumer_epoch)).collect()
    };
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    let conn = connected(&mut world);
    subscribe(&mut world, conn, CommandSubscribe { consumer_epoch: Some(3), ..exclusive(1) });
    flow(&mut world, conn, 1, 100);
    for value in ["a", "b", "c"] {
        publish(&mut world, &[value]);
    }
    let all = |epoch| [0, 1, 2].map(|entry| ((1, entry, 0), epoch));
    assert_eq!(epochs(&mut world, conn), all(Some(3)));
    redeliver_from(&mut world, conn, 1, vec![id(2)], Some(4));
    assert_eq!(epochs(&mut world, conn), all(Some(4)));
    // Never back to an earlier one.
    ack(&mut world, conn, acks(1, vec![id(1)]));
    redeliver_from(&mut world, conn, 1, vec![], Some(2));
    assert_eq!(epochs(&mut world, conn), [((1, 0, 0), Some(4)), ((1, 2, 0), Some(4))]);
    close(&mut world, conn, 1);

    // On a Failover subscription, the request of a consumer that isn't the active one only raises its epoch. One that
    // gives none gets none.
    subscribe(&mut world, conn, failover("a", 1, 0));
    subscribe(&mut world, conn, CommandSubscribe { consumer_epoch: Some(0), ..failover("b", 2, 1) });
    flow(&mut world, conn, 1, 100);
    flow(&mut world, conn, 2, 100);
    assert_eq!(epochs(&mut world, conn), [((1, 0, 0), None), ((1, 2, 0), None)]);
    redeliver_from(&mut world, conn, 2, vec![], Some(1));
    assert!(world.output(conn).is_empty());
    let handed_over = close(&mut world, conn, 1);
    let messages = handed_over.iter().filter(|command| command.r#type == Type::MESSAGE);
    let messages: Vec<_> = messages.map(|command| (message(command), command.message.consumer_epoch)).collect();
    assert_eq!(messages, [((2, 0, 0), Some(1)), ((2, 2, 0), Some(1))]);

    // The messages of a Shared subscription carry none, whatever the consumer gave.
    subscribe(&mut world, conn, CommandSubscribe { consumer_epoch: Some(5), ..shared("other", 3) });
    flow(&mut world, conn, 3, 100);
    publish(&mut world, &["d"]);
    assert_eq!(epochs(&mut world, conn), [((3, 3, 0), None), ((2, 3, 0), Some(1))]);
}

/// Registers a member named `name` in a group of [`SUB`] on `topic`, and returns what the broker sent since.
fn join_group(
    world: &mut World,
    conn: usize,
    topic: &str,
    name: &str,
    consumer_id: u64,
    kind: ScalableConsumerType,
) -> Vec<BaseCommand> {
    let subscribe = CommandScalableTopicSubscribe {
        request_id: 300 + consumer_id,
        topic: topic.into(),
        subscription: SUB.into(),
        consumer_name: name.into(),
        consumer_id,
        consumer_type: kind,
        ..Default::default()
    };
    let command = BaseCommand {
        r#type: Type::SCALABLE_TOPIC_SUBSCRIBE.into(),
        scalableTopicSubscribe: subscribe.into(),
        ..Default::default()
    };
    write(world, conn, &command);
    decode_all(&world.output(conn))
}

/// The controller refuses a registration on a topic that doesn't exist, and takes an unsubscribe of a member it
/// doesn't have as done.
#[test]
fn the_controller_refuses_an_unknown_topic_and_ignores_an_unknown_member() {
    let mut world = World::default();
    let conn = connected(&mut world);
    let answer = join_group(&mut world, conn, TOPIC, "a", 1, ScalableConsumerType::STREAM);
    let response = &answer[0].scalableTopicSubscribeResponse;
    assert_eq!((response.request_id, response.error), (301, Some(ServerError::TopicNotFound)));
    let unsubscribe = CommandScalableTopicUnsubscribe { request_id: 9, consumer_id: 1, ..Default::default() };
    let command = BaseCommand {
        r#type: Type::SCALABLE_TOPIC_UNSUBSCRIBE.into(),
        scalableTopicUnsubscribe: unsubscribe.into(),
        ..Default::default()
    };
    write(&mut world, conn, &command);
    let answer = decode_all(&world.output(conn));
    assert_eq!((types(&answer), answer[0].success.request_id), (vec![Type::SUCCESS], 9));
}

/// A Checkpoint group never shares a segment, and reads a split's children without waiting for the parent.
#[test]
fn a_checkpoint_group_neither_shares_nor_waits_for_parents() {
    let mut world = World::default();
    world.create_topic(TOPIC, 1);
    world.set_buckets(TOPIC, 0, 4);
    let conn = connected(&mut world);
    join_group(&mut world, conn, TOPIC, "a", 1, ScalableConsumerType::CHECKPOINT);
    join_group(&mut world, conn, TOPIC, "b", 2, ScalableConsumerType::CHECKPOINT);
    assert_eq!((world.assigned(TOPIC, SUB, "a"), world.assigned(TOPIC, SUB, "b")), (vec![(0, false)], vec![]));
    publish(&mut world, &["a"]);
    let (low, high) = world.split(TOPIC, 0);
    let mut segments: Vec<u64> =
        ["a", "b"].iter().flat_map(|name| world.assigned(TOPIC, SUB, name)).map(|(s, _)| s).collect();
    segments.sort();
    assert_eq!(segments, [0, low, high]);
}

/// A partitioned legacy topic's partition count is the number of its partitions; any other topic has none.
#[test]
fn partition_counts_are_those_of_legacy_topics() {
    let mut world = World::default();
    world.create_topic(TOPIC, 2);
    world.create_legacy_topic("persistent://acme/orders/partitioned", 3);
    world.create_legacy_topic("persistent://acme/orders/plain", 0);
    let conn = connected(&mut world);
    let topics =
        ["persistent://acme/orders/partitioned", "persistent://acme/orders/plain", TOPIC, "persistent://a/b/c"];
    let counts: Vec<(u64, Option<u32>)> = (0..)
        .zip(topics)
        .map(|(request_id, topic)| {
            let metadata = CommandPartitionedTopicMetadata { topic: topic.into(), request_id, ..Default::default() };
            let command = BaseCommand {
                r#type: Type::PARTITIONED_METADATA.into(),
                partitionMetadata: metadata.into(),
                ..Default::default()
            };
            write(&mut world, conn, &command);
            let answer = decode_all(&world.output(conn)).remove(0);
            (answer.partitionMetadataResponse.request_id, answer.partitionMetadataResponse.partitions)
        })
        .collect();
    assert_eq!(counts, [(0, Some(3)), (1, Some(0)), (2, Some(0)), (3, Some(0))]);
}
