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

//! The subscription types besides Shared, as the 4.0.14 and 5.0.1 brokers' dispatchers serve them, and the seeks and
//! unsubscribes of all of them.
//!
//! - **Exclusive:** one consumer at a time; another's subscribe fails with `ConsumerBusy`. If it declares hash ranges,
//!   as a reader can, the broker reads past the entries of the other keys, by the hash that a sticky `Key_Shared`
//!   subscription gives them, but on a non-persistent topic. Exclusive and Failover subscriptions take cumulative acks:
//!   the broker ignores them on the others.
//! - **Redelivery on Exclusive and Failover:** these are delivered in order, so a request for any entry has the
//!   subscription start again from its first entry not acked, if it comes from the active consumer. Each message
//!   carries its consumer's epoch, which the consumer gives as it subscribes and raises with such a request, and none
//!   says how many times it was redelivered.
//! - **Failover:** the broker makes one consumer active, as `AbstractDispatcherSingleActiveConsumer` picks it: of the
//!   consumers sorted by priority level, then name, those of the highest level; on a partition, the one at the
//!   partition's index modulo their count; on another topic, the one whose points on a hash ring of their names come
//!   first at or after the hash of the topic's name. Only the active consumer gets entries. A consumer that joins
//!   without changing the active one is told, before the answer to its subscribe, that it isn't. When a consumer
//!   comes or goes and the active one changes, the subscription starts again from its first entry not acked, for the
//!   new active consumer, and every consumer is told whether it is the active one.
//! - **`Key_Shared` by key** (Java v4's): an entry goes whole to the consumer of its sticky key's hash, as the broker
//!   makes it: the ordering key of the entry's metadata, else its partition key, else `producerName-sequenceId`. On a
//!   sticky subscription, each consumer declares the hash ranges it takes; one declaring ranges that overlap its own or
//!   another consumer's fails with `ConsumerAssignError`, and an entry whose hash no consumer takes waits. On an
//!   auto-split one, the hashes are split evenly over the consumers sorted by name, then id. An entry whose consumer
//!   has no permits waits, and so do the later ones of its key.
//! - **`Key_Shared` by entry bucket** (*key-shared* §4): every consumer declares the segment's bucket boundaries,
//!   which the first one's fix for the subscription, and one declaring others fails with `ConsumerAssignError`. The
//!   buckets are spread over the consumers sorted by name, then id, consumer `j` of `k` owning the slice
//!   `[j·N/k, (j+1)·N/k)`, as the broker's `EntryBucketConsumerSelector` does. An entry goes whole to the owner of its
//!   bucket: by its stamp, `entry_hash_min`, else by its key's bucket hash, else bucket 0. A bucket that moved is
//!   held back from its new owner while another consumer still has entries of it to acknowledge, and the entries
//!   after a held one in its bucket wait with it, which keeps each key in order.
//! - A consumer of another type than the subscription's consumers fails with `ConsumerBusy`, as the broker's
//!   "subscription is of different type" does; on `Key_Shared`, one of another mode, or that allows out-of-order
//!   delivery where they don't or the other way round, too. A subscription without consumers takes any.
//!
//! Unlike the broker, the world switches a Failover subscription's active consumer at once, where a stock broker waits
//! `activeConsumerFailoverDelayTimeMillis`, a second: the notices and the entries for the new active consumer come
//! right after the answer to the subscribe that changed it. An auto-split `Key_Shared` subscription splits the hashes
//! evenly, where the broker places each consumer at 100 points of a consistent-hash ring; a key that moves to another
//! consumer is not held back while the consumer it left has its messages unacknowledged, as the broker's in-order
//! delivery does; and a partition key in base64 isn't decoded.
//!
//! A **seek** resets the subscription's cursor, as [`World::rewind`] does to the start of a segment: to the entry of a
//! message id, or the first one after it if there is none, or to the first entry published at a time or after it. A
//! broker that keeps track of the messages acknowledged in a batch then takes those before the message for acknowledged.
//! It closes the consumers it delivers to with `CommandCloseConsumer` before it answers: all of them, but on a Failover
//! subscription only the active one. No other takes its place until a consumer comes or goes. On a non-persistent topic
//! it only answers.
//!
//! An **unsubscribe** of a subscription's last consumer deletes the subscription, and the consumer with it. While there
//! are others it fails, with `MetadataError`, as do both commands for a consumer the broker doesn't have.

use apache_pulsar_protocol::hash::{KeyHash, murmur3_32};
use apache_pulsar_protocol::proto::{CommandAck, CommandActiveConsumerChange, CommandSubscribe, KeySharedMode};

use super::*;

/// A subscription's type.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) enum Kind {
    #[default]
    Shared,
    Exclusive,
    Failover,
    /// `Key_Shared` by key: sticky or auto-split, and whether out-of-order delivery is allowed.
    ByKey {
        sticky: bool,
        out_of_order: bool,
    },
    /// `Key_Shared` by entry bucket, with the buckets' inclusive hash ranges.
    Buckets(Vec<(u32, u32)>),
}

impl World {
    /// Why the broker refuses a consumer on a segment, if it does: it is of a type the subscription's consumers don't
    /// let in, or declares hash ranges the broker refuses.
    pub(super) fn refusal(&self, topic: &str, segment: u64, subscribe: &CommandSubscribe) -> Option<ServerError> {
        let kind = match kind_of(subscribe) {
            Ok(kind) => kind,
            Err(error) => return Some(error),
        };
        let subscription = self.topics[topic].segments[&segment].subscriptions.get(&subscribe.subscription)?;
        if subscription.reader != (subscribe.durable == Some(false)) {
            return Some(ServerError::NotAllowedError);
        }
        if subscription.consumers.is_empty() {
            return None;
        }
        match (&subscription.kind, &kind) {
            (Kind::Buckets(fixed), Kind::Buckets(declared)) if fixed != declared => {
                Some(ServerError::ConsumerAssignError)
            }
            (Kind::Exclusive, _) => Some(ServerError::ConsumerBusy),
            (fixed, declared) if fixed != declared => Some(ServerError::ConsumerBusy),
            (Kind::ByKey { sticky: true, .. }, _) if subscription.takes_any_of(&hash_ranges(subscribe)) => {
                Some(ServerError::ConsumerAssignError)
            }
            _ => None,
        }
    }

    /// Elects a Failover subscription's active consumer after a consumer came or went, as the broker does: whether
    /// the active one changed, or `None` if the subscription isn't a Failover one with consumers. A change starts the
    /// subscription again from its first entry not acked, for the new active consumer.
    pub(super) fn elect(&mut self, topic: &str, segment: u64, name: &str) -> Option<bool> {
        let seg = self.topic_mut(topic).segments.get_mut(&segment).expect("the consumer's segment");
        let partition = partition_index(&seg.name);
        let hash = murmur3_32(seg.name.as_bytes()) & 0x7fff_ffff;
        let sub = seg.subscriptions.get_mut(name).filter(|sub| sub.kind == Kind::Failover)?;
        let Some(at) = sub.elected(partition, hash) else {
            sub.active = None;
            return None;
        };
        let elected = (sub.consumers[at].conn, sub.consumers[at].id);
        if sub.active == Some(elected) {
            return Some(false);
        }
        sub.active = Some(elected);
        sub.start_again();
        Some(true)
    }

    /// Tells each consumer of a Failover subscription whether it is the active one.
    pub(super) fn notify_active(&mut self, topic: &str, segment: u64, name: &str) {
        let sub = &self.topics[topic].segments[&segment].subscriptions[name];
        let notices: Vec<(ConnId, BaseCommand)> = sub
            .consumers
            .iter()
            .map(|c| (c.conn, active_consumer_change(c.id, sub.active == Some((c.conn, c.id)))))
            .collect();
        for (conn, notice) in notices {
            self.push(conn, notice);
        }
    }

    /// Moves a subscription back to the start of a segment, as resetting its cursor does (`scalable-topics seek`
    /// resets it on every segment): the broker closes the consumers it delivers to there with `CommandCloseConsumer`, as
    /// for a seek, and delivers everything again once they come back.
    pub fn rewind(&mut self, topic: &str, segment: u64, subscription: &str) {
        self.reset(topic, segment, subscription, 0);
        self.dispatch(topic, segment);
    }

    /// Closes the consumers a subscription delivers to, and moves it to the segment's entry at `start`. Nobody is a
    /// Failover subscription's active consumer then.
    fn reset(&mut self, topic: &str, segment: u64, name: &str, start: usize) {
        let sub = self.subscription(topic, segment, name);
        // A reader's stays too, for it to come back.
        let reader = std::mem::take(&mut sub.reader);
        let active = sub.active.take();
        let served = |c: &&Consumer| sub.kind != Kind::Failover || active == Some((c.conn, c.id));
        let closed: Vec<(ConnId, u64)> = sub.consumers.iter().filter(served).map(|c| (c.conn, c.id)).collect();
        for (conn, id) in closed {
            let place = self.conn(conn).consumers.remove(&id).expect("a consumer of the connection");
            self.take_off(conn, id, &place);
            if self.hold_closes {
                self.held_closes.push((conn, consumer_closed(id)));
            } else {
                self.push(conn, consumer_closed(id));
            }
        }
        let entries = &self.topics[topic].segments[&segment].entries[start..];
        let unacked = entries.iter().map(|e| (e.entry_id, batch_indexes(e))).collect();
        let sub = self.subscription(topic, segment, name);
        sub.reader = reader;
        sub.unacked = unacked;
        sub.start_again();
    }

    /// A `CommandSeek`: moves the consumer's subscription, then answers.
    pub(super) fn seek(&mut self, conn: ConnId, command: &BaseCommand) {
        let seek = &command.seek;
        let Some((topic, segment, name)) = self.consumer(conn, seek.consumer_id) else {
            return self.push(conn, reply::error(seek.request_id, ServerError::MetadataError, "Consumer not found"));
        };
        if let Some(error) = self.fail_seeks.pop_front() {
            return self.push(conn, reply::error(seek.request_id, error, "the seek failed"));
        }
        if !is_persistent(&topic) {
            return self.push(conn, reply::success(seek.request_id));
        }
        let seg = &self.topics[&topic].segments[&segment];
        let (ledger, entries) = (seg.ledger_id, &seg.entries);
        let start = match seek.message_id.as_option() {
            // The earliest id is before any other, at -1:-1, and the latest one after.
            Some(id) => {
                let id = (id.ledgerId as i64, id.entryId as i64);
                entries.partition_point(|e| (e.ledger_id as i64, e.entry_id as i64) < id)
            }
            None => entries.partition_point(|e| Some(e.metadata.publish_time) < seek.message_publish_time),
        };
        self.reset(&topic, segment, &name, start);
        let tracked = |id: &&MessageIdData| id.ledgerId == ledger && !id.ack_set.is_empty();
        if let Some(id) = seek.message_id.as_option().filter(tracked).filter(|_| self.batch_index_acks) {
            self.subscription(&topic, segment, &name).ack(id.entryId, Some(&id.ack_set));
        }
        self.held_seeks.push((conn, reply::success(seek.request_id)));
        if !self.hold_seeks {
            self.release_seeks();
        }
    }

    /// A `CommandUnsubscribe`: deletes the subscription, if the consumer is its only one.
    pub(super) fn unsubscribe(&mut self, conn: ConnId, command: &BaseCommand) {
        let (id, request_id) = (command.unsubscribe.consumer_id, command.unsubscribe.request_id);
        let place = self.consumer(conn, id);
        let alone = place.as_ref().map(|(topic, segment, name)| self.consumer_count(topic, *segment, name) == 1);
        let answer = match (place, alone) {
            (Some((topic, segment, name)), Some(true)) => {
                self.conn(conn).consumers.remove(&id);
                let seg = self.topic_mut(&topic).segments.get_mut(&segment).expect("the consumer's segment");
                seg.subscriptions.remove(&name);
                reply::success(request_id)
            }
            (Some(_), _) => {
                let shared = "Unconnected or shared consumer attempting to unsubscribe";
                reply::error(request_id, ServerError::MetadataError, shared)
            }
            (None, _) => reply::error(request_id, ServerError::MetadataError, "Consumer not found"),
        };
        self.push(conn, answer);
    }

    /// A cumulative ack: everything up to its position, on an Exclusive or Failover subscription.
    pub(super) fn ack_cumulative(&mut self, conn: ConnId, ack: &CommandAck) {
        let Some((topic, segment, name)) = self.consumer(conn, ack.consumer_id) else { return };
        let ledger = self.topic(&topic).segments[&segment].ledger_id;
        let batch_index_acks = self.batch_index_acks;
        let sub = self.subscription(&topic, segment, &name);
        // The entry before the first one, -1 as the broker reads it, acknowledges nothing.
        let acks = |id: &&MessageIdData| id.ledgerId == ledger && id.entryId != u64::MAX;
        let Some(id) = ack.message_id.first().filter(acks).filter(|_| sub.in_order()) else { return };
        let before: Vec<u64> = sub.unacked.range(..id.entryId).map(|(entry, _)| *entry).collect();
        for entry in before {
            sub.ack(entry, None);
        }
        if batch_index_acks || id.ack_set.is_empty() {
            sub.ack(id.entryId, (!id.ack_set.is_empty()).then_some(&id.ack_set[..]));
        }
        self.dispatch(&topic, segment);
    }
}

impl Subscription {
    /// A consumer joins: the first one sets the subscription's type.
    pub(super) fn join(&mut self, subscribe: &CommandSubscribe) {
        if self.consumers.is_empty() {
            self.kind = kind_of(subscribe).expect("a consumer the subscription let in");
        }
    }

    /// Whether one consumer at a time gets everything, in order: on an Exclusive or Failover subscription.
    pub(super) fn in_order(&self) -> bool {
        matches!(self.kind, Kind::Exclusive | Kind::Failover)
    }

    /// Delivers everything not acked again, in order, as the broker does once it rewinds the cursor.
    pub(super) fn start_again(&mut self) {
        self.read = 0;
        self.redeliver.clear();
        for consumer in &mut self.consumers {
            consumer.pending.clear();
        }
    }

    /// A redelivery request of the consumer at `at` of an Exclusive or Failover subscription, as the broker's
    /// `PersistentDispatcherSingleActiveConsumer` takes it: the consumer's epoch goes up to the request's, and if it is
    /// the active consumer, everything not acked is delivered again.
    pub(super) fn redeliver_in_order(&mut self, at: usize, epoch: Option<u64>) {
        let consumer = &mut self.consumers[at];
        consumer.epoch = consumer.epoch.max(epoch);
        // An Exclusive subscription's only consumer is its active one.
        if self.active.is_none_or(|active| active == (consumer.conn, consumer.id)) {
            self.start_again();
        }
    }

    /// The next entry to dispatch and the consumer it goes to: to the active consumer on a Failover subscription, to
    /// the only one on an Exclusive one, by key or by bucket on a `Key_Shared` one, and in turn on a Shared one.
    pub(super) fn next(&mut self, entries: &[Stored]) -> Option<(usize, u64)> {
        let (at, entry) = match &self.kind {
            Kind::Shared => return self.next_delivery(),
            Kind::Exclusive => return self.next_in_ranges(entries),
            Kind::Failover => return self.next_to_active(),
            Kind::ByKey { sticky, .. } => self.next_by_key(*sticky, entries)?,
            Kind::Buckets(buckets) => self.next_by_bucket(buckets, entries)?,
        };
        // The entries read past, held back, go first next time, as in the broker's replay set.
        let skipped: Vec<u64> = self.unacked.range(self.read..entry.max(self.read)).map(|(entry, _)| *entry).collect();
        self.redeliver.extend(skipped);
        Some((at, entry))
    }

    /// The consumer the broker makes active, as `AbstractDispatcherSingleActiveConsumer.pickAndScheduleActiveConsumer`
    /// picks it at 4.0.14 and 5.0.1: of the consumers sorted by priority level, then name, those of the highest level;
    /// on a partition, the one at its index modulo their count; on another topic, the one with the first point at or
    /// after the topic name's `hash`, round a ring with 100 points per consumer, at the hashes of its name followed
    /// by 0 to 99, a later consumer taking a point an earlier one has.
    fn elected(&self, partition: Option<usize>, hash: u32) -> Option<usize> {
        let mut sorted: Vec<usize> = (0..self.consumers.len()).collect();
        sorted.sort_by_key(|&at| (self.consumers[at].priority, &self.consumers[at].name));
        let highest = self.consumers[*sorted.first()?].priority;
        let count = sorted.iter().take_while(|&&at| self.consumers[at].priority == highest).count();
        let index = match partition {
            Some(partition) => partition % count,
            None => {
                let mut ring = BTreeMap::new();
                for (index, &at) in sorted[..count].iter().enumerate() {
                    for point in 0..100 {
                        let name = format!("{}{point}", self.consumers[at].name);
                        ring.insert(murmur3_32(name.as_bytes()) & 0x7fff_ffff, index);
                    }
                }
                let after = ring.range(hash..).next();
                *after.or(ring.first_key_value()).expect("a point per consumer").1
            }
        };
        Some(sorted[index])
    }

    /// The first entry, the ones to redeliver first, for an Exclusive subscription's consumer, if it has permits: of
    /// those whose key's hash is in its ranges, if it declared any.
    fn next_in_ranges(&self, entries: &[Stored]) -> Option<(usize, u64)> {
        let consumer = self.consumers.first().filter(|consumer| consumer.permits > 0)?;
        let takes = |entry: &u64| {
            let hash = sticky_hash(&entries[*entry as usize], true);
            consumer.ranges.is_empty() || consumer.ranges.iter().any(|&(start, end)| (start..=end).contains(&hash))
        };
        let unread = self.unacked.range(self.read..).map(|(entry, _)| *entry);
        self.redeliver.iter().copied().chain(unread).find(takes).map(|entry| (0, entry))
    }

    /// The first entry, the ones to redeliver first, for a Failover subscription's active consumer, if it has
    /// permits.
    fn next_to_active(&self) -> Option<(usize, u64)> {
        let at = self.consumers.iter().position(|c| self.active == Some((c.conn, c.id)))?;
        let unread = self.unacked.range(self.read..).next().map(|(entry, _)| entry);
        let entry = *self.redeliver.first().or(unread)?;
        (self.consumers[at].permits > 0).then_some((at, entry))
    }

    /// The first entry, the ones to redeliver first, whose key's consumer has permits: on a sticky subscription, the
    /// one whose ranges hold its hash, if one does; on an auto-split one, the one of the consumers, sorted by name,
    /// then id, whose even share of the hashes holds it.
    fn next_by_key(&self, sticky: bool, entries: &[Stored]) -> Option<(usize, u64)> {
        let mut order: Vec<usize> = (0..self.consumers.len()).collect();
        order.sort_by_key(|&at| (&self.consumers[at].name, self.consumers[at].id));
        let consumer_of = |hash: u32| {
            if sticky {
                let takes = |c: &Consumer| c.ranges.iter().any(|&(start, end)| (start..=end).contains(&hash));
                self.consumers.iter().position(takes)
            } else {
                order.get(hash as usize * order.len() / 0x1_0000).copied()
            }
        };
        let unread = self.unacked.range(self.read..).map(|(entry, _)| *entry);
        self.redeliver.iter().copied().chain(unread).find_map(|entry| {
            let at = consumer_of(sticky_hash(&entries[entry as usize], sticky))?;
            (self.consumers[at].permits > 0).then_some((at, entry))
        })
    }

    /// Whether a consumer of the subscription takes a hash of `ranges`.
    fn takes_any_of(&self, ranges: &[(u32, u32)]) -> bool {
        let taken = || self.consumers.iter().flat_map(|c| &c.ranges);
        ranges.iter().any(|&(start, end)| taken().any(|&(from, to)| start.max(from) <= end.min(to)))
    }

    /// The first entry, the ones to redeliver first, whose bucket's owner has permits and no other consumer still has
    /// entries of the bucket to acknowledge. A bucket held back holds back its later entries too.
    fn next_by_bucket(&self, buckets: &[(u32, u32)], entries: &[Stored]) -> Option<(usize, u64)> {
        let mut order: Vec<usize> = (0..self.consumers.len()).collect();
        order.sort_by_key(|&at| (&self.consumers[at].name, self.consumers[at].id));
        let (n, k) = (buckets.len(), order.len());
        let mut owners = vec![None; n];
        for (j, &at) in order.iter().enumerate() {
            owners[j * n / k..(j + 1) * n / k].fill(Some(at));
        }
        let bucket = |entry: u64| bucket_of(buckets, entry_hash(&entries[entry as usize]));
        let mut held = BTreeSet::new();
        let unread = self.unacked.range(self.read..).map(|(entry, _)| *entry);
        for entry in self.redeliver.iter().copied().chain(unread) {
            let b = bucket(entry);
            if held.contains(&b) {
                continue;
            }
            let draining = |at: usize| {
                let others = self.consumers.iter().enumerate().filter(|(other, _)| *other != at);
                others.flat_map(|(_, c)| &c.pending).any(|&pending| bucket(pending) == b)
            };
            match owners[b] {
                Some(at) if self.consumers[at].permits > 0 && !draining(at) => return Some((at, entry)),
                _ => held.insert(b),
            };
        }
        None
    }
}

/// The hash ranges a `Key_Shared` consumer declares, inclusive.
pub(super) fn hash_ranges(subscribe: &CommandSubscribe) -> Vec<(u32, u32)> {
    let ranges = subscribe.keySharedMeta.as_option().into_iter().flat_map(|meta| &meta.hashRanges);
    ranges.map(|r| (r.start as u32, r.end as u32)).collect()
}

/// The type a consumer subscribes with, or why the broker refuses it.
fn kind_of(subscribe: &CommandSubscribe) -> Result<Kind, ServerError> {
    let meta = subscribe.keySharedMeta.as_option();
    let ranges = hash_ranges(subscribe);
    match subscribe.subType {
        SubType::Shared => Ok(Kind::Shared),
        SubType::Exclusive => Ok(Kind::Exclusive),
        SubType::Failover => Ok(Kind::Failover),
        SubType::Key_Shared if meta.is_some_and(|meta| meta.entryBucketDispatch == Some(true)) => {
            if tiles_the_ring(&ranges) { Ok(Kind::Buckets(ranges)) } else { Err(ServerError::ConsumerAssignError) }
        }
        // Without metadata, auto-split, in order.
        SubType::Key_Shared => {
            let sticky = meta.is_some_and(|meta| meta.keySharedMode == KeySharedMode::STICKY);
            let out_of_order = meta.is_some_and(|meta| meta.allowOutOfOrderDelivery == Some(true));
            if sticky && !apart(&ranges) {
                return Err(ServerError::ConsumerAssignError);
            }
            Ok(Kind::ByKey { sticky, out_of_order })
        }
    }
}

/// Whether ranges are ascending, contiguous and inclusive, from 0 to 0xffff, as the broker requires.
fn tiles_the_ring(ranges: &[(u32, u32)]) -> bool {
    let mut next = 0;
    for &(start, end) in ranges {
        if start != next || end < start {
            return false;
        }
        next = end + 1;
    }
    next == 0x1_0000
}

/// Whether a sticky consumer's ranges are as the broker takes them: at least one, none empty, no two sharing a hash.
fn apart(ranges: &[(u32, u32)]) -> bool {
    let mut sorted = ranges.to_vec();
    sorted.sort_unstable();
    let ordered = sorted.iter().all(|&(start, end)| start <= end);
    !sorted.is_empty() && ordered && sorted.windows(2).all(|pair| pair[0].1 < pair[1].0)
}

/// The bucket hash an entry is dispatched by: its stamp, else its first message's key's, else 0.
fn entry_hash(stored: &Stored) -> u32 {
    match (stored.metadata.entry_hash_min, &stored.key) {
        (Some(stamp), _) => stamp,
        (None, Some(key)) => u32::from(KeyHash::of(key.as_bytes()).bucket_hash()),
        (None, None) => 0,
    }
}

/// The bucket whose range holds `hash`.
fn bucket_of(buckets: &[(u32, u32)], hash: u32) -> usize {
    buckets.iter().position(|&(start, end)| (start..=end).contains(&hash)).expect("buckets tile the ring")
}

/// The hash of an entry's sticky key, as the broker's selectors make it: modulo the size of their range, `0..=65535` on
/// a sticky subscription and `1..=65535` on an auto-split one, with 1 for 0, which the broker keeps for no hash.
fn sticky_hash(stored: &Stored, sticky: bool) -> u32 {
    let hash = murmur3_32(&sticky_key(&stored.metadata)) & 0x7fff_ffff;
    let hash = if sticky { hash % 0x1_0000 } else { hash % 0xffff + 1 };
    hash.max(1)
}

/// An entry's sticky key, as the broker's `Commands.peekStickyKey` takes it from the entry's metadata: its ordering
/// key, else its partition key, else `producerName-sequenceId`.
fn sticky_key(metadata: &MessageMetadata) -> Vec<u8> {
    match (&metadata.ordering_key, &metadata.partition_key) {
        (Some(key), _) => key.clone(),
        (None, Some(key)) => key.clone().into_bytes(),
        (None, None) => format!("{}-{}", metadata.producer_name, metadata.sequence_id).into_bytes(),
    }
}

/// A partition's index, from its name, as the broker's `TopicName.getPartitionIndex` finds it.
pub(super) fn partition_index(name: &str) -> Option<usize> {
    name.rsplit_once("-partition-").and_then(|(_, index)| index.parse().ok())
}

/// Tells a consumer whether it is its Failover subscription's active consumer.
pub(super) fn active_consumer_change(consumer_id: u64, active: bool) -> BaseCommand {
    let change = CommandActiveConsumerChange { consumer_id, is_active: Some(active), ..Default::default() };
    BaseCommand {
        r#type: Type::ACTIVE_CONSUMER_CHANGE.into(),
        active_consumer_change: change.into(),
        ..Default::default()
    }
}
