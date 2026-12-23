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

//! Message identifiers (docs/9-classic-api.md §5).

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use apache_pulsar_protocol::message_id::EntryId;

use crate::producer::normalize_topic;
use crate::{Error, ErrorKind, Result};

/// The identifier of a message: its ledger, its entry, its partition, and its index in its batch, as Java's v4
/// `MessageId`. Opaque, comparable and serializable. It can name its message's topic, as Java's `TopicMessageId` does:
/// the ids that a consumer hands out do, and those that a producer returns don't.
///
/// Its bytes are Java's (`MessageId.toByteArray`), so an id saved by one SDK can be restored by another. They leave the
/// topic out: [`MessageId::with_topic`] names it again. Ids order by ledger, entry, partition and batch index, as
/// Java's `compareTo` does: the topic counts neither there nor in their equality. [`MessageId::earliest`] sorts before
/// every message's id, and [`MessageId::latest`] after.
#[derive(Clone)]
pub struct MessageId(pub(crate) EntryId, pub(crate) Option<Arc<str>>);

impl MessageId {
    /// The position before every message.
    pub fn earliest() -> MessageId {
        MessageId(EntryId::EARLIEST, None)
    }

    /// The position after every message.
    pub fn latest() -> MessageId {
        MessageId(EntryId::LATEST, None)
    }

    /// The topic of the message, if the id names it, as Java's `TopicMessageId.getOwnerTopic` gives it:
    /// `persistent://tenant/namespace/name`, or, on a partitioned topic, its partition's:
    /// `persistent://tenant/namespace/name-partition-<index>`.
    pub fn topic(&self) -> Option<&str> {
        self.1.as_deref()
    }

    /// The same id, of a message of `topic`, as Java's `TopicMessageId.create` and `MessageId.fromByteArrayWithTopic`
    /// make it. A consumer on several topics, or on a partitioned one, takes only ids that name a topic: an id from a
    /// producer, or restored from its bytes, needs this first.
    ///
    /// `topic` is a partition's name, or the partitioned topic's, which the partition in the id completes. With a
    /// partition's name, [`MessageId::earliest`] and [`MessageId::latest`] are positions on that partition alone. Fails
    /// with [`InvalidConfiguration`](ErrorKind::InvalidConfiguration) if `topic` isn't a topic's name.
    pub fn with_topic(&self, topic: &str) -> Result<MessageId> {
        let mut topic = normalize_topic(Some(topic))?;
        let partition = format!("-partition-{}", self.0.partition);
        if self.0.partition >= 0 && !topic.ends_with(&partition) {
            topic.push_str(&partition);
        }
        Ok(MessageId(self.0, Some(topic.into())))
    }

    /// The id's bytes, to store and restore with [`MessageId::from_bytes`].
    pub fn to_bytes(&self) -> Vec<u8> {
        self.0.to_bytes()
    }

    /// Restores an id from [`MessageId::to_bytes`], or from bytes the Java client wrote. It names no topic. Fails with
    /// [`InvalidConfiguration`](ErrorKind::InvalidConfiguration) for bytes that aren't an id.
    pub fn from_bytes(bytes: &[u8]) -> Result<MessageId> {
        EntryId::from_bytes(bytes)
            .map(|id| MessageId(id, None))
            .map_err(|e| Error::with_source(ErrorKind::InvalidConfiguration, "not a message id", e))
    }
}

impl PartialEq for MessageId {
    fn eq(&self, other: &MessageId) -> bool {
        self.0 == other.0
    }
}

impl Eq for MessageId {}

impl Hash for MessageId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl PartialOrd for MessageId {
    fn partial_cmp(&self, other: &MessageId) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MessageId {
    fn cmp(&self, other: &MessageId) -> Ordering {
        self.0.cmp(&other.0)
    }
}

impl fmt::Debug for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// `ledger:entry:partition`, then `:batch-index` for a message in a batch, as Java's `toString` has it.
impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let id = &self.0;
        write!(f, "{}:{}:{}", id.ledger_id, id.entry_id, id.partition)?;
        if id.batch_index >= 0 {
            write!(f, ":{}", id.batch_index)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::hash::{BuildHasher, RandomState};

    use super::*;

    /// The id of a message that names no topic. Index -1 is a message that isn't in a batch.
    fn id(ledger_id: i64, entry_id: i64, partition: i32, batch_index: i32) -> MessageId {
        MessageId(EntryId { ledger_id, entry_id, partition, batch_index, batch_size: 0 }, None)
    }

    /// The same id, of a message of `topic`, taken as it is.
    fn of(topic: &str, id: &MessageId) -> MessageId {
        MessageId(id.0, Some(topic.into()))
    }

    /// Java `TopicMessageIdImplTest.hashCodeTest` and `equalsTest`: the topic takes no part in an id's equality, nor in
    /// its hash.
    #[test]
    fn ids_are_equal_whatever_topic_they_name() {
        let (first, second) = (id(0, 0, 0, -1), id(1, 1, 1, 1));
        let (named, elsewhere) = (of("topic-partition-1", &first), of("topic2-partition-1", &first));
        assert_eq!(named, named.clone());
        assert_eq!(named, elsewhere);
        assert_eq!((&named, &first), (&first, &named));
        let other = of("topic-partition-2", &second);
        assert_ne!(named, other);
        let hashes = RandomState::new();
        let hash = |id: &MessageId| hashes.hash_one(id);
        assert_eq!((hash(&named), hash(&elsewhere), hash(&other)), (hash(&first), hash(&first), hash(&second)));
        assert_ne!(hash(&named), hash(&other));
    }

    /// Java `MessageIdCompareToTest.testMessageIdImplCompareToTopicMessageId` and
    /// `testBatchMessageIdImplCompareToTopicMessageId`: nor in its order, where an entry's own id comes before those of
    /// the messages of its batch.
    #[test]
    fn ids_order_whatever_topic_they_name() {
        let entry = id(123, 345, 567, -1);
        let named = |id: MessageId| of("test-topic-partition-0", &id);
        for (id, other, order) in [
            (&entry, named(id(123, 345, 566, 789)), Ordering::Greater),
            (&entry, named(id(123, 345, 567, 789)), Ordering::Less),
            (&entry, named(entry.clone()), Ordering::Equal),
            (&id(123, 345, 567, 789), named(id(123, 345, 566, -1)), Ordering::Greater),
            (&id(123, 345, 567, 789), named(entry.clone()), Ordering::Greater),
            (&id(123, 345, 567, 0), named(entry.clone()), Ordering::Greater),
        ] {
            assert_eq!((id.cmp(&other), other.cmp(id)), (order, order.reverse()), "{id} and {other}");
        }
    }

    /// Java's `TopicMessageId.create` takes a partition's name, and its `MessageId.fromByteArrayWithTopic` the
    /// partitioned topic's, which it completes with the id's partition (`TopicName.getPartition`). A name can be short,
    /// as for a builder. Naming a topic again replaces the first one.
    #[test]
    fn an_id_names_the_topic_of_its_partition() {
        let orders = "persistent://public/default/orders";
        let (lone, third) = (id(7, 9, -1, -1), id(7, 9, 2, 1));
        assert_eq!((lone.topic(), third.topic()), (None, None));
        for (id, topic, expected) in [
            (&lone, "orders", orders.to_string()),
            (&lone, "orders-partition-2", format!("{orders}-partition-2")),
            (&third, "orders", format!("{orders}-partition-2")),
            (&third, "orders-partition-2", format!("{orders}-partition-2")),
            (&third, "non-persistent://acme/sales/orders", "non-persistent://acme/sales/orders-partition-2".into()),
            (&MessageId::latest(), "orders-partition-2", format!("{orders}-partition-2")),
        ] {
            let named = id.with_topic(topic).unwrap();
            assert_eq!((named.topic(), &named), (Some(expected.as_str()), id));
            assert_eq!(MessageId::from_bytes(&named.to_bytes()).unwrap().topic(), None);
        }
        let renamed = lone.with_topic("orders").unwrap().with_topic("returns").unwrap();
        assert_eq!(renamed.topic(), Some("persistent://public/default/returns"));
        for topic in ["", "topic://public/default/orders", "a/b"] {
            assert_eq!(lone.with_topic(topic).unwrap_err().kind(), ErrorKind::InvalidConfiguration, "{topic:?}");
        }
    }

    #[test]
    fn round_trips_prints_and_orders() {
        let lone = id(7, 9, -1, -1);
        let batched = MessageId(EntryId { batch_index: 1, batch_size: 2, ..lone.0 }, None);
        for id in [&lone, &batched, &MessageId::earliest(), &MessageId::latest()] {
            assert_eq!(&MessageId::from_bytes(&id.to_bytes()).unwrap(), id);
        }
        assert_eq!(lone.to_string(), "7:9:-1");
        assert_eq!(format!("{batched:?}"), "7:9:-1:1");
        assert!(MessageId::earliest() < lone && lone < batched && batched < MessageId::latest());
        assert_eq!(MessageId::from_bytes(&[0xff, 0xff]).unwrap_err().kind(), ErrorKind::InvalidConfiguration);
    }
}
