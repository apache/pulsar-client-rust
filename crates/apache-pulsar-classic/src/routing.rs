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

//! How a producer on a partitioned topic picks each message's partition, as Java's v4 producer does
//! (docs/9-classic-api.md §6.1).

use apache_pulsar_protocol::classic_producer::Routing;
use apache_pulsar_protocol::hash;
use apache_pulsar_protocol::producer::OutgoingMessage;

/// Where a producer on a partitioned topic sends the messages without a key: Java's `MessageRoutingMode`. A message
/// with a key goes to its key's partition ([`HashingScheme`]), unless a [`MessageRouter`] routes the messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageRoutingMode {
    /// To one partition, picked at random as the producer is created.
    SinglePartition,
    /// To each partition in turn, from one picked at random: with batching, a partition at a time, for 10 batching
    /// delays by default
    /// ([`round_robin_router_batching_partition_switch_frequency`](crate::ProducerBuilder::round_robin_router_batching_partition_switch_frequency)),
    /// so that batches fill; message by message without. The default.
    RoundRobinPartition,
    /// Where the [`MessageRouter`] says, for every message, key or not
    /// ([`message_router`](crate::ProducerBuilder::message_router)).
    CustomPartition,
}

/// How a message's key picks its partition, on a partitioned topic: Java's `HashingScheme`. The clients of other
/// languages hash keys their own ways by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashingScheme {
    /// Java's `String.hashCode()` of the key, without its sign bit: the default, so that a key goes to the partition a
    /// Java producer sends it to.
    JavaStringHash,
    /// The 32-bit MurmurHash3 of the key's UTF-8 bytes, without its sign bit: the one scheme that the Java, C++ and Go
    /// clients compute alike for every key.
    Murmur3_32Hash,
}

impl HashingScheme {
    pub(crate) fn to_protocol(self) -> hash::HashingScheme {
        match self {
            Self::JavaStringHash => hash::HashingScheme::JavaStringHash,
            Self::Murmur3_32Hash => hash::HashingScheme::Murmur3_32Hash,
        }
    }
}

/// Picks the partition of every message of a producer on a partitioned topic, with
/// [`MessageRoutingMode::CustomPartition`]: Java's `MessageRouter`. The producer calls it on its event loop, as it
/// queues each message.
pub trait MessageRouter: Send + Sync + 'static {
    /// The partition of `message`, below `partitions`, the topic's partition count. A send whose message gets another
    /// fails with [`ErrorKind::InvalidConfiguration`](crate::ErrorKind::InvalidConfiguration).
    fn choose_partition(&self, message: &RoutedMessage<'_>, partitions: u32) -> u32;
}

/// What a [`MessageRouter`] sees of a message.
#[derive(Debug, Clone, Copy)]
pub struct RoutedMessage<'a>(&'a OutgoingMessage);

impl<'a> RoutedMessage<'a> {
    /// The key.
    pub fn key(&self) -> Option<&'a str> {
        self.0.key.as_deref()
    }

    /// The value of a property: the last one given with that name.
    pub fn property(&self, name: &str) -> Option<&'a str> {
        self.0.properties.iter().rev().find(|(key, _)| key == name).map(|(_, value)| value.as_str())
    }

    /// The value, as the producer's schema encoded it.
    pub fn data(&self) -> &'a [u8] {
        &self.0.payload
    }
}

/// The routing of the protocol's producer through `router`.
pub(crate) fn custom(router: Box<dyn MessageRouter>) -> Routing {
    Routing::Custom(Box::new(move |message, partitions| router.choose_partition(&RoutedMessage(message), partitions)))
}
