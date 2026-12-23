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

//! Apache Pulsar client for scalable topics.
//!
//! Status: milestones 3 and 5, ungrouped. Producers publish to scalable topics, and to regular topics through the
//! migration bridge; Queue consumers read them, and Checkpoint consumers read them from a [`Checkpoint`] the
//! application keeps; in the thread-safe ([`PulsarClient`]), [`local`] and [`blocking`] APIs. The Stream consumer,
//! and the grouped Checkpoint consumer, come next. See `DESIGN.md` and `PLAN.md` in the repository.

pub mod blocking;
mod checkpoint;
mod client;
mod config;
mod consumer;
pub mod local;
mod message_id;
mod producer;
mod watch;

// The engine's modules, shared with the classic API, from `apache-pulsar-core` (docs/9-classic-api.md §3).
pub use apache_pulsar_core::auth;
use apache_pulsar_core::{conn, error, schema};
#[cfg(test)]
use apache_pulsar_core::{memory, net, pool};

// Shown as re-exports of `auth`, as they were before it moved to core.
#[doc(no_inline)]
pub use auth::{Authentication, TlsAuthentication, Token};
pub use checkpoint::Checkpoint;
pub use client::PulsarClient;
pub use config::{Blocking, ClientBuilder, Local, ThreadSafe, TlsPolicy};
pub use consumer::{
    CheckpointConsumer, CheckpointConsumerBuilder, Message, QueueConsumer, QueueConsumerBuilder, StreamConsumer,
    StreamConsumerBuilder, SubscriptionInitialPosition,
};
pub use error::{Error, ErrorKind, Result};
pub use message_id::MessageId;
pub use producer::{
    BatchingPolicy, CompressionPolicy, CompressionType, MessageBuilder, Producer, ProducerAccessMode, ProducerBuilder,
};
pub use schema::{GenericRecord, GenericValue, KeyValue, Schema, SchemaInfo, SchemaType};

#[cfg(test)]
mod checkpoint_tests;
#[cfg(test)]
mod consumer_tests;
#[cfg(test)]
mod producer_tests;
#[cfg(test)]
mod schema_tests;
#[cfg(test)]
mod stream_tests;
#[cfg(test)]
mod tests;
