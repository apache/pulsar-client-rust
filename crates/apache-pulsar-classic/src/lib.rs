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

//! Apache Pulsar client for regular topics, with the API of Java's v4 client (docs/9-classic-api.md).
//!
//! Status: the producer, the consumer of one topic or several, partitioned or not, or of the topics that match a
//! pattern, and the reader of one topic, in the thread-safe ([`PulsarClient`]), [`local`] and [`blocking`] APIs.
//! Readers of partitioned topics, and of several, come next. See `PLAN.md` in the repository.

pub mod blocking;
mod client;
mod config;
mod consumer;
pub mod local;
mod message_id;
mod pattern;
mod producer;
mod reader;
mod routing;

// What both APIs show of the engine, from `apache-pulsar-core` (docs/9-classic-api.md §3).
pub use apache_pulsar_core::auth;
pub use apache_pulsar_core::error::{Error, ErrorKind, Result};
pub use apache_pulsar_core::producer::{CompressionType, ProducerAccessMode};
pub use apache_pulsar_core::schema::{GenericRecord, GenericValue, KeyValue, Schema, SchemaInfo, SchemaType};
#[doc(no_inline)]
pub use auth::{Authentication, TlsAuthentication, Token};
pub use client::PulsarClient;
pub use config::{Blocking, ClientBuilder, Local, ThreadSafe};
pub use consumer::{
    Consumer, ConsumerBuilder, ConsumerEventListener, KeySharedPolicy, Message, RegexSubscriptionMode,
    SubscriptionInitialPosition, SubscriptionType,
};
pub use message_id::MessageId;
pub use producer::{MessageBuilder, Producer, ProducerBuilder};
pub use reader::{Reader, ReaderBuilder};
pub use routing::{HashingScheme, MessageRouter, MessageRoutingMode, RoutedMessage};

#[cfg(test)]
mod consumer_tests;
#[cfg(test)]
mod producer_tests;
#[cfg(test)]
mod reader_tests;
