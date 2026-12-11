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

//! What the producers of both APIs share: who may write to a topic, the codecs of their entries, the task that runs
//! each producer, and the handle the application's producer holds on its task (docs/9-classic-api.md §3, §7).

pub mod handle;
pub mod task;

use apache_pulsar_protocol::proto;

/// Who may write to a topic (*client-api* §3.1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ProducerAccessMode {
    /// Any number of producers.
    #[default]
    Shared,
    /// One producer: creating a second fails.
    Exclusive,
    /// One producer: a new one fences the old one out.
    ExclusiveWithFencing,
    /// One producer: a new one waits until it gets the topic.
    WaitForExclusive,
}

impl ProducerAccessMode {
    /// The mode a producer registers with.
    #[doc(hidden)]
    pub fn to_proto(self) -> proto::ProducerAccessMode {
        match self {
            Self::Shared => proto::ProducerAccessMode::Shared,
            Self::Exclusive => proto::ProducerAccessMode::Exclusive,
            Self::ExclusiveWithFencing => proto::ProducerAccessMode::ExclusiveWithFencing,
            Self::WaitForExclusive => proto::ProducerAccessMode::WaitForExclusive,
        }
    }
}

/// A codec for a producer's entries (Java's `CompressionType`). Each is behind a feature of this crate, all on by
/// default: `lz4`, `zlib`, `zstd` and `snappy`. ZSTD binds the C `libzstd`, so building it needs a C compiler.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CompressionType {
    /// No compression.
    #[default]
    None,
    /// LZ4: fast, with a moderate ratio.
    Lz4,
    /// ZLIB: a better ratio than LZ4's, and much slower; ZSTD does better on both.
    Zlib,
    /// Zstandard: the best ratio, and it decompresses almost as fast as LZ4.
    Zstd,
    /// Snappy: fast, much like LZ4.
    Snappy,
}

impl CompressionType {
    /// The codec as the protocol names it.
    #[doc(hidden)]
    pub fn to_proto(self) -> proto::CompressionType {
        match self {
            Self::None => proto::CompressionType::NONE,
            Self::Lz4 => proto::CompressionType::LZ4,
            Self::Zlib => proto::CompressionType::ZLIB,
            Self::Zstd => proto::CompressionType::ZSTD,
            Self::Snappy => proto::CompressionType::SNAPPY,
        }
    }
}
