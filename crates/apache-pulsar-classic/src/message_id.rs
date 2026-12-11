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

use std::fmt;

use apache_pulsar_protocol::message_id::EntryId;

use crate::{Error, ErrorKind, Result};

/// The identifier of a message: its ledger, its entry, its partition, and its index in its batch, as Java's v4
/// `MessageId`. Opaque, comparable and serializable.
///
/// Its bytes are Java's (`MessageId.toByteArray`), so an id saved by one SDK can be restored by another. Ids order
/// by ledger, entry, partition and batch index, as Java's `compareTo` does. [`MessageId::earliest`] sorts before
/// every message's id, and [`MessageId::latest`] after.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MessageId(pub(crate) EntryId);

impl MessageId {
    /// The position before every message.
    pub fn earliest() -> MessageId {
        MessageId(EntryId::EARLIEST)
    }

    /// The position after every message.
    pub fn latest() -> MessageId {
        MessageId(EntryId::LATEST)
    }

    /// The id's bytes, to store and restore with [`MessageId::from_bytes`].
    pub fn to_bytes(&self) -> Vec<u8> {
        self.0.to_bytes()
    }

    /// Restores an id from [`MessageId::to_bytes`], or from bytes the Java client wrote. Fails with
    /// [`InvalidConfiguration`](ErrorKind::InvalidConfiguration) for bytes that aren't an id.
    pub fn from_bytes(bytes: &[u8]) -> Result<MessageId> {
        EntryId::from_bytes(bytes)
            .map(MessageId)
            .map_err(|e| Error::with_source(ErrorKind::InvalidConfiguration, "not a message id", e))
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
    use super::*;

    #[test]
    fn round_trips_prints_and_orders() {
        let lone = MessageId(EntryId { ledger_id: 7, entry_id: 9, partition: -1, batch_index: -1, batch_size: 0 });
        let batched = MessageId(EntryId { batch_index: 1, batch_size: 2, ..lone.0 });
        for id in [&lone, &batched, &MessageId::earliest(), &MessageId::latest()] {
            assert_eq!(&MessageId::from_bytes(&id.to_bytes()).unwrap(), id);
        }
        assert_eq!(lone.to_string(), "7:9:-1");
        assert_eq!(format!("{batched:?}"), "7:9:-1:1");
        assert!(MessageId::earliest() < lone && lone < batched && batched < MessageId::latest());
        assert_eq!(MessageId::from_bytes(&[0xff, 0xff]).unwrap_err().kind(), ErrorKind::InvalidConfiguration);
    }
}
