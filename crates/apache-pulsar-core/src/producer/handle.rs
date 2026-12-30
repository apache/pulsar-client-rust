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

//! A producer's handle on its task, which the producers of both APIs wrap (docs/9-classic-api.md §7): it starts the
//! task on its loop, and passes it the application's messages, under the client's memory limit, its flushes and its
//! close.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use apache_pulsar_protocol::producer::{Machine, OutgoingMessage};
use futures_channel::{mpsc, oneshot};

use crate::error::{Error, ErrorKind, Result};
use crate::local::LocalClient;
use crate::memory::{MemoryLimit, PER_MESSAGE_OVERHEAD};
use crate::producer::task::{Request, Task, Updates};

/// A producer's handle on its task. `Send + Sync` for an `Id` that is `Send`, so that the thread-safe API can carry
/// it from the loop to the application. `Id` is what a send completes with: the producer's [`Machine::Id`].
///
/// Dropping it closes the producer in the background; [`Handle::close`] waits for the close.
#[derive(Debug)]
pub struct Handle<Id> {
    requests: mpsc::UnboundedSender<Request<Id>>,
    last_sequence: Arc<AtomicI64>,
    /// The name the broker confirmed.
    name: Option<String>,
    memory: Arc<MemoryLimit>,
    block_if_queue_full: bool,
}

impl<Id> Drop for Handle<Id> {
    fn drop(&mut self) {
        let _ = self.requests.unbounded_send(Request::Close { reply: None });
    }
}

impl<Id> Handle<Id> {
    /// Starts `producer`'s task on `client`'s loop, owned by the client, which closes it as it closes, and waits for
    /// the producer to be created: dropped before that, it closes the producer. Its messages take room under the
    /// client's memory limit: at the limit, a send waits for room with `block_if_queue_full`, and fails without.
    pub async fn start<M>(
        client: &LocalClient,
        producer: M,
        updates: Updates<M>,
        block_if_queue_full: bool,
    ) -> Result<Self>
    where
        M: Machine<Id = Id> + 'static,
        Id: Clone + 'static,
    {
        let (requests, receiver) = mpsc::unbounded();
        let (created, is_created) = oneshot::channel();
        let last_sequence = Arc::new(AtomicI64::new(-1));
        let task = Task::new(producer, client.clone(), updates, receiver, last_sequence.clone(), created);
        let closer = requests.clone();
        let close = move || {
            let _ = closer.unbounded_send(Request::Close { reply: None });
        };
        client.adopt(close, task.run())?;
        // Dropped from here on, as by a timeout around it, a create drops the handle, which closes the producer.
        let memory = client.memory().clone();
        let mut handle = Self { requests, last_sequence, name: None, memory, block_if_queue_full };
        handle.name = is_created.await.map_err(producer_closed)??;
        Ok(handle)
    }

    /// The producer's name, as the broker confirmed it: the one given, or one the broker picked.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// The highest sequence id the brokers confirmed so far, or the initial one; -1 before any.
    pub fn last_sequence_id(&self) -> i64 {
        self.last_sequence.load(Ordering::Acquire)
    }

    /// Queues a message on the task, once it has room under the memory limit, and waits for it to be stored. With
    /// `flush`, its batch goes out at once.
    pub async fn send(&self, message: OutgoingMessage, flush: bool) -> Result<Id> {
        let room = message.payload.len() as u64 + PER_MESSAGE_OVERHEAD;
        let room = self.memory.reserve(room, self.block_if_queue_full).await?;
        let (reply, done) = oneshot::channel();
        // A request the task never takes gives its room back as it drops.
        let request = Request::Send { message, publish_time: now_millis(), room, flush, reply };
        self.requests.unbounded_send(request).map_err(producer_closed)?;
        done.await.map_err(producer_closed)?
    }

    /// Waits for every message sent before the call to be stored, and fails with the first failure among them, or
    /// with [`ErrorKind::AlreadyClosed`] once the producer is closed. The open batches go out at once.
    pub async fn flush(&self) -> Result<()> {
        let (reply, done) = oneshot::channel();
        self.requests.unbounded_send(Request::Flush { reply }).map_err(producer_closed)?;
        done.await.map_err(producer_closed)?
    }

    /// Closes the producer, and waits for its close. Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        let (reply, done) = oneshot::channel();
        if self.requests.unbounded_send(Request::Close { reply: Some(reply) }).is_err() {
            // The task is gone: closed already.
            return Ok(());
        }
        done.await.unwrap_or(Ok(()))
    }
}

/// The error of an operation on a closed producer: its task is gone, or went before answering.
fn producer_closed<E>(_: E) -> Error {
    Error::new(ErrorKind::AlreadyClosed, "the producer is closed")
}

/// Milliseconds since the epoch: a message's publish time.
fn now_millis() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}
