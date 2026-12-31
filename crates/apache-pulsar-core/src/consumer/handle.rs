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

//! A consumer's handle on its task, which the consumers of `apache-pulsar` wrap (docs/9-classic-api.md §7): it starts
//! the task on its loop, and passes it the application's receives, what the application does on the consumer, its
//! seeks and unsubscribes, its calls for the last message ids, whether there is a message to read, and its close.

use std::sync::Arc;
use std::time::Instant;

use apache_pulsar_protocol::consumer::{LastMessageIdsError, SeekError, UnsubscribeError};
use apache_pulsar_protocol::consumer_machine::Machine;
use apache_pulsar_protocol::message_id::EntryId;
use futures_channel::{mpsc, oneshot};

use crate::consumer::task::{Controller, Delivery, Listener, Request, Task, Updates};
use crate::consumer::writers::{Delivered, Writers};
use crate::error::{Error, ErrorKind, Result};
use crate::local::LocalClient;

/// A consumer's handle on its task, for the consumer `M` it runs. `Send + Sync`, whatever `M`, so that the
/// thread-safe API can carry it from the loop to the application.
///
/// Dropping it closes the consumer in the background; [`Handle::close`] waits for the close.
#[allow(missing_debug_implementations, reason = "its requests hold closures, and nothing prints it")]
pub struct Handle<M> {
    requests: mpsc::UnboundedSender<Request<M>>,
}

impl<M> Drop for Handle<M> {
    fn drop(&mut self) {
        let _ = self.requests.unbounded_send(Request::Close { reply: None });
    }
}

impl<M: Machine + 'static> Handle<M> {
    /// Starts `consumer`'s task on `client`'s loop, owned by the client, which closes it as it closes, and waits for
    /// the consumer to be subscribed: dropped before that, it closes the consumer. The task applies `updates` to it,
    /// registers it through `controller` if it asks to, passes the news of Failover's active consumer to `listener`,
    /// and fetches the schemas of its messages if `schemas` ([`wanted`](crate::consumer::writers::wanted)).
    pub async fn start(
        client: &LocalClient,
        consumer: M,
        updates: Updates<M>,
        controller: Option<Box<dyn Controller<M>>>,
        listener: Option<Listener>,
        schemas: bool,
    ) -> Result<Self> {
        let (requests, receiver) = mpsc::unbounded();
        let (subscribed, is_subscribed) = oneshot::channel();
        let writers = Writers::new(client.clone(), schemas);
        let task = Task::new(consumer, client.clone(), updates, controller, receiver, subscribed, writers);
        let task = task.with_listener(listener);
        let closer = requests.clone();
        let close = move || {
            let _ = closer.unbounded_send(Request::Close { reply: None });
        };
        client.adopt(close, task.run())?;
        // Dropped from here on, as by a timeout around it, a subscribe drops the handle, which closes the consumer.
        let handle = Self { requests };
        is_subscribed.await.map_err(consumer_closed)??;
        Ok(handle)
    }
}

impl<M> Handle<M> {
    /// Up to `max` messages: once there are, or at the deadline with what there is. Receives are answered in the
    /// order they came; one dropped before it completes loses no message: the next receive gets it. Fails only with
    /// [`ErrorKind::AlreadyClosed`], once the consumer is closed.
    pub async fn receive(&self, max: usize, deadline: Option<Instant>) -> Result<Vec<Delivered>> {
        let (reply, answer) = oneshot::channel();
        self.requests.unbounded_send(Request::Receive { max, deadline, reply }).map_err(consumer_closed)?;
        let mut pending = Pending { answer, requests: self.requests.clone() };
        let delivery = (&mut pending.answer).await.map_err(consumer_closed)?;
        Ok(delivery.messages)
    }

    /// Does `apply` on the consumer, in its task, with the time. Fails only with [`ErrorKind::AlreadyClosed`], once
    /// the consumer is closed. Once it is closing, `apply` is dropped undone.
    pub fn apply(&self, apply: impl FnOnce(&mut M, Instant) + Send + 'static) -> Result<()> {
        self.requests.unbounded_send(Request::Apply(Box::new(apply))).map_err(consumer_closed)
    }

    /// Does `call` on the consumer, in its task, with the time, and returns what it returns. Fails only with
    /// [`ErrorKind::AlreadyClosed`], once the consumer is closing or closed.
    pub async fn call<R: Send + 'static>(&self, call: impl FnOnce(&mut M, Instant) -> R + Send + 'static) -> Result<R> {
        let (reply, done) = oneshot::channel();
        self.apply(move |consumer, now| {
            let _ = reply.send(call(consumer, now));
        })?;
        done.await.map_err(consumer_closed)
    }

    /// Moves the consumer's subscription: `seek` starts the seek on the consumer, in its task, with the time, or
    /// refuses it. Returns how it went, once the consumer tells ([`Action::Sought`]). Fails with [`SeekError::Closed`]
    /// once the consumer is closing or closed. Where the subscription moved, the messages that the receives waiting
    /// hold, and those that come back from receives answered before, go: the next receives get what follows the seek.
    ///
    /// [`Action::Sought`]: apache_pulsar_protocol::consumer_machine::Action::Sought
    pub async fn seek(
        &self,
        seek: impl FnOnce(&mut M, Instant) -> std::result::Result<(), SeekError> + Send + 'static,
    ) -> std::result::Result<(), SeekError> {
        let (reply, sought) = oneshot::channel();
        let request = Request::Seek { seek: Box::new(seek), reply };
        self.requests.unbounded_send(request).map_err(|_| SeekError::Closed)?;
        sought.await.unwrap_or(Err(SeekError::Closed))
    }

    /// Removes the consumer's subscription: `unsubscribe` starts the unsubscribe on the consumer, in its task, with the
    /// time, or refuses it. Returns how it went, once the consumer tells ([`Action::Unsubscribed`]). Fails with
    /// [`UnsubscribeError::Closed`] once the consumer is closing or closed.
    ///
    /// [`Action::Unsubscribed`]: apache_pulsar_protocol::consumer_machine::Action::Unsubscribed
    pub async fn unsubscribe(
        &self,
        unsubscribe: impl FnOnce(&mut M, Instant) -> std::result::Result<(), UnsubscribeError> + Send + 'static,
    ) -> std::result::Result<(), UnsubscribeError> {
        let (reply, unsubscribed) = oneshot::channel();
        let request = Request::Unsubscribe { unsubscribe: Box::new(unsubscribe), reply };
        self.requests.unbounded_send(request).map_err(|_| UnsubscribeError::Closed)?;
        unsubscribed.await.unwrap_or(Err(UnsubscribeError::Closed))
    }

    /// The last message ids, each with its topic: `call` starts the call for them on the consumer, in its task, with
    /// the time, and returns its number, or refuses it. Returns what the consumer tells of it
    /// ([`Action::LastMessageIds`]). Fails with [`LastMessageIdsError::Closed`] once the consumer is closing or closed.
    ///
    /// [`Action::LastMessageIds`]: apache_pulsar_protocol::consumer_machine::Action::LastMessageIds
    pub async fn last_message_ids(
        &self,
        call: impl FnOnce(&mut M, Instant) -> std::result::Result<u64, LastMessageIdsError> + Send + 'static,
    ) -> std::result::Result<Vec<(Arc<str>, EntryId)>, LastMessageIdsError> {
        let (reply, ids) = oneshot::channel();
        let request = Request::LastMessageIds { call: Box::new(call), reply };
        self.requests.unbounded_send(request).map_err(|_| LastMessageIdsError::Closed)?;
        ids.await.unwrap_or(Err(LastMessageIdsError::Closed))
    }

    /// Whether there is a message for the next receive: one that another receive gave back, or one of the consumer's,
    /// as `has` tells. Fails only with [`ErrorKind::AlreadyClosed`], once the consumer is closing or closed.
    pub async fn has_message(&self, has: fn(&M) -> bool) -> Result<bool> {
        let (reply, answer) = oneshot::channel();
        self.requests.unbounded_send(Request::HasMessage { has, reply }).map_err(consumer_closed)?;
        answer.await.map_err(consumer_closed)
    }

    /// Closes the consumer, and waits for its close. The receives waiting fail with [`ErrorKind::AlreadyClosed`].
    /// Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        let (reply, done) = oneshot::channel();
        if self.requests.unbounded_send(Request::Close { reply: Some(reply) }).is_err() {
            // The task is gone: closed already.
            return Ok(());
        }
        done.await.unwrap_or(Ok(()))
    }
}

/// A receive's answer on its way. Dropped with the answer in, it gives the messages back, for the next receives: a
/// receive dropped before it completes loses no message.
struct Pending<M> {
    answer: oneshot::Receiver<Delivery>,
    requests: mpsc::UnboundedSender<Request<M>>,
}

impl<M> Drop for Pending<M> {
    fn drop(&mut self) {
        self.answer.close();
        if let Ok(Some(delivery)) = self.answer.try_recv() {
            let _ = self.requests.unbounded_send(Request::Return(delivery));
        }
    }
}

/// The error of an operation on a closed consumer: its task is gone, or went before answering.
fn consumer_closed<E>(_: E) -> Error {
    Error::new(ErrorKind::AlreadyClosed, "the consumer is closed")
}
