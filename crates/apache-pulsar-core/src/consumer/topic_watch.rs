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

//! The watch on the topics that match a classic consumer's pattern ([`Action::WatchTopics`], docs/9-classic-api.md
//! §6.3).
//!
//! It is open on the connection to a broker that a lookup finds, as Java's is: Pulsar's proxy lists topics, but doesn't
//! watch them. There, `CommandWatchTopicList` opens it, and asks for its topics again once it is open. What the broker
//! tells goes to the consumer as [`WatchEvent`]s. A watch that goes is closed at the broker at once, answered or not,
//! unless the broker refused it.
//!
//! [`Action::WatchTopics`]: apache_pulsar_protocol::consumer_machine::Action::WatchTopics

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use apache_pulsar_protocol::connection::{IdKind, RequestError};
use apache_pulsar_protocol::consumer_machine::WatchEvent;
use apache_pulsar_protocol::frame::Frame;
use apache_pulsar_protocol::producer::RegisterError;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::{
    BaseCommand, CommandWatchTopicList, CommandWatchTopicListClose, CommandWatchTopicListSuccess, ServerError,
};
use apache_pulsar_protocol::topic_list::ListTopics;
use buffa::{EnumValue, MessageView};
use futures_channel::mpsc;
use futures_util::StreamExt;

use crate::conn::{ConnHandle, Push};
use crate::error::{Error, ErrorKind, Result};
use crate::local::LocalClient;

/// What a broker is asked: its answer, with the watch if this opens it.
type Asking = Pin<Box<dyn Future<Output = Result<(Option<Session>, CommandWatchTopicListSuccess)>>>>;

/// See the module documentation.
#[derive(Default)]
pub(crate) struct TopicWatch {
    asking: Option<Asking>,
    /// The watch, once it is open.
    session: Option<Session>,
}

/// A watch on the connection where a broker was asked for it. Dropping it closes it there.
struct Session {
    connection: ConnHandle,
    id: u64,
    pushes: mpsc::UnboundedReceiver<Push>,
    /// The broker has none.
    refused: bool,
}

impl Drop for Session {
    fn drop(&mut self) {
        let id = self.id;
        if !self.refused {
            // Nothing waits for the answer. A connection that is gone took the watch with it.
            self.connection.send_request(move |request_id| close_command(id, request_id));
        }
        self.connection.unregister(IdKind::Watch, id);
    }
}

impl TopicWatch {
    /// Opens a watch on the topics of `listing`, or asks for them again if it is open.
    pub(crate) fn ask(&mut self, client: &LocalClient, listing: ListTopics) {
        let client = client.clone();
        let session = self.session.as_ref().map(|session| (session.connection.clone(), session.id));
        self.asking = Some(Box::pin(async move {
            let pattern = listing.pattern.clone();
            let answer = match session {
                Some((connection, id)) => ask(&connection, id, listing).await.map(|success| (None, success)),
                None => open(&client, listing).await.map(|(session, success)| (Some(session), success)),
            };
            answer.inspect_err(|error| tracing::info!(%pattern, %error, "the watch on the topics failed"))
        }));
    }

    /// The next thing that the watch tells.
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<WatchEvent> {
        // Before the updates: the broker sends those that it kept meanwhile right behind the answer.
        if let Some(asking) = &mut self.asking
            && let Poll::Ready(answer) = asking.as_mut().poll(cx)
        {
            self.asking = None;
            return Poll::Ready(self.answered(answer));
        }
        let Some(session) = &mut self.session else { return Poll::Pending };
        let Poll::Ready(push) = session.pushes.poll_next_unpin(cx) else { return Poll::Pending };
        Poll::Ready(match push {
            Some(Push::Command(frame)) => update(&frame),
            // The connection closed.
            _ => self.lost(),
        })
    }

    fn answered(&mut self, answer: Result<(Option<Session>, CommandWatchTopicListSuccess)>) -> WatchEvent {
        match answer {
            Ok((opened, success)) => {
                self.session = opened.or(self.session.take());
                let connection = &self.session.as_ref().expect("the watch that answered").connection;
                let rechecks = connection.broker().features.topic_watcher_reconcile;
                WatchEvent::Listed { topics: success.topic, hash: success.topics_hash, rechecks }
            }
            Err(error) => match RegisterError::from(error) {
                RegisterError::Server { error, .. } => WatchEvent::Refused(error),
                RegisterError::Connection(_) | RegisterError::Unavailable(_) => self.lost(),
            },
        }
    }

    fn lost(&mut self) -> WatchEvent {
        *self = Self::default();
        WatchEvent::Lost
    }
}

/// Opens a watch where a lookup finds a broker for it.
async fn open(client: &LocalClient, listing: ListTopics) -> Result<(Session, CommandWatchTopicListSuccess)> {
    let address = client.lookup(&listing.lookup_topic()).await?;
    let connection = client.connection(&address).await?;
    if !connection.broker().features.topic_watchers {
        // One that is older, or that doesn't evaluate patterns, which refuses it so.
        let message = "the broker doesn't watch topics".into();
        return Err(RequestError::Server { error: EnumValue::Known(ServerError::NotAllowedError), message }.into());
    }
    let (id, pushes) = connection.register(IdKind::Watch).await?;
    let mut session = Session { connection, id, pushes, refused: false };
    let answer = ask(&session.connection, id, listing).await;
    session.refused = answer.as_ref().is_err_and(|error| error.server_error().is_some());
    Ok((session, answer?))
}

/// Asks for the topics of the watch `id`, which opens it if it isn't.
async fn ask(connection: &ConnHandle, id: u64, listing: ListTopics) -> Result<CommandWatchTopicListSuccess> {
    success(&connection.request(move |request_id| watch_command(listing, id, request_id)).await?)
}

fn watch_command(listing: ListTopics, watcher_id: u64, request_id: u64) -> BaseCommand {
    let watch = CommandWatchTopicList {
        request_id,
        watcher_id,
        namespace: listing.namespace,
        topics_pattern: listing.pattern,
        topics_hash: listing.hash,
        ..Default::default()
    };
    BaseCommand { r#type: Type::WATCH_TOPIC_LIST.into(), watchTopicList: watch.into(), ..Default::default() }
}

fn close_command(watcher_id: u64, request_id: u64) -> BaseCommand {
    let close = CommandWatchTopicListClose { request_id, watcher_id, ..Default::default() };
    BaseCommand { r#type: Type::WATCH_TOPIC_LIST_CLOSE.into(), watchTopicListClose: close.into(), ..Default::default() }
}

/// The broker's answer to `CommandWatchTopicList`.
fn success(frame: &Frame) -> Result<CommandWatchTopicListSuccess> {
    let command = frame.command_view().ok().and_then(|view| view.to_owned_message().ok()).unwrap_or_default();
    let success = command.watchTopicListSuccess.into_option();
    success.ok_or_else(|| Error::new(ErrorKind::Other, "the broker's answer has no topics"))
}

/// The changes in a `CommandWatchTopicUpdate`, all that a broker pushes to a watch.
fn update(frame: &Frame) -> WatchEvent {
    let command = frame.command_view().ok().and_then(|view| view.to_owned_message().ok()).unwrap_or_default();
    let update = command.watchTopicUpdate.into_option().unwrap_or_default();
    WatchEvent::Changed { added: update.new_topics, removed: update.deleted_topics, hash: update.topics_hash }
}

#[cfg(test)]
mod tests {
    use apache_pulsar_protocol::frame::{FrameDecoder, encode_command};
    use apache_pulsar_protocol::proto::CommandWatchTopicUpdate;
    use bytes::BytesMut;

    use super::*;

    fn frame(command: BaseCommand) -> Frame {
        let mut bytes = BytesMut::new();
        encode_command(&command, &mut bytes).unwrap();
        FrameDecoder::default().decode(&mut bytes).unwrap().unwrap()
    }

    fn names(topics: &[&str]) -> Vec<String> {
        topics.iter().map(|topic| topic.to_string()).collect()
    }

    const ORDERS: &str = "persistent://acme/sales/orders";

    /// The broker's answer to `CommandWatchTopicList`. Any other is an error.
    #[test]
    fn topic_lists() {
        let told = CommandWatchTopicListSuccess { topic: names(&[ORDERS]), ..Default::default() };
        let kind = Type::WATCH_TOPIC_LIST_SUCCESS.into();
        let command = BaseCommand { r#type: kind, watchTopicListSuccess: told.clone().into(), ..Default::default() };
        assert_eq!(success(&frame(command)).unwrap(), told);
        let other = frame(BaseCommand { r#type: Type::SUCCESS.into(), ..Default::default() });
        assert_eq!(success(&other).unwrap_err().kind(), ErrorKind::Other);
    }

    /// Java `TopicListWatcherTest.testWatcherCallsListenerOnUpdate`: what an update tells.
    #[test]
    fn topic_updates() {
        const RETURNS: &str = "persistent://acme/sales/returns";
        let (new_topics, deleted_topics, topics_hash) = (names(&[RETURNS]), names(&[ORDERS]), "f33d".into());
        let told = CommandWatchTopicUpdate { new_topics, deleted_topics, topics_hash, ..Default::default() };
        let kind = Type::WATCH_TOPIC_UPDATE.into();
        let told = frame(BaseCommand { r#type: kind, watchTopicUpdate: told.into(), ..Default::default() });
        let (added, removed, hash) = (names(&[RETURNS]), names(&[ORDERS]), "f33d".into());
        assert_eq!(update(&told), WatchEvent::Changed { added, removed, hash });
    }
}
