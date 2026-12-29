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

//! Layout watches (docs/6-scalable-topics.md §2).
//!
//! One watch per topic per loop, shared by the producers and consumers of the topic on the loop, and closed with
//! the last of them. It finds a broker with a standard lookup on the topic name, as the Java client does, and
//! opens a `CommandScalableTopicLookup` session there. A layout is applied only if its epoch is greater than the
//! last applied (*client-behavior* §1), or if it is a migrated topic's first layout, which has the epoch of the
//! synthetic layout it replaces (spec gap 29). After a connection loss the watch reopens its session with backoff,
//! and keeps the last layout meanwhile. Registering with the topic's controller, and creating a Stream consumer or a
//! member of a Checkpoint group, don't use the watch, but ask for the layout over a session of their own ([`latest`]).
//! A Queue consumer or a Checkpoint consumer on its own that joins a watch brings it up to date first
//! ([`Watches::open_fresh`]).
//!
//! A failure before the first layout fails whoever opened the watch, as the Java client's `DagWatchClient` does:
//! the caller of `create()` sees it, rather than a retry it can't observe.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::{Rc, Weak};
use std::time::Duration;

use apache_pulsar_core::local::jitter;
use apache_pulsar_protocol::backoff::Backoff;
use apache_pulsar_protocol::connection::{IdKind, RequestError};
use apache_pulsar_protocol::frame::Frame;
use apache_pulsar_protocol::layout::Layout;
use apache_pulsar_protocol::lookup::BrokerAddress;
use apache_pulsar_protocol::proto::base_command::Type;
use apache_pulsar_protocol::proto::{BaseCommand, CommandScalableTopicClose, CommandScalableTopicLookup};
use buffa::{EnumValue, MessageView};
use compio::runtime::JoinHandle;
use futures_channel::{mpsc, oneshot};
use futures_util::StreamExt;

use crate::conn::{ConnHandle, Push};
use crate::error::{Error, ErrorKind, Result, server_error_kind};
use crate::local;

/// Java's `DagWatchClient` reconnects from 100 ms up to 30 s.
const RECONNECT_BACKOFF: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(30));

/// The watches of one loop, by topic name as the application wrote it.
#[derive(Default)]
pub(crate) struct Watches {
    by_topic: RefCell<HashMap<String, Weak<Shared>>>,
}

/// A user's hold on a watch: the current layout, and the ones applied after it. The watch closes when its last
/// holder drops.
pub(crate) struct LayoutWatch {
    shared: Rc<Shared>,
    /// Every layout applied after the one the holder started from.
    pub(crate) updates: mpsc::UnboundedReceiver<Rc<Layout>>,
}

impl std::fmt::Debug for LayoutWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LayoutWatch").field("topic", &self.shared.topic).finish()
    }
}

/// The layouts applied after the one the holder started from: a scalable producer's updates.
impl futures_util::Stream for LayoutWatch {
    type Item = Rc<Layout>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.updates.poll_next_unpin(cx)
    }
}

impl LayoutWatch {
    /// The layout now: the last one applied.
    pub(crate) fn current(&self) -> Rc<Layout> {
        self.shared.state.borrow().layout.clone().expect("a watch is handed out once it has a layout")
    }
}

#[cfg(test)]
impl LayoutWatch {
    /// Whether the watch's task still runs.
    pub(crate) fn is_running(&self) -> bool {
        let task = self.shared.task.take();
        let running = task.as_ref().is_some_and(|task| !task.is_finished());
        self.shared.task.set(task);
        running
    }
}

/// A watch. Dropping it, with its last holder, cancels its task, which closes its session as it goes.
struct Shared {
    topic: String,
    state: RefCell<State>,
    task: Cell<Option<JoinHandle<()>>>,
}

#[derive(Default)]
struct State {
    layout: Option<Rc<Layout>>,
    subscribers: Vec<mpsc::UnboundedSender<Rc<Layout>>>,
    /// Openers waiting for the first layout.
    waiters: Vec<oneshot::Sender<Result<()>>>,
}

/// A session open on a connection. Dropping it closes it there.
struct Session {
    connection: ConnHandle,
    id: u64,
}

impl Drop for Session {
    fn drop(&mut self) {
        let close = BaseCommand {
            r#type: Type::SCALABLE_TOPIC_CLOSE.into(),
            scalableTopicClose: CommandScalableTopicClose { session_id: self.id, ..Default::default() }.into(),
            ..Default::default()
        };
        // Best effort: a connection that is gone has closed the session with it.
        let _ = self.connection.send(close);
        self.connection.unregister(IdKind::Session, self.id);
    }
}

impl Watches {
    /// Opens a watch on `topic`, or joins the loop's watch on it, and returns once there is a layout.
    pub(crate) async fn open(&self, client: &local::PulsarClient, topic: &str) -> Result<LayoutWatch> {
        let existing = self.by_topic.borrow().get(topic).and_then(Weak::upgrade);
        let shared = match existing {
            Some(shared) => shared,
            None => {
                let shared = Rc::new(Shared {
                    topic: topic.to_string(),
                    state: RefCell::new(State::default()),
                    task: Cell::new(None),
                });
                let task = compio::runtime::spawn(run(Rc::downgrade(&shared), client.clone(), topic.to_string()));
                shared.task.set(Some(task));
                self.by_topic.borrow_mut().insert(topic.to_string(), Rc::downgrade(&shared));
                shared
            }
        };
        // Wait for the first layout, unless there is one already.
        let waiting = {
            let mut state = shared.state.borrow_mut();
            match state.layout {
                Some(_) => None,
                None => {
                    let (ready, first) = oneshot::channel();
                    state.waiters.push(ready);
                    Some(first)
                }
            }
        };
        if let Some(first) = waiting {
            // The answer comes: the waiters are the watch's, and this opener holds it.
            if let Err(error) = first.await.expect("a watch answers its openers") {
                // A failed watch is not reused: the next opener starts a new one.
                let failed = Rc::downgrade(&shared);
                self.by_topic.borrow_mut().retain(|_, watch| !watch.ptr_eq(&failed));
                return Err(error);
            }
        }
        let (subscriber, updates) = mpsc::unbounded();
        shared.state.borrow_mut().subscribers.push(subscriber);
        Ok(LayoutWatch { shared, updates })
    }

    /// As [`Watches::open`], but asks the broker for the layout if the watch is there already. That one may be behind,
    /// and a consumer takes the segments missing from its first layout for new ones, to read from their start. The
    /// watch applies the answer only if it supersedes its layout. The holder then gets it as an update too, which
    /// changes nothing.
    pub(crate) async fn open_fresh(&self, client: &local::PulsarClient, topic: &str) -> Result<LayoutWatch> {
        let joins = self.by_topic.borrow().get(topic).is_some_and(|watch| watch.strong_count() > 0);
        let watch = self.open(client, topic).await?;
        if joins {
            apply_layout(&watch.shared, latest_with_retries(client, topic).await?);
        }
        Ok(watch)
    }
}

/// The layout of `topic` as the broker at `address`, found by a lookup of the topic, gives it now, over a session of
/// its own, closed once it answers. The loop's watch may hold an older one: a controller that moves changes the
/// layout's controller URL, but not its epoch, so the watch neither hears of it nor would apply it.
pub(crate) async fn latest(client: &local::PulsarClient, topic: &str, address: &BrokerAddress) -> Result<Layout> {
    let (_session, mut pushes) = open_session(client, topic, address).await?;
    let frame = match compio::time::timeout(client.operation_timeout(), pushes.next()).await {
        Ok(Some(Push::Command(frame))) => frame,
        Ok(Some(Push::Closed(error))) => return Err(error),
        Ok(None) => return Err(Error::new(ErrorKind::NotConnected, "the connection closed")),
        Err(_) => return Err(Error::new(ErrorKind::Timeout, format!("no layout for {topic} within the timeout"))),
    };
    read(topic, topic, &frame)?.ok_or_else(|| malformed("no layout in it"))
}

/// As [`latest`], looking the topic up too, and asking again with backoff if a connection fails, until the operation
/// timeout: a consumer that joins a watch has a layout already, so a drop alone doesn't fail it.
async fn latest_with_retries(client: &local::PulsarClient, topic: &str) -> Result<Layout> {
    let mut last = None;
    let asking = async {
        let mut backoff = Backoff::default();
        loop {
            let asked = async { latest(client, topic, &client.lookup(topic).await?).await };
            match asked.await {
                // A connection that isn't ready within the connect timeout fails with `Timeout`.
                Err(error)
                    if matches!(error.kind(), ErrorKind::Connect | ErrorKind::NotConnected | ErrorKind::Timeout) =>
                {
                    let delay = backoff.next_delay(jitter());
                    tracing::debug!(%topic, %error, ?delay, "no layout, asking again");
                    last = Some(error);
                    compio::time::sleep(delay).await;
                }
                result => return result,
            }
        }
    };
    compio::time::timeout(client.operation_timeout(), asking).await.unwrap_or_else(|_| {
        let why = last.map(|error| format!(": {error}")).unwrap_or_default();
        Err(Error::new(ErrorKind::Timeout, format!("no layout for {topic} within the timeout{why}")))
    })
}

/// How a session ended.
enum Ended {
    /// It can't be established: fatal before the first layout.
    Failed(Error),
    /// The connection closed after the session was established, or while establishing it after the first
    /// layout: open it again.
    Lost(Error),
}

async fn run(shared: Weak<Shared>, client: local::PulsarClient, topic: String) {
    let mut backoff = Backoff::new(RECONNECT_BACKOFF.0, RECONNECT_BACKOFF.1);
    loop {
        let ended = session(&shared, &client, &topic, &mut backoff).await;
        let Some(watch) = shared.upgrade() else { return };
        let established = watch.state.borrow().layout.is_some();
        match ended {
            Ended::Failed(error) | Ended::Lost(error) if !established => {
                for waiter in watch.state.borrow_mut().waiters.drain(..) {
                    let _ = waiter.send(Err(error.clone()));
                }
                return;
            }
            // After the first layout every failure is retried, as in Java: the holders keep the last layout.
            Ended::Failed(error) | Ended::Lost(error) => {
                if client.is_closed() {
                    return;
                }
                drop(watch);
                let delay = backoff.next_delay(jitter());
                tracing::info!(%topic, %error, ?delay, "layout watch lost its session, reopening it");
                compio::time::sleep(delay).await;
            }
        }
    }
}

/// Opens a session and serves its updates until it ends.
async fn session(shared: &Weak<Shared>, client: &local::PulsarClient, topic: &str, backoff: &mut Backoff) -> Ended {
    let opened = async { open_session(client, topic, &client.lookup(topic).await?).await };
    // Closed as it drops, however the session ends.
    let (_session, mut pushes) = match opened.await {
        Ok(opened) => opened,
        Err(error) if error.kind() == ErrorKind::UnsupportedBroker => return Ended::Failed(error),
        Err(error) => return Ended::Lost(error),
    };
    let operation_timeout = client.operation_timeout();
    loop {
        let waiting_for_first = shared.upgrade().is_some_and(|w| w.state.borrow().layout.is_none());
        let push = if waiting_for_first {
            // Nothing bounds the first answer but this: a broker that never answers must not hang create().
            match compio::time::timeout(operation_timeout, pushes.next()).await {
                Ok(push) => push,
                Err(_) => {
                    let error = Error::new(ErrorKind::Timeout, format!("no layout for {topic} within the timeout"));
                    return Ended::Failed(error);
                }
            }
        } else {
            pushes.next().await
        };
        let Some(watch) = shared.upgrade() else { return Ended::Lost(Error::closed()) };
        // Without a word, the connection's task went.
        let Some(push) = push else { return Ended::Lost(Error::new(ErrorKind::NotConnected, "the connection closed")) };
        match push {
            Push::Command(frame) => match apply(&watch, topic, &frame) {
                Ok(()) => backoff.reset(),
                Err(error) if watch.state.borrow().layout.is_none() => return Ended::Failed(error),
                // After the first layout, a broker-side error on the session is transient, as in Java: the
                // connection-closed path takes it from here.
                Err(error) => tracing::warn!(%topic, %error, "layout watch error"),
            },
            Push::Closed(error) => return Ended::Lost(error),
        }
    }
}

/// Opens a session on `address`, the broker that serves `topic`, if it supports scalable topics (C15), and asks for the
/// topic's layout there.
async fn open_session(
    client: &local::PulsarClient,
    topic: &str,
    address: &BrokerAddress,
) -> Result<(Session, mpsc::UnboundedReceiver<Push>)> {
    let connection = client.connection(address).await?;
    if !connection.broker().features.scalable_topics {
        return Err(Error::new(
            ErrorKind::UnsupportedBroker,
            format!("the broker at {} does not support scalable topics", address.physical),
        ));
    }
    let (id, pushes) = connection.register(IdKind::Session).await?;
    let session = Session { connection, id };
    let lookup = BaseCommand {
        r#type: Type::SCALABLE_TOPIC_LOOKUP.into(),
        scalableTopicLookup: CommandScalableTopicLookup {
            session_id: id,
            topic: topic.to_string(),
            create_if_missing: Some(true),
            ..Default::default()
        }
        .into(),
        ..Default::default()
    };
    session.connection.send(lookup)?;
    Ok((session, pushes))
}

/// Applies a `CommandScalableTopicUpdate`, the only command pushed to a session: a newer layout reaches every
/// holder; an error fails the session.
fn apply(watch: &Shared, topic: &str, frame: &Frame) -> Result<()> {
    let known = watch.state.borrow().layout.clone();
    if let Some(layout) = read(topic, known.as_ref().map_or(topic, |layout| layout.topic()), frame)? {
        apply_layout(watch, layout);
    }
    Ok(())
}

/// Applies `layout` if it supersedes the watch's.
fn apply_layout(watch: &Shared, layout: Layout) {
    let topic = &watch.topic;
    let mut state = watch.state.borrow_mut();
    if let Some(current) = &state.layout
        && !layout.supersedes(current)
    {
        tracing::debug!(%topic, epoch = layout.epoch(), current = current.epoch(), "stale layout ignored");
        return;
    }
    tracing::info!(topic = %layout.topic(), epoch = layout.epoch(), active = layout.active().count(), "layout applied");
    let layout = Rc::new(layout);
    state.layout = Some(layout.clone());
    state.subscribers.retain(|subscriber| subscriber.unbounded_send(layout.clone()).is_ok());
    for waiter in state.waiters.drain(..) {
        let _ = waiter.send(Ok(()));
    }
}

/// The layout in a `CommandScalableTopicUpdate` for `topic`, if it has one, or the broker's error. It has the name the
/// broker resolved the topic to: `known`, unless the update gives it.
fn read(topic: &str, known: &str, frame: &Frame) -> Result<Option<Layout>> {
    let command = frame.command_view().map_err(malformed)?;
    let Some(update) = command.scalableTopicUpdate.as_option() else { return Ok(None) };
    if let Some(error) = update.error {
        let message = update.message.unwrap_or_default();
        let code = EnumValue::Known(error);
        return Err(Error::with_source(
            server_error_kind(code),
            format!("scalable topic lookup of {topic} failed: {error:?}: {message}"),
            RequestError::Server { error: code, message: message.to_string() },
        ));
    }
    let Some(dag) = update.dag.as_option() else { return Ok(None) };
    let dag = dag.to_owned_message().map_err(malformed)?;
    Layout::from_dag(&dag, update.resolved_topic_name.unwrap_or(known)).map(Some).map_err(malformed)
}

/// An update the client can't make sense of.
fn malformed(error: impl std::fmt::Display) -> Error {
    Error::new(ErrorKind::Other, format!("a malformed layout update: {error}"))
}

#[cfg(test)]
mod tests {
    use apache_pulsar_protocol::frame::{FrameDecoder, encode_command};
    use apache_pulsar_protocol::proto::{
        CommandScalableTopicUpdate, ScalableTopicDAG, SegmentInfoProto, SegmentState, ServerError,
    };

    use super::*;

    /// A `CommandScalableTopicUpdate` with `dag`, for `topic://t/n/x`.
    fn update(dag: ScalableTopicDAG) -> Frame {
        frame(CommandScalableTopicUpdate {
            dag: dag.into(),
            resolved_topic_name: Some("topic://t/n/x".into()),
            ..Default::default()
        })
    }

    /// `update`, as the broker sends it.
    fn frame(update: CommandScalableTopicUpdate) -> Frame {
        let command = BaseCommand {
            r#type: Type::SCALABLE_TOPIC_UPDATE.into(),
            scalableTopicUpdate: update.into(),
            ..Default::default()
        };
        let mut bytes = bytes::BytesMut::new();
        encode_command(&command, &mut bytes).unwrap();
        FrameDecoder::default().decode(&mut bytes).unwrap().unwrap()
    }

    /// A refused lookup keeps the broker's code, which a registration's error is made of.
    #[test]
    fn a_refused_lookup_keeps_the_brokers_code() {
        let watch = Shared { topic: "topic://t/n/x".into(), state: RefCell::default(), task: Cell::new(None) };
        let refused = CommandScalableTopicUpdate {
            error: Some(ServerError::TopicNotFound),
            message: Some("gone".into()),
            ..Default::default()
        };
        let error = apply(&watch, &watch.topic, &frame(refused)).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(error.server_error(), Some((ServerError::TopicNotFound, "gone".into())));
    }

    /// A layout with a segment off the hash ring is refused, and changes nothing.
    #[test]
    fn a_malformed_layout_is_refused() {
        let watch = Shared { topic: "topic://t/n/x".into(), state: RefCell::default(), task: Cell::new(None) };
        let off_ring = SegmentInfoProto { hash_end: 0x1_0000, state: SegmentState::ACTIVE, ..Default::default() };
        let dag = ScalableTopicDAG { epoch: 1, segments: vec![off_ring], ..Default::default() };
        let error = apply(&watch, &watch.topic, &update(dag)).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Other);
        assert!(error.to_string().contains("outside the 16-bit ring"), "{error}");
        assert!(watch.state.borrow().layout.is_none());
    }

    /// A migrated topic's first layout replaces its synthetic one, though the 5.0.1 broker gives both epoch 0, and the
    /// synthetic one, sent again, doesn't replace it back.
    #[test]
    fn a_migration_replaces_the_synthetic_layout() {
        let watch = Shared { topic: "persistent://t/n/x".into(), state: RefCell::default(), task: Cell::new(None) };
        let legacy = |state| SegmentInfoProto {
            legacy_topic_name: Some("persistent://t/n/x".into()),
            hash_end: 0xffff,
            state,
            ..Default::default()
        };
        let child = SegmentInfoProto {
            segment_id: 1,
            hash_end: 0xffff,
            state: SegmentState::ACTIVE,
            parent_ids: vec![0],
            ..Default::default()
        };
        let synthetic = ScalableTopicDAG { segments: vec![legacy(SegmentState::ACTIVE)], ..Default::default() };
        let migrated = ScalableTopicDAG { segments: vec![legacy(SegmentState::SEALED), child], ..Default::default() };
        for (dag, active) in [(synthetic.clone(), 0), (migrated, 1), (synthetic, 1)] {
            apply(&watch, &watch.topic, &update(dag)).unwrap();
            let layout = watch.state.borrow().layout.clone().unwrap();
            assert_eq!(layout.active().map(|s| s.id).collect::<Vec<_>>(), [active]);
        }
    }
}
