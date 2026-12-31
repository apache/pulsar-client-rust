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

//! The client of one event loop, `!Send`: its connections, lookups, partition counts and schemas, and the tasks of
//! its producers and consumers (docs/2-architecture.md §4.2). Each API's local client is a handle on one
//! (docs/9-classic-api.md §4).
//!
//! Create it inside a compio runtime. It spawns its tasks on that runtime only.

use std::any::{Any, TypeId};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};
use std::thread::ThreadId;
use std::time::Instant;

use compio::runtime::JoinHandle;

use apache_pulsar_protocol::backoff::{Backoff, last_try};
use apache_pulsar_protocol::connection::RequestError;
use apache_pulsar_protocol::frame::Frame;
use apache_pulsar_protocol::lookup::{BrokerAddress, HostPort, Lookup, LookupStep, ServiceUrl};
use apache_pulsar_protocol::proto::{
    self, BaseCommand, CommandGetSchema, CommandGetTopicsOfNamespace, CommandPartitionedTopicMetadata, KeyValue,
    ServerError, base_command::Type as CommandType, command_partitioned_topic_metadata_response::LookupType,
};
use apache_pulsar_protocol::topic_list::{ListTopics, TopicList};
use buffa::{EnumValue, MessageView};

use crate::config::ClientConfig;
use crate::conn::ConnHandle;
use crate::error::{Error, ErrorKind, Result};
use crate::memory::MemoryLimit;
use crate::pool::Pool;

/// Asks a producer's or consumer's task to close.
type Close = Box<dyn Fn()>;

/// The client of one event loop. Cheap to clone; clones are the same client.
#[derive(Clone)]
pub struct LocalClient {
    inner: Rc<Inner>,
}

struct Inner {
    pool: Pool,
    /// What each API keeps on the loop, by type: see [`LocalClient::extension`].
    extensions: RefCell<HashMap<TypeId, Rc<dyn Any>>>,
    /// The producers' and consumers' tasks, with the way to ask each to close.
    tasks: RefCell<Vec<(Close, JoinHandle<()>)>>,
    closed: Cell<bool>,
    /// The next service URL host to try first.
    next_host: Cell<usize>,
    next_producer_id: Cell<u64>,
}

impl std::fmt::Debug for LocalClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalClient").field("pool", &self.inner.pool).finish()
    }
}

impl LocalClient {
    pub fn new(config: ClientConfig) -> Self {
        Self {
            inner: Rc::new(Inner {
                pool: Pool::new(Rc::new(config)),
                extensions: RefCell::new(HashMap::new()),
                tasks: RefCell::new(Vec::new()),
                closed: Cell::new(false),
                next_host: Cell::new(0),
                next_producer_id: Cell::new(0),
            }),
        }
    }

    /// Closes the producers and consumers, then every connection. Later operations fail with
    /// [`ErrorKind::AlreadyClosed`]. Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        if self.inner.closed.replace(true) {
            return Ok(());
        }
        let tasks = std::mem::take(&mut *self.inner.tasks.borrow_mut());
        for (close, _) in &tasks {
            close();
        }
        for (_, task) in tasks {
            let _ = task.await;
        }
        self.inner.pool.close().await;
        Ok(())
    }

    /// Runs a producer's or consumer's task on this loop, owned by the client, which calls `close` to close it on
    /// close.
    pub fn adopt(&self, close: impl Fn() + 'static, task: impl Future<Output = ()> + 'static) -> Result<()> {
        self.check_open()?;
        let mut tasks = self.inner.tasks.borrow_mut();
        tasks.retain(|(_, task)| !task.is_finished());
        tasks.push((Box::new(close), compio::runtime::spawn(wake_from_any_thread(task))));
        Ok(())
    }

    /// The id of a new producer, its own on every connection of this client. It keeps it for good: a broker takes a
    /// producer for one that comes back, and not for another of its name, by its id, its connection and its epoch.
    pub fn new_producer_id(&self) -> u64 {
        self.inner.next_producer_id.replace(self.inner.next_producer_id.get() + 1)
    }

    pub fn memory(&self) -> &Arc<MemoryLimit> {
        &self.inner.pool.config().memory
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.get()
    }

    fn check_open(&self) -> Result<()> {
        if self.is_closed() { Err(Error::closed()) } else { Ok(()) }
    }

    /// Finds the broker that serves `topic`, retrying with backoff, across the service URL's hosts, until the operation
    /// timeout: after the failures of a connection, and the refusals of a broker that can pass, as while it can't read
    /// its metadata.
    pub async fn lookup(&self, topic: &str) -> Result<BrokerAddress> {
        let tls = self.inner.pool.config().service.tls;
        let lookup = |host| self.lookup_from(topic, Lookup::new(topic, host, tls));
        self.on_service(&format!("lookup of {topic}"), Error::can_pass, lookup).await
    }

    /// The schema of `topic` at `version`, from a broker of the service URL, as Java asks for it: `None` if the topic
    /// has no schema of that version, as Java reads the broker's `TopicNotFound`. Retries connection failures as a
    /// lookup does, but not the broker's: a message waits for its schema, and those behind it, so that one version that
    /// the broker lost would hold up each message of it for the operation timeout.
    pub async fn schema(&self, topic: &str, version: &[u8]) -> Result<Option<proto::Schema>> {
        self.on_service(&format!("the schema of {topic}"), Error::is_retryable, |host| async move {
            let (topic, version) = (topic.to_string(), version.to_vec());
            let command = move |request_id| get_schema_command(topic, version, request_id);
            self.ask(&BrokerAddress::direct(host), command, schema_response).await
        })
        .await
    }

    /// How many partitions `topic` has, from a broker of the service URL: 0 for a topic that isn't partitioned. For a
    /// topic that doesn't exist, the broker creates it if `create`, as its namespace's policies say: Java's client asks
    /// so for a new producer or consumer, and not to look the count up again. Retries as a lookup does. A refusal names
    /// the topic, and so does a timeout.
    pub async fn partitions(&self, topic: &str, create: bool) -> Result<u32> {
        self.on_service(&format!("the partitions of {topic}"), Error::can_pass, |host| async move {
            let asked = topic.to_string();
            let command = move |request_id| partitions_command(asked, create, request_id);
            self.ask(&BrokerAddress::direct(host), command, |frame| partitions_response(topic, frame)).await
        })
        .await
    }

    /// The topics that `listing` asks for, from a broker of the service URL. Retries as a lookup does. The
    /// non-persistent topics are those that this broker has: another may have others.
    pub async fn topics(&self, listing: &ListTopics) -> Result<TopicList> {
        self.on_service(&format!("the topics of {}", listing.namespace), Error::can_pass, |host| async move {
            let listing = listing.clone();
            let command = move |request_id| topics_command(listing, request_id);
            self.ask(&BrokerAddress::direct(host), command, topics_response).await
        })
        .await
    }

    /// Runs `attempt` on a host of the service URL, and again with backoff, across the hosts, while it fails with an
    /// error that `again` finds worth it, or until each host in turn refused the connection for good. The operation
    /// timeout ends it, with one more try just before. `what` names the attempt for the timeout's error.
    async fn on_service<T, F: Future<Output = Result<T>>>(
        &self,
        what: &str,
        again: fn(&Error) -> bool,
        attempt: impl Fn(HostPort) -> F,
    ) -> Result<T> {
        self.check_open()?;
        let config = self.inner.pool.config();
        let (hosts, started) = (&config.service.hosts, Instant::now());
        let last = started + last_try(config.operation_timeout, jitter());
        let (mut failure, mut refusals) = (None, 0);
        let trying = async {
            let mut backoff = Backoff::default();
            loop {
                let index = self.inner.next_host.get() % hosts.len();
                let host = hosts[index].clone();
                let error = match attempt(host.clone()).await {
                    Ok(found) => return Ok(found),
                    Err(error) => error,
                };
                refusals = if error.refused_connection().is_some() { refusals + 1 } else { 0 };
                if !again(&error) && !(1..hosts.len()).contains(&refusals) {
                    return Err(error);
                }
                // Start the next attempt, and the next lookup, at another host.
                self.inner.next_host.set(index + 1);
                let (now, delay) = (Instant::now(), backoff.next_delay(jitter()));
                let delay = if now < last { delay.min(last - now) } else { delay };
                tracing::debug!(%host, %error, ?delay, "{what} failed, retrying");
                failure = Some(error);
                compio::time::sleep(delay).await;
                self.check_open()?;
            }
        };
        let result = compio::time::timeout_at(started + config.operation_timeout, trying).await;
        result.unwrap_or_else(|_| {
            Err(match failure {
                Some(error) => Error::with_source(ErrorKind::Timeout, format!("{what} timed out: {error}"), error),
                None => Error::new(ErrorKind::Timeout, format!("{what} timed out")),
            })
        })
    }

    /// Asks the broker at `address`, and reads its answer. One that isn't ready is let go of: the next request for its
    /// address goes out on a new connection, which can reach another broker, behind a load balancer or a proxy. Those
    /// who use the connection keep it, where Java closes it.
    async fn ask<T>(
        &self,
        address: &BrokerAddress,
        command: impl FnOnce(u64) -> BaseCommand + 'static,
        read: impl FnOnce(&Frame) -> Result<T>,
    ) -> Result<T> {
        let connection = self.inner.pool.get(address).await?;
        let answer = connection.request(command).await.and_then(|frame| read(&frame));
        let refusal = answer.as_ref().err().and_then(Error::server_error);
        if refusal.is_some_and(|(error, _)| error == ServerError::ServiceNotReady) {
            self.inner.pool.retire(&connection);
        }
        answer
    }

    async fn lookup_from(&self, topic: &str, mut lookup: Lookup) -> Result<BrokerAddress> {
        loop {
            let (target, request) = (lookup.target().clone(), lookup.clone());
            let command = move |request_id| request.command(request_id);
            match self.ask(&target, command, |frame| Ok(lookup.on_response(frame)?)).await? {
                LookupStep::Ask(next) => tracing::debug!(%topic, broker = %next.physical, "lookup redirected"),
                LookupStep::Found(address) => return Ok(address),
            }
        }
    }

    /// The loop's `T`, made with `T::default()` when first asked for. Each API keeps what it needs on the loop here,
    /// as `apache-pulsar` keeps its layout watches, so that the APIs can share one client (docs/9-classic-api.md §4).
    /// A `T` must not hold the client: neither would be dropped.
    pub fn extension<T: Default + 'static>(&self) -> Rc<T> {
        let mut extensions = self.inner.extensions.borrow_mut();
        let extension = extensions.entry(TypeId::of::<T>()).or_insert_with(|| Rc::new(T::default()));
        Rc::clone(extension).downcast().expect("an extension is kept under its own type")
    }

    pub fn operation_timeout(&self) -> std::time::Duration {
        self.inner.pool.config().operation_timeout
    }

    /// The service URL the client was built with.
    pub fn service(&self) -> &ServiceUrl {
        &self.inner.pool.config().service
    }

    /// A ready connection to `address`, from the pool.
    pub async fn connection(&self, address: &BrokerAddress) -> Result<ConnHandle> {
        self.check_open()?;
        self.inner.pool.get(address).await
    }

    pub fn pool(&self) -> &Pool {
        &self.inner.pool
    }
}

/// Runs `task` with a waker that any thread can wake it with, also one that is unwinding from a panic: compio-executor
/// 0.1 aborts the process when such a thread wakes a task of another thread's runtime (compio-rs/compio#1089, fixed
/// in 0.2), as an application thread does when it panics holding a thread-safe producer or consumer, whose handle
/// asks its task to close as it drops.
async fn wake_from_any_thread(task: impl Future<Output = ()>) {
    let mut task = std::pin::pin!(task);
    let mut relay = None;
    std::future::poll_fn(|cx| {
        // compio polls a task on its runtime's thread, with the same waker every time: the relay passes the wakes on
        // to it.
        let relay = relay.get_or_insert_with(|| {
            Waker::from(Arc::new(Relay { task: cx.waker().clone(), home: std::thread::current().id() }))
        });
        task.as_mut().poll(&mut Context::from_waker(relay))
    })
    .await
}

/// A task's waker, which [`wake_from_any_thread`] gives its task: it wakes the task from the waking thread, unless that
/// is another thread than the task's and unwinding, which leaves the wake to a thread of its own.
struct Relay {
    task: Waker,
    /// The thread of the task's runtime: compio lets it wake its own tasks while it unwinds.
    home: ThreadId,
}

impl Wake for Relay {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !std::thread::panicking() || std::thread::current().id() == self.home {
            return self.task.wake_by_ref();
        }
        let task = self.task.clone();
        // Without a thread, the wake is lost: the task waits for its next one, at the latest the client's close.
        let _ = std::thread::Builder::new().name("pulsar-wake".into()).spawn(move || task.wake());
    }
}

/// A random number in `[0, 1)` for backoff jitter. Quality doesn't matter, only spread.
pub fn jitter() -> f64 {
    use std::hash::{BuildHasher, RandomState};
    (RandomState::new().hash_one(Instant::now()) >> 11) as f64 / (1u64 << 53) as f64
}

/// Asks for the schema of `topic` at `version`.
fn get_schema_command(topic: String, version: Vec<u8>, request_id: u64) -> BaseCommand {
    let get = CommandGetSchema { request_id, topic, schema_version: Some(version), ..Default::default() };
    BaseCommand { r#type: CommandType::GET_SCHEMA.into(), getSchema: get.into(), ..Default::default() }
}

/// The schema in a `CommandGetSchemaResponse`: `None` for the broker's `TopicNotFound`, which it answers for a topic
/// without a schema of the version asked. An answer with neither a schema nor an error fails.
fn schema_response(frame: &Frame) -> Result<Option<proto::Schema>> {
    let command = frame.command_view().ok().and_then(|view| view.to_owned_message().ok()).unwrap_or_default();
    let response = command.getSchemaResponse.as_option().cloned().unwrap_or_default();
    match (response.error_code, response.schema.as_option()) {
        (Some(ServerError::TopicNotFound), _) => Ok(None),
        (Some(error), _) => {
            let message = response.error_message.unwrap_or_default();
            Err(RequestError::Server { error: EnumValue::Known(error), message }.into())
        }
        (None, Some(schema)) => Ok(Some(schema.clone())),
        (None, None) => Err(Error::new(ErrorKind::Other, "the broker's answer has no schema")),
    }
}

/// Asks for the partitioned metadata of `topic`, letting the broker create the topic or not.
fn partitions_command(topic: String, create: bool, request_id: u64) -> BaseCommand {
    let ask = CommandPartitionedTopicMetadata {
        topic,
        request_id,
        metadata_auto_creation_enabled: Some(create),
        ..Default::default()
    };
    BaseCommand {
        r#type: CommandType::PARTITIONED_METADATA.into(),
        partitionMetadata: ask.into(),
        ..Default::default()
    }
}

/// The partition count of `topic` in a `CommandPartitionedTopicMetadataResponse`, as Java reads it: 0 for a topic that
/// isn't partitioned. A failed answer fails with its error, which names the topic: the broker may give no reason, as
/// for a topic that doesn't exist.
fn partitions_response(topic: &str, frame: &Frame) -> Result<u32> {
    let command = frame.command_view().ok().and_then(|view| view.to_owned_message().ok()).unwrap_or_default();
    let Some(response) = command.partitionMetadataResponse.as_option() else {
        return Err(Error::new(ErrorKind::Other, "the broker's answer has no partitioned metadata"));
    };
    match (response.response, response.error) {
        (Some(LookupType::Failed), Some(error)) => {
            let reason = response.message.as_deref().filter(|reason| !reason.is_empty());
            let message = reason.map_or(topic.to_string(), |reason| format!("{topic}: {reason}"));
            Err(RequestError::Server { error: EnumValue::Known(error), message }.into())
        }
        (Some(LookupType::Failed), None) => {
            Err(Error::new(ErrorKind::Other, "the broker's answer is an empty failure"))
        }
        _ => Ok(response.partitions.unwrap_or(0)),
    }
}

/// Asks for the topics of a namespace.
fn topics_command(listing: ListTopics, request_id: u64) -> BaseCommand {
    let property = |(key, value)| KeyValue { key, value, ..Default::default() };
    let ask = CommandGetTopicsOfNamespace {
        request_id,
        namespace: listing.namespace,
        mode: Some(listing.mode),
        topics_pattern: Some(listing.pattern),
        topics_hash: listing.hash,
        properties: listing.properties.into_iter().map(property).collect(),
        ..Default::default()
    };
    BaseCommand {
        r#type: CommandType::GET_TOPICS_OF_NAMESPACE.into(),
        getTopicsOfNamespace: ask.into(),
        ..Default::default()
    }
}

/// The topics in a `CommandGetTopicsOfNamespaceResponse`. A broker that doesn't say has filtered none, and has a list
/// that changed.
fn topics_response(frame: &Frame) -> Result<TopicList> {
    let command = frame.command_view().ok().and_then(|view| view.to_owned_message().ok()).unwrap_or_default();
    let Some(response) = command.getTopicsOfNamespaceResponse.as_option() else {
        return Err(Error::new(ErrorKind::Other, "the broker's answer has no topics"));
    };
    Ok(TopicList {
        topics: response.topics.clone(),
        filtered: response.filtered.unwrap_or(false),
        changed: response.changed.unwrap_or(true),
    })
}

#[cfg(test)]
mod tests {
    use apache_pulsar_protocol::frame::{FrameDecoder, encode_command};
    use apache_pulsar_protocol::proto::{
        CommandGetSchemaResponse, CommandGetTopicsOfNamespaceResponse, CommandPartitionedTopicMetadataResponse,
    };
    use bytes::BytesMut;

    use super::*;

    fn frame(command: BaseCommand) -> Frame {
        let mut bytes = BytesMut::new();
        encode_command(&command, &mut bytes).unwrap();
        FrameDecoder::default().decode(&mut bytes).unwrap().unwrap()
    }

    fn response(response: CommandGetSchemaResponse) -> Frame {
        let kind = CommandType::GET_SCHEMA_RESPONSE.into();
        frame(BaseCommand { r#type: kind, getSchemaResponse: response.into(), ..Default::default() })
    }

    /// The broker's answers to `CommandGetSchema`, as Java reads them.
    #[test]
    fn schema_responses() {
        let schema = proto::Schema { name: "acme/orders/events".into(), ..Default::default() };
        let found = CommandGetSchemaResponse { schema: schema.clone().into(), ..Default::default() };
        assert_eq!(schema_response(&response(found)).unwrap(), Some(schema));
        let missing = CommandGetSchemaResponse { error_code: Some(ServerError::TopicNotFound), ..Default::default() };
        assert_eq!(schema_response(&response(missing)).unwrap(), None);
        let failed = CommandGetSchemaResponse {
            error_code: Some(ServerError::MetadataError),
            error_message: Some("no metadata".into()),
            ..Default::default()
        };
        let error = schema_response(&response(failed)).unwrap_err();
        assert!(error.to_string().contains("no metadata"), "{error}");
        // Neither a schema nor an error: nothing to keep for the version.
        let empty = schema_response(&response(CommandGetSchemaResponse::default())).unwrap_err();
        assert_eq!(empty.kind(), ErrorKind::Other);
        let success = frame(BaseCommand { r#type: CommandType::SUCCESS.into(), ..Default::default() });
        assert_eq!(schema_response(&success).unwrap_err().kind(), ErrorKind::Other);
    }

    /// The broker's answers to `CommandPartitionedTopicMetadata`, as Java reads them.
    #[test]
    fn partitions_responses() {
        let answer = |response: CommandPartitionedTopicMetadataResponse| {
            let kind = CommandType::PARTITIONED_METADATA_RESPONSE.into();
            frame(BaseCommand { r#type: kind, partitionMetadataResponse: response.into(), ..Default::default() })
        };
        let partitioned = CommandPartitionedTopicMetadataResponse {
            partitions: Some(4),
            response: Some(LookupType::Success),
            ..Default::default()
        };
        let read = |frame: &Frame| partitions_response("persistent://acme/sales/orders", frame);
        assert_eq!(read(&answer(partitioned)).unwrap(), 4);
        // Without a count, as for a topic that isn't partitioned.
        assert_eq!(read(&answer(CommandPartitionedTopicMetadataResponse::default())).unwrap(), 0);
        let refused = |error, message: &str| CommandPartitionedTopicMetadataResponse {
            response: Some(LookupType::Failed),
            error: Some(error),
            message: Some(message.into()),
            ..Default::default()
        };
        let error = read(&answer(refused(ServerError::AuthorizationError, "not allowed"))).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Authorization);
        assert!(error.to_string().ends_with("persistent://acme/sales/orders: not allowed"), "{error}");
        // As the brokers answer for a topic that doesn't exist.
        let error = read(&answer(refused(ServerError::TopicNotFound, ""))).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert!(error.to_string().ends_with("persistent://acme/sales/orders"), "{error}");
        let empty =
            CommandPartitionedTopicMetadataResponse { response: Some(LookupType::Failed), ..Default::default() };
        assert_eq!(read(&answer(empty)).unwrap_err().kind(), ErrorKind::Other);
        let success = frame(BaseCommand { r#type: CommandType::SUCCESS.into(), ..Default::default() });
        assert_eq!(read(&success).unwrap_err().kind(), ErrorKind::Other);
    }

    /// The broker's answers to `CommandGetTopicsOfNamespace`, as Java reads them.
    #[test]
    fn topics_responses() {
        let answer = |response: CommandGetTopicsOfNamespaceResponse| {
            let kind = CommandType::GET_TOPICS_OF_NAMESPACE_RESPONSE.into();
            frame(BaseCommand { r#type: kind, getTopicsOfNamespaceResponse: response.into(), ..Default::default() })
        };
        let topics = vec!["persistent://acme/sales/orders".to_string()];
        let read = |response| topics_response(&answer(response)).unwrap();
        let bare = CommandGetTopicsOfNamespaceResponse { topics: topics.clone(), ..Default::default() };
        assert_eq!(read(bare.clone()), TopicList { topics: topics.clone(), filtered: false, changed: true });
        let filtered = CommandGetTopicsOfNamespaceResponse { filtered: Some(true), ..bare };
        assert_eq!(read(filtered), TopicList { topics, filtered: true, changed: true });
        let unchanged = CommandGetTopicsOfNamespaceResponse { changed: Some(false), ..Default::default() };
        assert_eq!(read(unchanged), TopicList { topics: Vec::new(), filtered: false, changed: false });
        let success = frame(BaseCommand { r#type: CommandType::SUCCESS.into(), ..Default::default() });
        assert_eq!(topics_response(&success).unwrap_err().kind(), ErrorKind::Other);
    }

    /// One value of each type per client, made when first asked for, and shared by the client's clones.
    #[test]
    fn extensions() {
        let config = ClientConfig {
            service: ServiceUrl::parse("pulsar://broker:6650").unwrap(),
            authentication: None,
            tls: None,
            connect_timeout: crate::config::LONGEST,
            operation_timeout: crate::config::LONGEST,
            keepalive_interval: crate::config::LONGEST,
            memory: Arc::new(MemoryLimit::new(0)),
        };
        let client = LocalClient::new(config);
        client.extension::<Cell<u32>>().set(7);
        assert_eq!(client.clone().extension::<Cell<u32>>().get(), 7);
        assert_eq!(client.extension::<Cell<u64>>().get(), 0, "another type has its own");
    }
}
