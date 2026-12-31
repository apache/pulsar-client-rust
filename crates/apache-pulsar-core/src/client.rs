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

//! The event loops of a thread-safe client, each on its own thread with its own local client
//! (docs/2-architecture.md §4.1). Each API's thread-safe client is a handle on them (docs/9-classic-api.md §4).
//!
//! Every operation is sent to a loop as a job and completes through a oneshot, so its future runs on any
//! executor.

use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use futures_channel::{mpsc, oneshot};
use futures_util::StreamExt;
use futures_util::future::{Either, LocalBoxFuture, select};
use futures_util::stream::FuturesUnordered;

use crate::config::ClientConfig;
use crate::error::{Error, ErrorKind, Result};
use crate::local::LocalClient;

type Job = Box<dyn FnOnce(LocalClient) -> LocalBoxFuture<'static, ()> + Send>;

enum Message {
    Job(Job),
    /// Close the loop's client, then answer once the loop's runtime is gone.
    Shutdown(oneshot::Sender<()>),
}

struct Loop {
    sender: mpsc::UnboundedSender<Message>,
    /// Producers and consumers pinned to this loop, for placement.
    load: AtomicUsize,
}

/// A producer's or consumer's place on a loop: it counts toward the loop's load until dropped.
#[derive(Debug)]
pub struct LoopSlot {
    client: Client,
    index: usize,
}

impl Drop for LoopSlot {
    fn drop(&mut self) {
        self.client.inner.loops[self.index].load.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The event loops. `Send + Sync`, and cheap to clone: clones are the same client.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    loops: Vec<Loop>,
    closed: AtomicBool,
    threads: Mutex<Vec<thread::JoinHandle<()>>>,
    operation_timeout: std::time::Duration,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").field("event_loops", &self.inner.loops.len()).finish()
    }
}

impl Client {
    /// Starts `loops` event loops, each with a local client of `config`, with `starter`. It connects to no broker yet.
    ///
    /// # Errors
    ///
    /// [`Other`](ErrorKind::Other): an event loop's thread or runtime can't start.
    pub async fn start(config: ClientConfig, loops: usize, starter: LoopStarter) -> Result<Self> {
        // Grown loop by loop: a count too large to start fails as the threads run out, with nothing reserved up front.
        let mut handles = Vec::new();
        let mut threads = Vec::new();
        let mut started = Vec::new();
        let config_for_client = config.clone();
        for index in 0..loops {
            let (sender, receiver) = mpsc::unbounded();
            let (ready, is_ready) = oneshot::channel();
            let config = config.clone();
            let runtime = starter.runtime;
            let run = Box::new(move || run_loop(index, runtime, config, receiver, ready));
            let thread = (starter.spawn)(format!("pulsar-loop-{index}"), run)
                .map_err(|e| Error::with_source(ErrorKind::Other, "can't start an event loop thread", e))?;
            handles.push(Loop { sender, load: AtomicUsize::new(0) });
            threads.push(thread);
            started.push(is_ready);
        }
        let client = Client {
            inner: Arc::new(Inner {
                loops: handles,
                closed: AtomicBool::new(false),
                threads: Mutex::new(threads),
                operation_timeout: config_for_client.operation_timeout,
            }),
        };
        for is_ready in started {
            if let Err(error) =
                is_ready.await.unwrap_or_else(|_| Err(Error::new(ErrorKind::Other, "an event loop failed to start")))
            {
                let _ = client.close().await;
                return Err(error);
            }
        }
        Ok(client)
    }

    /// Closes the client: every loop closes its producers, its consumers and its connections, then its thread exits.
    /// Later operations fail with [`ErrorKind::AlreadyClosed`]. Can be called again. Doesn't fail.
    pub async fn close(&self) -> Result<()> {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let mut done = Vec::new();
        for event_loop in &self.inner.loops {
            let (ack, acked) = oneshot::channel();
            if event_loop.sender.unbounded_send(Message::Shutdown(ack)).is_ok() {
                done.push(acked);
            }
        }
        for acked in done {
            let _ = acked.await;
        }
        // Each thread answered as its last act, so joining doesn't wait.
        for thread in self.inner.threads.lock().unwrap().drain(..) {
            let _ = thread.join();
        }
        Ok(())
    }

    /// The loop for a new producer or consumer: the least loaded, by count. The slot counts it there until dropped.
    pub fn place(&self) -> (LoopSlot, usize) {
        let loads = self.inner.loops.iter().map(|l| l.load.load(Ordering::Relaxed));
        let index = loads.enumerate().min_by_key(|(_, load)| *load).map(|(i, _)| i).unwrap_or(0);
        self.inner.loops[index].load.fetch_add(1, Ordering::Relaxed);
        (LoopSlot { client: self.clone(), index }, index)
    }

    pub fn operation_timeout(&self) -> std::time::Duration {
        self.inner.operation_timeout
    }

    /// Each loop's load, for tests.
    pub fn loads(&self) -> Vec<usize> {
        self.inner.loops.iter().map(|l| l.load.load(Ordering::Relaxed)).collect()
    }

    /// Runs `job` on loop `index`, with that loop's local client, and returns its result. Dropped before that, as by a
    /// timeout around it, it drops the job too: a create then closes its producer, and a subscribe its consumer.
    pub fn run_on<T, F>(&self, index: usize, job: F) -> impl Future<Output = Result<T>> + Send + 'static
    where
        T: Send + 'static,
        F: FnOnce(LocalClient) -> LocalBoxFuture<'static, Result<T>> + Send + 'static,
    {
        let (mut reply, result) = oneshot::channel();
        let job: Job = Box::new(move |client| {
            Box::pin(async move {
                if let Either::Left((result, waiting)) = select(job(client), reply.cancellation()).await {
                    drop(waiting);
                    let _ = reply.send(result);
                }
            })
        });
        let sent = if self.inner.closed.load(Ordering::Acquire) {
            false
        } else {
            self.inner.loops[index % self.inner.loops.len()].sender.unbounded_send(Message::Job(job)).is_ok()
        };
        async move {
            if !sent {
                return Err(Error::closed());
            }
            result.await.map_err(|_| Error::closed())?
        }
    }

    /// The loops' threads, which [`Client::close`] would join, for tests.
    pub fn take_threads(&self) -> Vec<thread::JoinHandle<()>> {
        std::mem::take(&mut *self.inner.threads.lock().unwrap())
    }

    /// Whether every loop's thread has exited, for tests.
    pub fn threads_finished(&self) -> bool {
        self.inner.threads.lock().unwrap().iter().all(|t| t.is_finished())
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // The last handle is gone: each loop sees its channel end, closes its client and exits, in the background.
        self.closed.store(true, Ordering::Release);
    }
}

/// How an event loop starts: the thread it runs on, and its runtime. Clients use the system's; tests swap them to
/// make a loop fail to start.
#[derive(Clone, Copy, Debug)]
pub struct LoopStarter {
    pub spawn: SpawnLoop,
    pub runtime: MakeRuntime,
}

/// Spawns the thread named by the first argument, running the second.
pub type SpawnLoop = fn(String, Box<dyn FnOnce() + Send>) -> std::io::Result<thread::JoinHandle<()>>;

/// Creates an event loop's runtime.
pub type MakeRuntime = fn() -> std::io::Result<compio::runtime::Runtime>;

impl LoopStarter {
    pub const SYSTEM: Self = Self {
        spawn: |name, run| thread::Builder::new().name(name).spawn(run),
        runtime: compio::runtime::Runtime::new,
    };
}

fn run_loop(
    index: usize,
    runtime: MakeRuntime,
    config: ClientConfig,
    mut receiver: mpsc::UnboundedReceiver<Message>,
    ready: oneshot::Sender<Result<()>>,
) {
    let runtime = match runtime() {
        Ok(runtime) => runtime,
        Err(e) => {
            let _ = ready.send(Err(Error::with_source(ErrorKind::Other, "can't start an event loop", e)));
            return;
        }
    };
    tracing::info!(event_loop = index, driver = ?runtime.driver_type(), "event loop started");
    let ack = runtime.block_on(async move {
        let client = LocalClient::new(config);
        let _ = ready.send(Ok(()));
        let mut jobs = FuturesUnordered::new();
        let ack = loop {
            futures_util::select_biased! {
                message = receiver.next() => match message {
                    Some(Message::Job(job)) => jobs.push(job(client.clone())),
                    Some(Message::Shutdown(ack)) => break Some(ack),
                    None => break None,
                },
                () = jobs.select_next_some() => {}
            }
        };
        // What is under way ends here, such as a create that waits for a broker: its caller hears that the client
        // closed.
        drop(jobs);
        let _ = client.close().await;
        ack
    });
    drop(runtime);
    if let Some(ack) = ack {
        let _ = ack.send(());
    }
}
