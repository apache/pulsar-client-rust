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

//! The simulated world served over a loopback socket, for the tests of the API crates: their clients connect to it as
//! to a broker. Unlike the rest of this crate, it runs on a compio runtime, with real sockets.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Poll, Waker};

use apache_pulsar_protocol::lookup::HostPort;
use apache_pulsar_protocol::proto::base_command::Type;
use bytes::Bytes;
use compio::io::compat::AsyncStream;
use compio::net::{TcpListener, TcpStream};
use compio::runtime::JoinHandle;
use futures_util::io::{AsyncRead, AsyncWrite};

use crate::LookupAnswer;
use crate::scalable::{ConnId, World};

/// The simulated world behind a loopback listener. Every connection can be pushed to at any time.
#[derive(Debug)]
pub struct WorldServer {
    address: HostPort,
    pub world: Rc<RefCell<World>>,
    wakers: Rc<RefCell<HashMap<ConnId, Waker>>>,
    /// While set, what the world sends waits: [`WorldServer::hold_output`].
    held: Rc<Cell<bool>>,
    _task: JoinHandle<()>,
}

impl WorldServer {
    /// Serves `world` on a port of its own, on the current compio runtime; its lookups answer with that port.
    pub async fn start(mut world: World) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let address = HostPort { host: "127.0.0.1".into(), port };
        world.lookup = LookupAnswer::Connect { broker: address.clone(), proxy: false };
        let world = Rc::new(RefCell::new(world));
        let wakers: Rc<RefCell<HashMap<ConnId, Waker>>> = Rc::default();
        let held: Rc<Cell<bool>> = Rc::default();
        let task = {
            let (world, wakers, held) = (world.clone(), wakers.clone(), held.clone());
            compio::runtime::spawn(async move {
                let mut connections = Vec::new();
                loop {
                    let Ok((tcp, _)) = listener.accept().await else { return };
                    connections.push(compio::runtime::spawn(serve(tcp, world.clone(), wakers.clone(), held.clone())));
                }
            })
        };
        Self { address, world, wakers, held, _task: task }
    }

    /// The service URL to connect to it.
    pub fn url(&self) -> String {
        format!("pulsar://{}", self.address)
    }

    /// Changes the world, and lets every connection send what it now has to.
    pub fn with<R>(&self, change: impl FnOnce(&mut World) -> R) -> R {
        let result = change(&mut self.world.borrow_mut());
        for waker in self.wakers.borrow().values() {
            waker.wake_by_ref();
        }
        result
    }

    /// How many commands of `kind` the world received.
    pub fn received(&self, kind: Type) -> usize {
        self.world.borrow().received(kind).len()
    }

    /// Holds what the world sends, on every connection, or lets it go: a broker slow to answer. The world still
    /// takes what the clients write meanwhile.
    pub fn hold_output(&self, hold: bool) {
        self.held.set(hold);
        self.with(|_| ());
    }
}

/// Serves one connection: what the client writes goes to the world, what the world has for it goes out, unless
/// `held`.
async fn serve(
    tcp: TcpStream,
    world: Rc<RefCell<World>>,
    wakers: Rc<RefCell<HashMap<ConnId, Waker>>>,
    held: Rc<Cell<bool>>,
) {
    let conn = world.borrow_mut().connect();
    let mut stream = Box::pin(AsyncStream::new(tcp));
    let mut read_buf = vec![0; 64 * 1024];
    let mut outgoing: Option<Bytes> = None;
    poll_fn(|cx| {
        wakers.borrow_mut().insert(conn, cx.waker().clone());
        loop {
            let mut progressed = false;
            match stream.as_mut().poll_read(cx, &mut read_buf) {
                Poll::Ready(Ok(0)) | Poll::Ready(Err(_)) => {
                    world.borrow_mut().disconnected(conn);
                    return Poll::Ready(());
                }
                Poll::Ready(Ok(n)) => {
                    world.borrow_mut().input(conn, &read_buf[..n]);
                    // Other connections may have something to send now: a layout, a closed producer.
                    for (other, waker) in wakers.borrow().iter() {
                        if *other != conn {
                            waker.wake_by_ref();
                        }
                    }
                    progressed = true;
                }
                Poll::Pending => {}
            }
            if !world.borrow().is_open(conn) {
                // Killed by the test, or closed by the broker: drop the socket.
                wakers.borrow_mut().remove(&conn);
                return Poll::Ready(());
            }
            if outgoing.is_none() && !held.get() {
                let bytes = world.borrow_mut().output(conn);
                outgoing = (!bytes.is_empty()).then_some(bytes);
            }
            if let Some(bytes) = &mut outgoing {
                match stream.as_mut().poll_write(cx, bytes) {
                    Poll::Ready(Ok(n)) => {
                        let _ = bytes.split_to(n);
                        if bytes.is_empty() {
                            outgoing = None;
                        }
                        progressed = true;
                    }
                    Poll::Ready(Err(_)) => return Poll::Ready(()),
                    Poll::Pending => {}
                }
            }
            let _ = Pin::new(&mut stream).as_mut().poll_flush(cx);
            if !progressed {
                return Poll::Pending;
            }
        }
    })
    .await
}
