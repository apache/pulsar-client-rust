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

//! The engine of `apache-pulsar`, which the classic API shares (docs/9-classic-api.md §3): the event loops and their
//! local clients, the links of producers and consumers to their brokers, the tasks that run producers and consumers
//! and the handles on them, the connections and their pool, authentication, schemas, errors, the client's options and
//! memory limit, and the producers' access modes and codecs.
//!
//! This crate is an implementation detail of `apache-pulsar` and `apache-pulsar-classic`. Its API is not stable: both
//! depend on an exact version of it.

pub mod auth;
pub mod client;
pub mod config;
pub mod conn;
pub mod consumer;
pub mod error;
pub mod links;
pub mod local;
pub mod memory;
pub mod net;
pub mod pool;
pub mod producer;
pub mod schema;
