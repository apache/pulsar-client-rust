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

//! Connections to real brokers: what a client tells of itself.

use super::*;

pub(super) const TESTS: &[Test] = &[("the_broker_shows_the_clients_version", the_broker_shows_the_clients_version)];

/// Java `ClientCnxTest.testClientVersion`: the stats of a topic have the version of the client of each producer and
/// consumer.
fn the_broker_shows_the_clients_version(env: &Env) {
    let topic = topic(env, "versions", 0);
    block_on(async {
        let client = client().await;
        let _producer = client.new_producer(Schema::string()).topic(&topic).create().await.unwrap();
        let consumer = client.new_consumer(Schema::string()).topic(&topic).subscription_name(SUBSCRIPTION).subscribe();
        let _consumer = consumer.await.unwrap();
        let stats = env.stats(&topic);
        let version = concat!("Pulsar-Rust-v", env!("CARGO_PKG_VERSION"));
        assert_eq!(stats["publishers"][0]["clientVersion"], version, "{stats}");
        assert_eq!(stats["subscriptions"][SUBSCRIPTION]["consumers"][0]["clientVersion"], version, "{stats}");
        client.close().await.unwrap();
    });
}
