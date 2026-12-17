<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# apache-pulsar-core

The engine of [`apache-pulsar`](https://crates.io/crates/apache-pulsar), the Rust client of
[Apache Pulsar](https://pulsar.apache.org) for scalable topics: the event loops and their local clients, the links of
producers and consumers to their brokers, the tasks that run producers and consumers and the handles on them, the
connections and their pool, authentication, schemas, errors, the client's options and memory limit, and the producers'
access modes and codecs. The classic API, [`apache-pulsar-classic`](https://crates.io/crates/apache-pulsar-classic),
shares it.

**Not a stable API.** This crate is an implementation detail of `apache-pulsar` and `apache-pulsar-classic`, which
depend on an exact version of it. Use one of them.

## License

[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
