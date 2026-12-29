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

# apache-pulsar-classic

The Rust client of [Apache Pulsar](https://pulsar.apache.org) for regular topics, with the API of Java's v4 client,
which the other languages' clients follow. It runs on the [compio](https://github.com/compio-rs/compio) runtime, on the
engine of [`apache-pulsar`](https://crates.io/crates/apache-pulsar), the client for scalable topics.

**Work in progress.** So far it has the producer, and the consumer of one topic, of several, or of those that match a
pattern, on `persistent://` and `non-persistent://` topics, partitioned or not, and the reader of one topic, tested
against a simulated broker, and against brokers 4.0 and 5.0 beside Java's v4 client. Readers of partitioned topics, and
of several, come next. The client comes in three APIs: thread-safe, whose futures run on any runtime; local, for
applications that run compio themselves; and blocking.

The [API documentation](https://docs.rs/apache-pulsar-classic) has the details, and the
[release notes](https://github.com/apache/pulsar-client-rust/releases) say what each release covers.

## Requirements

- **Broker:** Apache Pulsar 4.0 or 5.0, the release lines Pulsar maintains.
- **Rust:** 1.95 or later.
- **Platforms:** Linux, on io_uring where the kernel allows it and on the polling driver otherwise, and macOS.
  Windows builds, but isn't tested yet.

## Features

All on by default:

| Feature | What it adds |
|---|---|
| `lz4`, `zlib`, `snappy`, `zstd` | The compression codecs. `zstd` binds the C `libzstd`, so building it needs a C compiler. |
| `json`, `avro` | The JSON and Avro schemas, through `serde` and `apache-avro`. |
| `protobuf` | The Protobuf schemas, `PROTOBUF_NATIVE` and Java's `PROTOBUF`, for buffa's messages. |
| `prost` | The same schemas for prost's messages. Turns on `protobuf`. |

## License

[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
