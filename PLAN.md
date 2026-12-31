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

# Plan

Milestones, in order. Milestone 0 removes the main risks before anything is built on them. Each later
milestone is a vertical slice, from the wire up to the public API, and is done when its checks pass in CI. The
design is in [DESIGN.md](DESIGN.md).

## M0: Foundations and risks

Settle what everything else depends on.

- **Repository:** a Cargo workspace with `apache-pulsar`, `apache-pulsar-protocol` and `apache-pulsar-testkit`;
  ASF license headers, `LICENSE`, `NOTICE`; CI on Linux and macOS; `cargo-deny`.
- **Protobuf:** generate with `buffa`, with an open enum for `BaseCommand.type`, add the proto2-default accessors
  and the test that checks them against every `[default]` in the proto ([3](docs/3-protocol.md)). Vendor
  `PulsarApi.proto` from a pinned `apache/pulsar` commit, commit the generated code, and add a script that
  refreshes it and checks it in CI.
- **compio:** small programs that check, on Linux with io_uring, Linux with the polling driver, and macOS
  ([2](docs/2-architecture.md) §5):
  - TLS through `compio-tls` and rustls;
  - waking a loop from another thread;
  - timers;
  - dropping a future while its operation is in flight;
  - DNS resolution.
- **First contact:** the codec and the `CONNECT` handshake against the `apachepulsar/pulsar:5.0.1` image, the
  first release with scalable topics, reading the broker's feature flags. A released image keeps CI from building
  one from master; the proto is still vendored from a pinned master commit, which only adds fields to 5.0.1's.
- **Vectors from Java:** a small Java program, run against the Pulsar 5.0.1 artifacts from Maven Central, generates
  (`MessageIdV5`, `CheckpointV5`, `SegmentRouter` and `Murmur3_32Hash` are the same on master):
  - routing vectors for keys (raw hash, segment hash, bucket hash, and the v4 partition for N partitions);
  - golden bytes for `MessageIdV5` and `CheckpointV5`.

**Checks:** the handshake passes against the container in CI. Rust's Murmur3 matches every vector. The compio
checks pass on all three setups, or the design is adjusted where they don't.

## M1: Connections and the two client models

- The connection state machine: requests and responses, keepalive, feature-flag gating, token and mTLS
  authentication, auth refresh ([3](docs/3-protocol.md)).
- The per-loop pool keyed by logical and physical address; lookup with redirects and proxies; reconnection with
  backoff and coalescing ([4](docs/4-connections.md)).
- The simulated broker's skeleton in `apache-pulsar-testkit`.
- The local client, and the thread-safe client over N loops: the hop, close and drop
  ([2](docs/2-architecture.md) §4). Placement and the admission counters need producers, so they moved to M2.

**Checks:** lookups against the container, directly and through a Pulsar proxy. Disconnect and timeout scenarios
pass on the simulated broker.

## M2: Producer, one message per batch

- Every entry in the batch format, one message per batch, with its bucket stamp ([5](docs/5-segment-engine.md) §2).
  Java sends a lone message as a plain entry; the batch format was kept anyway, for one encoding path.
- The layout watch, routing, and the scalable producer: lazy per-segment producers, access modes, dedup, send
  timeout, the memory limit, flush and close ([6](docs/6-scalable-topics.md) §2–§3). As in Java V5, the memory
  limit is the only bound on what producers hold: there is no pending-message limit.
- Per-key order across splits and merges: Java's retire, park and hold ([6](docs/6-scalable-topics.md) §3.3).
- Routing over a synthetic legacy layout, for `persistent://` topics.
- MessageId encoding, errors, and the producer in the default, local and blocking APIs ([7](docs/7-api.md)).
- Placement of producers on loops, and the memory admission counter ([2](docs/2-architecture.md) §4.1), moved
  here from M1.

**Checks:** C1–C6 and the producer side of C12–C15. Ported scenarios from `ScalableTopicProducerTest`,
`ScalableTopicProducerOrderingTest`, `V5ProducerSegmentGoneTest`, `V5ProducerLayoutChangeOrderingTest`,
`V5ProducerAccessModeTest`, `V5ProducerBackpressureTest`, `V5ProducerClosingCompletionTest` and
`V5ScalableTopicAutoCreateTest`. Golden MessageId bytes round-trip with Java. A test confirms that the
pipelining patterns in the rustdoc (`buffered`, `FuturesOrdered`, `join_all`) keep send order
([7](docs/7-api.md) §3.1).

Ported so far: the ordering, segment-gone, access-mode and close scenarios on the simulated cluster
(`crates/apache-pulsar-testkit/tests/producer.rs`), backpressure and pipelining over loopback, and on the real
broker a split during traffic, auto-create and not-found, an exclusive conflict, a partitioned topic, and a Java
consumer reading what Rust produced. The Java tests of Java-only internals (executors, hooks) have no Rust
counterpart.

## M3: Queue consumer

- The segment consumer: Shared subscriptions, flow control, parsing of batched and compressed entries (other
  clients produce them), grouped acks, negative acks and redelivery ([5](docs/5-segment-engine.md) §3).
- The Queue consumer: attach to every segment, keep that set in step with the layout, one receive queue, ack
  routing by segment ([6](docs/6-scalable-topics.md) §4).

It lands in two pull requests: the segment consumer first, which M4 and M5 build on, then the Queue consumer.

**Checks:** C8. Ported scenarios from `ScalableQueueConsumerReconcileTest`, `ScalableQueueConsumerReceiveLoopTest`,
`V5QueueConsumerBasicTest`, `V5QueueConsumerMultiSegmentAckTest`, `V5SubscriptionInitialPositionTest` and
`V5DAGFollowingTest`, and the Queue consumer cases of the split, merge and layout-watch tests. Java producer ⇄ Rust
consumer, with each codec. `V5MultiTopicQueueConsumerTest` is the namespace consumer's, which comes after the first
release.

## M4: Stream consumer

- The assignment session: register, apply updates, reconnect within grace, unsubscribe on close.
- Exclusive per-segment subscriptions, position vectors, and cumulative ack fanned out across segments.
- The consumer side of entry-bucketing: `Key_Shared` attach, individual acks on shared segments, drain before a
  mode flip or a release ([6](docs/6-scalable-topics.md) §5).

**Checks:** C7. Ported scenarios from `ScalableStreamConsumerReconcileTest`, `V5StreamConsumerAckWatermarkTest`
and `V5StreamConsumerDagReplayTest`, plus more consumers than segments, so that segments are shared.

It lands in three pull requests: the segment consumer's cumulative acks, `Key_Shared` attach and draining, with the
simulated broker's Exclusive and `Key_Shared` subscriptions; then the assignment session, the Stream consumer and the
simulated controller; then the driver and the API.

Ported: the reconcile scenarios against hand-made assignments
(`crates/apache-pulsar-protocol/tests/stream_consumer.rs`); on the simulated cluster, `V5StreamConsumerBasicTest`,
`V5StreamConsumerDagReplayTest`, `V5StreamConsumerOrderingTest`, `V5StreamConsumerAutoReconnectTest` and
`V5StreamConsumerAckWatermarkTest`, members that share a segment by bucket, a crashed member's messages handed to
another, and members beyond the buckets (`crates/apache-pulsar-testkit/tests/stream_consumer.rs`); against a 5.0.1
broker, the basic, DAG replay and ordering, sharing, ack watermark and clean leave cases, with a Java producer. The
broker's controller orders a key's segments itself: it hands out a segment once its ancestors are drained.

## M5: Checkpoint consumer

- Readers on every segment, parents first, checkpoint capture and restore, the grouped mode
  ([6](docs/6-scalable-topics.md) §6).
- Checkpoint encoding.

**Checks:** C9 and C10. Ported scenarios from `ScalableCheckpointConsumerTest`,
`ScalableCheckpointConsumerReconcileTest` and the `V5CheckpointConsumer*Test` classes. Checkpoints round-trip with
Java across a layout change.

It lands in three pull requests: checkpoint encoding with the ungrouped consumer's state machine and its scenarios
on the simulated cluster, then the driver and the API, then the grouped mode, on the Stream consumer's assignment
session from M4.

Done. Checkpoints match Java's golden bytes. The scenarios of the Java tests above pass on the simulated cluster:
those of a consumer on its own in `crates/apache-pulsar-testkit/tests/checkpoint_consumer.rs`, and those of a group's
members in `checkpoint_group.rs`. On the real broker: a resume across a split, a latest start across a split, a
deleted segment, a checkpoint round trip with the Java client across a split and a merge, two members of a group
sharing a topic's segments and handing them over as one leaves, and a member created after a split reading the
sealed backlog. The controller orders nothing for a Checkpoint group, so its members keep a key's order within a
segment only, as Java's do.

## M6: Batching and compression

- Multi-message batches: one open batch per entry bucket, with the stamp ([5](docs/5-segment-engine.md) §2).
- LZ4, ZSTD, ZLIB and Snappy on the producer side.
- A first round of benchmarks ([8](docs/8-quality.md) §6).

**Checks:** ported scenarios from `V5ProducerCompressionTest`. Key affinity holds with batched producers and shared
segments. A performance baseline is recorded.

It lands in three pull requests: batching, then compression, then the benchmarks.

Done. Batching, with Java V5's `BatchingPolicy` and its defaults, and `EntryBucketBatchContainer`'s rules,
on the simulated cluster (`crates/apache-pulsar-testkit/tests/producer_batching.rs`): the three triggers, one bucket
per entry and its stamp, entries in sequence order, the messages that go alone, and open batches on a flush, a close,
a reconnect, a split and a timeout. Key affinity holds on the simulated cluster and against a 5.0.1 broker: two
Stream members sharing a one-segment topic by bucket each get whole keys, in order, from entries of several messages.
Java's `V5EntryBucketDispatchTest` sends one message at a time, so its entries hold one; these pipeline the sends. A
Java consumer reads Rust's batches, and with deduplication on, a 5.0.1 broker takes the entries of every bucket.

Compression, with Java V5's `CompressionPolicy`: the scenarios of `V5ProducerCompressionTest` (a payload with each
codec, none, and no policy set) on the simulated cluster (`producer_compression.rs`) and against a 5.0.1 broker, a
batch compressed whole, and the broker's limit on the compressed entry. A Java consumer reads Rust's batches compressed
with each codec, the ZLIB ones finished streams.

A first round of benchmarks, and a baseline against Java's V5 client on a 5.0.1 broker ([8](docs/8-quality.md) §6):
micro-benchmarks of the producer's state machine and of the codecs, and `tools/perf`, which measures the producer's and
the Queue consumer's throughput and latency against a broker as Java's `pulsar-perf` does. The client side, the
producer and `perf` driving it, is bound by its CPU, most of a send's spent outside the state machine, and the
thread-safe consumer's receives and acks each cross threads: the next rounds look for where a send's time goes, and
measure loops.

## M7: Conformance and a first release

- The rest of the schemas, generic records included (C11, [7](docs/7-api.md) §8).
- End-to-end tests of the migration bridge: partitioned and non-partitioned `persistent://` topics, with v4 clients
  running alongside.
- An audit of the error model, rustdoc and examples (send pipelining among them), and the conformance suite
  ([8](docs/8-quality.md) §2.2).
- A first ASF release.

**Checks:** the conformance checklist C1–C15 is complete, and `tests/PORTING.md` shows the Java scenarios in scope
covered.

The schemas land in six pull requests: the primitive types and C11's typed error; key/value; generic records, with
each message decoded by the schema of its version; JSON and Avro; Protobuf's native type; Java V5's Protobuf type.

The schemas are done: bytes, string, the primitive types, key/value, generic records, JSON, Avro, and Java's two
Protobuf schemas, named and encoded as Java's, with a public `SchemaInfo` and `SchemaType`. JSON, Avro and Protobuf
are features, on by default, through `serde`, apache-avro, buffa's descriptors and prost. The simulated cluster keeps
a schema history per topic, as the broker does, and serves a schema by version. C11 holds there and against a 5.0.1
broker: a schema of another type than the topic's fails with `IncompatibleSchema` for a Shared producer's sends, an
exclusive producer's create, and each kind of consumer's subscribe; the first consumer of a new topic registers its
schema; and a topic with messages but no schema refuses a schema. Java reads the values of each schema that Rust
sends, and Rust those Java sends, typed and as generic records. Generic and Avro consumers fetch the schema of each
version they meet, and decode each message with its own: against 5.0.1, Java's V5 evolution test holds across the two
clients, a second Avro version registering after a split and both clients reading the first version's records with it.
For Protobuf, Rust declares what Java declares for the same message: its descriptors for `PROTOBUF_NATIVE`, and for
Java V5's `Schema.protobuf`, type `PROTOBUF`, the same description in Avro, so that Rust's producers join the version
Java's registered. Neither client reads `PROTOBUF` as generic records, whose definition doesn't say how Protobuf
encodes the message (J22). Key/value is Java's inline encoding; its separated one, with the key in the message's key,
comes later. Java V5's `autoProduceBytes()` and `generic(SchemaInfo)`, which the spec's standard set doesn't name,
aren't planned yet.

The migration bridge's end-to-end tests run against 5.0.1, on partitioned and non-partitioned topics, with Java v4
clients running alongside (`tests/integration/bridge.rs`):
- **Before a migration:** v4 and Rust clients side by side, and on one Shared subscription. Every Rust producer and
  consumer is marked as managed by a V5 client, and a v4 client holds a migration off until it is forced.
- **During one:** a producer keeps each key's order with sends in flight, and the Queue and Checkpoint consumers
  follow. v4 and Rust clients run through a forced migration.
- **After one:** a Stream consumer reads the legacy segments first, every key in order, and a member of a Checkpoint
  consumer group reads them and the new ones.

The 5.0.1 broker gives a migrated topic's first layout the synthetic layout's epoch, which the client allows for
(spec gap 29). Left to the broker: a Stream consumer or a Checkpoint consumer group can't use a topic before it
migrates (spec gap 28, J18). An ignored test keeps what a Stream consumer should get there.

The checks are done. `tests/conformance/README.md` holds the conformance suite, the spec's interoperability cases
described for any SDK, each with what this client runs for it, and the checklist, which names for each of C1–C15 the
tests that show the client meets it. `tests/PORTING.md` lists each Java test class that uses the V5 API, 150 classes
and 694 tests at apache/pulsar `a0e7f7de62`, with the tests here that cover its scenarios: 305 covered and 1 partly;
104 Java-only, 80 the broker's, 18 needing several brokers and 177 out of scope. The 9 in scope that aren't ported,
and what the partly covered one misses, each have their reason there: what the client doesn't have (a processing
timeout, metrics, a proxy URL, Java V5's `autoProduceBytes()` and `generic(SchemaInfo)`), a failed `CONNECT` write,
which nothing can cause over loopback, and how the controller converges under churn, which is the broker's. Java's tests
added since `a0e7f7de62` aren't mapped yet.

## After the first release

In rough order: OAuth2 authentication, dead-letter policy, namespace subscription, transactions, end-to-end
encryption, chunking, Windows as a tested platform. Then the later phase: a base for other language SDKs
([1](docs/1-scope.md) §6). The classic API, below, is part of it; where it goes in this order is open
([9](docs/9-classic-api.md) §12).

After M2, the three consumer milestones (M3–M5) can proceed in parallel. They share the segment consumer from M3,
so its subscription and ack parts land first.

## The classic API (proposed)

A classic (v4) API in a crate of its own, so that other languages can wrap this client's core
([9](docs/9-classic-api.md)). These steps are proposed. The crates' layout and names, the brokers they support, and
their place in the first release are decided there (§12).

### 1. The engine apart from the scalable layer

- A single-topic producer, carved out of the scalable producer, and each task's work on one topic apart from its
  following of layouts ([9](docs/9-classic-api.md) §7).
- `apache-pulsar-core`: the driver, the connections, the loops and the engine, moved out of `apache-pulsar`, and
  its place in the release ([9](docs/9-classic-api.md) §10).

**Checks:** the existing tests pass unchanged, and `apache-pulsar`'s public API doesn't change.

Done. The single-topic producer is carved out: `SegmentProducer`, in the protocol crate, registers, batches, writes and
completes one topic's messages, and hands back what a terminated topic didn't store. The scalable producer runs one
on each segment, as the Queue consumer runs a `SegmentConsumer`, and keeps the routing, the parking and the holding.
Each task's work on one topic is apart from its following of layouts too: `Links`, one kind for producers and one for
consumers, look up a topic, connect, register its producer or subscribe its consumer there, write to it, hand back
what the broker pushes for it, and close it, while the tasks keep the layout watch, the controller's assignments and
the application's requests. The existing tests pass unchanged.

`apache-pulsar-core` holds the loops and their local clients, the `Links`, the connections and their pool,
authentication and TLS, schemas, errors, and the client's options and memory limit, and is in the release.
`apache-pulsar`'s clients are handles on core's, and it keeps its layout watches in each loop's local client
([9](docs/9-classic-api.md) §4). It re-exports what it showed of core: its public API and its tests are unchanged.

### 2. Producer

- `apache-pulsar-classic`: the client, and the producer on a topic partitioned or not: partitioned metadata,
  routing modes, hashing schemes, partition-count updates, batching, compression, access modes and dedup
  ([9](docs/9-classic-api.md) §6.1).
- `MessageId`, the errors, and the producer in the three APIs ([9](docs/9-classic-api.md) §5).

**Checks:** a Java v4 consumer reads what Rust produces, keys land on the partitions Java's producer picks, and
message-id bytes round-trip with Java, against a broker of each supported line ([9](docs/9-classic-api.md) §8).

Done, in six parts: the groundwork in the protocol crate, core and the testkit, in three; the classic crate on a
topic that isn't partitioned; partitioned topics; and the checks against real brokers.
`SegmentProducer` writes Java v4's entries for the classic
producer: a lone message as a plain entry, and no entry stamped with its bucket range. The protocol crate hashes keys
with `JavaStringHash` too, which the routing vectors check against Java v4's own router. Core's local client looks up a
topic's partition count, which the simulated broker serves. The compression type, the access modes and the client's
options are core's, and `apache-pulsar` re-exports them, so its public API is unchanged. The protocol crate has the
classic producer's state machine, `ClassicProducer`: a `SegmentProducer` run as Java v4's `ProducerImpl` runs, whose
create waits for its registration, which a fence or a terminated topic ends, and which, once created, registers again
through the broker's refusals; it compresses payloads over 4 KiB only. It and the scalable producer are both a
`Machine`, which the producer task, now core's, runs for either API. The handle each API's producer holds on its task is
core's too: it starts the task, and passes it the application's sends, under the memory limit, its flushes and its
close. The testkit's world answers partition counts, and is served over a loopback socket for the API crates' tests.
`apache-pulsar-classic`, which the first release publishes too, has the client, with Java v4's settings, in the
thread-safe, local and blocking APIs; the producer, with Java v4's builder and defaults; and `MessageId`, Java's v4 id,
whose bytes are Java's. On a partitioned topic, `ClassicProducer` runs a `SegmentProducer` per partition, as Java's
`PartitionedProducerImpl` runs a `ProducerImpl` per partition: the first registers first, and the others under its
name. Messages go by Java's routing modes, round robin, a single partition or the application's `MessageRouter`, and
keys by `JavaStringHash` or `Murmur3_32Hash`. Every interval, at a deadline of the producer task's own polling, the
producer asks the task to look up the partition count, and produces on partitions added since once it has registered
on them all. The testkit's world adds partitions as `update-partitioned-topic` does. The checks are the classic crate's
integration tests, which CI runs against a broker of each supported line, 4.0.14 and 5.0.1 ([9](docs/9-classic-api.md)
§8), beside the Java v4 client of its image: a Java consumer reads what the Rust producer sent, plain or in batches with
each codec, at the ids of its receipts and from the partitions they name; keys go to the partitions Java's producer
sends them to, with either hashing scheme; ids pass between the clients as bytes; partitions added with
`update-partitioned-topic` take messages; and so do non-persistent topics.

### 3. Consumer

- Exclusive, Shared, Failover and `Key_Shared` subscriptions; acks, negative acks, the ack timeout, seek and
  unsubscribe; partitioned topics ([9](docs/9-classic-api.md) §6.2).

**Checks:** a Java v4 producer and a Rust consumer on each subscription type, and Java and Rust consumers on one
subscription. Failover moves the active consumer when it closes. Seek works by id and by time.

Done, in nine parts: Failover and `Key_Shared` by key, in the engine; acks and redelivery, then seek,
unsubscribe and permits, in the engine, in two; one consumer task in core, then the classic consumer's machine, in two;
the classic crate's consumer on a topic that isn't partitioned, and its checks against real brokers, in two; and
partitioned topics, in two: the consumer, with a few checks against real brokers, then its other checks there. Each
ports the Java v4 and Go tests that `tests/PORTING-classic.md` maps to it.
`SegmentConsumer` subscribes Failover, and passes on what the broker says of the active consumer for its current
subscription; it subscribes `Key_Shared` by key, auto-split, Java's default, or with sticky ranges, checked as Java's
`KeySharedPolicy` checks them, beside the Stream consumer's entry buckets. The simulated broker picks Failover's active
consumer as 4.0 and 5.0 do, tells each consumer, and gives the next one what the one before didn't acknowledge; it
hashes `Key_Shared` messages to consumers by key, and refuses sticky ranges that overlap another consumer's.
`SegmentConsumer` acknowledges a batch whole once all its messages are, which 4.0's brokers need, with batch-index acks
on or off, and drops what comes again while its ack waits to go out. It asks again for what is past an ack timeout, as
for what was negatively acknowledged, and for everything not acknowledged on request. On Exclusive and Failover each of
these brings everything back in order, and the consumer's epoch tells it which messages were on their way already. The
simulated broker does the same on its side, and can ignore the acks of a part of a batch, as 4.0 does by default.
`SegmentConsumer` moves its subscription with a seek, by id or by time, and then leaves out what the first entry has up
to the message named. It removes the subscription with an unsubscribe. Once subscribed, it can keep subscribing again
through the broker's refusals, as Java v4's does. On a seek, the simulated broker closes the consumers it delivers to,
as 4.0 and 5.0 do: every one, but only Failover's active one ([5](docs/5-segment-engine.md) §3). The Queue and
Checkpoint consumers' task is in core, as the producers' is: it runs any consumer `Machine`, and a Checkpoint consumer
in a group registers with the topic's controller through what `apache-pulsar` gives the task
([9](docs/9-classic-api.md) §7). `ClassicConsumer` runs a `SegmentConsumer` on a topic that isn't partitioned, as that
task's `Machine`. The task tells the application how its seeks and unsubscribes went, and passes Failover's news of
the active consumer to a listener; its links close a subscribe that times out, as Java v4 does. The classic crate's
consumer runs `ClassicConsumer` on a topic that isn't partitioned, in the three APIs, with Java v4's builder and
defaults, batch-index acks on and read-compacted subscriptions. Its first checks against 4.0.14 and 5.0.1 run what the
simulated broker models: Failover's pick and handover, each key on one consumer, the ack timeout on Exclusive, a batch
acknowledged over two ack groups, and seeks by id and by time. Its other checks there port Java's and Go's tests of
each subscription type, Failover's delay, `Key_Shared`, acks, negative acks and the ack timeout, seeks, unsubscribes,
permits and compacted reads, with the Java v4 client of each broker's image producing and subscribing beside it. A 5.0
broker keeps the acks of a batch's messages and a 4.0 broker doesn't: the checks expect of each what it does.
On a partitioned topic, `ClassicConsumer` runs a `SegmentConsumer` per partition, as Java's `MultiTopicsConsumerImpl`
runs a `ConsumerImpl` per partition: it subscribes on all of them at once, fails the subscribe as the first that fails
and closes the others, and holds back every partition's permits until all have subscribed. Each partition holds its
share of the receiver queue, as in Java, and receives take the partitions' messages in turn. Acks, negative acks and
seeks to a message go to the partition whose index the id carries, as the broker stamps it, which the simulated broker
now does too; seeks by time, redeliveries and unsubscribes go to every partition. Every interval, the consumer asks its
task to look up the partition count, and subscribes on the partitions added since. Its first checks against 4.0.14 and
5.0.1 read every partition at the ids of a Java producer's receipts, Failover's active consumer on each partition, the
partitions added later, and seeks and an unsubscribe on every partition. Its other checks there port Java's and Go's
tests of partitioned topics: round-robin producers and fair receives, a topic of one partition, messages routed to
partitions added later, Failover's priority levels and its partitions as consumers and partitions come and go, Shared
consumers, the ack timeout and the redelivery count, redeliveries and negative acks, a cumulative ack within a batch,
and sticky `Key_Shared` ranges.

### 4. Several topics, and the reader

- Consumers on a list of topics or on a pattern, with the topic-list watch ([9](docs/9-classic-api.md) §6.3).
- The reader ([9](docs/9-classic-api.md) §6.4).

**Checks:** a pattern consumer picks up a topic created after it subscribed. A reader starts at the earliest, the
latest and a stored id, inclusive or not.

Done, in seven parts: what a consumer of one topic still lacked; a list of topics; a pattern, by listing the
namespace's topics; the topic-list watch; the reader on one topic, and its other checks against real brokers, in two;
and the reader on several topics, with its other settings. Each maps the Java v4 and Go tests it ports in
`tests/PORTING-classic.md`, and ports them. The first: the ids a consumer hands out name the topic of
their message, its partition's on a partitioned topic, as Java's `TopicMessageId` does, with the same bytes;
`with_topic` names it in an id read from bytes or given by a producer. Acks, negative acks and seeks to a message now go
to the partition that the id names, not to the one of its index, and an id that names none is refused on a partitioned
topic, as in Java. A consumer whose start is inclusive receives first the message it seeks to. `last_message_ids` gives
the id of the last message of each partition, or of the topic, as Java's `getLastMessageIds` does, and waits for a
partition that isn't subscribed. The total receiver queue of a partitioned topic can be set, as Java's
`maxTotalReceiverQueueSizeAcrossPartitions`, and each partition holds its share of it. The checks against 4.0.14 and
5.0.1 seek into batches and read the rest of a topic from a seek, inclusive or not; they take the last message ids of
topics partitioned or not, of compacted topics, and of a non-persistent one, which the broker refuses; and they seek a
partition by an id that names it.

The second: a consumer takes a list of topics, partitioned or not, in the three APIs. The classic consumer's machine
runs one single-topic consumer on each topic or partition, whose segments are numbers of their own rather than
partition indexes, and takes each ack and seek to the topic that the id names. The subscribe now answers once every
topic and partition has, and its error names the one that failed. A topic found without partitions at a later check has
its consumers closed. The task looks up the partitioned topics all at once, keeps through a seek what it holds of the
topics that stay where they are, and passes Failover's news on with the topic, which the application's listener now
gets. Schemas are fetched by topic and version. The checks against 4.0.14 and 5.0.1 read topics of two namespaces,
partitioned or not, persistent or not, under one consumer, each in order; they cover its acks, ack timeout, seeks and
last message ids, partitions added to two topics, a topic that refuses the consumer, a topic left without partitions,
and Failover's spread of a hundred topics over ten consumers.

The third: a consumer takes the topics of a namespace that match a pattern, in the three APIs: the persistent ones, the
others, or all, as Java's `RegexSubscriptionMode` says. The builder compiles the pattern with `regex-lite`. The classic
consumer's machine asks its task for a broker's list of the topics every period, a minute by default, subscribes on
those that came, and closes its consumers of those that went. No subscribe creates a topic. One that refuses the
consumer fails the first subscribe, and later is tried again with the next list. The simulated broker lists its topics,
filtered by the pattern or not. The checks against 4.0.14 and 5.0.1 take each kind of topics, with patterns that the
broker evaluates and longer ones; topics that are created, given partitions, deleted and created again while the
consumer runs; a topic that refuses the consumer; a partition that is gone; and 200 topics at once.

The fourth: a broker tells a consumer on a pattern of the persistent topics as they come and go, on a watch that the
consumer's task keeps on the connection to a broker that a lookup finds, and opens again once it is lost. The machine
takes each change, and still checks its topics every period, through the watch where the broker takes that, and by a
list otherwise. A broker without watches, or that refuses this one, is asked for lists as before. The simulated broker
watches topics too, and can refuse, say nothing, or miss a change. In the checks against 4.0.14 and 5.0.1, the period is
1,000 minutes, so that only the watch can tell of topics that are created, partitioned or not, and of partitions that
are added, deleted one by one, and created again.

The fifth: a reader, on one topic or one partition, in the three APIs. It is a consumer whose subscription isn't
durable, as Java's is, and it acknowledges what it reads. It starts at the earliest position, at the latest, or at a
message's id, inclusive or not, seeks, and tells whether there is a message to read. Where the latest position is, or
that of a publish time, it asks the broker before it starts there, so that it keeps its place if it loses its connection
before its first message. The simulated broker keeps a reader's subscription for as long as a real one does, with the
position that a seek gave it, and tells that position. The checks against 4.0.14 and 5.0.1 start readers at each kind of
place, with batches and without; move them by id and by time; unload their topic between two reads, a non-persistent one
too, and before the first; and look at their subscriptions and cursors, which go as they close.

The sixth: the reader's other checks against 4.0.14 and 5.0.1, which found nothing to fix. The broker drops a topic's
messages under its readers, all of them or all but those that it compacted, and loads the topic again. A reader reads
one partition by its name, a non-persistent topic wherever it starts, and the records of a Java producer. Beside Java's
reader, it reads the same messages, under the same ids, from each start that an id can name, inclusive or not.

The seventh: a reader of several topics, partitioned or not, in the three APIs, and the reader's other settings. It
has a place on each topic and partition, and starts at the earliest or the latest position of them all. It can also
start some time back, which the broker counts and the reader then asks it for; read only the keys whose hash is in
given ranges, or the topics as compaction left them; and have the name made up for its subscription start with a role.
The simulated broker counts a start back, and leaves out a reader's other keys. The checks against 4.0.14 and 5.0.1
read a topic and a partitioned one together, from each end and once they are unloaded, beside Java's reader; seek every
partition or one; start hours back, on messages that a Java producer publishes at such times; follow the partitions
added; and read topics that the broker compacted, before it dropped their messages and after.

### 5. Java's v4 tests

- The client scenarios of Java's v4 tests, mapped as `tests/PORTING.md` maps the V5 ones, and those in scope
  ported ([9](docs/9-classic-api.md) §9).

The consumer's come with step 3: `tests/PORTING-classic.md` maps them, with the Go client's where Go has the cleaner
test, to the part of step 3 that ports them. The others come by area, a part each, which also fixes what its tests find.

The first: registrations, in both crates. A producer has one id for good, by which a broker knows it as it comes back,
and closes a registration that got no answer, which would keep its name from any other. A send that the broker refuses,
as it does while it unloads the topic, makes its producer alone register again, where it closed the connection for all
that share it. A create or a subscribe that is dropped leaves nothing on the broker. And while a broker is away, the
backoff no longer goes past the send timeout: one more try comes just before. Its jitter is random now, where clients
that lost a broker together came back together. The simulated broker has one producer of a name, by the brokers' rule,
and can refuse registrations or leave them without an answer. The checks against 4.0.14 and 5.0.1 have the broker refuse
a message beside another producer and a consumer on the connection, and refuse a producer for a while; unload the topic
of a busy one; and create a second producer of a name, or beside an exclusive one.

The second, in two parts, both crates' again. First connections and lookups: a create and a subscribe wait out a
broker's trouble with its metadata, as Java's do, and the operation timeout ends each lookup and each first
registration, with a last try as it does. After a broker that isn't ready, the next lookup takes another connection,
which can reach another broker. A host's address that doesn't answer no longer hides the next. A client certificate
that the broker refuses, and a broker at its limit of connections, fail at once, and a failure to connect says why, such
as a certificate that isn't trusted. A client that closes no longer waits for the connections being made. The simulated
broker can refuse connections and lookups.

Whatever the order, the capabilities in the list above are built once, in the shared engine, for both crates. The
bindings come after the classic API ([9](docs/9-classic-api.md) §11).
