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

# 9. Classic API

> Previous: [8. Quality](8-quality.md).

**Status: proposed.** What is decided is the direction: a classic (v4) API for regular topics, in a crate of its
own, so that other languages can wrap this client's core, and the crates' layout and names (§3). The rest of this
document is a proposal until it is settled; §12 lists what is open.

## 1. Why

`apache-pulsar` is a scalable-topics client. It reaches a `persistent://` topic only through the migration bridge
([6](6-scalable-topics.md) §8), which needs a 5.0 broker, and there it offers the V5 API: Stream, Queue and Checkpoint
consumers, not the classic subscription types.

The clients that other languages use today offer the classic API, and every topic created before 5.0 is a regular
topic. A core that those languages wrap has to offer that API too, and work with the brokers their users run. The
classic crate does both, over the same connections and the same single-topic engine as `apache-pulsar`, so that the
two don't drift apart.

## 2. Scope

The classic crate is Java's v4 client API (`org.apache.pulsar.client.api`), which the other languages' clients
follow, written the way `apache-pulsar` writes Java V5's ([7](7-api.md)). Proposed for the first version:

| Area | First version | Notes |
|---|---|---|
| Producer, on a topic partitioned or not | Yes | Routing modes and hashing schemes, batching, compression, access modes, dedup, delivery time (§6.1). |
| Consumer: Exclusive, Shared, Failover, `Key_Shared` | Yes | Acks, negative acks, ack timeout, seek, unsubscribe; partitioned topics (§6.2). |
| Consumer on several topics, by list or by pattern | Yes | §6.3. |
| Reader | Yes | §6.4. |
| Schemas, authentication, TLS | Yes | `apache-pulsar`'s, shared (§3). |
| `non-persistent://` topics | Yes | Nothing differs on the client's side. The broker keeps no ledger for them: it acknowledges each message as `0:0`. |
| Dead-letter and retry topics, chunking, end-to-end encryption, transactions | Later | Built once in the shared engine, for both crates ([Plan](../PLAN.md)). |
| Table views, broker-confirmed acks | Later | |
| HTTP lookup, an admin client | No | As for `apache-pulsar` ([1](1-scope.md) §5). |

What the first version has to cover depends on which languages wrap it first (§12, question 4).

## 3. Crates

A classic API could have been a module of `apache-pulsar`. A crate of its own needs the engine somewhere both crates
can reach. Decided (§12, question 1): a crate of its own for the engine.

| Crate | Contents | Stability |
|---|---|---|
| `apache-pulsar-protocol` | As today, plus the classic state machines (§7). | Internal: 0.x, pinned by an exact version. |
| `apache-pulsar-core` (new) | Moved out of `apache-pulsar`: the driver, the connections, the loops and the single-topic engine, and what both APIs share: the client and its options, authentication, schemas, errors, and the producers' access modes and codecs. | Internal, like the protocol crate. |
| `apache-pulsar` | The scalable layer and the V5 API. | Semver, as today. |
| `apache-pulsar-classic` (new) | The classic API. | Semver. |

A type both APIs expose, a schema or an error, is defined once in core and re-exported by both crates, so changing it
changes both crates' APIs. The classic crate carries none of the scalable layer, and a binding links both API crates
over one core.

The alternative is for the classic crate to depend on `apache-pulsar`, which would expose its engine in a hidden
module. It is a smaller change, but it puts an unstable surface inside the crate that makes semver promises, and
classic users would compile the scalable layer.

## 4. One client for both

An application or a binding that uses both kinds of topics should run one set of loops and one connection pool:
two clients would double the threads, and the connections to each broker. So the loops, the pools and the client's
configuration live in core, and each API crate's client is a handle on a core client. What an API keeps on a loop, as
`apache-pulsar` does its layout watches, it keeps in the loop's local client under a type of its own, so one set of
loops serves both. How an application gets both handles on one core client is settled with the API (§12, question 6).

## 5. API

The same shape as `apache-pulsar` ([7](7-api.md)):

- **Three APIs, one implementation:** thread-safe (the default), local and blocking ([7](7-api.md) §1), with builders
  over plain-data configuration ([7](7-api.md) §11). The thread-safe one's futures and builders are `Send`: the
  application can spawn tasks that create producers, consumers and readers, and use them.
- **Client:** `PulsarClient`, with `new_producer`, `new_consumer` and `new_reader`, each taking a schema.
- **Names** follow Java's v4 builders, in Rust's case, as `apache-pulsar` does for V5.
- **Errors:** `apache-pulsar`'s `Error` and `ErrorKind`, plus the kinds the classic API needs.
- **`MessageId`:** Java's v4 message id: ledger, entry, partition and batch index. Its bytes are Java's
  `MessageId.toByteArray()`, so that a position stored by one SDK can be restored by another. The protocol crate's
  `EntryId` is that id already; the V5 id embeds it ([7](7-api.md) §7). Beside it, an id can name its message's topic,
  as Java's `TopicMessageId` does, a partition's with its suffix: those that a consumer hands out do. A producer's
  don't, nor does an id restored from its bytes, until the application names the topic, with `with_topic` for Java's
  `TopicMessageId.create` and `fromByteArrayWithTopic`. As in Java, the topic counts neither in an id's equality nor in
  its order.

## 6. Behavior

Java's v4 client is the reference wherever this document says nothing else, as Java V5 is for `apache-pulsar`.

### 6.1 Producer

- **Partitioned topics.** `CommandPartitionedTopicMetadata` gives the partition count. The producer runs one
  single-topic producer per partition, all on its loop, as a scalable producer runs one per segment. As in Java's
  `PartitionedProducerImpl`, the first partition's registers first, and the others under the name the broker confirmed
  for it; `create` fails if any of them fails, and closes the others. Each partition counts its sequence ids, and a
  terminated, fenced or deleted partition ends alone. The producer checks the count again every minute (Java's
  `autoUpdatePartitionsInterval`), at a deadline of its task's own polling rather than on another timer, and adds
  producers for new partitions; messages go to them once all have registered. A count that shrank changes nothing. As in
  Java, only `create` lets the broker create the topic: a check of a topic deleted since doesn't bring it back.
- **Routing** as in Java: round robin by default, where a keyed message goes to its key's partition and the others
  rotate, message by message, or with batching a partition at a time, for 10 batching delays of the wall clock; a
  single partition, picked at random; or the application's router, which routes keyed messages too.
- **Hashing schemes.** Each client picks a keyed message's partition with a default hash of its own, and no two
  agree:
  - Java: `JavaStringHash`, `String.hashCode()` without its sign bit.
  - C++: `BoostHash`, Boost's string hash. Python, which wraps the C++ client, has no setting for it; Node, which wraps
    it too, uses it unless told otherwise. The C++ client's `JavaStringHash` hashes the UTF-8 bytes, so it matches
    Java's on ASCII keys only.
  - Go: `JavaStringHash` too, over the UTF-8 bytes and without clearing the sign bit. It differs from Java's on keys
    that aren't ASCII, and on about half of random keys when the partition count isn't a power of two.
  - The migration bridge, in Java V5 and `apache-pulsar`: `Murmur3_32Hash`, as the spec has it
    ([6](6-scalable-topics.md) §8).

  `Murmur3_32Hash` is the one scheme that Java, C++ and Go compute alike for every key. The classic producer offers
  it and `JavaStringHash`, Java's two, and defaults to `JavaStringHash`, as Java does, so that its keys go to the
  partitions a Java v4 producer picks. Whether a binding that replaces the C++ or Go client reproduces that client's
  scheme waits for the first languages (§12, questions 4 and 7).
- **Batching** with Java v4's defaults, which are V5's: on, 1 ms, 1000 messages, 128 KiB. A partition has one open
  batch: the engine's one-bucket case ([5](5-segment-engine.md) §2).
- **Compression** as in `apache-pulsar`, with the v4 setting V5 doesn't expose: Java v4 leaves a payload of 4 KiB or
  less uncompressed (`compressMinMsgBodySize`).
- **Access modes, sequence ids, send timeout, delivery time:** the engine's, per partition, as Java's v4
  `ProducerImpl` has them.
- **Registration** as in Java's v4 `ProducerImpl`. `create` completes once the broker registers the producer, and
  fails if the broker refuses it, or if it keeps failing with errors worth retrying past the operation timeout. Once
  created, the producer registers again whenever its connection goes, or the broker refuses a send
  ([5](5-segment-engine.md) §2), after a backoff, whether it has messages to send or not, and keeps trying through the
  broker's refusals; its messages wait, within their send timeout, unless the refusal is for a backlog quota, which
  fails them. A terminated topic, or a newer exclusive producer that fences it out, ends it: what it holds fails, and
  so does every later send, with that error. A deleted topic closes it, and what it holds fails with the broker's
  error, where Java's fails as closed.
  `apache-pulsar`'s segment producers differ: one with nothing to send registers again with its next message, and
  a refusal fails the messages waiting ([5](5-segment-engine.md) §1).
- **Entries as Java v4 writes them** (§12, question 8). A lone message is a plain entry, with batch index -1 in its
  id, whether batching is on or off, where `apache-pulsar` writes every entry in the batch format
  ([5](5-segment-engine.md) §2). No entry carries the range of its entry buckets, which v4 producers don't write. The
  migration bridge marks its producers and consumers with `__pulsar.v5.managed=true` ([6](6-scalable-topics.md) §8);
  classic ones don't carry it.

### 6.2 Consumer

- **Subscription types:** Exclusive (Java's default), Shared, Failover and `Key_Shared`.
- **Failover:** the broker picks the active consumer and tells each one with `CommandActiveConsumerChange`. The
  consumer passes it to an optional listener, as Java's `ConsumerEventListener` does, with the topic's name, a
  partition's with its suffix, and the partition's index. Java's listener gets that topic's own consumer, for its name.
- **`Key_Shared`:** auto-split hash ranges, Java's default, or sticky ranges the application gives, checked as Java's
  `KeySharedPolicy` checks them. The engine subscribes `Key_Shared` by key for the classic consumer, and with
  entry-bucket dispatch for the V5 Stream consumer ([5](5-segment-engine.md) §3).
- **Acks:** the engine's individual, cumulative and batch-index acks, grouped ([5](5-segment-engine.md) §3), of one
  message or of a list. Batch-index acks are on by default, as in Java's client from 4.1, and can be turned off. Either
  way a batch is acknowledged whole once all its messages are.
- **Redelivery:** the engine's negative acks; the ack timeout, off by default as in Java; and everything not
  acknowledged on request, Java's `redeliverUnacknowledgedMessages()`. On Exclusive and Failover each brings everything
  back, in order ([5](5-segment-engine.md) §3). Redelivery backoff comes later ([5](5-segment-engine.md) §6,
  question 1).
- **Seek** by message id or by publish time, as Java's: what comes first after a seek to a message is the next one, or
  with Java's `startMessageIdInclusive` that message itself, and the consumer drops what it holds. A seek made while the
  consumer isn't subscribed waits until it is, for the operation timeout at most, and while one is under way another
  fails ([5](5-segment-engine.md) §3).
- **The last message ids,** as Java's `getLastMessageIds` gives them: the id of the topic's last message, or one for
  each partition, with -1 for the ledger, the entry and the batch index where no message is left. The consumer asks the
  broker with `CommandGetLastMessageId`, or, where it isn't subscribed, once it is again. The call fails as the first of
  these that the broker refuses, as it does on a non-persistent topic, or past the operation timeout. Java's
  `getLastMessageId`, deprecated there, gives a single id, and isn't built.
- **Unsubscribe:** it removes the subscription and closes the consumer. The broker lets only the subscription's last
  consumer do it.
- **Read compacted:** the consumer reads a compacted topic's compacted view, as Java's `readCompacted` does: on a
  persistent topic, with an Exclusive or Failover subscription.
- **Subscribing again** as Java's `ConsumerImpl` does. `subscribe` completes once the broker takes the consumer, and
  fails if the broker refuses it, or if it keeps failing with errors worth retrying past the operation timeout. After
  that, the consumer subscribes again whenever its connection goes, after a backoff, and keeps trying through the
  broker's refusals, such as `ConsumerBusy` while the broker still has its former connection. Only a deleted topic
  closes it. A subscribe that times out is closed on its connection, as Java's is, since the broker may create the
  consumer still. `apache-pulsar`'s segment consumers differ: a refusal closes one, and the scalable layer subscribes
  another ([5](5-segment-engine.md) §1).
- **Partitioned topics:** one single-topic consumer per partition, all on the consumer's loop, as Java's
  `MultiTopicsConsumerImpl` runs a `ConsumerImpl` per partition. `subscribe` subscribes on every partition at once. If
  one fails, it fails as the first that did, once all have answered and the others are closed, their subscriptions left
  as they are, as in Java; the error names the partition too. No partition asks for messages before all have subscribed.
  Each holds `min(queue, total / partitions)` messages, Java's share of a total of 50,000 by default
  (`maxTotalReceiverQueueSizeAcrossPartitions`), and receives take the partitions' messages in turn. Acks, negative
  acks and seeks to a message go to the partition that its id names (§5). As in Java, an id that names no topic is
  refused. One that names a topic the consumer doesn't have is refused too, but for a negative ack, which is ignored.
  Seeks by time or to the earliest or latest position, redeliveries and unsubscribes go to every partition, but a seek
  to an earliest or latest position that names a partition goes to that one alone. An unsubscribe is refused while a
  partition isn't subscribed, and if the broker refuses it on some partitions, the consumer goes on with those, where
  Java's unsubscribes the partitions it can and turns `Failed`, failing its acks and any other unsubscribe. Partitions
  added later are subscribed, on the same one-minute check as the producer's, each with its share of the new count,
  where Java gives them the whole queue. A check that finds the topic without partitions, as when it was deleted and
  created again as one that isn't partitioned, closes their consumers, as in Java, and with them the consumer, where
  Java's waits for partitions to come back. Each partition keeps its own ack timeout, which on Exclusive and Failover
  brings back that partition's messages only, where Java's brings back every partition's. A seek of one partition keeps
  the others' messages, as master's Java does.
- **A topic that isn't partitioned:** the ids that its consumer hands out name it too, where Java's name none, and the
  consumer takes an id that names no topic. It treats one that names another topic as a partitioned topic's consumer
  does, where Java's never looks at the name.
- **Not built:** Java's consumer without a receiver queue, of size 0, pause and resume, forced unsubscribe,
  non-durable subscriptions and `hasReachedEndOfTopic`.

### 6.3 Several topics

A consumer on a list of topics, or on the topics of one namespace that match a pattern: Java's
`MultiTopicsConsumerImpl`, and `PatternMultiTopicsConsumerImpl` over it.

**A list.** The builder's `topic` adds a topic to the list, as Java's does, and `topics` adds several. They can be of
several namespaces, partitioned or not, persistent or not, and partitions by their names. The same name twice counts
once. A topic under two names is refused, as in Java, and so is a topic beside one of its own partitions, where what
Java's does depends on which of the two lookups is answered first. A list of one topic is a consumer of that topic.

- **One single-topic consumer per topic, or per partition of one that is partitioned,** all on the consumer's loop.
  Together they are one consumer as a partitioned topic's are (§6.2): the subscribe takes all of them, and its error
  names the topic; the first permits wait for all; receives take the messages of each in turn; acks, negative acks and
  seeks to a message go to the topic that the id names, and an id that names none is refused; seeks by time,
  redeliveries and unsubscribes go to all. `subscribe` looks up how many partitions each topic has before it subscribes
  on any. The consumer's own topic is Java's generated name, `MultiTopicsConsumer-` and five letters or digits.
- **A consumer's ids work on another.** Java's consumer of one topic that isn't partitioned hands out ids that name no
  topic, which a consumer of several refuses. Here those ids name it (§6.2), so it takes them.
- **Each topic by itself.** One that isn't partitioned has the whole receiver queue, and the partitions of one that is
  share a total of their own, as in Java. So does each have its ack timeout, and its schemas: a schema version is the
  topic's, or for a partition, the partitioned topic's.
- **The last message ids** come in the order that the topics were given, each topic's partitions by index, those added
  since last. Java's come in no particular order.
- **The check for partitions** looks up every partitioned topic at once, but no other. A topic found without partitions
  leaves the others to go on, and is subscribed again if it has some later.

**A pattern.** The builder's `topics_pattern` takes a regular expression, and the consumer is on the topics of one
namespace that match it, as they come and go. Together they are one consumer, as a list's are, but their last message
ids come by name.

- **What matches,** as in Java, is a topic's whole name, `tenant/namespace/name`, without its domain or a partition's
  suffix. The pattern starts with the namespace, or is of `public/default` without one. A `^` can come first, and
  backslashes before punctuation, where Java refuses both. A domain in the pattern chooses nothing: the mode does,
  Java's `RegexSubscriptionMode`, for the persistent topics, its default, the others, or all. The syntax is that of the
  `regex-lite` crate, which refuses some of Java's: look-around, backreferences, `\p{…}`, `\Q…\E` and operations on
  character classes.
- **The topics come from a broker,** any of the service URL's, with `CommandGetTopicsOfNamespace`, which is sent again
  if its connection closes before the answer, until the operation timeout. The consumer asks before it subscribes, then
  every minute by default, with the hash of the topics that it has: if they are still the same, the broker only says so.
  The broker leaves out the topics that don't match, unless the pattern is longer than it takes, 50 characters by
  default: then the consumer does. A partitioned topic is listed as its partitions that exist, so the consumer looks no
  partition count up. A non-persistent topic is listed only by the broker that serves it.
- **The topics come and go.** The consumer subscribes on those that came, and closes its consumers of those that went,
  whose subscriptions stay. No subscribe creates a topic, where Java's lets a partition found later be created. With no
  topic, the consumer waits for one.
- **A topic that refuses the consumer** fails the first subscribe, as on a list, but not one that was deleted since the
  list came, where Java's subscribe fails too. Later, the consumer goes on without it, and tries it again with the next
  list.
- **A broker tells of them at once,** if they are the persistent ones and it evaluates the pattern: brokers watch no
  others. Once it has subscribed, the consumer opens a watch (`CommandWatchTopicList`) on the connection to a broker
  that a lookup finds, as Java's does. The broker then tells it of each topic, or partition, that is created or
  deleted. The partitions of a new topic come one by one, and each takes its share of the receiver queue as if it were
  the last, so that together they can hold more than the topic's total. Up to 4.0.8, a broker tells a watch of the
  brokers' own system topics too, which none lists. The consumer leaves them out, where Java's subscribes on them.
- **The check every minute goes on** beside the watch, which can miss a topic that comes just as it starts: brokers up
  to 4.0.14 and 5.0.1 list the topics first, and watch them only then
  ([apache/pulsar#27525](https://github.com/apache/pulsar/pull/27525) fixes that). The check goes through the watch
  where the broker takes that (`supports_topic_watcher_reconcile`: 5.0, and 4.0 from 4.0.9 on), and by a list otherwise,
  also if the broker refuses it or doesn't answer. Each change comes with the hash of the broker's topics: if the
  consumer's differ a second later, it checks then. Java's doesn't wait, though more changes may be on their way.
- **A topic is gone** once the broker tells so, or once a list doesn't have it. If only the answer to a check lacks it,
  the consumer asks for a list first. A 4.0 broker that can't read the topics for a check answers with none, or with
  those that came meanwhile, and Java's consumer then closes those of all others.
- **A watch that is lost** opens again, after a backoff of 100 ms at first, and a minute at most, and so does one that
  doesn't open in time, as on master's Java. Meanwhile, the lists go on. A broker that refuses the first watch for good,
  as it evaluates no patterns or finds this one too long, isn't asked for another.
- **Reading compacted** needs the mode of the persistent topics. In the others, Java's subscribe fails if a topic that
  matches isn't persistent.

### 6.4 Reader

Java's `ReaderImpl`, and its `MultiTopicsReaderImpl` over several topics or partitions: a consumer (§6.2, §6.3) on an
Exclusive subscription that isn't durable, and that lasts as long as the reader.

- **Where it starts** has to be given, as in Java: the earliest position, the latest, a message's id, after which it
  starts, or at which, if its start is inclusive, or some time back. The inclusive start goes for its seeks to a message
  too. The broker starts at that message's entry, and the reader leaves out what comes before in there. An id that names
  another topic is refused, as the consumer refuses it, where Java's never looks at the name.
- **Some time back** (Java's `startMessageFromRollbackDuration`), in whole seconds, it starts at the first message
  published since. The broker counts back from its own clock, each time that a subscribe says how long, over a seek too.
  So the reader says it only until it knows where that led. Java's says it again after a seek to the earliest position
  or to a publish time, and when it subscribes again before its first message.
- **Its place** is after the last message it read, or where it started, or sought since. The broker forgets it with the
  connection, so each subscribe says it. Only the broker knows where the latest position is, that of a publish time, or
  where some time back leads. A reader that starts or seeks there asks it where its subscription is, which the answer to
  `CommandGetLastMessageId` tells, before its create or its seek completes. If it then loses its connection before it
  reads a message, it still reads what comes meanwhile. Java's goes back to the latest position, and misses that, or,
  after a seek to a publish time, to the topic's first message.
- **On several topics or partitions,** it has a place on each. It starts at the earliest position of them all, at the
  latest, or some time back. A message's id is of one of them, so it refuses to start there, as Java's does on a
  partitioned topic: on a list, Java's starts every topic at that id. To go on from ids that it stored, an application
  seeks each topic and partition to its own, one after the other. Java's takes these seeks at once, and refuses only a
  second one on the same topic or partition. A partition added later is found as a consumer finds it (§6.2), unless that
  is turned off, which Java's reader ignores as of 5.0.1, and is read as if the reader started then: from the earliest
  position, from the latest, or from some time back. `topic()` is the partitioned topic, where Java's reader makes up a
  name.
- **`has_message_available`** is true if a message is in. Otherwise the reader compares its place on each topic with the
  id of that topic's last message, for which it asks the broker, unless the last one it heard of comes after its place
  already. An inclusive reader at the latest position has the last message to read of each topic and partition where it
  read nothing yet, as in Java: this call moves it there. If messages were sent since it started, it has those instead.
  Java's, if none of them is in yet, skips all but the last. Without the call, it reads only what comes. After a start
  some time back, Java's compares with the earliest position, and says that there is a message though all of them are
  older.
- **It acknowledges what it reads,** cumulatively, as Java's does, which only tells the broker how far it is: the
  subscription holds no data back, and frees none. If the broker drops messages before it read them, it goes on with
  the first one left. It may have been told of one of those by then, and `has_message_available` still says so, as
  Java's does.
- **A share of the keys** (Java's `keyHashRange`) is the hash ranges of a sticky `Key_Shared` consumer, on the reader's
  Exclusive subscription: the broker reads past the entries of the other keys. It doesn't tell the reader so. While the
  topic's last message is one of those, `has_message_available` is true and the read after it waits, as Java's.
- **Read compacted** as the consumer does (§6.2). The last message is then the last one that compaction left.
- **Its subscription** is named `reader-` and ten random hexadecimal digits, or `multiTopicsReader-` and those on
  several topics or partitions, after a role's prefix if it is given one, as Java's, unless it is given a name. The
  broker refuses a second reader of that name, a reader with the name of a durable subscription, and a consumer with the
  name of a reader's.
- **A non-persistent topic** has no places, and gives all its messages the id `0:0`. A reader there reads what comes,
  and leaves nothing out, whatever keys it asks for, and a seek or a start some time back does nothing. The broker names
  no last message, so `has_message_available` fails if none is in, as in Java.

## 7. The engine, apart from the scalable layer

[2](2-architecture.md) §1 has the segment engine as the classic client for one topic, under the scalable layer. The
code is cut that way:

- In the protocol crate, `SegmentConsumer` is one topic's consumer and `SegmentProducer` one topic's producer, which
  the scalable layer runs on each segment and the classic crate on each partition, writing Java v4's entries there
  (§6.1). `ClassicProducer` runs one on a topic that isn't partitioned, as Java's v4 `ProducerImpl` does, and one per
  partition on a partitioned topic, as `PartitionedProducerImpl` does. It and the scalable producer are both a
  `Machine`: what the producer task runs, which also looks up the partition counts a classic producer asks for. The
  Queue and Checkpoint consumers are both a consumer `Machine`: what the consumer task runs, which also looks up the
  partition counts a classic consumer asks for, or the topics that match its pattern, and keeps a broker's watch on
  those. So is `ClassicConsumer`, which runs one on each of its topics that isn't partitioned, as Java's v4
  `ConsumerImpl` does, and one per partition on each that is, as `MultiTopicsConsumerImpl` does. A classic reader is a
  `ClassicConsumer` too, whose options say where it starts.
- In `apache-pulsar`, each task's work on one topic is apart from its following of layouts. A task's `Links`, one kind
  for producers and one for consumers, look up a topic, connect, register its producer or subscribe its consumer there,
  write to it, ask the broker what a consumer asks (its last message id, where its subscription is, a seek, an
  unsubscribe), hand back what the broker pushes for it, and close it. The task keeps the layout watch, or the
  controller's assignments, and the application's requests. The consumer task in core takes the layouts as a stream of
  updates, and a Checkpoint consumer in a group registers with the topic's controller through the `Controller` that
  `apache-pulsar` gives its task: the controller is found with the topic's layout. It tells the application how a seek
  or an unsubscribe went, the last message ids it asked for, and whether there is a message to read, and passes the news
  of Failover's active consumer to a listener. The Stream consumer, which only follows the controller, keeps its own
  task in `apache-pulsar`.
- `apache-pulsar-core` (§3) holds the loops and their local clients, which look up topics and their partition counts,
  and list a namespace's topics, the `Links`, the producer task, which runs either API's producer, the consumer task,
  which runs the Queue, Checkpoint and classic consumers, and the handles the APIs' producers and consumers hold on
  them, the connections and their pool, authentication and TLS, schemas, errors, the client's options and memory limit,
  and the producers' access modes and codecs.

The protocol crate has some of what the scalable layer never used: Failover subscriptions, whose
`CommandActiveConsumerChange` `SegmentConsumer` passes on for its current subscription, `Key_Shared` without
entry-bucket dispatch, the ack timeout, acks without batch indexes, seeks, unsubscribes, readers that seek,
acknowledge or start some time back, `CommandGetTopicsOfNamespace` and the topic-list watch.

## 8. Brokers

`apache-pulsar` needs 5.0 ([1](1-scope.md) §3). The classic crate sends no scalable-topic command, so nothing ties it
to 5.0, and its users' brokers are older too. The connection layer records a broker's feature flags and refuses none;
only scalable-topic commands need `supports_scalable_topics` ([4](4-connections.md) §3). An older broker lacks some
features, which the client then does without, as Java does: the topic-list watch, for one.

Decided (§12, question 2): 4.0 and 5.0, the release lines Pulsar maintains today, both LTS. The classic crate's
integration tests run against a broker of each, 4.0.14 and 5.0.1 in CI, beside the Java v4 client of its image (§9).

## 9. Testing

- **The simulated broker** serves both crates: a classic topic is its single-topic case, with partitioned metadata,
  Failover, `Key_Shared` by key and seek added ([8](8-quality.md) §2).
- **Real brokers:** the integration tests (`crates/apache-pulsar-classic/tests/integration`) against a broker of each
  supported line.
- **Java v4 clients alongside,** as the migration bridge's tests run them: Java and Rust producing to and consuming
  from one subscription, keys on the same partitions, message-id bytes that round-trip.
- **Java's v4 tests.** Their client scenarios are spread through the broker's test suite. Mapping them as
  `tests/PORTING.md` maps the V5 tests ([8](8-quality.md) §2.1) is a step of its own, but for the consumer's:
  `tests/PORTING-classic.md` maps those, with the Go client's where Go has the cleaner test of the same behaviour, to
  the parts of the step that builds the consumer, which port them.

## 10. Releases

`apache-pulsar-core` is in the release ([RELEASE.md](../RELEASE.md)), as the protocol crate is: in the `cargo publish`
command, between the protocol crate and `apache-pulsar`, in the CI dry run and the minimum-Rust-version job, and pinned
by an exact version, which the source archive's script checks. `apache-pulsar-classic` is in it from the first release,
with what it covers then (§12, question 3): in the same command, after core, and in the same dry run and job. No crate
depends on it, so no exact version pins it. One source release holds every crate, and RAT checks the license header of
every new file.

## 11. Bindings (later)

Not designed here. The classic crate keeps what [1](1-scope.md) §6 asks of a core that others wrap: the
thread-safe API owns its threads, its futures run on any executor, and configuration is plain data. Whether the
bindings share one C ABI or use native bindings such as PyO3 and napi-rs is decided with them.

## 12. Open questions

1. **Layout.** Decided: the engine, the connections and the loops in `apache-pulsar-core` (§3), not the classic
   crate on `apache-pulsar`.
2. **Brokers.** Decided: 4.0 and 5.0, the release lines Pulsar maintains today, each checked in CI (§8).
3. **Timing.** Decided: the classic crate is published from the first release, with what it covers by then (§10).
4. **The first languages.** Which ones wrap the core first? They decide what the first version covers (§2).
5. **Names.** Decided: `apache-pulsar-classic` and `apache-pulsar-core`. The docs already say "classic"; "v4" would
   tie the name to a version, and "legacy" sounds deprecated.
6. **One client for both.** How does an application get a V5 and a classic handle on one core client (§4)?
7. **Hashing.** Decided: `JavaStringHash` by default, which matches Java v4 producers, with `Murmur3_32Hash`, which
   matches the migration bridge, offered too (§6.1). Open: does a binding that replaces the C++ or Go client reproduce
   that client's scheme, `BoostHash` or Go's `JavaStringHash`, so that its users' keys keep their partitions? It
   waits for the first languages (question 4).
8. **Lone messages.** Decided: a plain entry, as Java writes it (§6.1). `apache-pulsar` keeps the batch format for
   every entry ([5](5-segment-engine.md) §2).
