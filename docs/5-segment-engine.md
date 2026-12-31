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

# 5. Segment engine

> Previous: [4. Connections](4-connections.md). Next: [6. Scalable topics](6-scalable-topics.md).

The segment engine is the classic Pulsar producer, consumer and reader for **one topic**: a `segment://`
topic, or the `persistent://` topic wrapped by a legacy segment. The scalable layer creates one per segment
it uses ([6](6-scalable-topics.md)). Applications never see it. The classic-API crate, `apache-pulsar-classic`,
builds on it ([9](9-classic-api.md)).

Each object is a protocol state machine in `apache-pulsar-protocol` (registration, pending requests, flow
permits, ack tracking), driven by a task on its loop that connects it through the connection layer
([4](4-connections.md)) and runs its timers.

## 1. Lifecycle

All three objects follow the same lifecycle:

```
Connecting ──registered──► Ready ──connection lost──► Reconnecting ──► Ready
     │                       │                              │
     └──────────── fatal error or close ───────────────────►┴──► Closed
```

- **Connecting:** look up the topic, get a pooled connection, register (`CommandProducer`, or
  `CommandSubscribe`). A first registration is tried again until the operation timeout, once more as it is over.
- **Reconnecting:** re-register with backoff. A producer then resends its pending messages, in order.
- **Fatal errors** are the ones the scalable layer has to act on: the topic was terminated or deleted, the
  producer was fenced, the schema is incompatible, or authorization was denied. The engine reports them up and
  does not retry them. The classic producer, once registered, retries them as Java v4's does, but for a terminated
  or deleted topic and a fence ([9](9-classic-api.md) §6.1), and the classic consumer, once subscribed, but for a
  deleted topic ([9](9-classic-api.md) §6.2).
- `CommandCloseProducer` or `CommandCloseConsumer` from the broker (an unload, for example) means
  reconnect, not a fatal error. So does a send that the broker refuses (§2).

## 2. Producer

**Registration.** `CommandProducer` carries the topic, the producer name, the access mode, the schema and the
producer's properties. The scalable layer names each per-segment producer `<producerName>-seg-<segmentId>` when
the application named the producer (*wire-protocol* §5); otherwise the broker names it. A legacy segment's
producer also carries the property `__pulsar.v5.managed=true`. `CommandProducerSuccess` returns the last sequence
id the broker has stored for that name, which dedup needs (C5). For `wait-for-exclusive` it first answers "not
ready", then again on the same request once the producer gets the topic; the request waits without a deadline
meanwhile.

A producer has one `producer_id` for good, which its client gives it, and an epoch that grows with each registration,
as in Java. By these and by the connection, the broker tells a producer that comes back from another of its name, which
it refuses with `ProducerBusy`. A broker that still has the producer answers for that one, without its topic epoch, and
the producer keeps the epoch it was given. A registration that gets no answer within the operation timeout is closed on
its connection, as Java's v4 producer closes it: the broker may still complete it, and keep the name from any other.

**Sequence ids.** Each segment's producer has its own sequence ids, as Java's v4 producers do. They start after the
configured initial id, or, without one, after the broker's last id for the name. A message gets its id when it goes
into a batch, once the segment's producer is registered, keeps it, with its entry's bytes, when the entry is
written again after a reconnect, and takes a new one when it is routed to another segment. An id set by the
application is used as is and doesn't move the counter. The producer's last sequence id is the highest the brokers
confirmed, over its segments' producers ([spec gap 14](../DESIGN.md#spec-gaps-to-raise-upstream)).

**Sending.** Messages flow through:

```
  admitted ──► batch container ──► compress ──► frame ──► pending queue ──receipt──► completed
```

- The **pending queue** keeps sent, unacknowledged entries in send order. Receipts (`CommandSendReceipt`)
  complete them in order, matched against the head of the queue, as in Java: a receipt for an earlier sequence id
  is late and ignored, one for a later id means the two sides disagree, and the connection is closed so that the
  producer registers again. After a reconnect the whole queue is resent, in order, before anything new. A
  receipt at -1:-1, for a duplicate the broker discarded, completes its message with that position, as in Java
  ([spec gap 17](../DESIGN.md#spec-gaps-to-raise-upstream)).
- A **refused send** (`CommandSendError`) fails its message if the broker doesn't allow it, and hands the queue back
  if the topic was terminated. After any other, the producer registers again, after its backoff, and resends the queue,
  as Java's v4 producer does: the broker refuses what comes as it unloads the topic. The connection stays, for those
  that share it. Until the producer registers again, receipts still complete what the broker took before the refusal,
  and a close closes the registration that it may still have.
- The **last try.** While registrations fail, the backoff grows to a minute. A try that would come after the send
  timeout of what was sent as the registration went comes just before it instead, once: 100 to 500 ms before. Java's
  backoff does the same, 100 ms before (its mandatory stop).
- The **send timeout** fails each message whose deadline passes, without invalidating the producer
  (*client-api* §2). A message's clock starts at its send, once it has room under the memory limit, and runs
  wherever it waits: for a registration, for a layout, or for its receipt. Another segment doesn't start it again,
  as in Java ([spec gap 15](../DESIGN.md#spec-gaps-to-raise-upstream)). Timeouts are handled at most once per
  millisecond, for every message due by then, so that a mass timeout doesn't hold the event loop: a message can
  time out up to a millisecond late. The classic producer's clock starts once its partition's producer has first
  registered, as Java v4's does.
- A message larger than the broker's `max_message_size` fails alone.
- **Batch format, always.** Every entry is a batch: `num_messages_in_batch` in the metadata, and a
  `SingleMessageMetadata` before each message. There is one encoding path, whatever the batch size; Java sends a
  lone message as a plain entry. The classic producer's entries are Java v4's instead: a lone message is a plain
  entry, and no entry is stamped with its bucket range ([9](9-classic-api.md) §6.1).
- **One batch per entry bucket.** A segment's producer keeps one open batch per entry bucket of the segment
  (*key-shared* §3), so that an entry holds keys of one bucket only, and stamps each entry with the smallest and
  largest bucket hash in it. A keyless message has bucket hash 0, as in Java (`EntryBucketBatchContainer`). A
  segment with one bucket is the same code with one open batch.
- **The batches of a segment close together**, as in Java's `EntryBucketBatchContainer`: once the messages in them
  reach the maximum count, or their payloads the maximum bytes, which is at most the broker's largest message, or
  the maximum delay after the first went in. The delay so bounds each message's wait, as Java's `BatchingPolicy`
  documents it; Java's timer counts from the last batch sent, so a batch can wait a little longer there. Their
  entries go out in the order of their sequence ids, each entry's being its highest message's, while every message
  keeps its own in its `SingleMessageMetadata`. The order matters: the broker drops, as a duplicate, an entry whose
  sequence id isn't above the last one it took from the producer, which batches closing one by one would send.
- **What goes alone.** A message that would take the open batches past the maximum bytes closes them first, so a
  message too large for the broker fails alone. A message with a delivery time or replication clusters, which are
  its entry's, goes in an entry of its own, after the open batches: Java does so for a delivery time, but gives
  every message of a batch its first message's clusters
  ([J20](../DESIGN.md#java-client-and-broker-fixes-to-propose-upstream)). So does a message whose sequence id is at
  or below the last one given, as in Java: the broker may drop it as a duplicate, and its entry with it.
- **The defaults** are Java V5's `BatchingPolicy`: on, a 1 ms delay, 1000 messages, 128 KiB. Without batching, each
  message is an entry of its own. A flush closes the open batches, and covers the messages still waiting for a
  registration or a layout too; the blocking API's send flushes, as Java's blocking send does.
- **An entry is stored whole or not at all.** Its messages still time out one by one, each at its own deadline. The
  entry stays until all of them have, so a message that timed out may still be stored with the others. The classic
  producer's messages time out together, at the entry's first deadline, as Java v4's do. A close fails what the open
  batches hold, never written, as Java fails its batch container.
- End-to-end encryption publishes one message per entry, as in Java.
- **Compression** applies to each entry's payload, a whole batch, whatever its size: Java leaves payloads of 4 KiB
  or less as they are, a v4 setting V5 doesn't expose. The classic producer leaves them as Java v4 does
  ([9](9-classic-api.md) §6.1). The metadata records the codec and the uncompressed size, and the broker's limit
  applies to the entry as compressed ([3](3-protocol.md) §6).
- **Chunking** is a later capability ([1](1-scope.md) §2).

**Segment gone.** When a send fails because the topic was terminated, or the producer is closed because its
segment sealed, the engine hands its unacknowledged messages back to the scalable layer in their original
order. The scalable layer re-routes them (*client-behavior* §4, [6](6-scalable-topics.md) §3).

The broker writes what it stored before it terminates a topic, and before it answers `CommandCloseProducer`. So
once a terminated segment's producer is closed, by the broker or by us, what it sent and never got a receipt for
was not stored, and goes to the successors without being duplicated.

**Close** sends `CommandCloseProducer` and waits for the answer, which comes once the broker has written what it
had: those messages complete. What was never written fails with `AlreadyClosed`, as in Java.

Each segment's producer is a sans-IO machine of its own, `apache-pulsar-protocol`'s `SegmentProducer`, as each
segment's consumer is a `SegmentConsumer`. The scalable producer holds those of its segments, and one task on its loop
runs it.

## 3. Consumer

**Registration.** `CommandSubscribe` carries the subscription, the type (Exclusive, Shared, or `Key_Shared`
STICKY with `entryBucketDispatch` and the segment's boundary list in `hashRanges`, *key-shared* §4; for the classic
consumer, Failover, and `Key_Shared` by key, [9](9-classic-api.md) §6.2), the initial position, `read_compacted`,
`replicate_subscription_state` and the schema.

**Flow control.** The consumer grants the broker permits up to its receiver queue size (`CommandFlow`), and
grants more as the application takes messages, once half the queue is free. A message the consumer leaves out (a
duplicate, compacted out, or in an entry it can't read) counts as taken, since the broker counted it. One that the
broker's `ack_set` says is acknowledged already doesn't: the broker counted only the others of its batch.

**Receiving.** A `CommandMessage` is checked, decompressed, and split into the messages of its batch
(`SingleMessageMetadata`); as in Java, an entry is a batch when its metadata sets `num_messages_in_batch`. Messages
already acknowledged in a batch, per the broker's `ack_set`, and messages compacted out are skipped. Each message
carries its segment id up to the scalable layer, which uses it to route acks.

- A corrupt entry (a bad checksum or metadata, a payload that doesn't decompress to its recorded size, a malformed
  batch) is acknowledged with the reason, `validation_error`, so that the broker drops it, as Java does.
- An encrypted entry, or a chunk of a larger message, is left unacknowledged for a consumer that can read it, until
  encryption and chunking come ([Plan](../PLAN.md)). Java fails such an entry the same way by default.

**Acknowledging.**

- Individual and cumulative acks, with batch-index acks inside a batch. The consumer keeps what is left to
  acknowledge of each batch acknowledged in part, as Java's message ids do, for the last 50,000 such batches. An ack of
  a part names all that is left, and once nothing is, the ack is the whole entry's. A 4.0 broker needs that one: by
  default it keeps no track of the messages acknowledged in a batch, ignores the acks of a part, and delivers the
  batch whole again on each new subscription until it is acknowledged whole. The classic consumer can turn batch-index
  acks off, as Java v4's: an ack of a part then isn't sent, and a cumulative ack inside a batch goes up to the entry
  before.
- Acks are grouped by an ack group time (100 ms by default, as in Java) and sent as one `CommandAck` per
  group, or at once when a group reaches 1000. They are fire-and-forget: the scalable-topics API exposes no
  broker-confirmed acks, and the Java V5 `acknowledge` methods return `void`. So the engine never asks for ack
  receipts.
- A message that the broker delivers again while its ack waits to go out, or that the last cumulative ack covers, is a
  duplicate, as in Java: the consumer drops it.
- A cumulative ack, for the Stream consumer ([6](6-scalable-topics.md) §5.2), goes out once per group: the highest
  position acknowledged, inside a batch with the later indexes left in its ack set, as Java writes it. One at or
  before an ack that went out already on the registration adds nothing; a new registration forgets them, since the
  broker may deliver again what they covered and may never have had them. A `Key_Shared` subscription forbids
  cumulative acks: by entry bucket, the consumer acknowledges one by one each message it gave the application up to
  the one at the position, in the order it gave them, since a redelivery can come after messages further on in the
  segment ([spec gap 27](../DESIGN.md#spec-gaps-to-raise-upstream)).
- Transactional acks are a later capability.

**Redelivering.** The consumer asks the broker for messages again with `CommandRedeliverUnacknowledgedMessages`, which
names entries, a thousand at most:

- Those negatively acknowledged, once the redelivery delay is over: 60 s by default, 100 ms at least, as in Java. The
  ack of the whole entry, or a cumulative ack past it, cancels it.
- Those past the ack timeout, if there is one: the entries the application took a message of, not acknowledged whole in
  time. The consumer looks at them once a tick, so one can come a tick late, as in Java. A negative ack takes its entry
  out of the ack timeout. Only the classic consumer sets one (§6, question 1).
- Everything not acknowledged, when the application asks for it, as with Java v4's `redeliverUnacknowledgedMessages()`.

The acks waiting go out first. A batch comes back whole, less the indexes acknowledged if the broker keeps track of
them, so the consumer drops what it still has in of the entries it asks for. The redelivery count comes back on the
messages.

The broker delivers an Exclusive or a Failover subscription in order, and takes a request for any entry as one for
everything not acknowledged. There the consumer asks for everything, as Java's does, and drops all it has in. It also
raises its epoch, which the request and each subscribe carry, and the broker puts on the messages it delivers from then
on: a message of an earlier epoch was on its way already, and is dropped, since it comes again.

A new subscription needs none of this, as the broker delivers again whatever isn't acknowledged. So the negative acks
and the ack timeouts still waiting are dropped when the consumer subscribes again, and asking for everything while it
isn't subscribed does nothing. A non-persistent topic keeps no message to deliver again: there, acks, negative acks and
the ack timeout do nothing.

**Draining.** For the Stream consumer's mode flips and segment releases (*key-shared* §4), the consumer can
stop delivering new messages and report when every message it delivered has been acknowledged: each one on a
`Key_Shared` subscription by entry bucket, and on an Exclusive one the last one given, against the highest
cumulative ack. It never acknowledges anything to get there.

**The end of a segment.** The broker tells the consumers of a terminated segment once their subscription has
acknowledged everything there (`CommandReachedEndOfTopic`). A consumer is then drained when it has nothing left to
deliver and its acks are out. The Queue consumer lets the segment go then ([6](6-scalable-topics.md) §4).

**Reconnecting.** Messages received but not yet delivered to the application are dropped, since the broker
redelivers them. The consumer then resubscribes, with backoff, and the broker resumes from the subscription's
durable cursor. The acks made meanwhile go out before the new permits, as in Java. Readers work differently (§4).

**Seeking.** For the classic consumer, `CommandSeek` moves the subscription, for all its consumers: after a message, or
to that message if the consumer's start is inclusive (Java's `startMessageIdInclusive`), or to a publish time. If the
consumer isn't subscribed, the seek waits until it is, for the operation timeout at most. One seek goes at a time, as in
Java.

The broker closes the consumers it delivers to, moves the subscription, then answers the seek. The consumer then forgets
the messages it has in and the acks waiting to go out, which are from before.

- Until the answer, the acks wait: after a seek that the broker did, they would acknowledge messages it delivers again.
  If the seek fails, they go out. A 5.0.1 broker can answer the consumer's next subscribe before the seek. That
  subscription then gets neither acks nor permits until the answer.
- A broker under load can answer a seek to a publish time before it closes the consumer, as 4.0.14 and 5.0.1 do: it
  looks for that position on another thread, which leaves the close for the connection's thread to send, and that thread
  can come to the answer first. A consumer goes on from the new position all the same, as the broker has it. Only what
  it asks of the broker before the close comes, such as its last message ids, can fail, as in Java. A classic reader
  (§4) has to learn its position from its next subscription, so its seek waits for the close.
- The broker starts again at the entry of the message that the seek names. So the consumer leaves out what that entry
  has up to the message, or before it if its start is inclusive, as Java's does: it counts as taken, and isn't
  acknowledged. Only the consumer that seeks does: another one of the subscription gets those messages.
- On a Failover subscription, the broker closes the active consumer alone. Another one that seeks stays subscribed. It
  drops what it has in and asks for everything again, since the broker can make it the active one, and send it messages
  from the new position on, before the answer.

**Unsubscribing.** For the classic consumer, `CommandUnsubscribe` removes the subscription, and the consumer is then
closed. The broker refuses it while the subscription has another consumer. The consumer then goes on as it was.

## 4. Reader

A reader is a consumer on an Exclusive subscription that isn't durable, which starts after a message id
(`start_message_id`), and acknowledges nothing. It keeps its position: where it starts, then the last message taken
from it. A subscription that isn't durable has no cursor, so each subscribe, a reconnect's too, starts there. The
broker sends the entry of that position again, and the reader leaves out what it read, as Java's v4 consumer does:
a message of a batch by its index, one not in a batch as its whole entry. Earliest and latest map to the protocol's
sentinel message ids. A reader at latest gets no permits until it is told where that is, the segment's last
message id, so that a checkpoint can name it. There is no seek: a restore creates the readers at the saved positions
([6](6-scalable-topics.md) §6.1).

**The classic reader** ([9](9-classic-api.md) §6.4) seeks, and the classic consumer around it acknowledges what it
gives. It keeps a position as well, with three differences:

- It starts after a message, or at it, if its start is inclusive; or some time back, which the broker counts.
- It leaves out only what comes before that in the message's own entry, whatever was acknowledged. A message of a lower
  id is a new one, as on a topic that moved to another cluster.
- At the latest position, some time back, and after a seek to the latest position or to a publish time, it asks for the
  subscription's mark-delete position, and gets no permits until it is told. Its position is then the entry after that
  one, and a subscription that starts there gets the same mark-delete position again. If the connection closes once the
  broker has taken a seek, but before the reader is told, the seek goes out again. If the broker doesn't tell, the
  reader starts all the same, but a seek fails.

## 5. Dead-letter (later)

For the Queue consumer: a message whose redelivery count passes the limit is published to the dead-letter
topic and then acknowledged on its segment (*client-api* §4.2). The dead-letter producer is a scalable
producer like any other.

## 6. Open questions

1. **Ack timeout and redelivery backoff.** Decided: the ack timeout comes with the classic consumer
   ([9](9-classic-api.md) §6.2), and redelivery backoff later. Open: when the Queue consumer offers them, as Java V5's
   `processingTimeout` and `negativeAckRedeliveryBackoff` do.
