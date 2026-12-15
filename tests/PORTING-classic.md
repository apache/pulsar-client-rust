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

# Porting the Java v4 and Go tests

The classic crate's tests port the scenarios of the Java v4 client's tests, as [`PORTING.md`](PORTING.md) ports the V5
client's ([9](../docs/9-classic-api.md) §9), and the Go client's where Go has the cleaner test of the same behaviour.
This file maps the consumer's, which step 3 of [PLAN.md](../PLAN.md) ports in seven parts, each porting its own rows;
the rest of Java's v4 tests are mapped with step 5.

The Java tests are those of [apache/pulsar](https://github.com/apache/pulsar) at `v4.0.14` and `v5.0.1`, the Go tests
those of [apache/pulsar-client-go](https://github.com/apache/pulsar-client-go) at `27e4313`, after v0.20.0. Ports keep
the scenario, not the code. Where Go and Java v4 behave differently, the port asserts Java's. Tests of Java fixes that
are only on master are ported too: they assert behaviour this client wants, which a 4.0.14 or 5.0.1 Java client may
lack. Rows marked *(by name)* were classified from their names; each is read when its part ports it.

## Statuses

`PORTING.md`'s: *covered*, *partly covered*, *not ported*, *Java-only*, *the broker's* and *out of scope*, with
*Go-only* for what only the Go client does. The rows of the parts to come are in scope and not ported yet.

The layers: the *engine*, the sans-IO consumer against the simulated broker, for Java's unit tests over mocks and Go's
tracker tests; the *API*, the classic crate's consumer against the simulated broker over loopback; and *real* brokers,
4.0.14 and 5.0.1, beside the Java v4 client of each image. The real brokers run stock, as users run them: a test that
needs a setting a stock broker lacks runs on the line that has it, asserts each line's behaviour, or isn't ported.

## 1. Failover and `Key_Shared` by key, in the engine

Done. The simulated broker picks Failover's active consumer as 4.0.14's and 5.0.1's
`AbstractDispatcherSingleActiveConsumer` does, tells each consumer, and gives the next one what the one before didn't
acknowledge. It hashes a `Key_Shared` message by its ordering key, else its key, else `producerName-sequenceId`, as the
broker does, and finds the sticky range that holds the hash as the broker does. Auto-split, it shares the hashes out
evenly, where the broker places each consumer at 100 points of a ring: so the auto-split ports check that each key goes
to one consumer, and the spread, not which consumer gets a key, and part 4a runs the first against real brokers. Unlike
the broker, it hands Failover over at once, without the stock one-second delay, which part 4b checks against real
brokers; it doesn't hold a key's messages back from a consumer that takes the key over while the one before still has
some unacknowledged; and it hashes a key sent in base64 without decoding it.

- Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition` (partly covered): each consumer hears
  whether it is the active one; only the active one receives; when it closes, the other hears that it is active now,
  and gets what the first didn't acknowledge, then the rest, in order. Simulated cluster:
  [`subscription_types.rs`][tk-types] `only_the_active_consumer_receives_and_another_takes_over_when_it_goes`. Its last
  steps unsubscribe, which part 2b brings: a closed consumer can't, and the last one can, which removes the
  subscription.
- Java `PersistentTopicE2ETest.testSubscriptionTypeTransitions` (covered): a consumer of another type is refused while
  the subscription has consumers, and taken once they are gone. Simulated cluster: [`subscription_types.rs`][tk-types]
  `a_subscription_changes_type_only_once_its_consumers_are_gone`.
- Go `TestGrabConn_BrokerFrameDuringSubscribe` (partly covered): a frame the broker sends a consumer before it answers
  the subscribe reaches the consumer. A consumer that joins a Failover subscription without changing its active
  consumer is told so before the answer. Unit: [`consumer.rs`][p-consumer] `news_of_the_active_consumer_is_passed_on`.
  Simulated cluster: [`world.rs`][tk-world] `a_failover_subscription_feeds_its_active_consumer`;
  [`subscription_types.rs`][tk-types] `the_active_consumer_of_a_partition_goes_by_priority_then_name`. The links' part,
  passing the frame to a consumer whose subscribe is in flight, comes with part 3's consumer task in core.
- Java `KeySharedPolicyTest`, 3 tests: 2 covered and 1 Java-only. Unit: [`consumer.rs`][p-consumer]
  `a_key_shared_consumer_by_key_declares_its_policy`, `sticky_ranges_are_checked_as_javas_key_shared_policy`.
  Java-only: `testExclusiveHashRange`: Java's sticky policy keeps the ranges it is given unchecked until the builder
  validates them; `StickyRanges::new` checks them as it makes them, and refuses this test's two, which share hash 1.
- Java `RangeTest`, 7 tests: 1 covered and 6 Java-only. `testInvalid`, a range that ends before it starts:
  [`consumer.rs`][p-consumer] `sticky_ranges_are_checked_as_javas_key_shared_policy`. The others test Java's `Range`,
  whose place the standard library's `RangeInclusive<u16>` takes here.
- Java `KeySharedSubscriptionTest`, 9 of its tests, on the simulated cluster, in [`subscription_types.rs`][tk-types]:
  - Covered: `testSendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`
    (`auto_split_spreads_the_keys_each_to_one_consumer`),
    `testNoKeySendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`
    (`auto_split_spreads_messages_without_a_key`), `testOrderingKeyWithHashRangeAutoSplitStickyKeyConsumerSelector`
    (`auto_split_goes_by_the_ordering_key`), `testHashRangeConflict` (`sticky_ranges_may_not_overlap_another_consumers`,
    and a consumer's own ranges in [`world.rs`][tk-world] `a_key_shared_consumer_by_key_declares_its_mode`),
    `testSelectorChangedAfterAllConsumerDisconnected`
    (`a_subscription_takes_another_key_shared_mode_once_its_consumers_are_gone`), and
    `testAllowOutOfOrderDeliveryChangedAfterAllConsumerDisconnected`
    (`a_subscription_takes_another_out_of_order_setting_once_its_consumers_are_gone`).
  - Partly covered: `testSendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector`
    (`sticky_ranges_take_the_keys_whose_hash_they_hold`),
    `testNoKeySendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector`
    (`sticky_ranges_take_messages_without_a_key_by_producer_and_sequence`), and
    `testOrderingKeyWithHashRangeExclusiveStickyKeyConsumerSelector` (`sticky_ranges_go_by_the_ordering_key`): each
    consumer gets the messages whose hash its ranges hold, each key's in order. That the half it leaves unacknowledged
    comes again, which the ack timeout brings, waits for part 2a.
  - Their variants with batching and on non-persistent topics differ in the Java producer and the broker, not in the
    consumer.

## 2a. Acks and redelivery, in the engine

Not ported yet.

- Grouping. Java `AcknowledgementsGroupingTrackerTest`: `testAckTracker`, `testBatchAckTracker`,
  `testAckTrackerMultiAck`, `testBatchAckTrackerMultiAck`, `testImmediateAckingTracker`,
  `testImmediateAcksWaitForTheSubscription`, `testFlushWithoutPendingAcksWritesNothing`,
  `testPeriodicFlushSkipsTrackerWithoutNewAcks`, `testDoIndividualBatchAckAsync`,
  `testDoIndividualBatchAckNeverAffectIsDuplicate`; `LastCumulativeAckTest` (3, by name). Go
  `ack_grouping_tracker_test.go`: `TestTimedTrackerIndividualAck`, `TestTimedTrackerCumulativeAck`,
  `TestTimedTrackerIsDuplicate`, `TestDuplicateAfterClose`, `TestCloseFlushWithoutTimer`, `TestCloseFlushWithTimer`,
  `TestTrackerPendingAcks`, and `TestCachedTracker`'s flush at the size limit.
- A batch acknowledged whole once all its messages are, which 4.0's brokers need: they ignore the indexes of a partial
  ack. Go `TestAckTracker`, `TestAckingMessageIDBatchOne`, `TestAckingMessageIDBatchTwo` (`impl_message_test.go`);
  `TestBatchMessageIDWithAckTracker` (nine acks send nothing, the tenth one entry ack),
  `TestSingleMessageIDNoAckTracker`, `TestBatchMessageIDNoAckTracker`.
- Duplicates. Go `TestMessageReceivedAllMessagesDuplicate` (a redelivered batch already acknowledged is dropped and its
  permits returned); Java `ConsumerImplTest.testGetMessageAtSyncsAckSetInMessageIdWithBrokerAckSet`.
- Negative acks. Go `TestNacksTracker`, `TestNacksWithBatchesTracker`; Java `NegativeAcksTrackerTest` (4),
  `NegativeAcksTest.testNegativeAcksDeleteFromUnackedTracker`; Java's 100 ms floor on the delay.
- Everything redelivered on Exclusive and Failover, with the consumer epoch. Java
  `UnAckedMessageTrackerTest.testAckTimeoutReportsAllRedeliveredMessages`;
  `MessageRedeliveryTest.testRedeliveryAddEpoch`, `testRedeliveryAddEpochAndPermits`.
- The ack timeout. Java `UnAckedMessageTrackerTest.testAddAndRemove`;
  `ConsumerImplTest.testMessagesAreNotTrackedForAckTimeoutOnNonPersistentTopic` and its persistent twin;
  `UnAcknowledgedMessagesTimeoutTest.testCheckUnAcknowledgedMessageTimer`, `testSingleMessageBatch`.
- Waiting on question 2: the nack precision, Go `TestNegativeAckPrecisionBitCnt` and Java
  `testConfigureNegativeAckPrecisionBitCnt`.
- Waiting on question 1: redelivery backoff, Java `NegativeAcksTest.testNegativeAcksWithBackoff`,
  `UnAcknowledgedMessagesTimeoutTest.testCheckUnAcknowledgedMessageRedeliveryTimer`,
  `UnAckedMessageRedeliveryTrackerTest`; Go `TestNackBackoffTracker`.

## 2b. Seek, unsubscribe, subscribe and permits, in the engine

Not ported yet.

- Seek. Java `ConsumerImplTest.testSeekAsyncInternal` (waits out a disconnection, refuses a second seek, sends one
  request); `ConsumerSeekBatchIndexAckTest.testSeekReplaysBatchAfterSuccessWhileDisconnected`;
  `AcknowledgementsGroupingTrackerTest.testFlushAndCleanDiscardsAllAckTypes`. Java's rule for the entry a seek starts
  at: the indexes before the start are dropped, not acknowledged.
- On the simulated broker, as `SubscriptionSeekTest`'s dispatcher tests have it: a seek disconnects every Shared
  consumer, and only Failover's active one.
- Subscribe. Go `TestIsNonRetriableSubscribeError`, with Java's retriable errors; Java
  `ProducerConsumerInternalTest.testExclusiveConsumerWillAlwaysRetryEvenIfReceivedConsumerBusyError`.
- Permits. Java `ConsumerImplTest.testClearReceiverQueueDiscardsQueuedMessages`,
  `testReconnectSendsPendingAcksBeforeFlowPermits`; `ConsumerQueuePermitTest` (9, by name).
- The rest of `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition`, its unsubscribes (part 1).
- Waiting on question 2: pause, Java `ConsumerImplTest.testResumeFlushesPermitsToBroker`,
  `testConsumerCreatedWhilePaused`. Java's pause stops asking for messages and still hands over what is queued; the
  engine's pause, which drains, stays the V5 consumers'.

## 3. The classic consumer's machine, and one consumer task in core

Not ported yet.

- Java `ConsumerImplTest.testNotifyPendingReceivedCallback_*`, `testReceiveAsyncCanBeCancelled`, `testClose`,
  `testMessageEnqueuedAfterCloseIsDiscarded`; `ConsumerCloseTest` (2: a waiting receive ends on close, and on a
  deleted topic).
- The links' subscribe. Go `TestGrabConn_HandlerRegisteredBeforeSubscribe`, `_MessageReceivedDuringSubscribe_NilConn`,
  `_HandlerRemovedOnSubscribeFailure`, `_HandlerRemovedOnSubscribeTimeout` (on a timeout, the consumer is closed on the
  same connection), and the rest of `TestGrabConn_BrokerFrameDuringSubscribe` (part 1).
- `apache-pulsar`'s tests pass unchanged.

## 4a. The classic crate's consumer, on a topic that isn't partitioned

Not ported yet.

- Builder. Java `ConsumerBuilderImplTest`: the defaults (`testLoadConfNotModified`, `testLoadConf`; batch-index acks
  wait on question 4), the validation family (about 30); `UnAcknowledgedMessagesTimeoutTest.testAckTimeoutMinValue` (1 s
  at least); `ConsumerImplTest.testAutoGenerateConsumerName`. Go `TestConsumerWithInvalidConf` (with Java's errors),
  `TestConsumerWithInvalidPriorityLevel`, `TestConsumerNegativeReceiverQueueSize` (inverted: Java refuses it).
- Basics. Go `TestProducerConsumer`, `TestBatchMessageReceive`, `TestConsumerSubscriptionEarliestPosition`,
  `TestConsumerReceiveTimeout` (Java's shape: no message, not an error), `TestConsumerReceiveErrAfterClose`,
  `TestConsumerName`, `TestConsumerEventTime`, `TestConsumerWithoutEventTime`, `TestProducerName`,
  `TestConsumerMetadata`, `TestConsumerConnectError`, `TestConsumerKeepReconnectingAndThenCallClose`,
  `TestConsumerCompression`, `TestConsumerMultiCompressions`, `TestConsumerCompressionWithBatches`. Java
  `PersistentTopicE2ETest.testReceiveWithTimeout`; `SimpleProducerConsumerTest`'s close-fails-a-waiting-receive family
  (4), `testInvalidSequence`.
- Acks. Go `TestConsumerAck` (a close flushes the acks), `TestConsumerNoBatchCumulativeAck`,
  `TestConsumerBatchCumulativeAck`, `TestConsumerAckCumulativeOnSharedSubShouldFailed`, `TestAckWithMessageID`,
  `TestConsumerBatchIndexAckDisabled`; Java `KeySharedSubscriptionTest.testCannotUseAcknowledgeCumulative`,
  `ConsumerAckTest` (3).
- Negative acks and the ack timeout. Go `TestConsumerNack`, `TestGetDeliveryCount`, and `TestConsumerWithInterceptors`'
  nack scenario, asserting Java's redelivery of everything on Exclusive; Java
  `UnAcknowledgedMessagesTimeoutTest.testExclusiveSingleAckedNormalTopic`, `testExclusiveCumulativeAckedNormalTopic`;
  `PerMessageUnAcknowledgedRedeliveryTest` (Exclusive, Failover).
- Seek, unsubscribe, flow. Go `TestConsumerSeekByTime`, `TestConsumerUnSubscribe`, `TestConsumerFlow`; Java
  `SubscriptionSeekTest.testSeekIsByReceive` (Java's seek, exclusive of the id), `ConsumerUnsubscribeTest`. Waiting on
  question 2: Go `TestConsumerSeek` (an inclusive start).
- Against 4.0.14 and 5.0.1, what the simulated broker models: Failover makes active the consumer the simulated broker
  picks, and hands over when it closes (`testSimpleConsumerEventsWithoutPartition`); a key stays on one consumer
  (`testSendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`); on Exclusive, the ack timeout redelivers
  everything (`PerMessageUnAcknowledgedRedeliveryTest`); a batch acknowledged over two ack groups isn't redelivered
  (`ConsumerRedeliveryTest.testAckNotSent`, the client's batch-index acks off); seek by id and by time
  (`SubscriptionSeekTest.testSeek`, `testSeekTime`).

## 4b. The other checks against 4.0.14 and 5.0.1

Not ported yet: about 50 scenarios, in a PR of their own as step 2's checks were.

- PLAN.md's: a Java v4 producer feeding Rust consumers of each type, and Java and Rust consumers on one subscription.
- Subscription types. Java `PersistentTopicE2ETest.testSingleClientMultipleSubscriptions`,
  `testMultipleClientsMultipleSubscriptions`, `testSubscriptionTypeTransitions`, `testMessageRedelivery`;
  `PersistentQueueE2ETest.testSimpleConsumerEvents`, `testReplayOnConsumerDisconnect`;
  `SimpleProducerConsumerTest.testPriorityConsumer`, `testSharedSamePriorityConsumer`.
- Failover. Java `PersistentFailoverE2ETest.testActiveConsumerFailoverWithDelay`, with the stock one-second delay.
- `Key_Shared`. Java `KeySharedSubscriptionTest`: sticky ranges, `testConsumerCrash...`, keyless messages, ordering
  keys, `testHashRangeConflict`, `testWithMessageCompression`, `testCheckConsumersWithSameName`,
  `testOrderingWhenAddingConsumers`, `testDeliveryOfRemainingMessagesWithoutDeadlock`; `testRemoveFirstConsumer` and
  `testOrderingAfterReconnects` if they hold without the `unblockStuckSubscriptionEnabled=true` Java's class sets
  (stock: off). Go `TestConsumerKeyShared`, `TestConsumerKeySharedWithOrderingKey` (with many keys: the stock brokers
  hash consistently), `TestKeyBasedBatchProducerConsumerKeyShared` and its ordering twin (the Java producer batches by
  key), `TestConsumerKeySharedWithDelayedMessages`.
- Acks. On 5.0.1 only, whose broker acknowledges batch indexes: Java `BatchMessageIndexAckTest` (2),
  `ConsumerAcknowledgmentGroupSizeTest.testFlushAtMaxGroupSize`, `NegativeAcksTest.testNegativeAcksWithBatch`; Go
  `TestBatchIndexAck`. On 4.0.14 only, whose broker doesn't: Java `BatchMessageIndexAckDisableTest` (2). On each, with
  its broker's sets: Go `TestAckIDList`. On both: Java `ConsumerDedupPermitsUpdateTest.testConsumerDedup`,
  `SimpleProducerConsumerTest.testBackoffAndReconnect`,
  `ConsumerRedeliveryTest.testMessageRedeliveryAfterUnloadedWithEarliestPosition`.
- Negative acks and the ack timeout. Java `NegativeAcksTest.testNegativeAcks` (its non-partitioned variants),
  `testNegativeAcksWithBatchAckEnabled`; `ExposeMessageRedeliveryCountTest.testRedeliveryCount`,
  `testRedeliveryCountWhenConsumerDisconnected`; `ConsumerRedeliveryTest.testUnAckMessageRedeliveryWithReceiveAsync`;
  `MessageRedeliveryTest.testDoNotRedeliveryMarkDeleteMessages`.
- Seek. Java `SubscriptionSeekTest.testSeekForBatch`,
  `testShouldCloseAllConsumersForMultipleConsumerDispatcherWhenSeek`,
  `testOnlyCloseActiveConsumerForSingleActiveConsumerDispatcherWhenSeek`, `testSeekBoundaryDropDoesNotLeakPermit`.
  Waiting on question 2: `testSeekForBatchMessageAndSpecifiedBatchIndex`,
  `SimpleProducerConsumerTest.testConsumerStartMessageIdAtExpectedPos` (an inclusive start).
- Unsubscribe. Java `BrokerClientIntegrationTest.testSharedConsumerUnsubscribe`. Waiting on question 2:
  `testUnsubscribeForce`.
- Basics and flow. Java `SimpleProducerConsumerTest.testConsumerSubscriptionInitialize`,
  `PersistentTopicE2ETest.testConsumerFlowControl`, `ConsumerRedeliveryTest.testConsumerWithPermitReceiveBatchMessages`.
  Waiting on question 2: `SimpleProducerConsumerTest.testPauseAndResume` and its unloading twin;
  `ConsumerConfigurationTest.testReadCompact*`; `NonDurableSubscriptionTest.testNonDurableSubscription` and Go
  `TestConsumerNonDurable`; `TopicTerminationTest` (3).

## 5. Partitioned topics

Not ported yet.

- Engine and API. Java `UnAckedTopicMessageRedeliveryTrackerTest` (`-partition-1` isn't `-partition-10`); the
  partition rows of master's `MultiTopicsConsumerImplTest` (by name); Go's invariant from
  `TestInternalTopicSubscribeToPartitions...` (a new partition's consumer is subscribed before its first permits).
  Waiting on question 2: `MultiTopicsConsumerPauseTest` (new partitions stay paused).
- Real. Java `PartitionedProducerConsumerTest`: `testRoundRobinProducer`, `testAsyncPartitionedProducerConsumer` and
  its queue-size-one twin, `testFairDistributionForPartitionConsumers`, `testMessageIdForSubscribeToSinglePartition`,
  `testAutoUpdatePartitionsForProducerConsumer`. `SimpleProducerConsumerTest.testPartitionedTopicWithOnePartition`,
  `testFailOverConsumerPriority`; `PersistentFailoverE2ETest.testSimpleConsumerEventsWithPartition`;
  `TopicsConsumerImplTest.testConsumerDistributionInFailoverSubscriptionWhenUpdatePartitions`;
  `SubscriptionSeekTest.testSeekOnPartitionedTopic` (to the latest), `testSeekTimeOnPartitionedTopic`;
  `UnAcknowledgedMessagesTimeoutTest.testSharedSingleAckedPartitionedTopic`;
  `ExposeMessageRedeliveryCountTest.testRedeliveryCountWithPartitionedTopic`;
  `MessageRedeliveryTest.testMultiConsumerRedeliveryAddEpoch`; `NegativeAcksTest`'s partitioned variants and
  `testFailoverConsumerBatchCumulateAck`; `KeySharedSubscriptionTest.testCustomStickyRange`. Go
  `TestPartitionTopicsConsumerPubSub`, `TestConsumerAddTopicPartitions`, `TestConsumerShared`,
  `TestPartitionTopic_ActiveConsumerChanged`, `TestConsumerSeekByTimeOnPartitionedTopic`.
- Waiting on question 3: seek by a received id on a partitioned consumer; Java
  `SubscriptionSeekTest.testSeekWithNonOwnerTopicMessage`.
- Waiting on question 2: Go `TestConsumerGetLastMessageIDs`, `TestPartitionConsumerGetLastMessageIDs`.

## Behaviour no Java or Go test covers

New tests, in the part named:

- `allowOutOfOrderDelivery` as an application sees it (4b).
- A negative ack or the ack timeout on Exclusive or Failover with messages still queued, end to end (4a).
- The ack timeout on a partitioned Failover subscription (5).
- Seek on `Key_Shared` (4b).
- Subscription properties as the broker keeps them (4b).
- Each partition's queue, `min(queue, 50000 / partitions)` (5).

## Not ported

- **Go-only.** `TestPriorityConsumer` (it passes through Go's extra prefetch); the error kinds of
  `TestConsumerWithInvalidConf`; Go's nack on Exclusive, which names messages and keeps its queue;
  `TestMessageReceived*Discarded`, which drop and acknowledge everything up to the start; the tracker's immediate and
  size-only modes; `TestAckIDList`'s error map and metrics; `TestAckResponseNotBlocked`; four `TestGrabConn_*`
  bookkeeping tests; `TestConsumerWithBackoffPolicy`; the `OnClose` interceptor tests; the memory-limit and auto-scaled
  queue tests; `TopicTerminated` as not retriable; a single-slot sticky range refused.
- **Java-only.** Protocol v11 variants, Java's scheduling (`AcknowledgmentsGroupingFlushesTest`), autoscaling
  (`ConsumerImplTest.testMaxReceiverQueueSize`), memory, buffer-release, lock and race tests.
- **Out of scope.** What [9](../docs/9-classic-api.md) §2 leaves for later: broker-confirmed acks (Go
  `TestAckWithResponse`, `TestCumulativeAckWithResponse`), dead-letter topics, chunking, encryption and transactions;
  and message listeners, batch receive and interceptors. Redelivery backoff, unless question 1 brings it in.
- **Step 4's.** Per-topic settings (`ConsumerImplTest.testTopicPriorityLevel`), consumers on several topics or a
  pattern, and readers.
- **The broker's.** Its dispatcher and selector internals, which the simulated broker takes as its reference.
- **Settings a stock broker lacks.** Unacked-message limits, `Key_Shared` disabled, entries per ledger
  (`ConsumerRedeliveryTest.testOrderedRedelivery`, `MessageRedeliveryTest.testRedelivery`), and master's balanced
  Failover assignment (`testConsistentHashing*`).

## Waiting on a decision

1. **The ack timeout now, redelivery backoff later?** ([5](../docs/5-segment-engine.md) §6, question 1.) The backoff
   rows wait on it.
2. **Java v4's consumer options that step 3 doesn't name:** pause and resume with `startPaused`,
   `startMessageIdInclusive`, forced unsubscribe, non-durable subscriptions, `readCompacted`, `getLastMessageId`,
   `hasReachedEndOfTopic`, the nack precision. Proposed: later, with the message listener.
3. **The topic in the ids the consumer hands out**, as Java's `TopicMessageId`, so that a partitioned consumer seeks by
   a received id: the same bytes, and a change to the published `MessageId`.
4. **Batch-index acks by default?** Java 4.0.14's client defaults to off, and 4.1's and later to on. Proposed: on. A
   4.0 broker ignores the partial acks, and part 2a acknowledges each batch whole once all its messages are.

Behaviour inside step 3 that the ports pin down, with no question: redelivered messages already acknowledged are
dropped; subscribe errors are retried as Java retries them; a consumer without a name gets one; the negative-ack delay
is 100 ms at least; each partition's queue is `min(queue, 50000 / partitions)`.

[p-consumer]: ../crates/apache-pulsar-protocol/tests/consumer.rs
[tk-types]: ../crates/apache-pulsar-testkit/tests/subscription_types.rs
[tk-world]: ../crates/apache-pulsar-testkit/tests/world.rs
