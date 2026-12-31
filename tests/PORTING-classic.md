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
This file maps the consumer's, which step 3 of [PLAN.md](../PLAN.md) ports in nine parts, each porting its own rows,
and those of several topics and of the reader, which step 4 ports in seven. Step 5 ports the rest of Java's v4 tests
that are in scope, by area, and maps each area's here with its part.

The Java tests are those of [apache/pulsar](https://github.com/apache/pulsar) at `v4.0.14` and `v5.0.1`, the Go tests
those of [apache/pulsar-client-go](https://github.com/apache/pulsar-client-go) at `27e4313`, after v0.20.0. Ports keep
the scenario, not the code. Where Go and Java v4 behave differently, the port asserts Java's. Tests of Java fixes that
are only on master are ported too: they assert behaviour this client wants, which a 4.0.14 or 5.0.1 Java client may
lack. Rows marked *(by name)* were classified from their names; each is read when its part ports it.

## Statuses

`PORTING.md`'s: *covered*, *partly covered*, *not ported*, *Java-only*, *the broker's* and *out of scope*, with
*Go-only* for what only the Go client does. The rows of the parts to come are in scope and not ported yet.

The layers: the *engine*, the sans-IO consumer or producer against the simulated broker, for Java's unit tests over
mocks and Go's tracker tests; the *API*, the classic crate against the simulated broker over loopback; and *real*
brokers, 4.0.14 and 5.0.1, beside the Java v4 client of each image. The real brokers run stock, as users run them: a
test that needs a setting a stock broker lacks runs on the line that has it, asserts each line's behaviour, or isn't
ported.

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

- Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition` (covered): each consumer hears whether it is
  the active one; only the active one receives; when it closes, the other hears that it is active now, and gets what the
  first didn't acknowledge, then the rest, in order. With part 2b's unsubscribe, a closed consumer can't, and the last
  one can, which removes the subscription. Simulated cluster: [`subscription_types.rs`][tk-types]
  `only_the_active_consumer_receives_and_another_takes_over_when_it_goes`.
- Java `PersistentTopicE2ETest.testSubscriptionTypeTransitions` (covered): a consumer of another type is refused while
  the subscription has consumers, and taken once they are gone. Simulated cluster: [`subscription_types.rs`][tk-types]
  `a_subscription_changes_type_only_once_its_consumers_are_gone`.
- Go `TestGrabConn_BrokerFrameDuringSubscribe` (partly covered): a frame the broker sends a consumer before it answers
  the subscribe reaches the consumer. A consumer that joins a Failover subscription without changing its active
  consumer is told so before the answer. Unit: [`consumer.rs`][p-consumer] `news_of_the_active_consumer_is_passed_on`.
  Simulated cluster: [`world.rs`][tk-world] `a_failover_subscription_feeds_its_active_consumer`;
  [`subscription_types.rs`][tk-types] `the_active_consumer_of_a_partition_goes_by_priority_then_name`. The links' part,
  passing the frame to a consumer whose subscribe is in flight, is part 3b's.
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
  - Covered, with part 2a's ack timeout: `testSendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector`
    (`sticky_ranges_take_the_keys_whose_hash_they_hold`),
    `testNoKeySendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector`
    (`sticky_ranges_take_messages_without_a_key_by_producer_and_sequence`), and
    `testOrderingKeyWithHashRangeExclusiveStickyKeyConsumerSelector` (`sticky_ranges_go_by_the_ordering_key`): each
    consumer gets the messages whose hash its ranges hold, each key's in order, and the half it leaves unacknowledged
    comes again.
  - Their variants with batching and on non-persistent topics differ in the Java producer and the broker, not in the
    consumer.

## 2a. Acks and redelivery, in the engine

Done. The simulated broker redelivers an Exclusive or Failover subscription in order, from a new consumer epoch, as
`PersistentDispatcherSingleActiveConsumer` does. It keeps track of the messages acknowledged in a batch, as 5.0.1 does
by default, or ignores an ack of a part of one, as 4.0.14 does.

The engine's own tests, [`consumer.rs`][p-consumer], have the tests named below without a file. Java's are those of
`AcknowledgementsGroupingTrackerTest`, unless another class is named.

- Grouping.
  - Go `TestTimedTrackerIndividualAck` (covered): a group goes out full, or at its time.
    `a_group_of_acks_goes_out_full_or_at_its_time`. Go `TestNoCacheTracker` (partly covered), there too: in a group of
    one, an individual ack goes out at once, but a cumulative one waits for the group time, as in Java.
  - Go `TestTimedTrackerCumulativeAck` and Java `LastCumulativeAckTest`, 3 tests (covered): the highest position goes
    out, once. `cumulative_acks_go_out_once_a_group`, `a_cumulative_ack_covers_what_is_at_or_before_it`.
  - Go `TestTrackerPendingAcks` (covered): a group counts entries. `a_group_of_acks_counts_entries`.
  - Java `testFlushWithoutPendingAcksWritesNothing`, `testPeriodicFlushSkipsTrackerWithoutNewAcks` (covered): nothing
    to send, no timer; acks made while disconnected go out on the next subscription. `nothing_goes_out_without_acks`,
    `a_batch_finished_while_disconnected_goes_out_whole`.
  - Java `testImmediateAckingTracker`, its list form `testImmediateBatchAckingTracker`, and
    `testImmediateAcksWaitForTheSubscription` (covered): without grouping, at once, or on the next subscription.
    `acks_without_grouping_wait_for_the_subscription`.
  - Java `testDoIndividualBatchAckAsync` (covered): an ack of a part of a batch names the messages left.
    `an_ack_of_a_part_of_a_batch_names_what_is_left`.
  - Go `TestCloseFlushWithTimer` (covered): a close sends the acks waiting. `close`.
- A batch acknowledged whole once all its messages are.
  - Go `TestAckTracker`, `TestAckingMessageIDBatchOne`, `TestAckingMessageIDBatchTwo`,
    `TestBatchMessageIDWithAckTracker`, `TestSingleMessageIDNoAckTracker`, `TestBatchMessageIDNoAckTracker` (covered):
    `a_batch_is_acknowledged_whole_with_the_last_of_its_messages`. Simulated cluster, [`consumer.rs`][tk-consumer]:
    `a_batch_is_acknowledged_whole_on_a_broker_without_batch_index_acks`, `a_cumulative_ack_inside_a_batch`.
  - Java `ConsumerImplTest.testGetMessageAtSyncsAckSetInMessageIdWithBrokerAckSet` (covered): the messages delivered are
    what is left to acknowledge. `a_batch_delivered_in_part_is_whole_with_what_was_delivered`.
- Duplicates.
  - Java `testAckTracker`, `testBatchAckTracker`, `testAckTrackerMultiAck`, `testBatchAckTrackerMultiAck`, and Go
    `TestCachedTracker` (covered): `messages_acknowledged_are_duplicates`, and for the flush of a full group
    `acks_go_out_together`.
  - Java `testDoIndividualBatchAckNeverAffectIsDuplicate` and Go `TestTimedTrackerIsDuplicate` (covered):
    `messages_of_a_batch_acknowledged_are_duplicates`.
  - Go `TestMessageReceivedAllMessagesDuplicate` (covered): a batch acknowledged that comes again is dropped, and its
    permits returned. `a_batch_acknowledged_whole_is_a_duplicate`.
- Negative acks.
  - Go `TestNacksTracker`, `TestNacksWithBatchesTracker` (covered):
    `each_entry_negatively_acknowledged_is_asked_for_once`. Java's 100 ms at least:
    `a_negative_ack_waits_a_tenth_of_a_second_at_least`.
  - Java `NegativeAcksTest.testNegativeAcksDeleteFromUnackedTracker` (covered):
    `a_negative_ack_takes_its_entry_out_of_the_ack_timeout`.
- Everything again, from a new consumer epoch. Java's first two tests raise the consumer's epoch by hand; here, the
  messages are on their way as everything is asked for again.
  - Java `MessageRedeliveryTest.testRedeliveryAddEpoch`, `testRedeliveryAddEpochAndPermits` (covered). Simulated
    cluster, [`consumer.rs`][tk-consumer]: `what_is_on_its_way_as_everything_is_asked_for_again_comes_once`,
    `everything_comes_again_within_the_permits`.
  - Java `MessageRedeliveryOwnBrokerTest.testRedeliveryWhileReconnecting` (covered), only on master:
    `nothing_is_asked_for_again_while_not_subscribed`.
- The ack timeout.
  - Java `UnAckedMessageTrackerTest.testAckTimeoutReportsAllRedeliveredMessages` (covered), only on master:
    `an_entry_times_out_at_the_first_tick_past_its_timeout`.
  - Java `UnAckedMessageTrackerTest.testAddAndRemove` (covered), and
    `UnAcknowledgedMessagesTimeoutTest.testSingleMessageBatch` (partly covered: its second half has a redelivery
    backoff): `an_entry_is_held_until_it_is_acknowledged_whole`.
  - Java `ConsumerImplTest.testMessagesAreNotTrackedForAckTimeoutOnNonPersistentTopic`,
    `testMessagesAreStillTrackedForAckTimeoutOnPersistentTopic` (covered):
    `a_non_persistent_topic_has_nothing_to_acknowledge_or_ask_for`.
  - Java `UnAcknowledgedMessagesTimeoutTest.testCheckUnAcknowledgedMessageTimer` (covered). Simulated cluster,
    [`consumer.rs`][tk-consumer]: `a_message_past_the_ack_timeout_comes_again`.
- Not ported.
  - Java-only: what Java does after a write that fails (`testFailedWriteCannotRestoreAcksAcrossCleanup`,
    `testFlushRetainsPendingIndividualAckOnSendFailureWithoutAckReceipt`,
    `testFlushFailsAckFutureOnSendFailureWithAckReceipt`, `testMixedChunkAndBatchAcksRestoreAfterWriteFailure`), where
    here the connection is lost, and the broker delivers again what it didn't hear was acknowledged; an exception in
    Java's flush task (`testPeriodicFlushRetriesAfterAFailure`); an ack's properties
    (`testIndividualAckPropertiesAreCheckedAfterInterceptor`); the locks of `UnAckedMessageRedeliveryTrackerTest`, 2
    tests.
  - Go-only: `TestDuplicateAfterClose`, since a closed consumer takes no message here; `TestCloseFlushWithoutTimer`,
    since a group time of zero groups nothing here, as in Java, where Go groups by size alone.
  - Message listeners, for later: the `WithListener` twins of `ConsumerImplTest`'s two ack timeout tests.
  - Chunks, out of scope: `UnAckedMessageTrackerTest.testTrackChunkedMessageId`,
    `testAckTimeoutKeepsChunkMappingsOfMessagesNotTimedOut`.
  - Redelivery backoff, for later (question 1): Java `NegativeAcksTrackerTest` (4),
    `NegativeAcksTest.testNegativeAcksWithBackoff`,
    `UnAcknowledgedMessagesTimeoutTest.testCheckUnAcknowledgedMessageRedeliveryTimer`,
    `UnAckedMessageRedeliveryTrackerTest`'s other 2; Go `TestNackBackoffTracker`.
  - The nack precision, for later (question 2): Go `TestNegativeAckPrecisionBitCnt`, Java
    `NegativeAcksTest.testConfigureNegativeAckPrecisionBitCnt`.

Where the engine differs from Java, mostly by asking for, or keeping, no more than it needs:

- A new subscription drops the negative acks and the ack timeouts waiting, since the broker delivers those messages
  again at once, and forgets the last cumulative ack, since the broker may never have had it. Java keeps them all.
- The ack of a whole entry, or a cumulative ack past it, cancels its negative ack. A second negative ack of an entry
  that waits already adds nothing. Java asks for the entry in the first case, and twice in the second.
- The acks waiting go out before a request for messages, which would otherwise bring back what they acknowledge.
- The messages of an entry asked for again are dropped wherever they are in the queue. Java drops those at its head, and
  the others come twice.
- Asking for everything drops the negative acks waiting. Java asks for those messages again later.
- Asking for everything while the consumer isn't subscribed does nothing, and doesn't raise its epoch.
- A batch that a cumulative ack covers in part stays under the ack timeout. Java stops tracking it.
- The messages compacted out of a batch don't keep it from being acknowledged whole.
- A negative ack on a non-persistent topic does nothing. Java sends the request, which the broker ignores.

## 2b. Seek, unsubscribe, subscribe and permits, in the engine

Done. The simulated broker takes a seek as 4.0.14's and 5.0.1's `PersistentSubscription` does: it closes the consumers
it delivers to, starts the subscription again at the entry named, or at the first one published at the time given or
after it, and then answers. It can hold the answer back, for the subscribe that 5.0.1 can answer first. It lets a
subscription's last consumer unsubscribe, which removes the subscription.

The engine's own tests, [`consumer.rs`][p-consumer], have the tests named below without a file. The seeks against the
simulated cluster are in [`seek.rs`][tk-seek].

- Seek.
  - Java `ConsumerImplTest.testSeekAsyncInternal` (covered): a seek waits out a disconnection, a second one is refused,
    and one request goes out. `a_seek_waits_for_the_subscription_and_refuses_another`.
  - Java `AcknowledgementsGroupingTrackerTest.testFlushAndCleanDiscardsAllAckTypes` (covered), only on master: a seek
    forgets the acks of every kind. `a_seek_forgets_every_kind_of_ack`.
  - Java `ConsumerSeekBatchIndexAckTest.testSeekReplaysBatchAfterSuccessWhileDisconnected` (covered), only on master: a
    batch acknowledged in part comes again whole. [`seek.rs`][tk-seek]
    `a_seek_answered_while_not_subscribed_replays_a_batch`.
  - Java `SubscriptionSeekTest`, which parts 4a and 4b run against real brokers too, in [`seek.rs`][tk-seek]:
    - Covered: `testSeek` (`a_seek_by_id_moves_the_subscription`), `testSeekTime`
      (`a_seek_by_time_moves_the_subscription`), `testSeekIsByReceive` and `testSeekBoundaryDropDoesNotLeakPermit`
      (`a_seek_to_a_message_receives_the_next_one`),
      `testShouldCloseAllConsumersForMultipleConsumerDispatcherWhenSeek` and
      `testOnlyCloseActiveConsumerForSingleActiveConsumerDispatcherWhenSeek`
      (`a_seek_closes_the_consumers_the_broker_delivers_to`).
    - Covered since step 4's part 1, which brought Java's `startMessageIdInclusive`: `testSeekForBatch`
      (`a_seek_to_a_message_of_a_batch_receives_the_next_one_or_it`).
    - Out of scope, with chunks: `testSeekBoundaryDropDoesNotLeakPermitForChunkedMessage`.
- Unsubscribe.
  - Java `BrokerClientIntegrationTest.testSharedConsumerUnsubscribe` (covered), which part 4b runs against real brokers
    too: the broker refuses it while the subscription has another consumer. [`subscription_types.rs`][tk-types]
    `only_the_last_consumer_of_a_subscription_can_unsubscribe`.
  - The last steps of `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition` (§1).
- Subscribe.
  - Go `TestIsNonRetriableSubscribeError` (covered, for the first subscribe): which refusals are worth retrying. Go goes
    by the same table once it subscribed. The port asserts Java's rule there: all of them, unless the topic is gone.
    `which_refusals_of_a_subscribe_are_worth_retrying`.
  - Java `ProducerConsumerInternalTest.testExclusiveConsumerWillAlwaysRetryEvenIfReceivedConsumerBusyError` (covered).
    Simulated cluster: [`consumer.rs`][tk-consumer] `an_exclusive_consumer_outlasts_its_former_connection`.
- Permits.
  - Java `ConsumerImplTest.testClearReceiverQueueDiscardsQueuedMessages`, and only on master
    `testReconnectSendsPendingAcksBeforeFlowPermits` (covered):
    `a_reconnect_sends_its_acks_then_grants_the_receiver_queue_once`.
  - Java `ConsumerQueuePermitTest`, 9 tests, only on master:
    - Covered: `testStaleSubscribeReplyOnSameConnectionDoesNotInitializeNewAttempt` and
      `testStaleSubscribeTimeoutOnSameConnectionRetainsResizedQueuePermits`
      (`a_stale_answer_to_a_subscribe_changes_nothing`).
    - Partly covered, for what they have besides a receiver queue that Java resizes:
      `testReconnectAndResizeGrantCapacityOnce` (`a_reconnect_sends_its_acks_then_grants_the_receiver_queue_once`) and
      `testSubscribeReplySendsCurrentEpochBeforeResizedQueuePermits` (`nothing_is_asked_for_again_while_not_subscribed`:
      the epoch doesn't go up while the consumer subscribes). And
      `testFailedUnsubscribeFromSubscribeCallbackRetainsInitialGrant`
      (`a_refused_unsubscribe_leaves_the_consumer_as_it_was`), whose paused variant isn't ported: the classic consumer
      doesn't pause (question 2).
    - For part 5: `testParentInitializesQueuePermitsOnce` and
      `testStaleInitializationDoesNotBypassParentOnSameConnection`, where a partitioned consumer's children wait for it
      before they ask for messages.
    - Java-only: `testMemoryShrinkDuringFailedUnsubscribeRetainsPermitDebt` and
      `testMemoryTriggeredResizeDoesNotAcquireConsumerMonitor`, Java's receiver queue resized as memory runs short.
- Not built (question 2): pause, Java `ConsumerImplTest.testResumeFlushesPermitsToBroker`,
  `testConsumerCreatedWhilePaused`. Java's pause stops asking for messages and still hands over what is queued; the
  engine's pause, which drains, stays the V5 consumers'.

Where the engine differs from Java:

- A seek is done as soon as the broker says so. Java's waits for the consumer's next connection.
- The acks made before a seek never go out after it. Java sends those waiting if the consumer is connected again when
  the answer comes.
- A subscription that the broker answers before the seek asks for no message until the seek is answered.
- A consumer that stays subscribed through a seek, as Failover's inactive ones do, gives back the permits of the
  messages it drops, and asks for everything again: some may have come for the new position, before the answer. Java's
  only drops them.
- The batch that a seek starts in is acknowledged whole once the messages after the start are. In Java the ones left out
  count as not acknowledged.
- While an unsubscribe is out, the consumer goes on. Java's counts as closing, and refuses to receive.
- The first subscribe fails at once if the topic is terminated or its name isn't valid, as Go's does. Java's tries again
  until the operation timeout.

## 3a. One consumer task in core

No rows of its own: `apache-pulsar`'s tests pass unchanged, its Queue and Checkpoint consumers running on core's
consumer task.

## 3b. The classic consumer's machine

Done. `ClassicConsumer` runs a `SegmentConsumer` on a topic that isn't partitioned, as the consumer task's `Machine`
([9](../docs/9-classic-api.md) §7). Its unit tests drive it by hand, in [`classic_consumer.rs`][p-classic]; core's
tests run it in its task over loopback, against the simulated broker, in [`tests/consumer.rs`][core-consumer], which
has the tests named below without a file. Part 4a wraps it in the classic crate's consumer.

- Receives.
  - Java `ConsumerImplTest.testNotifyPendingReceivedCallback_EmptyQueueNotThrowsException` and `_WorkNormally`
    (covered): a message that comes while no receive waits stays for the next one, and a receive waiting gets the next
    message. `a_message_stays_for_the_next_receive`, `a_waiting_receive_gets_the_next_message`.
  - Java `ConsumerImplTest.testReceiveAsyncCanBeCancelled` (covered): a receive dropped while it waits is gone, and
    nothing is lost, nor when it is dropped once answered. `a_dropped_receive_loses_nothing`.
  - Java `_CompleteWithException` and `_CompleteWithExceptionWhenMessageIsNull` (Java-only): Java's internals complete a
    receive with an error, or with no message. A receive here fails only once the consumer is closed.
  - Java `_InterceptorsWorksWithPrefetchDisabled` and `testBatchReceiveAsyncCanBeCancelled` (out of scope):
    interceptors, and batch receive.
- Close.
  - Java `ConsumerImplTest.testClose` (covered): a negative ack of a message the consumer never had doesn't keep it from
    closing. `closes_after_a_negative_ack_of_a_message_it_never_had`.
  - Java `ConsumerImplTest.testMessageEnqueuedAfterCloseIsDiscarded`, only on master (covered): a message that comes
    once the consumer is closing is dropped. Unit: [`classic_consumer.rs`][p-classic]
    `a_message_that_comes_after_close_is_discarded`.
  - Java `ConsumerCloseTest.testReceiveWillDoneAfterClosedConsumer` and `testReceiveWillDoneAfterTopicDeleted`
    (covered): a receive waiting ends once the consumer closes, or once its topic is deleted, which closes it.
    `a_waiting_receive_ends_once_the_consumer_closes`, `a_waiting_receive_ends_once_the_topic_is_deleted`.
- Subscribing again. Java `ConsumerImplTest.testCorrectBackoffConfiguration` (covered): the consumer waits 100 ms
  before it subscribes again, then twice as long each time, up to 60 s. Unit: [`classic_consumer.rs`][p-classic]
  `subscribes_again_through_refusals_until_the_topic_is_gone`, and the backoff's own `doubles_up_to_the_max`.
- The links' subscribe.
  - Go `TestGrabConn_HandlerRegisteredBeforeSubscribe` and the rest of `TestGrabConn_BrokerFrameDuringSubscribe` (part
    1) (covered): the consumer listens before it subscribes, so what the broker says of Failover's active consumer
    before it answers reaches the application. `the_news_of_the_active_consumer_reaches_the_listener`. Unit:
    [`classic_consumer.rs`][p-classic] `passes_on_the_news_of_the_active_consumer`.
  - Go `TestGrabConn_HandlerRemovedOnSubscribeFailure` (partly covered): a refused subscribe leaves nothing behind, and
    the consumer subscribes again as another one. That the consumer id is unregistered isn't observable.
    `a_refused_subscribe_leaves_nothing_behind`.
  - Go `TestGrabConn_HandlerRemovedOnSubscribeTimeout` (covered), as Java's v4 consumer does it: a subscribe that times
    out is closed on its connection, in case the broker creates the consumer still, and the one tried next is the only
    one that holds a consumer. `a_subscribe_that_times_out_is_closed`.
  - Go `TestGrabConn_MessageReceivedDuringSubscribe_NilConn` (Go-only): Go's consumer read a connection it didn't have
    yet. Here what the broker pushes during a subscribe waits for its answer.
- New, as no Java or Go test covers them at this layer.
  - The task's seeks and unsubscribes. `a_seek_moves_the_subscription`,
    `a_refused_seek_leaves_the_subscription_where_it_was`, `a_seek_drops_what_a_waiting_receive_holds`,
    `a_seek_drops_what_a_dropped_receive_gave_back`, `a_seek_drops_what_a_receive_answered_before_it_gives_back`,
    `an_unsubscribe_removes_the_subscription_once_the_consumer_is_its_last_one`. Unit:
    [`classic_consumer.rs`][p-classic] `a_seek_asks_the_broker_and_ends_with_its_answer`,
    `an_unsubscribe_closes_the_consumer_once_the_broker_removed_the_subscription`. Simulated cluster: a seek the
    broker fails, [`world.rs`][tk-world] `a_failed_seek_moves_nothing`.
  - A Failover consumer without a listener, as Java's v4 consumer without a `ConsumerEventListener`, drops the news of
    the active consumer. `a_consumer_without_a_listener_works_without_the_news_of_the_active_consumer`.
  - An ask for a consumer whose connection closed is answered at once. `an_ask_without_a_link_is_answered_at_once`.
- `apache-pulsar`'s tests pass unchanged.

## 4a. The classic crate's consumer, on a topic that isn't partitioned

Done. The classic crate's consumer runs `ClassicConsumer` in core's consumer task, in the thread-safe, local and
blocking APIs, with Java v4's builder and defaults, batch-index acks on as from Java 4.1 (question 4), and
read-compacted subscriptions (question 2). Its tests, [`consumer_tests.rs`][c-consumer], run it against the simulated
broker over loopback, and have the tests named below without a file. Its checks against 4.0.14 and 5.0.1 are in
[`tests/integration/main.rs`][c-integration].

- Builder.
  - Java `ConsumerBuilderImplTest`, for the settings the classic builder has (covered): the topic or the subscription
    name missing or blank, the consumer name blank, a property's key or value blank, the priority level negative, and
    `testMaxAcknowledgmentGroupSizeInvalid`. With `UnAcknowledgedMessagesTimeoutTest.testAckTimeoutMinValue` (1 s at
    least), `ConsumerConfigurationTest.testReadCompactPersistentShared` and `testReadCompactNonPersistentExclusive`,
    and Go `TestConsumerWithInvalidConf` (with Java's errors) and `TestConsumerWithInvalidPriorityLevel`:
    `subscribe_refuses_invalid_settings`.
  - Go `TestConsumerNegativeReceiverQueueSize` (covered, inverted): the size is unsigned, so it can't be negative, and
    a queue of none is refused. `subscribe_refuses_invalid_settings`.
  - Java `ConsumerBuilderImplTest.testLoadConfNotModified`, `ConsumerImplTest.testAutoGenerateConsumerName`, and Go
    `TestConsumerName` (covered): `a_consumer_subscribes_with_java_v4s_defaults`.
  - Go `TestConsumerMetadata`, Java `ConsumerBuilderImplTest.testConsumerBuilderImplWhenPropertiesAreCorrect`,
    `ConsumerConfigurationTest.testReadCompactPersistentExclusive` and `testReadCompactPersistentFailover` (covered):
    the builder's settings reach the broker. `the_builders_settings_reach_the_broker`.
  - The rest of `ConsumerBuilderImplTest`. Java-only: its null checks; `testLoadConf`, a map of settings; a negative
    delay, which a `Duration` can't be; the properties given as a map, which Java refuses empty; and the mocks of
    `testConsumerBuilderImpl` and `testConsumerBuilderImplWhenNumericPropertiesAreValid`; and a negative total
    receiver queue across partitions, which a `u32` can't be. Step 4's: the lists of topics, the pattern's period,
    `testTopicConsumerBuilder`. Out of scope: the crypto, dead-letter, batch-receive and redelivery-backoff settings.
    Not built (question 2): `testStartPaused`, and `testConsumerMode`'s non-durable subscription. Not ported:
    `testReplicateSubscriptionState`, a setting step 3 doesn't name.
- Receives.
  - Go `TestProducerConsumer`, `TestBatchMessageReceive`, `TestConsumerEventTime`, `TestProducerName` and
    `TestConsumerWithoutEventTime` (covered): a message carries what its producer set.
    `a_message_carries_what_its_producer_set`.
  - Go `TestConsumerCompression`, `TestConsumerMultiCompressions` and `TestConsumerCompressionWithBatches` (covered):
    `a_consumer_reads_what_each_codec_compressed`.
  - Go `TestConsumerSubscriptionEarliestPosition` (covered): `a_new_subscription_starts_at_its_initial_position`.
  - Go `TestConsumerReceiveTimeout`, as Java `PersistentTopicE2ETest.testReceiveWithTimeout` has it (covered): no
    message within the timeout isn't an error. `a_receive_with_a_timeout_gives_nothing_when_no_message_comes`.
  - Go `TestConsumerFlow` (covered): `a_consumer_with_a_small_receiver_queue_gets_every_message`.
- Close.
  - Go `TestConsumerReceiveErrAfterClose`, and Java `SimpleProducerConsumerTest.testFailReceiveAsyncOnConsumerClose`
    and `testReceiveAsyncCompletedWhenClosing` on a topic that isn't partitioned (covered): a receive waiting fails
    once the consumer closes, and so does whatever is asked of it after.
    `a_closed_consumer_fails_what_waits_and_what_follows`. Their partitioned consumers are part 5's, and
    `batchReceiveAsync` is out of scope.
  - Java `SimpleProducerConsumerTest.testInvalidSequence`, the consumer's half (covered): a closed client subscribes
    nothing (`subscribe_refuses_invalid_settings`), and a closed consumer neither receives nor unsubscribes
    (`a_closed_consumer_fails_what_waits_and_what_follows`). Its ack of a message that a producer built, which has no
    id, can't be written here.
  - Go `TestConsumerKeepReconnectingAndThenCallClose` and `TestConsumerConnectError` (covered):
    `a_consumer_whose_broker_went_still_closes`.
- Acks.
  - Go `TestConsumerAck` (a close sends the acks waiting) and `TestAckWithMessageID` (covered):
    `acknowledged_messages_dont_come_again`.
  - Go `TestConsumerNoBatchCumulativeAck`, `TestConsumerBatchCumulativeAck` and
    `TestConsumerAckCumulativeOnSharedSubShouldFailed`, and Java
    `KeySharedSubscriptionTest.testCannotUseAcknowledgeCumulative` (covered):
    `a_cumulative_ack_acknowledges_every_message_up_to_its_own`.
  - Java `ConsumerAckTest`, 6 tests. Partly covered, for their acks, without the interceptor and the stats they read:
    `testIndividualAck` (`acknowledged_messages_dont_come_again`, and for a batch's messages
    `batch_index_acks_are_on_by_default`), `testIndividualAckList` (`acknowledged_messages_dont_come_again`) and
    `testCumulativeAck` (`a_cumulative_ack_acknowledges_every_message_up_to_its_own`). Out of scope: `testAckResponse`
    (transactions) and `testAckReceipt` (broker-confirmed acks). Java-only: `testAcknowledgeWithNullMessageId`.
  - Batch-index acks on by default, and Go `TestConsumerBatchIndexAckDisabled` (covered): a batch acknowledged in part
    comes again without the messages acknowledged from a broker that keeps track of them, as 5.0's does, and whole from
    one that doesn't, as 4.0's; without them, a batch's acks go out once all its messages are acknowledged.
    `batch_index_acks_are_on_by_default`.
- Negative acks and the ack timeout.
  - Go `TestConsumerNack` and `TestGetDeliveryCount` (covered): `negatively_acknowledged_messages_come_again`.
  - Go `TestConsumerWithInterceptors`' negative acks, asserting Java's redelivery of everything on Exclusive (covered,
    without the interceptors), with messages still queued, which no Java or Go test has end to end:
    `on_an_exclusive_subscription_a_negative_ack_has_everything_not_acknowledged_come_again`.
  - Java `UnAcknowledgedMessagesTimeoutTest.testExclusiveSingleAckedNormalTopic` and
    `testExclusiveCumulativeAckedNormalTopic` (covered): `the_ack_timeout_has_what_isnt_acknowledged_come_again`.
  - Java `PerMessageUnAcknowledgedRedeliveryTest`, 5 tests. Covered: `testExclusiveAckedNormalTopic` and
    `testFailoverAckedNormalTopic` (`on_exclusive_the_ack_timeout_has_what_isnt_acknowledged_come_again_each_time` and
    its Failover twin). Partly covered: `testSharedAckedNormalTopic`, whose port, the Shared twin, waits for the ten
    messages that come again the second time, where Java counts the first five. Part 5's:
    `testSharedAckedPartitionedTopic`. Java-only: `testUnAckedMessageTrackerSize`, Java's tracker without an ack
    timeout.
  - Java's `redeliverUnacknowledgedMessages()` (new): `redeliver_unacknowledged_messages_has_them_come_again`.
- Seek and unsubscribe.
  - Java `SubscriptionSeekTest.testSeekIsByReceive` (Java's seek, exclusive of the id) and Go `TestConsumerSeekByTime`
    (covered): `a_seek_moves_the_subscription`. And how a seek fails, as Java's does (new):
    `a_seek_fails_as_javas_does`.
  - Go `TestConsumerUnSubscribe` (covered), and Java `ConsumerUnsubscribeTest.testConsumerUnsubscribeReference`
    (partly covered: Java counts the consumers its client holds, and here the broker has none left):
    `an_unsubscribe_removes_the_subscription_and_closes_the_consumer`.
  - Go `TestConsumerSeek`, from an inclusive start: in step 4's part 1.
- Subscription types, against the simulated broker.
  - Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition` (covered): each consumer's listener
    hears whether it is the active one, on partition -1. `a_failover_subscriptions_consumers_hear_which_is_active`.
  - Go `TestConsumerKeyShared` and Java
    `KeySharedSubscriptionTest.testSendAndReceiveWithHashRangeExclusiveStickyKeyConsumerSelector` (covered here, and
    run against real brokers in part 4b): `key_shared_consumers_share_the_keys`.
  - A non-persistent topic (new): `a_non_persistent_topic_has_consumers_too`.
- The thread-safe and blocking APIs (new): `the_thread_safe_client_subscribes_on_its_loops`,
  `the_blocking_api_consumes`.
- Against 4.0.14 and 5.0.1, what the simulated broker models, in [`tests/integration/main.rs`][c-integration]:
  - Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithoutPartition` (covered): the broker makes active the
    consumer that the simulated broker picks, and hands over when it closes.
    `failover_hands_over_as_the_simulated_broker_does`.
  - Java `KeySharedSubscriptionTest.testSendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector` (covered): a
    key stays on one consumer. `key_shared_keeps_each_key_on_one_consumer`.
  - Java `PerMessageUnAcknowledgedRedeliveryTest.testExclusiveAckedNormalTopic`, shortened (covered): on Exclusive,
    the ack timeout redelivers everything not acknowledged, with messages still queued.
    `the_ack_timeout_redelivers_everything_on_exclusive`.
  - Java `ConsumerRedeliveryTest.testAckNotSent` (covered), with the client's batch-index acks off: a batch
    acknowledged over two ack groups doesn't come again, and one acknowledged in part comes again whole.
    `a_batch_comes_again_unless_all_its_messages_were_acked`.
  - Java `SubscriptionSeekTest.testSeek` and `testSeekTime` (covered), with the ids before the topic's first ledger
    and after its last: `a_seek_moves_the_subscription_by_id_and_by_time`.

Where the classic consumer differs from Java: its receiver queue holds one message at least. Java's consumer without a
queue, of size 0, isn't built.

## 4b. The other checks against 4.0.14 and 5.0.1

Done. The checks run in [`tests/integration`][c-integration], beside the Java v4 client of each broker's image, which
produces and subscribes for them through `ClassicTool.java`. They read what the broker did from a topic's stats and
internal stats, which they ask the broker's admin REST API for: it answers in milliseconds, where `pulsar-admin`, which
prints the same, starts a JVM. A 5.0 broker keeps the acks of a batch's messages by default, and a 4.0 broker doesn't:
the ack checks expect of each what it does, and the one only a broker that keeps them passes is ignored on 4.0.14.

- PLAN.md's, in `subscriptions.rs`: a Java v4 producer feeding Rust consumers of each type, with Go
  `TestKeyBasedBatchProducerConsumerKeyShared` (covered), since the Java producer batches by key:
  `rust_consumers_of_each_type_read_a_java_producer`. Java and Rust consumers on one subscription:
  `java_and_rust_consumers_share_a_subscription`.
- Subscription types, in `subscriptions.rs`, all covered.
  - Java `PersistentTopicE2ETest.testSingleClientMultipleSubscriptions` and `testMultipleClientsMultipleSubscriptions`:
    `a_second_exclusive_consumer_is_refused`. `testSubscriptionTypeTransitions`:
    `a_subscription_changes_type_once_its_consumers_are_gone`. `testMessageRedelivery`:
    `unacknowledged_messages_come_again_when_asked`.
  - Java `PersistentQueueE2ETest.testSimpleConsumerEvents`: `shared_consumers_drain_a_backlog_between_them`.
    `testReplayOnConsumerDisconnect`: `a_shared_consumer_that_goes_leaves_its_messages_to_the_other`.
  - Java `SimpleProducerConsumerTest.testPriorityConsumer`: `a_lower_priority_consumer_waits_while_others_have_room`.
    `testSharedSamePriorityConsumer`, with the limit of unacknowledged messages a namespace's policy, where Java sets
    the broker's: `a_consumer_holding_too_many_unacknowledged_messages_gets_no_more`.
- Failover. Java `PersistentFailoverE2ETest.testActiveConsumerFailoverWithDelay` (covered), with the stock delay of a
  second: `failover_waits_a_second_then_gives_one_consumer_everything`.
- `Key_Shared`, in `key_shared.rs`, all covered. The stock brokers place each auto-split consumer at 100 points of a
  ring, from its name, so the tests name their consumers, and read the ranges each got from the topic's stats.
  - Java `KeySharedSubscriptionTest`: the sticky ranges, by key, by ordering key and without a key
    (`sticky_ranges_take_the_keys_whose_hash_they_hold`); `testHashRangeConflict`
    (`a_sticky_range_that_overlaps_another_is_refused`);
    `testConsumerCrashSendAndReceiveWithHashRangeAutoSplitStickyKeyConsumerSelector`, with Go `TestConsumerKeyShared`,
    on a persistent topic and a non-persistent one (`auto_split_shares_the_keys_and_hands_them_over`); keyless
    messages (`auto_split_shares_messages_without_a_key`); `testWithMessageCompression`
    (`a_key_shared_consumer_reads_compressed_batches`); `testCheckConsumersWithSameName`
    (`consumers_may_share_a_name`); `testOrderingWhenAddingConsumers` and `testRemoveFirstConsumer`
    (`a_consumer_that_joins_waits_for_the_keys_it_takes`); `testDeliveryOfRemainingMessagesWithoutDeadlock`, without
    its race (`a_consumer_that_comes_back_waits_for_its_keys`).
  - Ordering keys: Java `testOrderingKeyWithHashRangeAutoSplitStickyKeyConsumerSelector`, Go
    `TestConsumerKeySharedWithOrderingKey`, and the ordering keys of Go
    `TestOrderingOfKeyBasedBatchProducerConsumerKeyShared`. `auto_split_goes_by_the_ordering_key`.
  - Go `TestConsumerKeySharedWithDelayedMessages`, the messages delayed five seconds where Go's wait three, so that
    the broker's count of those it holds is read in time: `delayed_messages_come_at_their_time`.
- Acks, in `acks.rs`, all covered.
  - Java `BatchMessageIndexAckTest.testBatchMessageIndexAckForSharedSubscription`, on 5.0.1:
    `acks_within_a_batch_keep_its_messages_from_coming_again`.
  - Java `BatchMessageIndexAckTest.testBatchMessageIndexAckForExclusiveSubscription` on 5.0.1, and
    `BatchMessageIndexAckDisableTest.testBatchMessageIndexAckForExclusiveSubscription` on 4.0.14:
    `a_cumulative_ack_within_a_batch_holds_where_the_broker_keeps_it`.
  - Java `BatchMessageIndexAckDisableTest.testBatchMessageIndexAckForSharedSubscription`, on both, which deliver the
    rest of the batch differently: `the_ack_timeout_brings_a_batch_again_less_what_the_broker_kept`.
  - Java `ConsumerAcknowledgmentGroupSizeTest.testFlushAtMaxGroupSize`, with the broker's count of the messages not
    acknowledged for Java's ack receipts, which shows the acks of a batch's messages on 5.0.1 only:
    `acks_go_out_once_a_group_is_full`.
  - Go `TestBatchIndexAck`, on each line with its broker's sets:
    `batch_acks_outlive_the_consumer_where_the_broker_keeps_them`. Go `TestAckIDList`, with batch-index acks on and
    off: `a_list_of_acks_holds_where_the_broker_keeps_them`.
  - Java `ConsumerDedupPermitsUpdateTest.testConsumerDedup`, without the consumer of no queue: the held acks go out
    before the consumer asks for messages again, so the broker delivers none again, and the consumer's dropping of
    duplicates isn't reached. `held_acks_go_out_before_the_consumer_asks_for_more`.
- Negative acks, the ack timeout and redeliveries, in `redelivery.rs`, all covered.
  - Java `NegativeAcksTest.testNegativeAcks`, its rows on a topic that isn't partitioned, with the broker's count of
    the messages delivered for Java's look at its ack-timeout tracker:
    `negatively_acknowledged_messages_come_again_once`. `testNegativeAcksWithBatch`, on both lines, as it sends no
    ack: `a_batch_comes_again_at_its_first_negative_ack_delay`. `testNegativeAcksWithBatchAckEnabled`:
    `negatively_acknowledged_batches_come_again`.
  - Java `ExposeMessageRedeliveryCountTest.testRedeliveryCount`: `the_redelivery_count_grows_with_each_ack_timeout`.
    `testRedeliveryCountWhenConsumerDisconnected`: `messages_left_by_a_consumer_that_goes_come_again_uncounted`.
  - Java `ConsumerRedeliveryTest.testUnAckMessageRedeliveryWithReceiveAsync`:
    `receives_waiting_get_the_messages_and_the_ack_timeout_again`.
    `testMessageRedeliveryAfterUnloadedWithEarliestPosition`:
    `an_unloaded_topic_delivers_what_wasnt_acknowledged_again`.
  - Java `MessageRedeliveryTest.testDoNotRedeliveryMarkDeleteMessages`, with the broker's count of the messages
    delivered, since `pulsar-admin` takes too long for Java's check:
    `the_ack_timeout_brings_back_no_message_the_backlog_dropped`.
  - Not ported: Java `SimpleProducerConsumerTest.testBackoffAndReconnect`, which restarts the broker that every check
    shares. Unloading the topic covers the consumer's subscribing again.
- Seek, in `seek.rs`, all covered. Java `SubscriptionSeekTest.testSeekForBatch`, after the message, and since step
  4's part 1 at it, with `startMessageIdInclusive`: `a_seek_into_a_batch_resumes_at_the_message_or_after_it`.
  `testShouldCloseAllConsumersForMultipleConsumerDispatcherWhenSeek`, on Shared and `Key_Shared`:
  `a_seek_reconnects_every_consumer_of_a_shared_subscription`.
  `testOnlyCloseActiveConsumerForSingleActiveConsumerDispatcherWhenSeek`, from either consumer:
  `a_seek_on_failover_reconnects_only_the_active_consumer`. `testSeekBoundaryDropDoesNotLeakPermit`, and within a
  batch: `a_seek_leaves_room_for_the_message_after`. Step 4's part 1 has the others of the inclusive start:
  `testSeekForBatchMessageAndSpecifiedBatchIndex`, `SimpleProducerConsumerTest.testConsumerStartMessageIdAtExpectedPos`.
- Unsubscribe. Java `BrokerClientIntegrationTest.testSharedConsumerUnsubscribe` (covered), without the forced
  unsubscribe: `only_the_last_shared_consumer_may_unsubscribe`.
- Basics and flow, all covered. Java `SimpleProducerConsumerTest.testConsumerSubscriptionInitialize`:
  `a_new_subscription_starts_at_its_initial_position`. `PersistentTopicE2ETest.testConsumerFlowControl`:
  `the_consumer_asks_for_more_as_it_takes_messages`.
  `ConsumerRedeliveryTest.testConsumerWithPermitReceiveBatchMessages`:
  `a_consumer_gets_whole_batches_whatever_it_asked_for`.
- Read compacted, in `compaction.rs`, covered. Java `CompactionTest.testCompaction`, with keys that repeat in turn for
  Java's random ones: `a_compacted_read_gets_the_last_message_of_each_key`. `testReadCompactedBeforeCompaction`:
  `a_compacted_read_gets_every_message_before_compaction`.

## 5a. Partitioned topics: the consumer

Done. On a partitioned topic, the classic consumer runs a consumer per partition, as Java's `MultiTopicsConsumerImpl`
runs a `ConsumerImpl` per partition. The engine's tests are in [p-classic] and [p-consumer], the API's in
[c-consumer], and the checks against 4.0.14 and 5.0.1 in `partitioned.rs` of [c-integration].

- Engine, all covered.
  - Java `ConsumerQueuePermitTest.testParentInitializesQueuePermitsOnce`, only on master, and Go
    `TestInternalTopicSubscribeToPartitionsPublishesConsumersBeforeDispatchingMessages`: no partition asks for messages
    before all have subscribed. `a_held_consumer_asks_for_messages_once_released`,
    `subscribes_on_every_partition_and_asks_for_messages_once_all_did`. Master's
    `testStaleInitializationDoesNotBypassParentOnSameConnection`: `a_held_consumer_that_subscribes_again_still_waits`,
    `a_partition_that_subscribes_again_still_waits_for_the_others`.
  - Java `UnAckedTopicMessageRedeliveryTrackerTest.testRemoveTopicMessagesDoesNotMatchPrefixTopic`, where
    `-partition-1` isn't `-partition-10`: `acks_go_to_the_partition_their_id_names`,
    `a_seek_of_a_partition_leaves_the_ack_timeouts_of_the_others`.
  - Master's `MultiTopicsConsumerImplTest`, its partition rows. `testSelectiveSeekRefillsOnlySoughtPartition`, and
    `testSelectiveSeekGivesBackPermitsOfDroppedMessageOnce` without its listener:
    `a_seek_to_a_message_moves_its_partition`. `testSelectiveSeekKeepsMessagesOfSkippedPartition`, in the same test:
    the other partitions keep the messages they have in, and since step 4's part 2 those that a receive had taken too.
    `testConsumerCleanupOnSubscribeFailure`, for a partition's subscribe:
    `a_partition_refused_fails_the_subscribe_once_all_have_answered`.
    `testDontCheckForPartitionsUpdatesOnNonPartitionedTopics`: `subscribes_on_segment_0`. Its other rows are about
    consumers of several topics (step 4's), listeners, batch receive and pause (out of scope or not built), or Java's
    own bookkeeping (Java-only).
  - Java `MultiTopicsConsumerImpl`, read for what its tests leave out:
    `each_partition_holds_its_share_of_the_receiver_queue`, `receives_take_the_partitions_messages_in_turn`,
    `negative_acks_go_to_their_partition_and_redeliveries_to_all`, `a_seek_by_time_moves_every_partition`,
    `an_unsubscribe_removes_the_subscription_on_every_partition`,
    `passes_on_the_news_of_each_partitions_active_consumer`, `a_partition_added_later_that_fails_gets_no_consumer`.
  - Java `PartitionedProducerConsumerTest.testMessageIdForSubscribeToSinglePartition`:
    `a_consumer_on_a_partition_acknowledges_its_ids_on_segment_0`. `testAutoUpdatePartitionsForProducerConsumer`:
    `subscribes_on_the_partitions_added_since`.
- API, all covered. Go `TestPartitionTopicsConsumerPubSub`:
  `a_consumer_on_a_partitioned_topic_gets_every_partitions_messages`. Java
  `PartitionedProducerConsumerTest.testMessageIdForSubscribeToSinglePartition`:
  `a_messages_id_carries_its_partitions_index`.
  `testAutoUpdatePartitionsForProducerConsumer`: `the_consumer_follows_partitions_added_later`.
  `PerMessageUnAcknowledgedRedeliveryTest.testSharedAckedPartitionedTopic`:
  `on_a_partitioned_topic_the_ack_timeout_has_what_isnt_acknowledged_come_again`.
  `SubscriptionSeekTest.testSeekTimeOnPartitionedTopic`: `a_seek_on_a_partitioned_topic_moves_every_partition_or_one`.
  `PersistentFailoverE2ETest.testSimpleConsumerEventsWithPartition`:
  `a_failover_subscriptions_consumers_are_each_active_on_partitions`. `MultiTopicsConsumerImpl.unsubscribeAsync`:
  `an_unsubscribe_on_a_partitioned_topic_removes_the_subscription_everywhere`. Go `TestConsumerReceiveErrAfterClose`,
  and Java `SimpleProducerConsumerTest.testFailReceiveAsyncOnConsumerClose`, on a partitioned topic:
  `a_closed_consumer_on_a_partitioned_topic_fails_what_waits_and_what_follows`.
- Real, all covered. Go `TestPartitionTopicsConsumerPubSub`, at the ids of a Java producer's receipts:
  `a_consumer_reads_every_partition`. Java `PersistentFailoverE2ETest.testSimpleConsumerEventsWithPartition`:
  `failover_makes_a_consumer_active_on_each_partition`.
  `PartitionedProducerConsumerTest.testAutoUpdatePartitionsForProducerConsumer`:
  `the_consumer_follows_partitions_added_later`. `SubscriptionSeekTest.testSeekTimeOnPartitionedTopic` and Go
  `TestConsumerSeekByTimeOnPartitionedTopic`, with an unsubscribe: `seeks_and_an_unsubscribe_act_on_every_partition`.

Where the classic consumer differs from Java:

- Each partition keeps its own ack timeout, which on Exclusive and Failover brings back that partition's messages
  only. Java's brings back every partition's.
- A partition added later holds its share of the new count. Java's holds the whole receiver queue.
- A seek of one partition keeps the other partitions' messages, as master's Java does. 4.0.14's and 5.0.1's drop them.
- An unsubscribe is refused while a partition isn't subscribed, and if the broker refuses it on some partitions, the
  consumer goes on with those. Java's unsubscribes the partitions it can and turns `Failed`: its acks, and any other
  unsubscribe, fail.

## 5b. Partitioned topics: the other checks against 4.0.14 and 5.0.1

Done. The checks are in `partitioned.rs` of [c-integration], but for the rows that run 4b's checks of `redelivery.rs`
on a partitioned topic too.

- Real, all covered.
  - Java `PartitionedProducerConsumerTest.testRoundRobinProducer`, `testAsyncPartitionedProducerConsumer` and its
    queue-size-one twin: `a_consumer_gets_each_message_a_round_robin_producer_spreads`.
    `testFairDistributionForPartitionConsumers`, with all five of the second partition's messages, where Java wants
    four: `receives_take_each_partitions_messages_in_turn`.
  - Java `SimpleProducerConsumerTest.testPartitionedTopicWithOnePartition`:
    `a_topic_of_one_partition_reads_alike_by_either_name`. `testFailOverConsumerPriority`, with the consumer active on
    each partition: `failover_picks_among_the_consumers_of_the_highest_priority`.
  - Java `TopicsConsumerImplTest.testConsumerDistributionInFailoverSubscriptionWhenUpdatePartitions`:
    `failover_spreads_the_partitions_added_over_its_consumers`. Go `TestPartitionTopic_ActiveConsumerChanged`, with
    the messages of each partition: `failover_moves_the_partitions_as_consumers_come_and_go`.
  - Java `SubscriptionSeekTest.testSeekOnPartitionedTopic`, to the latest position and the earliest, in 5a's check:
    `seeks_and_an_unsubscribe_act_on_every_partition`.
  - Java `UnAcknowledgedMessagesTimeoutTest.testSharedSingleAckedPartitionedTopic` and
    `testFailoverSingleAckedPartitionedTopic`, whose consumers are Shared too, without the redelivery backoff of their
    other rows (question 1): `the_ack_timeout_brings_back_what_a_shared_consumer_left_on_every_partition`.
  - Java `ExposeMessageRedeliveryCountTest.testRedeliveryCountWithPartitionedTopic`, in 4b's check:
    `the_redelivery_count_grows_with_each_ack_timeout`. `MessageRedeliveryTest.testMultiConsumerRedeliveryAddEpoch`,
    by what the epochs do, since the classic API doesn't show them:
    `a_redelivery_brings_every_message_once_more_from_every_partition`.
  - Java `NegativeAcksTest.testNegativeAcks`, its partitioned rows, in 4b's check:
    `negatively_acknowledged_messages_come_again_once`. `testFailoverConsumerBatchCumulateAck`:
    `a_cumulative_ack_within_a_batch_holds_through_a_redelivery`.
  - Java `KeySharedSubscriptionTest.testCustomStickyRange`, with the keys each consumer gets:
    `sticky_ranges_take_their_keys_on_every_partition`.
  - Go `TestConsumerShared`, with a share for each consumer: `shared_consumers_share_the_messages_of_every_partition`.
    `TestConsumerAddTopicPartitions`, with the partition each message comes from:
    `a_consumer_reads_the_partitions_a_producer_routes_to_once_added`.
- Step 4's: a seek by a received id on a consumer of several topics, in its part 2. Its part 1 has Java
  `SubscriptionSeekTest.testSeekWithNonOwnerTopicMessage`, and Go `TestConsumerGetLastMessageIDs` and
  `TestPartitionConsumerGetLastMessageIDs`.

## Step 4, part 1: what a consumer of one topic still lacked

Done. The ids a consumer hands out name the topic of their message, and acks, negative acks and seeks to a message go
to the partition that the id names (question 3). A consumer can start inclusive and give the last message ids
(question 2), and the total receiver queue of its partitions can be set (question 5). The engine's tests are in
[p-classic], [p-consumer] and [`seek.rs`][tk-seek], core's in [core-consumer], the API's in [c-consumer] and
[`message_id.rs`][c-message-id], and the checks against 4.0.14 and 5.0.1 in `seek.rs`, `partitioned.rs`,
`last_message_ids.rs` and `compaction.rs` of [c-integration].

- The topic in the ids, all covered.
  - Java `TopicMessageIdImplTest.hashCodeTest` and `equalsTest`, and `MessageIdCompareToTest`'s
    `testMessageIdImplCompareToTopicMessageId` and `testBatchMessageIdImplCompareToTopicMessageId`: the topic takes no
    part in an id's equality, hash or order. `ids_are_equal_whatever_topic_they_name`,
    `ids_order_whatever_topic_they_name`.
  - Java `MultiTopicsConsumerTest.testSeekCustomTopicMessageId`: a seek moves the partition that its id names, whether
    a consumer or a producer gave the id. API and real: `a_seek_moves_the_partition_that_its_id_names`.
  - Java `SubscriptionSeekTest.testSeekWithNonOwnerTopicMessage`: an id that names no topic, or another one, is
    refused. Real: `a_seek_moves_the_partition_that_its_id_names`. API:
    `a_consumer_on_a_partitioned_topic_gets_every_partitions_messages`. Engine, for acks too:
    `acks_go_to_the_partition_their_id_names`, `an_id_of_another_topic_is_refused`.
  - Master's `TopicsConsumerImplTest.testSeekDropsMessagesHandedOverAfterTheSeekCompleted`: a seek by an id made of a
    producer's and a topic drops what came before it. The id: API `a_seek_moves_the_partition_that_its_id_names`. The
    drop: core's `a_seek_drops_what_a_waiting_receive_holds`, `a_seek_drops_what_a_dropped_receive_gave_back` and
    `a_seek_drops_what_a_receive_answered_before_it_gives_back`.
- The inclusive start.
  - Java `SubscriptionSeekTest.testSeekForBatch` and `testSeekForBatchMessageAndSpecifiedBatchIndex` (covered): a
    seek to a message of a batch delivers that message first. Engine: `the_message_a_seek_goes_after_is_left_out`,
    `a_seek_to_a_message_of_a_batch_receives_the_next_one_or_it`. API:
    `an_inclusive_consumer_receives_the_message_it_seeks_to`. Real, inclusive or not:
    `a_seek_into_a_batch_resumes_at_the_message_or_after_it`.
  - Java `SimpleProducerConsumerTest.testConsumerStartMessageIdAtExpectedPos` (covered), from the first message, one
    in the middle and the last, for Java's one picked at random: API `a_seek_resumes_at_the_message_or_after_it`, real
    `a_seek_gives_the_rest_of_the_topic`.
  - Go `TestConsumerSeek` (covered): API and real `a_seek_back_to_an_acknowledged_message_receives_it_again`.
  - Java `SubscriptionSeekTest.testSeekByFunction` (partly covered: a seek per partition in place of a function): API
    `an_inclusive_consumer_seeks_to_a_message_of_each_partition`, real
    `a_consumer_seeks_to_a_message_of_each_partition`.
- The last message ids.
  - Go `TestConsumerGetLastMessageIDs`, and what Java `TopicReaderTest.testHasMessageAvailable()`, the one without
    rows, checks of a last message id (covered): API and real `the_last_message_id_is_the_last_messages`.
  - Go `TestPartitionConsumerGetLastMessageIDs` (covered): engine `the_last_message_ids_come_from_every_partition`,
    API and real `each_partition_has_its_last_message_id`.
  - Java `GetLastMessageIdCompactedTest` (covered): `testGetLastMessageIdWhenLedgerEmpty`,
    `testGetLastMessageIdBeforeCompaction`, `testGetLastMessageIdAfterCompaction`,
    `testGetLastMessageIdAfterCompactionWithCompression`, `testGetLastMessageIdAfterCompactionEndWithNullMsg`,
    `testGetLastMessageIdAfterCompactionEndWithNullMsg2` and `testGetLastMessageIdAfterCompactionAllNullMsg`, each
    message an entry of its own and in batches. Real: `the_last_message_id_skips_what_compaction_removed`,
    `the_last_message_id_skips_what_compaction_removed_from_batches`.
  - Java `ClientCnxTest.testRemoveAndHandlePendingRequestInCnx` (covered): API
    `every_call_for_the_last_message_ids_completes_as_connections_go`.
  - Java `ConsumerImpl.getLastMessageIdAsync` and `MultiTopicsConsumerImpl.getLastMessageIdsAsync`, read for what
    their tests leave out (new): engine `the_last_message_ids_wait_for_the_partitions_to_subscribe_again`,
    `the_last_message_ids_fail_as_the_first_that_fails`; core
    `a_call_for_the_last_message_ids_gets_the_machines_answer`; API `the_last_message_ids_fail_as_javas_do`; real
    `a_non_persistent_topic_has_no_last_message_id`.
- The total receiver queue, Java's `maxTotalReceiverQueueSizeAcrossPartitions` (new): engine
  `each_partition_holds_its_share_of_the_receiver_queue`, API `the_partitions_share_the_total_receiver_queue`.

Where the classic consumer differs from Java:

- The ids of a consumer of a topic that isn't partitioned name its topic too. Its acks and seeks by an id that names
  another topic fail, and a negative ack by one is ignored. Java's v4 consumer of one topic never looks.
- A negative ack by an id that names a topic the consumer doesn't have is ignored. Java's throws a
  `NullPointerException`.
- `with_topic` replaces the topic an id names. Java's `TopicMessageId.create` keeps it.
- A call for the last message ids has one deadline, the operation timeout. Java's gives the wait for the connection
  and the request one each. A partition added since the call isn't asked.
- A last message id keeps the batch index that the broker gives, so that it equals the id of the message it names,
  alone in its batch too. Java's leaves out an index of 0. Where no message is left, both leave out the index of 0 that
  a 5.0 broker gives a compacted topic's position.

## Step 4, part 2: a list of topics

Done. The classic consumer takes several topics, partitioned or not, and runs a consumer on each of them, or on each
partition, as Java's `MultiTopicsConsumerImpl` does. The engine's tests are in [p-classic], core's in [core-consumer],
the API's in [c-consumer], and the checks against 4.0.14 and 5.0.1 in `several_topics.rs` of [c-integration].

- The list, in the API's `subscribe_refuses_invalid_settings`, unless another test is named.
  - Java `ConsumerBuilderImplTest`'s `testConsumerBuilderImplWhenTopicNamesVarargsHasBlankTopic`,
    `testConsumerBuilderImplWhenTopicNamesIsEmpty` and `testConsumerBuilderImplWhenTopicNamesHasBlankTopic`,
    `TopicsConsumerImplTest.testTopicsNameSubscribeWithBuilderFail`,
    `MultiTopicsConsumerImplTest.testValidTopicNames` and `MultiTopicsConsumerTest.testSameTopics` (covered): no topic,
    a blank or an invalid one, or one under two names.
  - Java `TopicsConsumerImplTest.testResubscribeSameTopic` (partly covered): a topic beside one of its own partitions
    is refused. Java's adds topics to a running consumer.
  - Java `TopicsConsumerImplTest.testGetConsumersAndGetTopics` (partly covered: `topic` adds to `topics`, and the
    consumer's own topic is Java's generated name; Java's also counts its inner consumers): engine
    `subscribes_on_every_topic_and_asks_for_messages_once_all_did`, API
    `a_consumer_on_several_topics_gets_every_topics_messages`.
- The messages, all covered.
  - Java `TopicsConsumerImplTest`'s `testDifferentTopicsNameSubscribe`, `multiTopicsInDifferentNameSpace`,
    `testSyncProducerAndConsumer` and `testAsyncConsumer`, 4.0.14's
    `TopicFromMessageTest.testMultiTopicConsumerNoBatchShortName` and `testMultiTopicConsumerBatchShortName`, and Go
    `TestMultiTopicConsumerReceive`: API `a_consumer_on_several_topics_gets_every_topics_messages`, real
    `a_consumer_reads_topics_of_every_kind`.
  - Java `MultiTopicsConsumerTest.testShouldMaintainOrderForIndividualTopicInMultiTopicsConsumer`: engine
    `receives_take_the_topics_messages_in_turn`, real `each_of_several_topics_keeps_its_order`.
  - Master's `ConsumerQueuePermitCompatibilityTest.testMultiTopicInitialPermitsReconnectAndSeek`: engine
    `subscribes_on_every_topic_and_asks_for_messages_once_all_did`, API `a_seek_without_a_topic_moves_every_topic`, real
    `seeks_and_last_message_ids_cover_several_topics`.
  - Java `SchemaTest.testMultiTopicSetSchemaProvider` and `testMultiTopicSetSchemaProviderWithKeyValue`, with generic
    records: API and real `each_topics_messages_read_with_its_own_schemas`.
- A topic that can't be subscribed, all covered.
  - Java `TopicsConsumerImplTest.testExclusiveSubscribe` and `MultiTopicsConsumerTest.testSubscriptionNotFound`: API
    `a_topic_that_refuses_the_consumer_fails_the_subscribe`, real
    `a_topic_that_refuses_the_consumer_fails_the_subscribe_on_several`.
  - Java `MultiTopicsConsumerImplTest.testConsumerCleanupOnSubscribeFailure`, whose lookup of the partitions fails:
    API `a_topic_whose_partitions_arent_known_fails_the_subscribe`.
  - Java `TopicsConsumerImplTest.testSubscriptionMustCompleteWhenOperationTimeoutOnMultipleTopics`: API
    `a_subscribe_on_several_topics_ends_by_the_operation_timeout`.
- Acks, the ack timeout and the unsubscribe.
  - Java `ConsumerAckListTest.testAckMessageInAnotherTopic` (covered), `MultiTopicsConsumerTest`
    `testAcknowledgeWrongMessageId` (partly covered: a producer's ids are refused, but those of a consumer of one topic
    name it here, and are taken), `MultiTopicsConsumerImplTest`
    `testBatchAcknowledgeRemovesOnlyAckedMessageIdsFromTracker` (partly covered: the list is split by topic; the tracker
    is Java's own), and Go `TestMultiTopicAckIDList` (partly covered: its row with a pattern is part 3's, and the error
    for each id is Go's). Engine `acks_go_to_the_topic_their_id_names`, API
    `acks_go_to_their_messages_topics`, real `a_list_of_acks_goes_to_its_messages_topics`.
  - Java `TopicsConsumerImplTest.testConsumerUnackedRedelivery` (covered): API
    `on_several_topics_the_ack_timeout_has_what_isnt_acknowledged_come_again`, real
    `the_ack_timeout_brings_back_what_is_left_on_each_of_several_topics`.
  - Go `TestMultiTopicConsumerUnsubscribe` (covered): API
    `an_unsubscribe_on_several_topics_removes_the_subscription_on_each`, real `a_consumer_reads_topics_of_every_kind`.
- Seeks and the last message ids. The real ones are all in `seeks_and_last_message_ids_cover_several_topics`.
  - Master's `MultiTopicsConsumerImplTest.testSelectiveSeekKeepsMessagesOfSkippedPartition`, for topics (covered, but
    for its row by a function): engine `a_seek_outdates_the_messages_of_the_topics_it_moves`, core
    `a_seek_of_a_topic_keeps_what_a_waiting_receive_holds_of_the_others` and
    `a_seek_of_a_topic_keeps_what_a_dropped_receive_gives_back_of_the_others`.
  - Java `TopicsConsumerImplTest.testSeekToNewerPosition` (partly covered: by time, neither by a function nor with a
    listener): API `a_seek_without_a_topic_moves_every_topic`, and real.
  - Java `SubscriptionSeekTest.testSeekByFunctionAndMultiTopic` (partly covered: a seek on each topic and partition in
    place of a function): API `a_seek_moves_the_topic_that_its_id_names`, and real.
  - Java `TopicsConsumerImplTest.testGetLastMessageId` and Go `TestMultiTopicGetLastMessageIDs` (covered): engine
    `the_last_message_ids_come_from_every_topic`, API `every_topic_has_its_last_message_id`, and real.
- The partitions of each topic, all covered.
  - Java `TopicsConsumerImplTest.testTopicAutoUpdatePartitions`, and `MultiTopicsConsumerImplTest`
    `testDontCheckForPartitionsUpdatesOnNonPartitionedTopics` for a list: engine
    `looks_the_partitioned_topics_up_all_at_once`, API and real
    `the_consumer_follows_the_partitions_added_to_each_topic`.
  - Java `MultiTopicsConsumerImplTest.testOnTopicsExtendedRemovedTopicCleansUnackedMessages`,
    `UnAckedTopicMessageRedeliveryTrackerTest`'s `testRemoveTopicMessages` and
    `testRemoveTopicMessagesDoesNotMatchPrefixTopic`, and `TopicMessageIdImplTest.testHasSameBasePartitionedTopic`, by
    what they are for: a topic found without partitions takes its messages along, and no other topic's. Engine
    `a_topic_left_without_partitions_has_its_consumers_closed`.
- Failover's active consumer (covered). Java `TopicsConsumerImplTest.testTopicsDistribution`: real
  `failover_spreads_the_topics_over_its_consumers`. Its listener, which learns the topic: engine
  `passes_on_the_news_of_each_topics_active_consumer`, API
  `a_consumer_on_several_topics_hears_which_it_is_active_on`.

Where the classic consumer differs from Java:

- `subscribe` looks up how many partitions each topic has before it subscribes on any: one that can't tell fails it with
  no subscription made. Java subscribes on each topic as soon as its own lookup is answered.
- The topics, and their last message ids, are in the order given. Java's builder sorts the names, and its last message
  ids come in no particular order.
- A topic beside one of its own partitions is always refused. In Java the outcome depends on which of the two lookups
  is answered first.
- The ids of a consumer of one topic name it, so a consumer of several takes them. Java's, of a topic that isn't
  partitioned, name none, and are refused.
- Each topic keeps its own ack timeout, as each partition does (5a).
- A seek of one topic keeps the other topics' messages, as master's Java does. 4.0.14's and 5.0.1's drop them.
- A consumer left without any topic to receive from, as its partitioned topics are found without partitions, closes.
  Java's stays, and waits for partitions to come back.

## Step 4, part 3: a pattern, by listing the namespace's topics

Done. The classic consumer takes the topics of a namespace that match a pattern, as Java's
`PatternMultiTopicsConsumerImpl` does, from the lists that it asks a broker for. The watch, which tells it of the
changes in between, is part 4's. The engine's tests are in [p-classic], core's in [core-consumer], the API's in
[c-consumer], the pattern's own unit tests in [`pattern.rs`][c-pattern], and the checks against 4.0.14 and 5.0.1 in
`pattern.rs` of [c-integration].

- The pattern, in its unit tests, unless a layer is named.
  - Java `TopicsPatternTest.testNamespace` (covered): `a_pattern_starts_with_its_namespace`.
  - Java `TopicListTest.testFilterTopics`, `TopicsPatternFactoryTest`'s `testCreateWithJdkPattern`,
    `testCreateWithJdkPatternContainingTopicDomainScheme`, `testCreateWithStringContainingTopicDomainScheme`,
    `testCreateWithAllTopicsPattern` and `testMatchAll`, and Go `TestFilterTopics` (covered, with Java's rule: Go's
    pattern can match a part of the name): `a_topic_matches_by_its_whole_name`.
  - Java `TopicListTest.testRemoveTopicDomainScheme` (partly covered: a name between `\Q` and `\E` is refused):
    `a_patterns_domain_counts_for_nothing`, `refuses_a_pattern_that_it_cant_look_for`.
  - Java `PatternTopicsConsumerImplTest.testPatternQuote` (partly covered: a name escaped with backslashes, not by
    `Pattern.quote`): `a_topic_matches_by_its_whole_name`, real `a_patterns_acks_go_to_their_messages_topics`.
  - Java `TopicsPatternFactoryTest.testRE2JParsingFailure` (partly covered: the pattern that RE2/J refuses is refused
    here too, but Java's client, whose patterns are the JDK's, takes it): `refuses_a_pattern_that_it_cant_look_for`.
  - Java `PatternTopicsConsumerImplTest.testPatternTopicsSubscribeWithBuilderFail` (partly covered: a second pattern
    replaces the first one, where Java's builder refuses it): API `subscribe_refuses_invalid_settings`.
- The lists of topics.
  - Java `BinaryProtoLookupServiceTest`'s `testGetTopicsRetriesAfterConnectionClosedMidRequest`,
    `testGetTopicsFailsWithTimeoutWhenNoTimeIsLeftToRetry` and `testGetTopicsDoesNotRetryNonRetriableError`, which
    4.0.14 lacks (covered): core `asks_for_the_topics_again_when_the_connection_closes`, `a_list_of_topics_times_out`,
    `a_refused_list_of_topics_fails_at_once`.
  - Java `PatternTopicsConsumerImplAuthTest.testBinaryProtoToGetTopicsOfNamespace` (partly covered: the simulated
    broker refuses the list whoever asks): API `a_subscribe_on_a_pattern_fails_when_the_broker_refuses_the_list`.
  - Java `LookupServiceTest.testGetTopicsOfGetTopicsResult` (partly covered: not over HTTP): API
    `a_consumer_on_a_pattern_gets_the_messages_of_the_topics_that_match`.
  - Java `TopicListTest.testCalculateHash` (covered): unit, in [`topic_list.rs`][p-topic-list],
    `the_hash_tells_lists_of_topics_apart_whatever_their_order`.
  - Java `PatternMultiTopicsConsumerImplTest`'s `testChangedUnfilteredResponse`, `testChangedFilteredResponse`,
    `testUnchangedResponse` and `testPatternSubscribeWithoutWatcher` (covered): engine
    `takes_the_topics_of_each_list_that_match`.
  - Java `PatternConsumerUpdateQueueTest`'s `testErrorTask` (covered), `testRecheckTask` and `testDelayedRecheckTask`
    (partly covered: one list at a time, in place of Java's queue): engine `asks_for_the_topics_once_at_a_time`, core
    `a_consumer_on_a_pattern_asks_for_its_topics_every_period`.
  - Master's `PatternConsumerUpdateQueueTest.testFailedAddWithQueuedRecheckAfterClose` (covered) and
    `PatternMultiTopicsConsumerImplTest.testLateFailedChildCallbackAfterCloseDoesNotScheduleCleanup` (partly covered:
    a closed consumer does nothing more; the executor is Java's own): engine `a_closed_consumer_takes_no_topics`, core
    `a_consumer_on_a_pattern_asks_for_its_topics_every_period`.
  - Java `ConsumerBuilderImplTest.testLoadConfNotModified`, its period (covered): API
    `a_consumer_on_a_pattern_looks_for_its_topics_every_minute_by_default`.
- The topics that match.
  - Java `PatternTopicsConsumerImplTest`'s `testBinaryProtoToGetTopicsOfNamespacePersistent`,
    `testBinaryProtoToGetTopicsOfNamespaceNonPersistent`, `testBinaryProtoToGetTopicsOfNamespaceAll` and
    `testBinaryProtoSubscribeAllTopicOfNamespace` (covered): engine `subscribes_on_the_topics_that_match`, API
    `a_consumer_on_a_pattern_gets_the_messages_of_the_topics_that_match`, real
    `a_pattern_takes_the_topics_of_its_mode`.
  - Java `MultiTopicsConsumerTest.testMultipleIOThreads` (partly covered: a pattern of 200 topics and partitions; the
    threads are Java's) and `SchemaTest.testGetSchemaWithPatternTopic` (covered): API
    `the_other_apis_consume_from_a_pattern`, real `a_pattern_takes_two_hundred_topics_at_once`.
  - Go `TestMultiTopicAckIDList`'s row with a pattern and `TestRegexTopicGetLastMessageIDs` (covered), and
    `TestRegexConsumer` (partly covered: no forced unsubscribe): API
    `a_consumer_on_a_pattern_acknowledges_on_the_topics_that_its_ids_name`, real
    `a_patterns_acks_go_to_their_messages_topics`.
  - Java `PulsarClientImplTest.testConsumerIsClosed` (covered): engine `with_no_topic_there_is_nothing_to_wait_for`, API
    `a_consumer_on_a_pattern_looks_for_its_topics_every_minute_by_default`.
- The topics that come.
  - Java `PatternTopicsConsumerImplTest`'s `testAutoSubscribePatternConsumer`, `testSubscribePatterBrokerDisable` and
    `testPreciseRegexpSubscribeDisabledTopicWatcher`, `PatternMultiTopicsConsumerTest.testSimple`,
    `NonPersistentTopicE2ETest.testPatternTopic`, and Go `TestRegexConsumerDiscover` (covered): API
    `a_consumer_on_a_pattern_follows_the_topics_that_come_and_go`, real `a_pattern_finds_the_topics_that_come_later`.
  - Master's `PatternMultiTopicsConsumerImplTest`: `testFailedChildIsRemovedAndFullRecheckCreatesReadyReplacement`,
    `testPartitionSubscribeFailureDoesNotRollBackHealthySiblingCount`,
    `testFailedPartitionExpansionPreservesHealthyAndReconnectingChildren` and
    `testAllFailedPartitionsRemoveEmptyBaseEntry` (covered), and
    `testPartialPartitionLookupReconcilesCountAcrossRechecks` (partly covered: the next list has what was missing; the
    count is Java's own): engine `a_topic_found_later_that_refuses_the_consumer_is_tried_again`. Its
    `testPartitionLookupFailureRollsBackCountBeforeRecheckRetries` (partly covered, for the same reason): engine
    `asks_for_the_topics_once_at_a_time`.
- The topics that go, all covered.
  - Java `PatternTopicsConsumerImplTest`'s `testAutoUnsubscribePatternConsumer` and `testTopicDeletion`, and
    `PatternMultiTopicsConsumerImplTest.testOnTopicsRemovedCleansUnackedMessagesForRemovedPartitionedTopic`: engine
    `closes_the_consumers_of_the_topics_that_are_gone`, API
    `a_consumer_on_a_pattern_follows_the_topics_that_come_and_go`, real
    `a_deleted_topic_leaves_the_pattern_and_stays_deleted`.
  - Java `TopicGCTest`'s `testRecreateConsumerAfterOnePartGc` and `testAppendCreateConsumerAfterOnePartGc`: API
    `a_partition_that_is_gone_keeps_no_consumer_from_the_others`, real
    `a_pattern_keeps_the_partitions_beside_one_that_is_gone`.
- A topic that refuses the consumer (covered). Java `PatternMultiTopicsConsumerTest.testFailedSubscribe` and
  `PatternConsumerUpdateQueueTest.testFailedSubscribe`: engine `a_refusal_fails_the_first_subscribe_on_a_pattern`, API
  and real `a_topic_that_refuses_the_consumer_fails_the_subscribe_on_a_pattern`.

Where the classic consumer differs from Java:

- The pattern's syntax is that of `regex-lite`. It refuses look-around, backreferences, `\p{…}`, `\Q…\E` and
  operations on character classes. A `+` after another quantifier repeats it, where Java's makes it possessive.
- A `^` before the tenant, and backslashes in the tenant and the namespace, are taken. Java refuses such a pattern.
- The broker gets the pattern without its domain, so that a longer one fits in the 50 characters that it takes by
  default. Java's goes as it is given. A domain before each alternative goes too, where Java's client cuts the pattern
  off at the second.
- A list that fails with the broker's `MetadataError` fails the subscribe at once. Java's from 5.0.1 asks again, until
  the operation timeout.
- A topic that was deleted since the list came is left out of the first subscribe. Java's fails.
- No subscribe creates a topic. Java's lets the broker create a partition found later.
- Of a partitioned topic that isn't persistent, the consumer takes the partitions that the broker lists. Java's takes
  all those that the topic counts, until a list comes without them.
- A topic found later that refuses the consumer is tried again with the next list. Java's asks for one after 10 seconds.
- Reading compacted needs the mode of the persistent topics. Java takes it with any, and the subscribe fails if a topic
  that matches isn't persistent.

## Step 4, part 4: the watch on the topics that match a pattern

Done. A broker tells the classic consumer of the persistent topics that match its pattern as they come and go, as
Java's `TopicListWatcher` and `PatternConsumerUpdateQueue` have it, and the check every period goes through the watch
where the broker takes that. The engine's tests are in [p-classic], core's in [core-consumer], the API's in
[c-consumer], and the checks against 4.0.14 and 5.0.1 in `pattern.rs` of [c-integration]. The Java tests marked
"master's" are newer than those releases: all but one came with
[apache/pulsar#27134](https://github.com/apache/pulsar/pull/27134), whose client opens the first watch again if that
times out. Two others are only in the releases.

- The topics that the broker tells of.
  - Java `PatternMultiTopicsConsumerImplTest.testPatternSubscribeAndHashHandlingWithChanges` and
    `TopicListWatcherTest.testWatcherCallsListenerOnUpdate` (covered), and
    `PatternConsumerUpdateQueueTest.testTopicsChangedEvents` (partly covered: each change is taken as it comes, in place
    of Java's queue): engine `takes_the_topics_that_the_watch_tells_of`, unit, in
    [`topic_watch.rs`][core-topic-watch], `topic_updates` and `topic_lists`.
  - Java `PatternTopicsConsumerImplTest.testSubscribePatterWithOutTopicDomain`, and in the releases only, its
    `testAutoSubscribePatterConsumerFromBrokerWatcher` and `testPreciseRegexpSubscribe` (covered): API
    `a_consumer_on_a_pattern_is_told_of_the_topics_that_come`, real `a_pattern_is_told_of_the_topics_that_come`.
  - Java `PatternTopicsConsumerImplTest.testStartEmptyPatternConsumer` and
    `PatternMultiTopicsConsumerTest.testNotifications` (covered): real `a_pattern_is_told_of_the_topics_that_come`.
  - Java `SystemTopicNamesTest.testIsTopicPoliciesSystemTopic` (covered), for the topics that the brokers keep for
    themselves, which those up to 4.0.8 tell of: unit, in [`topic_list.rs`][p-topic-list],
    `the_brokers_own_topics_are_known_by_their_names`, engine `takes_none_of_the_brokers_own_topics`.
  - Java `TopicsConsumerImplTest.testPartitionsUpdatesForMultipleTopics`, and `TopicGCTest`'s `testPhasePartDeletion`
    and `testExpandPartitions` (covered): API `a_consumer_on_a_pattern_is_told_of_the_partitions_that_come_and_go`, real
    `a_pattern_is_told_of_the_partitions_that_come_and_go`.
- The checks through the watch.
  - Java `PatternMultiTopicsConsumerImplTest.testPatternSubscribeAndReconcileLoop` and
    `PatternTopicsConsumerImplTest.testPeriodicReconciliationWithActiveWatcher` (covered): engine
    `checks_its_topics_through_the_watch_every_period`, core `a_topic_that_the_watch_missed_is_found_a_period_later`.
  - Java `TopicListWatcherTest.testWatcherTriggersReconciliationOnHashMismatch` (covered, but a second after the change)
    and `PatternConsumerUpdateQueueTest.testCompositeTasks` (partly covered: no queue): engine
    `checks_its_topics_after_an_update_if_they_are_not_the_brokers`.
  - Master's `PatternConsumerUpdateQueueTest.testFailedAddWithQueuedRecheck` (covered): engine
    `a_topic_that_refuses_the_consumer_after_an_update_brings_one_check`.
  - Master's `PatternMultiTopicsConsumerImplTest.testLookupDiscoveryWhileInitialWatcherIsPending` (covered): engine
    `lists_the_topics_until_the_watch_is_open`.
  - Master's `TopicListWatcherTest.testKnownReconcileErrorDoesNotMarkSharedConnectionUncertain` (covered): engine
    `lists_the_topics_if_the_watch_can_not_be_asked`, core `a_watch_that_the_broker_refuses_is_not_closed`.
- The watch at the broker.
  - Java `TopicListWatcherTest`'s `testWatcherGrabsConnection` and `testWatcherCreatesBrokerSideObjectWhenConnected`,
    and `ClientCnxTest`'s `testCreateWatcher` and `testUpdateWatcher` (covered): core
    `a_broker_watches_the_topics_of_a_consumer_on_a_pattern`.
  - Java `TopicsPatternTest.testTopicLookupNameForTopicListWatcherPlacement` (covered): unit, in
    [`topic_list.rs`][p-topic-list], `a_watch_is_placed_by_its_pattern`.
  - Java `ClientCnxTest.testNoWatchersWhenNoServerSupport` (covered): engine
    `a_watch_refused_for_good_leaves_the_lists`, core `a_broker_is_asked_only_for_what_it_has`.
  - Master's `TopicListWatcherTest.testNonRetriableInitialWatchFailureDoesNotRetry` (covered): engine
    `a_watch_refused_for_good_leaves_the_lists`, core `a_watch_that_the_broker_refuses_is_not_closed`.
- A watch that doesn't open, or is lost: master's `TopicListWatcherTest`.
  - `testRetriableInitialWatchTimeoutRecoversAfterOperationDeadline` (covered) and
    `testRetriableWatchFailuresReleaseConnections` (partly covered: each attempt is closed where it was made; the pool's
    count of a connection's users is Java's own): engine `a_watch_that_is_lost_opens_again`, core
    `a_watch_that_times_out_is_closed_and_another_opens`.
  - `testInitialWatchTimeoutClosesUncertainSharedConnectionAtClose`,
    `testReconcileTimeoutClosesUncertainSharedConnectionAtClose` and
    `testCloseRetainsUncertainConnectionAcrossSuccessfulRetry` (partly covered: what is sent, but the shared connection
    stays open): core `a_watch_that_times_out_is_closed_and_another_opens`.
  - `testRetriableInitialWatchFailureSkipsCloseOnInactiveConnection` (covered): engine
    `a_watch_that_is_lost_opens_again`, core `a_watch_whose_connection_closes_opens_again`.
- The consumer's close: master's `TopicListWatcherTest`.
  - `testCloseStopsScheduledInitialWatchRetry` (covered): engine `a_closed_consumer_opens_no_watch`.
  - `testCloseCleansUpLateInitialWatchResponse` (partly covered: the pool is Java's own),
    `testLateReconcileSuccessClosesOnlyWatcherOnSharedConnection` (covered, with one close in place of two) and
    `testCloseReleasesLateConnectionWithoutCreatingWatcher` (covered): core `a_consumer_that_closes_leaves_no_watch`.

Where the classic consumer differs from Java:

- An update whose hash isn't that of the consumer's topics brings a check a second later, if they still differ. Java's
  checks as soon as it has taken the update.
- A list that is still to come when the watch opens, or tells of a change, counts for nothing: it may be older. Java's
  takes the one that it asked for last, the watch's or another, and keeps a change waiting until it has it.
- If the answer to a check lacks topics that the consumer has, a list must tell that they are gone. A 4.0 broker that
  can't read the topics for a check answers with none, or with those that came meanwhile, and Java's closes the
  consumers of all others then.
- That answer is compared with the topics that the consumer has when it comes. Java's compares it with those that it had
  when it asked, and misses one that was deleted and created again meanwhile, until the next check.
- The system topics that brokers up to 4.0.8 tell a watch of are left out. Java's subscribes on them.
- A connection on which a watch wasn't answered in time stays open. The watch is closed there at once, but a broker up
  to 5.0.1 that was slow to authorize it can open it after that. Master's Java closes the connection for that as the
  consumer closes, though others share it. Here, such a watch goes with the connection, and what it tells goes nowhere.

## Step 4, part 5a: the reader, on one topic

Done. A reader is a classic consumer whose subscription isn't durable, as Java's `ReaderImpl` has one. The application
says where it starts, and can move it and ask whether there is a message to read. The engine's tests are in
[p-consumer] and [p-classic], the simulated broker's in [`world.rs`][tk-world] and [`seek.rs`][tk-seek], core's in
[core-consumer], the API's in [`reader_tests.rs`][c-reader], and the checks against 4.0.14 and 5.0.1 in `reader.rs` of
[c-integration]. The Java tests are `ReaderTest`'s and `TopicReaderTest`'s, and the Go ones `reader_test.go`'s, but for
those named with their class or file. All are covered, but for what a row says. What else a real broker shows is part
5b's. Readers on several topics or partitions, and their other settings, are part 6's.

- Where a reader starts.
  - At either end: Java `testSimpleReader`, `testReaderAfterMessagesWerePublished`, `testMultipleReaders` and
    `testReaderOnLatestMessage`, Go `TestReader`, `TestReaderOnLatestWithBatching` and `TestReaderReadFromLatest`: API
    `a_reader_starts_at_either_end_of_the_topic`.
  - At a message: Java `testReaderStartMessageIdAtExpectedPos`, from set places for Java's random one,
    `testReaderStartInMiddleOfBatch`, `testReaderOnSpecificMessage` and `testReaderOnSpecificMessageWithBatches`, Go
    `TestReaderOnSpecificMessage`, `TestReaderOnSpecificMessageWithBatching` and
    `TestReaderOnSpecificMessageWithCustomMessageID` (partly covered: an id from its bytes, for a type of the
    application's own): engine `a_classic_reader_starts_after_a_message_or_at_it`, API
    `a_reader_starts_after_a_message_or_at_it`, real `a_reader_starts_after_a_stored_id_or_at_it`.
  - On a partition, by its name: Java `testReadFromPartition`: API `a_reader_reads_one_topic_or_partition`, real
    `a_reader_reads_one_partition`.
- Whether there is a message to read.
  - Until the end of the topic: Java `testReadMessageWithoutBatching`, `testReadMessageWithBatching`,
    `testSimpleReaderReachEndOfTopic` and `testReaderReachEndOfTopicOnMessageWithBatches`, Go
    `TestReaderHasNextAgainstEmptyTopic` and `TestReaderHasNext`: API `a_reader_reads_to_the_end_of_the_topic`.
  - From each start: Java `testHasMessageAvailable`, the one with rows: engine
    `a_classic_reader_is_behind_the_topics_last_message_or_not`, API
    `a_reader_has_a_message_after_each_start_but_the_last`, real `a_reader_starts_after_a_stored_id_or_at_it`.
  - Inclusive, at the latest position: Java `testReadMessageWithoutBatchingWithMessageInclusive`,
    `testReadMessageWithBatchingWithMessageInclusive` and `testReaderHasMessageAvailable`, Go
    `TestReaderLatestInclusiveHasNext`: engine
    `an_inclusive_classic_reader_at_the_latest_position_starts_with_the_last_message`, API
    `an_inclusive_reader_at_the_latest_position_has_the_last_message`, real
    `a_reader_has_the_messages_after_its_start`.
  - On an empty topic: Java `testHasMessageAvailableOnEmptyTopic`, and of `SimpleProducerConsumerTest`,
    `testReaderHasMessageAvailableDoesNotThrowBeforeRead` and `testHasMessageAvailableDoesNotThrowOnEmptyTopic` (partly
    covered: with a receiver queue): API `readers_of_an_empty_topic_see_the_messages_that_come`, real
    `a_reader_has_the_messages_after_its_start`.
  - With a message in, whatever the broker says: Java
    `NonDurableSubscriptionTest.testHasMessageAvailableIfIncomingQueueNotEmpty`: engine
    `a_reader_has_a_message_that_is_in_or_that_the_broker_has`, API
    `a_reader_asks_the_broker_only_if_no_message_is_in`.
  - The last message ids: Java `testReaderGetLastMessageIds`, its part on one topic, Go
    `TestReaderGetLastMessageID`: API `a_reader_reads_one_topic_or_partition`, real `a_reader_reads_one_partition`.
- Seeks.
  - To a message: Java `testReaderIsAbleToSeekWithMessageIdOnMiddleOfTopic` and `testHasMessageAvailableAfterSeek`, Go
    `TestReaderSeek` and `TestReaderWithSeekByID`: engine `a_classic_reader_seeks_to_a_message`, API and real
    `a_seek_moves_a_reader`.
  - By time: Java `testReaderNonDurableIsAbleToSeekRelativeTime`, `testReaderIsAbleToSeekWithTimeOnBeginningOfTopic`,
    `testReaderIsAbleToSeekWithTimeOnMiddleOfTopic`, `testHasMessageAvailableAfterSeekTimestamp` and, as master has it,
    `testHasMessageAvailableAfterSeekTimestampWithMessageIdInclusive`, Go `TestReaderWithSeekByTime`: engine
    `a_classic_reader_that_seeks_by_time_keeps_the_place_it_was_told`, API
    `a_seek_by_time_moves_a_reader_wherever_it_started`, API and real `a_seek_moves_a_reader`.
  - Java `testMultiTopicSeekByFunction` (partly covered: its positions, by plain seeks): API `a_seek_moves_a_reader`.
- The subscription.
  - Java `testRemoveSubscriptionForReaderNeedRemoveCursor`, `testTopicStats` and `testSameSubName`, and
    `NonDurableSubscriptionTest.testSameSubscriptionNameForDurableAndNonDurableSubscription`: simulated broker
    `a_readers_subscription_lasts_as_long_as_its_consumer`, API and real
    `each_reader_has_its_own_subscription_until_it_closes`.
  - Its name: Go `TestReaderConfigSubscribeName`: API `a_reader_is_created_with_java_v4s_defaults`.
  - Java `testReaderListenerAcknowledgement` (partly covered: without a listener): engine
    `a_reader_acknowledges_the_messages_that_the_application_gets`, API `a_reader_acknowledges_what_it_reads`, real
    `each_reader_has_its_own_subscription_until_it_closes`.
- A reader that subscribes again goes on after the last message it read.
  - Java `testReaderReconnectedFromNextEntry`, and `NonDurableSubscriptionTest`'s `testNonDurableSubscription` and
    `testNonDurableSubscriptionRecovery` (partly covered: of a reader, since a consumer's subscription is durable here;
    the second with a topic unloaded for a broker restarted): engine
    `a_classic_reader_goes_on_after_the_last_message_it_gave`, API `a_reader_goes_on_after_the_last_message_it_read`,
    real `a_reader_reads_on_once_its_topic_is_unloaded`.
  - Java `ReaderMessagingTest`'s `testReaderReconnectAndRead` and `testReaderReconnectAndReadBatchMessages`, on a
    non-persistent topic too: engine `a_classic_reader_of_a_non_persistent_topic_leaves_nothing_out`, simulated broker
    `a_non_persistent_topic_gives_each_entry_as_it_comes`, API and real `a_reader_reads_on_once_its_topic_is_unloaded`.
  - On another cluster, where ids are lower: Java `ClusterMigrationTest.testMigrationWithReader`, as master has it
    (partly covered: without the redirect that the broker sends for a migration, which this client doesn't follow yet):
    engine `a_classic_readers_acks_hide_no_message`.
- What it reads: Go `TestReaderEmptyPayloadNonemptyPropsNonBatch`, `TestReaderWithSchema` and
  `TestReaderNullValueTombstone` (partly covered: `Message` doesn't tell a null value from an empty one): API
  `a_reader_reads_empty_and_null_values`. Java `TopicTerminationTest.testSimpleTerminationReader` (partly covered:
  without `hasReachedEndOfTopic`): API and real `a_reader_reads_a_terminated_topic_to_its_end`.
- What it refuses, and how it fails.
  - Java `BuildersTest.shouldSetOneStartOpt`, `PulsarClientImplTest`'s `testRejectScalableDomainOnReader` and master's
    `testShutdownClosesClient`, Go `TestReaderConfigErrors`: API `create_refuses_invalid_settings`.
  - Go `TestReaderConnectError`, and `TestReaderWithMultipleHosts` of `reader_clustered_test.go`: API
    `a_reader_needs_a_broker_that_can_be_reached`.
  - Java `LookupRetryTest`'s `testTooManyRetriesOnPartitionMetadata`, `testTooManyOnLookup` and `testManyFailures`
    (partly covered: the lookups refused): API `a_reader_is_created_once_its_lookups_are_answered`.
  - Go `TestReaderNextReturnsOnClosedConsumer` and `TestReaderHasNextFailed`, and Java
    `ReaderImplTest.shouldSupportCancellingReadNextAsync`: API `a_closed_reader_fails_what_waits_and_what_follows`. Go
    `TestReaderHasNextRetryFailed`: API `a_reader_asks_the_broker_only_if_no_message_is_in`. Both `HasNext` tests are
    partly covered: it fails, as Java's does, where Go's says that there is no message.
- The thread-safe and blocking APIs (new): `the_thread_safe_client_reads`, `the_blocking_api_reads`.

Where the classic reader differs from Java:

- A reader that starts or seeks at the latest position, or seeks to a publish time, asks the broker where that is before
  its create or its seek completes. If it subscribes again before it read a message, it starts there. Java's starts at
  the latest position again, and misses what came meanwhile, or, after a seek by time, at the topic's first message.
- An inclusive reader at the latest position that has messages to read, sent since it started, isn't moved when it asks
  whether there is one. Java's always seeks to the topic's last message, and skips those before it that weren't in.
- An inclusive reader at the id of a message alone in its batch, the topic's last, has that one to read. Java's says
  that there is none, since it drops the last message id's batch index if that is 0.
- An id that names another topic is refused, to start at or to seek to.
- A reader that subscribes again on another cluster takes the messages that the broker there gives it, though their ids
  are lower. Java's drops those up to the last one it acknowledged, unless a redirect of the broker's led it there.

## Step 4, part 5b: the reader's other checks against 4.0.14 and 5.0.1

Done. The checks are in `reader.rs` of [c-integration]. They show what only a real broker does under a reader: it drops
the messages that no durable subscription holds, compacts a topic, and loads it again. All are covered, but for what a
row says. A topic is unloaded, then trimmed through the admin API, where Java's tests trim it from within the broker.

- Its topic's messages are gone.
  - Java `GetLastMessageIdCompactedTest.testGetLastMessageIdWhenNoNonEmptyLedgerExists`;
    `AdminApiGetLastMessageIdTest.testGetLastMessageIdWhenTopicWithoutData` (partly covered: what the reader says, not
    the admin API); and `NonDurableSubscriptionTest`'s `testReaderInitAtDeletedPosition` and
    `testTrimLedgerIfNoDurableCursor` (partly covered: without the broker's count of what was consumed):
    `a_reader_reads_on_once_its_topics_messages_are_gone`.
  - All but what the broker compacted: Java `GetLastMessageIdCompactedTest.testReaderStuckWithCompaction`:
    `a_reader_has_no_message_that_only_compaction_kept`.
- Its topic is loaded again: Java `TopicReaderTest.testMessageAvailableAfterRestart`, in 5a's check:
  `a_reader_has_the_messages_after_its_start`.
- It starts at an id that no message has: Java `NonDurableSubscriptionTest.testInitReaderAtSpecifiedPosition`, by what
  it reads, where Java looks at the broker's cursor: `a_reader_reads_what_javas_does_from_each_start`.
- Its topic isn't persistent: Java `ReaderTest.removeNonPersistentTopicReaderTest`:
  `a_non_persistent_topics_readers_leave_nothing`.
- It reads a Java producer's records: Java `SimpleTypedProducerConsumerTest.testAvroProducerAndAutoSchemaReader`:
  `a_reader_reads_the_records_of_a_java_producer`.

## Step 4, part 6: the reader on several topics, and its other settings

Done. A reader takes several topics, partitioned or not, as Java's `MultiTopicsReaderImpl` does, and starts at the
earliest or the latest position of them all, or some time back. It can read them compacted, or only some of their keys.
The engine's tests are in [p-classic] and [p-consumer], the simulated broker's in [`world.rs`][tk-world] and
[`subscription_types.rs`][tk-types], the API's in [`reader_tests.rs`][c-reader], and the checks against 4.0.14 and 5.0.1
in `reader_topics.rs` and `compaction.rs` of [c-integration]. All are covered, but for what a row says.

- Several topics, and partitions.
  - What a reader reads of them: Java `TopicReaderTest`'s `testSimpleMultiReader`,
    `testMultiReaderAfterMessagesWerePublished`, `testMultiMultipleReaders`, `testMultiReaderOnLatestMessage`,
    `testSimpleMultiReaderReachEndOfTopic` and `testMultiReaderReachEndOfTopicOnMessageWithBatches`,
    `MultiTopicsReaderTest`'s `testReadMessageWithoutBatching`, `testReadMessageWithBatching`,
    `testHasMessageAvailableAsync`, `testMultiTopic`, `testMultiNonPartitionedTopicWithStartMessageId` and
    `shouldSupportCancellingReadNextAsync`, and Go `TestReaderOnPartitionedTopic` (partly covered: each partition's
    messages in order; Go's asserts one over all of them): engine
    `a_reader_has_a_message_as_long_as_a_partition_does`, API and real `a_reader_reads_every_topic_and_partition`.
  - Inclusive, at the latest position: Java `MultiTopicsReaderTest`'s
    `testReadMessageWithoutBatchingWithMessageInclusive` and `testReadMessageWithBatchingWithMessageInclusive`: engine
    `an_inclusive_reader_starts_with_the_last_message_of_each_partition`, API
    `an_inclusive_reader_at_the_latest_position_has_the_last_message_of_each_topic`, real
    `a_reader_reads_every_topic_and_partition`.
  - The last message ids: Java `ReaderTest.testReaderGetLastMessageIds`, its part on several topics: API and real
    `a_reader_reads_every_topic_and_partition`.
  - Seeks: Java `TopicReaderTest`'s `testMultiReaderNonDurableIsAbleToSeekRelativeTime`,
    `testMultiReaderIsAbleToSeekWithTimeOnBeginningOfTopic` and `testMultiReaderIsAbleToSeekWithTimeOnMiddleOfTopic`,
    and `MultiTopicsReaderTest.testMultiTopicSeekByFunction` (partly covered: a seek on each partition, by id and not by
    time): API and real `a_seek_moves_a_reader_on_every_partition_or_one`.
  - Its topics are unloaded: Java `TopicReaderTest.testMultiReaderMessageAvailableAfterRestart`: API
    `a_reader_goes_on_after_the_last_message_it_read_of_each_partition`, real
    `a_reader_reads_every_topic_and_partition`.
  - Its permits: Java `NonDurableSubscriptionTest.testFlowCountForMultiTopics`: engine
    `a_reader_asks_for_messages_once_on_each_partition`.
  - Its subscriptions: Java `ReaderTest.testReaderSubName`, `TopicReaderTest.testMultiTopicStats` and
    `MultiTopicsReaderTest.testRemoveSubscriptionForReaderNeedRemoveCursor`: API and real
    `a_reader_has_one_subscription_on_every_partition`.
  - Partitions added later: Java `MultiTopicsReaderTest.testReaderAutoUpdatePartitionsDisabled`, only on master, by what
    comes of it: API and real `a_reader_reads_partitions_added_later`. And a topic deleted: Java
    `TopicAutoCreationTest.testPartitionsNotCreatedAfterDeletion` (partly covered: its reader), whose 4.0.14 version
    takes the partition being there again: real `a_reader_leaves_a_deleted_topic_deleted`.
- A start some time back: Java `testReaderWithTimeLong`, in `ReaderTest` and `MultiTopicsReaderTest`, with a topic
  unloaded for a broker restarted, and `MultiTopicsReaderTest.testMultiNonPartitionedTopicWithRollbackDuration`: engine
  `a_classic_reader_that_starts_some_time_back_counts_back_once`, simulated broker
  `a_readers_subscription_goes_back_as_far_as_each_subscribe_says`, API and real `a_reader_starts_some_time_back`. Java
  `BuildersTest.shouldNotSetTwoOptAtTheSameTime`: API `create_refuses_invalid_settings`.
- Some of the keys: Java `testKeyHashRangeReader`, in `ReaderTest` and `MultiTopicsReaderTest`: engine
  `a_classic_reader_declares_its_key_ranges`, simulated broker `a_reader_gets_the_messages_of_its_key_ranges`, API and
  real `a_reader_reads_the_keys_of_its_ranges`; and the ranges that it refuses: API `create_refuses_invalid_settings`.
- Compacted topics, real: Java `CompactionTest.testCompactionWithReader`,
  `CompactedTopicTest.testReadMessageFromCompactedLedger` and, only from 5.0 on,
  `MissingCompactedLedgerTest.testNeverCompactedTopicStillReadsOriginalEntries`:
  `a_compacted_reader_has_the_last_message_of_each_key`. `CompactedTopicTest`'s `testLastMessageIdForCompactedLedger`
  and `testReadCompactedLatestMessageWithInclusive`: `a_compacted_reader_has_what_only_compaction_kept`. Its
  `testReader` and `testHasMessageAvailableWithNullValueMessage`: `a_compacted_reader_has_no_message_of_a_deleted_key`.
  Its `testReadCompleteMessagesDuringTopicUnloading`: `a_compacted_reader_reads_on_once_its_topic_is_unloaded`.
- The thread-safe and blocking APIs (new): `the_other_apis_read_several_topics`.

Where the classic reader differs from Java, beside what part 5a says:

- A message's id is refused as the start on several topics, as Java's refuses it on a partitioned one. On a list, Java's
  starts every topic at that id.
- It takes one seek at a time, as the consumer does. Java's takes seeks of different topics and partitions at once, and
  refuses only a second one on the same.
- How long back it starts goes to the broker until the reader knows where that led. Java's sends it again after a seek
  to the earliest position or by time, and when it subscribes again before its first message, and the broker then
  counts back again.
- One that starts back past every message knows that it has none. Java's says that there is one, as it compares the last
  message with the earliest position.
- A start less than a second back is refused. Java's leaves out what is beyond whole seconds, and takes none for no
  duration at all.
- On a partitioned topic, `topic()` is that topic. Java's reader makes up a name there, as for several topics.
- One told not to follow the partition count doesn't, as on master. Java's reader ignores that at 4.0.14 and 5.0.1.

## Step 5, part 1: registrations

Done, in both crates. A producer has one id for good, as Java's has, and registers with a later epoch each time. By
these and its connection, a broker knows a producer that comes back, and refuses another of its name. The simulated
broker does the same now, and can refuse registrations, leave them without an answer, or lose track of a producer that
its topic still has. The engine's tests are in [p-segment] and [p-producer], the simulated broker's in
[`world.rs`][tk-world], the API's in [`producer_tests.rs`][c-producer], and the checks against 4.0.14 and 5.0.1 in
`producers.rs` of [c-integration]. All are covered, but for what a row says.

- A send that the broker refuses.
  - Its producer registers again alone, on the connection that it has: Java `ClientCnxTest.testCnxReceiveSendError` and
    `BrokerClientIntegrationTest.testDisconnectClientWithoutClosingConnection`: engine
    `a_refused_message_makes_it_register_again` and `a_partition_registers_again_alone`, API and real
    `a_refused_send_leaves_the_others_on_the_connection_alone`. The real broker refuses a message that a proxy spoils on
    its way, since its checksum is wrong.
  - Its message is stored in the end: Java `BrokerClientIntegrationTest.testAddEntryOperationTimeout` and
    `SequenceIdWithErrorTest.testCheckSequenceId`: engine `a_refused_send_is_written_again_after_registering_again`, in
    [`producer.rs`][tk-producer]. Java `ClientErrorsTest.testProducerContinuousRetryAfterSendFail`, whose broker refuses
    the registrations too: engine `it_registers_again_through_refusals`, real
    `a_producer_goes_on_through_the_brokers_refusals`.
- The broker closes the producer, as it unloads the topic: Java `ClientCnxTest.testHandleCloseProducer`: API
  `a_producer_comes_back_to_an_unloaded_topic`, real `a_busy_producer_goes_on_as_its_topic_is_unloaded`. Java
  `ProducerCloseTest.brokerCloseTopicTest`: engine `it_registers_again_through_refusals`.
- Its connection goes: Java `ClientErrorsTest.testProducerReconnect`: API
  `an_idle_producer_registers_again_after_its_connection_goes`. Java
  `ProducerCreationTest.testGeneratedNameProducerReconnect`: engine `it_registers_again_under_the_name_the_broker_gave`.
- The broker refuses the registration.
  - It isn't ready: Java `ClientErrorsTest.testProducerCreateSuccessAfterRetry` and
    `SimpleProduceConsumeIoTest.testUnstableNetWorkForProducer`: engine `create_retries_until_the_operation_timeout`,
    API `create_tries_again_while_the_broker_isnt_ready`.
  - For good: Java `ClientErrorsTest`'s `testProducerCreateFailWithoutRetry` and
    `testOneProducerFailShouldCloseAllProducersInPartitionedProducer`: engine `a_refused_registration_fails_create` and
    `a_partition_refused_fails_create`. Java `ClientErrorsTest.testProducerFailDoesNotFailOtherProducer`,
    `ProducerCreationTest.testExactlyOnceWithProducerNameSpecified` and Go `TestProducerDuplicateNameOnSameTopic`: API
    and real `a_topic_has_one_producer_of_a_name`. Java `BrokerClientIntegrationTest.testCleanProducer` and
    `TopicDoesNotExistsTest.testCreateProducerOnNotExistsTopic`: API `the_thread_safe_client_creates_on_its_loops`.
  - For its access mode: Go `TestExclusiveProducer` and `TestWaitForExclusiveProducer`: API and real
    `an_exclusive_producer_keeps_the_others_out`.
- The broker doesn't answer the registration: Java `ClientErrorsTest.testProducerCreateFailAfterRetryTimeout` and
  `BrokerClientIntegrationTest.testOperationTimeout`: API `a_create_that_times_out_frees_its_name`. Java
  `ClientErrorsTest.testCreatedProducerSendsCloseProducerAfterTimeout`: API
  `a_registration_without_an_answer_is_closed_and_made_again`.
- The topic has the producer still: Java `ProducerConsumerInternalTest`'s `testSameProducerRegisterTwice` and
  `testSameProducerRegisterTwiceWithSpecifiedProducerName`: API `a_producer_comes_back_to_a_topic_that_has_it_still`.
- The create is dropped: Java `ClientInterruptTest.testCreateProducer`, and
  `PulsarClientImplTest.testCancelledCreationLeavesTheProducerOwnedByTheClient`, only on master (partly covered: no
  producer is left, but it goes at once, not as the client closes): API `a_dropped_create_leaves_no_producer`.
- The broker is away: Go `TestProducerConnectError` and `TestProducerKeepReconnectingAndThenCallClose`: API
  `a_producer_whose_broker_went_still_closes`. Java `ProducerReconnectionTest.testConcurrencyReconnectAndClose` and
  `ProducerCloseTest.testProducerCloseFailsPendingBatchWhenPreviousStateNotReadyCallback`: engine
  `closed_as_it_is_created`, and `close_while_reconnecting_fails_what_waits_to_be_written_again`, in
  [`producer_edges.rs`][tk-producer-edges].
- A receipt for a producer that is gone: Java `ClientCnxTest.testSendReceiptForRemovedProducerIsIgnored`: engine
  `events_from_an_older_registration_are_ignored`, in [`producer_edges.rs`][tk-producer-edges].

Where the producer differs from Java:

- A `create` that is dropped closes its producer at once. Java's client keeps the producer of a cancelled `createAsync`
  until the client closes.
- Closed after a refused send, and before it registers again, it closes the registration that the broker may still have.
  Java's leaves it there until its connection closes.
- After a refused send, a receipt for a message that the broker took after that one is ignored, and all are written
  again. Java's closes the connection. After a checksum error, it registers again, as after any other refusal, where
  Java's writes its messages again on the registration that it has.
- An exclusive producer keeps its topic epoch as it comes back to a broker that has it still, and doesn't say it. Java's
  forgets it, so that later the broker no longer tells it that another producer took the topic meanwhile.
- The last try before the send timeout comes 100 to 500 ms before. Java's is meant for 100 ms before, and comes up to
  5% of its last delay sooner or later, so that it can come too late.

## Step 5, part 2a: connections and lookups

Done, in both crates. A lookup waits out what can pass at a broker, as Java's does, until the operation timeout, and
leaves a broker that isn't ready for another connection. Each address of a host has the connect timeout. A refusal that
would come again, of the client's certificate or of one connection more, fails at once, and every failure to connect
says why. The simulated broker can refuse connections and lookups now. The engine's tests are in [p-segment],
[p-producer] and [p-consumer], those of a connection in [`connection.rs`][tk-connection], and those of a lookup in
[`lookup.rs`][tk-lookup]. The API's are in [`producer_tests.rs`][c-producer] and [`consumer_tests.rs`][c-consumer], and,
for the connections that both crates share, in the V5 crate's [`tests.rs`][d-tests] and its modules. The check against
4.0.14 and 5.0.1 is in `connections.rs` of [c-integration]. All are covered, but for what a row says.

- A lookup that fails.
  - With what can pass: Java `LookupRetryTest`'s `testProducerTooManyOnPMR` and `testProducerTooManyOnLookup`, and Go
    `TestRetryWithCtxBackground` and `TestRetryWithCtxTimeout`: API
    `a_lookup_is_tried_again_until_the_operation_timeout` and `create_waits_out_a_brokers_trouble_with_its_metadata`.
    Java `BrokerServiceLookupTest.testLookupConnectionNotCloseIfGetUnloadingExOrMetadataEx`, whose tries stay on their
    connection: the first of these.
  - As the broker isn't ready: Java `BrokerClientIntegrationTest.testCloseConnectionOnInternalServerError` (partly
    covered: the next try takes another connection, but the first one stays with the producers on it): API
    `a_broker_that_isnt_ready_is_asked_again_over_another_connection` and
    `a_broker_that_isnt_ready_for_a_lookup_keeps_its_producers`.
  - As its connection goes: Java `ClientErrorsTest.testLookupWithDisconnection`: API
    `request_in_flight_when_the_connection_drops_is_retried`.
  - For good: Go `TestLookupWithLookupFailure` and `TestLookupWithInvalidUrlResponse`: engine
    `failure_carries_the_server_error` and `answers_a_lookup_cannot_follow`, API
    `a_lookup_the_broker_refuses_is_not_retried`.
- Where a lookup goes.
  - Its answers: Go `TestLookupSuccess`, `TestTlsLookupSuccess`, `TestLookupWithProxy`, `TestTlsLookupWithProxy`,
    `TestLookupWithRedirect` and `TestTlsLookupWithRedirect`: engine `direct_answer`, `tls_uses_the_tls_url`,
    `proxy_answer_keeps_the_physical_address` and `redirects_carry_the_authoritative_flag`. Java
    `BrokerServiceLookupTest.testMultipleBrokerLookup` and `BinaryProtoLookupServiceTest`'s `maxLookupRedirectsTest1`
    and `maxLookupRedirectsTest2`: API `lookups_follow_redirects`, engine `redirect_loop_stops_after_the_limit`.
  - A topic's partitions: Java `LookupServiceTest.testGetPartitionedTopicMetadataByPulsarClient` and Go
    `TestGetPartitionedTopicMetadataSuccess`: API `partition_counts_come_from_the_service`.
  - A service URL of several hosts: Java `PulsarMultiHostClientTest`'s `testGetPartitionedTopicDataTimeout` and
    `testMultiHostUrlRetrySuccess`, and Go `TestLookupSuccessWithMultipleHosts` and `TestClientClusteredTestSuite`: API
    `lookup_moves_to_the_next_service_host` and `a_reader_needs_a_broker_that_can_be_reached`, in
    [`reader_tests.rs`][c-reader].
- Connecting.
  - To each address of a host in turn: Java `ConnectionPoolTest`'s `testSingleIpAddress` and `testDoubleIpAddress`:
    `an_address_that_doesnt_answer_doesnt_hide_the_next`, in [`net.rs`][core-net]. To a broker behind a proxy: its
    `testSetProxyToTargetBrokerAddress`: API `connections_through_a_proxy_name_the_broker`.
  - In time: Java `ConnectionTimeoutTest.testLowTimeout`: API `the_connect_timeout_covers_the_tls_handshake`.
  - With TLS, only on master: Java `ClientCnxTlsTest`'s `testTlsAuthenticationAlertIsNotRetriable` and
    `testOtherConnectionFailuresRemainRetriable`, and
    `TlsProducerConsumerTest.testMissingTlsClientCertificateFailsWithoutRetry`: API
    `a_refused_client_certificate_isnt_tried_again` and `tls_with_a_trusted_ca`, real, on 5.0.1 and its proxy, the V5
    crate's `a_refused_client_certificate_fails_at_once`.
  - Refused: Java `ClientCnxTest.testReceiveErrorAtSendConnectFrameState`: engine
    `refused_connection_is_not_retryable_for_auth_errors`, API `a_refused_connection_says_why`. As the broker closes the
    connection: its `testChannelInactiveFailsConnectionFutureWithConnectException`, only on master: API
    `a_socket_closed_while_the_credential_is_fetched_fails_the_connection`.
  - After a challenge: Java `MutualAuthenticationTest.testAuthentication`: API
    `a_challenge_can_come_before_the_client_is_connected`.
  - What each side tells: Java `ClientCnxTest.testClientVersion` and Go `TestInitVersion` and `TestVersionHasNoSpaces`:
    engine `connect_advertises_the_features_the_client_honors`, real `the_broker_shows_the_clients_version`. Java
    `ClientCnxTest.testScalableTopicSupportRequiresExplicitFeatureFlag`: engine
    `scalable_commands_need_the_broker_feature`.
- A connection, once it is there.
  - A request without an answer: Java `ClientCnxTest.testClientCnxTimeout`, and `ClientCnxRequestTimeoutQueueTest`'s
    `testCommandRequestTimeout`, `testGetLastMessageIdRequestTimeout`, `testGetTopicsRequestTimeout`,
    `testGetSchemaRequestTimeout` and `testGetOrCreateSchemaRequestTimeout`: engine
    `requests_time_out_and_late_responses_are_dropped`, API `unanswered_request_times_out`.
  - Its pings: Go `TestDefaultKeepAliveInterval`: engine `keepalive_pings_and_closes_when_the_pong_is_missing`.
  - Closed: Go `TestConnectionRejectRequestsAfterClose`: engine `close_fails_later_requests`, API
    `requests_on_a_closed_connection_fail`.
- A subscribe that fails, or a consumer whose connection does: Java `ClientErrorsTest`, whose tests each have a twin on
  a partitioned topic.
  - With what can pass: its `testSubscribeSuccessAfterRetry`, `testSubscribeFailAfterRetryTimeout` and, whatever its
    name says, `testSubscribeFailWithoutRetry`: engine `subscribe_failures` and
    `which_refusals_of_a_subscribe_are_worth_retrying`, API `a_subscribe_waits_out_a_brokers_trouble_with_its_metadata`
    and `a_subscribe_on_several_topics_ends_by_the_operation_timeout`.
  - Without an answer: its `testCreatedConsumerSendsCloseConsumerAfterTimeout`: API
    `a_subscribe_that_times_out_is_closed`, in [`consumer.rs`][core-consumer].
  - For good, on one partition: its `testOneConsumerFailShouldCloseAllConsumersInPartitionedConsumer` and
    `testFlowSendWhenPartitionedSubscribeCompletes`: engine
    `a_partition_refused_fails_the_subscribe_once_all_have_answered` and
    `subscribes_on_every_partition_and_asks_for_messages_once_all_did`, in [p-classic]. Beside another consumer: its
    `testSubscribeFailDoesNotFailOtherConsumer`: real `a_second_exclusive_consumer_is_refused`.
  - Its `testConsumerReconnect`, and Java `ClientCnxTest.testHandleCloseConsumer`: engine
    `a_reconnect_brings_back_what_was_not_acknowledged` and `an_unload_closes_the_consumer_and_it_comes_back`, in
    [`consumer.rs`][tk-consumer].
- The delays between tries: Go `TestBackoff_NextMinValue`, `TestBackoff_NextExponentialBackoff` and
  `TestBackoff_NextMaxValue`: `doubles_up_to_the_max` and `jitter_stays_within_five_percent`, in
  [`backoff.rs`][p-backoff].
- Closing the client.
  - While a create waits for a broker, all only on master: Java `PulsarClientImplTest`'s
    `testCloseClosesConnectionWhenShutdownStartsDuringEventLoopTask` and `testPoolCloseClosesChannelRegisteredAfterIt`,
    and `ConnectionPoolConnectFailureTest.testConnectFailureAfterEventLoopTerminated`: API
    `closing_the_client_ends_a_create_that_waits_for_its_connection`, `closing_while_a_connection_is_being_made` and
    `closing_while_a_connection_attempt_fails`.
  - Once closed: Java `PulsarClientImplTest.testLookupsFailOnClosedClient`, only on master, and Go
    `TestMultipleCloseClient`: API `lookup_over_the_pool`.

Where the client differs from Java:

- A connection that it leaves, as the broker wasn't ready, stays with the producers and consumers on it, and closes with
  the last of them. Java closes it with them all. And it leaves it for no other reason: Java also does after 50 lookups
  that a broker was too busy for, or didn't answer, within a minute.
- With several hosts in the service URL, a lookup that one of them refuses for good asks the others before it fails.
  Java's fails, and the next one starts at the next host.
- The operation timeout ends a lookup, whatever is under way, with a last try 100 to 500 ms before. Java's last try
  comes as the time is up, and can take as long again.
- It asks for a schema again if the connection fails, or the broker isn't ready or is too busy, where Java fails the
  message's value.
- The thread-safe client's close closes what a broker is registering for it, and waits for the answers. Java's doesn't
  tell the broker.

## Behaviour no Java or Go test covers

New tests, in the part named:

- `allowOutOfOrderDelivery` as an application sees it (4b): `out_of_order_delivery_hands_a_key_over_at_once`.
- The ack timeout on a partitioned Failover subscription (5a):
  `on_failover_the_ack_timeout_brings_back_its_partitions_messages`.
- Seek on `Key_Shared` (4b): `a_seek_delivers_each_key_in_order_again`.
- Subscription properties as the broker keeps them (4b): `a_subscription_keeps_the_properties_it_was_created_with`.
- Each partition's queue, `min(queue, 50000 / partitions)` (5a), and of the total set in its place (step 4's part
  1): `each_partition_holds_its_share_of_the_receiver_queue`. Of the partitions that a pattern finds (its part 3):
  engine `subscribes_on_the_topics_that_match`, API `the_partitions_share_the_total_receiver_queue`.
- A topic given twice under one name, as Java's set of names takes it (step 4's part 2):
  `a_topic_given_twice_counts_once`.
- A topic found without partitions, as an application sees it (step 4's part 2): engine
  `what_waits_on_a_topic_left_without_partitions_fails` and
  `a_consumer_whose_only_topic_is_left_without_partitions_closes`, API
  `a_topic_left_without_partitions_leaves_the_others_and_can_come_back`, real
  `a_topic_left_without_partitions_leaves_the_others`.
- With a pattern (step 4's part 3):
  - a topic deleted since the list came: engine `a_topic_gone_since_the_list_fails_nothing`, API
    `a_topic_that_refuses_the_consumer_fails_the_subscribe_on_a_pattern`;
  - a topic deleted, then created again: engine `a_deleted_topic_is_found_again_once_it_is_back`, real
    `a_deleted_topic_leaves_the_pattern_and_stays_deleted`;
  - when the topics found later ask for messages: engine
    `the_topics_found_later_ask_for_messages_each_once_its_partitions_have_subscribed`;
  - an unsubscribe as topics come and go, or that one refuses: engine
    `an_unsubscribe_leaves_the_topics_that_it_was_removed_from`, `an_unsubscribe_ends_though_a_topic_goes_meanwhile`;
  - a pattern that is the escaped name of a topic, its namespace too: unit
    `a_pattern_can_be_the_escaped_name_of_a_topic`.
- With the watch on a pattern's topics (step 4's part 4):
  - a list that may be older than what the watch told: engine `a_list_asked_for_before_an_update_counts_for_nothing`;
  - the answer to a check that lacks topics of the consumer's: engine `a_list_tells_which_of_its_topics_are_gone`; or
    that comes once one of them was deleted: engine
    `an_answer_is_compared_with_the_topics_that_the_consumer_has_by_then`;
  - a topic that was deleted since the list came: engine `a_topic_gone_since_the_list_is_not_in_the_watchs_hash`;
  - topics that come during an unsubscribe: engine
    `the_topics_that_come_during_an_unsubscribe_are_found_if_it_fails`;
  - a change that comes together with the watch's topics, its first ones or those of a check: core
    `an_update_that_comes_with_the_watchs_topics_counts`, `an_update_that_comes_with_the_answer_of_a_check_counts`.
- With a reader (step 4's part 5a):
  - one that subscribes again before it read a message: engine
    `a_classic_reader_at_the_latest_position_keeps_the_place_it_was_told` and
    `a_classic_reader_that_seeks_by_time_keeps_the_place_it_was_told`, simulated broker
    `a_reader_keeps_the_place_that_it_seeks_to`, API and real `a_reader_that_read_nothing_yet_keeps_its_place`;
  - one that isn't told where it is: engine `a_classic_reader_seeks_again_until_it_knows_its_place` and
    `a_reader_at_the_latest_position_asks_where_that_is`, unit, in [`consumer.rs`][core-links],
    `a_broker_that_doesnt_tell_where_the_subscription_is_fails_the_ask`, API
    `a_seek_ends_once_the_broker_tells_where_it_led`; or that closes or seeks before: engine
    `a_classic_reader_can_close_or_seek_before_it_knows_its_place`;
  - a seek that the broker answers before it closes the reader's consumer: engine
    `a_classic_reader_that_seeks_by_time_keeps_the_place_it_was_told`, API
    `a_seek_waits_for_the_close_that_its_answer_overtook`;
  - the place that the broker keeps for one that seeks: simulated broker
    `a_readers_subscription_waits_for_it_after_a_seek`;
  - an inclusive one at the latest position, for which messages were sent since: API
    `an_inclusive_reader_at_the_latest_position_has_the_last_message`; and one at the topic's last message, alone in its
    batch: engine `a_classic_reader_is_behind_the_topics_last_message_or_not`;
  - a message that a dropped read gave back, which is one to read: core
    `a_message_that_a_dropped_receive_gave_back_is_one_to_receive`.
- With a reader on a real broker (step 4's part 5b):
  - from the id of each message, or of an entry whose batch has several, the same messages as Java's reader gets, under
    the same ids: `a_reader_reads_what_javas_does_from_each_start`;
  - one that starts at the latest position of a non-persistent topic, or seeks there:
    `a_non_persistent_topics_readers_leave_nothing`.
- With a reader of several topics (step 4's part 6):
  - one that goes on where another stopped, from the ids stored of each: API
    `a_reader_goes_on_where_another_stopped_on_each_partition`, real `a_seek_moves_a_reader_on_every_partition_or_one`;
  - where it starts on a partition added later: engine `a_partition_added_later_is_read_from_the_readers_start`;
  - one that starts back past every message: API and real `a_reader_starts_some_time_back`.
- With a producer that registers again (step 5's part 1):
  - the message after a refused one, which the broker took: engine `what_follows_a_refused_message_is_written_again`;
  - a receipt that the broker lost: engine `a_receipt_out_of_order_disconnects`, API
    `a_lost_receipt_closes_the_connection`;
  - closed, or let go of, after a refused message: engine `it_closes_the_registration_of_a_refused_message`;
  - its topic epoch, where the broker doesn't say it again: engine `it_keeps_its_topic_epoch`;
  - its last try before the send timeout: engine `it_tries_once_more_before_the_send_timeout`;
  - a create that is dropped as it waits for exclusive access: API `a_dropped_create_leaves_the_line`;
  - a subscribe that is dropped once the broker answered it, as a create: V5's
    `a_dropped_subscribe_closes_the_consumer`, in [`consumer_tests.rs`][d-consumer].
- With connections and lookups (step 5's part 2a):
  - a broker that takes no more connections: engine `a_refused_connection_fails_the_first_registration_only`, API
    `a_broker_at_its_limit_of_connections_isnt_asked_again`,
    `a_broker_at_its_limit_of_connections_leaves_a_lookup_to_the_next_host` and
    `a_topics_broker_that_takes_no_more_connections`;
  - the last try of a first registration, as its time is up: engine `create_retries_until_the_operation_timeout` and
    `the_first_subscribe_is_tried_once_more_as_its_time_is_up`;
  - a client that doesn't ping: engine `without_a_keepalive_interval_nothing_is_pinged`;
  - a host none of whose addresses connects: `a_host_that_cant_be_reached_says_why`, in [`net.rs`][core-net];
  - a client that closes while a broker, which answers nothing more, registers several consumers for it: API
    `closing_the_client_closes_what_is_registering_at_once`.
- On many topics, of which a message or a deadline touches only its own: engine
  `receives_go_on_in_turn_as_topics_come_go_and_empty`, `each_topic_has_its_own_deadlines` and
  `a_topic_that_is_gone_leaves_no_deadline`.

## Not ported

- **Go-only.** `TestPriorityConsumer` (it passes through Go's extra prefetch); the error kinds of
  `TestConsumerWithInvalidConf`; Go's nack on Exclusive, which names messages and keeps its queue;
  `TestMessageReceived*Discarded`, which drop and acknowledge everything up to the start; the tracker's size-only mode;
  `TestAckIDList`'s error map and metrics; `TestAckResponseNotBlocked`; four `TestGrabConn_*` bookkeeping tests;
  `TestConsumerWithBackoffPolicy` and `TestReaderWithBackoffPolicy`; the `OnClose` interceptor tests; the memory-limit
  and auto-scaled queue tests; `TopicTerminated` as not retriable; a single-slot sticky range refused; Go's lock on its
  partitions' consumers while it subscribes an added one
  (`TestInternalTopicSubscribeToPartitionsDoesNotBlockExistingPartitionLookup`).
- **Java-only.** Protocol v11 variants, Java's scheduling (`AcknowledgmentsGroupingFlushesTest`), autoscaling
  (`ConsumerImplTest.testMaxReceiverQueueSize`, `testUpdateAutoScaleReceiverQueueHintRaceWithConcurrentDrain`), a null
  schema (`testCreateConsumerWhenSchemaIsNull`), the pool's count of a connection's users
  (`testConnectionOpenedAfterConsumerCloseReleasesConnection`), memory, buffer-release, lock and race tests. Of
  consumers of several topics: what subscribes a running one on a topic, or unsubscribes it
  (`TopicsConsumerImplTest.testTopicNameValid`, `testSubscribeUnsubscribeSingleTopic`, `MultiTopicsConsumerImplTest`
  `testParallelSubscribeAsync`, `testUnsubscribeAsyncInvalidTopicNameReturnsFailedFuture`), its receive loops
  (`MultiTopicsConsumerTest.testMultiTopicsConsumerCloses`, `testSeekKeepsOneReceiveLoopPerConsumer`) and its
  bookkeeping (`testSeekLeavesConsumerReplacedDuringSeekToItsReplacement`,
  `testOldEpochMessageFromSubConsumerGivesBackPermitOnce`). Of consumers on a pattern: how it cleans up after a topic
  that refused (`PatternMultiTopicsConsumerImplTest`'s `testFailedChildCleanupDoesNotDeadlockListenerClose`,
  `testFailedChildCleanupDoesNotRemoveHealthyReplacement`, `testFailedChildCleanupCompletesWhenExecutorRejectsTask` and
  `testQueuedFailedChildCleanupRunsWhenExecutorShutsDown`), its timer
  (`testCloseCannotPublishRecheckTimeoutAfterCancellingIt`), the schema that a topic's partitions share
  (`PatternConsumerSchemaTest`), a watch that fails by an error of Java's own
  (`TopicListWatcherTest.testUnexpectedInitialWatchFailureDoesNotRetry`), and that a connection with a watch isn't idle
  (`ClientCnxTest.testIdleCheckWithTopicListWatcher`): this client closes no idle one. Of readers: what Java does with
  its builder (`ReaderTest.testReaderBuilderStateOnRetryFailure`, `TopicReaderTest`'s
  `testReaderBuilderConcurrentCreate` and `testMultiReaderBuilderConcurrentCreate`,
  `BuildersTest.readerBuilderLoadConfTest`, `ConfigurationDataUtilsTest.testLoadReaderConfigurationData`,
  `DefaultSchemasTest.testReaderInstantiation`), its callback threads
  (`ReaderTest.testAvoidUsingIoThreadToGetValueOfMessage`) and interrupts (`ClientInterruptTest.testCreateReader`).
  `MultiTopicsReaderTest.testMultiReaderSeek` asserts nothing.
- **Out of scope.** What [9](../docs/9-classic-api.md) §2 leaves for later: broker-confirmed acks (Go
  `TestAckWithResponse`, `TestCumulativeAckWithResponse`), dead-letter topics, chunking, encryption and transactions;
  and message listeners, batch receive and interceptors. So for readers. For later too: redelivery backoff (question 1)
  and the nack precision (question 2).
- **Not built.** What question 2 leaves out. Pause and resume: Java `ConsumerBuilderImplTest.testStartPaused`,
  `SimpleProducerConsumerTest.testPauseAndResume` and its unloading twin, `MultiTopicsConsumerPauseTest`,
  `KeySharedSubscriptionTest.testOrderingAfterReconnects`. Forced unsubscribe: `testUnsubscribeForce`. A consumer's
  non-durable subscription: `ConsumerBuilderImplTest.testConsumerMode`, Go `TestConsumerNonDurable`. The end of a topic:
  `TopicTerminationTest`'s `testSimpleTerminationConsumer`, `testSubscribeOnTerminatedTopic` and
  `testSubscribeOnTerminatedTopicWithNoMessages`. And a consumer without a receiver queue, of size 0, which the builder
  refuses: `ZeroQueueSizeTest` (9). What question 6 leaves out. Settings for each topic:
  `ConsumerImplTest.testTopicPriorityLevel`, `ConsumerBuilderImplTest.testTopicConsumerBuilder` and
  `TopicConsumerBuilderImplTest` (2). A seek by a function: `SubscriptionSeekTest`'s `testSeekTimeByFunction` and
  `testExceptionBySeekFunction`, `MultiTopicsReaderTest.testMultiTopicSeekByFunctionWithException`, and the rows of
  others by a function. A timeout of the lookups' own, longer than the operation timeout: `LookupRetryTest`'s
  `testTimeoutRetriesOnPartitionMetadata` and `testTimeoutOnLookup`, whose broker leaves lookups unanswered, and those
  of `testManyFailures`.
- **The broker's.** Its dispatcher and selector internals, which the simulated broker takes as its reference. Under a
  reader: the state that it reports of a cursor (`ReaderTest.testReaderCursorStatsCorrect`), and how it recovers and
  compacts a topic (`SimpleProducerConsumerTest.testFencedLedger`,
  `GetLastMessageIdCompactedTest.testReadMsgsAfterDisableCompaction`).
- **Settings a stock broker lacks.** Unacked-message limits, `Key_Shared` disabled, entries per ledger
  (`ConsumerRedeliveryTest.testOrderedRedelivery`, `MessageRedeliveryTest.testRedelivery`), consistent hashing for
  Failover's partitions (`TopicsConsumerImplTest.testPartitionedTopicDistribution`), and master's balanced Failover
  assignment (`testConsistentHashing*`).

## Questions

1. **The ack timeout now, redelivery backoff later?** Decided: yes ([5](../docs/5-segment-engine.md) §6, question 1).
2. **Java v4's consumer options that step 3 doesn't name.** Decided: `readCompacted` in part 4a; pause and resume
   with `startPaused`, forced unsubscribe, non-durable subscriptions and `hasReachedEndOfTopic` not built; the nack
   precision later; `startMessageIdInclusive`, and `getLastMessageIds` as `last_message_ids`, in step 4's part 1.
   Java's `getLastMessageId`, a single id and deprecated there, isn't built.
3. **The topic in the ids the consumer hands out**, as Java's `TopicMessageId`, so that a partitioned consumer seeks by
   a received id: the same bytes, and a change to the published `MessageId`. Decided: in step 4's part 1. Acks,
   negative acks and seeks to a message go to the partition that the id names. On a partitioned topic, one that names
   no topic is refused, as in Java: `with_topic` names it.
4. **Batch-index acks by default?** Decided: on, as Java's client from 4.1; 4.0.14's defaults to off. A 4.0 broker
   ignores the partial acks, and part 2a acknowledges each batch whole once all its messages are.
5. **`maxTotalReceiverQueueSizeAcrossPartitions` on the builder?** Decided: yes, in step 4's part 1, for each topic,
   as in Java.
6. **What Java's consumer of several topics sets for each topic.** Decided: its seek by a function of the topic isn't
   built, since a seek on each topic or partition, by an id that names it, does the same, and neither are settings for
   each topic (`topicConfiguration`), its priority level among them.

Behaviour inside step 3 that the ports pin down, with no question: redelivered messages already acknowledged are
dropped; subscribe errors are retried as Java retries them; a consumer without a name gets one; the negative-ack delay
is 100 ms at least; each partition's queue is `min(queue, 50000 / partitions)`, at least 1.

[c-consumer]: ../crates/apache-pulsar-classic/src/consumer_tests.rs
[c-integration]: ../crates/apache-pulsar-classic/tests/integration/main.rs
[c-message-id]: ../crates/apache-pulsar-classic/src/message_id.rs
[c-pattern]: ../crates/apache-pulsar-classic/src/pattern.rs
[c-producer]: ../crates/apache-pulsar-classic/src/producer_tests.rs
[c-reader]: ../crates/apache-pulsar-classic/src/reader_tests.rs
[core-consumer]: ../crates/apache-pulsar-core/tests/consumer.rs
[core-links]: ../crates/apache-pulsar-core/src/links/consumer.rs
[core-net]: ../crates/apache-pulsar-core/src/net.rs
[core-topic-watch]: ../crates/apache-pulsar-core/src/consumer/topic_watch.rs
[d-consumer]: ../crates/apache-pulsar/src/consumer_tests.rs
[d-tests]: ../crates/apache-pulsar/src/tests.rs
[p-backoff]: ../crates/apache-pulsar-protocol/src/backoff.rs
[p-classic]: ../crates/apache-pulsar-protocol/tests/classic_consumer.rs
[p-consumer]: ../crates/apache-pulsar-protocol/tests/consumer.rs
[p-producer]: ../crates/apache-pulsar-protocol/tests/classic_producer.rs
[p-segment]: ../crates/apache-pulsar-protocol/tests/segment_producer.rs
[p-topic-list]: ../crates/apache-pulsar-protocol/src/topic_list.rs
[tk-connection]: ../crates/apache-pulsar-testkit/tests/connection.rs
[tk-consumer]: ../crates/apache-pulsar-testkit/tests/consumer.rs
[tk-lookup]: ../crates/apache-pulsar-testkit/tests/lookup.rs
[tk-producer]: ../crates/apache-pulsar-testkit/tests/producer.rs
[tk-producer-edges]: ../crates/apache-pulsar-testkit/tests/producer_edges.rs
[tk-seek]: ../crates/apache-pulsar-testkit/tests/seek.rs
[tk-types]: ../crates/apache-pulsar-testkit/tests/subscription_types.rs
[tk-world]: ../crates/apache-pulsar-testkit/tests/world.rs
