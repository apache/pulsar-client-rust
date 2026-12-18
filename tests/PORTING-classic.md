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
This file maps the consumer's, which step 3 of [PLAN.md](../PLAN.md) ports in eight parts, each porting its own rows;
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
    - Partly covered: `testSeekForBatch` (`a_seek_to_a_message_of_a_batch_receives_the_next_one`). Java's consumer
      starts at the message itself, with `startMessageIdInclusive`, which waits on question 2.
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
      (`a_refused_unsubscribe_leaves_the_consumer_as_it_was`), whose paused variant waits on question 2.
    - For part 5: `testParentInitializesQueuePermitsOnce` and
      `testStaleInitializationDoesNotBypassParentOnSameConnection`, where a partitioned consumer's children wait for it
      before they ask for messages.
    - Java-only: `testMemoryShrinkDuringFailedUnsubscribeRetainsPermitDebt` and
      `testMemoryTriggeredResizeDoesNotAcquireConsumerMonitor`, Java's receiver queue resized as memory runs short.
- Waiting on question 2: pause, Java `ConsumerImplTest.testResumeFlushesPermitsToBroker`,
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
  `UnAcknowledgedMessagesTimeoutTest.testSharedSingleAckedPartitionedTopic`, `testFailoverSingleAckedPartitionedTopic`
  (Shared too, whatever its name);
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
  `TestMessageReceived*Discarded`, which drop and acknowledge everything up to the start; the tracker's size-only mode;
  `TestAckIDList`'s error map and metrics; `TestAckResponseNotBlocked`; four `TestGrabConn_*` bookkeeping tests;
  `TestConsumerWithBackoffPolicy`; the `OnClose` interceptor tests; the memory-limit and auto-scaled queue tests;
  `TopicTerminated` as not retriable; a single-slot sticky range refused.
- **Java-only.** Protocol v11 variants, Java's scheduling (`AcknowledgmentsGroupingFlushesTest`), autoscaling
  (`ConsumerImplTest.testMaxReceiverQueueSize`, `testUpdateAutoScaleReceiverQueueHintRaceWithConcurrentDrain`), a null
  schema (`testCreateConsumerWhenSchemaIsNull`), the pool's count of a connection's users
  (`testConnectionOpenedAfterConsumerCloseReleasesConnection`), memory, buffer-release, lock and race tests.
- **Out of scope.** What [9](../docs/9-classic-api.md) §2 leaves for later: broker-confirmed acks (Go
  `TestAckWithResponse`, `TestCumulativeAckWithResponse`), dead-letter topics, chunking, encryption and transactions;
  and message listeners, batch receive and interceptors. For later too: redelivery backoff (question 1) and the nack
  precision (question 2).
- **Step 4's.** Per-topic settings (`ConsumerImplTest.testTopicPriorityLevel`), consumers on several topics or a
  pattern, and readers.
- **The broker's.** Its dispatcher and selector internals, which the simulated broker takes as its reference.
- **Settings a stock broker lacks.** Unacked-message limits, `Key_Shared` disabled, entries per ledger
  (`ConsumerRedeliveryTest.testOrderedRedelivery`, `MessageRedeliveryTest.testRedelivery`), and master's balanced
  Failover assignment (`testConsistentHashing*`).

## Questions

1. **The ack timeout now, redelivery backoff later?** Decided: yes ([5](../docs/5-segment-engine.md) §6, question 1).
2. **Java v4's consumer options that step 3 doesn't name:** pause and resume with `startPaused`,
   `startMessageIdInclusive`, forced unsubscribe, non-durable subscriptions, `readCompacted`, `getLastMessageId`,
   `hasReachedEndOfTopic`. Proposed: later, with the message listener. Decided for one more, the nack precision: later.
3. **The topic in the ids the consumer hands out**, as Java's `TopicMessageId`, so that a partitioned consumer seeks by
   a received id: the same bytes, and a change to the published `MessageId`.
4. **Batch-index acks by default?** Java 4.0.14's client defaults to off, and 4.1's and later to on. Proposed: on. A
   4.0 broker ignores the partial acks, and part 2a acknowledges each batch whole once all its messages are.

Behaviour inside step 3 that the ports pin down, with no question: redelivered messages already acknowledged are
dropped; subscribe errors are retried as Java retries them; a consumer without a name gets one; the negative-ack delay
is 100 ms at least; each partition's queue is `min(queue, 50000 / partitions)`.

[core-consumer]: ../crates/apache-pulsar-core/tests/consumer.rs
[p-classic]: ../crates/apache-pulsar-protocol/tests/classic_consumer.rs
[p-consumer]: ../crates/apache-pulsar-protocol/tests/consumer.rs
[tk-consumer]: ../crates/apache-pulsar-testkit/tests/consumer.rs
[tk-seek]: ../crates/apache-pulsar-testkit/tests/seek.rs
[tk-types]: ../crates/apache-pulsar-testkit/tests/subscription_types.rs
[tk-world]: ../crates/apache-pulsar-testkit/tests/world.rs
