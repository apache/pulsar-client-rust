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

//! A consumer's ack timeout, as Java's `UnAckedMessageTracker` keeps it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use crate::consumer::EntryKey;

/// The entries the application took and hasn't acknowledged, each until its timeout.
///
/// It looks at them once a tick, not at each one's own time: the time of the next tick, which a driver waits for, then
/// stays the same however many messages the application takes. An entry times out at the first tick past its timeout.
#[derive(Debug)]
pub(crate) struct AckTimeout {
    /// Zero if there is none: nothing is held then.
    timeout: Duration,
    tick: Duration,
    next_tick: Instant,
    /// Whether it ticks: from the first entry held until a tick that finds none.
    ticking: bool,
    /// When each entry times out, which the first tick after the application took it sets.
    held: BTreeMap<EntryKey, Option<Instant>>,
}

impl AckTimeout {
    pub(crate) fn new(timeout: Duration, tick: Duration, now: Instant) -> Self {
        Self { timeout, tick: tick.min(timeout), next_tick: now, ticking: false, held: BTreeMap::new() }
    }

    /// The application took a message of the entry. One more of the same entry doesn't start its timeout again.
    pub(crate) fn hold(&mut self, entry: EntryKey) {
        if !self.timeout.is_zero() {
            self.held.entry(entry).or_insert(None);
            self.ticking = true;
        }
    }

    pub(crate) fn release(&mut self, entry: &EntryKey) {
        self.held.remove(entry);
    }

    /// Releases every entry before `entry`.
    pub(crate) fn release_before(&mut self, entry: EntryKey) {
        self.held.extract_if(..entry, |_, _| true).for_each(drop);
    }

    pub(crate) fn clear(&mut self) {
        self.held.clear();
        self.ticking = false;
    }

    pub(crate) fn next_tick(&self) -> Option<Instant> {
        self.ticking.then_some(self.next_tick)
    }

    /// The entries that time out at the tick due by `now`, if one is. They aren't held any more.
    pub(crate) fn expire(&mut self, now: Instant) -> BTreeSet<EntryKey> {
        if self.next_tick().is_none_or(|tick| now < tick) {
            return BTreeSet::new();
        }
        self.next_tick = now + self.tick;
        let timeout = now + self.timeout;
        let late = self.held.extract_if(.., |_, at| *at.get_or_insert(timeout) <= now);
        let late = late.map(|(entry, _)| entry).collect();
        self.ticking = !self.held.is_empty();
        late
    }
}
