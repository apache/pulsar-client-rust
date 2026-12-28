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

//! The topics of a namespace, as a broker lists them (`CommandGetTopicsOfNamespace`) or watches them
//! (`CommandWatchTopicList`), and their names, for a classic consumer on the topics that match a pattern
//! (docs/9-classic-api.md §6.3).

use crate::proto::command_get_topics_of_namespace::Mode;

/// What asks a broker for the topics of a namespace that match a pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListTopics {
    /// `tenant/namespace`.
    pub namespace: String,
    /// Whether to list the persistent topics, the others, or all.
    pub mode: Mode,
    /// The broker leaves out the topics that don't match, unless it doesn't evaluate patterns, or this one is too long
    /// for it: 50 characters, by default.
    pub pattern: String,
    /// The [`topics_hash`] of the topics known: a list with the same hash comes as one that didn't change.
    pub hash: Option<String>,
    /// The consumer's properties.
    pub properties: Vec<(String, String)>,
}

impl ListTopics {
    /// The topic whose lookup finds the broker to watch them on. Any broker can: a name made from the pattern, as in
    /// Java, spreads the watches over them.
    pub fn lookup_topic(&self) -> String {
        // From the last `/` on: a name takes no other.
        let name = self.pattern.rsplit_once('/').map_or(&*self.pattern, |(_, name)| name);
        format!("persistent://{}/{name}", self.namespace)
    }
}

/// The broker's answer to [`ListTopics`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicList {
    /// The topics' full names. A partitioned topic is there as its partitions that exist.
    pub topics: Vec<String>,
    /// Whether the broker left out the topics that don't match.
    pub filtered: bool,
    /// False for the list whose hash was given: then there are no topics here.
    pub changed: bool,
}

/// The hash of a list of topics, by their full names in any order, as the brokers and Java's `TopicList` compute it.
pub fn topics_hash<'a>(topics: impl IntoIterator<Item = &'a str>) -> String {
    let mut topics: Vec<&str> = topics.into_iter().collect();
    topics.sort_unstable();
    // Java writes the CRC's bytes from the lowest one.
    format!("{:08x}", crc32c::crc32c(topics.join(",").as_bytes()).swap_bytes())
}

/// The partitioned topic that `topic` is a partition of, by its name, and its index there, as Java's `TopicName` tells:
/// `x` and 3 for `x-partition-3`, `None` for `x` or `x-partition-03`.
pub fn partition_of(topic: &str) -> Option<(&str, i32)> {
    let (partitioned, index) = topic.rsplit_once("-partition-")?;
    let is_index = index == "0" || index.starts_with(|first| matches!(first, '1'..='9'));
    let index = index.parse().ok().filter(|_| is_index)?;
    Some((partitioned, index))
}

/// Whether the brokers keep `topic`, by its full name, for themselves: Java's `SystemTopicNames.isSystemTopic`. They
/// list none of these, but up to 4.0.8, their watches tell of them.
pub fn is_system_topic(topic: &str) -> bool {
    const SUFFIXES: [&str; 5] = [
        "/__change_events",
        "/__transaction_buffer_snapshot",
        "/__transaction_buffer_snapshot_segments",
        "/__transaction_buffer_snapshot_indexes",
        "__transaction_pending_ack",
    ];
    const PREFIXES: [&str; 2] =
        ["persistent://pulsar/system/transaction_coordinator_assign", "persistent://pulsar/system/__transaction_log_"];
    let topic = partition_of(topic).map_or(topic, |(topic, _)| topic);
    SUFFIXES.iter().any(|suffix| topic.ends_with(suffix)) || PREFIXES.iter().any(|prefix| topic.starts_with(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As Java's `TopicNameTest` has `TopicName.getPartitionIndex` read an index.
    #[test]
    fn a_partitions_name_tells_its_topic_and_its_index() {
        for (topic, partition) in [
            ("persistent://acme/sales/orders-partition-0", Some(("persistent://acme/sales/orders", 0))),
            ("persistent://acme/sales/orders-partition-10", Some(("persistent://acme/sales/orders", 10))),
            ("orders-partition-1-partition-2", Some(("orders-partition-1", 2))),
            ("persistent://acme/sales/orders", None),
            ("orders-partition-", None),
            ("orders-partition-01", None),
            ("orders-partition--1", None),
            ("orders-partition-+1", None),
            ("orders-partition-1a", None),
            ("orders-partition-2147483648", None),
        ] {
            assert_eq!(partition_of(topic), partition, "{topic}");
        }
    }

    /// Java's `SystemTopicNamesTest.testIsTopicPoliciesSystemTopic`, and the topics of transactions.
    #[test]
    fn the_brokers_own_topics_are_known_by_their_names() {
        for (topic, is_system) in [
            ("persistent://public/default/__change_events", true),
            ("persistent://public/default/__change_events-partition-0", true),
            ("persistent://random-tenant/random-ns/__change_events", true),
            ("persistent://random-tenant/random-ns/__change_events-partition-1", true),
            ("persistent://public/default/not_really__change_events", false),
            ("persistent://public/default/__change_events-diff-suffix", false),
            ("persistent://a/b/not_really__change_events", false),
            ("persistent://acme/sales/__transaction_buffer_snapshot", true),
            ("persistent://acme/sales/__transaction_buffer_snapshot_segments-partition-2", true),
            ("persistent://acme/sales/__transaction_buffer_snapshot_indexes", true),
            ("persistent://acme/sales/orders-billing__transaction_pending_ack", true),
            ("persistent://pulsar/system/transaction_coordinator_assign-partition-0", true),
            ("persistent://pulsar/system/__transaction_log_0", true),
            ("persistent://acme/sales/__transaction_log_0", false),
            ("persistent://acme/sales/orders", false),
        ] {
            assert_eq!(is_system_topic(topic), is_system, "{topic}");
        }
    }

    /// Java's `TopicsPatternTest.testTopicLookupNameForTopicListWatcherPlacement`, and patterns that Java's client
    /// takes for a name of another namespace, or for none.
    #[test]
    fn a_watch_is_placed_by_its_pattern() {
        for (namespace, pattern, topic) in [
            ("tenant/namespace", r"tenant/namespace/topic-.*(\d+)?", r"persistent://tenant/namespace/topic-.*(\d+)?"),
            ("acme/sales", "^acme/sales/orders$", "persistent://acme/sales/orders$"),
            ("acme/sales", "acme/sales/orders|acme/sales/returns", "persistent://acme/sales/returns"),
            ("public/default", ".*", "persistent://public/default/.*"),
        ] {
            let (namespace, pattern) = (namespace.into(), pattern.into());
            let listing = ListTopics { namespace, mode: Mode::PERSISTENT, pattern, hash: None, properties: Vec::new() };
            assert_eq!(listing.lookup_topic(), topic);
        }
    }

    /// Java's `TopicListTest.testCalculateHash`, with the hashes that Java gives.
    #[test]
    fn the_hash_tells_lists_of_topics_apart_whatever_their_order() {
        let [one, two, three] = [1, 2, 3].map(|n| format!("persistent://my-property/my-ns/pattern-topic-{n}"));
        let [one, two, three] = [&one, &two, &three].map(String::as_str);
        let hash = topics_hash([one, two, three]);
        assert_eq!(hash, "90d4a04a");
        assert_eq!(topics_hash([three, one, two]), hash);
        assert_ne!(topics_hash([one, two]), hash);
        assert_eq!(topics_hash([one]), "0d0602ed");
        assert_eq!(topics_hash([]), "00000000");
    }
}
