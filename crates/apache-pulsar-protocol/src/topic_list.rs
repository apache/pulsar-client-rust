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

//! The topics of a namespace, as a broker lists them (`CommandGetTopicsOfNamespace`), and their names, for a classic
//! consumer on the topics that match a pattern (docs/9-classic-api.md §6.3).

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
