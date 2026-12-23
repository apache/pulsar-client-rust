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

//! The pattern that finds a consumer's topics by their names (docs/9-classic-api.md §6.3).

use apache_pulsar_protocol::topic_list::partition_of;
use regex_lite::Regex;

use crate::Result;
use crate::producer::invalid;

/// A regular expression that the whole name of a topic matches, `tenant/namespace/name`, as Java's `TopicsPattern`:
/// without its domain, and for a partition, without its suffix.
#[derive(Debug)]
pub(crate) struct TopicsPattern {
    /// The expression, without a domain.
    pub(crate) text: String,
    /// The namespace of the topics that match, as Java's `TopicName.get` reads it in the expression.
    pub(crate) namespace: String,
    regex: Regex,
}

impl TopicsPattern {
    pub(crate) fn new(pattern: &str) -> Result<Self> {
        if pattern.trim().is_empty() {
            return Err(invalid("the topics pattern can't be blank".into()));
        }
        let domains = ["non-persistent://", r"non\-persistent://", "persistent://"];
        let text = domains.iter().fold(pattern.to_string(), |text, domain| text.replace(domain, ""));
        if text.contains("://") {
            return Err(invalid(format!("the topics pattern takes only regular topics: {pattern}")));
        }
        let compile = |text: &str| {
            Regex::new(text).map_err(|error| invalid(format!("the topics pattern doesn't parse: {pattern}: {error}")))
        };
        // Alone first: what is around it must not complete it.
        compile(&text)?;
        let regex = compile(&format!("^(?:{text})$"))?;
        let namespace = namespace(&text)
            .ok_or_else(|| invalid(format!("the topics pattern must start with one tenant/namespace: {pattern}")))?;
        Ok(Self { text, namespace, regex })
    }

    /// Whether the topic of this full name matches, or the topic that it is a partition of.
    pub(crate) fn matches(&self, topic: &str) -> bool {
        let topic = partition_of(topic).map_or(topic, |(topic, _)| topic);
        self.regex.is_match(topic.split_once("://").map_or(topic, |(_, name)| name))
    }
}

/// The namespace that a pattern starts with, before the name: `public/default` if it has no `/`, as a short name of a
/// topic; `None` if it doesn't name one.
fn namespace(pattern: &str) -> Option<String> {
    let mut parts = pattern.splitn(3, '/');
    let tenant = parts.next()?;
    let Some(namespace) = parts.next() else { return Some("public/default".into()) };
    parts.next()?;
    Some(format!("{}/{}", literal(tenant.strip_prefix('^').unwrap_or(tenant))?, literal(namespace)?))
}

/// The tenant or the namespace that a part of a pattern spells, with or without backslashes before its punctuation;
/// `None` if it spells none.
fn literal(part: &str) -> Option<String> {
    let mut name = String::new();
    let mut chars = part.chars();
    while let Some(char) = chars.next() {
        let char = if char == '\\' { chars.next().filter(|char| !char.is_alphanumeric())? } else { char };
        if !char.is_ascii_alphanumeric() && !"-=:._".contains(char) {
            return None;
        }
        name.push(char);
    }
    (!name.is_empty()).then_some(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;

    /// The names of `topics` that match `pattern`.
    fn matching<'a>(pattern: &str, topics: &[&'a str]) -> Vec<&'a str> {
        let pattern = TopicsPattern::new(pattern).unwrap();
        topics.iter().copied().filter(|topic| pattern.matches(topic)).collect()
    }

    /// Java `TopicsPatternTest.testNamespace`. A pattern without a namespace is of `public/default`, as Java's.
    #[test]
    fn a_pattern_starts_with_its_namespace() {
        for (pattern, namespace) in [
            ("tenant/namespace/topic-.*", "tenant/namespace"),
            ("persistent://tenant/namespace/topic-.*", "tenant/namespace"),
            ("persistent://my-tenant/my-namespace/prefix-.*-suffix", "my-tenant/my-namespace"),
            ("non-persistent://test-tenant/test-namespace/.*", "test-tenant/test-namespace"),
            ("^persistent://acme/sales/orders$", "acme/sales"),
            ("acme/sales/orders|acme/sales/returns", "acme/sales"),
            (".*", "public/default"),
            ("orders-.*", "public/default"),
        ] {
            assert_eq!(TopicsPattern::new(pattern).unwrap().namespace, namespace, "{pattern}");
        }
    }

    /// Java `TopicListTest.testRemoveTopicDomainScheme`, without `Pattern.quote`'s `\Q…\E`, which `regex-lite` doesn't
    /// take, and, only here, a domain before each alternative: Java's cuts the pattern off at the second.
    #[test]
    fn a_patterns_domain_counts_for_nothing() {
        for (pattern, text) in [
            ("persistent://public/default/tp", "public/default/tp"),
            ("non-persistent://public/default/tp", "public/default/tp"),
            ("public/default/tp", "public/default/tp"),
            ("^persistent://public/default/tp$", "^public/default/tp$"),
            ("^non-persistent://public/default/tp$", "^public/default/tp$"),
            ("persistent://acme/sales/a|persistent://acme/sales/b", "acme/sales/a|acme/sales/b"),
        ] {
            assert_eq!(TopicsPattern::new(pattern).unwrap().text, text, "{pattern}");
        }
    }

    /// Java `TopicListTest.testFilterTopics`, `PatternTopicsConsumerImplTest.testPatternQuote`, and
    /// `TopicsPatternFactoryTest`, `testCreateWithJdkPattern`, `testCreateWithJdkPatternContainingTopicDomainScheme`,
    /// `testCreateWithStringContainingTopicDomainScheme`, `testCreateWithAllTopicsPattern` and `testMatchAll`, and Go
    /// `TestFilterTopics`: a topic matches by its whole name, without its domain, nor the suffix of a partition.
    #[test]
    fn a_topic_matches_by_its_whole_name() {
        let [one, two] =
            ["persistent://my-property/my-ns/pattern-topic-1", "persistent://my-property/my-ns/pattern-topic-2"];
        let hello = ["persistent://my-property/my-ns/hello-3", "non-persistent://my-property/my-ns/hello-4"];
        let topics = [one, two, hello[0], hello[1]];
        assert_eq!(matching("persistent://my-property/my-ns/pattern-topic.*", &topics), [one, two]);
        assert_eq!(matching("persistent://my-property/my-ns/.*", &topics), topics);

        for pattern in ["tenant/namespace/test-topic-.*", "persistent://tenant/namespace/test-topic-.*"] {
            let topics = ["tenant/namespace/test-topic-1", "tenant/namespace/test-topic-abc"];
            assert_eq!(matching(pattern, &[topics[0], topics[1], "tenant/namespace/other-topic"]), topics);
        }
        let any = ["tenant/namespace/any-topic", "tenant/namespace/test-topic-1", ""];
        assert_eq!(matching(".*", &any), any);
        // Java's reads a pattern without a namespace so too: the names of `public/default` don't match without theirs.
        assert_eq!(matching("orders-.*", &["persistent://public/default/orders-1"]), [""; 0]);

        let partitions = [0, 1, 3].map(|index| format!("persistent://public/default/my-topic-partition-{index}"));
        let partitions = partitions.each_ref().map(String::as_str);
        assert_eq!(matching("public/default/.*", &partitions), partitions);
        let escaped = regex_lite::escape("persistent://public/default/my-topic");
        assert_eq!(matching(&escaped, &partitions), partitions);
        assert_eq!(matching(&format!("^{escaped}$"), &partitions), partitions);
        assert_eq!(matching("public/default/my-topic-partition-.*", &partitions), [""; 0]);
        let foo =
            ["persistent://public/foo/foo", "persistent://public/foo/foobar", "persistent://public/foo/foo-my-topic"];
        assert_eq!(matching("public/foo/foo.*", &foo), foo);
        let others = ["persistent://public/foo/fo-my-topic", "persistent://public/foo/my-topic"];
        assert_eq!(matching("public/foo/foo.*", &others), [""; 0]);
        // Each alternative is whole, though nothing but the pattern groups them.
        let either = "public/foo/foo|public/foo/bar";
        assert_eq!(
            matching(either, &[foo[0], foo[1], "persistent://public/foo/bar"]),
            [foo[0], "persistent://public/foo/bar"]
        );
    }

    /// No Java or Go test: a pattern can be the escaped name of a topic, whose tenant and namespace have punctuation
    /// too.
    #[test]
    fn a_pattern_can_be_the_escaped_name_of_a_topic() {
        for name in ["non-persistent://my-tenant/my.namespace/a+b", "persistent://my-tenant/my.namespace/a+b"] {
            let pattern = TopicsPattern::new(&regex_lite::escape(name)).unwrap();
            assert_eq!(pattern.namespace, "my-tenant/my.namespace");
            assert!(pattern.matches(name) && !pattern.matches(&name.replace("a+b", "aab")), "{pattern:?}");
        }
    }

    /// Java `TopicsPatternFactoryTest.testRE2JParsingFailure`, whose pattern looks ahead, and
    /// `TopicListTest.testRemoveTopicDomainScheme`'s unknown domain: a pattern that `regex-lite` doesn't parse, or that
    /// names no namespace of regular topics, is refused, and the error says why.
    #[test]
    fn refuses_a_pattern_that_it_cant_look_for() {
        for (pattern, why) in [
            ("", "can't be blank"),
            (" \n", "can't be blank"),
            ("xx://public/default/tp", "regular topics"),
            ("topic://acme/sales/.*", "regular topics"),
            ("tenant/namespace/(?!(test2|test3|other)-).+-topic(-.*)?", "look-around"),
            (r"acme/sales/(a|b)\1", "backreferences"),
            (r"acme/sales/\p{L}+", "Unicode"),
            (r"\Qacme/sales/orders\E", "escape"),
            ("acme/sales/[a-z&&[^b]]+", "class"),
            // Not even one that its anchors would complete.
            ("acme/sales/a)|(b", "doesn't parse"),
            ("acme/sales", "one tenant/namespace"),
            ("/sales/orders", "one tenant/namespace"),
            ("acme//orders", "one tenant/namespace"),
            (".*/sales/orders", "one tenant/namespace"),
            ("acme/(sales|billing)/orders", "one tenant/namespace"),
            (r"acme/sales\d/orders", "one tenant/namespace"),
        ] {
            let error = TopicsPattern::new(pattern).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{pattern}: {error}");
            assert!(error.to_string().contains(why), "{pattern}: {error}");
        }
    }
}
