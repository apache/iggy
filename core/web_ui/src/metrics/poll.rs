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

//! One poll: what every node of the cluster answers at about the same time.

use std::collections::{BTreeMap, BTreeSet};

use crate::api::{ApiClient, ApiError};
use crate::charts::Unit;
use crate::models::ClusterNode;

use super::exposition::{Exposition, ExpositionError, Family, Kind, Reading, SeriesKey};
use super::history::{NodeKey, Scrape};

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Poll {
    pub nodes: Vec<ClusterNode>,
    pub scrapes: BTreeMap<NodeKey, Scrape>,
    /// The nodes that did not answer, by name, and why.
    pub failures: Vec<(String, String)>,
}

impl Poll {
    /// Asks every node, one after the other, so the page never has two
    /// requests open. Which node the user looks at does not matter here:
    /// asking only that one would leave gaps in the others. The cluster lists
    /// its voting nodes to every account, and learners only to those that manage
    /// it, so a learner is not among them.
    ///
    /// # Errors
    ///
    /// [`ApiError::NotFound`] when the server does not serve metrics. A node
    /// that fails alone is in [`Self::failures`] instead.
    pub async fn run(client: &ApiClient, path: &str) -> Result<Self, ApiError> {
        let mut poll = Self {
            nodes: client.cluster_metadata().await?.nodes,
            ..Self::default()
        };
        let mut unknown_route = true;
        for node in &poll.nodes {
            let answer = client.node_metrics(node.replica_id).await;
            unknown_route &= answer == Err(ApiError::NotFound);
            let failure = match answer.map(|text| scrape(&text)) {
                Ok(Ok(scrape)) => {
                    let key = NodeKey::Replica(node.replica_id);
                    let _: Option<Scrape> = poll.scrapes.insert(key, scrape);
                    continue;
                }
                Ok(Err(error)) => error.to_string(),
                Err(ApiError::Unauthorized) => return Err(ApiError::Unauthorized),
                Err(ApiError::NotFound) => "no metrics for this node".to_owned(),
                Err(error) => error.to_string(),
            };
            poll.failures.push((node.name.clone(), failure));
        }
        // Every node answered 404: a server from before the route that names a
        // node, or one with metrics off, which its scrape path then tells.
        if unknown_route {
            let text = client.metrics(path).await?;
            let scrape = scrape(&text).map_err(|error| ApiError::Decode(error.to_string()))?;
            poll.failures.clear();
            poll.scrapes = BTreeMap::from([(NodeKey::Unnamed, scrape)]);
        }
        Ok(poll)
    }

    pub fn node_name(&self, node: NodeKey) -> String {
        match node {
            NodeKey::Unnamed => "unknown node".to_owned(),
            NodeKey::Replica(id) => self
                .nodes
                .iter()
                .find(|member| member.replica_id == id)
                .map_or_else(|| format!("node {id}"), |member| member.name.clone()),
        }
    }

    pub fn is_unnamed(&self) -> bool {
        self.scrapes.contains_key(&NodeKey::Unnamed)
    }

    pub fn family(&self, name: &str) -> Option<&Family> {
        self.scrapes
            .values()
            .find_map(|scrape| scrape.exposition.families.get(name))
    }

    pub fn serves(&self, key: &SeriesKey) -> bool {
        self.scrapes
            .values()
            .any(|scrape| scrape.exposition.series.contains_key(key))
    }

    /// The series that match `query`, of `node` or of every node without one.
    pub fn search(&self, query: &str, node: Option<NodeKey>) -> BTreeSet<&SeriesKey> {
        let query = query.to_lowercase();
        let words: Vec<_> = query.split_whitespace().map(str::to_owned).collect();
        self.of(node)
            .flat_map(|exposition| exposition.series.keys().map(move |key| (exposition, key)))
            .filter(|(exposition, key)| {
                let family = exposition.families.get(&key.name);
                key.matches(&words, family.map_or(Kind::Other, |family| family.kind))
            })
            .map(|(_, key)| key)
            .collect()
    }

    /// The value of `key` now. Counters and observations add up over nodes.
    /// A gauge does not, because many of them describe replicated data that
    /// every node holds, so it shows the range.
    pub fn value(&self, key: &SeriesKey, node: Option<NodeKey>) -> String {
        let unit = key.unit();
        let kind = self
            .family(&key.name)
            .map_or(Kind::Other, |family| family.kind);
        let mut numbers = Vec::new();
        let mut observations = 0.0;
        for exposition in self.of(node) {
            match exposition.series.get(key) {
                Some(Reading::Number(value)) => numbers.push(*value),
                Some(Reading::Buckets(buckets)) => observations += buckets.count,
                None => {}
            }
        }
        match kind {
            Kind::Histogram => format!("{} observations", Unit::Plain.text(observations)),
            Kind::Counter => unit.text(numbers.iter().sum()),
            Kind::Gauge | Kind::Other => {
                let lowest = numbers.iter().copied().fold(f64::INFINITY, f64::min);
                let highest = numbers.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                if lowest < highest {
                    format!("{} to {}", unit.text(lowest), unit.text(highest))
                } else {
                    unit.text(highest)
                }
            }
        }
    }

    fn of(&self, node: Option<NodeKey>) -> impl Iterator<Item = &Exposition> {
        self.scrapes
            .iter()
            .filter(move |(key, _)| node.is_none_or(|node| node == **key))
            .map(|(_, scrape)| &scrape.exposition)
    }
}

fn scrape(text: &str) -> Result<Scrape, ExpositionError> {
    Ok(Scrape {
        at_ms: js_sys::Date::now(),
        exposition: Exposition::parse(text)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXPOSITION: &str = "# TYPE streams gauge\nstreams 3\n\
        # TYPE polls counter\npolls_total{shard=\"0\"} 5\n# EOF\n";
    const FIRST: Option<NodeKey> = Some(NodeKey::Replica(0));

    fn two_nodes(second: &str) -> Poll {
        let scrape = |text: &str| Scrape {
            at_ms: 0.0,
            exposition: Exposition::parse(text).unwrap(),
        };
        Poll {
            nodes: vec![ClusterNode {
                replica_id: 0,
                name: "iggy-0".to_owned(),
            }],
            scrapes: BTreeMap::from([
                (NodeKey::Replica(0), scrape(EXPOSITION)),
                (NodeKey::Replica(1), scrape(second)),
            ]),
            failures: Vec::new(),
        }
    }

    fn value(poll: &Poll, query: &str, node: Option<NodeKey>) -> String {
        let found = poll.search(query, node);
        assert_eq!(found.len(), 1, "{query}");
        poll.value(found.first().unwrap(), node)
    }

    #[test]
    fn given_two_nodes_when_showing_values_should_add_counters_but_not_gauges() {
        let same = two_nodes(EXPOSITION);
        assert_eq!(value(&same, "streams", None), "3");
        assert_eq!(value(&same, "polls shard=0", None), "10");
        assert_eq!(value(&same, "POLLS_total", None), "10");
        assert_eq!(same.search("  ", None).len(), 2);
        let lagging = two_nodes("# TYPE streams gauge\nstreams 2\n# EOF\n");
        assert_eq!(value(&lagging, "streams", None), "2 to 3");
    }

    #[test]
    fn given_picked_node_when_showing_values_should_leave_the_others_out() {
        let poll = two_nodes("# TYPE streams gauge\nstreams 2\nother 1\n# EOF\n");
        assert_eq!(value(&poll, "streams", FIRST), "3");
        assert_eq!(value(&poll, "polls", FIRST), "5");
        assert_eq!(poll.search("other", FIRST).len(), 0);
        assert_eq!(poll.search("other", None).len(), 1);
    }

    #[test]
    fn given_node_missing_from_the_roster_when_naming_should_use_its_id() {
        let poll = two_nodes(EXPOSITION);
        assert_eq!(poll.node_name(NodeKey::Replica(0)), "iggy-0");
        assert_eq!(poll.node_name(NodeKey::Replica(1)), "node 1");
    }
}
