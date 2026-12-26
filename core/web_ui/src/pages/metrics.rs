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

use std::collections::{BTreeMap, BTreeSet};

use dioxus::prelude::*;
use gloo_timers::future::TimeoutFuture;

use crate::api::ApiError;
use crate::charts::{
    Heatmap, HeatmapSpec, LineChart, LineChartSpec, LineColor, NamedLine, TimeRange, Zoom,
};
use crate::components::{
    Dropdown, ErrorView, Loading, MetricsPath, MetricsState, PageHeader, use_api, use_settings,
};
use crate::listener::{page_is_visible, use_page_shown};
use crate::metrics::exposition::{Family, Kind, SeriesKey};
use crate::metrics::history::{
    Chart, History, MAX_CHARTS, NodeKey, PollTime, SummedHistogram, Window,
};
use crate::metrics::poll::Poll;
use crate::settings::MIN_REFRESH_INTERVAL_MS;

/// Rows of the series table. A server has thousands of series, and the search
/// narrows them down.
const MAX_ROWS: usize = 200;
/// The charts the page opens with: whether shard 0 of each node keeps up, the
/// one shard that every node has, and whether the node has room for more
/// messages. An account that cannot read one goes without.
const DEFAULT_CHARTS: [(&str, &[(&str, &str)]); 2] = [
    ("pump_tick_lateness_seconds", &[("shard", "0")]),
    ("data_disk_free_bytes", &[]),
];

/// Charts of the server's metrics. It polls with the refresh tick, which
/// waits for the last poll to end, and only while the browser shows the page.
#[component]
pub fn Metrics() -> Element {
    let api = use_api();
    let settings = use_settings();
    let MetricsPath(metrics_path) = use_context();
    let MetricsState {
        mut history,
        mut latest,
        node: mut selected,
        mut window,
    } = use_context();
    let mut query = use_signal(String::new);
    let mut error = use_signal(|| None::<ApiError>);
    let mut zoom = use_signal(Zoom::default);

    // A hidden tab skips its polls. Back in view it makes up for a skipped one
    // at once, and leaves the timer alone when none was due meanwhile.
    let mut skipped = use_signal(|| false);
    // Bumped to poll ahead of the refresh tick.
    let mut early = use_signal(|| 0_u32);
    use_page_shown(move || {
        if *skipped.peek() {
            skipped.set(false);
            early += 1;
        }
    });

    let _polling = use_resource(move || async move {
        let client = api.client();
        let _early = early();
        let Some(path) = metrics_path() else {
            return;
        };
        if !page_is_visible() {
            skipped.set(true);
            return;
        }
        let interval = f64::from(settings.peek().refresh_interval.ms());
        let started = js_sys::Date::now();
        let answer = Poll::run(&client, &path).await;
        let time = PollTime {
            started,
            ended: js_sys::Date::now(),
            interval,
        };
        match answer {
            Ok(poll) => {
                history.write().record(time, &poll.scrapes);
                history.write().open_with(default_charts(&poll));
                latest.set(Some(poll));
                error.set(None);
            }
            Err(failed) => {
                history.write().record(time, &BTreeMap::new());
                error.set(Some(failed));
            }
        }
        // The first polls come fast, because the charts have nothing to draw
        // before them. The refresh tick waits while a client is alive.
        drop(client);
        if history.peek().is_warming_up() {
            TimeoutFuture::new(MIN_REFRESH_INTERVAL_MS).await;
            early += 1;
        }
    });

    if metrics_path.read().is_none() {
        return rsx! {
            PageHeader { title: "Metrics" }
            p { class: "muted", "Metrics are off on this server. The [http.metrics] section of its config turns them on." }
        };
    }

    let failed = error.read().clone();
    let content = match &*latest.read() {
        None if failed.is_none() => rsx! { Loading {} },
        None => rsx! {},
        Some(poll) => {
            let asked = poll.scrapes.len() + poll.failures.len();
            // A node that left the cluster cannot stay picked.
            let nodes: Vec<_> = poll
                .nodes
                .iter()
                .map(|node| (Some(NodeKey::Replica(node.replica_id)), node.name.clone()))
                .collect();
            let node =
                selected().filter(|picked| nodes.iter().any(|(key, _)| *key == Some(*picked)));
            let range = history.read().range(window());
            let found = poll.search(&query.read(), node);
            let total = found.len();
            let rows: Vec<SeriesKey> = found.into_iter().take(MAX_ROWS).cloned().collect();
            let full = history.read().is_full();
            let charts = history.read().charts().to_vec();
            rsx! {
                div { class: "metrics-bar",
                    if poll.is_unnamed() {
                        span { class: "muted", "One node, which this server cannot name. Behind a load balancer it can change between polls." }
                    } else {
                        Dropdown {
                            aria_label: "Node",
                            options: std::iter::once((None, "Overall".to_owned()))
                                .chain(nodes)
                                .collect::<Vec<_>>(),
                            selected: Some(node),
                            on_select: move |picked| selected.set(picked),
                        }
                    }
                    Dropdown {
                        aria_label: "Time range",
                        options: Window::ALL.map(|option| (option, option.label().to_owned())).to_vec(),
                        selected: window(),
                        on_select: move |picked| {
                            window.set(picked);
                            zoom.set(Zoom::default());
                        },
                    }
                    if range.is_some_and(|range| zoom().is_active(range)) {
                        button {
                            r#type: "button",
                            class: "secondary",
                            onclick: move |_| zoom.set(Zoom::default()),
                            "Reset zoom"
                        }
                    }
                    if poll.nodes.len() > 1 && !poll.is_unnamed() {
                        span { class: "muted", "{poll.scrapes.len()} of {asked} voting nodes answered" }
                    }
                }
                if !poll.failures.is_empty() {
                    ul { class: "node-failures",
                        for (name, reason) in poll.failures.iter() {
                            li { key: "{name}", "{name}: {reason}" }
                        }
                    }
                }
                if let Some(range) = range {
                    div { class: "charts",
                        for chart in charts {
                            SeriesChart {
                                key: "{chart.key}",
                                history,
                                range,
                                zoom,
                                names: history
                                    .read()
                                    .nodes(&chart.key)
                                    .into_iter()
                                    .filter(|key| node.is_none_or(|node| node == *key))
                                    .map(|key| (key, poll.node_name(key)))
                                    .collect::<BTreeMap<_, _>>(),
                                chart,
                            }
                        }
                    }
                }
                div { class: "metrics-bar",
                    input {
                        class: "search",
                        r#type: "search",
                        placeholder: "Search by name or label, such as wal shard=0",
                        aria_label: "Search series",
                        value: query,
                        oninput: move |event| query.set(event.value()),
                    }
                    span { class: "muted", "{rows.len()} of {total} series, up to {MAX_CHARTS} charts" }
                }
                table {
                    thead {
                        tr {
                            th { "Series" }
                            th { "Type" }
                            th { class: "num", "Value" }
                            th {}
                        }
                    }
                    tbody {
                        for key in rows {
                            SeriesRow {
                                key: "{key}",
                                value: poll.value(&key, node),
                                charted: history.read().has_chart(&key),
                                full,
                                chart: chart_of(poll, key),
                                on_add: move |chart| history.write().add(chart),
                                on_remove: move |key| history.write().remove(&key),
                            }
                        }
                    }
                }
            }
        }
    };

    rsx! {
        PageHeader { title: "Metrics" }
        match failed {
            Some(ApiError::NotFound) => rsx! {
                div { class: "error-box", "The server does not serve metrics at the configured path." }
            },
            Some(failed) => rsx! { ErrorView { error: failed } },
            None => rsx! {},
        }
        {content}
    }
}

fn default_charts(poll: &Poll) -> Vec<Chart> {
    DEFAULT_CHARTS
        .iter()
        .map(|(name, labels)| SeriesKey {
            name: (*name).to_owned(),
            labels: labels
                .iter()
                .map(|(label, value)| ((*label).to_owned(), (*value).to_owned()))
                .collect(),
        })
        .filter(|key| poll.serves(key))
        .map(|key| chart_of(poll, key))
        .collect()
}

fn chart_of(poll: &Poll, key: SeriesKey) -> Chart {
    let family = poll.family(&key.name).cloned().unwrap_or_else(|| Family {
        kind: Kind::Other,
        help: String::new(),
    });
    Chart { key, family }
}

#[component]
fn SeriesRow(
    chart: Chart,
    value: String,
    charted: bool,
    /// No room for another chart.
    full: bool,
    on_add: EventHandler<Chart>,
    on_remove: EventHandler<SeriesKey>,
) -> Element {
    let label = chart.key.to_string();
    let kind = chart.family.kind.as_str();
    let help = chart.family.help.clone();

    rsx! {
        tr {
            td { class: "series",
                div { class: "mono", "{label}" }
                div { class: "muted", "{help}" }
            }
            td { "{kind}" }
            td { class: "num", "{value}" }
            td {
                button {
                    class: "secondary small",
                    aria_label: if charted { "Remove the chart of {label}" } else { "Chart {label}" },
                    disabled: full && !charted,
                    onclick: move |_| {
                        if charted {
                            on_remove.call(chart.key.clone());
                        } else {
                            on_add.call(chart.clone());
                        }
                    },
                    if charted { "Remove" } else { "Chart" }
                }
            }
        }
    }
}

/// The chart of one series over the nodes in `names`.
#[component]
fn SeriesChart(
    chart: Chart,
    history: Signal<History>,
    range: TimeRange,
    zoom: Signal<Zoom>,
    names: BTreeMap<NodeKey, String>,
) -> Element {
    let title = chart.key.to_string();
    let summary = chart_summary(chart.family.kind, names.len());
    let mut label = format!("{title}. {summary}");
    let mut partial = None;
    let unit = chart.key.unit();
    let plot = if chart.family.kind == Kind::Histogram {
        let nodes = names.keys().copied().collect();
        let SummedHistogram {
            upper_bounds,
            columns,
            left_out,
        } = history.read().heatmap(&chart.key, &nodes);
        partial = partial_sum(&names, &left_out);
        if let Some(partial) = &partial {
            label = format!("{label}. {partial}");
        }
        let spec = HeatmapSpec {
            label,
            range,
            unit,
            upper_bounds,
            columns,
        };
        rsx! { Heatmap { spec, zoom } }
    } else {
        let is_rate = chart.family.kind == Kind::Counter;
        let spec = LineChartSpec {
            label,
            range,
            unit,
            suffix: if is_rate { "/s" } else { "" },
            lines: chart_lines(&history.read(), &chart, &names),
        };
        rsx! { LineChart { spec, zoom } }
    };
    let key = chart.key;

    rsx! {
        section { class: "chart",
            div { class: "chart-title",
                span { class: "mono", "{title}" }
                button {
                    class: "secondary small",
                    aria_label: "Remove the chart of {title}",
                    onclick: move |_| history.write().remove(&key),
                    "Remove"
                }
            }
            p { class: "muted", "{summary}" }
            if let Some(partial) = partial {
                p { class: "chart-partial", "{partial}" }
            }
            {plot}
        }
    }
}

const fn chart_summary(kind: Kind, nodes: usize) -> &'static str {
    match (kind, nodes > 1) {
        (Kind::Counter, true) => "Rate per second. Overall adds up the nodes that answer.",
        (Kind::Counter, false) => "Rate per second",
        (Kind::Histogram, true) => "Observations per range and poll, summed over nodes",
        (Kind::Histogram, false) => "Observations per range and poll",
        (Kind::Gauge | Kind::Other, true) => "Value of each node",
        (Kind::Gauge | Kind::Other, false) => "Value",
    }
}

/// What a combined histogram does not show, `None` when it has every node.
fn partial_sum(names: &BTreeMap<NodeKey, String>, left_out: &BTreeSet<NodeKey>) -> Option<String> {
    if left_out.is_empty() {
        return None;
    }
    let left_out: Vec<_> = left_out
        .iter()
        .filter_map(|node| names.get(node))
        .map(String::as_str)
        .collect();
    Some(format!(
        "Partial data: the sum leaves out {}, because the histogram ranges differ between nodes. Pick a node to see it alone.",
        left_out.join(", ")
    ))
}

/// One line per node. A counter of several nodes also gets their sum, which a
/// gauge does not, because many gauges describe data that every node holds.
fn chart_lines(
    history: &History,
    chart: &Chart,
    names: &BTreeMap<NodeKey, String>,
) -> Vec<NamedLine> {
    let key = &chart.key;
    let is_counter = chart.family.kind == Kind::Counter;
    let overall = (is_counter && names.len() > 1).then(|| NamedLine {
        name: "Overall".to_owned(),
        color: LineColor::Total,
        line: history.rate(key, &names.keys().copied().collect()),
    });
    let nodes = names.iter().map(|(node, name)| NamedLine {
        name: name.clone(),
        color: LineColor::Member(match node {
            NodeKey::Replica(id) => *id,
            NodeKey::Unnamed => 0,
        }),
        line: if is_counter {
            history.rate(key, &BTreeSet::from([*node]))
        } else {
            history.values(key, *node)
        },
    });
    overall.into_iter().chain(nodes).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::metrics::exposition::Exposition;
    use crate::metrics::history::Scrape;

    fn scrape(at_ms: f64, text: &str) -> Scrape {
        Scrape {
            at_ms,
            exposition: Exposition::parse(text).unwrap(),
        }
    }

    /// The last value of each line, after two polls, 2 seconds apart, of nodes
    /// that count at 1 and 3 per second.
    fn lines(kind: Kind, shown: &[u8]) -> Vec<(String, LineColor, Option<f64>)> {
        let chart = Chart {
            key: SeriesKey {
                name: "polls".to_owned(),
                labels: Vec::new(),
            },
            family: Family {
                kind,
                help: String::new(),
            },
        };
        let mut history = History::default();
        for (at_ms, first, second) in [(0.0, 0, 0), (2_000.0, 2, 6)] {
            let gauge = |value: i32| format!("# TYPE polls gauge\npolls {value}\n# EOF\n");
            let scrapes = BTreeMap::from([
                (NodeKey::Replica(0), scrape(at_ms, &gauge(first))),
                (NodeKey::Replica(1), scrape(at_ms, &gauge(second))),
            ]);
            let time = PollTime {
                started: at_ms,
                ended: at_ms,
                interval: 2_000.0,
            };
            history.record(time, &scrapes);
        }
        let names = shown
            .iter()
            .map(|id| (NodeKey::Replica(*id), format!("iggy-{id}")))
            .collect();
        chart_lines(&history, &chart, &names)
            .into_iter()
            .map(|named| {
                let last = named.line.last().and_then(|(_, value)| *value);
                (named.name, named.color, last)
            })
            .collect()
    }

    #[test]
    fn given_counter_of_two_nodes_when_charting_should_draw_the_sum_and_each_node() {
        assert_eq!(
            lines(Kind::Counter, &[0, 1]),
            [
                ("Overall".to_owned(), LineColor::Total, Some(4.0)),
                ("iggy-0".to_owned(), LineColor::Member(0), Some(1.0)),
                ("iggy-1".to_owned(), LineColor::Member(1), Some(3.0)),
            ]
        );
    }

    #[test]
    fn given_one_node_or_a_gauge_when_charting_should_not_draw_a_sum() {
        assert_eq!(
            lines(Kind::Counter, &[1]),
            [("iggy-1".to_owned(), LineColor::Member(1), Some(3.0))]
        );
        assert_eq!(
            lines(Kind::Gauge, &[0, 1]),
            [
                ("iggy-0".to_owned(), LineColor::Member(0), Some(2.0)),
                ("iggy-1".to_owned(), LineColor::Member(1), Some(6.0)),
            ]
        );
    }

    #[test]
    fn given_nodes_left_out_of_a_histogram_when_describing_should_name_them() {
        let names =
            BTreeMap::from([0, 1, 2].map(|id| (NodeKey::Replica(id), format!("iggy-{id}"))));
        assert_eq!(partial_sum(&names, &BTreeSet::new()), None);
        let left_out = BTreeSet::from([NodeKey::Replica(1), NodeKey::Replica(2)]);
        let partial = partial_sum(&names, &left_out).unwrap();
        assert!(partial.contains("leaves out iggy-1, iggy-2,"), "{partial}");
    }

    #[test]
    fn given_account_without_disk_series_when_opening_should_chart_only_what_it_reads() {
        let names = |text| -> Vec<String> {
            let poll = Poll {
                scrapes: BTreeMap::from([(NodeKey::Replica(0), scrape(0.0, text))]),
                ..Poll::default()
            };
            default_charts(&poll)
                .into_iter()
                .map(|chart| chart.key.name)
                .collect()
        };
        assert_eq!(names("# EOF\n"), [""; 0]);
        assert_eq!(
            names("# TYPE data_disk_free_bytes gauge\ndata_disk_free_bytes 9\n# EOF\n"),
            ["data_disk_free_bytes"]
        );
    }
}
