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

//! The last minutes of every series, so a chart has data when it opens, and
//! what the charts draw from them: gauges as they read, counters as rates and
//! histograms as counts per bucket.
//!
//! A server has thousands of series. Each one is a column of numbers aligned
//! to the polls, so its name and labels are stored once and a reading costs
//! 8 bytes.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::charts::{HeatColumn, Line, TimeRange};

use super::exposition::{Exposition, Family, Reading, SeriesKey};

pub const MAX_CHARTS: usize = 8;
/// The longest [`Window`].
const RETENTION_MS: f64 = 5.0 * MS_PER_MINUTE;
/// Bounds the numbers in the history, 32 MiB of them. The columns can reserve
/// up to twice that while they grow. A cluster with so many topics that five
/// minutes do not fit keeps fewer polls.
const MAX_READINGS: usize = 4 * 1024 * 1024;
/// Two polls make a rate, whatever the refresh interval.
const MIN_ROUNDS: usize = 2;
/// Two rates make a line.
const LINE_ROUNDS: usize = 3;

const MS_PER_SECOND: f64 = 1_000.0;
const MS_PER_MINUTE: f64 = 60.0 * MS_PER_SECOND;
/// Polls closer than this give no rate, because a few requests more or less
/// would look like a spike. It is below the shortest refresh interval, so only
/// a poll that the user asked for comes this soon.
const MIN_RATE_INTERVAL_MS: f64 = 400.0;
/// How many refresh intervals can pass between the end of a poll and the start
/// of the next one before a poll was missed. Timers are late by less.
const MAX_IDLE_INTERVALS: f64 = 1.5;

/// How much of the history the charts show.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Window {
    #[default]
    FiveMinutes,
    OneMinute,
    HalfMinute,
}

impl Window {
    pub const ALL: [Self; 3] = [Self::FiveMinutes, Self::OneMinute, Self::HalfMinute];

    pub const fn label(self) -> &'static str {
        match self {
            Self::FiveMinutes => "Last 5 minutes",
            Self::OneMinute => "Last minute",
            Self::HalfMinute => "Last 30 seconds",
        }
    }

    const fn length_ms(self) -> f64 {
        match self {
            Self::FiveMinutes => RETENTION_MS,
            Self::OneMinute => MS_PER_MINUTE,
            Self::HalfMinute => MS_PER_MINUTE / 2.0,
        }
    }
}

/// Whose numbers a reading is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum NodeKey {
    Replica(u8),
    /// The node that answered, on a server that cannot name it.
    Unnamed,
}

/// What one node answered to a poll, and when. The nodes of a poll answer one
/// after the other.
#[derive(Debug, Clone, PartialEq)]
pub struct Scrape {
    pub at_ms: f64,
    pub exposition: Exposition,
}

/// When a poll ran, in milliseconds, the times since the epoch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PollTime {
    pub started: f64,
    pub ended: f64,
    /// The refresh interval.
    pub interval: f64,
}

/// A charted series. It keeps its family, so its chart stays when a poll
/// fails and no scrape names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chart {
    pub key: SeriesKey,
    pub family: Family,
}

/// A histogram over time, summed over nodes.
#[derive(Debug, Clone, PartialEq)]
pub struct SummedHistogram {
    pub upper_bounds: Vec<f64>,
    pub columns: Vec<HeatColumn>,
    /// The nodes that are not in the sum, because their buckets differ.
    pub left_out: BTreeSet<NodeKey>,
}

/// One poll of the nodes.
#[derive(Debug, Clone, PartialEq)]
struct Round {
    at_ms: f64,
    /// The refresh interval it ran at.
    interval_ms: f64,
    /// Whether polls are missing between the one before and this one, because
    /// the tab was hidden or the computer slept.
    resumed: bool,
    answered_ms: BTreeMap<NodeKey, f64>,
    readings: usize,
}

/// The readings of one series on one node, one row per round from `first` on.
/// A number is a row of one, a histogram a row of its cumulative buckets. A
/// round without a reading is a row of NaN.
#[derive(Debug, Clone, PartialEq)]
struct Track {
    first: usize,
    /// Empty for a number.
    upper_bounds: Vec<f64>,
    cells: VecDeque<f64>,
}

impl Track {
    fn new(first: usize, reading: &Reading) -> Self {
        Self {
            first,
            upper_bounds: match reading {
                Reading::Number(_) => Vec::new(),
                Reading::Buckets(buckets) => buckets.upper_bounds.clone(),
            },
            cells: VecDeque::new(),
        }
    }

    fn width(&self) -> usize {
        self.upper_bounds.len().max(1)
    }

    /// Whether `reading` has the same buckets, or is a number like the others.
    /// Another build of the server can change them.
    fn fits(&self, reading: &Reading) -> bool {
        match reading {
            Reading::Number(_) => self.upper_bounds.is_empty(),
            Reading::Buckets(buckets) => {
                !buckets.upper_bounds.is_empty() && self.upper_bounds == buckets.upper_bounds
            }
        }
    }

    /// Returns how many numbers it added, with those that stand for rounds
    /// without a reading.
    fn push(&mut self, round: usize, reading: &Reading) -> usize {
        let before = self.cells.len();
        let missed = (round - self.first) * self.width() - self.cells.len();
        self.cells.extend(std::iter::repeat_n(f64::NAN, missed));
        match reading {
            Reading::Number(value) => self.cells.push_back(*value),
            Reading::Buckets(buckets) => self.cells.extend(&buckets.cumulative),
        }
        self.cells.len() - before
    }

    /// Drops the rows before `oldest`. `false` when none is left.
    fn trim(&mut self, oldest: usize) -> bool {
        if let Some(gone) = oldest.checked_sub(self.first) {
            let cells = (gone * self.width()).min(self.cells.len());
            drop(self.cells.drain(..cells));
            self.first = oldest;
        }
        !self.cells.is_empty()
    }

    /// The row of `round`, `None` without a finite reading.
    fn row(&self, round: usize) -> Option<impl Iterator<Item = f64> + '_> {
        let start = round.checked_sub(self.first)? * self.width();
        let first = self.cells.get(start)?;
        first
            .is_finite()
            .then(|| self.cells.range(start..start + self.width()).copied())
    }

    /// The reading of `round` when it is a number.
    fn number(&self, round: usize) -> Option<f64> {
        self.upper_bounds.is_empty().then_some(())?;
        self.row(round)?.next()
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct History {
    charts: Vec<Chart>,
    /// Whether the page added the charts that it opens with.
    opened: bool,
    rounds: VecDeque<Round>,
    /// How many polls ran since the start or the last gap. Not read off
    /// `rounds`, because the readings budget can leave fewer of them.
    unbroken: usize,
    /// The number of the oldest round, counted from the first one ever.
    oldest: usize,
    tracks: BTreeMap<SeriesKey, BTreeMap<NodeKey, Track>>,
}

impl History {
    pub fn charts(&self) -> &[Chart] {
        &self.charts
    }

    pub fn has_chart(&self, key: &SeriesKey) -> bool {
        self.charts.iter().any(|chart| chart.key == *key)
    }

    pub const fn is_full(&self) -> bool {
        self.charts.len() >= MAX_CHARTS
    }

    /// Adds the charts that the page opens with. Only once, so one that the
    /// user removes stays away, but not before there are any, because a poll
    /// that no node answered has none.
    pub fn open_with(&mut self, charts: Vec<Chart>) {
        if self.opened || charts.is_empty() {
            return;
        }
        self.opened = true;
        for chart in charts {
            self.add(chart);
        }
    }

    pub fn add(&mut self, chart: Chart) {
        if !self.is_full() && !self.has_chart(&chart.key) {
            self.charts.push(chart);
        }
    }

    pub fn remove(&mut self, key: &SeriesKey) {
        self.charts.retain(|chart| chart.key != *key);
    }

    /// A gap is a poll that did not run or that a node did not answer. Hiding
    /// the tab is none by itself, because it can come and go between two polls.
    pub fn record(&mut self, time: PollTime, scrapes: &BTreeMap<NodeKey, Scrape>) {
        // The clock of the computer can step back. The order of the rounds is
        // then gone, and all that reads them by time relies on it.
        if self
            .rounds
            .back()
            .is_some_and(|last| time.ended < last.at_ms)
        {
            self.rounds.clear();
            self.tracks.clear();
            self.unbroken = 0;
        }
        // The longer interval, because a change of the setting is not a gap.
        let resumed = self.rounds.back().is_some_and(|last| {
            let idle_ms = time.started - last.at_ms;
            idle_ms > MAX_IDLE_INTERVALS * last.interval_ms.max(time.interval)
        });
        self.unbroken = if resumed { 1 } else { self.unbroken + 1 };
        let number = self.oldest + self.rounds.len();
        let mut readings = 0;
        for (node, scrape) in scrapes {
            for (key, reading) in &scrape.exposition.series {
                readings += self.push(number, *node, key, reading);
            }
        }
        self.rounds.push_back(Round {
            at_ms: time.ended,
            interval_ms: time.interval,
            resumed,
            answered_ms: scrapes
                .iter()
                .map(|(node, scrape)| (*node, scrape.at_ms))
                .collect(),
            readings,
        });
        self.trim(time.ended - RETENTION_MS, MAX_READINGS);
    }

    /// Whether the polls since the start, or since the last gap, are still too
    /// few for a line, so the next one is worth taking early.
    pub const fn is_warming_up(&self) -> bool {
        self.unbroken < LINE_ROUNDS
    }

    /// Returns how many numbers it stored.
    fn push(&mut self, round: usize, node: NodeKey, key: &SeriesKey, reading: &Reading) -> usize {
        // The key is only cloned for a series that is new.
        let nodes = match self.tracks.get_mut(key) {
            Some(nodes) => nodes,
            None => self.tracks.entry(key.clone()).or_default(),
        };
        let track = nodes
            .entry(node)
            .or_insert_with(|| Track::new(round, reading));
        if !track.fits(reading) {
            *track = Track::new(round, reading);
        }
        track.push(round, reading)
    }

    /// Drops the rounds that no window shows, and the oldest ones over
    /// `budget`. The round just before the window stays, because the first
    /// rate in it needs a reading to start from.
    fn trim(&mut self, from_ms: f64, budget: usize) {
        let mut readings: usize = self.rounds.iter().map(|round| round.readings).sum();
        while self.rounds.len() > MIN_ROUNDS
            && (readings > budget || self.rounds.get(1).is_some_and(|next| next.at_ms <= from_ms))
        {
            if let Some(gone) = self.rounds.pop_front() {
                readings -= gone.readings;
                self.oldest += 1;
            }
        }
        let oldest = self.oldest;
        self.tracks.retain(|_, nodes| {
            nodes.retain(|_, track| track.trim(oldest));
            !nodes.is_empty()
        });
    }

    /// The time axis of `window`: up to its length, less while the history is
    /// shorter, and at least from one poll to the next.
    pub fn range(&self, window: Window) -> Option<TimeRange> {
        let to = self.rounds.back()?.at_ms;
        let first = self.rounds.front()?.at_ms;
        let before = self
            .rounds
            .iter()
            .nth_back(1)
            .map_or(to, |round| round.at_ms);
        Some(TimeRange {
            from: (to - window.length_ms()).max(first).min(before),
            to,
        })
    }

    /// Every node with a reading of `key`.
    pub fn nodes(&self, key: &SeriesKey) -> BTreeSet<NodeKey> {
        self.tracks
            .get(key)
            .map_or_default(|nodes| nodes.keys().copied().collect())
    }

    /// A gauge of one node as it read.
    pub fn values(&self, key: &SeriesKey, node: NodeKey) -> Line {
        let track = self.tracks.get(key).and_then(|nodes| nodes.get(&node));
        let mut line = Line::with_capacity(self.rounds.len());
        for (number, round) in self.numbered() {
            if round.resumed {
                line.push((round.at_ms, None));
            }
            line.push((round.at_ms, track.and_then(|track| track.number(number))));
        }
        line
    }

    /// The rate of a counter per second, summed over `nodes`. Each node's rate
    /// comes from its own two readings, so a restart of one node does not
    /// touch the rate of another. The line breaks where the set of nodes that
    /// it sums changes, because the step there is not a change of the rate.
    pub fn rate(&self, key: &SeriesKey, nodes: &BTreeSet<NodeKey>) -> Line {
        let tracks = self.tracks_of(key, nodes);
        let mut line = Line::new();
        let mut summed: Option<BTreeSet<NodeKey>> = None;
        for ((earlier_number, before), (later_number, after)) in self.steps() {
            if after.at_ms - before.at_ms < MIN_RATE_INTERVAL_MS {
                continue;
            }
            let rates: BTreeMap<NodeKey, f64> = tracks
                .iter()
                .filter(|_| !after.resumed)
                .filter_map(|(node, track)| {
                    let earlier = track.number(earlier_number)?;
                    let later = track.number(later_number)?;
                    // The nodes answer one after the other, so a slow one can
                    // bring two answers of the next one close together.
                    let interval_ms =
                        after.answered_ms.get(node)? - before.answered_ms.get(node)?;
                    (interval_ms >= MIN_RATE_INTERVAL_MS).then(|| {
                        let seconds = interval_ms / MS_PER_SECOND;
                        (*node, increase(earlier, later) / seconds)
                    })
                })
                .collect();
            if rates.is_empty() {
                line.push((after.at_ms, None));
                summed = None;
                continue;
            }
            let answered: BTreeSet<NodeKey> = rates.keys().copied().collect();
            if summed.as_ref().is_some_and(|last| *last != answered) {
                line.push((after.at_ms, None));
            }
            summed = Some(answered);
            line.push((after.at_ms, Some(rates.values().sum())));
        }
        line
    }

    /// The counts of a histogram per bucket and poll, summed over `nodes`.
    /// Nodes of two builds can have other buckets, which do not add up, so
    /// only those with the buckets of the first node are in the sum.
    pub fn heatmap(&self, key: &SeriesKey, nodes: &BTreeSet<NodeKey>) -> SummedHistogram {
        let tracks = self.tracks_of(key, nodes);
        let upper_bounds = tracks
            .first()
            .map_or_default(|(_, track)| track.upper_bounds.clone());
        let (summed, others): (Vec<_>, Vec<_>) = tracks
            .into_iter()
            .partition(|(_, track)| track.upper_bounds == upper_bounds);
        let mut columns = Vec::new();
        for ((earlier_number, before), (later_number, after)) in self.steps() {
            if after.resumed {
                continue;
            }
            let mut counts: Option<Vec<f64>> = None;
            for (_, track) in &summed {
                let (Some(earlier), Some(later)) =
                    (track.row(earlier_number), track.row(later_number))
                else {
                    continue;
                };
                let arrived = arrivals(&earlier.collect::<Vec<_>>(), &later.collect::<Vec<_>>());
                match &mut counts {
                    Some(counts) => {
                        for (total, count) in counts.iter_mut().zip(arrived) {
                            *total += count;
                        }
                    }
                    None => counts = Some(arrived),
                }
            }
            columns.extend(counts.map(|counts| HeatColumn {
                range: TimeRange {
                    from: before.at_ms,
                    to: after.at_ms,
                },
                counts,
            }));
        }
        SummedHistogram {
            upper_bounds,
            columns,
            left_out: others.into_iter().map(|(node, _)| node).collect(),
        }
    }

    fn numbered(&self) -> impl Iterator<Item = (usize, &Round)> {
        (self.oldest..).zip(&self.rounds)
    }

    fn steps(&self) -> impl Iterator<Item = ((usize, &Round), (usize, &Round))> {
        self.numbered().zip(self.numbered().skip(1))
    }

    fn tracks_of(&self, key: &SeriesKey, nodes: &BTreeSet<NodeKey>) -> Vec<(NodeKey, &Track)> {
        self.tracks
            .get(key)
            .into_iter()
            .flatten()
            .filter(|(node, _)| nodes.contains(node))
            .map(|(node, track)| (*node, track))
            .collect()
    }
}

/// A counter only falls when its process restarted, and then it counted up
/// from zero to what it reads now.
fn increase(earlier: f64, later: f64) -> f64 {
    if later < earlier {
        later
    } else {
        later - earlier
    }
}

/// The observations per bucket between two cumulative readings. A bucket that
/// fell means a restart, after which every bucket counts from zero.
fn arrivals(earlier: &[f64], later: &[f64]) -> Vec<f64> {
    let restarted = earlier
        .iter()
        .zip(later)
        .any(|(earlier, later)| later < earlier);
    let mut below = 0.0;
    earlier
        .iter()
        .zip(later)
        .map(|(earlier, later)| {
            let up_to_here = if restarted { *later } else { later - earlier };
            let count = up_to_here - below;
            below = up_to_here;
            count.max(0.0)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::exposition::{Buckets, Kind};
    use super::*;

    const FIRST: NodeKey = NodeKey::Replica(0);
    const SECOND: NodeKey = NodeKey::Replica(1);
    const INTERVAL_MS: f64 = 2_000.0;

    fn series() -> SeriesKey {
        named("polls")
    }

    fn named(name: &str) -> SeriesKey {
        SeriesKey {
            name: name.to_owned(),
            labels: Vec::new(),
        }
    }

    fn chart() -> Chart {
        Chart {
            key: series(),
            family: Family {
                kind: Kind::Gauge,
                help: String::new(),
            },
        }
    }

    /// A poll that takes no time.
    const fn at(at_ms: f64) -> PollTime {
        PollTime {
            started: at_ms,
            ended: at_ms,
            interval: INTERVAL_MS,
        }
    }

    fn scrape(at_ms: f64, reading: Reading) -> Scrape {
        let mut exposition = Exposition::default();
        let _: Option<Reading> = exposition.series.insert(series(), reading);
        Scrape { at_ms, exposition }
    }

    fn counted(cumulative: &[f64]) -> Reading {
        Reading::Buckets(Buckets {
            upper_bounds: vec![1.0, 2.0, f64::INFINITY],
            cumulative: cumulative.to_vec(),
            count: cumulative[2],
        })
    }

    fn other_buckets(cumulative: &[f64]) -> Reading {
        Reading::Buckets(Buckets {
            upper_bounds: vec![5.0, f64::INFINITY],
            cumulative: cumulative.to_vec(),
            count: cumulative[1],
        })
    }

    /// Polls 2 seconds apart, each with one reading per node.
    fn history(rounds: &[&[(NodeKey, Reading)]]) -> History {
        let mut history = History::default();
        let mut at_ms = 0.0;
        for round in rounds {
            let scrapes = round
                .iter()
                .map(|(node, reading)| (*node, scrape(at_ms, reading.clone())))
                .collect();
            history.record(at(at_ms), &scrapes);
            at_ms += INTERVAL_MS;
        }
        history
    }

    /// One poll of one node after another, `step_ms` apart.
    fn long_history(polls: usize, step_ms: f64) -> History {
        let mut history = History::default();
        let mut at_ms = 0.0;
        for _ in 0..polls {
            let scrapes = BTreeMap::from([(FIRST, scrape(at_ms, Reading::Number(at_ms)))]);
            let time = PollTime {
                interval: step_ms,
                ..at(at_ms)
            };
            history.record(time, &scrapes);
            at_ms += step_ms;
        }
        history
    }

    fn numbers(values: &[(NodeKey, f64)]) -> Vec<(NodeKey, Reading)> {
        values
            .iter()
            .map(|(node, value)| (*node, Reading::Number(*value)))
            .collect()
    }

    fn rate(rounds: &[&[(NodeKey, f64)]], nodes: &[NodeKey]) -> Vec<Option<f64>> {
        let rounds: Vec<_> = rounds.iter().map(|round| numbers(round)).collect();
        let rounds: Vec<_> = rounds.iter().map(Vec::as_slice).collect();
        history(&rounds)
            .rate(&series(), &nodes.iter().copied().collect())
            .into_iter()
            .map(|(_, rate)| rate)
            .collect()
    }

    #[test]
    fn given_counter_when_it_restarts_should_count_from_zero() {
        let rounds: [&[_]; 4] = [
            &[(FIRST, 100.0)],
            &[(FIRST, 110.0)],
            &[(FIRST, 4.0)],
            &[(FIRST, 8.0)],
        ];
        assert_eq!(rate(&rounds, &[FIRST]), [Some(5.0), Some(2.0), Some(2.0)]);
    }

    #[test]
    fn given_poll_right_after_another_when_rating_should_not_show_a_spike() {
        let mut history = history(&[&numbers(&[(FIRST, 0.0)]), &numbers(&[(FIRST, 20.0)])]);
        for (at_ms, value) in [(2_050.0, 25.0), (4_050.0, 45.0)] {
            let scrapes = BTreeMap::from([(FIRST, scrape(at_ms, Reading::Number(value)))]);
            history.record(at(at_ms), &scrapes);
        }
        assert_eq!(
            history.rate(&series(), &BTreeSet::from([FIRST])),
            [(2_000.0, Some(10.0)), (4_050.0, Some(10.0))]
        );
    }

    #[test]
    fn given_two_answers_close_together_when_rating_should_not_show_a_spike() {
        // Another node held up the first poll, so this one answered late.
        let mut history = History::default();
        for (at_ms, answered_ms, value) in [(3_000.0, 2_900.0, 0.0), (6_000.0, 3_100.0, 5.0)] {
            let scrapes = BTreeMap::from([(FIRST, scrape(answered_ms, Reading::Number(value)))]);
            history.record(at(at_ms), &scrapes);
        }
        assert_eq!(
            history.rate(&series(), &BTreeSet::from([FIRST])),
            [(6_000.0, None)]
        );
    }

    #[test]
    fn given_clock_that_steps_back_when_recording_should_start_over_and_keep_the_charts() {
        for step_ms in [60_000.0, 3_600_000.0] {
            let mut history = long_history(300, 1_000.0);
            history.open_with(vec![chart()]);
            let first = 299_000.0 - step_ms;
            for at_ms in [first, first + 1_000.0] {
                let scrapes = BTreeMap::from([(FIRST, scrape(at_ms, Reading::Number(at_ms)))]);
                history.record(at(at_ms), &scrapes);
            }
            assert_eq!(
                history.values(&series(), FIRST),
                [
                    (first, Some(first)),
                    (first + 1_000.0, Some(first + 1_000.0))
                ]
            );
            assert_eq!(history.charts(), [chart()]);
        }
    }

    #[test]
    fn given_no_chart_yet_when_opening_should_try_again_until_there_is_one() {
        let mut history = History::default();
        history.open_with(Vec::new());
        assert_eq!(history.charts(), []);
        history.open_with(vec![chart()]);
        assert_eq!(history.charts(), [chart()]);
        history.remove(&series());
        history.open_with(vec![chart()]);
        assert_eq!(history.charts(), []);
    }

    #[test]
    fn given_missed_rounds_when_recording_should_count_them_in_the_budget() {
        let mut history = long_history(1, 1_000.0);
        history.record(at(1_000.0), &BTreeMap::new());
        history.record(at(2_000.0), &BTreeMap::new());
        let scrapes = BTreeMap::from([(FIRST, scrape(3_000.0, Reading::Number(1.0)))]);
        history.record(at(3_000.0), &scrapes);
        let counted: Vec<_> = history.rounds.iter().map(|round| round.readings).collect();
        assert_eq!(counted, [1, 0, 0, 3]);
    }

    #[test]
    fn given_missed_answer_when_rating_should_leave_a_gap() {
        let rounds: [&[_]; 4] = [&[(FIRST, 0.0)], &[], &[(FIRST, 100.0)], &[(FIRST, 102.0)]];
        assert_eq!(rate(&rounds, &[FIRST]), [None, None, Some(1.0)]);
    }

    #[test]
    fn given_two_nodes_when_one_restarts_should_not_distort_the_sum() {
        let rounds: [&[_]; 3] = [
            &[(FIRST, 1_000.0), (SECOND, 10.0)],
            &[(FIRST, 0.0), (SECOND, 14.0)],
            &[(FIRST, 6.0), (SECOND, 18.0)],
        ];
        assert_eq!(rate(&rounds, &[FIRST, SECOND]), [Some(2.0), Some(5.0)]);
    }

    #[test]
    fn given_a_node_that_stops_answering_when_summing_should_break_the_line() {
        let rounds: [&[_]; 4] = [
            &[(FIRST, 0.0), (SECOND, 0.0)],
            &[(FIRST, 2.0), (SECOND, 2.0)],
            &[(FIRST, 4.0)],
            &[(FIRST, 6.0)],
        ];
        assert_eq!(
            rate(&rounds, &[FIRST, SECOND]),
            [Some(2.0), None, Some(1.0), Some(1.0)]
        );
    }

    #[test]
    fn given_histogram_when_drawing_should_count_each_range_per_interval() {
        let first = [(FIRST, counted(&[1.0, 3.0, 3.0]))];
        let second = [(FIRST, counted(&[2.0, 7.0, 8.0]))];
        let restarted = [(FIRST, counted(&[0.0, 1.0, 1.0]))];
        let heatmap =
            history(&[&first, &second, &restarted]).heatmap(&series(), &BTreeSet::from([FIRST]));
        let counts: Vec<_> = heatmap
            .columns
            .iter()
            .map(|column| &column.counts)
            .collect();
        assert_eq!(counts, [&vec![1.0, 3.0, 1.0], &vec![0.0, 1.0, 0.0]]);
        assert_eq!(heatmap.upper_bounds, [1.0, 2.0, f64::INFINITY]);
    }

    #[test]
    fn given_two_nodes_when_drawing_a_histogram_should_add_their_buckets() {
        let first = [
            (FIRST, counted(&[0.0, 0.0, 0.0])),
            (SECOND, counted(&[5.0, 5.0, 5.0])),
        ];
        let second = [
            (FIRST, counted(&[1.0, 1.0, 1.0])),
            (SECOND, counted(&[7.0, 7.0, 8.0])),
        ];
        let heatmap =
            history(&[&first, &second]).heatmap(&series(), &BTreeSet::from([FIRST, SECOND]));
        assert_eq!(heatmap.columns[0].counts, [3.0, 0.0, 1.0]);
        assert_eq!(heatmap.left_out, BTreeSet::new());
    }

    #[test]
    fn given_two_nodes_with_other_buckets_when_drawing_should_name_the_one_left_out() {
        let first = [
            (FIRST, counted(&[0.0, 0.0, 0.0])),
            (SECOND, other_buckets(&[5.0, 5.0])),
        ];
        let second = [
            (FIRST, counted(&[1.0, 1.0, 1.0])),
            (SECOND, other_buckets(&[7.0, 8.0])),
        ];
        let history = history(&[&first, &second]);
        let both = history.heatmap(&series(), &BTreeSet::from([FIRST, SECOND]));
        assert_eq!(both.upper_bounds, [1.0, 2.0, f64::INFINITY]);
        assert_eq!(both.columns[0].counts, [1.0, 0.0, 0.0]);
        assert_eq!(both.left_out, BTreeSet::from([SECOND]));
        let alone = history.heatmap(&series(), &BTreeSet::from([SECOND]));
        assert_eq!(alone.upper_bounds, [5.0, f64::INFINITY]);
        assert_eq!(alone.columns[0].counts, [2.0, 1.0]);
        assert_eq!(alone.left_out, BTreeSet::new());
    }

    #[test]
    fn given_new_buckets_when_recording_should_start_the_histogram_over() {
        let first = [(FIRST, counted(&[1.0, 3.0, 3.0]))];
        let second = [(FIRST, other_buckets(&[1.0, 2.0]))];
        let heatmap = history(&[&first, &second]).heatmap(&series(), &BTreeSet::from([FIRST]));
        assert_eq!(heatmap.upper_bounds, [5.0, f64::INFINITY]);
        assert_eq!(heatmap.columns, []);
    }

    #[test]
    fn given_series_without_a_chart_when_it_gets_one_should_already_have_its_past() {
        let mut history = history(&[&numbers(&[(FIRST, 1.0)]), &numbers(&[(FIRST, 2.0)])]);
        let past = [(0.0, Some(1.0)), (2_000.0, Some(2.0))];
        history.add(chart());
        assert_eq!(history.values(&series(), FIRST), past);
        history.remove(&series());
        history.add(chart());
        assert_eq!(history.values(&series(), FIRST), past);
    }

    #[test]
    fn given_polls_past_the_retention_when_recording_should_keep_five_minutes() {
        let history = long_history(400, 1_000.0);
        // The round at the start of the window stays, for the first rate.
        assert_eq!(history.rounds.len(), 301);
        let line = history.values(&series(), FIRST);
        assert_eq!(line.first(), Some(&(99_000.0, Some(99_000.0))));
        assert_eq!(line.last(), Some(&(399_000.0, Some(399_000.0))));
        let track = &history.tracks[&series()][&FIRST];
        assert_eq!(track.cells.len(), history.rounds.len());
    }

    #[test]
    fn given_history_over_the_budget_when_trimming_should_drop_the_oldest_polls() {
        let mut history = long_history(10, 1_000.0);
        history.trim(f64::NEG_INFINITY, 4);
        assert_eq!(history.rounds.len(), 4);
        let line = history.values(&series(), FIRST);
        assert_eq!(line.first(), Some(&(6_000.0, Some(6_000.0))));
        history.trim(f64::NEG_INFINITY, 0);
        assert_eq!(history.rounds.len(), MIN_ROUNDS);
    }

    #[test]
    fn given_series_that_is_gone_when_its_readings_age_should_forget_it() {
        let mut history = long_history(3, 1_000.0);
        for second in 3..400 {
            history.record(at(f64::from(second) * 1_000.0), &BTreeMap::new());
        }
        assert_eq!(history.tracks, BTreeMap::new());
    }

    #[test]
    fn given_window_when_choosing_the_axis_should_end_at_the_last_poll() {
        let range = |history: &History, window| {
            let range = history.range(window).unwrap();
            (range.from, range.to)
        };
        let full = long_history(400, 1_000.0);
        assert_eq!(range(&full, Window::FiveMinutes), (99_000.0, 399_000.0));
        assert_eq!(range(&full, Window::OneMinute), (339_000.0, 399_000.0));
        assert_eq!(range(&full, Window::HalfMinute), (369_000.0, 399_000.0));
        let short = long_history(4, 1_000.0);
        assert_eq!(range(&short, Window::OneMinute), (0.0, 3_000.0));
        // An hour between polls is longer than any window.
        let hourly = long_history(3, 3_600_000.0);
        assert_eq!(
            range(&hourly, Window::HalfMinute),
            (3_600_000.0, 7_200_000.0)
        );
    }

    fn at_times(times: &[PollTime]) -> Vec<Option<f64>> {
        let mut history = History::default();
        for time in times {
            let scrapes = BTreeMap::from([(FIRST, scrape(time.ended, Reading::Number(1.0)))]);
            history.record(*time, &scrapes);
        }
        let line = history.values(&series(), FIRST);
        line.into_iter().map(|(_, value)| value).collect()
    }

    #[test]
    fn given_skipped_poll_when_polling_resumes_should_leave_a_gap() {
        assert_eq!(
            at_times(&[at(0.0), at(2_000.0), at(6_000.0)]),
            [Some(1.0), Some(1.0), None, Some(1.0)]
        );
    }

    #[test]
    fn given_too_few_polls_for_a_line_when_starting_or_resuming_should_warm_up() {
        let mut history = History::default();
        let mut warming_up = |at_ms| {
            history.record(at(at_ms), &BTreeMap::new());
            history.is_warming_up()
        };
        assert_eq!(
            [0.0, 500.0, 1_000.0].map(&mut warming_up),
            [true, true, false]
        );
        assert!(!warming_up(3_000.0));
        let after_a_gap = [60_000.0, 60_500.0, 61_000.0];
        assert_eq!(after_a_gap.map(&mut warming_up), [true, true, false]);
    }

    #[test]
    fn given_budget_for_two_polls_when_polling_should_still_end_the_warm_up() {
        let mut history = History::default();
        let warming_up = [0.0, 500.0, 1_000.0, 3_000.0].map(|at_ms| {
            let scrapes = BTreeMap::from([(FIRST, scrape(at_ms, Reading::Number(1.0)))]);
            history.record(at(at_ms), &scrapes);
            history.trim(f64::NEG_INFINITY, MIN_ROUNDS);
            history.is_warming_up()
        });
        assert_eq!(history.rounds.len(), MIN_ROUNDS);
        assert_eq!(warming_up, [true, true, false, false]);
    }

    #[test]
    fn given_clock_that_steps_back_when_recording_should_warm_up_again() {
        let mut history = long_history(3, 1_000.0);
        assert!(!history.is_warming_up());
        history.record(at(0.0), &BTreeMap::new());
        assert!(history.is_warming_up());
    }

    #[test]
    fn given_slow_poll_or_new_interval_when_recording_should_not_leave_a_gap() {
        // A node that is down holds each poll for its 3 second timeout.
        let slow = PollTime {
            started: 2_000.0,
            ended: 5_000.0,
            interval: INTERVAL_MS,
        };
        assert_eq!(at_times(&[at(0.0), slow, at(5_100.0)]), [Some(1.0); 3]);
        let slower_setting = PollTime {
            interval: 60_000.0,
            ..at(0.0)
        };
        assert_eq!(at_times(&[slower_setting, at(30_000.0)]), [Some(1.0); 2]);
    }
}
