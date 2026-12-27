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

//! Lines over time. The value axis fits the lines and the time range in view,
//! so hiding a high line or zooming in spreads out what is left.

use std::collections::BTreeSet;

use dioxus::prelude::*;
use web_sys::CanvasRenderingContext2d;
use web_sys::wasm_bindgen::JsValue;

use super::axis::{Frame, TimeRange, Zoom, value_ticks};
use super::legend::Legend;
use super::plot::{Hover, HoverRow, Plot, use_plot};
use super::surface::Surface;
use super::unit::Unit;

/// The colors the stylesheet names `--chart-1` and up.
const COLORS: u8 = 6;
const VALUE_TICKS: f64 = 4.0;
const LINE_WIDTH: f64 = 1.5;
const DOT_RADIUS: f64 = 2.0;

/// Values by epoch milliseconds, ascending. `None` breaks the line.
pub type Line = Vec<(f64, Option<f64>)>;

/// The color of a line. A member has the same one on every chart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineColor {
    Total,
    Member(u8),
}

impl LineColor {
    /// The stylesheet's name for it.
    fn property(self) -> String {
        match self {
            Self::Total => "--text".to_owned(),
            Self::Member(index) => format!("--chart-{}", index % COLORS + 1),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct NamedLine {
    /// Unique in its chart.
    pub name: String,
    pub color: LineColor,
    pub line: Line,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LineChartSpec {
    /// What the chart shows, for a screen reader.
    pub label: String,
    pub range: TimeRange,
    pub unit: Unit,
    /// Written after each value, such as `/s`.
    pub suffix: &'static str,
    pub lines: Vec<NamedLine>,
}

#[component]
pub fn LineChart(spec: ReadSignal<LineChartSpec>, zoom: Signal<Zoom>) -> Element {
    let hidden = use_signal(BTreeSet::<String>::new);
    let state = use_plot(move |state, surface| {
        let spec = spec.read();
        View::new(&spec, &hidden.read(), state.frame(spec.range, zoom))
            .map_or(Ok(()), |view| view.draw(surface))
    });
    let hover = use_memo(move || {
        let spec = spec.read();
        View::new(&spec, &hidden.read(), state.frame(spec.range, zoom))?.hover(state.pointer()?.0)
    });
    let spec = spec.read();
    let items: Vec<_> = spec
        .lines
        .iter()
        .map(|named| (named.name.clone(), named.color.property()))
        .collect();

    rsx! {
        Plot {
            label: spec.label.clone(),
            state,
            full: spec.range,
            zoom,
            hover: hover(),
        }
        if items.len() > 1 {
            Legend { items, hidden }
        }
    }
}

/// The lines of a chart that show, and the scales they show at.
struct View<'a> {
    spec: &'a LineChartSpec,
    frame: Frame,
    lines: Vec<&'a NamedLine>,
    ticks: Vec<f64>,
    bottom: f64,
    top: f64,
}

impl<'a> View<'a> {
    fn new(
        spec: &'a LineChartSpec,
        hidden: &BTreeSet<String>,
        frame: Option<Frame>,
    ) -> Option<Self> {
        let frame = frame?;
        let lines: Vec<_> = spec
            .lines
            .iter()
            .filter(|named| !hidden.contains(&named.name))
            .collect();
        let (lowest, highest) = lines
            .iter()
            .flat_map(|named| in_view(&named.line, frame.range))
            .filter_map(|(_, value)| *value)
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(low, high), value| {
                (low.min(value), high.max(value))
            });
        let ticks = value_ticks(spec.unit, lowest, highest, VALUE_TICKS);
        let (bottom, top) = (*ticks.first()?, *ticks.last()?);
        Some(Self {
            spec,
            frame,
            lines,
            ticks,
            bottom,
            top,
        })
    }

    fn y(&self, value: f64) -> f64 {
        self.frame
            .y((value - self.bottom) / (self.top - self.bottom))
    }

    fn text(&self, value: f64) -> String {
        format!("{}{}", self.spec.unit.text(value), self.spec.suffix)
    }

    /// The values at the time nearest to `x` that has any.
    fn hover(&self, x: f64) -> Option<Hover> {
        if !self.frame.has_x(x) {
            return None;
        }
        let at_ms = self.frame.time_at(x);
        let nearest = self
            .lines
            .iter()
            .flat_map(|named| &named.line)
            .filter(|(time, value)| value.is_some() && self.frame.range.contains(*time))
            .map(|(time, _)| *time)
            .min_by(|a, b| (a - at_ms).abs().total_cmp(&(b - at_ms).abs()))?;
        let rows =
            self.lines
                .iter()
                .filter_map(|named| {
                    let value = named.line.iter().find_map(|(time, value)| {
                        value.filter(|_| time.total_cmp(&nearest).is_eq())
                    })?;
                    Some(HoverRow {
                        name: named.name.clone(),
                        value: self.text(value),
                        mark: Some((named.color.property(), self.y(value))),
                    })
                })
                .collect();
        Some(Hover {
            x: self.frame.x(nearest),
            time: self.frame.time_text(nearest),
            rows,
        })
    }

    fn draw(&self, surface: &Surface) -> Result<(), JsValue> {
        surface.time_axis(&self.frame)?;
        for tick in &self.ticks {
            let y = self.y(*tick);
            surface.grid_line(&self.frame, y)?;
            surface.value_label(&self.text(*tick), y)?;
        }
        surface.clipped(&self.frame, || {
            surface.context.set_line_width(LINE_WIDTH);
            for named in &self.lines {
                let color = surface.color(&named.color.property())?;
                surface.context.set_stroke_style_str(&color);
                surface.context.set_fill_style_str(&color);
                for segment in
                    in_view(&named.line, self.frame.range).split(|(_, value)| value.is_none())
                {
                    self.draw_segment(&surface.context, segment)?;
                }
            }
            Ok(())
        })
    }

    /// A lone point between two gaps has no line, so it shows as a dot.
    fn draw_segment(
        &self,
        context: &CanvasRenderingContext2d,
        segment: &[(f64, Option<f64>)],
    ) -> Result<(), JsValue> {
        let mut points = segment
            .iter()
            .filter_map(|(at_ms, value)| Some((self.frame.x(*at_ms), self.y((*value)?))));
        let Some((first_x, first_y)) = points.next() else {
            return Ok(());
        };
        context.begin_path();
        if segment.len() == 1 {
            context.arc(first_x, first_y, DOT_RADIUS, 0.0, std::f64::consts::TAU)?;
            context.fill();
            return Ok(());
        }
        context.move_to(first_x, first_y);
        for (x, y) in points {
            context.line_to(x, y);
        }
        context.stroke();
        Ok(())
    }
}

/// The points in `range` and one more on each side, so a line reaches the
/// edges of a zoom.
fn in_view(line: &[(f64, Option<f64>)], range: TimeRange) -> &[(f64, Option<f64>)] {
    let start = line
        .partition_point(|(at_ms, _)| *at_ms < range.from)
        .saturating_sub(1);
    let end = (line.partition_point(|(at_ms, _)| *at_ms <= range.to) + 1).min(line.len());
    line.get(start..end).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SIZE: (f64, f64) = (180.0, 128.0);

    fn spec() -> LineChartSpec {
        let line = |values: [f64; 5]| -> Line {
            (0_u32..)
                .zip(values)
                .map(|(index, value)| (f64::from(index) * 1_000.0, Some(value)))
                .collect()
        };
        LineChartSpec {
            label: String::new(),
            range: TimeRange {
                from: 0.0,
                to: 4_000.0,
            },
            unit: Unit::Plain,
            suffix: "/s",
            lines: vec![
                NamedLine {
                    name: "Overall".to_owned(),
                    color: LineColor::Total,
                    line: line([10.0, 10.0, 10.0, 90.0, 10.0]),
                },
                NamedLine {
                    name: "iggy-0".to_owned(),
                    color: LineColor::Member(0),
                    line: line([1.0, 2.0, 3.0, 4.0, 5.0]),
                },
            ],
        }
    }

    fn top(spec: &LineChartSpec, hidden: &[&str], range: TimeRange) -> f64 {
        let hidden = hidden.iter().map(|name| (*name).to_owned()).collect();
        View::new(spec, &hidden, Frame::new(SIZE, range))
            .unwrap()
            .top
    }

    #[test]
    fn given_hidden_line_when_scaling_should_fit_the_lines_that_are_left() {
        let spec = spec();
        assert!((top(&spec, &[], spec.range) - 100.0).abs() < 1e-9);
        assert!((top(&spec, &["Overall"], spec.range) - 6.0).abs() < 1e-9);
    }

    #[test]
    fn given_zoom_when_scaling_should_fit_the_values_in_view() {
        let start = TimeRange {
            from: 0.0,
            to: 1_000.0,
        };
        assert!((top(&spec(), &[], start) - 15.0).abs() < 6.0);
    }

    #[test]
    fn given_every_line_hidden_when_viewing_should_keep_an_empty_axis() {
        let spec = spec();
        let hidden = BTreeSet::from(["Overall".to_owned(), "iggy-0".to_owned()]);
        let view = View::new(&spec, &hidden, Frame::new(SIZE, spec.range)).unwrap();
        assert_eq!(view.ticks, [0.0, 0.5, 1.0]);
        assert_eq!(view.hover(120.0), None);
    }

    #[test]
    fn given_pointer_when_hovering_should_read_the_lines_that_show() {
        let spec = spec();
        let frame = Frame::new(SIZE, spec.range).unwrap();
        let names = |hidden: &BTreeSet<String>| -> Vec<_> {
            let view = View::new(&spec, hidden, Some(frame)).unwrap();
            let hover = view.hover(frame.x(3_100.0)).unwrap();
            hover
                .rows
                .into_iter()
                .map(|row| format!("{} {}", row.name, row.value))
                .collect()
        };
        assert_eq!(names(&BTreeSet::new()), ["Overall 90/s", "iggy-0 4/s"]);
        assert_eq!(
            names(&BTreeSet::from(["Overall".to_owned()])),
            ["iggy-0 4/s"]
        );
    }

    #[test]
    fn given_range_when_cutting_a_line_should_keep_one_point_past_each_edge() {
        let line: Line = [0.0, 1.0, 2.0, 3.0, 4.0]
            .into_iter()
            .map(|at_ms| (at_ms, Some(at_ms)))
            .collect();
        let cut = |from, to| in_view(&line, TimeRange { from, to }).to_vec();
        assert_eq!(cut(1.5, 2.5), line[1..4]);
        assert_eq!(cut(-5.0, 9.0), line);
        assert_eq!(cut(9.0, 10.0), line[4..]);
        assert_eq!(in_view(&[], TimeRange { from: 0.0, to: 1.0 }), []);
    }
}
