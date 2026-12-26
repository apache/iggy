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

//! Counts per range of values over time, one column per interval.

use dioxus::prelude::*;
use web_sys::wasm_bindgen::JsValue;

use super::axis::{Frame, TimeRange, Zoom};
use super::plot::{Hover, HoverRow, Plot, use_plot};
use super::surface::Surface;
use super::unit::Unit;

const COLOR: &str = "--chart-1";
/// Room for one label of a range.
const LABEL_HEIGHT: f64 = 16.0;
/// How visible the smallest count is.
const FAINTEST: f64 = 0.15;

#[derive(Debug, Clone, PartialEq)]
pub struct HeatmapSpec {
    /// What the chart shows, for a screen reader.
    pub label: String,
    pub range: TimeRange,
    pub unit: Unit,
    /// The upper end of each range of values, ascending.
    pub upper_bounds: Vec<f64>,
    /// Ascending in time. A time without a column is a gap.
    pub columns: Vec<HeatColumn>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HeatColumn {
    pub range: TimeRange,
    /// One count per range of values.
    pub counts: Vec<f64>,
}

#[component]
pub fn Heatmap(spec: ReadSignal<HeatmapSpec>, zoom: Signal<Zoom>) -> Element {
    let state = use_plot(move |state, surface| {
        let spec = spec.read();
        state
            .frame(spec.range, zoom)
            .map_or(Ok(()), |frame| spec.draw(surface, &frame))
    });
    let hover = use_memo(move || {
        let spec = spec.read();
        spec.hover(&state.frame(spec.range, zoom)?, state.pointer()?)
    });
    let spec = spec.read();

    rsx! {
        Plot {
            label: spec.label.clone(),
            state,
            full: spec.range,
            zoom,
            hover: hover(),
        }
    }
}

#[expect(clippy::cast_precision_loss, reason = "a histogram has tens of ranges")]
impl HeatmapSpec {
    fn hover(&self, frame: &Frame, (x, y): (f64, f64)) -> Option<Hover> {
        if !frame.has_x(x) {
            return None;
        }
        let at_ms = frame.time_at(x);
        let column = self
            .columns
            .iter()
            .find(|column| column.range.contains(at_ms))?;
        let index = self.bucket_at(frame.part_at(y)?)?;
        Some(Hover {
            x: frame.x(at_ms),
            time: frame.time_text(column.range.to),
            rows: vec![HoverRow {
                name: self.bucket_name(index)?,
                value: Unit::Plain.text(*column.counts.get(index)?),
                mark: None,
            }],
        })
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "the part is from 0 to 1"
    )]
    fn bucket_at(&self, part: f64) -> Option<usize> {
        let last = self.upper_bounds.len().checked_sub(1)?;
        Some(((part * self.upper_bounds.len() as f64) as usize).min(last))
    }

    fn bucket_name(&self, index: usize) -> Option<String> {
        let upper = *self.upper_bounds.get(index)?;
        let lower = index
            .checked_sub(1)
            .and_then(|below| self.upper_bounds.get(below));
        Some(match lower {
            None => format!("up to {}", self.unit.text(upper)),
            Some(lower) if upper.is_infinite() => format!("over {}", self.unit.text(*lower)),
            Some(lower) => format!("{} to {}", self.unit.text(*lower), self.unit.text(upper)),
        })
    }

    fn draw(&self, surface: &Surface, frame: &Frame) -> Result<(), JsValue> {
        surface.time_axis(frame)?;
        let buckets = self.upper_bounds.len() as f64;
        // Every label would overlap the next one on a histogram of many
        // ranges. The label is the upper end, so it sits at the top edge.
        let mut labelled = f64::INFINITY;
        for (index, bound) in self.upper_bounds.iter().enumerate() {
            let y = frame.y((index as f64 + 1.0) / buckets);
            if labelled - y >= LABEL_HEIGHT {
                surface.value_label(&self.unit.text(*bound), y)?;
                labelled = y;
            }
        }
        let visible = || {
            self.columns
                .iter()
                .filter(|column| column.range.overlaps(frame.range))
        };
        let highest = visible()
            .flat_map(|column| &column.counts)
            .fold(0.0_f64, |highest, count| highest.max(*count));
        surface.context.set_fill_style_str(&surface.color(COLOR)?);
        surface.clipped(frame, || {
            for column in visible() {
                let left = frame.x(column.range.from);
                let width = (frame.x(column.range.to) - left).max(1.0);
                for (index, count) in column.counts.iter().enumerate() {
                    if *count > 0.0 {
                        // The root keeps a rare slow request visible beside
                        // the thousands of fast ones.
                        let strength = (count / highest).sqrt();
                        surface
                            .context
                            .set_global_alpha(strength.mul_add(1.0 - FAINTEST, FAINTEST));
                        let top = frame.y((index as f64 + 1.0) / buckets);
                        surface
                            .context
                            .fill_rect(left, top, width, frame.height / buckets);
                    }
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RANGE: TimeRange = TimeRange {
        from: 0.0,
        to: 1_000.0,
    };

    fn hover(part: f64) -> Option<(String, String)> {
        let spec = HeatmapSpec {
            label: String::new(),
            range: RANGE,
            unit: Unit::Seconds,
            upper_bounds: vec![0.001, 0.002, f64::INFINITY],
            columns: vec![HeatColumn {
                range: TimeRange {
                    from: 0.0,
                    to: 500.0,
                },
                counts: vec![7.0, 5.0, 2.0],
            }],
        };
        let frame = Frame::new((180.0, 128.0), RANGE).unwrap();
        let row = spec
            .hover(&frame, (frame.x(100.0), frame.y(part)))?
            .rows
            .remove(0);
        assert_eq!(spec.hover(&frame, (frame.x(900.0), frame.y(part))), None);
        Some((row.name, row.value))
    }

    #[test]
    fn given_pointer_when_hovering_should_name_the_range_and_its_count() {
        let row = |name: &str, count: &str| Some((name.to_owned(), count.to_owned()));
        assert_eq!(hover(0.1), row("up to 1 ms", "7"));
        assert_eq!(hover(0.5), row("1 ms to 2 ms", "5"));
        assert_eq!(hover(0.95), row("over 2 ms", "2"));
        assert_eq!(hover(1.0), row("over 2 ms", "2"));
    }
}
