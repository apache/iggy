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

//! The canvas of a chart and all that follows the pointer over it: the
//! cursor, the tooltip and the drag that zooms.

use dioxus::html::input_data::MouseButton;
use dioxus::prelude::*;
use web_sys::HtmlCanvasElement;
use web_sys::wasm_bindgen::JsValue;

use super::axis::{Frame, LEFT, TOP, TimeRange, Zoom};
use super::surface::{Surface, mounted_canvas};
use crate::components::use_settings;
use crate::listener::use_system_theme;

/// A drag shorter than this is a click.
const DRAG_PX: f64 = 3.0;
const TOOLTIP_GAP: f64 = 8.0;

/// The state of one plot, shared by the chart that draws it and [`Plot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlotState {
    size: Signal<Option<(f64, f64)>>,
    canvas: Signal<Option<HtmlCanvasElement>>,
    pointer: Signal<Option<(f64, f64)>>,
    /// The x where the pointer went down, and where it is now.
    drag: Signal<Option<(f64, f64)>>,
    failure: Signal<Option<String>>,
}

impl PlotState {
    pub fn frame(&self, full: TimeRange, zoom: Signal<Zoom>) -> Option<Frame> {
        Frame::new((self.size)()?, zoom().apply(full))
    }

    /// `None` while a drag picks a range, so its box is not hidden.
    pub fn pointer(&self) -> Option<(f64, f64)> {
        (self.pointer)().filter(|_| self.drag.read().is_none())
    }
}

/// Draws with `draw` when a signal it reads changes, and on a new size or
/// theme.
pub fn use_plot(draw: impl Fn(PlotState, &Surface) -> Result<(), JsValue> + 'static) -> PlotState {
    let state = PlotState {
        size: use_signal(|| None),
        canvas: use_signal(|| None),
        pointer: use_signal(|| None),
        drag: use_signal(|| None),
        failure: use_signal(|| None),
    };
    let settings = use_settings();
    let system_theme = use_system_theme();
    let _: Effect = use_effect(move || {
        // Read only to draw again in the colors of the new theme.
        let _theme = (settings.read().theme, system_theme());
        let (Some(size), Some(canvas)) = ((state.size)(), state.canvas.read().clone()) else {
            return;
        };
        let drawn = Surface::begin(&canvas, size).and_then(|surface| draw(state, &surface));
        let failure = drawn.err().map(|error| format!("{error:?}"));
        let mut shown = state.failure;
        if *shown.peek() != failure {
            shown.set(failure);
        }
    });
    state
}

#[derive(Debug, Clone, PartialEq)]
pub struct Hover {
    pub x: f64,
    pub time: String,
    pub rows: Vec<HoverRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HoverRow {
    pub name: String,
    pub value: String,
    /// The stylesheet's name for the color of the mark, and its y.
    pub mark: Option<(String, f64)>,
}

/// `full` is the whole time axis. A drag zooms into it, and a double click goes
/// back.
///
/// Dioxus keeps the properties that an update of `style` leaves out, so each
/// element here always sets the same ones. A `background` with a `var()` reads
/// as empty to it and would be lost, so colors go in `background-color`.
#[component]
pub fn Plot(
    label: String,
    state: PlotState,
    full: TimeRange,
    zoom: Signal<Zoom>,
    hover: Option<Hover>,
) -> Element {
    let PlotState {
        mut size,
        mut canvas,
        mut pointer,
        mut drag,
        failure,
    } = state;
    let frame = state.frame(full, zoom);
    let box_height = frame.map_or(0.0, |frame| frame.height);
    let selection = drag().zip(frame).map(|((start, end), frame)| {
        let edge = |x: f64| x.clamp(LEFT, frame.right());
        (edge(start.min(end)), edge(start.max(end)))
    });

    rsx! {
        div {
            class: "chart-plot",
            onresize: move |event| {
                if let Ok(content) = event.get_content_box_size() {
                    size.set(Some((content.width, content.height)));
                }
            },
            canvas {
                role: "img",
                aria_label: "{label}",
                onmounted: move |event| canvas.set(mounted_canvas(&event)),
                onpointermove: move |event| {
                    let at = event.element_coordinates();
                    pointer.set(Some((at.x, at.y)));
                    let start = (*drag.peek()).map(|(start, _)| start);
                    if let Some(start) = start {
                        drag.set(Some((start, at.x)));
                    }
                },
                onpointerleave: move |_| pointer.set(None),
                onpointerdown: move |event| {
                    let x = event.element_coordinates().x;
                    let primary = event.trigger_button() == Some(MouseButton::Primary);
                    if !primary || !frame.is_some_and(|frame| frame.has_x(x)) {
                        return;
                    }
                    drag.set(Some((x, x)));
                    // Keeps the drag when the pointer leaves the plot. Without
                    // it the drag only ends early, so a failure is ignored.
                    if let Some(canvas) = canvas.peek().as_ref() {
                        let _: Option<()> = canvas.set_pointer_capture(event.pointer_id()).ok();
                    }
                },
                onpointerup: move |_| {
                    let ended = drag.write().take();
                    if let (Some((start, end)), Some(frame)) = (ended, frame)
                        && (end - start).abs() >= DRAG_PX
                    {
                        zoom.set(Zoom::between(frame.time_at(start), frame.time_at(end)));
                    }
                },
                onpointercancel: move |_| drag.set(None),
                ondoubleclick: move |_| zoom.set(Zoom::default()),
            }
            if let Some((from, to)) = selection {
                div {
                    class: "chart-selection",
                    style: "left: {from}px; width: {to - from}px; top: {TOP}px; height: {box_height}px",
                }
            }
            if let (Some(hover), Some(frame)) = (hover, frame) {
                div {
                    class: "chart-cursor",
                    style: "left: {hover.x}px; top: {TOP}px; height: {box_height}px",
                }
                for row in hover.rows.iter() {
                    if let Some((color, y)) = &row.mark {
                        div {
                            key: "{row.name}",
                            class: "chart-mark",
                            style: "left: {hover.x}px; top: {y}px; background-color: var({color})",
                        }
                    }
                }
                div {
                    class: "chart-tooltip",
                    // On the side with more room.
                    style: if hover.x > frame.width.mul_add(0.5, LEFT) {
                        "left: auto; right: calc(100% - {hover.x - TOOLTIP_GAP}px)"
                    } else {
                        "left: {hover.x + TOOLTIP_GAP}px; right: auto"
                    },
                    div { class: "muted", "{hover.time} UTC" }
                    for row in hover.rows.iter() {
                        div { key: "{row.name}", class: "chart-tooltip-row",
                            if let Some((color, _)) = &row.mark {
                                span { class: "chart-key", style: "background-color: var({color})" }
                            }
                            strong { "{row.value}" }
                            span { class: "muted", "{row.name}" }
                        }
                    }
                }
            }
            if let Some(failure) = failure() {
                p { class: "form-error chart-failure", "This browser could not draw the chart: {failure}" }
            }
        }
    }
}
