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

//! A canvas ready to draw on, in CSS pixels and in the colors of the theme.

use dioxus::prelude::*;
use web_sys::wasm_bindgen::{JsCast, JsValue};
use web_sys::{CanvasRenderingContext2d, CssStyleDeclaration, HtmlCanvasElement};

use super::axis::{Frame, LEFT, TOP};

const FONT: &str = "11px system-ui, sans-serif";
const LABEL_GAP: f64 = 8.0;
const TIME_LABEL_GAP: f64 = 6.0;

pub struct Surface {
    pub context: CanvasRenderingContext2d,
    style: CssStyleDeclaration,
}

impl Surface {
    /// Clears the canvas and sizes it to the pixels of the screen, so lines
    /// stay sharp on a dense one.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a canvas is a few thousand pixels wide at most"
    )]
    pub fn begin(canvas: &HtmlCanvasElement, (width, height): (f64, f64)) -> Result<Self, JsValue> {
        let window = web_sys::window().ok_or("no window")?;
        let ratio = window.device_pixel_ratio();
        canvas.set_width((width * ratio).round() as u32);
        canvas.set_height((height * ratio).round() as u32);
        let context = canvas
            .get_context("2d")?
            .ok_or("no 2d context")?
            .dyn_into::<CanvasRenderingContext2d>()?;
        context.scale(ratio, ratio)?;
        context.set_font(FONT);
        let style = window
            .get_computed_style(canvas)?
            .ok_or("no computed style")?;
        Ok(Self { context, style })
    }

    /// The value of a custom property of the stylesheet, such as `--text`.
    pub fn color(&self, property: &str) -> Result<String, JsValue> {
        Ok(self.style.get_property_value(property)?.trim().to_owned())
    }

    pub fn value_label(&self, text: &str, y: f64) -> Result<(), JsValue> {
        self.context
            .set_fill_style_str(&self.color("--text-muted")?);
        self.context.set_text_align("right");
        self.context.set_text_baseline("middle");
        self.context.fill_text(text, LEFT - LABEL_GAP, y)
    }

    pub fn time_axis(&self, frame: &Frame) -> Result<(), JsValue> {
        self.context
            .set_fill_style_str(&self.color("--text-muted")?);
        self.context.set_text_align("center");
        self.context.set_text_baseline("top");
        for (at_ms, label) in frame.time_ticks() {
            let half = self.context.measure_text(&label)?.width() / 2.0;
            // Labels at the edges move in, so they are not cut off.
            let x = frame.x(at_ms).min(frame.right() - half).max(LEFT + half);
            self.context
                .fill_text(&label, x, frame.bottom() + TIME_LABEL_GAP)?;
        }
        Ok(())
    }

    pub fn grid_line(&self, frame: &Frame, y: f64) -> Result<(), JsValue> {
        // The middle of a pixel, where a thin line is sharp.
        let line = y.floor() + 0.5;
        self.context
            .set_stroke_style_str(&self.color("--border-strong")?);
        self.context.set_line_width(1.0);
        self.context.begin_path();
        self.context.move_to(LEFT, line);
        self.context.line_to(frame.right(), line);
        self.context.stroke();
        Ok(())
    }

    /// Runs `draw` with everything left and right of the data cut off, because a
    /// zoom leaves marks that reach past its edges. Upright nothing does, and a
    /// cut there would halve a line that runs along the top.
    pub fn clipped(
        &self,
        frame: &Frame,
        draw: impl FnOnce() -> Result<(), JsValue>,
    ) -> Result<(), JsValue> {
        self.context.save();
        self.context.begin_path();
        self.context
            .rect(LEFT, 0.0, frame.width, frame.bottom() + TOP);
        self.context.clip();
        let drawn = draw();
        self.context.restore();
        drawn
    }
}

pub fn mounted_canvas(event: &MountedEvent) -> Option<HtmlCanvasElement> {
    event
        .data()
        .downcast::<web_sys::Element>()?
        .clone()
        .dyn_into()
        .ok()
}
