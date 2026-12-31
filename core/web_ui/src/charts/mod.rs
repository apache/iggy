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

//! Charts over time on a 2D canvas, drawn from wasm without a chart library.
//!
//! A chart takes its whole spec as one [`ReadSignal`], so new data redraws the
//! canvas and leaves the DOM alone. What follows the pointer (the cursor, the
//! tooltip and the zoom box) are elements over the canvas, so a hover never
//! redraws the data. The colors come from the stylesheet when a chart draws,
//! which keeps them in step with the theme.
//!
//! The page owns the zoom, so the charts that share a time axis also share it.
//! Nothing here knows what the data means.

mod axis;
mod heatmap;
mod legend;
mod line_chart;
mod plot;
mod surface;
mod unit;

pub use axis::{TimeRange, Zoom};
pub use heatmap::{HeatColumn, Heatmap, HeatmapSpec};
pub use line_chart::{Line, LineChart, LineChartSpec, LineColor, NamedLine};
pub use unit::Unit;
