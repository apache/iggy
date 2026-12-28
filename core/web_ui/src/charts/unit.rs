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

use crate::format;

const BYTE_UNIT: f64 = 1024.0;

/// What the numbers of a chart measure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    Plain,
    Seconds,
    Bytes,
}

impl Unit {
    /// The size of the unit that values up to `highest` show in, so that axis
    /// steps are round in it. Only bytes do not scale by powers of ten.
    pub fn scale(self, highest: f64) -> f64 {
        let mut scale = 1.0;
        while self == Self::Bytes && highest.is_finite() && highest / scale >= BYTE_UNIT {
            scale *= BYTE_UNIT;
        }
        scale
    }

    pub fn text(self, value: f64) -> String {
        if !value.is_finite() {
            return if value > 0.0 { "∞" } else { "–" }.to_owned();
        }
        match self {
            Self::Bytes if value >= 0.0 => format::binary_size(value),
            Self::Bytes | Self::Plain => plain(value),
            Self::Seconds => seconds(value),
        }
    }
}

fn plain(value: f64) -> String {
    let size = value.abs();
    let (scaled, suffix) = if size >= 1e9 {
        (value / 1e9, "B")
    } else if size >= 1e6 {
        (value / 1e6, "M")
    } else if size >= 1e4 {
        (value / 1e3, "K")
    } else {
        (value, "")
    };
    format!("{}{suffix}", trimmed(scaled))
}

fn seconds(value: f64) -> String {
    let size = value.abs();
    let (scaled, suffix) = if size >= 1.0 || size == 0.0 {
        (value, "s")
    } else if size >= 1e-3 {
        (value * 1e3, "ms")
    } else {
        (value * 1e6, "µs")
    };
    format!("{} {suffix}", trimmed(scaled))
}

/// Two decimals at most, more only for a value that they would show as zero.
fn trimmed(value: f64) -> String {
    let text = if value != 0.0 && value.abs() < 0.01 {
        format!("{value:.4}")
    } else {
        format!("{value:.2}")
    };
    text.trim_end_matches('0').trim_end_matches('.').to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_unit_when_writing_values_should_scale_them() {
        assert_eq!(Unit::Seconds.text(0.000_01), "10 µs");
        assert_eq!(Unit::Seconds.text(0.0025), "2.5 ms");
        assert_eq!(Unit::Seconds.text(f64::INFINITY), "∞");
        assert_eq!(Unit::Bytes.text(2048.0), "2.00 KiB");
        assert_eq!(Unit::Plain.text(1_250_000.0), "1.25M");
        assert_eq!(Unit::Plain.text(100.0), "100");
        assert_eq!(Unit::Plain.text(0.005), "0.005");
    }
}
