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

use std::fmt::Write;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::DateTime;

use crate::models::ResourceOptions;

const MICROS_PER_SECOND: u64 = 1_000_000;
const UNAVAILABLE: &str = "unavailable";
const UNKNOWN: &str = "unknown";

/// Formats a server timestamp (Unix microseconds) in UTC.
pub fn timestamp(micros: u64) -> String {
    format_micros(micros, "%Y-%m-%d %H:%M:%S UTC")
}

/// Like [`timestamp`], keeping the microseconds that order messages.
pub fn timestamp_precise(micros: u64) -> String {
    format_micros(micros, "%Y-%m-%d %H:%M:%S%.6f UTC")
}

/// Renders the `message_expiry` option (microseconds, 0 or `u64::MAX` means
/// never) as a short duration.
pub fn message_expiry(options: &ResourceOptions) -> String {
    let micros = option_u64(options, "message_expiry").unwrap_or(0);
    if micros == 0 || micros == u64::MAX {
        return "never".to_owned();
    }
    duration(micros, &DURATION_UNITS[..WHOLE_SECONDS])
}

/// Renders a duration in whole seconds and larger units, given microseconds.
pub fn elapsed(micros: u64) -> String {
    duration(micros, &DURATION_UNITS[..WHOLE_SECONDS])
}

/// The exact `message_expiry` as text the server parses, for the topic form.
/// Unlike [`message_expiry`] it keeps fractions of a second and never says
/// "never", which the server does not parse.
pub fn message_expiry_input(options: &ResourceOptions) -> String {
    match option_u64(options, "message_expiry").unwrap_or(0) {
        0 | u64::MAX => "unlimited".to_owned(),
        micros => duration(micros, &DURATION_UNITS),
    }
}

/// Renders the `max_topic_size` option (bytes, `u64::MAX` means unlimited).
#[expect(
    clippy::cast_precision_loss,
    reason = "the size shows with two decimals of its binary unit, far coarser \
              than the rounding of a u64 above 2^53 to f64"
)]
pub fn max_topic_size(options: &ResourceOptions) -> String {
    match option_u64(options, "max_topic_size") {
        None | Some(u64::MAX) => "unlimited".to_owned(),
        Some(bytes) => binary_size(bytes as f64),
    }
}

/// The exact `max_topic_size` as text the server parses, for the topic form:
/// the largest binary unit that divides it, so nothing is rounded.
pub fn max_topic_size_input(options: &ResourceOptions) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let Some(mut amount) = option_u64(options, "max_topic_size").filter(|&bytes| bytes != u64::MAX)
    else {
        return "unlimited".to_owned();
    };
    let mut unit = 0;
    while amount != 0 && amount.is_multiple_of(1024) && unit < UNITS.len() - 1 {
        amount /= 1024;
        unit += 1;
    }
    format!("{amount} {}", UNITS[unit])
}

pub fn compression_algorithm(options: &ResourceOptions) -> String {
    option_text(options, "compression_algorithm")
        .unwrap_or("none")
        .to_owned()
}

pub fn option_text<'a>(options: &'a ResourceOptions, key: &str) -> Option<&'a str> {
    options.get(key).map(|option| option.value.as_str())
}

/// Whether the client set the option, rather than the server filling in its
/// default.
pub fn is_explicit(options: &ResourceOptions, key: &str) -> bool {
    options.get(key).is_some_and(|option| option.explicit)
}

/// Re-renders a server byte size such as `"8615888 KiB"` in the largest
/// binary unit that keeps it at or above 1, falling back to the server's text
/// when it does not parse.
pub fn byte_size(server_text: &str) -> String {
    parse_byte_size(server_text).map_or_else(|| server_text.to_owned(), binary_size)
}

pub fn binary_size(bytes: f64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut amount = bytes;
    let mut unit = 0;
    while amount >= 1024.0 && unit < UNITS.len() - 1 {
        amount /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        // A decimal unit can land a hair off a whole byte, so "1.001 KB"
        // would otherwise show as 1000.9999999999999 B.
        format!("{amount:.0} B")
    } else {
        format!("{amount:.2} {}", UNITS[unit])
    }
}

/// Renders a server byte size out of its total. The server reports a total of
/// zero when it cannot measure the resource, which is not the same as full.
pub fn byte_size_of_total(part: &str, total: &str) -> String {
    if parse_byte_size(total).is_some_and(|bytes| bytes <= 0.0) {
        return UNAVAILABLE.to_owned();
    }
    format!("{} of {}", byte_size(part), byte_size(total))
}

/// The server reports zero for an open-file count or limit it cannot read.
pub fn open_files(count: u64, limit: u64) -> String {
    let known = |value: u64| match value {
        0 => UNKNOWN.to_owned(),
        value => value.to_string(),
    };
    match (count, limit) {
        (0, 0) => UNKNOWN.to_owned(),
        (count, limit) => format!("{} of {}", known(count), known(limit)),
    }
}

/// The server reports zero threads where it cannot count them, as on macOS.
pub fn thread_count(count: u32) -> String {
    match count {
        0 => UNAVAILABLE.to_owned(),
        count => count.to_string(),
    }
}

/// Shows the payload as text when it is UTF-8 and as hex otherwise.
fn payload(base64_payload: &str) -> String {
    STANDARD.decode(base64_payload).map_or_else(
        |_| base64_payload.to_owned(),
        |bytes| String::from_utf8(bytes).unwrap_or_else(|error| hex(error.as_bytes())),
    )
}

/// Up to `max_chars` characters of the payload, decoding only as much of it
/// as that needs, so a list of large messages stays cheap. Text or hex is
/// picked from the decoded prefix alone, so a payload whose invalid UTF-8
/// comes later previews as text while [`payload`] shows it as hex.
pub fn payload_preview(base64_payload: &str, max_chars: usize) -> String {
    // A character is at most 4 bytes of UTF-8, and every 3 bytes take 4
    // base64 characters, so this prefix always holds `max_chars` characters.
    let prefix_len = (max_chars * 4).div_ceil(3) * 4;
    if base64_payload.len() <= prefix_len {
        return truncate(&payload(base64_payload), max_chars);
    }
    let Ok(bytes) = STANDARD.decode(&base64_payload[..prefix_len]) else {
        return truncate(base64_payload, max_chars);
    };
    let preview = match String::from_utf8(bytes) {
        Ok(text) => text,
        // The cut can split the last character, which is still text.
        Err(error) if error.utf8_error().error_len().is_none() => {
            let valid = error.utf8_error().valid_up_to();
            let mut decoded = error.into_bytes();
            decoded.truncate(valid);
            String::from_utf8(decoded).unwrap_or_default()
        }
        Err(error) => hex(error.as_bytes()),
    };
    // The payload goes on past the prefix, so the preview always ends in "…".
    match truncate(&preview, max_chars) {
        cut if cut.ends_with('…') => cut,
        whole => format!("{whole}…"),
    }
}

/// Message IDs are 128-bit. One past the 64-bit range is usually a UUID and
/// reads best in that form. A smaller one is usually a producer's own number,
/// shown in decimal as the API returns it.
pub fn message_id(id: u128) -> String {
    if !is_uuid_like(id) {
        return id.to_string();
    }
    let hex = format!("{id:032x}");
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// Whether [`message_id`] shows `id` as a UUID rather than in decimal.
pub fn is_uuid_like(id: u128) -> bool {
    id > u128::from(u64::MAX)
}

pub fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 3);
    for (index, byte) in bytes.iter().enumerate() {
        if index > 0 {
            text.push(' ');
        }
        // Writing into a String cannot fail.
        let _: Option<()> = write!(text, "{byte:02x}").ok();
    }
    text
}

pub fn truncate(text: &str, max_chars: usize) -> String {
    match text.char_indices().nth(max_chars) {
        Some((cut, _)) => format!("{}…", &text[..cut]),
        None => text.to_owned(),
    }
}

fn option_u64(options: &ResourceOptions, key: &str) -> Option<u64> {
    option_text(options, key)?.parse().ok()
}

fn parse_byte_size(text: &str) -> Option<f64> {
    let (amount, unit) = text.trim().split_once(' ')?;
    let amount: f64 = amount.parse().ok()?;
    let multiplier: f64 = match unit {
        "B" => 1.0,
        "KB" => 1e3,
        "MB" => 1e6,
        "GB" => 1e9,
        "TB" => 1e12,
        "PB" => 1e15,
        "KiB" => 1024.0,
        "MiB" => 1024.0_f64.powi(2),
        "GiB" => 1024.0_f64.powi(3),
        "TiB" => 1024.0_f64.powi(4),
        "PiB" => 1024.0_f64.powi(5),
        _ => return None,
    };
    Some(amount * multiplier)
}

fn format_micros(micros: u64, pattern: &str) -> String {
    i64::try_from(micros)
        .ok()
        .and_then(DateTime::from_timestamp_micros)
        .map_or_else(
            || micros.to_string(),
            |date| date.format(pattern).to_string(),
        )
}

/// Units in microseconds, with the suffixes the server's duration parser
/// accepts.
const DURATION_UNITS: [(u64, &str); 6] = [
    (86_400 * MICROS_PER_SECOND, "d"),
    (3_600 * MICROS_PER_SECOND, "h"),
    (60 * MICROS_PER_SECOND, "m"),
    (MICROS_PER_SECOND, "s"),
    (1_000, "ms"),
    (1, "us"),
];
/// How many of [`DURATION_UNITS`] a display rounded down to seconds uses.
const WHOLE_SECONDS: usize = 4;

fn duration(micros: u64, units: &[(u64, &str)]) -> String {
    let mut remaining = micros;
    let parts: Vec<String> = units
        .iter()
        .filter_map(|&(unit_seconds, suffix)| {
            let amount = remaining / unit_seconds;
            remaining %= unit_seconds;
            (amount > 0).then(|| format!("{amount}{suffix}"))
        })
        .collect();
    if parts.is_empty() {
        "0s".to_owned()
    } else {
        parts.join(" ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::OptionValue;

    fn uint64_option(key: &str, value: u64) -> ResourceOptions {
        ResourceOptions::from([(
            key.to_owned(),
            OptionValue {
                value: value.to_string(),
                explicit: true,
            },
        )])
    }

    fn expiry_options(micros: u64) -> ResourceOptions {
        uint64_option("message_expiry", micros)
    }

    #[test]
    fn given_unlimited_expiry_should_prefill_form_with_parsable_text() {
        assert_eq!(message_expiry_input(&expiry_options(u64::MAX)), "unlimited");
        let micros = 7 * 86_400 * MICROS_PER_SECOND;
        assert_eq!(message_expiry_input(&expiry_options(micros)), "7d");
    }

    #[test]
    fn given_max_topic_size_should_render_unlimited_or_binary_size() {
        assert_eq!(
            max_topic_size(&uint64_option("max_topic_size", u64::MAX)),
            "unlimited"
        );
        assert_eq!(max_topic_size(&ResourceOptions::new()), "unlimited");
        assert_eq!(
            max_topic_size(&uint64_option("max_topic_size", 1 << 30)),
            "1.00 GiB"
        );
    }

    /// Parses the prefilled text with the server's own types, which build
    /// only for the host.
    #[cfg(not(target_arch = "wasm32"))]
    mod server_parse {
        use iggy_common::{IggyExpiry, MaxTopicSize};

        use super::*;

        #[test]
        fn given_prefilled_expiry_should_parse_back_to_the_same_value() {
            let one_and_a_half_seconds = 1_500 * 1_000;
            let text = message_expiry_input(&expiry_options(one_and_a_half_seconds));
            assert_eq!(text, "1s 500ms");
            for micros in [
                one_and_a_half_seconds,
                7 * 86_400 * MICROS_PER_SECOND,
                90_061_000_001,
            ] {
                let prefilled = message_expiry_input(&expiry_options(micros));
                let parsed = prefilled
                    .parse::<IggyExpiry>()
                    .expect("the server parses it");
                assert_eq!(Option::<u64>::from(parsed), Some(micros), "{prefilled}");
            }
        }

        #[test]
        fn given_prefilled_max_topic_size_should_parse_back_to_the_same_value() {
            let options = |bytes| uint64_option("max_topic_size", bytes);
            assert_eq!(max_topic_size_input(&options(1536 << 20)), "1536 MiB");
            assert_eq!(max_topic_size_input(&options(u64::MAX)), "unlimited");
            for bytes in [1, 1 << 30, 1536 << 20, 1_500_000_000] {
                let text = max_topic_size_input(&options(bytes));
                let parsed = text.parse::<MaxTopicSize>().expect("the server parses it");
                assert_eq!(parsed.as_bytes_u64(), bytes, "{text}");
            }
        }
    }

    #[test]
    fn given_zero_or_max_expiry_should_render_never() {
        assert_eq!(message_expiry(&expiry_options(0)), "never");
        assert_eq!(message_expiry(&expiry_options(u64::MAX)), "never");
        assert_eq!(message_expiry(&ResourceOptions::new()), "never");
    }

    #[test]
    fn given_expiry_in_micros_should_render_largest_units_first() {
        let micros = (86_400 + 3_600 + 5) * MICROS_PER_SECOND;
        assert_eq!(message_expiry(&expiry_options(micros)), "1d 1h 5s");
    }

    #[test]
    fn given_exact_unit_sizes_should_render_largest_binary_unit() {
        assert_eq!(byte_size("8615888 KiB"), "8.22 GiB");
        assert_eq!(byte_size("16 GiB"), "16.00 GiB");
        assert_eq!(byte_size("3.898 KB"), "3.81 KiB");
        assert_eq!(byte_size("0 B"), "0 B");
        assert_eq!(byte_size("512 B"), "512 B");
        assert_eq!(byte_size("1.001 KB"), "1001 B");
    }

    #[test]
    fn given_zero_total_should_render_unavailable() {
        assert_eq!(byte_size_of_total("0 B", "0 B"), "unavailable");
        assert_eq!(byte_size_of_total("0 B", "16 GiB"), "0 B of 16.00 GiB");
        assert_eq!(
            byte_size_of_total("8615888 KiB", "16 GiB"),
            "8.22 GiB of 16.00 GiB"
        );
    }

    #[test]
    fn given_unknown_open_file_fields_should_render_unknown() {
        assert_eq!(open_files(12, 1024), "12 of 1024");
        assert_eq!(open_files(12, 0), "12 of unknown");
        assert_eq!(open_files(0, 1024), "unknown of 1024");
        assert_eq!(open_files(0, 0), "unknown");
    }

    #[test]
    fn given_zero_threads_should_render_unavailable() {
        assert_eq!(thread_count(0), "unavailable");
        assert_eq!(thread_count(8), "8");
    }

    #[test]
    fn given_unparsable_size_should_keep_server_text() {
        assert_eq!(byte_size("lots"), "lots");
        assert_eq!(byte_size("12 parsecs"), "12 parsecs");
    }

    #[test]
    fn given_run_time_in_micros_should_render_duration() {
        assert_eq!(elapsed(4_000_000), "4s");
        assert_eq!(elapsed((3_600 + 120) * MICROS_PER_SECOND), "1h 2m");
    }

    #[test]
    fn given_utf8_payload_should_render_text() {
        assert_eq!(payload(&STANDARD.encode("hello")), "hello");
    }

    #[test]
    fn given_binary_payload_should_render_hex() {
        assert_eq!(payload(&STANDARD.encode([0xff, 0x00, 0x10])), "ff 00 10");
    }

    #[test]
    fn given_message_id_should_render_decimal_or_uuid_form() {
        assert_eq!(
            message_id(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef),
            "01234567-89ab-cdef-0123-456789abcdef"
        );
        assert_eq!(message_id(42), "42");
        assert_eq!(message_id(u128::from(u64::MAX)), "18446744073709551615");
        assert_eq!(
            message_id(u128::from(u64::MAX) + 1),
            "00000000-0000-0001-0000-000000000000"
        );
    }

    #[test]
    fn given_long_payload_should_preview_from_a_prefix() {
        let text = "zażółć gęślą jaźń ".repeat(20);
        let preview = payload_preview(&STANDARD.encode(&text), 10);
        assert_eq!(preview, "zażółć gęś…");

        let binary: Vec<u8> = (0xf8..=0xff).cycle().take(4096).collect();
        let binary_preview = payload_preview(&STANDARD.encode(&binary), 11);
        assert_eq!(binary_preview, "f8 f9 fa fb…");
    }

    #[test]
    fn given_short_payload_should_preview_all_of_it() {
        assert_eq!(payload_preview(&STANDARD.encode("hello"), 60), "hello");
        assert_eq!(payload_preview(&STANDARD.encode([0xff, 0x00]), 60), "ff 00");
    }

    #[test]
    fn given_prefix_cut_inside_a_character_should_keep_it_as_text() {
        // 60 two-byte characters make a prefix cut inside a character likely.
        let text = "ł".repeat(400);
        let preview = payload_preview(&STANDARD.encode(&text), 60);
        assert_eq!(preview, format!("{}…", "ł".repeat(60)));
    }

    #[test]
    fn given_long_text_should_truncate_on_char_boundary() {
        assert_eq!(truncate("zażółć", 3), "zaż…");
        assert_eq!(truncate("short", 10), "short");
    }

    #[test]
    fn given_micros_should_format_utc() {
        assert_eq!(timestamp(1_700_000_000_123_456), "2023-11-14 22:13:20 UTC");
        assert_eq!(
            timestamp_precise(1_700_000_000_123_456),
            "2023-11-14 22:13:20.123456 UTC"
        );
    }
}
