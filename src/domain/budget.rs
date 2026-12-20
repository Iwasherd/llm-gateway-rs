//! Spend estimates and budget decisions (`ai.budgets`).
//!
//! Budgets have a global, a channel and a remainder scope: a paid attempt runs
//! only when every scope it spends from still has room for its estimate (the
//! tighter scope decides).

use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc};

use super::request::Usage;

/// Prices in USD per million tokens (`ai.model_prices`).
#[derive(Clone, Debug, PartialEq)]
pub struct Price {
    pub input: f64,
    pub cache_read: f64,
    pub cache_write_5m: f64,
    pub cache_write_1h: f64,
    pub output: f64,
    /// The long band applies to the whole call once the prompt exceeds this.
    pub long_prompt_above: Option<u64>,
    pub long_input: Option<f64>,
    pub long_output: Option<f64>,
    pub pricing_version: String,
}

/// Input tokens of a prompt: about 4 characters per token for Latin script
/// and about 3 for everything else (Cyrillic and CJK tokenize denser), so
/// `ceil(latin / 4 + other / 3)`.
pub fn estimate_input_tokens(latin_chars: u64, other_chars: u64) -> u64 {
    (latin_chars * 3 + other_chars * 4).div_ceil(12)
}

/// Price used when the catalog has no row for the provider at all, so an
/// estimate is never 0 (a deliberately expensive tier).
pub fn fallback_price() -> Price {
    Price {
        input: 15.0,
        cache_read: 1.5,
        cache_write_5m: 18.75,
        cache_write_1h: 30.0,
        output: 75.0,
        long_prompt_above: None,
        long_input: None,
        long_output: None,
        pricing_version: "fallback".into(),
    }
}

/// Estimated cost in micro-USD of an attempt: the prompt priced as fresh
/// input plus `max_tokens` of output. USD per million tokens times tokens is
/// exactly micro-USD. Never below 1, so a reservation always counts.
pub fn estimate_micro_usd(price: &Price, input_tokens: u64, max_tokens: u32) -> u64 {
    let long = price
        .long_prompt_above
        .is_some_and(|above| input_tokens > above);
    let (input_rate, output_rate) = if long {
        (
            price.long_input.unwrap_or(price.input),
            price.long_output.unwrap_or(price.output),
        )
    } else {
        (price.input, price.output)
    };
    let micro = input_tokens as f64 * input_rate + f64::from(max_tokens) * output_rate;
    (micro.ceil().max(0.0) as u64).max(1)
}

/// Cost in micro-USD of a finished call, from the usage the provider
/// reported. `input_tokens` counts fresh, cache-read and cache-write tokens
/// together (the `Usage` convention), so the fresh part is what is left after
/// the cache parts. Reasoning tokens are part of the output tokens and are not
/// priced twice. A call that reported no usage is not priced here: the caller
/// falls back to the estimate.
pub fn actual_cost_micro_usd(price: &Price, usage: &Usage, cache_ttl_1h: bool) -> Option<u64> {
    if !usage.reported {
        return None;
    }
    let long = price
        .long_prompt_above
        .is_some_and(|above| usage.input_tokens > above);
    let (input_rate, output_rate) = if long {
        (
            price.long_input.unwrap_or(price.input),
            price.long_output.unwrap_or(price.output),
        )
    } else {
        (price.input, price.output)
    };
    let cached = usage.cache_read_tokens + usage.cache_write_tokens;
    let fresh = usage.input_tokens.saturating_sub(cached);
    let write_rate = if cache_ttl_1h {
        price.cache_write_1h
    } else {
        price.cache_write_5m
    };
    let micro = fresh as f64 * input_rate
        + usage.cache_read_tokens as f64 * price.cache_read
        + usage.cache_write_tokens as f64 * write_rate
        + usage.output_tokens as f64 * output_rate;
    Some(micro.ceil().max(0.0) as u64)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Period {
    Month,
    Day,
}

impl Period {
    pub fn from_db_name(name: &str) -> Option<Period> {
        match name {
            "month" => Some(Period::Month),
            "day" => Some(Period::Day),
            _ => None,
        }
    }
}

/// First UTC day of the budget period containing `now` (UTC calendar month
/// or UTC day).
pub fn period_start(period: Period, now: DateTime<Utc>) -> NaiveDate {
    let today = now.date_naive();
    match period {
        Period::Day => today,
        Period::Month => today.with_day(1).unwrap_or(today),
    }
}

/// Midnight UTC after `now` (a daily cap resets then).
pub fn next_utc_midnight(now: DateTime<Utc>) -> DateTime<Utc> {
    let tomorrow = now.date_naive() + Duration::days(1);
    tomorrow
        .and_hms_opt(0, 0, 0)
        .map(|naive| naive.and_utc())
        .unwrap_or(now + Duration::days(1))
}

/// One budget scope at decision time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeUsage {
    pub scope_kind: String,
    pub scope_key: String,
    pub cap_micro_usd: i64,
    pub spent_micro_usd: i64,
    pub reserved_micro_usd: i64,
}

impl ScopeUsage {
    pub fn has_room_for(&self, estimate: u64) -> bool {
        let estimate = i64::try_from(estimate).unwrap_or(i64::MAX);
        self.spent_micro_usd
            .saturating_add(self.reserved_micro_usd)
            .saturating_add(estimate)
            <= self.cap_micro_usd
    }

    pub fn used_ratio(&self) -> f64 {
        if self.cap_micro_usd <= 0 {
            return 1.0;
        }
        (self.spent_micro_usd + self.reserved_micro_usd) as f64 / self.cap_micro_usd as f64
    }
}

/// The attempt may reserve `estimate` when every scope has room (a missing
/// scope row means no cap on that scope).
pub fn admits(scopes: &[ScopeUsage], estimate: u64) -> bool {
    scopes.iter().all(|scope| scope.has_room_for(estimate))
}

/// The scope that blocks an estimate, for logs and metrics.
pub fn blocking_scope(scopes: &[ScopeUsage], estimate: u64) -> Option<&ScopeUsage> {
    scopes.iter().find(|scope| !scope.has_room_for(estimate))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn large() -> Price {
        Price {
            input: 2.0,
            cache_read: 0.1,
            cache_write_5m: 2.5,
            cache_write_1h: 4.0,
            output: 10.0,
            long_prompt_above: None,
            long_input: None,
            long_output: None,
            pricing_version: "demo-prices-v1".into(),
        }
    }

    #[test]
    fn estimate_prices_chars_over_four_and_max_tokens() {
        // 4001 chars -> 1001 tokens * 2 + 1000 * 10 = 12002 micro-USD.
        assert_eq!(estimate_micro_usd(&large(), 1001, 1000), 12_002);
        assert_eq!(estimate_input_tokens(0, 0), 0);
        assert_eq!(estimate_input_tokens(5, 0), 2);
        // Non-Latin text counts 3 characters per token.
        assert_eq!(estimate_input_tokens(0, 9), 3);
        assert_eq!(estimate_input_tokens(4, 3), 2);
        assert_eq!(estimate_micro_usd(&fallback_price(), 0, 0), 1);
    }

    #[test]
    fn actual_cost_prices_each_token_class_once() {
        let usage = Usage {
            reported: true,
            input_tokens: 1_000,
            cache_read_tokens: 600,
            cache_write_tokens: 100,
            output_tokens: 200,
            reasoning_tokens: 150,
        };
        // fresh 300 * 2.0 + read 600 * 0.1 + write 100 * 2.5 + out 200 * 10.
        assert_eq!(actual_cost_micro_usd(&large(), &usage, false), Some(2_910));
        // The 1 h cache write is dearer: 100 * 4.0 instead of 100 * 2.5.
        assert_eq!(actual_cost_micro_usd(&large(), &usage, true), Some(3_060));
        assert_eq!(
            actual_cost_micro_usd(&large(), &Usage::default(), false),
            None
        );
    }

    #[test]
    fn long_band_applies_to_the_whole_call() {
        let mut small = large();
        small.input = 0.1;
        small.output = 0.5;
        small.long_prompt_above = Some(100);
        small.long_input = Some(0.5);
        small.long_output = Some(2.5);
        assert_eq!(estimate_micro_usd(&small, 100, 10), 15); // 100*0.1 + 10*0.5
        assert_eq!(estimate_micro_usd(&small, 101, 10), 76); // 101*0.5 + 10*2.5
    }

    fn scope(kind: &str, cap: i64, spent: i64, reserved: i64) -> ScopeUsage {
        ScopeUsage {
            scope_kind: kind.into(),
            scope_key: kind.into(),
            cap_micro_usd: cap,
            spent_micro_usd: spent,
            reserved_micro_usd: reserved,
        }
    }

    #[test]
    fn the_tighter_scope_decides() {
        let global = scope("global", 100, 10, 0);
        let channel = scope("channel", 35, 30, 0);
        assert!(admits(&[global.clone(), channel.clone()], 5));
        assert!(!admits(&[global.clone(), channel.clone()], 6));
        assert_eq!(
            blocking_scope(&[global.clone(), channel], 6).map(|s| s.scope_kind.as_str()),
            Some("channel")
        );
        assert!(admits(&[], u64::MAX));
        assert!(!admits(&[scope("global", 100, 50, 45)], 6));
    }

    #[test]
    fn periods_are_utc_calendar_month_and_day() {
        let now = Utc.with_ymd_and_hms(2026, 12, 9, 23, 30, 0).unwrap();
        assert_eq!(
            period_start(Period::Month, now),
            NaiveDate::from_ymd_opt(2026, 12, 1).unwrap()
        );
        assert_eq!(
            period_start(Period::Day, now),
            NaiveDate::from_ymd_opt(2026, 12, 9).unwrap()
        );
        assert_eq!(
            next_utc_midnight(now),
            Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap()
        );
    }
}
