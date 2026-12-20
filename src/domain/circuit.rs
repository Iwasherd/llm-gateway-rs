//! Provider circuits (`ai.provider_health`, one per route).
//!
//! 3 counted failures within 60 s open the circuit for 5 min, then one call
//! takes the half-open probe. A 429 with `retry-after` opens it for at least
//! that long. `CREDIT_EXHAUSTED` opens it at once, for as long as the
//! target's credit policy says (`error_class::credit_exhausted_open`).
//!
//! Pure state transitions: the adapter reads the row `FOR UPDATE`, applies
//! one of these functions and writes the result back.

use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

use super::budget::next_utc_midnight;
use super::error_class::{CircuitEffect, CreditExhaustedOpen, ErrorClass, credit_exhausted_open};

pub const FAILURE_WINDOW_SECS: i64 = 60;
pub const FAILURES_TO_OPEN: u32 = 3;
pub const OPEN_SECS: i64 = 300;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

impl CircuitState {
    pub fn db_name(self) -> &'static str {
        match self {
            CircuitState::Closed => "closed",
            CircuitState::Open => "open",
            CircuitState::HalfOpen => "half_open",
        }
    }

    pub fn from_db_name(name: &str) -> Option<CircuitState> {
        match name {
            "closed" => Some(CircuitState::Closed),
            "open" => Some(CircuitState::Open),
            "half_open" => Some(CircuitState::HalfOpen),
            _ => None,
        }
    }

    /// `llm_gateway_circuit_state` gauge value.
    pub fn gauge(self) -> i64 {
        match self {
            CircuitState::Closed => 0,
            CircuitState::HalfOpen => 1,
            CircuitState::Open => 2,
        }
    }
}

/// The mutable part of one `ai.provider_health` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Health {
    pub state: CircuitState,
    pub failures: u32,
    pub window_started_at: Option<DateTime<Utc>>,
    pub open_until: Option<DateTime<Utc>>,
    pub probe_token: Option<Uuid>,
    pub probe_until: Option<DateTime<Utc>>,
    pub last_error_class: Option<String>,
}

impl Health {
    pub fn closed() -> Health {
        Health {
            state: CircuitState::Closed,
            failures: 0,
            window_started_at: None,
            open_until: None,
            probe_token: None,
            probe_until: None,
            last_error_class: None,
        }
    }

    fn opened(&self, until: DateTime<Utc>, class: Option<String>) -> Health {
        Health {
            state: CircuitState::Open,
            failures: 0,
            window_started_at: None,
            open_until: Some(until),
            probe_token: None,
            probe_until: None,
            last_error_class: class.or_else(|| self.last_error_class.clone()),
        }
    }
}

/// Whether a call may go to the target now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    /// Closed circuit: call.
    Pass,
    /// This call holds the half-open probe; the new row must be written.
    Probe(Health),
    /// Open, or the probe is held by another call.
    Blocked,
}

pub fn admit(health: &Health, now: DateTime<Utc>, token: Uuid, probe_ttl: Duration) -> Admission {
    let take_probe = || {
        Admission::Probe(Health {
            state: CircuitState::HalfOpen,
            probe_token: Some(token),
            probe_until: Some(now + probe_ttl),
            ..health.clone()
        })
    };
    match health.state {
        CircuitState::Closed => Admission::Pass,
        CircuitState::Open => match health.open_until {
            Some(until) if until > now => Admission::Blocked,
            _ => take_probe(),
        },
        CircuitState::HalfOpen => {
            let probe_free =
                health.probe_token.is_none() || health.probe_until.is_none_or(|until| until <= now);
            if probe_free {
                take_probe()
            } else {
                Admission::Blocked
            }
        }
    }
}

/// A successful call. Only the probe holder closes a half-open circuit.
pub fn on_success(health: &Health, token: Uuid) -> Option<Health> {
    match health.state {
        CircuitState::HalfOpen if health.probe_token == Some(token) => Some(Health::closed()),
        _ => None,
    }
}

/// A failed call with error class `class`. Returns the new row, or `None`
/// when nothing changes.
pub fn on_failure(
    health: &Health,
    target: &str,
    class: ErrorClass,
    retry_after_ms: u64,
    token: Uuid,
    now: DateTime<Utc>,
) -> Option<Health> {
    let holds_probe = health.state == CircuitState::HalfOpen && health.probe_token == Some(token);
    let class_name = Some(crate::domain::request::error_class_db_name(class));
    match class.circuit_effect() {
        CircuitEffect::None => holds_probe.then(|| Health {
            probe_token: None,
            probe_until: None,
            ..health.clone()
        }),
        CircuitEffect::OpenNow => {
            let until = match credit_exhausted_open(target) {
                CreditExhaustedOpen::UntilNextUtcDay => next_utc_midnight(now),
                CreditExhaustedOpen::ForSecondsThenProbe(secs) => {
                    now + Duration::seconds(i64::from(secs))
                }
            };
            let until = longest(health, until);
            Some(health.opened(until, class_name))
        }
        CircuitEffect::CountFailure => {
            let retry_until = (retry_after_ms > 0)
                .then(|| now + Duration::milliseconds(retry_after_ms.min(86_400_000) as i64));
            match health.state {
                CircuitState::HalfOpen if holds_probe => {
                    let until =
                        (now + Duration::seconds(OPEN_SECS)).max(retry_until.unwrap_or(now));
                    Some(health.opened(until, class_name))
                }
                CircuitState::HalfOpen => None,
                CircuitState::Open => match retry_until {
                    Some(until) if health.open_until.is_none_or(|open| open < until) => {
                        Some(health.opened(until, class_name))
                    }
                    _ => None,
                },
                CircuitState::Closed => {
                    let in_window = health.window_started_at.is_some_and(|started| {
                        now - started <= Duration::seconds(FAILURE_WINDOW_SECS)
                    });
                    let (failures, window) = if in_window {
                        (health.failures + 1, health.window_started_at)
                    } else {
                        (1, Some(now))
                    };
                    if failures >= FAILURES_TO_OPEN {
                        let until =
                            (now + Duration::seconds(OPEN_SECS)).max(retry_until.unwrap_or(now));
                        Some(health.opened(until, class_name))
                    } else if let Some(until) = retry_until {
                        Some(health.opened(until, class_name))
                    } else {
                        Some(Health {
                            failures,
                            window_started_at: window,
                            last_error_class: class_name,
                            ..health.clone()
                        })
                    }
                }
            }
        }
    }
}

/// A credit-exhausted circuit never shortens an existing longer opening.
fn longest(health: &Health, until: DateTime<Utc>) -> DateTime<Utc> {
    match (health.state, health.open_until) {
        (CircuitState::Open, Some(open)) if open > until => open,
        _ => until,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 9, 22, 0, 0).unwrap()
    }

    fn fail(h: &Health, target: &str, class: ErrorClass, at: DateTime<Utc>) -> Health {
        on_failure(h, target, class, 0, Uuid::nil(), at).unwrap_or_else(|| h.clone())
    }

    #[test]
    fn three_failures_within_a_minute_open_for_five_minutes() {
        let h0 = Health::closed();
        let h1 = fail(&h0, "primary", ErrorClass::Http5xx, now());
        let h2 = fail(
            &h1,
            "primary",
            ErrorClass::Timeout,
            now() + Duration::seconds(30),
        );
        assert_eq!(h2.state, CircuitState::Closed);
        assert_eq!(h2.failures, 2);
        let h3 = fail(
            &h2,
            "primary",
            ErrorClass::Network,
            now() + Duration::seconds(59),
        );
        assert_eq!(h3.state, CircuitState::Open);
        assert_eq!(
            h3.open_until,
            Some(now() + Duration::seconds(59) + Duration::seconds(OPEN_SECS))
        );
    }

    #[test]
    fn failures_outside_the_window_start_a_new_one() {
        let h1 = fail(&Health::closed(), "secondary", ErrorClass::Http5xx, now());
        let h2 = fail(
            &h1,
            "secondary",
            ErrorClass::Http5xx,
            now() + Duration::seconds(10),
        );
        let h3 = fail(
            &h2,
            "secondary",
            ErrorClass::Http5xx,
            now() + Duration::seconds(75),
        );
        assert_eq!(h3.state, CircuitState::Closed);
        assert_eq!(h3.failures, 1);
    }

    #[test]
    fn quality_failures_do_not_touch_a_closed_circuit() {
        assert_eq!(
            on_failure(
                &Health::closed(),
                "primary",
                ErrorClass::InvalidOutput,
                0,
                Uuid::nil(),
                now()
            ),
            None
        );
    }

    #[test]
    fn rate_limit_with_retry_after_opens_at_least_that_long() {
        let h = on_failure(
            &Health::closed(),
            "primary",
            ErrorClass::RateLimited,
            120_000,
            Uuid::nil(),
            now(),
        )
        .unwrap();
        assert_eq!(h.state, CircuitState::Open);
        assert_eq!(h.open_until, Some(now() + Duration::seconds(120)));
    }

    #[test]
    fn a_daily_cap_opens_until_the_next_utc_day() {
        let h = fail(
            &Health::closed(),
            "secondary",
            ErrorClass::CreditExhausted,
            now(),
        );
        assert_eq!(h.state, CircuitState::Open);
        assert_eq!(
            h.open_until,
            Some(Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap())
        );
        let probe = admit(
            &h,
            now() + Duration::hours(1),
            Uuid::nil(),
            Duration::seconds(60),
        );
        assert_eq!(probe, Admission::Blocked);
    }

    #[test]
    fn prepaid_credit_exhaustion_opens_one_hour_then_one_probe() {
        let h = fail(
            &Health::closed(),
            "primary",
            ErrorClass::CreditExhausted,
            now(),
        );
        assert_eq!(h.open_until, Some(now() + Duration::hours(1)));
        let ttl = Duration::seconds(60);
        assert_eq!(
            admit(&h, now() + Duration::minutes(59), Uuid::nil(), ttl),
            Admission::Blocked
        );
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        let later = now() + Duration::minutes(61);
        let Admission::Probe(half) = admit(&h, later, first, ttl) else {
            panic!("the first caller after an hour takes the probe");
        };
        assert_eq!(half.state, CircuitState::HalfOpen);
        assert_eq!(admit(&half, later, second, ttl), Admission::Blocked);
        // Only the holder's success closes the circuit.
        assert_eq!(on_success(&half, second), None);
        assert_eq!(on_success(&half, first), Some(Health::closed()));
    }

    #[test]
    fn a_failed_probe_reopens_and_an_expired_probe_is_free_again() {
        let token = Uuid::from_u128(7);
        let ttl = Duration::seconds(30);
        let open = Health::closed().opened(now(), None);
        let Admission::Probe(half) = admit(&open, now(), token, ttl) else {
            panic!("open past open_until gives a probe");
        };
        let reopened =
            on_failure(&half, "primary", ErrorClass::Overloaded, 0, token, now()).unwrap();
        assert_eq!(reopened.state, CircuitState::Open);
        assert_eq!(
            reopened.open_until,
            Some(now() + Duration::seconds(OPEN_SECS))
        );
        // A probe holder that vanished frees the probe after its ttl.
        let other = Uuid::from_u128(8);
        assert!(matches!(
            admit(&half, now() + Duration::seconds(31), other, ttl),
            Admission::Probe(_)
        ));
        // A quality failure of the probe holder releases the probe.
        let released = on_failure(&half, "primary", ErrorClass::Refusal, 0, token, now()).unwrap();
        assert_eq!(released.state, CircuitState::HalfOpen);
        assert_eq!(released.probe_token, None);
        assert!(matches!(
            admit(&released, now(), other, ttl),
            Admission::Probe(_)
        ));
    }
}
