//! Routes, skip reasons and fallback reasons.
//!
//! Pure vocabulary: the names here are the exact strings of the `ai` schema
//! CHECK constraints (`ai.route_steps.route`, `ai.request_skips.reason`,
//! `ai.usage_events.fallback_reason`).
//!
//! A route is a provider *slot*, not a vendor. A deployment binds each slot to
//! a provider adapter (an HTTP API, a self-hosted model, a mock). The set is
//! closed on purpose: it keeps the database CHECK constraints, the circuit
//! targets and the metric labels bounded. Adding a slot is one variant here
//! plus one migration.

use std::fmt;

use super::error_class::ErrorClass;

/// One step kind of an operation's route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Route {
    /// A paid API; the first choice of most demo operations.
    Primary,
    /// A second paid API, used as fallback or as the cheap lane.
    Secondary,
    /// A self-hosted model: free, so it reserves no budget.
    Local,
}

/// The paid provider whose money a route spends (`ai.budgets.provider`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BudgetProvider {
    Primary,
    Secondary,
}

impl BudgetProvider {
    pub fn db_name(self) -> &'static str {
        match self {
            BudgetProvider::Primary => "primary",
            BudgetProvider::Secondary => "secondary",
        }
    }

    pub fn from_db_name(name: &str) -> Option<BudgetProvider> {
        match name {
            "primary" => Some(BudgetProvider::Primary),
            "secondary" => Some(BudgetProvider::Secondary),
            _ => None,
        }
    }
}

impl Route {
    pub const ALL: [Route; 3] = [Route::Primary, Route::Secondary, Route::Local];

    pub fn db_name(self) -> &'static str {
        match self {
            Route::Primary => "primary",
            Route::Secondary => "secondary",
            Route::Local => "local",
        }
    }

    pub fn from_db_name(name: &str) -> Option<Route> {
        Route::ALL.into_iter().find(|route| route.db_name() == name)
    }

    /// `ai.provider_health.target` of the route (one circuit per route).
    pub fn health_target(self) -> &'static str {
        self.db_name()
    }

    /// The `ai.model_prices.provider` that prices this route's model.
    pub fn price_provider(self) -> &'static str {
        self.db_name()
    }

    /// Routes that spend money and therefore reserve budget.
    pub fn budget_provider(self) -> Option<BudgetProvider> {
        match self {
            Route::Primary => Some(BudgetProvider::Primary),
            Route::Secondary => Some(BudgetProvider::Secondary),
            Route::Local => None,
        }
    }
}

impl fmt::Display for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.db_name())
    }
}

/// Why a route step was not tried (first match wins, in this order of the
/// preflight).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SkipReason {
    /// Less time is left than the step needs.
    Deadline,
    /// The request carries images and the step takes none.
    ImagesUnsupported,
    /// The circuit of the route is open, or the route has no provider.
    Outage,
    /// A budget scope has no room for the estimate.
    Budget,
    /// The subject used up its daily quota on this route.
    DailyLimit,
}

impl SkipReason {
    pub fn db_name(self) -> &'static str {
        match self {
            SkipReason::Deadline => "deadline",
            SkipReason::ImagesUnsupported => "images_unsupported",
            SkipReason::Outage => "outage",
            SkipReason::Budget => "budget",
            SkipReason::DailyLimit => "daily_limit",
        }
    }

    pub fn as_fallback(self) -> FallbackReason {
        match self {
            SkipReason::Deadline => FallbackReason::Deadline,
            SkipReason::ImagesUnsupported => FallbackReason::ImagesUnsupported,
            SkipReason::Outage => FallbackReason::Outage,
            SkipReason::Budget => FallbackReason::Budget,
            SkipReason::DailyLimit => FallbackReason::DailyLimit,
        }
    }
}

/// Why an attempt is not on the operation's first route
/// (`ai.usage_events.fallback_reason`, `ai.request_attempts.fallback_reason`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FallbackReason {
    Budget,
    DailyLimit,
    Outage,
    Timeout,
    InvalidOutput,
    Deadline,
    ImagesUnsupported,
    Sticky,
}

impl FallbackReason {
    pub fn db_name(self) -> &'static str {
        match self {
            FallbackReason::Budget => "budget",
            FallbackReason::DailyLimit => "daily_limit",
            FallbackReason::Outage => "outage",
            FallbackReason::Timeout => "timeout",
            FallbackReason::InvalidOutput => "invalid_output",
            FallbackReason::Deadline => "deadline",
            FallbackReason::ImagesUnsupported => "images_unsupported",
            FallbackReason::Sticky => "sticky",
        }
    }

    /// The reason a failed attempt gives the next one. Availability problems
    /// are an outage; a slow answer is a timeout; a bad answer is invalid
    /// output.
    pub fn from_failure(class: ErrorClass) -> FallbackReason {
        match class {
            ErrorClass::Timeout => FallbackReason::Timeout,
            ErrorClass::InvalidOutput | ErrorClass::EmptyReply => FallbackReason::InvalidOutput,
            _ => FallbackReason::Outage,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_names_round_trip() {
        for route in Route::ALL {
            assert_eq!(Route::from_db_name(route.db_name()), Some(route));
        }
        assert_eq!(Route::from_db_name("api"), None);
    }

    #[test]
    fn only_the_paid_routes_spend_money() {
        assert_eq!(
            Route::Primary.budget_provider(),
            Some(BudgetProvider::Primary)
        );
        assert_eq!(
            Route::Secondary.budget_provider(),
            Some(BudgetProvider::Secondary)
        );
        assert_eq!(Route::Local.budget_provider(), None);
        for provider in [BudgetProvider::Primary, BudgetProvider::Secondary] {
            assert_eq!(
                BudgetProvider::from_db_name(provider.db_name()),
                Some(provider)
            );
        }
    }

    #[test]
    fn failure_reasons_map_to_the_ledger_vocabulary() {
        let reason = |class| FallbackReason::from_failure(class).db_name();
        assert_eq!(reason(ErrorClass::Timeout), "timeout");
        assert_eq!(reason(ErrorClass::Overloaded), "outage");
        assert_eq!(reason(ErrorClass::CreditExhausted), "outage");
        assert_eq!(reason(ErrorClass::InvalidOutput), "invalid_output");
        assert_eq!(
            SkipReason::DailyLimit.as_fallback().db_name(),
            "daily_limit"
        );
    }
}
