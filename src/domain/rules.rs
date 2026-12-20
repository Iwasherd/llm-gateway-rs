//! Operation rules and route steps (`ai.operation_rules`, `ai.route_steps`)
//! and the decisions that depend only on them: deadline clamping, candidate
//! order with stickiness, and the attempt timeout.

use super::route::Route;

/// The scheduling class of an operation. It picks the async queue lane and
/// its concurrency.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Priority {
    Interactive,
    Standard,
    Background,
    Bulk,
}

impl Priority {
    /// Highest first: the order the queue lanes are served in.
    pub const ALL: [Priority; 4] = [
        Priority::Interactive,
        Priority::Standard,
        Priority::Background,
        Priority::Bulk,
    ];

    /// The `ai.requests.priority` value, which is also the lane of `ai.jobs`.
    pub fn db_name(self) -> &'static str {
        match self {
            Priority::Interactive => "interactive",
            Priority::Standard => "standard",
            Priority::Background => "background",
            Priority::Bulk => "bulk",
        }
    }

    pub fn from_db_name(name: &str) -> Option<Priority> {
        Priority::ALL.into_iter().find(|p| p.db_name() == name)
    }

    /// Lower is served first.
    pub fn rank(self) -> i16 {
        match self {
            Priority::Interactive => 0,
            Priority::Standard => 1,
            Priority::Background => 2,
            Priority::Bulk => 3,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteStep {
    pub position: i16,
    pub route: Route,
    pub enabled: bool,
    pub model: String,
    pub max_tokens: u32,
    pub allow_images: bool,
    pub min_remaining_ms: u32,
    pub timeout_ms: Option<u32>,
    pub cache_ttl: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationRule {
    pub operation: String,
    pub channel: String,
    pub priority: Priority,
    pub default_deadline_ms: u32,
    pub max_deadline_ms: u32,
    pub daily_subject_limit: Option<u32>,
    pub daily_limit_route: Option<Route>,
    pub fallback_on_invalid_output: bool,
    /// Every step, ordered by position.
    pub steps: Vec<RouteStep>,
}

impl OperationRule {
    pub fn enabled_steps(&self) -> impl Iterator<Item = &RouteStep> {
        self.steps.iter().filter(|step| step.enabled)
    }

    /// The first enabled step: the operation's first-choice route.
    pub fn first_route(&self) -> Option<Route> {
        self.enabled_steps().next().map(|step| step.route)
    }

    /// Request deadline in ms: the caller's budget (or the rule default),
    /// clamped by the rule maximum and by the gRPC deadline when shorter.
    pub fn deadline_ms(&self, requested_ms: u32, grpc_timeout_ms: Option<u64>) -> u32 {
        let wanted = if requested_ms == 0 {
            self.default_deadline_ms
        } else {
            requested_ms
        };
        let clamped = wanted.min(self.max_deadline_ms);
        match grpc_timeout_ms {
            Some(grpc) if grpc < u64::from(clamped) => grpc as u32,
            _ => clamped,
        }
    }

    /// The daily per-subject limit that applies to `route`, with the plan
    /// override (`QuotaLimits.daily_subject_limit`).
    pub fn daily_limit_for(&self, route: Route, plan_override: Option<u32>) -> Option<u32> {
        if self.daily_limit_route != Some(route) {
            return None;
        }
        self.daily_subject_limit
            .map(|rule_limit| plan_override.unwrap_or(rule_limit))
    }

    /// Counter key of the per-subject daily limit (`ai.daily_counters`).
    pub fn daily_counter_key(&self, route: Route) -> String {
        format!("{}:{}", self.operation, route.db_name())
    }
}

/// One candidate step in execution order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub step: RouteStep,
    /// The step runs first only because of turn stickiness.
    pub moved_by_sticky: bool,
}

/// Enabled steps by position; a live sticky route that is a candidate moves
/// to the front. Routes already tried by this request (a
/// redelivered job continues its chain) are left out.
pub fn order_candidates(
    rule: &OperationRule,
    sticky: Option<Route>,
    already_tried: &[Route],
) -> Vec<Candidate> {
    let mut candidates: Vec<Candidate> = rule
        .enabled_steps()
        .filter(|step| !already_tried.contains(&step.route))
        .map(|step| Candidate {
            step: step.clone(),
            moved_by_sticky: false,
        })
        .collect();
    if let Some(sticky_route) = sticky
        && let Some(index) = candidates.iter().position(|c| c.step.route == sticky_route)
        && index > 0
    {
        let mut candidate = candidates.remove(index);
        candidate.moved_by_sticky = rule.first_route() != Some(sticky_route);
        candidates.insert(0, candidate);
    }
    candidates
}

/// Time kept back from every attempt for bookkeeping: it must cover the
/// provider call's slack (`provider_call::CALL_SLACK_MS`) plus the database
/// writes that settle the attempt.
pub const BOOKKEEPING_MS: u64 = 1_500;

/// Whether a step can still start with `remaining_ms` left before the
/// request deadline.
pub fn has_time_for(step: &RouteStep, remaining_ms: u64) -> bool {
    remaining_ms >= u64::from(step.min_remaining_ms) && remaining_ms > BOOKKEEPING_MS
}

/// The attempt timeout: what remains minus bookkeeping, capped by the step.
pub fn attempt_timeout_ms(step: &RouteStep, remaining_ms: u64) -> u64 {
    let available = remaining_ms.saturating_sub(BOOKKEEPING_MS);
    match step.timeout_ms {
        Some(cap) => available.min(u64::from(cap)),
        None => available,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn step(position: i16, route: Route, enabled: bool) -> RouteStep {
        RouteStep {
            position,
            route,
            enabled,
            model: match route {
                Route::Primary => "demo-large".into(),
                Route::Secondary => "demo-medium".into(),
                Route::Local => "demo-local".into(),
            },
            max_tokens: 1000,
            allow_images: false,
            min_remaining_ms: 3000,
            timeout_ms: None,
            cache_ttl: "5m".into(),
        }
    }

    pub(crate) fn rule(steps: Vec<RouteStep>) -> OperationRule {
        OperationRule {
            operation: "summarize".into(),
            channel: "default".into(),
            priority: Priority::Standard,
            default_deadline_ms: 120_000,
            max_deadline_ms: 120_000,
            daily_subject_limit: None,
            daily_limit_route: None,
            fallback_on_invalid_output: true,
            steps,
        }
    }

    fn routes(candidates: &[Candidate]) -> Vec<Route> {
        candidates.iter().map(|c| c.step.route).collect()
    }

    #[test]
    fn deadline_uses_default_then_clamps() {
        let rule = rule(vec![]);
        assert_eq!(rule.deadline_ms(0, None), 120_000);
        assert_eq!(rule.deadline_ms(30_000, None), 30_000);
        assert_eq!(rule.deadline_ms(900_000, None), 120_000);
        assert_eq!(rule.deadline_ms(30_000, Some(10_000)), 10_000);
        assert_eq!(rule.deadline_ms(30_000, Some(60_000)), 30_000);
    }

    #[test]
    fn disabled_steps_are_not_candidates() {
        let rule = rule(vec![
            step(1, Route::Primary, false),
            step(2, Route::Secondary, true),
            step(3, Route::Local, true),
        ]);
        assert_eq!(
            routes(&order_candidates(&rule, None, &[])),
            vec![Route::Secondary, Route::Local]
        );
        assert_eq!(rule.first_route(), Some(Route::Secondary));
    }

    #[test]
    fn sticky_route_moves_first_and_is_marked() {
        let rule = rule(vec![
            step(1, Route::Primary, true),
            step(2, Route::Secondary, true),
            step(3, Route::Local, true),
        ]);
        let ordered = order_candidates(&rule, Some(Route::Local), &[]);
        assert_eq!(
            routes(&ordered),
            vec![Route::Local, Route::Primary, Route::Secondary]
        );
        assert!(ordered[0].moved_by_sticky);
        assert!(!ordered[1].moved_by_sticky);
    }

    #[test]
    fn sticky_on_the_first_route_or_a_disabled_route_changes_nothing() {
        let rule = rule(vec![
            step(1, Route::Primary, true),
            step(2, Route::Secondary, true),
            step(3, Route::Local, false),
        ]);
        let first = order_candidates(&rule, Some(Route::Primary), &[]);
        assert_eq!(routes(&first), vec![Route::Primary, Route::Secondary]);
        assert!(!first[0].moved_by_sticky);
        let disabled = order_candidates(&rule, Some(Route::Local), &[]);
        assert_eq!(routes(&disabled), vec![Route::Primary, Route::Secondary]);
    }

    #[test]
    fn tried_routes_are_left_out() {
        let rule = rule(vec![
            step(1, Route::Primary, true),
            step(2, Route::Secondary, true),
        ]);
        assert_eq!(
            routes(&order_candidates(&rule, None, &[Route::Primary])),
            vec![Route::Secondary]
        );
    }

    #[test]
    fn attempt_timeout_keeps_bookkeeping_and_the_step_cap() {
        let mut capped = step(1, Route::Primary, true);
        assert_eq!(attempt_timeout_ms(&capped, 10_000), 8_500);
        capped.timeout_ms = Some(4_000);
        assert_eq!(attempt_timeout_ms(&capped, 10_000), 4_000);
        assert!(has_time_for(&capped, 3_000));
        assert!(!has_time_for(&capped, 2_999));
    }

    #[test]
    fn daily_limit_applies_only_on_its_route_with_plan_override() {
        let mut rule = rule(vec![]);
        rule.operation = "chat_reply".into();
        rule.daily_subject_limit = Some(20);
        rule.daily_limit_route = Some(Route::Primary);
        assert_eq!(rule.daily_limit_for(Route::Primary, None), Some(20));
        assert_eq!(rule.daily_limit_for(Route::Primary, Some(100)), Some(100));
        assert_eq!(rule.daily_limit_for(Route::Secondary, Some(100)), None);
        assert_eq!(rule.daily_counter_key(Route::Primary), "chat_reply:primary");
    }
}
