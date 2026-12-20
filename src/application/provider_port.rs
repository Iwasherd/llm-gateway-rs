//! The provider port: what one attempt asks of a provider adapter and what
//! comes back. Re-exported by `ports`.
//!
//! A provider adapter owns everything vendor specific: the HTTP request, the
//! API key, the classification of the answer (`domain::error_class`). The
//! gateway owns everything else: deadlines, circuits, budgets and fallback.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use uuid::Uuid;

use crate::domain::error_class::ErrorClass;
use crate::domain::request::{AiInput, RequestMeta, Usage};
use crate::domain::route::{FallbackReason, Route};
use crate::domain::rules::RouteStep;

/// What a provider is asked to do for one attempt.
#[derive(Clone, Debug)]
pub struct AttemptCall {
    pub request_id: Uuid,
    pub attempt: u32,
    pub operation: String,
    pub channel: String,
    pub step: RouteStep,
    pub max_tokens: u32,
    /// The adapter must give up after this long; the gateway enforces it too.
    pub timeout_ms: u64,
    pub fallback_reason: Option<FallbackReason>,
    pub queue_ms: u64,
    pub meta: Arc<RequestMeta>,
    pub input: Arc<AiInput>,
}

#[derive(Clone, Debug, Default)]
pub struct ProviderSuccess {
    pub answer_text: String,
    pub usage: Usage,
    /// The model that actually served the call (empty: the step's model).
    pub served_model: String,
    pub latency_ms: u64,
    /// The cost the provider itself reported, when it did. Otherwise the
    /// gateway prices the usage with its price table.
    pub cost_micro_usd: Option<u64>,
    /// Provider stop reason, copied to the usage ledger.
    pub stop_reason: Option<String>,
    /// Set when the stop reason makes the answer unusable (cut off at the
    /// token limit, refused). The answer is still billed.
    pub stop_class: Option<ErrorClass>,
}

#[derive(Clone, Debug)]
pub struct ProviderFailure {
    pub class: ErrorClass,
    pub retry_after_ms: u64,
    /// The provider answered. `false` for transport failures and timeouts:
    /// the outcome is unknown (the attempt is `lost`).
    pub answered: bool,
    /// The provider may have been called (and billed). `false` only when the
    /// adapter refused the call itself, or the call never left the gateway.
    pub provider_called: bool,
    pub cost_micro_usd: Option<u64>,
}

impl ProviderFailure {
    /// A failure the provider reported after being called.
    pub fn answered(class: ErrorClass, retry_after_ms: u64) -> Self {
        ProviderFailure {
            class,
            retry_after_ms,
            answered: true,
            provider_called: true,
            cost_micro_usd: None,
        }
    }

    /// No answer: the provider may or may not have run.
    pub fn lost(class: ErrorClass) -> Self {
        ProviderFailure {
            class,
            retry_after_ms: 0,
            answered: false,
            provider_called: true,
            cost_micro_usd: None,
        }
    }

    /// Refused before any provider call (nothing billed, no ledger row).
    pub fn not_called(class: ErrorClass) -> Self {
        ProviderFailure {
            class,
            retry_after_ms: 0,
            answered: true,
            provider_called: false,
            cost_micro_usd: None,
        }
    }
}

pub type ProviderResult = Result<ProviderSuccess, ProviderFailure>;

#[async_trait]
pub trait Provider: Send + Sync {
    /// One complete answer. Dropping the future cancels the call.
    async fn complete(&self, call: &AttemptCall) -> ProviderResult;
}

/// The provider bound to each route. A route without one is "not
/// configured": its steps are skipped as an outage.
#[derive(Clone, Default)]
pub struct Providers {
    by_route: HashMap<Route, Arc<dyn Provider>>,
}

impl Providers {
    pub fn new() -> Providers {
        Providers::default()
    }

    pub fn with(mut self, route: Route, provider: Arc<dyn Provider>) -> Providers {
        self.by_route.insert(route, provider);
        self
    }

    pub fn get(&self, route: Route) -> Option<&Arc<dyn Provider>> {
        self.by_route.get(&route)
    }

    pub fn routes(&self) -> impl Iterator<Item = Route> + '_ {
        self.by_route.keys().copied()
    }
}
