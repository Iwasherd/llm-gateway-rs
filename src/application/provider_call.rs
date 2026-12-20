//! One provider call of an attempt: the executor's limits around the provider
//! port. The call is bounded by the attempt timeout plus a slack and ends at
//! once on a cancel.

use std::time::Duration as StdDuration;

use tokio::sync::watch;

use crate::domain::error_class::ErrorClass;

use super::gateway::Gateway;
use super::ports::{AttemptCall, ProviderFailure, ProviderResult};

/// Slack on top of the attempt timeout before the gateway gives up on a
/// provider adapter that does not enforce it. The adapter is handed the
/// attempt timeout itself, so it times out first and reports what it did;
/// `BOOKKEEPING_MS` (1.5 s) covers the slack.
const CALL_SLACK_MS: u64 = 1_200;

impl Gateway {
    pub(super) async fn call_provider(
        &self,
        call: &AttemptCall,
        cancel: &mut watch::Receiver<bool>,
    ) -> ProviderResult {
        let limit = StdDuration::from_millis(call.timeout_ms + CALL_SLACK_MS);
        let work = async {
            match self.ports.providers.get(call.step.route) {
                Some(provider) => provider.complete(call).await,
                None => Err(ProviderFailure::not_called(ErrorClass::Internal)),
            }
        };
        tokio::select! {
            outcome = tokio::time::timeout(limit, work) => {
                outcome.unwrap_or_else(|_| Err(ProviderFailure::lost(ErrorClass::Timeout)))
            }
            _ = wait_cancel(cancel) => Err(ProviderFailure::lost(ErrorClass::Cancelled)),
        }
    }
}

pub(super) async fn wait_cancel(cancel: &mut watch::Receiver<bool>) {
    loop {
        if *cancel.borrow() {
            return;
        }
        if cancel.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
