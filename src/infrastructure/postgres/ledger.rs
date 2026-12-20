//! The usage ledger (`ai.usage_events`). One idempotent insert per attempt;
//! a trigger rolls its cost up into `ai.spend_totals` in the same statement,
//! so the budget can never see a row without its spend or the other way
//! round.

use async_trait::async_trait;

use crate::application::ports::{LedgerStore, PortResult, UsageRecord};
use crate::domain::request::error_class_db_name;

use super::{PgStore, storage};

fn clamp(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[async_trait]
impl LedgerStore for PgStore {
    async fn record_usage(&self, record: &UsageRecord) -> PortResult<bool> {
        let usage = &record.usage;
        let inserted = sqlx::query(
            "INSERT INTO ai.usage_events (request_id, attempt, operation, channel, route, \
               provider, model, tenant_id, subject_id, fallback_reason, outcome, error_class, \
               usage_reported, input_tokens, cache_read_tokens, cache_write_tokens, \
               output_tokens, reasoning_tokens, cost_micro_usd, cost_basis, pricing_version, \
               stop_reason, latency_ms, queue_ms, prompt_version) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, \
               $17, $18, $19, $20, $21, $22, $23, $24, $25) \
             ON CONFLICT (request_id, attempt) DO NOTHING",
        )
        .bind(record.request_id)
        .bind(record.attempt as i16)
        .bind(&record.operation)
        .bind(&record.channel)
        .bind(record.route.db_name())
        .bind(&record.provider)
        .bind(&record.model)
        .bind(record.tenant_id)
        .bind(record.subject_id)
        .bind(record.fallback_reason.map(|r| r.db_name()))
        .bind(record.outcome)
        .bind(record.error_class.map(error_class_db_name))
        .bind(usage.reported)
        .bind(clamp(usage.input_tokens))
        .bind(clamp(usage.cache_read_tokens))
        .bind(clamp(usage.cache_write_tokens))
        .bind(clamp(usage.output_tokens))
        .bind(clamp(usage.reasoning_tokens))
        .bind(record.cost_micro_usd.map(clamp))
        .bind(record.cost_basis)
        .bind(record.pricing_version.as_deref())
        .bind(
            record
                .stop_reason
                .as_deref()
                .map(|s| s.chars().take(40).collect::<String>()),
        )
        .bind(i32::try_from(record.latency_ms).unwrap_or(i32::MAX))
        .bind(i32::try_from(record.queue_ms).unwrap_or(i32::MAX))
        .bind(&record.prompt_version)
        .execute(&self.pool)
        .await
        .map_err(storage)?;
        Ok(inserted.rows_affected() == 1)
    }
}
