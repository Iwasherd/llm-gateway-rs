//! The routing configuration read from `ai.operation_rules`,
//! `ai.route_steps` and `ai.model_prices`, versioned by `ai.config_version`.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use sqlx::Row;

use crate::application::ports::{ConfigSnapshot, ConfigSource, PortResult};
use crate::domain::budget::Price;
use crate::domain::rules::{OperationRule, Priority, RouteStep};

use super::{PgStore, bad, route_of, storage};

#[async_trait]
impl ConfigSource for PgStore {
    async fn version(&self) -> PortResult<i64> {
        sqlx::query_scalar("SELECT version FROM ai.config_version WHERE singleton")
            .fetch_one(&self.pool)
            .await
            .map_err(storage)
    }

    async fn load(&self) -> PortResult<ConfigSnapshot> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        // One snapshot of the three tables and the version.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        let version: i64 =
            sqlx::query_scalar("SELECT version FROM ai.config_version WHERE singleton")
                .fetch_one(&mut *tx)
                .await
                .map_err(storage)?;
        let step_rows = sqlx::query(
            "SELECT operation, position, route, enabled, model, max_tokens, \
             allow_images, min_remaining_ms, timeout_ms, cache_ttl \
             FROM ai.route_steps ORDER BY operation, position",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        let mut steps: HashMap<String, Vec<RouteStep>> = HashMap::new();
        for row in &step_rows {
            let route: String = row.try_get("route").map_err(storage)?;
            let step = RouteStep {
                position: row.try_get("position").map_err(storage)?,
                route: route_of(&route)?,
                enabled: row.try_get("enabled").map_err(storage)?,
                model: row.try_get("model").map_err(storage)?,
                max_tokens: row.try_get::<i32, _>("max_tokens").map_err(storage)?.max(1) as u32,
                allow_images: row.try_get("allow_images").map_err(storage)?,
                min_remaining_ms: row
                    .try_get::<i32, _>("min_remaining_ms")
                    .map_err(storage)?
                    .max(0) as u32,
                timeout_ms: row
                    .try_get::<Option<i32>, _>("timeout_ms")
                    .map_err(storage)?
                    .map(|v| v.max(0) as u32),
                cache_ttl: row.try_get("cache_ttl").map_err(storage)?,
            };
            let operation: String = row.try_get("operation").map_err(storage)?;
            steps.entry(operation).or_default().push(step);
        }
        let rule_rows = sqlx::query(
            "SELECT operation, channel, priority, default_deadline_ms, max_deadline_ms, \
             daily_subject_limit, daily_limit_route, fallback_on_invalid_output \
             FROM ai.operation_rules",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        let mut rules = HashMap::new();
        for row in &rule_rows {
            let operation: String = row.try_get("operation").map_err(storage)?;
            let priority: String = row.try_get("priority").map_err(storage)?;
            let limit_route: Option<String> = row.try_get("daily_limit_route").map_err(storage)?;
            let rule = OperationRule {
                channel: row.try_get("channel").map_err(storage)?,
                priority: Priority::from_db_name(&priority)
                    .ok_or_else(|| bad("priority", &priority))?,
                default_deadline_ms: row
                    .try_get::<i32, _>("default_deadline_ms")
                    .map_err(storage)? as u32,
                max_deadline_ms: row.try_get::<i32, _>("max_deadline_ms").map_err(storage)? as u32,
                daily_subject_limit: row
                    .try_get::<Option<i32>, _>("daily_subject_limit")
                    .map_err(storage)?
                    .map(|v| v.max(0) as u32),
                daily_limit_route: limit_route.as_deref().map(route_of).transpose()?,
                fallback_on_invalid_output: row
                    .try_get("fallback_on_invalid_output")
                    .map_err(storage)?,
                steps: steps.remove(&operation).unwrap_or_default(),
                operation: operation.clone(),
            };
            rules.insert(operation, Arc::new(rule));
        }
        let price_rows = sqlx::query(
            "SELECT DISTINCT ON (provider, model) provider, model, \
             input_usd_per_mtok::float8 AS input, cache_read_usd_per_mtok::float8 AS cache_read, \
             cache_write_5m_usd_per_mtok::float8 AS cache_write_5m, \
             cache_write_1h_usd_per_mtok::float8 AS cache_write_1h, \
             output_usd_per_mtok::float8 AS output, long_prompt_above, \
             long_input_usd_per_mtok::float8 AS long_input, \
             long_output_usd_per_mtok::float8 AS long_output, pricing_version \
             FROM ai.model_prices WHERE effective_from <= (now() AT TIME ZONE 'UTC')::date \
             ORDER BY provider, model, effective_from DESC",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        let mut prices = HashMap::new();
        for row in &price_rows {
            let key = (
                row.try_get::<String, _>("provider").map_err(storage)?,
                row.try_get::<String, _>("model").map_err(storage)?,
            );
            let price = Price {
                input: row.try_get("input").map_err(storage)?,
                cache_read: row.try_get("cache_read").map_err(storage)?,
                cache_write_5m: row.try_get("cache_write_5m").map_err(storage)?,
                cache_write_1h: row.try_get("cache_write_1h").map_err(storage)?,
                output: row.try_get("output").map_err(storage)?,
                long_prompt_above: row
                    .try_get::<Option<i32>, _>("long_prompt_above")
                    .map_err(storage)?
                    .map(|v| v.max(0) as u64),
                long_input: row.try_get("long_input").map_err(storage)?,
                long_output: row.try_get("long_output").map_err(storage)?,
                pricing_version: row.try_get("pricing_version").map_err(storage)?,
            };
            prices.insert(key, price);
        }
        tx.commit().await.map_err(storage)?;
        Ok(ConfigSnapshot {
            version,
            rules,
            prices,
        })
    }
}
