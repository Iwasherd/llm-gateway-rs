//! Adapters that implement application ports: Postgres (sqlx), provider
//! clients and Prometheus metrics.

pub mod metrics;
pub mod postgres;
pub mod providers;
