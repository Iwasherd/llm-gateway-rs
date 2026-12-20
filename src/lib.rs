//! An LLM gateway: admission, routing of each operation through ordered
//! route steps with fallback, budgets and daily quotas, circuit breakers,
//! idempotency by a canonical request hash, and an async job queue.
//!
//! Layers point inward: `interface` and `infrastructure` depend on
//! `application` (use cases and ports), which depends on `domain` (pure
//! rules). `bootstrap` is the composition root.

pub mod application;
pub mod bootstrap;
pub mod domain;
pub mod infrastructure;
pub mod interface;
pub mod proto;
