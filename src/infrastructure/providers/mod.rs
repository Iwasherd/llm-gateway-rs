//! Provider adapters behind the `Provider` port: a scriptable mock (tests
//! and demo mode) and an HTTP adapter for API-key providers.

pub mod http;
pub mod mock;

pub use http::{HttpProvider, HttpProviderConfig};
pub use mock::{MockProvider, Reply};
