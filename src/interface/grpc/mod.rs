//! gRPC boundary: the LlmGateway service, the bearer-token caller policy and
//! the canonical input hash.

pub use crate::proto::canonical;
pub mod service;

/// Generated types of `proto/llmgw/v1/*.proto` (re-exported from
/// `crate::proto`, shared with the infrastructure adapters).
pub use crate::proto::pb;

pub use crate::proto::convert::{error_class_from_proto, error_class_to_proto};
