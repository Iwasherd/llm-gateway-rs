//! The `llmgw.v1` contract: generated types and their mapping to the domain.
//! Data only; used by the gRPC interface and by the infrastructure adapters
//! (the job queue stores `AsyncJob` bodies).

pub mod canonical;
pub mod convert;

/// Generated types of `proto/llmgw/v1/*.proto`.
pub mod pb {
    #![allow(clippy::all, clippy::pedantic, missing_docs)]
    tonic::include_proto!("llmgw.v1");
}
