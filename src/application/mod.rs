//! Use cases and the ports (traits) they depend on: admission, routing,
//! the async workers, the recovery sweep. Depends on `domain` only.

pub mod admission;
pub mod asynchronous;
mod bookkeeping;
pub mod detached;
pub mod executor;
pub mod gateway;
mod lease;
mod ledger;
pub mod ports;
mod preflight;
mod provider_call;
mod provider_port;
pub mod query;
pub mod run;
pub mod sweep;
pub mod telemetry;

pub use admission::Submission;
pub use asynchronous::{Disposition, SubmitOutcome};
pub use gateway::{Gateway, Ports, Settings, UseCaseError};
pub use query::{GetOutcome, Status};
pub use run::RunOutcome;
