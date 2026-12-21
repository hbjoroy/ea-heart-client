//! Authenticated Heart v2 external jobs and their leased worker dispatcher.

mod client;
mod dispatcher;
#[cfg(feature = "rustls")]
mod identity;

pub use client::{
    ClaimScope, Completion, ExternalJobsClient, Failure, FailureKind, JobGrant, JobProgress,
    JobState, JsonObject, LeaseTiming, LeaseToken, Outcome, ProgressStep, Receipt, StepStatus,
    WorkerError, WorkerErrorCode, MAX_CLAIM_WAIT,
};
pub use dispatcher::{
    DispatchConfig, DispatchError, ExternalDispatcher, ExternalHandler, HandlerFailure, JobContext,
    LeaseLoss, LeaseLossReason, ProgressReporter,
};
#[cfg(feature = "rustls")]
pub use identity::ClientIdentity;
