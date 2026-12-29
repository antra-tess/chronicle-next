//! A branchable, time-traveling store of records and states.
//!
//! Everything is in an append-only log; content is stored once, however many versions hold it.
//! See `docs/DESIGN.md`.

mod codec;
pub mod error;
mod field_index;
#[doc(hidden)]
pub mod back;
#[doc(hidden)]
pub mod import;
mod index;
mod log;
#[cfg(feature = "napi-bindings")]
pub mod napi;
mod store;
pub mod subscriptions;
mod tree;
pub mod types;

pub use error::{Result, StoreError};
pub use field_index::FieldIndexKind;
pub use log::RecoveryReport;
pub use store::{AppendedBatch, CompactionSummary, StateInfo, StateSelection, Store, StoreConfig, Tuning};
pub use subscriptions::{
    BranchSummary, DropReason, RecordSummary, StoreEvent, SubscriptionConfig, SubscriptionFilter, SubscriptionHandle, SubscriptionId, SubscriptionManager,
};
pub use types::*;

/// Where callers of the first chronicle find these.
pub mod state {
    pub use crate::field_index::FieldIndexKind;
    pub use crate::store::StateSelection;
}
