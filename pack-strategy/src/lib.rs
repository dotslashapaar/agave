//! Trait and types for pluggable Agave pack strategies.
//!
//! A strategy receives transactions and leader-state updates from the Agave
//! validator (via [`agave-scheduler-bindings`] shared-memory IPC) and emits
//! batches to be dispatched to worker threads. The runner binary
//! (`agave-external-scheduler`) owns the bridge and drives the event loop;
//! strategies only see the stable surface defined here.
//!
//! # Threading
//!
//! All trait methods are called serially from the runner's single hot-loop
//! thread. A strategy may spawn internal worker threads (e.g. for scoring)
//! and communicate with them via channels, but must not expect re-entrant
//! trait calls.
//!
//! # Backpressure
//!
//! `on_transaction` must be O(1) with small constants. Agave's `tpu_to_pack`
//! producer silently drops packets if the consumer can't keep up; any RPC or
//! blocking work belongs in a background thread the strategy owns.
//!
//! [`agave-scheduler-bindings`]: https://docs.rs/agave-scheduler-bindings

#![cfg(feature = "agave-unstable-api")]

pub mod budget;
pub mod error;
pub mod ffi;
pub mod ingress;
pub mod out_batch;
pub mod progress;
pub mod tx_view;
pub mod worker_response;

// Re-export `TxDecision` from the bridge so strategies don't need to depend
// on `agave-scheduling-utils` directly just for this enum.
pub use agave_scheduling_utils::bridge::TxDecision;
pub use smallvec::SmallVec;

pub use crate::{
    budget::Budget,
    error::StrategyError,
    ingress::Ingress,
    out_batch::{BatchFlags, BatchMode, OutBatch, TxId, WorkerId},
    progress::{LeaderState, ProgressSnapshot},
    tx_view::TxView,
    worker_response::{WorkerOutcome, WorkerResponseView},
};

/// A pluggable block-packing strategy. Implementors are typically shipped as
/// `cdylib` plugins loaded by `agave-external-scheduler`.
pub trait PackStrategy: Send + 'static {
    /// Called once after the runner constructs the strategy instance. `config`
    /// is the strategy-specific JSON5-parsed blob from `plugin-config.json`.
    fn on_load(&mut self, config: &str) -> Result<(), StrategyError>;

    /// Leader state / slot-progress update. Strategies typically use this for
    /// per-slot state resets (clear priority queues, refresh budgets, etc).
    fn on_progress(&mut self, progress: &ProgressSnapshot);

    /// Called once per incoming TPU transaction. Decide whether to keep it
    /// for packing ([`Ingress::Keep`]), drop it immediately ([`Ingress::Drop`]),
    /// or let the runner dispatch it directly ([`Ingress::Forward`], typically
    /// for votes).
    fn on_transaction(&mut self, tx_id: TxId, view: TxView<'_>) -> Ingress;

    /// Called when a worker returns a CHECK or EXECUTE response for a tx the
    /// strategy previously `Keep`-ed. Strategies that intend to retry a tx in
    /// a later slot return `Keep`; otherwise `Drop` — returning `Keep`
    /// indefinitely pins any attached ALT-resolved pubkey allocation and is
    /// therefore backstopped by the runner's TTL eviction.
    fn on_worker_response(
        &mut self,
        worker: WorkerId,
        resp: WorkerResponseView<'_>,
    ) -> TxDecision;

    /// Called every hot-loop iteration while `progress.leader_state ==
    /// LeaderReady`. Strategies emit zero or more batches; the runner
    /// translates `tx_ids` back into the bridge's native `TransactionKey`
    /// before calling `bridge.schedule`.
    fn next_batches(&mut self, budget: &Budget) -> SmallVec<[OutBatch; 4]>;

    /// Optional teardown hook.
    fn on_unload(&mut self) {}
}
