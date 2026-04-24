use {
    agave_scheduler_bindings::worker_message_types::{CheckResponse, ExecutionResponse},
    agave_scheduling_utils::bridge::WorkerAction,
    solana_pubkey::Pubkey,
};

use crate::out_batch::TxId;

/// What kind of response the worker produced for this tx.
#[derive(Debug, Clone, Copy)]
pub enum WorkerOutcome<'a> {
    /// The worker did not attempt processing (e.g. `max_working_slot` exceeded).
    Unprocessed,
    /// CHECK-mode response. If `resolved_pubkeys` is `Some`, it is borrowed from
    /// the bridge-owned allocation; strategies must copy what they need.
    Check {
        response: CheckResponse,
        resolved_pubkeys: Option<&'a [Pubkey]>,
    },
    /// EXECUTE-mode response.
    Execute(ExecutionResponse),
}

/// Strategy-facing view of a single tx's worker response.
#[derive(Debug, Clone, Copy)]
pub struct WorkerResponseView<'a> {
    pub tx_id: TxId,
    pub outcome: WorkerOutcome<'a>,
}

impl<'a> WorkerResponseView<'a> {
    /// Constructed by the runner from the bridge's `WorkerResponse<'_, StrategyMeta>`.
    pub fn from_action(tx_id: TxId, action: &'a WorkerAction<'a>) -> Self {
        let outcome = match action {
            WorkerAction::Unprocessed => WorkerOutcome::Unprocessed,
            WorkerAction::Check(resp, ptr) => WorkerOutcome::Check {
                response: *resp,
                resolved_pubkeys: ptr.map(|p| p.as_slice()),
            },
            WorkerAction::Execute(resp) => WorkerOutcome::Execute(*resp),
        };
        Self { tx_id, outcome }
    }

    pub fn was_included(&self) -> bool {
        matches!(
            self.outcome,
            WorkerOutcome::Execute(ExecutionResponse {
                not_included_reason: agave_scheduler_bindings::worker_message_types::not_included_reasons::NONE,
                ..
            })
        )
    }
}
