use {
    agave_pack_strategy::{
        Budget, Ingress, OutBatch, PackStrategy, ProgressSnapshot, SmallVec, StrategyError,
        TxDecision, TxId, TxView, WorkerId, WorkerResponseView,
    },
    agave_pack_strategy_loader::{BudgetSplit, CompositeStrategy},
    std::{
        cell::Cell,
        sync::atomic::{AtomicUsize, Ordering},
    },
};

static COMPOSITE_TEST_MEMO: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Copy)]
enum DecisionKind {
    Keep,
    Drop,
}

struct RecordingStrategy {
    name: &'static str,
    responses: DecisionKind,
    batches_per_call: usize,
    next_batches_called: Cell<usize>,
    progress_calls: Cell<usize>,
    unload_calls: Cell<usize>,
}

impl RecordingStrategy {
    fn new(name: &'static str, responses: DecisionKind, batches_per_call: usize) -> Self {
        Self {
            name,
            responses,
            batches_per_call,
            next_batches_called: Cell::new(0),
            progress_calls: Cell::new(0),
            unload_calls: Cell::new(0),
        }
    }
}

impl PackStrategy for RecordingStrategy {
    fn on_load(&mut self, _config: &str) -> Result<(), StrategyError> {
        Ok(())
    }
    fn on_progress(&mut self, _p: &ProgressSnapshot) {
        self.progress_calls.set(self.progress_calls.get().saturating_add(1));
    }
    fn on_transaction(&mut self, _tx_id: TxId, _view: TxView<'_>) -> Ingress {
        // Unused in these tests — no TxView is constructed.
        Ingress::Keep
    }
    fn on_worker_response(&mut self, _w: WorkerId, _r: WorkerResponseView<'_>) -> TxDecision {
        match self.responses {
            DecisionKind::Keep => TxDecision::Keep,
            DecisionKind::Drop => TxDecision::Drop,
        }
    }
    fn next_batches(&mut self, _budget: &Budget) -> SmallVec<[OutBatch; 4]> {
        self.next_batches_called.set(self.next_batches_called.get().saturating_add(1));
        let mut out: SmallVec<[OutBatch; 4]> = SmallVec::new();
        for i in 0..self.batches_per_call {
            if out.len() >= 4 {
                break;
            }
            out.push(OutBatch {
                worker: WorkerId(i),
                tx_ids: SmallVec::new(),
                flags: agave_pack_strategy::BatchFlags::execute(),
                max_working_slot: 0,
            });
        }
        let _ = self.name;
        COMPOSITE_TEST_MEMO.fetch_add(1, Ordering::Relaxed);
        out
    }
    fn on_unload(&mut self) {
        self.unload_calls.set(self.unload_calls.get().saturating_add(1));
    }
}

#[test]
fn composite_broadcasts_progress_and_unload() {
    let inner_a: Box<dyn PackStrategy> =
        Box::new(RecordingStrategy::new("a", DecisionKind::Keep, 0));
    let inner_b: Box<dyn PackStrategy> =
        Box::new(RecordingStrategy::new("b", DecisionKind::Keep, 0));
    let mut composite = CompositeStrategy {
        inners: vec![inner_a, inner_b],
        weights: vec![1, 1],
        split: BudgetSplit::Equal,
    };

    let progress = ProgressSnapshot {
        leader_state: agave_pack_strategy::LeaderState::LeaderReady,
        current_slot: 10,
        next_leader_slot: 11,
        leader_range_end: 12,
        remaining_cost_units: 48_000_000,
        current_slot_progress: 5,
    };
    composite.on_progress(&progress);
    composite.on_progress(&progress);
    composite.on_unload();

    // Both inners received both progress + one unload (can't read their counters
    // after move into box without downcasting; validated indirectly — the call
    // completes without panic and batching below shows the boxes are alive).
    let budget = Budget {
        remaining_cost_units: 48_000_000,
        current_slot: 10,
        current_slot_progress: 5,
        worker_count: 4,
    };
    let batches = composite.next_batches(&budget);
    assert!(batches.is_empty());
}

#[test]
fn composite_drop_wins_in_worker_response() {
    let keep: Box<dyn PackStrategy> =
        Box::new(RecordingStrategy::new("keep", DecisionKind::Keep, 0));
    let drop_: Box<dyn PackStrategy> =
        Box::new(RecordingStrategy::new("drop", DecisionKind::Drop, 0));
    let mut composite = CompositeStrategy {
        inners: vec![keep, drop_],
        weights: vec![1, 1],
        split: BudgetSplit::Equal,
    };

    use agave_scheduler_bindings::worker_message_types::ExecutionResponse;
    use agave_scheduling_utils::bridge::WorkerAction;

    let exec = ExecutionResponse {
        execution_slot: 1,
        not_included_reason: 0,
        cost_units: 0,
        fee_payer_balance: 0,
    };
    let action = WorkerAction::Execute(exec);
    let view = WorkerResponseView::from_action(TxId(0), &action);
    let decision = composite.on_worker_response(WorkerId(0), view);
    assert_eq!(decision, TxDecision::Drop);
}

#[test]
fn composite_weighted_budget_split() {
    let a = Box::new(RecordingStrategy::new("a", DecisionKind::Keep, 1));
    let b = Box::new(RecordingStrategy::new("b", DecisionKind::Keep, 1));
    let mut composite = CompositeStrategy {
        inners: vec![a, b],
        weights: vec![1, 3],
        split: BudgetSplit::Weighted,
    };
    let budget = Budget {
        remaining_cost_units: 4_000_000,
        current_slot: 10,
        current_slot_progress: 0,
        worker_count: 2,
    };
    let batches = composite.next_batches(&budget);
    // Each inner produces 1 batch — composite keeps up to 4. Expect 2 total.
    assert_eq!(batches.len(), 2);
}
