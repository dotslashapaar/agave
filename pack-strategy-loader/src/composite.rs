// stub — implemented after pack-strategy compiles cleanly
use {
    agave_pack_strategy::{
        Budget, Ingress, OutBatch, PackStrategy, ProgressSnapshot, SmallVec, StrategyError,
        TxDecision, TxId, TxView, WorkerId, WorkerResponseView,
    },
    serde::Deserialize,
};

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetSplit {
    #[default]
    Equal,
    Weighted,
    PriorityOrder,
}

pub struct CompositeStrategy {
    pub inners: Vec<Box<dyn PackStrategy>>,
    pub weights: Vec<u32>,
    pub split: BudgetSplit,
}

impl PackStrategy for CompositeStrategy {
    fn on_load(&mut self, _config: &str) -> Result<(), StrategyError> {
        Ok(())
    }

    fn on_progress(&mut self, progress: &ProgressSnapshot) {
        for inner in &mut self.inners {
            inner.on_progress(progress);
        }
    }

    fn on_transaction(&mut self, tx_id: TxId, view: TxView<'_>) -> Ingress {
        // Drop wins, then Forward, then Keep.
        let mut any_forward = false;
        for inner in &mut self.inners {
            match inner.on_transaction(tx_id, view) {
                Ingress::Drop => return Ingress::Drop,
                Ingress::Forward => any_forward = true,
                Ingress::Keep => {}
            }
        }
        if any_forward {
            Ingress::Forward
        } else {
            Ingress::Keep
        }
    }

    fn on_worker_response(
        &mut self,
        worker: WorkerId,
        resp: WorkerResponseView<'_>,
    ) -> TxDecision {
        let mut decision = TxDecision::Keep;
        for inner in &mut self.inners {
            if inner.on_worker_response(worker, resp) == TxDecision::Drop {
                decision = TxDecision::Drop;
            }
        }
        decision
    }

    fn next_batches(&mut self, budget: &Budget) -> SmallVec<[OutBatch; 4]> {
        let mut out = SmallVec::new();
        let n = self.inners.len();
        let total_weight: u32 = self.weights.iter().copied().fold(0u32, u32::saturating_add);
        let split = self.split;
        let weights = self.weights.clone();
        for (i, inner) in self.inners.iter_mut().enumerate() {
            let mut sub = *budget;
            sub.remaining_cost_units = match split {
                BudgetSplit::Equal => budget
                    .remaining_cost_units
                    .checked_div(n as u64)
                    .unwrap_or(0),
                BudgetSplit::Weighted => {
                    let weight = u64::from(weights.get(i).copied().unwrap_or(0));
                    budget
                        .remaining_cost_units
                        .saturating_mul(weight)
                        .checked_div(u64::from(total_weight))
                        .unwrap_or(0)
                }
                BudgetSplit::PriorityOrder => budget.remaining_cost_units,
            };
            for batch in inner.next_batches(&sub) {
                if out.len() >= 4 {
                    break;
                }
                out.push(batch);
            }
        }
        out
    }

    fn on_unload(&mut self) {
        for inner in &mut self.inners {
            inner.on_unload();
        }
    }
}
