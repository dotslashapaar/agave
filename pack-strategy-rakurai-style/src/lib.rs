//! Rakurai-style reference strategy: greedy bin-pack by combined score
//! (priority-fee-per-CU, CU efficiency, configurable value-density hook),
//! rejecting txs whose locks conflict with an already-placed tx.

#![cfg(feature = "agave-unstable-api")]

use {
    agave_feature_set::FeatureSet,
    agave_pack_strategy::{
        BatchFlags, Budget, Ingress, OutBatch, PackStrategy, ProgressSnapshot, SmallVec,
        StrategyError, TxDecision, TxId, TxView, WorkerId, WorkerResponseView, export_strategy,
    },
    agave_pack_strategy_reference_common::{
        cu::{TxCosts, derive_costs},
        locks::LockShadow,
    },
    agave_scheduler_bindings::MAX_TRANSACTIONS_PER_MESSAGE,
    serde::Deserialize,
    solana_pubkey::Pubkey,
    std::cmp::Reverse,
};

#[derive(Debug, Clone, Copy, Deserialize)]
pub struct RakuraiConfig {
    #[serde(default = "default_min_score")]
    pub min_score: u64,
    /// Weight applied to `priority_fee_per_cu` (numerator). Defaults to 1.
    #[serde(default = "default_w_priority")]
    pub weight_priority: u64,
    /// Weight applied to CU efficiency (fewer CU = better). Defaults to 1.
    #[serde(default = "default_w_efficiency")]
    pub weight_efficiency: u64,
}

const fn default_min_score() -> u64 {
    0
}
const fn default_w_priority() -> u64 {
    1
}
const fn default_w_efficiency() -> u64 {
    1
}

impl Default for RakuraiConfig {
    fn default() -> Self {
        Self {
            min_score: default_min_score(),
            weight_priority: default_w_priority(),
            weight_efficiency: default_w_efficiency(),
        }
    }
}

#[derive(Debug, Clone)]
struct Entry {
    tx_id: TxId,
    score: u64,
    costs: TxCosts,
    write_locks: Vec<Pubkey>,
    read_locks: Vec<Pubkey>,
}

pub struct RakuraiStyleStrategy {
    config: RakuraiConfig,
    features: FeatureSet,
    pending: Vec<Entry>,
    locks: LockShadow,
}

impl Default for RakuraiStyleStrategy {
    fn default() -> Self {
        Self {
            config: RakuraiConfig::default(),
            features: FeatureSet::all_enabled(),
            pending: Vec::with_capacity(4096),
            locks: LockShadow::default(),
        }
    }
}

impl RakuraiStyleStrategy {
    fn compute_score(&self, costs: &TxCosts) -> u64 {
        let priority = costs
            .compute_unit_price
            .saturating_mul(self.config.weight_priority);
        // Efficiency bonus: prefer small CU requests (divide by limit).
        let efficiency = 1_000_000u64
            .checked_div(u64::from(costs.compute_unit_limit))
            .unwrap_or(0)
            .saturating_mul(self.config.weight_efficiency);
        priority.saturating_add(efficiency)
    }
}

impl PackStrategy for RakuraiStyleStrategy {
    fn on_load(&mut self, config: &str) -> Result<(), StrategyError> {
        if !config.trim().is_empty() && config.trim() != "null" {
            self.config = serde_json::from_str(config)
                .map_err(|e| StrategyError::Config(e.to_string()))?;
        }
        Ok(())
    }

    fn on_progress(&mut self, _progress: &ProgressSnapshot) {
        self.locks.clear();
        self.pending.sort_unstable_by_key(|e| Reverse(e.score));
    }

    fn on_transaction(&mut self, tx_id: TxId, view: TxView<'_>) -> Ingress {
        if view.is_simple_vote() {
            return Ingress::Forward;
        }
        let Some(costs) = derive_costs(&view, &self.features) else {
            return Ingress::Drop;
        };
        let score = self.compute_score(&costs);
        if score < self.config.min_score {
            return Ingress::Drop;
        }
        let write_locks: Vec<Pubkey> = view.write_locks().copied().collect();
        let read_locks: Vec<Pubkey> = view.read_locks().copied().collect();
        self.pending.push(Entry {
            tx_id,
            score,
            costs,
            write_locks,
            read_locks,
        });
        Ingress::Keep
    }

    fn on_worker_response(
        &mut self,
        _worker: WorkerId,
        _resp: WorkerResponseView<'_>,
    ) -> TxDecision {
        TxDecision::Drop
    }

    fn next_batches(&mut self, budget: &Budget) -> SmallVec<[OutBatch; 4]> {
        let mut out: SmallVec<[OutBatch; 4]> = SmallVec::new();
        if budget.worker_count == 0 || self.pending.is_empty() {
            return out;
        }

        self.pending.sort_unstable_by_key(|e| Reverse(e.score));

        let mut total_cu: u64 = 0;
        let mut worker_cursor = 0usize;
        let mut keep = Vec::with_capacity(self.pending.len());
        let mut placed: Vec<TxId> = Vec::with_capacity(self.pending.len());

        for entry in self.pending.drain(..) {
            let cu = u64::from(entry.costs.compute_unit_limit);
            if total_cu.saturating_add(cu) > budget.remaining_cost_units {
                keep.push(entry);
                continue;
            }
            let worker_idx = worker_cursor
                .checked_rem(budget.worker_count)
                .unwrap_or(0);
            let worker = WorkerId(worker_idx);
            let placed_ok = self.locks.try_lock(
                worker,
                entry.write_locks.iter().copied(),
                entry.read_locks.iter().copied(),
            );
            if !placed_ok {
                keep.push(entry);
                continue;
            }
            placed.push(entry.tx_id);
            total_cu = total_cu.saturating_add(cu);
            worker_cursor = worker_cursor.wrapping_add(1);
        }

        self.pending = keep;

        // Chunk placed into batches of <= MAX_TRANSACTIONS_PER_MESSAGE,
        // striped across workers.
        for (i, chunk) in placed.chunks(MAX_TRANSACTIONS_PER_MESSAGE).enumerate() {
            if out.len() >= out.capacity() {
                break;
            }
            let worker_idx = i.checked_rem(budget.worker_count).unwrap_or(0);
            let worker = WorkerId(worker_idx);
            let tx_ids: SmallVec<[TxId; 64]> = chunk.iter().copied().collect();
            out.push(OutBatch {
                worker,
                tx_ids,
                flags: BatchFlags::execute().with_drop_on_failure(),
                max_working_slot: budget.current_slot,
            });
        }

        out
    }
}

export_strategy!(RakuraiStyleStrategy::default());
