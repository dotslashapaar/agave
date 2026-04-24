//! Jito-style reference strategy: rank incoming transactions by priority
//! fee per compute unit and emit them, highest score first, into batches.
//! Transactions from the same fee payer with a tip-program instruction get
//! bundled together under `ALL_OR_NOTHING`.
//!
//! This is an approximation of Jito's public auction description, not their
//! production implementation; the goal is to validate the `PackStrategy`
//! interface against a recognizable scheduling policy.

#![cfg(feature = "agave-unstable-api")]

use {
    agave_feature_set::FeatureSet,
    agave_pack_strategy::{
        BatchFlags, Budget, Ingress, OutBatch, PackStrategy, ProgressSnapshot, SmallVec,
        StrategyError, TxDecision, TxId, TxView, WorkerId, WorkerResponseView, export_strategy,
    },
    agave_pack_strategy_reference_common::cu::{TxCosts, derive_costs},
    agave_scheduler_bindings::MAX_TRANSACTIONS_PER_MESSAGE,
    serde::Deserialize,
    solana_pubkey::Pubkey,
    std::cmp::Reverse,
};

#[derive(Debug, Clone, Copy, Deserialize)]
pub struct JitoConfig {
    /// Minimum priority fee (micro-lamports per CU) to include. Below this,
    /// the tx is Dropped at ingress.
    #[serde(default = "default_min_price")]
    pub min_priority_fee_per_cu: u64,
    /// Fraction of remaining block CU to reserve for the top-scoring
    /// bundles each tick (0.0..=1.0).
    #[serde(default = "default_bundle_reserve")]
    pub bundle_cu_reserve_fraction: f32,
}

const fn default_min_price() -> u64 {
    0
}
const fn default_bundle_reserve() -> f32 {
    0.35
}

impl Default for JitoConfig {
    fn default() -> Self {
        Self {
            min_priority_fee_per_cu: default_min_price(),
            bundle_cu_reserve_fraction: default_bundle_reserve(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    tx_id: TxId,
    #[allow(dead_code)]
    fee_payer: Pubkey,
    costs: TxCosts,
    is_bundle: bool,
}

pub struct JitoStyleStrategy {
    config: JitoConfig,
    features: FeatureSet,
    pending: Vec<Entry>,
}

impl Default for JitoStyleStrategy {
    fn default() -> Self {
        Self {
            config: JitoConfig::default(),
            features: FeatureSet::all_enabled(),
            pending: Vec::with_capacity(4096),
        }
    }
}

impl JitoStyleStrategy {
    fn score(entry: &Entry) -> u64 {
        entry.costs.compute_unit_price
    }

    /// Very rough tip-program heuristic: a tx is treated as a bundle if any
    /// instruction's program_id matches a well-known tip program. The real
    /// Jito-style logic would check instruction data layout too; for a
    /// reference strategy we keep it simple.
    fn looks_like_bundle(_view: &TxView<'_>) -> bool {
        // Placeholder: return false. Vendors wire in their own tip-program
        // detection (e.g., pubkey allow-list, discriminator match).
        false
    }
}

impl PackStrategy for JitoStyleStrategy {
    fn on_load(&mut self, config: &str) -> Result<(), StrategyError> {
        if !config.trim().is_empty() && config.trim() != "null" {
            self.config = serde_json::from_str(config)
                .map_err(|e| StrategyError::Config(e.to_string()))?;
        }
        Ok(())
    }

    fn on_progress(&mut self, _progress: &ProgressSnapshot) {
        // Re-sort pending every progress tick so newly-arrived high-fee txs
        // rise to the front for the next dispatch.
        self.pending
            .sort_unstable_by_key(|e| Reverse(Self::score(e)));
    }

    fn on_transaction(&mut self, tx_id: TxId, view: TxView<'_>) -> Ingress {
        if view.is_simple_vote() {
            return Ingress::Forward;
        }
        let Some(costs) = derive_costs(&view, &self.features) else {
            return Ingress::Drop;
        };
        if costs.compute_unit_price < self.config.min_priority_fee_per_cu {
            return Ingress::Drop;
        }
        let Some(fee_payer) = view.fee_payer().copied() else {
            return Ingress::Drop;
        };
        self.pending.push(Entry {
            tx_id,
            fee_payer,
            costs,
            is_bundle: Self::looks_like_bundle(&view),
        });
        Ingress::Keep
    }

    fn on_worker_response(
        &mut self,
        _worker: WorkerId,
        _resp: WorkerResponseView<'_>,
    ) -> TxDecision {
        // Single-shot: drop after the first response; no retry path for this
        // reference strategy.
        TxDecision::Drop
    }

    fn next_batches(&mut self, budget: &Budget) -> SmallVec<[OutBatch; 4]> {
        let mut out: SmallVec<[OutBatch; 4]> = SmallVec::new();
        if budget.worker_count == 0 || self.pending.is_empty() {
            return out;
        }

        // Sort once more (defensive — on_progress already does this).
        self.pending
            .sort_unstable_by_key(|e| Reverse(Self::score(e)));

        let bundle_cu_cap = ((budget.remaining_cost_units as f64)
            * f64::from(self.config.bundle_cu_reserve_fraction).clamp(0.0, 1.0))
            as u64;
        let mut bundle_cu_used: u64 = 0;
        let mut total_cu_used: u64 = 0;

        // Partition into bundle vs non-bundle batches; simple round-robin
        // across workers.
        let mut ix = 0usize;
        let mut worker_cursor = 0usize;
        while ix < self.pending.len() && out.len() < out.capacity() {
            let mut batch_ids: SmallVec<[TxId; 64]> = SmallVec::new();
            let mut batch_is_bundle = false;
            while ix < self.pending.len() && batch_ids.len() < MAX_TRANSACTIONS_PER_MESSAGE {
                let e = self.pending[ix];
                let cu = u64::from(e.costs.compute_unit_limit);
                if total_cu_used.saturating_add(cu) > budget.remaining_cost_units {
                    break;
                }
                if e.is_bundle {
                    if bundle_cu_used.saturating_add(cu) > bundle_cu_cap {
                        ix = ix.saturating_add(1);
                        continue;
                    }
                    bundle_cu_used = bundle_cu_used.saturating_add(cu);
                    batch_is_bundle = true;
                }
                batch_ids.push(e.tx_id);
                total_cu_used = total_cu_used.saturating_add(cu);
                ix = ix.saturating_add(1);
            }
            if batch_ids.is_empty() {
                break;
            }
            let flags = if batch_is_bundle {
                BatchFlags::execute()
                    .with_all_or_nothing()
                    .with_drop_on_failure()
            } else {
                BatchFlags::execute().with_drop_on_failure()
            };
            let worker_idx = worker_cursor
                .checked_rem(budget.worker_count)
                .unwrap_or(0);
            out.push(OutBatch {
                worker: WorkerId(worker_idx),
                tx_ids: batch_ids,
                flags,
                max_working_slot: budget.current_slot,
            });
            worker_cursor = worker_cursor.wrapping_add(1);
        }

        // Drain what we dispatched so we don't emit it twice on the next tick.
        self.pending.drain(..ix);
        out
    }
}

export_strategy!(JitoStyleStrategy::default());
