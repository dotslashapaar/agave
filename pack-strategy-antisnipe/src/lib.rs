//! Anti-snipe / anti-sandwich filter reference strategy.
//!
//! Watches per-fee-payer ingress rate in a rolling slot window and drops txs
//! that look like a sandwich attempt (same fee payer hitting a configured
//! program allowlist repeatedly within `window_slots`). All non-flagged
//! non-vote txs are returned as `Ingress::Forward` — this strategy is a pure
//! filter, meant to be composed upstream of a packer.

#![cfg(feature = "agave-unstable-api")]

use {
    agave_pack_strategy::{
        Budget, Ingress, OutBatch, PackStrategy, ProgressSnapshot, SmallVec, StrategyError,
        TxDecision, TxId, TxView, WorkerId, WorkerResponseView, export_strategy,
    },
    serde::Deserialize,
    solana_pubkey::Pubkey,
    std::collections::HashMap,
};

#[derive(Debug, Clone, Deserialize)]
pub struct AntisnipeConfig {
    /// Max txs per fee-payer per window before flagging.
    #[serde(default = "default_rate")]
    pub max_tx_per_window: u32,
    /// Window length in slots.
    #[serde(default = "default_window")]
    pub window_slots: u64,
    /// Program allowlist — only txs referencing these programs count toward
    /// the rate. Leave empty to apply the rate limit globally.
    #[serde(default)]
    pub watched_programs: Vec<Pubkey>,
}

const fn default_rate() -> u32 {
    6
}
const fn default_window() -> u64 {
    3
}

impl Default for AntisnipeConfig {
    fn default() -> Self {
        Self {
            max_tx_per_window: default_rate(),
            window_slots: default_window(),
            watched_programs: Vec::new(),
        }
    }
}

#[derive(Debug, Default)]
struct PayerWindow {
    count: u32,
    window_start_slot: u64,
}

#[derive(Default)]
pub struct AntisnipeStrategy {
    config: AntisnipeConfig,
    by_payer: HashMap<Pubkey, PayerWindow>,
    current_slot: u64,
}

impl AntisnipeStrategy {
    fn touches_watched(&self, view: &TxView<'_>) -> bool {
        if self.config.watched_programs.is_empty() {
            return true;
        }
        for key in view.static_account_keys() {
            if self.config.watched_programs.contains(key) {
                return true;
            }
        }
        false
    }
}

impl PackStrategy for AntisnipeStrategy {
    fn on_load(&mut self, config: &str) -> Result<(), StrategyError> {
        if !config.trim().is_empty() && config.trim() != "null" {
            self.config = serde_json::from_str(config)
                .map_err(|e| StrategyError::Config(e.to_string()))?;
        }
        Ok(())
    }

    fn on_progress(&mut self, progress: &ProgressSnapshot) {
        self.current_slot = progress.current_slot;
    }

    fn on_transaction(&mut self, _tx_id: TxId, view: TxView<'_>) -> Ingress {
        if view.is_simple_vote() {
            return Ingress::Forward;
        }
        if !self.touches_watched(&view) {
            return Ingress::Forward;
        }
        let Some(payer) = view.fee_payer().copied() else {
            return Ingress::Forward;
        };
        let entry = self.by_payer.entry(payer).or_default();
        // Slide the window if we've rolled past it.
        if self.current_slot.saturating_sub(entry.window_start_slot) > self.config.window_slots {
            entry.count = 0;
            entry.window_start_slot = self.current_slot;
        }
        entry.count = entry.count.saturating_add(1);
        if entry.count > self.config.max_tx_per_window {
            Ingress::Drop
        } else {
            Ingress::Forward
        }
    }

    fn on_worker_response(
        &mut self,
        _worker: WorkerId,
        _resp: WorkerResponseView<'_>,
    ) -> TxDecision {
        // Filter-only strategy never keeps a tx past the bridge's own dispatch.
        TxDecision::Drop
    }

    fn next_batches(&mut self, _budget: &Budget) -> SmallVec<[OutBatch; 4]> {
        // Filter has no batches of its own; packing is delegated to the
        // composite's other inners.
        SmallVec::new()
    }
}

export_strategy!(AntisnipeStrategy::default());
