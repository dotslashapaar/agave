//! Compute-budget / priority-fee helpers that parse `SanitizedTransactionView`
//! instructions into a fee + CU-limit pair.

use {
    agave_feature_set::FeatureSet,
    agave_pack_strategy::TxView,
    solana_compute_budget_instruction::instructions_processor::process_compute_budget_instructions,
};

/// Per-tx compute-budget summary, derived once at ingress and cached by the
/// strategy.
#[derive(Debug, Clone, Copy, Default)]
pub struct TxCosts {
    /// Priority fee in micro-lamports per CU (0 if not set).
    pub compute_unit_price: u64,
    /// Requested CU limit (clamped).
    pub compute_unit_limit: u32,
    /// Priority-fee-per-CU weighted by the requested limit, used as a simple
    /// scoring primitive. `saturating_mul` to avoid overflow on pathological
    /// inputs.
    pub weighted_priority: u64,
}

/// Parse the transaction's compute-budget instructions and return `TxCosts`.
/// Returns `None` if parsing/sanitization fails.
pub fn derive_costs(view: &TxView<'_>, features: &FeatureSet) -> Option<TxCosts> {
    let sanitized = view.sanitized();
    let limits = process_compute_budget_instructions(
        sanitized.program_instructions_iter(),
        features,
    )
    .ok()?;

    // `compute_unit_price` is micro-lamports per CU; `compute_unit_limit` is
    // the requested CU count (u32).
    let price = limits.compute_unit_price;
    let unit_limit: u32 = limits.compute_unit_limit;
    let weighted_priority = price.saturating_mul(unit_limit as u64);

    Some(TxCosts {
        compute_unit_price: price,
        compute_unit_limit: unit_limit,
        weighted_priority,
    })
}

/// Cheap score = priority-fee-per-CU. Useful for tip-per-CU auctions and
/// greedy bin-pack scoring.
pub fn priority_fee_per_cu(costs: &TxCosts) -> u64 {
    // `compute_unit_price` is already normalized per CU in micro-lamports.
    costs.compute_unit_price
}
