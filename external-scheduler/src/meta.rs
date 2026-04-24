/// Per-transaction metadata carried through the bridge alongside each batch.
/// Must be `Copy` (bridge bound) and must fit the batch-region size constraint
/// (64 txs × sizeof(SharableTransactionRegion + Self) <= 4096 bytes).
/// `16` bytes here is well within budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StrategyMeta {
    pub tx_id: u64,
    pub score: u64,
}
