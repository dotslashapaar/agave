#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ingress {
    /// Strategy intends to pack this tx later. Runner retains it in bridge state
    /// and the strategy will reference it by `TxId` in a future `OutBatch`.
    Keep,
    /// Strategy declines this tx. Runner frees it immediately and clears the
    /// `TxId` → `TransactionKey` entry.
    Drop,
    /// Strategy declines to rank this tx but asks the runner to dispatch it on
    /// the strategy's behalf. Used for votes: the runner batches forwarded txs
    /// and dispatches them with `EXECUTE | DROP_ON_FAILURE`, round-robin across
    /// workers. Worker responses for forwarded txs never reach the strategy —
    /// the runner owns their lifecycle.
    Forward,
}
