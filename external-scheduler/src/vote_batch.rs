use {
    agave_pack_strategy::{BatchFlags, OutBatch, SmallVec, TxId, WorkerId},
    agave_scheduler_bindings::MAX_TRANSACTIONS_PER_MESSAGE,
};

/// Runner-owned buffer for transactions the strategy declined to rank with
/// `Ingress::Forward`. The runner dispatches these in their own batches with
/// `EXECUTE | DROP_ON_FAILURE`, round-robin across workers, whenever the
/// validator is leader-ready.
#[derive(Debug, Default)]
pub struct VoteBatchBuffer {
    pending: Vec<TxId>,
    next_worker: usize,
}

impl VoteBatchBuffer {
    pub fn push(&mut self, tx_id: TxId) {
        self.pending.push(tx_id);
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Drain up to `worker_count` batches' worth of forwarded txs. Each batch
    /// is flagged EXECUTE | DROP_ON_FAILURE and targeted at the next
    /// round-robin worker.
    pub fn drain_batches(
        &mut self,
        worker_count: usize,
        max_working_slot: u64,
    ) -> Vec<OutBatch> {
        let mut out = Vec::new();
        if worker_count == 0 {
            return out;
        }
        while !self.pending.is_empty() {
            let take = self.pending.len().min(MAX_TRANSACTIONS_PER_MESSAGE);
            let chunk: SmallVec<[TxId; 64]> = self.pending.drain(..take).collect();
            let worker_idx = self.next_worker.checked_rem(worker_count).unwrap_or(0);
            let worker = WorkerId(worker_idx);
            self.next_worker = self.next_worker.wrapping_add(1);
            out.push(OutBatch {
                worker,
                tx_ids: chunk,
                flags: BatchFlags::execute().with_drop_on_failure(),
                max_working_slot,
            });
            // Limit to a burst of `worker_count` batches per tick to spread load.
            if out.len() >= worker_count {
                break;
            }
        }
        out
    }
}
