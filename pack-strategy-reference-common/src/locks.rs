//! A lightweight shadow of `ThreadAwareAccountLocks` for strategies that need
//! to pre-reject conflicting txs before emitting a batch (so the bridge
//! doesn't reject them at `schedule` time or Agave doesn't silently re-order
//! them). This is intentionally a simplified model: strategies that need the
//! real semantics should use [`agave_scheduling_utils::thread_aware_account_locks`]
//! directly.

use {
    agave_pack_strategy::{TxId, WorkerId},
    solana_pubkey::Pubkey,
    std::collections::HashMap,
};

#[derive(Debug, Default)]
pub struct LockShadow {
    writes: HashMap<Pubkey, WorkerId>,
    reads: HashMap<Pubkey, Vec<WorkerId>>,
}

impl LockShadow {
    pub fn clear(&mut self) {
        self.writes.clear();
        self.reads.clear();
    }

    /// Attempt to claim the given locks for a tx on `worker`. Returns true if
    /// all locks are acquirable without conflict.
    pub fn try_lock(
        &mut self,
        worker: WorkerId,
        write_locks: impl IntoIterator<Item = Pubkey>,
        read_locks: impl IntoIterator<Item = Pubkey>,
    ) -> bool {
        let wl: Vec<Pubkey> = write_locks.into_iter().collect();
        let rl: Vec<Pubkey> = read_locks.into_iter().collect();

        for w in &wl {
            if let Some(existing) = self.writes.get(w) {
                if *existing != worker {
                    return false;
                }
            }
            if self.reads.get(w).is_some_and(|v| v.iter().any(|x| *x != worker)) {
                return false;
            }
        }
        for r in &rl {
            if let Some(existing) = self.writes.get(r) {
                if *existing != worker {
                    return false;
                }
            }
        }

        for w in wl {
            self.writes.insert(w, worker);
        }
        for r in rl {
            self.reads.entry(r).or_default().push(worker);
        }
        true
    }

    /// Release locks held by a tx. Caller tracks which locks belong to which
    /// tx; for the strategy MVP we usually release all locks when a slot ends
    /// via [`clear`](Self::clear).
    #[allow(dead_code)]
    pub fn release(&mut self, _tx_id: TxId) {}
}
