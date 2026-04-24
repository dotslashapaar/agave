use {
    agave_pack_strategy::{
        Budget, Ingress, OutBatch, PackStrategy, ProgressSnapshot, TxId, TxView, WorkerId,
        WorkerResponseView,
    },
    agave_scheduler_bindings::ProgressMessage,
    agave_scheduling_utils::bridge::{
        KeyedTransactionMeta, ScheduleBatch, ScheduleError, SchedulerBindingsBridge,
        TransactionKey, TxDecision,
    },
    log::{debug, warn},
    smallvec::SmallVec,
    std::collections::{HashMap, HashSet},
};

use crate::{eviction::evict_stale, meta::StrategyMeta, vote_batch::VoteBatchBuffer};

const MAX_DRAIN_PER_ITER: usize = 64;

pub struct Runner {
    bridge: SchedulerBindingsBridge<StrategyMeta>,
    strategy: Box<dyn PackStrategy>,
    id_map: HashMap<TxId, TransactionKey>,
    ingress_slots: HashMap<TxId, u64>,
    forwarded_ids: HashSet<TxId>,
    votes: VoteBatchBuffer,
    next_tx_id: u64,
    last_progress: Option<ProgressMessage>,
    max_retention_slots: u64,
}

impl Runner {
    pub fn new(
        bridge: SchedulerBindingsBridge<StrategyMeta>,
        strategy: Box<dyn PackStrategy>,
        max_retention_slots: u64,
    ) -> Self {
        Self {
            bridge,
            strategy,
            id_map: HashMap::new(),
            ingress_slots: HashMap::new(),
            forwarded_ids: HashSet::new(),
            votes: VoteBatchBuffer::default(),
            next_tx_id: 0,
            last_progress: None,
            max_retention_slots,
        }
    }

    /// Single iteration of the hot loop. Returns the number of txs ingressed.
    pub fn tick(&mut self) -> usize {
        // 1. Progress
        if let Some(progress) = self.bridge.drain_progress() {
            let snapshot: ProgressSnapshot = (&progress).into();
            self.strategy.on_progress(&snapshot);
            self.last_progress = Some(progress);
        }

        // 2. TPU ingress
        let ingressed = self.drain_tpu();

        // 3. Worker responses
        self.drain_workers();

        // 4. TTL eviction
        if let Some(p) = self.last_progress {
            evict_stale(
                &mut self.bridge,
                &mut self.id_map,
                &mut self.ingress_slots,
                &mut self.forwarded_ids,
                p.current_slot,
                self.max_retention_slots,
            );
        }

        // 5. Dispatch (only when leader-ready)
        if self
            .last_progress
            .is_some_and(|p| ProgressSnapshot::from(&p).can_pack())
        {
            self.dispatch();
        }

        ingressed
    }

    fn drain_tpu(&mut self) -> usize {
        // Split-borrow workaround: take out the fields the closure needs.
        let strategy = &mut *self.strategy;
        let id_map = &mut self.id_map;
        let ingress_slots = &mut self.ingress_slots;
        let forwarded_ids = &mut self.forwarded_ids;
        let votes = &mut self.votes;
        let next_tx_id = &mut self.next_tx_id;
        let current_slot = self.last_progress.map(|p| p.current_slot).unwrap_or(0);

        let mut count = 0usize;
        self.bridge.drain_tpu(
            |bridge, key| {
                let tx_id = TxId(*next_tx_id);
                *next_tx_id = next_tx_id.wrapping_add(1);
                let view = TxView::new(bridge.transaction(key));
                let ingress = strategy.on_transaction(tx_id, view);
                count = count.saturating_add(1);
                match ingress {
                    Ingress::Keep => {
                        id_map.insert(tx_id, key);
                        ingress_slots.insert(tx_id, current_slot);
                        TxDecision::Keep
                    }
                    Ingress::Drop => TxDecision::Drop,
                    Ingress::Forward => {
                        id_map.insert(tx_id, key);
                        ingress_slots.insert(tx_id, current_slot);
                        forwarded_ids.insert(tx_id);
                        votes.push(tx_id);
                        TxDecision::Keep
                    }
                }
            },
            MAX_DRAIN_PER_ITER,
        );
        count
    }

    fn drain_workers(&mut self) {
        let strategy = &mut *self.strategy;
        let id_map = &mut self.id_map;
        let ingress_slots = &mut self.ingress_slots;
        let forwarded_ids = &mut self.forwarded_ids;

        let worker_count = self.bridge.worker_count();
        for w in 0..worker_count {
            self.bridge.drain_worker(
                w,
                |_bridge, resp| {
                    let tx_id = TxId(resp.meta.tx_id);
                    let decision = if forwarded_ids.contains(&tx_id) {
                        forwarded_ids.remove(&tx_id);
                        TxDecision::Drop
                    } else {
                        let view = WorkerResponseView::from_action(tx_id, &resp.response);
                        strategy.on_worker_response(WorkerId(w), view)
                    };
                    if decision == TxDecision::Drop {
                        id_map.remove(&tx_id);
                        ingress_slots.remove(&tx_id);
                    }
                    decision
                },
                MAX_DRAIN_PER_ITER,
            );
        }
    }

    fn dispatch(&mut self) {
        let Some(progress) = self.last_progress else {
            return;
        };
        let budget = Budget {
            remaining_cost_units: progress.remaining_cost_units,
            current_slot: progress.current_slot,
            current_slot_progress: progress.current_slot_progress,
            worker_count: self.bridge.worker_count(),
        };
        let batches: SmallVec<[OutBatch; 4]> = self.strategy.next_batches(&budget);
        for batch in batches {
            if let Err(err) = self.send_out_batch(&batch) {
                debug!("backpressure on strategy batch: {err:?}");
                break;
            }
        }
        // Forwarded-vote batches (round-robin across workers)
        let vote_batches = self
            .votes
            .drain_batches(self.bridge.worker_count(), progress.current_slot);
        for batch in vote_batches {
            if let Err(err) = self.send_out_batch(&batch) {
                debug!("backpressure on vote batch: {err:?}");
                // Hold remaining vote batches for the next iteration (they're already
                // in `votes.pending` state via re-push if we drained too many).
                break;
            }
        }
    }

    fn send_out_batch(&mut self, batch: &OutBatch) -> Result<(), ScheduleError> {
        if batch.tx_ids.is_empty() {
            return Ok(());
        }
        let mut metas: SmallVec<[KeyedTransactionMeta<StrategyMeta>; 64]> = SmallVec::new();
        for (i, tx_id) in batch.tx_ids.iter().enumerate() {
            let Some(&key) = self.id_map.get(tx_id) else {
                warn!("strategy referenced unknown tx_id {tx_id:?}; skipping batch");
                return Ok(());
            };
            metas.push(KeyedTransactionMeta {
                key,
                meta: StrategyMeta {
                    tx_id: tx_id.0,
                    score: (i as u64),
                },
            });
        }
        self.bridge.schedule(ScheduleBatch {
            worker: batch.worker.0,
            transactions: metas.as_slice(),
            max_working_slot: batch.max_working_slot,
            flags: batch.flags.to_raw(),
        })
    }

    pub fn worker_count(&self) -> usize {
        self.bridge.worker_count()
    }

    /// Direct accessor, used by tests.
    pub fn bridge_mut(&mut self) -> &mut SchedulerBindingsBridge<StrategyMeta> {
        &mut self.bridge
    }
}
