use {
    agave_external_scheduler::vote_batch::VoteBatchBuffer,
    agave_pack_strategy::{BatchMode, TxId},
    agave_scheduler_bindings::{
        MAX_TRANSACTIONS_PER_MESSAGE,
        pack_message_flags::{EXECUTE, execution_flags::DROP_ON_FAILURE},
    },
};

#[test]
fn empty_buffer_drains_nothing() {
    let mut buf = VoteBatchBuffer::default();
    assert!(buf.is_empty());
    let batches = buf.drain_batches(4, 100);
    assert!(batches.is_empty());
}

#[test]
fn single_batch_fits_in_one_dispatch() {
    let mut buf = VoteBatchBuffer::default();
    for i in 0..10 {
        buf.push(TxId(i));
    }
    let batches = buf.drain_batches(2, 42);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].tx_ids.len(), 10);
    assert_eq!(batches[0].max_working_slot, 42);
    let raw = batches[0].flags.to_raw();
    assert_eq!(raw & 1, EXECUTE);
    assert_ne!(raw & DROP_ON_FAILURE, 0);
    assert_eq!(batches[0].flags.mode, Some(BatchMode::Execute));
    assert!(buf.is_empty());
}

#[test]
fn batch_chunks_at_max_transactions_per_message() {
    let mut buf = VoteBatchBuffer::default();
    for i in 0..(MAX_TRANSACTIONS_PER_MESSAGE as u64 * 3) {
        buf.push(TxId(i));
    }
    // Allow a burst of up to worker_count=4 batches.
    let batches = buf.drain_batches(4, 0);
    assert_eq!(batches.len(), 3);
    for batch in &batches {
        assert!(batch.tx_ids.len() <= MAX_TRANSACTIONS_PER_MESSAGE);
    }
    assert!(buf.is_empty());
}

#[test]
fn round_robin_across_workers() {
    let mut buf = VoteBatchBuffer::default();
    for i in 0..(MAX_TRANSACTIONS_PER_MESSAGE as u64 * 3) {
        buf.push(TxId(i));
    }
    let batches = buf.drain_batches(3, 0);
    let workers: Vec<_> = batches.iter().map(|b| b.worker.0).collect();
    assert_eq!(workers, vec![0, 1, 2]);
}
