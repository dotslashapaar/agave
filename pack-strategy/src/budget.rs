#[derive(Debug, Clone, Copy)]
pub struct Budget {
    pub remaining_cost_units: u64,
    pub current_slot: u64,
    pub current_slot_progress: u8,
    pub worker_count: usize,
}
