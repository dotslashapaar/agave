use agave_scheduler_bindings::{LEADER_READY, LEADER_STARTING, NOT_LEADER, ProgressMessage};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaderState {
    NotLeader,
    LeaderStarting,
    LeaderReady,
    /// Any value the bridge reports that we don't recognize — treat as not-ready.
    Unknown,
}

impl From<u8> for LeaderState {
    fn from(raw: u8) -> Self {
        match raw {
            NOT_LEADER => LeaderState::NotLeader,
            LEADER_STARTING => LeaderState::LeaderStarting,
            LEADER_READY => LeaderState::LeaderReady,
            _ => LeaderState::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ProgressSnapshot {
    pub leader_state: LeaderState,
    pub current_slot: u64,
    pub next_leader_slot: u64,
    pub leader_range_end: u64,
    pub remaining_cost_units: u64,
    pub current_slot_progress: u8,
}

impl ProgressSnapshot {
    pub fn can_pack(&self) -> bool {
        self.leader_state == LeaderState::LeaderReady
    }
}

impl From<&ProgressMessage> for ProgressSnapshot {
    fn from(m: &ProgressMessage) -> Self {
        Self {
            leader_state: LeaderState::from(m.leader_state),
            current_slot: m.current_slot,
            next_leader_slot: m.next_leader_slot,
            leader_range_end: m.leader_range_end,
            remaining_cost_units: m.remaining_cost_units,
            current_slot_progress: m.current_slot_progress,
        }
    }
}

impl From<ProgressMessage> for ProgressSnapshot {
    fn from(m: ProgressMessage) -> Self {
        Self::from(&m)
    }
}
