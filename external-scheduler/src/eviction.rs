use {
    agave_pack_strategy::TxId,
    agave_scheduling_utils::bridge::{SchedulerBindingsBridge, TransactionKey},
    std::collections::HashMap,
};

use crate::meta::StrategyMeta;

/// Slot at which a given tx_id was first seen; used for TTL-based eviction
/// so a "Keep forever" strategy can't leak ALT-resolved pubkey allocations.
pub type IngressSlots = HashMap<TxId, u64>;

/// Drop any tx whose `ingress_slot + max_retention < current_slot`.
pub fn evict_stale(
    bridge: &mut SchedulerBindingsBridge<StrategyMeta>,
    id_map: &mut HashMap<TxId, TransactionKey>,
    ingress_slots: &mut IngressSlots,
    forwarded_ids: &mut std::collections::HashSet<TxId>,
    current_slot: u64,
    max_retention: u64,
) -> usize {
    let mut victims = Vec::new();
    for (tx_id, ingress_slot) in ingress_slots.iter() {
        if current_slot.saturating_sub(*ingress_slot) > max_retention {
            victims.push(*tx_id);
        }
    }
    for tx_id in &victims {
        if let Some(key) = id_map.remove(tx_id) {
            bridge.drop_transaction(key);
        }
        ingress_slots.remove(tx_id);
        forwarded_ids.remove(tx_id);
    }
    victims.len()
}
