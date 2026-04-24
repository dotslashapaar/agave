use {serde::Deserialize, serde_json::Value, std::path::PathBuf};

use crate::composite::BudgetSplit;

#[derive(Debug, Deserialize)]
pub struct LoaderConfig {
    pub socket_path: PathBuf,
    #[serde(default = "default_worker_count")]
    pub worker_count: usize,
    #[serde(default = "default_allocator_size")]
    pub allocator_size_bytes: usize,
    #[serde(default = "default_allocator_handles")]
    pub allocator_handles: usize,
    #[serde(default = "default_tpu_cap")]
    pub tpu_to_pack_capacity: usize,
    #[serde(default = "default_progress_cap")]
    pub progress_tracker_capacity: usize,
    #[serde(default = "default_p2w_cap")]
    pub pack_to_worker_capacity: usize,
    #[serde(default = "default_w2p_cap")]
    pub worker_to_pack_capacity: usize,
    #[serde(default = "default_max_retention_slots")]
    pub max_retention_slots: u64,
    pub strategy: StrategyConfig,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum StrategyConfig {
    Composite {
        kind: CompositeKind,
        #[serde(default)]
        budget_split: BudgetSplit,
        inners: Vec<InnerStrategyConfig>,
    },
    Single(InnerStrategyConfig),
}

#[derive(Debug, Deserialize)]
pub enum CompositeKind {
    #[serde(rename = "composite")]
    Composite,
}

#[derive(Debug, Deserialize)]
pub struct InnerStrategyConfig {
    pub libpath: PathBuf,
    #[serde(default = "default_weight")]
    pub weight: u32,
    #[serde(default)]
    pub config: Value,
}

const fn default_worker_count() -> usize {
    4
}
const fn default_allocator_size() -> usize {
    64 * 1024 * 1024
}
const fn default_allocator_handles() -> usize {
    1
}
const fn default_tpu_cap() -> usize {
    1024
}
const fn default_progress_cap() -> usize {
    256
}
const fn default_p2w_cap() -> usize {
    128
}
const fn default_w2p_cap() -> usize {
    1024
}
const fn default_max_retention_slots() -> u64 {
    2
}
const fn default_weight() -> u32 {
    1
}

impl LoaderConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.pack_to_worker_capacity.is_power_of_two() {
            return Err(format!(
                "pack_to_worker_capacity={} must be a power of two (shaq SPSC requirement)",
                self.pack_to_worker_capacity
            ));
        }
        if !self.tpu_to_pack_capacity.is_power_of_two() {
            return Err(format!(
                "tpu_to_pack_capacity={} must be a power of two",
                self.tpu_to_pack_capacity
            ));
        }
        if !self.worker_to_pack_capacity.is_power_of_two() {
            return Err(format!(
                "worker_to_pack_capacity={} must be a power of two",
                self.worker_to_pack_capacity
            ));
        }
        if !self.progress_tracker_capacity.is_power_of_two() {
            return Err(format!(
                "progress_tracker_capacity={} must be a power of two",
                self.progress_tracker_capacity
            ));
        }
        Ok(())
    }
}
