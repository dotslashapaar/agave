use {
    agave_pack_strategy::PackStrategy,
    agave_pack_strategy_loader::{LoaderConfig, load_strategy},
    std::{
        fs,
        path::{Path, PathBuf},
    },
    thiserror::Error,
};

#[derive(Debug, Error)]
pub enum BootstrapError {
    #[error("could not read config file {path}: {err}")]
    Read { path: String, err: String },

    #[error("config parse error ({path}): {err}")]
    Parse { path: String, err: String },

    #[error("config validation failed: {0}")]
    Validate(String),

    #[error("strategy load failed: {0}")]
    Load(#[from] agave_pack_strategy_loader::LoaderError),
}

pub struct Bootstrap {
    pub config: ResolvedConfig,
    pub strategy: Box<dyn PackStrategy>,
}

/// Config values the runner actually needs after path-resolution. A struct
/// separate from `LoaderConfig` so downstream code doesn't pull in serde.
pub struct ResolvedConfig {
    pub socket_path: PathBuf,
    pub worker_count: usize,
    pub allocator_size_bytes: usize,
    pub allocator_handles: usize,
    pub tpu_to_pack_capacity: usize,
    pub progress_tracker_capacity: usize,
    pub pack_to_worker_capacity: usize,
    pub worker_to_pack_capacity: usize,
    pub max_retention_slots: u64,
}

pub fn load_from_config(path: &Path) -> Result<Bootstrap, BootstrapError> {
    let raw = fs::read_to_string(path).map_err(|err| BootstrapError::Read {
        path: path.display().to_string(),
        err: err.to_string(),
    })?;
    let cfg: LoaderConfig = json5::from_str(&raw).map_err(|err| BootstrapError::Parse {
        path: path.display().to_string(),
        err: err.to_string(),
    })?;
    cfg.validate().map_err(BootstrapError::Validate)?;

    let loaded = load_strategy(&cfg.strategy)?;

    Ok(Bootstrap {
        config: ResolvedConfig {
            socket_path: cfg.socket_path,
            worker_count: cfg.worker_count,
            allocator_size_bytes: cfg.allocator_size_bytes,
            allocator_handles: cfg.allocator_handles,
            tpu_to_pack_capacity: cfg.tpu_to_pack_capacity,
            progress_tracker_capacity: cfg.progress_tracker_capacity,
            pack_to_worker_capacity: cfg.pack_to_worker_capacity,
            worker_to_pack_capacity: cfg.worker_to_pack_capacity,
            max_retention_slots: cfg.max_retention_slots,
        },
        strategy: loaded.into_box(),
    })
}
