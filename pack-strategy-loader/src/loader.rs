use {
    agave_pack_strategy::{
        PackStrategy,
        ffi::{
            CREATE_SYMBOL, RUSTC_VERSION, RUSTC_VERSION_SYMBOL, RustcVersionFn, StrategyConstructor,
        },
    },
    libloading::{Library, Symbol},
    log::info,
    std::ffi::CStr,
    thiserror::Error,
};

use crate::{
    composite::CompositeStrategy,
    config::{InnerStrategyConfig, StrategyConfig},
};

#[derive(Debug, Error)]
pub enum LoaderError {
    #[error("failed to open dylib {path}: {err}")]
    Open { path: String, err: String },

    #[error("dylib {path} missing required symbol {symbol}: {err}")]
    MissingSymbol {
        path: String,
        symbol: String,
        err: String,
    },

    #[error(
        "dylib {path} was built with rustc {plugin_version:?}, but runner expects \
         {runner_version:?} (fat-pointer dyn-Trait ABI is rustc-version-locked)"
    )]
    RustcVersionMismatch {
        path: String,
        plugin_version: String,
        runner_version: String,
    },

    #[error("plugin returned null constructor pointer: {path}")]
    NullConstructor { path: String },

    #[error("strategy init failed: {0}")]
    InitFailed(String),
}

/// A loaded strategy, keeping the underlying `Library` alive for the duration
/// of the strategy box. Dropping this unloads the dylib.
///
/// NB: field order matters — `strategy` must drop before `lib`. Rust's drop
/// order for struct fields is declaration order, so `strategy` is listed first.
pub struct LoadedStrategy {
    pub strategy: Box<dyn PackStrategy>,
    pub lib: Library,
}

/// Load a single dylib strategy, validate its rustc version, and call its
/// `on_load` with the given strategy-specific config JSON.
pub fn load_single(inner: &InnerStrategyConfig) -> Result<LoadedStrategy, LoaderError> {
    let path_display = inner.libpath.display().to_string();
    // SAFETY: loading an arbitrary dylib is inherently unsafe; operator trust
    // applies just like Geyser's `libpath` plugin loading.
    let lib = unsafe {
        Library::new(&inner.libpath).map_err(|err| LoaderError::Open {
            path: path_display.clone(),
            err: err.to_string(),
        })?
    };

    // Rustc-version guard: fail loudly if the plugin was built with a different
    // compiler, rather than letting vtable layout drift silently corrupt calls.
    let plugin_version = unsafe {
        let sym: Symbol<RustcVersionFn> =
            lib.get(RUSTC_VERSION_SYMBOL)
                .map_err(|err| LoaderError::MissingSymbol {
                    path: path_display.clone(),
                    symbol: String::from_utf8_lossy(RUSTC_VERSION_SYMBOL).into_owned(),
                    err: err.to_string(),
                })?;
        let ptr = sym();
        if ptr.is_null() {
            return Err(LoaderError::MissingSymbol {
                path: path_display,
                symbol: String::from_utf8_lossy(RUSTC_VERSION_SYMBOL).into_owned(),
                err: "returned null pointer".into(),
            });
        }
        CStr::from_ptr(ptr).to_string_lossy().into_owned()
    };

    if plugin_version != RUSTC_VERSION {
        return Err(LoaderError::RustcVersionMismatch {
            path: path_display,
            plugin_version,
            runner_version: RUSTC_VERSION.to_string(),
        });
    }

    let ctor = unsafe {
        lib.get::<Symbol<StrategyConstructor>>(CREATE_SYMBOL)
            .map_err(|err| LoaderError::MissingSymbol {
                path: path_display.clone(),
                symbol: String::from_utf8_lossy(CREATE_SYMBOL).into_owned(),
                err: err.to_string(),
            })?
    };

    let raw = unsafe { ctor() };
    if raw.is_null() {
        return Err(LoaderError::NullConstructor { path: path_display });
    }
    let mut strategy: Box<dyn PackStrategy> = unsafe { Box::from_raw(raw) };

    let config_str = serde_json::to_string(&inner.config).unwrap_or_else(|_| "{}".to_string());
    strategy
        .on_load(&config_str)
        .map_err(|err| LoaderError::InitFailed(err.to_string()))?;

    info!("loaded strategy from {}", inner.libpath.display());

    Ok(LoadedStrategy { strategy, lib })
}

/// Top-level loader. Returns either a single loaded strategy or a composite
/// that owns a vector of inner loaded strategies.
pub fn load_strategy(cfg: &StrategyConfig) -> Result<Loaded, LoaderError> {
    match cfg {
        StrategyConfig::Single(inner) => {
            let loaded = load_single(inner)?;
            Ok(Loaded::Single(loaded))
        }
        StrategyConfig::Composite {
            budget_split,
            inners,
            ..
        } => {
            let mut loaded_inners = Vec::with_capacity(inners.len());
            let mut weights = Vec::with_capacity(inners.len());
            let mut libs = Vec::with_capacity(inners.len());
            for inner in inners {
                let l = load_single(inner)?;
                loaded_inners.push(l.strategy);
                libs.push(l.lib);
                weights.push(inner.weight);
            }
            let composite = CompositeStrategy {
                inners: loaded_inners,
                weights,
                split: *budget_split,
            };
            Ok(Loaded::Composite { composite, libs })
        }
    }
}

/// Result of loading. Owns the dylib(s) for the lifetime of the strategy.
pub enum Loaded {
    Single(LoadedStrategy),
    Composite {
        composite: CompositeStrategy,
        libs: Vec<Library>,
    },
}

impl Loaded {
    pub fn into_box(self) -> Box<dyn PackStrategy> {
        match self {
            Loaded::Single(l) => l.strategy,
            Loaded::Composite { composite, libs } => {
                Box::new(CompositeWithLibs {
                    inner: composite,
                    _libs: libs,
                })
            }
        }
    }
}

// Keeps the libs alive alongside the composite once boxed as `dyn PackStrategy`.
// The `_libs` field isn't read; its sole purpose is to live until drop.
#[allow(dead_code)]
struct CompositeWithLibs {
    inner: CompositeStrategy,
    _libs: Vec<Library>,
}

impl PackStrategy for CompositeWithLibs {
    fn on_load(&mut self, config: &str) -> Result<(), agave_pack_strategy::StrategyError> {
        self.inner.on_load(config)
    }
    fn on_progress(&mut self, p: &agave_pack_strategy::ProgressSnapshot) {
        self.inner.on_progress(p)
    }
    fn on_transaction(
        &mut self,
        id: agave_pack_strategy::TxId,
        v: agave_pack_strategy::TxView<'_>,
    ) -> agave_pack_strategy::Ingress {
        self.inner.on_transaction(id, v)
    }
    fn on_worker_response(
        &mut self,
        w: agave_pack_strategy::WorkerId,
        r: agave_pack_strategy::WorkerResponseView<'_>,
    ) -> agave_pack_strategy::TxDecision {
        self.inner.on_worker_response(w, r)
    }
    fn next_batches(
        &mut self,
        b: &agave_pack_strategy::Budget,
    ) -> agave_pack_strategy::SmallVec<[agave_pack_strategy::OutBatch; 4]> {
        self.inner.next_batches(b)
    }
    fn on_unload(&mut self) {
        self.inner.on_unload()
    }
}
