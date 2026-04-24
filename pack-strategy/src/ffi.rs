//! FFI surface for dylib-loaded strategies.
//!
//! Strategies export two symbols:
//!
//! ```ignore
//! #[no_mangle]
//! pub unsafe fn _agave_pack_strategy_create() -> *mut dyn PackStrategy;
//!
//! #[no_mangle]
//! pub unsafe fn _agave_pack_strategy_rustc_version() -> *const core::ffi::c_char;
//! ```
//!
//! The loader reads the rustc-version symbol first and refuses to load the
//! dylib if it does not byte-match the runner's own build rustc version.
//! Because `*mut dyn Trait` is a Rust-ABI fat pointer, strategies must be
//! compiled with the exact same rustc version as the runner; the version
//! guard converts an otherwise-UB mismatch into a clear operator-facing
//! error.

use crate::PackStrategy;

pub type StrategyConstructor = unsafe fn() -> *mut dyn PackStrategy;
pub type RustcVersionFn = unsafe fn() -> *const core::ffi::c_char;

pub const CREATE_SYMBOL: &[u8] = b"_agave_pack_strategy_create";
pub const RUSTC_VERSION_SYMBOL: &[u8] = b"_agave_pack_strategy_rustc_version";

/// The rustc version the current crate was built with, injected by `build.rs`.
/// Strategies should expose the same constant via `_agave_pack_strategy_rustc_version`.
pub const RUSTC_VERSION: &str = env!("PACK_STRATEGY_RUSTC_VERSION");

/// Zero-terminated form suitable for returning from
/// `_agave_pack_strategy_rustc_version`.
pub const RUSTC_VERSION_CSTR: &[u8] = concat!(env!("PACK_STRATEGY_RUSTC_VERSION"), "\0").as_bytes();

/// Convenience macro for strategy crates: emits both required FFI symbols.
///
/// ```ignore
/// agave_pack_strategy::export_strategy!(MyStrategy::default());
/// ```
#[macro_export]
macro_rules! export_strategy {
    ($ctor:expr) => {
        #[unsafe(no_mangle)]
        pub unsafe fn _agave_pack_strategy_create() -> *mut dyn $crate::PackStrategy {
            ::std::boxed::Box::into_raw(::std::boxed::Box::new($ctor))
        }

        #[unsafe(no_mangle)]
        pub unsafe fn _agave_pack_strategy_rustc_version() -> *const ::core::ffi::c_char {
            $crate::ffi::RUSTC_VERSION_CSTR.as_ptr() as *const ::core::ffi::c_char
        }
    };
}
