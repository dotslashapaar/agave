use thiserror::Error;

#[derive(Debug, Error)]
pub enum StrategyError {
    #[error("config parse error: {0}")]
    Config(String),

    #[error("strategy internal error: {0}")]
    Internal(String),
}
