use {
    agave_scheduler_bindings::pack_message_flags::{
        CHECK, EXECUTE,
        check_flags::{LOAD_ADDRESS_LOOKUP_TABLES, LOAD_FEE_PAYER_BALANCE, STATUS_CHECKS},
        execution_flags::{ALL_OR_NOTHING, DROP_ON_FAILURE},
    },
    smallvec::SmallVec,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TxId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkerId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchMode {
    Check,
    Execute,
}

/// High-level flag representation. Converts to the nested
/// [`pack_message_flags`](agave_scheduler_bindings::pack_message_flags) bit set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BatchFlags {
    pub mode: Option<BatchMode>,
    // Execute-mode modifiers
    pub all_or_nothing: bool,
    pub drop_on_failure: bool,
    // Check-mode modifiers
    pub status_checks: bool,
    pub load_fee_payer_balance: bool,
    pub load_address_lookup_tables: bool,
}

impl BatchFlags {
    pub fn execute() -> Self {
        Self {
            mode: Some(BatchMode::Execute),
            ..Self::default()
        }
    }

    pub fn check() -> Self {
        Self {
            mode: Some(BatchMode::Check),
            ..Self::default()
        }
    }

    pub fn with_all_or_nothing(mut self) -> Self {
        self.all_or_nothing = true;
        self
    }

    pub fn with_drop_on_failure(mut self) -> Self {
        self.drop_on_failure = true;
        self
    }

    pub fn with_status_checks(mut self) -> Self {
        self.status_checks = true;
        self
    }

    pub fn with_load_fee_payer_balance(mut self) -> Self {
        self.load_fee_payer_balance = true;
        self
    }

    pub fn with_load_address_lookup_tables(mut self) -> Self {
        self.load_address_lookup_tables = true;
        self
    }

    pub fn to_raw(self) -> u16 {
        let mut raw: u16 = match self.mode.unwrap_or(BatchMode::Execute) {
            BatchMode::Check => CHECK,
            BatchMode::Execute => EXECUTE,
        };
        if matches!(self.mode, Some(BatchMode::Execute) | None) {
            if self.all_or_nothing {
                raw |= ALL_OR_NOTHING;
            }
            if self.drop_on_failure {
                raw |= DROP_ON_FAILURE;
            }
        } else {
            if self.status_checks {
                raw |= STATUS_CHECKS;
            }
            if self.load_fee_payer_balance {
                raw |= LOAD_FEE_PAYER_BALANCE;
            }
            if self.load_address_lookup_tables {
                raw |= LOAD_ADDRESS_LOOKUP_TABLES;
            }
        }
        raw
    }
}

/// A batch a strategy wants the runner to dispatch. `tx_ids` must all have been
/// returned from a prior `on_transaction` call that returned `Ingress::Keep`.
#[derive(Debug, Clone)]
pub struct OutBatch {
    pub worker: WorkerId,
    pub tx_ids: SmallVec<[TxId; 64]>,
    pub flags: BatchFlags,
    pub max_working_slot: u64,
}
