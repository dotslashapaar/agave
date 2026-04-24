use {
    agave_scheduler_bindings::tpu_message_flags,
    agave_scheduling_utils::{bridge::TransactionState, transaction_ptr::TransactionPtr},
    agave_transaction_view::transaction_view::SanitizedTransactionView,
    solana_hash::Hash,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
};

/// Borrowed projection of a single transaction in the bridge's state. Only
/// valid for the duration of the dispatch call — the strategy must not retain
/// it. For anything the strategy wants to keep across slots (scores, fee-payer
/// tracking), derive a small owned value and store that.
///
/// Note: `src_addr` from `TpuToPackMessage` is not retained by the bridge and
/// is therefore not exposed here. Flag bits like `IS_SIMPLE_VOTE`, `FORWARDED`,
/// `FROM_STAKED_NODE` are preserved in `TransactionState.flags`.
#[derive(Clone, Copy)]
pub struct TxView<'a> {
    state: &'a TransactionState,
}

impl<'a> TxView<'a> {
    pub fn new(state: &'a TransactionState) -> Self {
        Self { state }
    }

    /// Underlying sanitized view, for callers that want direct access
    /// (e.g. `solana-compute-budget-instruction::process_compute_budget_instructions`).
    pub fn sanitized(&self) -> &SanitizedTransactionView<TransactionPtr> {
        &self.state.data
    }

    pub fn signatures(&self) -> &[Signature] {
        self.state.data.signatures()
    }

    pub fn static_account_keys(&self) -> &[Pubkey] {
        self.state.data.static_account_keys()
    }

    pub fn recent_blockhash(&self) -> &Hash {
        self.state.data.recent_blockhash()
    }

    /// Convention: fee payer is the first static account key.
    pub fn fee_payer(&self) -> Option<&Pubkey> {
        self.static_account_keys().first()
    }

    pub fn signature(&self) -> Option<&Signature> {
        self.signatures().first()
    }

    pub fn num_instructions(&self) -> u16 {
        self.state.data.num_instructions()
    }

    pub fn num_address_table_lookups(&self) -> u8 {
        self.state.data.num_address_table_lookups()
    }

    pub fn write_locks(&self) -> impl Iterator<Item = &Pubkey> {
        self.state.write_locks()
    }

    pub fn read_locks(&self) -> impl Iterator<Item = &Pubkey> {
        self.state.read_locks()
    }

    pub fn is_simple_vote(&self) -> bool {
        self.state.is_simple_vote()
    }

    pub fn forwarded(&self) -> bool {
        self.state.flags & tpu_message_flags::FORWARDED != 0
    }

    pub fn from_staked_node(&self) -> bool {
        self.state.flags & tpu_message_flags::FROM_STAKED_NODE != 0
    }

    /// Raw `TpuToPackMessage.flags` bits, for callers that want to read new bits
    /// the trait doesn't surface yet.
    pub fn raw_tpu_flags(&self) -> u8 {
        self.state.flags
    }
}
