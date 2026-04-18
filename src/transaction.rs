use serde::Deserialize;

/// The supported transaction types
///
/// These are used as the static type of a tx and the dynamic dispute_state
#[derive(Debug, Deserialize, Copy, Clone, PartialEq)]
#[serde(rename_all = "lowercase")] // added by AI
pub enum TransactionType {
    /// Adds funds to a client account.
    Deposit,
    /// Removes funds from a client account if available.
    Withdrawal,
    /// Places the referenced transaction amount under dispute.
    Dispute,
    /// Resolves a prior dispute and releases held funds.
    Resolve,
    /// Finalizes a dispute by reversing funds and locking the account.
    Chargeback,
}

#[derive(Debug, PartialEq)]
pub enum DisputeState {
    /// Places the referenced transaction amount under dispute.
    Dispute,
    /// Resolves a prior dispute and releases held funds.
    Resolve,
    /// Finalizes a dispute by reversing funds and locking the account.
    Chargeback,
}

/// Represents a record in the transaction history with a dispute_state.
pub struct TransActionRecord {
    /// The transaction operation type.
    pub r#type: TransactionType,
    /// The client account identifier.
    pub client: u16,
    /// The transaction amount, when applicable.
    pub amount: Option<f64>,
    /// The dispute lifecycle state for this transaction, when present.
    pub dispute_state: Option<DisputeState>,
}
