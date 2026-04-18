use crate::transaction::TransactionType;
use serde::{Deserialize, Serialize};

/// Contains items specifically for the CSV input.
/// A CSV output row for serialized account state.
#[derive(Serialize)]
pub struct CsvAccountRow {
    pub client: u16,
    pub available: f64,
    pub held: f64,
    pub total: f64,
    pub locked: bool,
}

/// A CSV transaction row, purely for input.
#[derive(Debug, Deserialize)]
pub struct CsvTxRow {
    /// The transaction operation type.
    pub r#type: TransactionType,
    /// The client account identifier.
    pub client: u16,
    /// The unique transaction identifier.
    pub tx: u32,
    /// The transaction amount, when applicable.
    pub amount: Option<f64>,
}
