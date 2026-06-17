use log::error;
use std::collections::{HashMap, VecDeque};
use std::io;
use futures_util::StreamExt;
use tokio::fs::File;
use tokio::sync::mpsc;
use tokio::time::{self, Duration};

use crate::account::AccountState;
use crate::csv::{CsvAccountRow, CsvTxRow};
use crate::transaction::{DisputeState, TransActionRecord, TransactionType};

enum ProcessorEvent {
    Batch(Vec<CsvTxRow>),
    InputError(String),
    InputComplete,
}

/// Processes transaction input in batches and accumulates account state.
pub struct TransactionProcessor {
    /// Path to the CSV input file.
    csv_input_file: String,
    /// Number of records to process per batch. Use `-1` to read all at once, `0` is invalid.
    batch_size: i32,
    /// Queue of transactions waiting to be processed in the current batch.
    tx_pending: VecDeque<CsvTxRow>,
    /// Map of client id to account state.
    accounts: HashMap<u16, AccountState>,
    /// Map of transaction id to transaction record, used for dispute resolution.
    tx_history: HashMap<u32, TransActionRecord>,
}

impl TransactionProcessor {
    /// Creates a new transaction processor for the given input source and batch size.
    pub fn new(csv_input_file: String, batch_size: i32) -> Self {
        Self {
            csv_input_file,
            batch_size,
            tx_pending: VecDeque::new(),
            accounts: HashMap::new(),
            tx_history: HashMap::new(),
        }
    }

    /// Run the loop, depending on batch_size, it may run many times.
    pub async fn run(mut self) {
        let (event_tx, mut event_rx) = mpsc::channel::<ProcessorEvent>(16);
        let csv_input_file = self.csv_input_file.clone();
        let batch_size = self.batch_size;

        tokio::spawn(async move {
            Self::read_input_batches(csv_input_file, batch_size, event_tx).await;
        });

        let mut input_complete = false;
        let mut heartbeat = time::interval(Duration::from_millis(250));

        loop {
            tokio::select! {
                maybe_event = event_rx.recv() => {
                    match maybe_event {
                        Some(ProcessorEvent::Batch(batch)) => {
                            self.tx_pending.extend(batch);
                            self.process_transactions();
                        }
                        Some(ProcessorEvent::InputError(message)) => {
                            error!("{}", message);
                        }
                        Some(ProcessorEvent::InputComplete) => {
                            input_complete = true;
                        }
                        None => break,
                    }
                }
                _ = heartbeat.tick() => {
                    if input_complete && self.tx_pending.is_empty() {
                        break;
                    }
                }
            }

            if input_complete && self.tx_pending.is_empty() && event_rx.is_closed() {
                break;
            }
        }

        // We've processed all the pending tx, so output them
        self.write_accounts_to_stdio();
    }

    /// Reads input and publishes batch events into the async processor loop.
    async fn read_input_batches(
        csv_input_file: String,
        batch_size: i32,
        event_tx: mpsc::Sender<ProcessorEvent>,
    ) {
        if batch_size == 0 {
            let _ = event_tx.send(ProcessorEvent::InputError(
                "invalid state, batch_size of zero".to_string(),
            )).await;
            let _ = event_tx.send(ProcessorEvent::InputComplete).await;
            return;
        }

        let input_file = match File::open(&csv_input_file).await {
            Ok(file) => file,
            Err(err) => {
                let _ = event_tx
                    .send(ProcessorEvent::InputError(format!("failed to csv file: {}", err)))
                    .await;
                let _ = event_tx.send(ProcessorEvent::InputComplete).await;
                return;
            }
        };

        let mut deserializer = csv_async::AsyncReaderBuilder::new()
            .trim(csv_async::Trim::All)
            .create_deserializer(input_file);
        let mut tx_rows = deserializer.deserialize::<CsvTxRow>();

        if batch_size == -1 {
            let mut batch = Vec::new();

            while let Some(result) = tx_rows.next().await {
                match result {
                    Ok(record) => batch.push(record),
                    Err(err) => {
                        let _ = event_tx.send(ProcessorEvent::InputError(format!(
                            "failed to deserialize CSV row: {}",
                            err
                        ))).await;
                    }
                }
            }

            if !batch.is_empty() && event_tx.send(ProcessorEvent::Batch(batch)).await.is_err() {
                return;
            }

            let _ = event_tx.send(ProcessorEvent::InputComplete).await;
            return;
        }

        let max_batch_size = batch_size as usize;
        let mut batch = Vec::with_capacity(max_batch_size);

        while let Some(result) = tx_rows.next().await {
            match result {
                Ok(record) => {
                    batch.push(record);
                    if batch.len() == max_batch_size {
                        if event_tx
                            .send(ProcessorEvent::Batch(std::mem::take(&mut batch)))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }
                Err(err) => {
                    let _ = event_tx.send(ProcessorEvent::InputError(format!(
                        "failed to deserialize CSV row: {}",
                        err
                    ))).await;
                }
            }
        }

        if !batch.is_empty() && event_tx.send(ProcessorEvent::Batch(batch)).await.is_err() {
            return;
        }

        let _ = event_tx.send(ProcessorEvent::InputComplete).await;
    }

    /// Processes all currently queued transactions and updates account state.
    fn process_transactions(&mut self) {

        // Here we drain the pending tx queue, and pass to a handler based on the type
        while let Some(input_tx) = self.tx_pending.pop_front() {
            // Process this tx based on its type.
            // Design trade off here - we could proccess is account locked etc here and
            // even tx history lookup, instead, decided to decouple and keep cohesion in each handler.
            // This will allow each handler to handle them differently if needed, flexibility.
            // This has given some repetition, and that needs to be expaned to sub-routines, tech debt.
            match input_tx.r#type {
                TransactionType::Deposit => self.handle_deposit(&input_tx),
                TransactionType::Withdrawal => self.handle_withdrawal(&input_tx),
                TransactionType::Dispute => self.handle_dispute(&input_tx),
                TransactionType::Resolve => self.handle_resolve(&input_tx),
                TransactionType::Chargeback => self.handle_chargeback(&input_tx),
            };
        }
    }

    // tx handler methods
    // ==================

    /// Applies a deposit transaction to the relevant account.
    fn handle_deposit(&mut self, tx: &CsvTxRow) -> bool {
        // Prevent a transaction replay by looking up the transaction
        // in the transaction history, if it exits we have an issue.
        let _ = match self.tx_history.get(&tx.tx) {
            Some(_) => {
                error!("Deposit replay of already processed tx {}", tx.tx);
                return false;
            }
            None => {}
        };

        let amount = match tx.amount {
            Some(a) => a,
            None => {
                error!("missing amount for deposit transaction {}", tx.tx);
                return false;
            }
        };

        self.ensure_account_exists(tx.client);

        let account = match self.accounts.get_mut(&tx.client) {
            Some(a) => a,
            None => {
                error!("account {} not found for tx {}", tx.client, tx.tx);
                return false;
            }
        };

        if Self::is_account_locked(account) {
            error!(
                "account {} is locked; skipping transaction {}",
                tx.client, tx.tx
            );
            return false;
        }

        // increase the available and total funds of the client account
        account.total += amount;
        account.available += amount;

        // All is well, so let's add the tx to our history for later use.
        self.tx_history.insert(
            tx.tx,
            TransActionRecord {
                r#type: tx.r#type,
                client: tx.client,
                amount: tx.amount,
                dispute_state: None,
            },
        );

        true
    }

    /// Applies a withdrawal transaction to the relevant account.
    fn handle_withdrawal(&mut self, tx: &CsvTxRow) -> bool {
        // Prevent a transaction replay by looking up the transaction
        // in the transaction history, if it exits we have an issue.
        let _ = match self.tx_history.get(&tx.tx) {
            Some(_) => {
                error!("Withdrawal replay of already processed tx {}", tx.tx);
                return false;
            }
            None => {}
        };

        let amount = match tx.amount {
            Some(a) => a,
            None => {
                error!("missing amount for withdrawal tx {}", tx.tx);
                return false;
            }
        };

        self.ensure_account_exists(tx.client);

        let account = match self.accounts.get_mut(&tx.client) {
            Some(a) => a,
            None => {
                error!("account {} not found for tx {}", tx.client, tx.tx);
                return false;
            }
        };

        if Self::is_account_locked(account) {
            error!(
                "account {} is locked; skipping transaction {}",
                tx.client, tx.tx
            );
            return false;
        }

        // If a client does not have sufficient available funds the withdrawal should fail and the total amount
        // of funds should not change
        if amount > account.available {
            error!(
                "insufficient funds for client {} on tx {}",
                tx.client, tx.tx
            );
            return false;
        }

        // decrease the available and total funds of the client account
        account.available -= amount;
        account.total -= amount;

        self.tx_history.insert(
            tx.tx,
            TransActionRecord {
                r#type: tx.r#type,
                client: tx.client,
                amount: tx.amount,
                dispute_state: None,
            },
        );

        true
    }

    /// Applies a dispute transaction to the relevant account.
    fn handle_dispute(&mut self, tx: &CsvTxRow) -> bool {
        self.ensure_account_exists(tx.client);

        let account = match self.accounts.get_mut(&tx.client) {
            Some(a) => a,
            None => {
                error!("account {} not found for tx {}", tx.client, tx.tx);
                return false;
            }
        };

        if Self::is_account_locked(account) {
            error!(
                "account {} is locked; skipping transaction {}",
                tx.client, tx.tx
            );
            return false;
        }

        // Lookup the transaction in the transaction history.
        // If the tx doesn't exist in the history we can ignore this tx, log error and return.
        let original_tx = match self.tx_history.get_mut(&tx.tx) {
            Some(t) => t,
            None => {
                error!("dispute refers to unknown tx {}", tx.tx);
                return false;
            }
        };

        // Data integrity, check pending tx and history tx clients match
        if original_tx.client != tx.client {
            error!(
                "pending tx {} client mismatch {} != {} ",
                tx.tx, tx.client, original_tx.client
            );
            return false;
        }

        // Assumption: Only deposits are to be disputed.
        if original_tx.r#type != TransactionType::Deposit {
            error!("dispute tx {} must reference a deposit", tx.tx);
            return false;
        }

        // Get the original amount from the transaction history
        let original_amount = match original_tx.amount {
            Some(a) => a,
            None => {
                // This should not be the case
                error!("transaction history for {} is missing its amount", tx.tx);
                return false;
            }
        };

        // Assumption, a tx under dispute can't be disputed again
        if original_tx.dispute_state == Some(DisputeState::Dispute) {
            error!("tx {} is already under dispute", tx.tx);
            return false;
        }

        // decrease by the amount disputed, their held funds should increase
        // by the amount disputed, while their total funds should remain the same.
        account.available -= original_amount;
        account.held += original_amount;
        original_tx.dispute_state = Some(DisputeState::Dispute);
        true
    }

    /// Applies a resolve transaction to the relevant account.
    fn handle_resolve(&mut self, tx: &CsvTxRow) -> bool {
        self.ensure_account_exists(tx.client);

        let account = match self.accounts.get_mut(&tx.client) {
            Some(a) => a,
            None => {
                error!("account {} not found for tx {}", tx.client, tx.tx);
                return false;
            }
        };

        if Self::is_account_locked(account) {
            error!(
                "account {} is locked; skipping transaction {}",
                tx.client, tx.tx
            );
            return false;
        }

        // Lookup the transaction in the transaction history.
        // If the tx doesn't exist in the history we can ignore this tx, log error and return.
        let original_tx = match self.tx_history.get_mut(&tx.tx) {
            Some(t) => t,
            None => {
                error!("resolve refers to unknown tx {}", tx.tx);
                return false;
            }
        };

        // Data integrity, check pending tx and history tx clients match
        if original_tx.client != tx.client {
            error!(
                "pending tx {} client mismatch {} != {} ",
                tx.tx, tx.client, original_tx.client
            );
            return false;
        }

        // Only only previoulsy disputed tx can be resolved.
        if original_tx.dispute_state != Some(DisputeState::Dispute) {
            error!("tx {} is not under dispute", tx.tx);
            return false;
        }

        // Get the original amount from the transaction history
        let original_amount = match original_tx.amount {
            Some(a) => a,
            None => {
                // This should not be the case
                error!("transaction history for {} is missing its amount", tx.tx);
                return false;
            }
        };

        // clients held funds should decrease by the amount no longer disputed, their available funds
        // should increase by the amount no longer disputed, and their total funds should remain the same
        account.available += original_amount;
        account.held -= original_amount;
        original_tx.dispute_state = Some(DisputeState::Resolve);
        true
    }

    /// Applies a chargeback transaction to the relevant account.
    fn handle_chargeback(&mut self, tx: &CsvTxRow) -> bool {
        self.ensure_account_exists(tx.client);

        let account = match self.accounts.get_mut(&tx.client) {
            Some(a) => a,
            None => {
                error!("account {} not found for tx {}", tx.client, tx.tx);
                return false;
            }
        };

        if Self::is_account_locked(account) {
            error!(
                "account {} is locked; skipping transaction {}",
                tx.client, tx.tx
            );
            return false;
        }

        // Lookup the transaction in the transaction history.
        // If the tx doesn't exist in the history we can ignore this tx, log error and return.
        let original_tx = match self.tx_history.get_mut(&tx.tx) {
            Some(t) => t,
            None => {
                error!("resolve refers to unknown tx {}", tx.tx);
                return false;
            }
        };

        // Data integrity, check pending tx and history tx clients match
        if original_tx.client != tx.client {
            error!(
                "pending tx {} client mismatch {} != {} ",
                tx.tx, tx.client, original_tx.client
            );
            return false;
        }

        // Only only disputed tx have chargeback
        if original_tx.dispute_state != Some(DisputeState::Dispute) {
            error!("tx {} is not under dispute, Chargeback ignored", tx.tx);
            return false;
        }

        // Get the original amount from the transaction history
        let original_amount = match original_tx.amount {
            Some(amount) => amount,
            None => {
                // This should not be the case
                error!("transaction history for {} is missing its amount", tx.tx);
                return false;
            }
        };

        // held funds and total funds should decrease by the amount previously disputed.
        account.held -= original_amount;
        account.total -= original_amount;
        account.locked = true;
        original_tx.dispute_state = Some(DisputeState::Chargeback);
        true
    }

    /// Writes the final account state to standard output as CSV.
    fn write_accounts_to_stdio(&self) {
        let mut writer = ::csv::Writer::from_writer(io::stdout());

        for (client, data) in &self.accounts {
            // Construct a CSV row struct from the key and value for serialization
            let account = CsvAccountRow {
                client: *client,
                available: data.available,
                held: data.held,
                total: data.total,
                locked: data.locked,
            };
            if let Err(err) = writer.serialize(account) {
                error!("failed to write account CSV row: {}", err);
            }
        }

        if let Err(err) = writer.flush() {
            error!("failed to flush CSV output: {}", err);
        }
    }

    // Helper methods
    // ==============

    /// Returns `true` if the account is locked, `false` otherwise.
    fn is_account_locked(account: &AccountState) -> bool {
        if account.locked {
            return true;
        }
        false
    }

    /// Creates a new client record with the client id if one doesn't exist.
    /// As per the spec: "If a client doesn't exist create a new record".
    fn ensure_account_exists(&mut self, client: u16) {
        if !self.accounts.contains_key(&client) {
            error!(
                "account {} does not exist yet, creating new account",
                client
            );
            self.accounts.insert(client, AccountState::default());
        }
    }
}
