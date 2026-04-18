use log::error;
use std::collections::{HashMap, VecDeque};
use std::io;

use crate::account::AccountState;
use crate::csv::{CsvAccountRow, CsvTxRow};
use crate::transaction::{DisputeState, TransActionRecord, TransactionType};

/// Processes transaction input in batches and accumulates account state.
pub struct TransactionProcessor {
    /// Path to the CSV input file.
    csv_input_file: String,
    /// Number of records to process per batch. Use `-1` to read all at once, `0` is invalid.
    batch_size: i32,
    /// Whether there is more input to be read.
    pending_input: bool,
    /// Queue of transactions waiting to be processed in the current batch.
    tx_pending: VecDeque<CsvTxRow>,
    /// Number of records already consumed from the CSV file across prior batches.
    csv_record_offset: usize,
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
            pending_input: true,
            tx_pending: VecDeque::new(),
            csv_record_offset: 0,
            accounts: HashMap::new(),
            tx_history: HashMap::new(),
        }
    }

    /// Run the loop, depending on batch_size, it may run many times.
    pub fn run(mut self) {
        while self.pending_input {
            self.populate_pending_queue();

            // If we don't have any more data, don't process it
            if self.tx_pending.is_empty() {
                break;
            }

            // Batch process the transations now in our queue
            self.process_transactions();
        }

        // We've processed all the pending tx, so output them
        self.write_accounts_to_stdio();
    }

    /// Loads a batch of transactions into the pending queue.
    fn populate_pending_queue(&mut self) {
        // Make sure our batch list is clean so we don't duplicate
        // input transaction records.
        self.tx_pending.clear();

        // We've specifiied this is an invalid batch size, but we need to check it anyway.
        if self.batch_size == 0 {
            error!("invalid state, batch_size of zero");
            self.pending_input = false;
            return;
        }

        // Setup the csv reader
        let mut rdr = match ::csv::ReaderBuilder::new()
            .trim(::csv::Trim::All)
            .from_path(&self.csv_input_file)
        {
            Ok(rdr) => rdr,
            Err(err) => {
                error!("failed to csv file: {}", err);
                self.pending_input = false;
                return;
            }
        };

        // -1 We need to read all the input from stdin to EOF
        if self.batch_size == -1 {
            for result in rdr.deserialize() {
                match result {
                    Ok(record) => self.tx_pending.push_back(record),
                    Err(err) => error!("failed to deserialize CSV row: {}", err),
                }
            }

            self.pending_input = false;
            return;
        }

        // Batch > 0, Read that batch of inputs, note this updates the csv_record_offset for the next batch
        for result in rdr
            .deserialize()
            .skip(self.csv_record_offset)
            .take(self.batch_size as usize)
        {
            match result {
                Ok(record) => self.tx_pending.push_back(record),
                Err(err) => error!("failed to deserialize CSV row: {}", err),
            }
        }

        // Check if we have any more data, if we do then update what we read so
        // far to the offeset.
        if self.tx_pending.is_empty() {
            self.pending_input = false;
        } else {
            self.csv_record_offset += self.tx_pending.len();
        }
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
