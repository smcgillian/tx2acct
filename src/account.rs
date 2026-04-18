/// Represents the internal state of a client account.
///
/// Account is stored as a hashmap<clientid, AccountState)
/// There's a design trade off here.  By pulling the Client ID out of the Account
/// struct we can use hashmaps which often have O(1) lookup.  Having it split is a little awkward when
/// outputting the CSV and we need extra formatting.  If we left client id in the
/// Account struct, we could have two sources of truth and that is bad and inefficent.

#[derive(Debug, Clone, Copy, Default)]
pub struct AccountState {
    /// Funds available for withdrawal or spending.
    pub available: f64,
    /// Funds currently held due to disputes.
    pub held: f64,
    /// Total funds in the account.
    pub total: f64,
    /// Whether the account is locked.
    pub locked: bool,
}
