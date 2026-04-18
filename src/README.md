
# Components

## Account
Account is stored as a hashmap<clientid, AccountState)
There's a design trade off here.  By pulling the Client ID out of the Account 
struct we can use O(1) hashmap lookups on the client id.  Having it split is a little awkward when 
outputting the CSV and we need a formatting method.  If we left client id in the
Account struct, we could have two sources of truth and that is bad and inefficent with duplication.


## TransactionProcessor
### pending_tx - Unprocesses transaction queue
For this coding challenge, tx are loaded from a file.  Using this pending tx queue decouples the tx to be processed from the source of the tx.  

Having this separation allow the source of tx to be changed and/or optimized, such as being read from a DB table and the rest of the system won't care or need to know.  This would allow threading to be employed, however, transaction would need to be processed in order they occured so this needs to be critical in a new source of tx.

&&& write_accounts_to_stdio
This method construts and CSV row from the accounts hash map.  Possible options on production are to replace this with updating persistant DB storeage.

## Transaction History
### Why is it needed
The following transaction types

- Dispute
- Resolve
- Chargeback

Are all only referenced by the tx ID and the record does not contain the value.  We need to be able to lookup the value.

### How is it stored
Is this example, it's stored in a hashmap

tx id, TansDetails

This allows fast O(1) lookups.

For this coding exercise its stored in memory.  In the real world it's would be stored in persistant storeage, however, in the real world we wouldn't be getting transactions from a file, we'd be getting those from a similar persistant storeage.  

The GetTransaction is async on purpose to allow for the change from memory to slow storge mechanism, this allows low couplign and high cohesion with the caller of GetTransaction not needeing to know how the transaction history is implemeted and alloweing ot the be changed later as required.

# Config

## Batch size

| Value | Behavior |
|---|---|
| 0 | Error |
| -1 | Load entire file or EOF into the transaction queue |
| > 0 (N) | Populates the transaction queue in N batches |


# How am I handling errors?

## Error Logging
The code uses `env_logger`.  The application only writes errors (no regular log, debug, trace) and those are written to stderr which will not alter the stdout using for the program output.


## Example CLI usage to get errors

Errors can be redirected to a file at runtime:

```bash
RUST_LOG=info cargo run -- transactions.csv 2> error.log
```

## DevOps

For production deployments such as system services, errors could be redirected as required, just an example:

StandardError=append:/var/log/error.log


# Peformance
- Accounts - Accounts are stored in a hashmap for O(1) lookup time, key: client ID, value: account data.
- TransactionHistory - Transaction history is stored in a hashmap for O(1) lookup time, key: tx, value: tx data.

# Assumptions
- New clients - The specificaiton says "If a client doesn't exist create a new record;".  The code treats this literally but there's some issues with this.  If this tx is a anything other than a deposit, the account statte won't be appropriate, withdrawals won't occur, insufficient funds, resolve, dispute and chargeback won't have any previous tx and will fail.
- Locked Account - If an account is locked, no transactions will be processed for that account.  The implementation records these ignored transactions by logging an error but this is sub-optimal and they should be recorded in some autit log, beyond the scope of the exercise.
- Chargeback: The account should be locked even if no original tx is found as a security measure.
- Errors.  I assume we want to be able to see errors, so not in the spec but the code logs to standard err.  This has erros and audit if, such as unprocessed tx and account creation.
- Acount creation - The spec states ""
- Disputes: 

Disputes are only for depostis.

From the spec it says "A dispute represents a client's claim that a transaction was erroneous and should be reversed.".  My understanding is that this only pertias to "a malicious actor may try to deposit fiat funds, purchase and withdraw
BTC, and then reverse their fiat deposit."  If we apply disputes to withdrawals, we could go into netagive held funds which doesn't make too mcuh sense, unless this is some other fraud claim beyond the scope of the chargeback.  If I had test data, I could compare and see if any disputes applied to withrawals but agian this seems like a different fraud issue.

In real life I would clarify this with the team but applying this assumption here

# AI use
- AI used for a lot of general grunt work and not design.  Prevously we'd used IDE refactor and Class Wizards for code generation but it's quick to say "Create struct in csv.rs with these fields", it will create the file and setup the boiler plate to save time.
- Fast creating of framework like setting up logging, init_logging.
- AI assisted and manually coded/adjusted to serialize/deserialize CSV
- Research on syntax, e.g. exact hashmap syntax to speed up dev. Old days we'd use Google, scan the results, read docs/ read StackOverflow.. get what we need.  Asking the AI, combines a lot of this to one task fast answer.  However, I often double the docs again too.
- Refactoring - Renamed structs and variables, some a few times.  AI used to do some grunt work such as move the CSV structs to their own separte file and update use:: statements, for speed.
- AI used to format the  "Batch size" table above in this doc.

AI NOT used for:
- AI NOT used for any design.
- AI NOT used to build the code, all terminal manual.
- AI NOT used to analyse any std output, all manual.
- Vscode Copiloet auto-complete I have turned off by default, NO auto-complete used.

Testing
- Gave AI a try at test data but abandoned it and edited it manually.

Comment on AI value/worth:  AI seems to be useful for smaller atonomous tasks, I know from past use it can do wildy odd things.  I can do some great thigs abut ad the same type produce the craziest spaghetti code.  A number of times AI randomly changed parts of the code even when I asked it to do an indepentant task, like refactor a struct name, it would alter other parts fo the code.



I feel AI is useful but I'm not sure how useful yet or how much time it saves if any.

Definatley a great replacement for find/replace and class/method wizards as seen in some IDEs.

Doc
- Rust docs initially generated by AI for speed, but then manually reviewed and edited for correctness.

# FMT and Clippy
- Both were run on the source files and issued fixed, mainly comment locations

# External Resources
- CSV Crate - Example with Serde -  https://docs.rs/csv/latest/csv/
- Hash maps - 
https://doc.rust-lang.org/std/collections/struct.HashMap.html
- Raw identifiers - https://doc.rust-lang.org/rust-by-example/compatibility/raw_identifiers.html

# Known Issues
## Precision
I haven't yet implemented serialzation to 4 decimal places.  I believe I need to implement some custom for serde, breadcrumbs: https://serde.rs/custom-date-format.html

## Test Cases
The app is missing automated tests, very bad.  It's crititcal these are added.

## Tech Debt
There's a lot of repetition in the handlers, these need to be moved to common methods so code isn't repeated and can be updated/fixed in one place.