//! The wallet's API: the contract every transport is generated from.

use kakarot::{Ctx, Messages, Page, Result, Usecase};

use crate::domain::{Account, Audited, Deposit, Entry, GetAccount, ImportResult, ListEntries, OpenAccount, Transfer, TransferDone};
use crate::usecase::{self, Accounts, Audit, Events};

/// The contract.
#[kakarot::service("wallet")]
pub trait WalletService {
    /// Open an account for the caller.
    #[http("POST /accounts")]
    #[grpc]
    async fn open_account(&self, ctx: Ctx, input: OpenAccount) -> Result<Account>;

    /// Read one of the caller's accounts.
    #[http("GET /accounts/{id}")]
    #[grpc]
    async fn get_account(&self, ctx: Ctx, input: GetAccount) -> Result<Account>;

    /// Add money to one of the caller's accounts.
    #[http("POST /accounts/{id}/deposits")]
    #[grpc]
    async fn deposit(&self, ctx: Ctx, input: Deposit) -> Result<Account>;

    /// Move money from one of the caller's accounts.
    #[http("POST /transfers")]
    #[grpc]
    async fn transfer(&self, ctx: Ctx, input: Transfer) -> Result<TransferDone>;

    /// A page of an account's ledger.
    #[http("GET /accounts/{id}/entries")]
    #[grpc]
    async fn list_entries(&self, ctx: Ctx, input: ListEntries) -> Result<Page<Entry>>;

    /// Deposits, one per NDJSON line (one per message over gRPC).
    #[http("POST /deposits/import")]
    #[grpc]
    async fn import_deposits(&self, ctx: Ctx, input: Messages<Deposit>) -> Result<ImportResult>;

    /// Handles the `transfer.completed` event.
    #[queue("transfer.completed")]
    async fn audit_transfer(&self, ctx: Ctx, input: TransferDone) -> Result<Audited>;
}

/// The wallet service: the usecases it composes.
pub struct Wallet<A, E, T> {
    /// Opening.
    pub open: usecase::OpenAccount<A>,
    /// Reading.
    pub get: usecase::GetAccount<A>,
    /// Depositing.
    pub deposit: std::rc::Rc<usecase::Deposit<A>>,
    /// Transferring.
    pub transfer: usecase::Transfer<A, E>,
    /// The ledger.
    pub entries: usecase::ListEntries<A>,
    /// Bulk deposits.
    pub import: usecase::ImportDeposits<A>,
    /// Auditing.
    pub audit: usecase::AuditTransfer<T>,
}

impl<A: Accounts, E: Events, T: Audit> WalletService for Wallet<A, E, T> {
    async fn open_account(&self, ctx: Ctx, input: OpenAccount) -> Result<Account> {
        self.open.execute(ctx, input).await
    }
    async fn get_account(&self, ctx: Ctx, input: GetAccount) -> Result<Account> {
        self.get.execute(ctx, input).await
    }
    async fn deposit(&self, ctx: Ctx, input: Deposit) -> Result<Account> {
        self.deposit.execute(ctx, input).await
    }
    async fn transfer(&self, ctx: Ctx, input: Transfer) -> Result<TransferDone> {
        self.transfer.execute(ctx, input).await
    }
    async fn list_entries(&self, ctx: Ctx, input: ListEntries) -> Result<Page<Entry>> {
        self.entries.execute(ctx, input).await
    }
    async fn import_deposits(&self, ctx: Ctx, input: Messages<Deposit>) -> Result<ImportResult> {
        self.import.stream(ctx, input).await
    }
    async fn audit_transfer(&self, ctx: Ctx, input: TransferDone) -> Result<Audited> {
        self.audit.execute(ctx, input).await
    }
}
