//! The wallet's business rules and the ports they need.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::SystemTime;

use kakarot::middleware::Validate;
use kakarot::{auth, encoding, within, Code, Ctx, Error, Messages, Page, Result, TxManager, Usecase};

use crate::domain::{self, Account, Audited, Entry, ImportResult, TransferDone, User, INSUFFICIENT_FUNDS};

/// The persistence port.
#[allow(async_fn_in_trait)]
pub trait Accounts {
    /// Open an account for `owner`.
    async fn create(&self, ctx: &Ctx, owner: &str) -> Result<Account>;
    /// One account.
    async fn get(&self, ctx: &Ctx, id: &str) -> Result<Account>;
    /// The accounts, locked for update until the transaction in `ctx`
    /// ends, always in the same order so two transfers cannot deadlock.
    async fn lock(&self, ctx: &Ctx, ids: &[&str]) -> Result<BTreeMap<String, Account>>;
    /// Change an account's balance by `delta`, record the ledger entry and
    /// return the new balance.
    async fn apply(&self, ctx: &Ctx, a: &Account, kind: &str, delta: i64, reference: &str) -> Result<i64>;
    /// A page of an account's ledger, oldest first.
    async fn entries(&self, ctx: &Ctx, account_id: &str, cursor: &str, limit: usize) -> Result<Page<Entry>>;
}

/// The port for domain events (the transactional outbox).
#[allow(async_fn_in_trait)]
pub trait Events {
    /// A transfer committed.
    async fn transfer_completed(&self, ctx: &Ctx, t: &TransferDone) -> Result<()>;
}

/// The port a compliance system implements.
#[allow(async_fn_in_trait)]
pub trait Audit {
    /// Record a transfer. Events arrive at least once, so accept repeats.
    async fn record(&self, ctx: &Ctx, t: &TransferDone) -> Result<()>;
}

/// The authenticated user. Transport middleware put it in `ctx`; the same
/// code serves HTTP and gRPC.
fn caller(ctx: &Ctx) -> Result<User> {
    auth::from::<User>(ctx).cloned().ok_or_else(|| Error::new(Code::UNAUTHORIZED, "authentication required"))
}

/// A foreign account answers not found, not forbidden, so account ids
/// cannot be probed.
fn owned(u: &User, a: &Account) -> Result<()> {
    if a.owner != u.id {
        return Err(Error::not_found("account", &a.id));
    }
    Ok(())
}

/// Opens an account owned by the caller.
pub struct OpenAccount<A> {
    /// Where accounts are.
    pub accounts: Rc<A>,
}

impl<A: Accounts> Usecase<domain::OpenAccount, Account> for OpenAccount<A> {
    async fn execute(&self, ctx: Ctx, _input: domain::OpenAccount) -> Result<Account> {
        let who = caller(&ctx)?;
        self.accounts.create(&ctx, &who.id).await
    }
}

/// Reads one of the caller's accounts.
pub struct GetAccount<A> {
    /// Where accounts are.
    pub accounts: Rc<A>,
}

impl<A: Accounts> Usecase<domain::GetAccount, Account> for GetAccount<A> {
    async fn execute(&self, ctx: Ctx, input: domain::GetAccount) -> Result<Account> {
        let who = caller(&ctx)?;
        let a = self.accounts.get(&ctx, &input.id).await?;
        owned(&who, &a)?;
        Ok(a)
    }
}

/// Adds money to one of the caller's accounts.
pub struct Deposit<A> {
    /// Where accounts are.
    pub accounts: Rc<A>,
    /// The transaction.
    pub tx: Rc<dyn TxManager>,
}

impl<A: Accounts> Usecase<domain::Deposit, Account> for Deposit<A> {
    async fn execute(&self, ctx: Ctx, input: domain::Deposit) -> Result<Account> {
        let who = caller(&ctx)?;
        within(&*self.tx, ctx, async |ctx: Ctx| {
            let mut locked = self.accounts.lock(&ctx, &[&input.account_id]).await?;
            let mut a = locked.remove(&input.account_id).ok_or_else(|| Error::not_found("account", &input.account_id))?;
            owned(&who, &a)?;
            a.balance = self.accounts.apply(&ctx, &a, domain::KIND_DEPOSIT, input.amount, "").await?;
            Ok(a)
        })
        .await
    }
}

/// Moves money from one of the caller's accounts to any account. Both rows
/// are locked, both balances and ledger entries change, and the event is
/// written, in one transaction: all of it happens or none of it.
pub struct Transfer<A, E> {
    /// Where accounts are.
    pub accounts: Rc<A>,
    /// Where events go.
    pub events: Rc<E>,
    /// The transaction.
    pub tx: Rc<dyn TxManager>,
}

impl<A: Accounts, E: Events> Usecase<domain::Transfer, TransferDone> for Transfer<A, E> {
    async fn execute(&self, ctx: Ctx, input: domain::Transfer) -> Result<TransferDone> {
        let who = caller(&ctx)?;
        let mut done = TransferDone {
            id: encoding::uuid_v4(),
            from: input.from.clone(),
            to: input.to.clone(),
            amount: input.amount,
            from_balance: 0,
            at: encoding::rfc3339(SystemTime::now()),
        };
        within(&*self.tx, ctx, async |ctx: Ctx| {
            let locked = self.accounts.lock(&ctx, &[&input.from, &input.to]).await?;
            let (Some(from), Some(to)) = (locked.get(&input.from), locked.get(&input.to)) else {
                return Err(Error::not_found("account", &input.to));
            };
            owned(&who, from)?;
            if from.balance < input.amount {
                return Err(Error::new(*INSUFFICIENT_FUNDS, "balance is lower than the transfer amount"));
            }
            done.from_balance = self.accounts.apply(&ctx, from, domain::KIND_TRANSFER_OUT, -input.amount, &done.id).await?;
            self.accounts.apply(&ctx, to, domain::KIND_TRANSFER_IN, input.amount, &done.id).await?;
            self.events.transfer_completed(&ctx, &done).await
        })
        .await?;
        Ok(done)
    }
}

/// Pages through the ledger of one of the caller's accounts.
pub struct ListEntries<A> {
    /// Where accounts are.
    pub accounts: Rc<A>,
}

impl<A: Accounts> Usecase<domain::ListEntries, Page<Entry>> for ListEntries<A> {
    async fn execute(&self, ctx: Ctx, input: domain::ListEntries) -> Result<Page<Entry>> {
        let who = caller(&ctx)?;
        let a = self.accounts.get(&ctx, &input.account_id).await?;
        owned(&who, &a)?;
        let limit = usize::try_from(input.page.size(20, 100)).unwrap_or(20);
        self.accounts.entries(&ctx, &input.account_id, &input.page.cursor, limit).await
    }
}

/// Applies a stream of deposits, each in its own transaction, and stops
/// at the first one that fails.
pub struct ImportDeposits<A> {
    /// One deposit.
    pub deposit: Rc<Deposit<A>>,
}

impl<A: Accounts> ImportDeposits<A> {
    /// Run the import.
    ///
    /// # Errors
    /// The first failing line's error.
    pub async fn stream(&self, ctx: Ctx, mut input: Messages<domain::Deposit>) -> Result<ImportResult> {
        let mut res = ImportResult::default();
        while let Some(d) = input.next().await {
            let d = d?;
            d.validate()?;
            let amount = d.amount;
            self.deposit.execute(ctx.clone(), d).await?;
            res.deposits += 1;
            res.total += amount;
        }
        Ok(res)
    }
}

/// Records a completed transfer. It runs from the queue, so it has no
/// caller.
pub struct AuditTransfer<T> {
    /// The compliance system.
    pub audit: Rc<T>,
}

impl<T: Audit> Usecase<TransferDone, Audited> for AuditTransfer<T> {
    async fn execute(&self, ctx: Ctx, t: TransferDone) -> Result<Audited> {
        self.audit.record(&ctx, &t).await?;
        Ok(Audited { transfer_id: t.id })
    }
}
