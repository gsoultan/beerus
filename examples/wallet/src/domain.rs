//! The wallet's domain types, which are also its DTOs. Amounts are integer
//! minor units (cents), never floats.

use std::borrow::Cow;
use std::sync::LazyLock;

use kakarot::middleware::{Keyed, Validate};
use kakarot::{Code, Error, HttpRequest, PageRequest, Result, Schema};
use kinetio_http::json::{FromJson, ToJson};
use kinetio_http::protobuf::Message;

/// This service's own error code; the app maps it to HTTP 422 and gRPC
/// `FAILED_PRECONDITION`.
pub static INSUFFICIENT_FUNDS: LazyLock<Code> = LazyLock::new(|| Code::new("insufficient_funds"));

/// A ledger entry for a deposit.
pub const KIND_DEPOSIT: &str = "deposit";
/// A ledger entry for money leaving in a transfer.
pub const KIND_TRANSFER_OUT: &str = "transfer_out";
/// A ledger entry for money arriving in a transfer.
pub const KIND_TRANSFER_IN: &str = "transfer_in";

/// The authenticated caller: the typed principal carried in the context.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct User {
    /// Who.
    pub id: String,
}

/// A balance held for one owner.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Account {
    /// Its id.
    #[proto(1)]
    pub id: String,
    /// The user it belongs to.
    #[proto(2)]
    pub owner: String,
    /// In minor units.
    #[proto(3)]
    pub balance: i64,
    /// When it was opened, RFC 3339.
    #[proto(4)]
    pub created_at: String,
}

/// Opens an account for the caller. It has no fields: the owner comes from
/// the principal, never from the request.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct OpenAccount {}

/// Reads one account.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct GetAccount {
    /// Which.
    #[proto(1)]
    #[http(path = "id")]
    pub id: String,
}

/// Adds money to an account. Also one line of a bulk import.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, FromJson, ToJson, Schema, Message)]
pub struct Deposit {
    /// Which account.
    #[proto(1)]
    #[http(path = "id")]
    pub account_id: String,
    /// How much.
    #[proto(2)]
    pub amount: i64,
}

impl Validate for Deposit {
    fn validate(&self) -> Result<()> {
        let mut fields = Vec::new();
        if self.account_id.is_empty() {
            fields.push(("account_id", "required"));
        }
        if self.amount <= 0 {
            fields.push(("amount", "must be positive"));
        }
        if fields.is_empty() {
            return Ok(());
        }
        Err(Error::invalid("invalid deposit", fields))
    }
}

/// Moves money between two accounts.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct Transfer {
    /// From one of the caller's accounts.
    #[proto(1)]
    pub from: String,
    /// To any account.
    #[proto(2)]
    pub to: String,
    /// How much.
    #[proto(3)]
    pub amount: i64,
    /// Makes a retried transfer safe; HTTP callers send it as the
    /// `Idempotency-Key` header.
    #[proto(4)]
    #[http(header = "Idempotency-Key")]
    pub key: String,
}

impl Validate for Transfer {
    fn validate(&self) -> Result<()> {
        let mut fields = Vec::new();
        if self.from.is_empty() {
            fields.push(("from", "required"));
        }
        if self.to.is_empty() {
            fields.push(("to", "required"));
        }
        if !self.from.is_empty() && self.from == self.to {
            fields.push(("to", "must differ from from"));
        }
        if self.amount <= 0 {
            fields.push(("amount", "must be positive"));
        }
        if fields.is_empty() {
            return Ok(());
        }
        Err(Error::invalid("invalid transfer", fields))
    }
}

impl Keyed for Transfer {
    /// The wiring scopes keys to the caller, so one user can never replay
    /// another's transfer.
    fn idempotency_key(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.key)
    }
}

/// The result of a transfer and the payload of `transfer.completed`.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct TransferDone {
    /// The transfer's id.
    #[proto(1)]
    pub id: String,
    /// The debited account.
    #[proto(2)]
    pub from: String,
    /// The credited account.
    #[proto(3)]
    pub to: String,
    /// How much moved.
    #[proto(4)]
    pub amount: i64,
    /// The debited account's balance afterwards.
    #[proto(5)]
    pub from_balance: i64,
    /// When, RFC 3339.
    #[proto(6)]
    pub at: String,
}

/// One line of an account's ledger. `amount` is signed.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Entry {
    /// Its id.
    #[proto(1)]
    pub id: String,
    /// The account.
    #[proto(2)]
    pub account_id: String,
    /// `deposit`, `transfer_out` or `transfer_in`.
    #[proto(3)]
    pub kind: String,
    /// Signed, in minor units.
    #[proto(4)]
    pub amount: i64,
    /// The transfer's id, for a transfer.
    #[proto(5)]
    pub reference: String,
    /// When, RFC 3339.
    #[proto(6)]
    pub created_at: String,
}

/// Pages through an account's ledger, oldest first.
#[derive(Clone, Debug, Default, PartialEq, HttpRequest, Message)]
pub struct ListEntries {
    /// Which account.
    #[proto(1)]
    #[http(path = "id")]
    pub account_id: String,
    /// Which page.
    #[proto(2)]
    #[http(flatten)]
    pub page: PageRequest,
}

/// The summary of a bulk deposit import.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct ImportResult {
    /// How many deposits.
    #[proto(1)]
    pub deposits: i64,
    /// Their sum.
    #[proto(2)]
    pub total: i64,
}

/// The result of recording a completed transfer.
#[derive(Clone, Debug, Default, PartialEq, ToJson, FromJson, Schema, Message)]
pub struct Audited {
    /// The transfer.
    #[proto(1)]
    pub transfer_id: String,
}
