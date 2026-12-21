use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::DomainError;
use crate::models::account::Currency;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryDirection {
    Debit,
    Credit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerEntry {
    pub id: Uuid,
    pub transaction_id: Uuid,
    pub account_id: Uuid,
    pub direction: EntryDirection,
    /// Siempre positivo; el signo contable lo determina `direction`
    pub amount: Decimal,
    pub currency: Currency,
    pub created_at: DateTime<Utc>,
}

/// Invariante de dominio: Representa un par contable indivisible donde Débito == Crédito.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BalancedTransaction {
    pub transaction_id: Uuid,
    pub payment_id: Uuid,
    pub debit: LedgerEntry,
    pub credit: LedgerEntry,
}

impl BalancedTransaction {
    pub fn create(
        payment_id: Uuid,
        source_account_id: Uuid,
        destination_account_id: Uuid,
        amount: Decimal,
        currency: Currency,
    ) -> Result<Self, DomainError> {
        if amount <= Decimal::ZERO {
            return Err(DomainError::InvalidAmount(amount));
        }

        let transaction_id = Uuid::new_v4();
        let now = Utc::now();

        let debit = LedgerEntry {
            id: Uuid::new_v4(),
            transaction_id,
            account_id: source_account_id,
            direction: EntryDirection::Debit,
            amount,
            currency,
            created_at: now,
        };

        let credit = LedgerEntry {
            id: Uuid::new_v4(),
            transaction_id,
            account_id: destination_account_id,
            direction: EntryDirection::Credit,
            amount,
            currency,
            created_at: now,
        };

        // Verificación matemática explícita de partida doble
        let net_sum = credit.amount - debit.amount;
        if net_sum != Decimal::ZERO {
            return Err(DomainError::UnbalancedLedgerEntry(net_sum));
        }

        Ok(Self {
            transaction_id,
            payment_id,
            debit,
            credit,
        })
    }
}
