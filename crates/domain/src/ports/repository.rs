use async_trait::async_trait;
use uuid::Uuid;

use crate::error::DomainError;
use crate::models::account::Account;
use crate::models::entry::BalancedTransaction;
use crate::models::payment::Payment;

#[async_trait]
pub trait LedgerRepository: Send + Sync {
    /// Ejecuta la liquidación atómica: bloquea cuentas en orden determinista,
    /// valida saldo actual en BD, persiste los asientos y guarda el evento Outbox.
    async fn execute_settlement(
        &self,
        payment: &Payment,
        transaction: &BalancedTransaction,
    ) -> Result<(), DomainError>;

    async fn find_account(&self, account_id: Uuid) -> Result<Option<Account>, DomainError>;
}
