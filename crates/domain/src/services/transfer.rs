// crates/domain/src/services/transfer.rs
use rust_decimal::Decimal;
use std::sync::Arc;
use uuid::Uuid;

use crate::error::DomainError;
use crate::models::account::Account;
use crate::models::entry::BalancedTransaction;
use crate::models::payment::Payment;
use crate::ports::LedgerRepository;

pub struct TransferService {
    repo: Arc<dyn LedgerRepository>,
}

impl TransferService {
    pub fn new(repo: Arc<dyn LedgerRepository>) -> Self {
        Self { repo }
    }

    pub async fn process_transfer(
        &self,
        idempotency_key: Uuid,
        source: &Account,
        destination: &Account,
        amount: Decimal,
    ) -> Result<Payment, DomainError> {
        // 1. Validaciones de reglas de negocio sobre las cuentas
        if !source.is_active() {
            return Err(DomainError::AccountInactive(source.id));
        }
        if !destination.is_active() {
            return Err(DomainError::AccountInactive(destination.id));
        }
        if source.currency != destination.currency {
            return Err(DomainError::CurrencyMismatch {
                source_currency: source.currency.to_string(),
                dest_currency: destination.currency.to_string(),
            });
        }
        if source.balance < amount {
            return Err(DomainError::InsufficientFunds {
                account_id: source.id,
                available: source.balance,
                required: amount,
            });
        }

        // 2. Creación y transición de estados del pago
        let mut payment = Payment::new(
            idempotency_key,
            source.id,
            destination.id,
            amount,
            source.currency,
        )?;
        payment.authorize(format!("AUTH-{}", Uuid::new_v4()))?;

        // 3. Construcción de partida doble y persistencia atómica
        let balanced_tx = BalancedTransaction::create(
            payment.id,
            source.id,
            destination.id,
            amount,
            source.currency,
        )?;

        payment.settle(balanced_tx.transaction_id)?;
        self.repo.execute_settlement(&payment, &balanced_tx).await?;

        Ok(payment)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::account::{AccountStatus, Currency};
    use crate::models::entry::EntryDirection;
    use crate::models::payment::PaymentState;
    use async_trait::async_trait;
    use rust_decimal_macros::dec;
    use std::sync::Mutex;

    /// Mock en memoria que registra las liquidaciones recibidas
    struct MockLedgerRepo {
        settled_transactions: Mutex<Vec<(Payment, BalancedTransaction)>>,
        should_fail: bool,
    }

    impl MockLedgerRepo {
        fn new() -> Self {
            Self {
                settled_transactions: Mutex::new(Vec::new()),
                should_fail: false,
            }
        }
    }

    #[async_trait]
    impl LedgerRepository for MockLedgerRepo {
        async fn execute_settlement(
            &self,
            payment: &Payment,
            transaction: &BalancedTransaction,
        ) -> Result<(), DomainError> {
            if self.should_fail {
                return Err(DomainError::RepositoryError("DB caída simulada".into()));
            }
            self.settled_transactions
                .lock()
                .unwrap()
                .push((payment.clone(), transaction.clone()));
            Ok(())
        }

        async fn find_account(&self, _account_id: Uuid) -> Result<Option<Account>, DomainError> {
            Ok(None)
        }
    }

    /// Helper para construir cuentas de prueba rápidamente
    fn create_account(currency: Currency, balance: Decimal, status: AccountStatus) -> Account {
        Account {
            id: Uuid::new_v4(),
            owner_id: Uuid::new_v4(),
            currency,
            status,
            balance,
        }
    }

    #[tokio::test]
    async fn successful_transfer_creates_balanced_double_entry() {
        let mock_repo = Arc::new(MockLedgerRepo::new());
        let service = TransferService::new(mock_repo.clone());

        let source = create_account(Currency::EUR, dec!(500.00), AccountStatus::Active);
        let dest = create_account(Currency::EUR, dec!(100.00), AccountStatus::Active);
        let idempotency_key = Uuid::new_v4();

        let result = service
            .process_transfer(idempotency_key, &source, &dest, dec!(125.75))
            .await;

        assert!(result.is_ok());
        let payment = result.unwrap();
        assert!(matches!(payment.state, PaymentState::Settled { .. }));

        // Verificamos que el repositorio recibió exactamente 1 transacción balanceada
        let recorded = mock_repo.settled_transactions.lock().unwrap();
        assert_eq!(recorded.len(), 1);

        let (_saved_payment, tx) = &recorded[0];
        assert_eq!(tx.debit.account_id, source.id);
        assert_eq!(tx.debit.direction, EntryDirection::Debit);
        assert_eq!(tx.debit.amount, dec!(125.75));

        assert_eq!(tx.credit.account_id, dest.id);
        assert_eq!(tx.credit.direction, EntryDirection::Credit);
        assert_eq!(tx.credit.amount, dec!(125.75));
    }

    #[tokio::test]
    async fn fails_when_insufficient_funds() {
        let mock_repo = Arc::new(MockLedgerRepo::new());
        let service = TransferService::new(mock_repo.clone());

        let source = create_account(Currency::EUR, dec!(50.00), AccountStatus::Active);
        let dest = create_account(Currency::EUR, dec!(100.00), AccountStatus::Active);

        let result = service
            .process_transfer(Uuid::new_v4(), &source, &dest, dec!(50.01))
            .await;

        assert_eq!(
            result.unwrap_err(),
            DomainError::InsufficientFunds {
                account_id: source.id,
                available: dec!(50.00),
                required: dec!(50.01),
            }
        );

        // Aseguramos que NO se llamó al repositorio (0 efectos secundarios)
        assert_eq!(mock_repo.settled_transactions.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn fails_when_currencies_do_not_match() {
        let mock_repo = Arc::new(MockLedgerRepo::new());
        let service = TransferService::new(mock_repo.clone());

        let source = create_account(Currency::EUR, dec!(500.00), AccountStatus::Active);
        let dest = create_account(Currency::USD, dec!(100.00), AccountStatus::Active);

        let result = service
            .process_transfer(Uuid::new_v4(), &source, &dest, dec!(100.00))
            .await;

        assert_eq!(
            result.unwrap_err(),
            DomainError::CurrencyMismatch {
                source_currency: "EUR".to_string(),
                dest_currency: "USD".to_string(),
            }
        );
        assert_eq!(mock_repo.settled_transactions.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn fails_when_account_is_frozen() {
        let mock_repo = Arc::new(MockLedgerRepo::new());
        let service = TransferService::new(mock_repo.clone());

        let source = create_account(Currency::EUR, dec!(500.00), AccountStatus::Frozen);
        let dest = create_account(Currency::EUR, dec!(100.00), AccountStatus::Active);

        let result = service
            .process_transfer(Uuid::new_v4(), &source, &dest, dec!(100.00))
            .await;

        assert_eq!(result.unwrap_err(), DomainError::AccountInactive(source.id));
    }
}
