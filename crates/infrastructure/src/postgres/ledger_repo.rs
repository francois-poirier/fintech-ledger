use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use domain::error::DomainError;
use domain::models::account::{Account, AccountStatus, Currency};
use domain::models::entry::{BalancedTransaction, EntryDirection};
use domain::models::payment::{Payment, PaymentState};
use domain::ports::LedgerRepository;

pub struct PostgresLedgerRepository {
    pool: PgPool,
}

impl PostgresLedgerRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Bloquea dos cuentas en orden estricto por UUID para prevenir deadlocks
    async fn lock_accounts_in_order(
        tx: &mut Transaction<'_, Postgres>,
        id_a: Uuid,
        id_b: Uuid,
    ) -> Result<(Account, Account), DomainError> {
        let (first_id, second_id) = if id_a < id_b {
            (id_a, id_b)
        } else {
            (id_b, id_a)
        };

        let first = Self::fetch_account_for_update(tx, first_id).await?;
        let second = Self::fetch_account_for_update(tx, second_id).await?;

        if first.id == id_a {
            Ok((first, second))
        } else {
            Ok((second, first))
        }
    }

    async fn fetch_account_for_update(
        tx: &mut Transaction<'_, Postgres>,
        account_id: Uuid,
    ) -> Result<Account, DomainError> {
        let row = sqlx::query(
            r#"
            SELECT id, owner_id, currency, status, balance
            FROM accounts
            WHERE id = $1
            FOR UPDATE
            "#,
        )
        .bind(account_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| DomainError::RepositoryError(e.to_string()))?
        .ok_or_else(|| {
            DomainError::RepositoryError(format!("Cuenta no encontrada: {account_id}"))
        })?;

        Self::map_row_to_account(&row)
    }

    fn map_row_to_account(row: &sqlx::postgres::PgRow) -> Result<Account, DomainError> {
        let currency_str: String = row.get("currency");
        let currency = match currency_str.as_str() {
            "EUR" => Currency::EUR,
            "USD" => Currency::USD,
            "GBP" => Currency::GBP,
            other => {
                return Err(DomainError::RepositoryError(format!(
                    "Divisa desconocida: {other}"
                )));
            }
        };

        let status_str: String = row.get("status");
        let status = match status_str.as_str() {
            "Active" => AccountStatus::Active,
            "Frozen" => AccountStatus::Frozen,
            "Closed" => AccountStatus::Closed,
            other => {
                return Err(DomainError::RepositoryError(format!(
                    "Estado desconocido: {other}"
                )));
            }
        };

        Ok(Account {
            id: row.get("id"),
            owner_id: row.get("owner_id"),
            currency,
            status,
            balance: row.get("balance"),
        })
    }
}

#[async_trait]
impl LedgerRepository for PostgresLedgerRepository {
    async fn execute_settlement(
        &self,
        payment: &Payment,
        transaction: &BalancedTransaction,
    ) -> Result<(), DomainError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| DomainError::RepositoryError(e.to_string()))?;

        // 1. Bloqueo pesimista ordenado (Anti-Deadlock)
        let (source_locked, dest_locked) = Self::lock_accounts_in_order(
            &mut tx,
            payment.source_account_id,
            payment.destination_account_id,
        )
        .await?;

        // 2. Re-validación crítica bajo bloqueo (evita condiciones de carrera)
        if !source_locked.is_active() {
            return Err(DomainError::AccountInactive(source_locked.id));
        }
        if !dest_locked.is_active() {
            return Err(DomainError::AccountInactive(dest_locked.id));
        }
        if source_locked.balance < payment.amount {
            return Err(DomainError::InsufficientFunds {
                account_id: source_locked.id,
                available: source_locked.balance,
                required: payment.amount,
            });
        }

        // 3. Persistir registro del pago
        let state_label = match &payment.state {
            PaymentState::Initiated { .. } => "Initiated",
            PaymentState::Authorized { .. } => "Authorized",
            PaymentState::Settled { .. } => "Settled",
            PaymentState::Failed { .. } => "Failed",
        };
        let state_metadata = serde_json::to_value(&payment.state)
            .map_err(|e| DomainError::RepositoryError(e.to_string()))?;

        sqlx::query(
            r#"
            INSERT INTO payments (
                id, idempotency_key, source_account_id, destination_account_id,
                amount, currency, state, state_metadata
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(payment.id)
        .bind(payment.idempotency_key)
        .bind(payment.source_account_id)
        .bind(payment.destination_account_id)
        .bind(payment.amount)
        .bind(payment.currency.to_string())
        .bind(state_label)
        .bind(state_metadata)
        .execute(&mut *tx)
        .await
        .map_err(|e| DomainError::RepositoryError(e.to_string()))?;

        // 4. Insertar asientos inmutables de partida doble (Débito + Crédito)
        for entry in [&transaction.debit, &transaction.credit] {
            let dir_str = match entry.direction {
                EntryDirection::Debit => "Debit",
                EntryDirection::Credit => "Credit",
            };

            sqlx::query(
                r#"
                INSERT INTO ledger_entries (
                    id, transaction_id, payment_id, account_id, direction, amount, currency, created_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                "#,
            )
                .bind(entry.id)
                .bind(entry.transaction_id)
                .bind(payment.id)
                .bind(entry.account_id)
                .bind(dir_str)
                .bind(entry.amount)
                .bind(entry.currency.to_string())
                .bind(entry.created_at)
                .execute(&mut *tx)
                .await
                .map_err(|e| DomainError::RepositoryError(e.to_string()))?;
        }

        // 5. Actualizar saldos materializados de forma atómica
        let new_source_balance: Decimal = source_locked.balance - payment.amount;
        let new_dest_balance: Decimal = dest_locked.balance + payment.amount;

        sqlx::query("UPDATE accounts SET balance = $1, updated_at = NOW() WHERE id = $2")
            .bind(new_source_balance)
            .bind(source_locked.id)
            .execute(&mut *tx)
            .await
            .map_err(|e| DomainError::RepositoryError(e.to_string()))?;

        sqlx::query("UPDATE accounts SET balance = $1, updated_at = NOW() WHERE id = $2")
            .bind(new_dest_balance)
            .bind(dest_locked.id)
            .execute(&mut *tx)
            .await
            .map_err(|e| DomainError::RepositoryError(e.to_string()))?;

        // 6. Insertar evento en Transactional Outbox (misma transacción ACID)
        let outbox_payload = json!({
            "payment_id": payment.id,
            "transaction_id": transaction.transaction_id,
            "source_account_id": payment.source_account_id,
            "destination_account_id": payment.destination_account_id,
            "amount": payment.amount.to_string(),
            "currency": payment.currency.to_string(),
        });

        sqlx::query(
            r#"
            INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
            VALUES ($1, 'Payment', $2, 'PaymentSettled', $3)
            "#,
        )
        .bind(Uuid::new_v4())
        .bind(payment.id)
        .bind(outbox_payload)
        .execute(&mut *tx)
        .await
        .map_err(|e| DomainError::RepositoryError(e.to_string()))?;

        // 7. Confirmar toda la operación
        tx.commit()
            .await
            .map_err(|e| DomainError::RepositoryError(e.to_string()))?;

        Ok(())
    }

    async fn find_account(&self, account_id: Uuid) -> Result<Option<Account>, DomainError> {
        let row = sqlx::query(
            "SELECT id, owner_id, currency, status, balance FROM accounts WHERE id = $1",
        )
        .bind(account_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| DomainError::RepositoryError(e.to_string()))?;

        match row {
            Some(r) => Ok(Some(Self::map_row_to_account(&r)?)),
            None => Ok(None),
        }
    }
}
