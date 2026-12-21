use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::DomainError;
use crate::models::account::Currency;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PaymentState {
    Initiated {
        initiated_at: DateTime<Utc>,
    },
    Authorized {
        authorization_code: String,
        authorized_at: DateTime<Utc>,
    },
    Settled {
        ledger_transaction_id: Uuid,
        settled_at: DateTime<Utc>,
    },
    Failed {
        reason: String,
        failed_at: DateTime<Utc>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Payment {
    pub id: Uuid,
    pub idempotency_key: Uuid,
    pub source_account_id: Uuid,
    pub destination_account_id: Uuid,
    pub amount: Decimal,
    pub currency: Currency,
    pub state: PaymentState,
}

impl Payment {
    pub fn new(
        idempotency_key: Uuid,
        source_account_id: Uuid,
        destination_account_id: Uuid,
        amount: Decimal,
        currency: Currency,
    ) -> Result<Self, DomainError> {
        // EUR, USD y GBP tienen 2 decimales; más precisión se redondearía en la BD.
        if amount <= Decimal::ZERO || amount.normalize().scale() > 2 {
            return Err(DomainError::InvalidAmount(amount));
        }
        if source_account_id == destination_account_id {
            return Err(DomainError::SameAccountTransfer(source_account_id));
        }

        Ok(Self {
            id: Uuid::new_v4(),
            idempotency_key,
            source_account_id,
            destination_account_id,
            amount,
            currency,
            state: PaymentState::Initiated {
                initiated_at: Utc::now(),
            },
        })
    }

    /// Transición válida: Initiated -> Authorized
    pub fn authorize(&mut self, auth_code: String) -> Result<(), DomainError> {
        match &self.state {
            PaymentState::Initiated { .. } => {
                self.state = PaymentState::Authorized {
                    authorization_code: auth_code,
                    authorized_at: Utc::now(),
                };
                Ok(())
            }
            other => Err(DomainError::InvalidStateTransition {
                from: format!("{:?}", other),
                to: "Authorized".to_string(),
            }),
        }
    }

    /// Transición válida: Authorized -> Settled
    pub fn settle(&mut self, ledger_tx_id: Uuid) -> Result<(), DomainError> {
        match &self.state {
            PaymentState::Authorized { .. } => {
                self.state = PaymentState::Settled {
                    ledger_transaction_id: ledger_tx_id,
                    settled_at: Utc::now(),
                };
                Ok(())
            }
            other => Err(DomainError::InvalidStateTransition {
                from: format!("{:?}", other),
                to: "Settled".to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn valid_payment_lifecycle_transitions() {
        let mut payment = Payment::new(
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
            dec!(150.50),
            Currency::EUR,
        )
        .expect("Debería crear el pago");

        assert!(matches!(payment.state, PaymentState::Initiated { .. }));

        // Transición 1: Initiated -> Authorized
        payment
            .authorize("AUTH-999".to_string())
            .expect("Debería autorizar");
        assert!(matches!(payment.state, PaymentState::Authorized { .. }));

        // Transición 2: Authorized -> Settled
        let tx_id = Uuid::new_v4();
        payment.settle(tx_id).expect("Debería liquidar");
        assert!(matches!(
            payment.state,
            PaymentState::Settled { ledger_transaction_id, .. } if ledger_transaction_id == tx_id
        ));
    }

    #[test]
    fn rejects_amounts_finer_than_one_cent() {
        let new = |amount| {
            Payment::new(
                Uuid::new_v4(),
                Uuid::new_v4(),
                Uuid::new_v4(),
                amount,
                Currency::EUR,
            )
        };
        assert!(matches!(
            new(dec!(0.005)),
            Err(DomainError::InvalidAmount(_))
        ));
        assert!(new(dec!(1.2300)).is_ok());
    }

    #[test]
    fn cannot_settle_uninitiated_or_unauthorized_payment() {
        let mut payment = Payment::new(
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
            dec!(50.00),
            Currency::EUR,
        )
        .unwrap();

        // Intentar liquidar saltándose la autorización debe fallar
        let result = payment.settle(Uuid::new_v4());
        assert!(matches!(
            result,
            Err(DomainError::InvalidStateTransition { .. })
        ));
    }
}
