use rust_decimal::Decimal;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DomainError {
    #[error("El importe debe ser estrictamente mayor que cero, recibido: {0}")]
    InvalidAmount(Decimal),

    #[error("Las cuentas de origen y destino deben ser distintas: {0}")]
    SameAccountTransfer(Uuid),

    #[error("Discrepancia de divisa: origen usa {source_currency}, destino usa {dest_currency}")]
    CurrencyMismatch {
        source_currency: String,
        dest_currency: String,
    },

    #[error(
        "Saldo insuficiente en cuenta {account_id}: disponible {available}, requerido {required}"
    )]
    InsufficientFunds {
        account_id: Uuid,
        available: Decimal,
        required: Decimal,
    },

    #[error("La cuenta {0} no está activa")]
    AccountInactive(Uuid),

    #[error("Transición de estado inválida desde {from} hacia {to}")]
    InvalidStateTransition { from: String, to: String },

    #[error("El asiento de partida doble no está balanceado (suma neta: {0})")]
    UnbalancedLedgerEntry(Decimal),

    #[error("Error interno de persistencia: {0}")]
    RepositoryError(String),
}
