use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use uuid::Uuid;

use domain::error::DomainError;
use domain::ports::LedgerRepository;
use domain::services::transfer::TransferService;

use infrastructure::postgres::idempotency::{IdempotencyCheck, IdempotencyStore};

use crate::middleware::idempotency::IdempotencyKey;

#[derive(Clone)]
pub struct AppState {
    pub transfer_service: Arc<TransferService>,
    pub ledger_repo: Arc<dyn LedgerRepository>,
    pub idempotency_store: Arc<IdempotencyStore>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateTransferRequest {
    pub source_account_id: Uuid,
    pub destination_account_id: Uuid,
    pub amount: Decimal,
}

#[derive(Debug, Serialize)]
pub struct TransferResponse {
    pub payment_id: Uuid,
    pub state: String,
    pub amount: Decimal,
    pub currency: String,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/transfers", post(create_transfer))
        .route("/v1/accounts/{id}/balance", get(get_account_balance))
        .with_state(state)
}

/// Traductor centralizado de errores de Dominio a respuestas HTTP
fn map_domain_error(err: DomainError) -> (StatusCode, serde_json::Value) {
    match err {
        DomainError::InvalidAmount(amt) => (
            StatusCode::BAD_REQUEST,
            json!({ "error": format!("Importe inválido: {amt}") }),
        ),
        DomainError::SameAccountTransfer(_) => (
            StatusCode::BAD_REQUEST,
            json!({ "error": "La cuenta origen y destino no pueden ser la misma" }),
        ),
        DomainError::CurrencyMismatch {
            source_currency,
            dest_currency,
        } => (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({ "error": format!("Divisas incompatibles: {source_currency} vs {dest_currency}") }),
        ),
        DomainError::InsufficientFunds {
            available,
            required,
            ..
        } => (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({ "error": "Saldo insuficiente", "available": available, "required": required }),
        ),
        DomainError::AccountInactive(id) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({ "error": format!("La cuenta {id} no está activa") }),
        ),
        // Los detalles internos (SQL, etc.) van al log, nunca al cliente
        other => {
            tracing::error!(error = %other, "error interno");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "error": "Error interno" }),
            )
        }
    }
}

pub async fn create_transfer(
    State(state): State<AppState>,
    IdempotencyKey(idem_key): IdempotencyKey,
    Json(payload): Json<CreateTransferRequest>,
) -> Response {
    // En una tarea aparte: si el cliente corta la conexión, la transferencia
    // termina igualmente y la clave no queda en IN_PROGRESS.
    tokio::spawn(execute_transfer(state, idem_key, payload))
        .await
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn execute_transfer(
    state: AppState,
    idem_key: Uuid,
    payload: CreateTransferRequest,
) -> Response {
    // 1. Verificar Idempotency-Key
    let request = json!(payload);
    match state
        .idempotency_store
        .try_acquire(idem_key, &request)
        .await
    {
        Ok(IdempotencyCheck::Mismatch) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "error": "Idempotency-Key ya usada con una petición distinta" })),
            )
                .into_response();
        }
        Ok(IdempotencyCheck::Cached { status_code, body }) => {
            let status = StatusCode::from_u16(status_code).unwrap_or(StatusCode::OK);
            return (status, Json(body)).into_response();
        }
        Ok(IdempotencyCheck::InProgress) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "La petición con esta Idempotency-Key ya está en proceso" })),
            )
                .into_response();
        }
        Err(e) => {
            tracing::error!(error = %e, "error verificando idempotencia");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "Error interno" })),
            )
                .into_response();
        }
        Ok(IdempotencyCheck::Acquired) => {}
    }

    // 2. Cargar cuentas y delegar en el núcleo del dominio
    let source = match state
        .ledger_repo
        .find_account(payload.source_account_id)
        .await
    {
        Ok(Some(acc)) => acc,
        Ok(None) => {
            let body = json!({ "error": "Cuenta origen no encontrada" });
            let _ = state
                .idempotency_store
                .complete(idem_key, StatusCode::NOT_FOUND.as_u16(), &body)
                .await;
            return (StatusCode::NOT_FOUND, Json(body)).into_response();
        }
        Err(e) => {
            let _ = state
                .idempotency_store
                .release_on_transient_error(idem_key)
                .await;
            let (status, body) = map_domain_error(e);
            return (status, Json(body)).into_response();
        }
    };

    let dest = match state
        .ledger_repo
        .find_account(payload.destination_account_id)
        .await
    {
        Ok(Some(acc)) => acc,
        Ok(None) => {
            let body = json!({ "error": "Cuenta destino no encontrada" });
            let _ = state
                .idempotency_store
                .complete(idem_key, StatusCode::NOT_FOUND.as_u16(), &body)
                .await;
            return (StatusCode::NOT_FOUND, Json(body)).into_response();
        }
        Err(e) => {
            let _ = state
                .idempotency_store
                .release_on_transient_error(idem_key)
                .await;
            let (status, body) = map_domain_error(e);
            return (status, Json(body)).into_response();
        }
    };

    // 3. Procesar transferencia
    match state
        .transfer_service
        .process_transfer(idem_key, &source, &dest, payload.amount)
        .await
    {
        Ok(payment) => {
            let response_dto = TransferResponse {
                payment_id: payment.id,
                state: "Settled".to_string(),
                amount: payment.amount,
                currency: payment.currency.to_string(),
            };
            let body = serde_json::to_value(&response_dto).unwrap();
            let _ = state
                .idempotency_store
                .complete(idem_key, StatusCode::CREATED.as_u16(), &body)
                .await;

            (StatusCode::CREATED, Json(body)).into_response()
        }
        Err(domain_err) => {
            let (status, body) = map_domain_error(domain_err);
            // Guardamos errores de negocio deterministas para que reintentos devuelvan lo mismo
            if status.is_client_error() {
                let _ = state
                    .idempotency_store
                    .complete(idem_key, status.as_u16(), &body)
                    .await;
            } else {
                let _ = state
                    .idempotency_store
                    .release_on_transient_error(idem_key)
                    .await;
            }
            (status, Json(body)).into_response()
        }
    }
}

pub async fn get_account_balance(
    State(state): State<AppState>,
    Path(account_id): Path<Uuid>,
) -> Response {
    match state.ledger_repo.find_account(account_id).await {
        Ok(Some(acc)) => (
            StatusCode::OK,
            Json(json!({
                "account_id": acc.id,
                "currency": acc.currency.to_string(),
                "status": format!("{:?}", acc.status),
                "balance": acc.balance
            })),
        )
            .into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Cuenta no encontrada" })),
        )
            .into_response(),
        Err(e) => {
            let (status, body) = map_domain_error(e);
            (status, Json(body)).into_response()
        }
    }
}
