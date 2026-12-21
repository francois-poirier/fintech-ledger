use axum::{
    Json,
    extract::FromRequestParts,
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Response},
};
use serde_json::json;
use uuid::Uuid;

/// Extractor de Axum: si falta la cabecera o no es un UUID válido, rechaza antes de entrar al handler.
pub struct IdempotencyKey(pub Uuid);

impl<S> FromRequestParts<S> for IdempotencyKey
where
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let header_value = parts.headers.get("Idempotency-Key").ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "Cabecera 'Idempotency-Key' obligatoria" })),
            )
                .into_response()
        })?;

        let key_str = header_value.to_str().map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "Cabecera 'Idempotency-Key' con formato inválido" })),
            )
                .into_response()
        })?;

        let uuid = Uuid::parse_str(key_str).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "'Idempotency-Key' debe ser un UUID v4 válido" })),
            )
                .into_response()
        })?;

        Ok(IdempotencyKey(uuid))
    }
}
