use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use domain::services::transfer::TransferService;
use infrastructure::postgres::idempotency::IdempotencyStore;
use infrastructure::postgres::ledger_repo::PostgresLedgerRepository;
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::{ImageExt, runners::AsyncRunner};
use tower::ServiceExt;
use uuid::Uuid;

use crate::routes::transfers::{AppState, router};

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn transfer(key: Option<Uuid>, body: &Value) -> Request<Body> {
    let mut request = Request::post("/v1/transfers").header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key.to_string());
    }
    request.body(Body::from(body.to_string())).unwrap()
}

#[tokio::test]
async fn transfer_is_applied_once_per_idempotency_key() {
    let container = Postgres::default()
        .with_tag("16-alpine")
        .start()
        .await
        .unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let pool = PgPoolOptions::new()
        .connect(&format!(
            "postgres://postgres:postgres@{host}:{port}/postgres"
        ))
        .await
        .unwrap();
    sqlx::migrate!("../../migrations").run(&pool).await.unwrap();

    let (source, dest) = (Uuid::new_v4(), Uuid::new_v4());
    for id in [source, dest] {
        sqlx::query(
            "INSERT INTO accounts (id, owner_id, currency, status, balance)
             VALUES ($1, $1, 'EUR', 'Active', 100)",
        )
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    }

    let repo = Arc::new(PostgresLedgerRepository::new(pool.clone()));
    let app = router(AppState {
        transfer_service: Arc::new(TransferService::new(repo.clone())),
        ledger_repo: repo,
        idempotency_store: Arc::new(IdempotencyStore::new(pool)),
    });

    let body =
        json!({ "source_account_id": source, "destination_account_id": dest, "amount": "25.50" });
    let key = Some(Uuid::new_v4());

    let first = send(&app, transfer(key, &body)).await;
    assert_eq!(first.0, StatusCode::CREATED);
    assert_eq!(send(&app, transfer(key, &body)).await, first);

    let mut other = body.clone();
    other["amount"] = json!("1.00");
    assert_eq!(
        send(&app, transfer(key, &other)).await.0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
        send(&app, transfer(None, &body)).await.0,
        StatusCode::BAD_REQUEST
    );

    let request = Request::get(format!("/v1/accounts/{source}/balance"))
        .body(Body::empty())
        .unwrap();
    let (status, balance) = send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(balance["balance"], json!("74.5000"));
}
