mod middleware {
    pub mod idempotency;
}

mod routes {
    pub mod transfers;
}

use sqlx::postgres::PgPoolOptions;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::signal;
use tokio::sync::watch;
use tracing::{error, info};

use domain::services::transfer::TransferService;
use infrastructure::messaging::outbox_worker::OutboxWorker;
use infrastructure::postgres::ledger_repo::PostgresLedgerRepository;

use crate::routes::transfers::{AppState, router};
use infrastructure::postgres::idempotency::IdempotencyStore;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Inicializar logs estructurados (JSON en producción)
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,sqlx=warn".into()),
        )
        .init();

    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://ledger:ledger@localhost:5432/ledger_db".to_string());
    let kafka_brokers =
        std::env::var("KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9092".to_string());

    // 2. Conexión a PostgreSQL y ejecución automática de migraciones
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(&database_url)
        .await?;

    info!("Ejecutando migraciones de base de datos...");
    sqlx::migrate!("../../migrations").run(&pool).await?;

    // 3. Inyección de dependencias manual (Composition Root)
    let ledger_repo = Arc::new(PostgresLedgerRepository::new(pool.clone()));
    let transfer_service = Arc::new(TransferService::new(ledger_repo.clone()));
    let idempotency_store = Arc::new(IdempotencyStore::new(pool.clone()));

    let app_state = AppState {
        transfer_service,
        ledger_repo,
        idempotency_store,
    };

    // 4. Canal para coordinar Graceful Shutdown entre Axum y OutboxWorker
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // 5. Arrancar OutboxWorker en segundo plano
    let outbox_worker = OutboxWorker::new(pool, &kafka_brokers, "payments.settled")?;
    let worker_handle = tokio::spawn(async move {
        outbox_worker.run(shutdown_rx).await;
    });

    // 6. Configurar rutas HTTP con Axum (solo localhost: la API no tiene autenticación)
    let app = router(app_state);

    let addr: SocketAddr = std::env::var("BIND_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8080".to_string())
        .parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(address = %addr, "Servidor API Fintech escuchando");

    // 7. Servir HTTP esperando señal de apagado elegante
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown_tx))
        .await?;

    // Esperar a que el OutboxWorker termine su lote actual antes de cerrar el proceso
    if let Err(e) = worker_handle.await {
        error!(error = ?e, "Error esperando el cierre del OutboxWorker");
    }

    info!("Aplicación detenida limpiamente");
    Ok(())
}

async fn shutdown_signal(shutdown_tx: watch::Sender<bool>) {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Error instalando manejador Ctrl+C");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Error instalando manejador SIGTERM")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    info!("Señal de terminación recibida; iniciando apagado elegante...");
    let _ = shutdown_tx.send(true);
}

#[cfg(test)]
mod tests {
    mod api_test;
}
