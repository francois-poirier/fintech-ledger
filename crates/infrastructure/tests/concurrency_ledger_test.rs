use rust_decimal_macros::dec;
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::{ImageExt, runners::AsyncRunner};
use tokio::task::JoinSet;
use uuid::Uuid;

use domain::models::account::{Account, AccountStatus, Currency};
use domain::ports::LedgerRepository;
use domain::services::transfer::TransferService;
use infrastructure::postgres::ledger_repo::PostgresLedgerRepository;

#[tokio::test]
async fn stress_test_500_concurrent_bidirectional_transfers_no_deadlocks() {
    // 1. Levantar PostgreSQL efímero en Docker mediante Testcontainers
    let pg_container = Postgres::default()
        .with_tag("16-alpine")
        .start()
        .await
        .expect("Fallo levantando contenedor de Postgres (¿está Docker corriendo?)");

    let host = pg_container.get_host().await.unwrap();
    let port = pg_container.get_host_port_ipv4(5432).await.unwrap();
    let db_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");

    let pool = PgPoolOptions::new()
        .max_connections(50)
        .connect(&db_url)
        .await
        .expect("Error conectando al Postgres de prueba");

    // 2. Ejecutar las migraciones reales del proyecto
    sqlx::migrate!("../../migrations")
        .run(&pool)
        .await
        .expect("Error ejecutando migraciones");

    // 3. Crear dos cuentas activas con 50,000.00 EUR cada una (Total sistema = 100,000.00 EUR)
    let account_a_id = Uuid::new_v4();
    let account_b_id = Uuid::new_v4();
    let initial_balance = dec!(50000.00);

    for acc_id in [account_a_id, account_b_id] {
        sqlx::query(
            r#"
            INSERT INTO accounts (id, owner_id, currency, status, balance)
            VALUES ($1, $2, 'EUR', 'Active', $3)
            "#,
        )
        .bind(acc_id)
        .bind(Uuid::new_v4())
        .bind(initial_balance)
        .execute(&pool)
        .await
        .unwrap();
    }

    let repo = Arc::new(PostgresLedgerRepository::new(pool.clone()));
    let service = Arc::new(TransferService::new(repo.clone()));

    let account_a = Account {
        id: account_a_id,
        owner_id: Uuid::new_v4(),
        currency: Currency::EUR,
        status: AccountStatus::Active,
        balance: initial_balance,
    };

    let account_b = Account {
        id: account_b_id,
        owner_id: Uuid::new_v4(),
        currency: Currency::EUR,
        status: AccountStatus::Active,
        balance: initial_balance,
    };

    // 4. Lanzar 500 tareas concurrentes (250 de A->B y 250 de B->A)
    let mut join_set = JoinSet::new();

    for i in 0..500 {
        let svc = service.clone();
        let (src, dst, amount) = if i % 2 == 0 {
            (account_a.clone(), account_b.clone(), dec!(10.00))
        } else {
            (account_b.clone(), account_a.clone(), dec!(5.00))
        };

        join_set.spawn(async move {
            svc.process_transfer(Uuid::new_v4(), &src, &dst, amount)
                .await
        });
    }

    // 5. Esperar a que todas finalicen y verificar 0 fallos
    let mut successful_transfers = 0;
    while let Some(res) = join_set.join_next().await {
        let transfer_result = res.expect("La tarea Tokio hizo panic");
        assert!(
            transfer_result.is_ok(),
            "Transferencia falló inesperadamente: {:?}",
            transfer_result.err()
        );
        successful_transfers += 1;
    }

    assert_eq!(successful_transfers, 500);

    // 6. Auditoría Final: Comprobar invariantes contables en PostgreSQL
    let final_a = repo.find_account(account_a_id).await.unwrap().unwrap();
    let final_b = repo.find_account(account_b_id).await.unwrap().unwrap();

    // A envió 250 * 10 = -2,500 y recibió 250 * 5 = +1,250 => 50,000 - 1,250 = 48,750.00
    assert_eq!(final_a.balance, dec!(48750.00));
    // B envió 250 * 5 = -1,250 y recibió 250 * 10 = +2,500 => 50,000 + 1,250 = 51,250.00
    assert_eq!(final_b.balance, dec!(51250.00));

    // Conservación total de masa monetaria
    assert_eq!(final_a.balance + final_b.balance, dec!(100000.00));

    // Verificar que existen exactamente 1,000 asientos inmutables (500 débitos + 500 créditos)
    let entry_count: i64 = sqlx::query("SELECT COUNT(*) as cnt FROM ledger_entries")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get("cnt");
    assert_eq!(entry_count, 1000);

    // Verificar que existen 500 eventos listos en la tabla Outbox
    let outbox_count: i64 = sqlx::query("SELECT COUNT(*) as cnt FROM outbox_events")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get("cnt");
    assert_eq!(outbox_count, 500);
}

/// Todas las tareas parten de la misma foto del saldo: solo el re-chequeo bajo
/// `FOR UPDATE` impide el sobregiro.
#[tokio::test]
async fn concurrent_transfers_cannot_overdraw_an_account() {
    let pg_container = Postgres::default()
        .with_tag("16-alpine")
        .start()
        .await
        .unwrap();
    let host = pg_container.get_host().await.unwrap();
    let port = pg_container.get_host_port_ipv4(5432).await.unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(&format!(
            "postgres://postgres:postgres@{host}:{port}/postgres"
        ))
        .await
        .unwrap();
    sqlx::migrate!("../../migrations").run(&pool).await.unwrap();

    let account = |balance| Account {
        id: Uuid::new_v4(),
        owner_id: Uuid::new_v4(),
        currency: Currency::EUR,
        status: AccountStatus::Active,
        balance,
    };
    let source = account(dec!(100.00));
    let dest = account(dec!(0.00));
    for acc in [&source, &dest] {
        sqlx::query(
            "INSERT INTO accounts (id, owner_id, currency, status, balance)
             VALUES ($1, $2, 'EUR', 'Active', $3)",
        )
        .bind(acc.id)
        .bind(acc.owner_id)
        .bind(acc.balance)
        .execute(&pool)
        .await
        .unwrap();
    }

    let repo = Arc::new(PostgresLedgerRepository::new(pool.clone()));
    let service = Arc::new(TransferService::new(repo.clone()));
    let mut join_set = JoinSet::new();
    for _ in 0..50 {
        let (svc, src, dst) = (service.clone(), source.clone(), dest.clone());
        join_set.spawn(async move {
            svc.process_transfer(Uuid::new_v4(), &src, &dst, dec!(10.00))
                .await
        });
    }
    let succeeded = join_set
        .join_all()
        .await
        .iter()
        .filter(|r| r.is_ok())
        .count();

    assert_eq!(succeeded, 10);
    let balance = repo.find_account(source.id).await.unwrap().unwrap().balance;
    assert_eq!(balance, dec!(0.00));

    // Los asientos son inmutables
    assert!(
        sqlx::query("DELETE FROM ledger_entries")
            .execute(&pool)
            .await
            .is_err()
    );
}
