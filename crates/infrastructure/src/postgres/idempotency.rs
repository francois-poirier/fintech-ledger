use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

pub enum IdempotencyCheck {
    /// Primera vez que vemos esta clave; reservada como IN_PROGRESS
    Acquired,
    /// Ya fue procesada anteriormente; devolvemos la respuesta guardada
    Cached { status_code: u16, body: Value },
    /// La clave ya se usó con un cuerpo distinto
    Mismatch,
    /// Otro hilo está procesando exactamente esta misma clave ahora mismo
    InProgress,
}

pub struct IdempotencyStore {
    pool: PgPool,
}

impl IdempotencyStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn try_acquire(
        &self,
        key: Uuid,
        request: &Value,
    ) -> Result<IdempotencyCheck, sqlx::Error> {
        // Intentamos reservar la clave de forma atómica
        let inserted = sqlx::query(
            r#"
            INSERT INTO idempotency_keys (key, request, status)
            VALUES ($1, $2, 'IN_PROGRESS')
            ON CONFLICT (key) DO NOTHING
            "#,
        )
        .bind(key)
        .bind(request)
        .execute(&self.pool)
        .await?;

        if inserted.rows_affected() == 1 {
            return Ok(IdempotencyCheck::Acquired);
        }

        // Si ya existía, consultamos su estado
        let row = sqlx::query(
            "SELECT request, status, response_code, response_body FROM idempotency_keys WHERE key = $1",
        )
            .bind(key)
            .fetch_one(&self.pool)
            .await?;

        if row.get::<Value, _>("request") != *request {
            return Ok(IdempotencyCheck::Mismatch);
        }

        let status: String = row.get("status");
        if status == "COMPLETED" {
            let code: i32 = row.get("response_code");
            let body: Value = row.get("response_body");
            Ok(IdempotencyCheck::Cached {
                status_code: code as u16,
                body,
            })
        } else {
            Ok(IdempotencyCheck::InProgress)
        }
    }

    pub async fn complete(
        &self,
        key: Uuid,
        status_code: u16,
        body: &Value,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            UPDATE idempotency_keys
            SET status = 'COMPLETED', response_code = $1, response_body = $2
            WHERE key = $3
            "#,
        )
        .bind(i32::from(status_code))
        .bind(body)
        .bind(key)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn release_on_transient_error(&self, key: Uuid) -> Result<(), sqlx::Error> {
        sqlx::query("DELETE FROM idempotency_keys WHERE key = $1 AND status = 'IN_PROGRESS'")
            .bind(key)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
