use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::Value;
use sqlx::{PgPool, Row};
use std::time::Duration;
use tokio::sync::watch;
use tracing::{error, info, warn};
use uuid::Uuid;

pub struct OutboxWorker {
    pool: PgPool,
    producer: FutureProducer,
    topic: String,
    batch_size: i64,
    poll_interval: Duration,
}

impl OutboxWorker {
    pub fn new(
        pool: PgPool,
        kafka_brokers: &str,
        topic: impl Into<String>,
    ) -> Result<Self, rdkafka::error::KafkaError> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", kafka_brokers)
            .set("message.timeout.ms", "5000")
            // Garantías de durabilidad financiera en Kafka
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .create()?;

        Ok(Self {
            pool,
            producer,
            topic: topic.into(),
            batch_size: 50,
            poll_interval: Duration::from_millis(200),
        })
    }

    /// Bucle principal del worker con soporte para Graceful Shutdown
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) {
        info!(topic = %self.topic, "OutboxWorker iniciado");

        // El apagado solo se atiende entre lotes: cancelar un lote a medias
        // dejaría eventos enviados a Kafka sin marcar (y duplicados al reiniciar).
        while !*shutdown_rx.borrow() {
            let pause = match self.process_batch().await {
                Ok(0) => self.poll_interval,
                Ok(count) => {
                    info!(
                        events_published = count,
                        "Lote de eventos Outbox publicado en Kafka"
                    );
                    continue;
                }
                Err(err) => {
                    error!(error = %err, "Error procesando lote Outbox; reintentando tras pausa");
                    Duration::from_secs(1)
                }
            };

            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                _ = tokio::time::sleep(pause) => {}
            }
        }
        info!("OutboxWorker detenido");
    }

    /// Lee un lote con FOR UPDATE SKIP LOCKED, envía a Kafka y marca como publicado
    async fn process_batch(&self) -> Result<usize, String> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| format!("Error iniciando transacción Outbox: {e}"))?;

        let rows = sqlx::query(
            r#"
            SELECT id, aggregate_id, event_type, payload
            FROM outbox_events
            WHERE published = FALSE
            ORDER BY created_at ASC
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            "#,
        )
        .bind(self.batch_size)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| format!("Error leyendo outbox_events: {e}"))?;

        if rows.is_empty() {
            tx.commit().await.ok();
            return Ok(0);
        }

        let mut published_ids = Vec::with_capacity(rows.len());

        for row in rows {
            let id: Uuid = row.get("id");
            let aggregate_id: Uuid = row.get("aggregate_id");
            let event_type: String = row.get("event_type");
            let payload: Value = row.get("payload");

            let key = aggregate_id.to_string();
            let payload_str = payload.to_string();

            let record = FutureRecord::to(&self.topic)
                .key(&key)
                .payload(&payload_str)
                .headers(
                    rdkafka::message::OwnedHeaders::new().insert(rdkafka::message::Header {
                        key: "event_type",
                        value: Some(&event_type),
                    }),
                );

            match self.producer.send(record, Duration::from_secs(5)).await {
                Ok(_) => {
                    published_ids.push(id);
                }
                Err((kafka_err, _)) => {
                    warn!(event_id = %id, error = %kafka_err, "Fallo enviando evento a Kafka; abortando resto del lote");
                    break;
                }
            }
        }

        let count = published_ids.len();
        if count > 0 {
            sqlx::query(
                r#"
                UPDATE outbox_events
                SET published = TRUE
                WHERE id = ANY($1)
                "#,
            )
            .bind(&published_ids)
            .execute(&mut *tx)
            .await
            .map_err(|e| format!("Error actualizando estado published: {e}"))?;
        }

        tx.commit()
            .await
            .map_err(|e| format!("Error haciendo commit en Outbox: {e}"))?;

        Ok(count)
    }
}
