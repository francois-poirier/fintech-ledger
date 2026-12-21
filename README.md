# Rust Fintech Core: Double-Entry Ledger & Payment Engine

**Español** · [English](README.en.md) · [Français](README.fr.md)

Prueba de concepto (POC) de un motor de pagos y libro mayor (*ledger*) de partida doble en **Rust**, con **Arquitectura Hexagonal (Puertos y Adaptadores)**. Se centra en la consistencia de saldos bajo concurrencia, la idempotencia de la API y la publicación fiable de eventos.

> **No apta para producción:** la API no tiene autenticación ni autorización. Ver [Limitaciones](#limitaciones-conocidas).

---

## Inicio rápido

Requisitos:

* Rust **1.94+** (Edition 2024)
* Docker y Docker Compose
* `gcc`, `g++` y `make` (`rdkafka` compila `librdkafka` desde el código fuente)

```bash
# 1. PostgreSQL y Redpanda
docker compose up -d --wait

# 2. API y Outbox Worker (aplica las migraciones al arrancar)
cargo run -p api
```

La API escucha en `http://127.0.0.1:8080`.

Todavía no hay un endpoint para crear cuentas; insértalas por SQL:

```bash
docker compose exec postgres psql -U ledger -d ledger_db -c "
INSERT INTO accounts (id, owner_id, currency, status, balance) VALUES
  ('11111111-1111-4111-8111-111111111111', gen_random_uuid(), 'EUR', 'Active', 1000),
  ('22222222-2222-4222-8222-222222222222', gen_random_uuid(), 'EUR', 'Active', 0);"
```

Haz una transferencia:

```bash
curl -i http://127.0.0.1:8080/v1/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 550e8400-e29b-41d4-a716-446655440000" \
  -d '{
    "source_account_id": "11111111-1111-4111-8111-111111111111",
    "destination_account_id": "22222222-2222-4222-8222-222222222222",
    "amount": "125.50"
  }'
```

Si repites el comando, recibes la misma respuesta y el dinero se mueve una sola vez.

Comprueba el saldo y lee el evento publicado:

```bash
curl http://127.0.0.1:8080/v1/accounts/11111111-1111-4111-8111-111111111111/balance

docker compose exec redpanda rpk topic consume payments.settled -n 1
```

Para parar y **borrar todos los datos**:

```bash
docker compose down -v
```

---

## API

### `POST /v1/transfers`

| Campo / cabecera         | Descripción                                        |
|--------------------------|----------------------------------------------------|
| `Idempotency-Key`        | Obligatoria. Un UUID nuevo por cada operación      |
| `source_account_id`      | UUID de la cuenta de origen                        |
| `destination_account_id` | UUID de la cuenta de destino                       |
| `amount`                 | Importe positivo, máximo 2 decimales               |

La divisa es la de las cuentas, y ambas deben coincidir. Respuesta `201`:

```json
{ "payment_id": "…", "state": "Settled", "amount": "125.50", "currency": "EUR" }
```

| Código | Motivo |
|--------|--------|
| `400`  | Falta `Idempotency-Key` o no es un UUID; importe no válido; origen igual a destino; JSON mal formado |
| `404`  | La cuenta de origen o destino no existe |
| `409`  | Ya hay una petición en curso con esa clave |
| `415`  | Falta `Content-Type: application/json` |
| `422`  | Saldo insuficiente, divisas distintas, cuenta no activa, clave reutilizada con otro cuerpo o campos con formato incorrecto |
| `500`  | Error interno (el detalle queda en el log) |

Con cada clave se guardan las respuestas de éxito y los errores de negocio, y los reintentos las reciben tal cual. Ante un `500` la clave se libera para poder reintentar.

### `GET /v1/accounts/{id}/balance`

```json
{ "account_id": "…", "currency": "EUR", "status": "Active", "balance": "874.5000" }
```

Devuelve `404` si la cuenta no existe.

---

## Arquitectura

```text
├── crates/
│   ├── domain/          # Reglas de negocio y puertos (sin red, SQL ni frameworks web)
│   ├── infrastructure/  # Adaptadores de salida: PostgreSQL (SQLx) y Outbox Worker (Kafka)
│   └── api/             # Adaptador de entrada REST (Axum) y Composition Root
├── migrations/          # Esquema SQL y restricciones en PostgreSQL
└── docker-compose.yml   # PostgreSQL + Redpanda para desarrollo local
```

Las dependencias apuntan hacia el dominio: `api` → `infrastructure` → `domain`.

### Flujo de una transferencia

```text
Cliente HTTP ──▶ [Extractor Idempotency-Key] ──▶ Reserva de la clave en PostgreSQL
                       │
                       ▼
              [TransferService] ──▶ Valida reglas y crea el par Débito/Crédito
                       │
                       ▼
       [Transacción PostgreSQL]
         ├─ 1. SELECT ... FOR UPDATE (ordenado por UUID)
         ├─ 2. Revalida estado y saldo de las cuentas
         ├─ 3. INSERT en payments y ledger_entries
         ├─ 4. UPDATE de saldos
         └─ 5. INSERT en outbox_events
                       │
                       ▼
       [Outbox Worker] ──(FOR UPDATE SKIP LOCKED)──▶ Kafka: payments.settled
```

---

## Decisiones de diseño

**Partida doble.** Cada movimiento genera un `BalancedTransaction` con un asiento de débito y otro de crédito del mismo importe. `ledger_entries` es *append-only*: un *trigger* rechaza `UPDATE` y `DELETE`.

**Aritmética exacta.** Se usa `rust_decimal::Decimal` y `NUMERIC(20, 4)`, nunca `f32`/`f64`. Los importes con fracciones de céntimo se rechazan para que la base de datos no redondee.

**Concurrencia sin *deadlocks*.** Las dos cuentas se bloquean siempre en orden de UUID, así que `A → B` y `B → A` no pueden esperarse mutuamente. El saldo se revalida con las filas ya bloqueadas, porque el leído antes puede estar desfasado.

**Idempotencia.** La clave se reserva con `INSERT ... ON CONFLICT DO NOTHING` junto al cuerpo de la petición. Además, `payments.idempotency_key` es `UNIQUE`, como segunda barrera contra cobros duplicados.

***Transactional Outbox*.** El evento se guarda en la misma transacción que el pago, lo que evita el *dual-write* entre PostgreSQL y Kafka. La entrega es **al menos una vez**: los consumidores deben deduplicar por `payment_id`, que es también la clave del mensaje.

**Estados del pago.** `PaymentState` (`Initiated` → `Authorized` → `Settled`) es un `enum` cuyas transiciones se validan en ejecución.

---

## Configuración

| Variable        | Valor por defecto                                   |
|-----------------|-----------------------------------------------------|
| `DATABASE_URL`  | `postgres://ledger:ledger@localhost:5432/ledger_db` |
| `KAFKA_BROKERS` | `127.0.0.1:9092`                                    |
| `BIND_ADDR`     | `127.0.0.1:8080`                                    |
| `RUST_LOG`      | `info,sqlx=warn`                                    |

---

## Pruebas

```bash
cargo test -p domain                     # unitarias, sin Docker
cargo test --workspace                   # todas; requiere Docker
cargo clippy --workspace --all-targets   # análisis estático
```

Las pruebas de integración crean su propio PostgreSQL con **Testcontainers**, así que no necesitan `docker compose`.

| Prueba | Qué comprueba |
|--------|---------------|
| `domain` | Reglas de transferencia, estados del pago y precisión de importes |
| `infrastructure` | 500 transferencias bidireccionales simultáneas sin *deadlocks* y con la masa monetaria intacta |
| `infrastructure` | 50 transferencias concurrentes no pueden dejar una cuenta en negativo; los asientos no se pueden borrar |
| `api` | Repetición idempotente, reutilización de clave, cabecera ausente y consulta de saldo |

El Outbox Worker aún no tiene pruebas automáticas.

---

## Limitaciones conocidas

* Sin autenticación ni autorización.
* Sin endpoint para crear cuentas.
* Si el proceso cae durante una transferencia, la clave queda `IN_PROGRESS` y los reintentos reciben `409` hasta limpiarla a mano.
* El estado `Failed` existe en el modelo, pero los pagos rechazados no se persisten en `payments`.
* Sin trazas distribuidas (Jaeger/OpenTelemetry); solo logs con `tracing`.

---

## Stack

Rust 2024 · Tokio · Axum 0.8 · SQLx 0.9 · PostgreSQL 16 · Redpanda/Kafka (`rdkafka`, `acks=all` y productor idempotente) · `tracing` · Testcontainers
