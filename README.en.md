# Rust Fintech Core: Double-Entry Ledger & Payment Engine

[Español](README.md) · **English** · [Français](README.fr.md)

Proof of concept (POC) of a payment engine with a double-entry ledger in **Rust**, using **Hexagonal Architecture (Ports and Adapters)**. It focuses on balance consistency under concurrency, API idempotency and reliable event publishing.

> **Not production-ready:** the API has no authentication or authorization. See [Known limitations](#known-limitations).

---

## Quick start

Requirements:

* Rust **1.94+** (Edition 2024)
* Docker and Docker Compose
* `gcc`, `g++` and `make` (`rdkafka` builds `librdkafka` from source)

```bash
# 1. PostgreSQL and Redpanda
docker compose up -d --wait

# 2. API and Outbox Worker (applies the migrations on startup)
cargo run -p api
```

The API listens on `http://127.0.0.1:8080`.

There is no endpoint to create accounts yet; insert them with SQL:

```bash
docker compose exec postgres psql -U ledger -d ledger_db -c "
INSERT INTO accounts (id, owner_id, currency, status, balance) VALUES
  ('11111111-1111-4111-8111-111111111111', gen_random_uuid(), 'EUR', 'Active', 1000),
  ('22222222-2222-4222-8222-222222222222', gen_random_uuid(), 'EUR', 'Active', 0);"
```

Make a transfer:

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

If you run the command again, you get the same response and the money moves only once.

Check the balance and read the published event:

```bash
curl http://127.0.0.1:8080/v1/accounts/11111111-1111-4111-8111-111111111111/balance

docker compose exec redpanda rpk topic consume payments.settled -n 1
```

To stop and **delete all data**:

```bash
docker compose down -v
```

---

## API

### `POST /v1/transfers`

| Field / header           | Description                                      |
|--------------------------|--------------------------------------------------|
| `Idempotency-Key`        | Required. A new UUID for each operation          |
| `source_account_id`      | UUID of the source account                       |
| `destination_account_id` | UUID of the destination account                  |
| `amount`                 | Positive amount, at most 2 decimal places        |

The currency is that of the accounts, and both must match. `201` response:

```json
{ "payment_id": "…", "state": "Settled", "amount": "125.50", "currency": "EUR" }
```

| Status | Reason |
|--------|--------|
| `400`  | `Idempotency-Key` missing or not a UUID; invalid amount; source equals destination; malformed JSON |
| `404`  | The source or destination account does not exist |
| `409`  | A request with that key is already in progress |
| `415`  | `Content-Type: application/json` missing |
| `422`  | Insufficient funds, different currencies, inactive account, key reused with another body, or badly formatted fields |
| `500`  | Internal error (details go to the log) |

Successful responses and business errors are stored with each key, and retries receive them unchanged. On a `500` the key is released so the request can be retried.

### `GET /v1/accounts/{id}/balance`

```json
{ "account_id": "…", "currency": "EUR", "status": "Active", "balance": "874.5000" }
```

Returns `404` if the account does not exist.

---

## Architecture

```text
├── crates/
│   ├── domain/          # Business rules and ports (no network, SQL or web frameworks)
│   ├── infrastructure/  # Outbound adapters: PostgreSQL (SQLx) and Outbox Worker (Kafka)
│   └── api/             # Inbound REST adapter (Axum) and Composition Root
├── migrations/          # SQL schema and PostgreSQL constraints
└── docker-compose.yml   # PostgreSQL + Redpanda for local development
```

Dependencies point towards the domain: `api` → `infrastructure` → `domain`.

### Flow of a transfer

```text
HTTP client ──▶ [Idempotency-Key extractor] ──▶ Key claimed in PostgreSQL
                       │
                       ▼
              [TransferService] ──▶ Validates rules and builds the Debit/Credit pair
                       │
                       ▼
       [PostgreSQL transaction]
         ├─ 1. SELECT ... FOR UPDATE (ordered by UUID)
         ├─ 2. Re-checks account status and balance
         ├─ 3. INSERT into payments and ledger_entries
         ├─ 4. UPDATE balances
         └─ 5. INSERT into outbox_events
                       │
                       ▼
       [Outbox Worker] ──(FOR UPDATE SKIP LOCKED)──▶ Kafka: payments.settled
```

---

## Design decisions

**Double entry.** Every movement produces a `BalancedTransaction` with a debit entry and a credit entry of the same amount. `ledger_entries` is *append-only*: a trigger rejects `UPDATE` and `DELETE`.

**Exact arithmetic.** It uses `rust_decimal::Decimal` and `NUMERIC(20, 4)`, never `f32`/`f64`. Amounts with fractions of a cent are rejected so the database never rounds.

**Concurrency without deadlocks.** The two accounts are always locked in UUID order, so `A → B` and `B → A` cannot wait on each other. The balance is checked again once the rows are locked, because the value read earlier may be stale.

**Idempotency.** The key is claimed with `INSERT ... ON CONFLICT DO NOTHING`, together with the request body. In addition, `payments.idempotency_key` is `UNIQUE`, a second barrier against duplicate charges.

***Transactional Outbox*.** The event is stored in the same transaction as the payment, which avoids the *dual write* between PostgreSQL and Kafka. Delivery is **at least once**: consumers must deduplicate by `payment_id`, which is also the message key.

**Payment states.** `PaymentState` (`Initiated` → `Authorized` → `Settled`) is an `enum` whose transitions are validated at runtime.

---

## Configuration

| Variable        | Default                                             |
|-----------------|-----------------------------------------------------|
| `DATABASE_URL`  | `postgres://ledger:ledger@localhost:5432/ledger_db` |
| `KAFKA_BROKERS` | `127.0.0.1:9092`                                    |
| `BIND_ADDR`     | `127.0.0.1:8080`                                    |
| `RUST_LOG`      | `info,sqlx=warn`                                    |

---

## Tests

```bash
cargo test -p domain                     # unit tests, no Docker
cargo test --workspace                   # all tests; requires Docker
cargo clippy --workspace --all-targets   # static analysis
```

The integration tests create their own PostgreSQL with **Testcontainers**, so they do not need `docker compose`.

| Test | What it checks |
|------|----------------|
| `domain` | Transfer rules, payment states and amount precision |
| `infrastructure` | 500 simultaneous two-way transfers with no deadlocks and the total money supply intact |
| `infrastructure` | 50 concurrent transfers cannot overdraw an account; entries cannot be deleted |
| `api` | Idempotent replay, key reuse, missing header and balance query |

The Outbox Worker has no automated tests yet.

---

## Known limitations

* No authentication or authorization.
* No endpoint to create accounts.
* If the process crashes during a transfer, the key stays `IN_PROGRESS` and retries get `409` until it is cleaned up by hand.
* The `Failed` state exists in the model, but rejected payments are not persisted in `payments`.
* No distributed tracing (Jaeger/OpenTelemetry); only `tracing` logs.

---

## Stack

Rust 2024 · Tokio · Axum 0.8 · SQLx 0.9 · PostgreSQL 16 · Redpanda/Kafka (`rdkafka`, `acks=all` and idempotent producer) · `tracing` · Testcontainers
