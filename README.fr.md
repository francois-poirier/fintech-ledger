# Rust Fintech Core: Double-Entry Ledger & Payment Engine

[Español](README.md) · [English](README.en.md) · **Français**

Preuve de concept (POC) d'un moteur de paiement avec un grand livre (*ledger*) en partie double, écrit en **Rust** selon une **architecture hexagonale (ports et adaptateurs)**. L'accent est mis sur la cohérence des soldes en situation de concurrence, l'idempotence de l'API et la publication fiable des événements.

> **Pas prêt pour la production :** l'API n'a ni authentification ni autorisation. Voir les [Limites connues](#limites-connues).

---

## Démarrage rapide

Prérequis :

* Rust **1.94+** (Edition 2024)
* Docker et Docker Compose
* `gcc`, `g++` et `make` (`rdkafka` compile `librdkafka` depuis les sources)

```bash
# 1. PostgreSQL et Redpanda
docker compose up -d --wait

# 2. API et Outbox Worker (applique les migrations au démarrage)
cargo run -p api
```

L'API écoute sur `http://127.0.0.1:8080`.

Il n'existe pas encore d'endpoint pour créer des comptes ; insérez-les en SQL :

```bash
docker compose exec postgres psql -U ledger -d ledger_db -c "
INSERT INTO accounts (id, owner_id, currency, status, balance) VALUES
  ('11111111-1111-4111-8111-111111111111', gen_random_uuid(), 'EUR', 'Active', 1000),
  ('22222222-2222-4222-8222-222222222222', gen_random_uuid(), 'EUR', 'Active', 0);"
```

Effectuez un virement :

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

Si vous relancez la commande, vous recevez la même réponse et l'argent n'est déplacé qu'une seule fois.

Vérifiez le solde et lisez l'événement publié :

```bash
curl http://127.0.0.1:8080/v1/accounts/11111111-1111-4111-8111-111111111111/balance

docker compose exec redpanda rpk topic consume payments.settled -n 1
```

Pour tout arrêter et **supprimer toutes les données** :

```bash
docker compose down -v
```

---

## API

### `POST /v1/transfers`

| Champ / en-tête          | Description                                      |
|--------------------------|--------------------------------------------------|
| `Idempotency-Key`        | Obligatoire. Un nouvel UUID pour chaque opération |
| `source_account_id`      | UUID du compte source                            |
| `destination_account_id` | UUID du compte de destination                    |
| `amount`                 | Montant positif, 2 décimales au maximum          |

La devise est celle des comptes, qui doivent avoir la même. Réponse `201` :

```json
{ "payment_id": "…", "state": "Settled", "amount": "125.50", "currency": "EUR" }
```

| Code  | Motif |
|-------|-------|
| `400` | `Idempotency-Key` absent ou qui n'est pas un UUID ; montant non valide ; source identique à la destination ; JSON mal formé |
| `404` | Le compte source ou de destination n'existe pas |
| `409` | Une requête avec cette clé est déjà en cours |
| `415` | `Content-Type: application/json` manquant |
| `422` | Solde insuffisant, devises différentes, compte inactif, clé réutilisée avec un autre corps ou champs mal formatés |
| `500` | Erreur interne (le détail va dans les logs) |

Les réponses de succès et les erreurs métier sont enregistrées avec chaque clé, et les nouvelles tentatives les reçoivent telles quelles. Après un `500`, la clé est libérée pour permettre de réessayer.

### `GET /v1/accounts/{id}/balance`

```json
{ "account_id": "…", "currency": "EUR", "status": "Active", "balance": "874.5000" }
```

Renvoie `404` si le compte n'existe pas.

---

## Architecture

```text
├── crates/
│   ├── domain/          # Règles métier et ports (sans réseau, SQL ni framework web)
│   ├── infrastructure/  # Adaptateurs sortants : PostgreSQL (SQLx) et Outbox Worker (Kafka)
│   └── api/             # Adaptateur entrant REST (Axum) et Composition Root
├── migrations/          # Schéma SQL et contraintes PostgreSQL
└── docker-compose.yml   # PostgreSQL + Redpanda pour le développement local
```

Les dépendances pointent vers le domaine : `api` → `infrastructure` → `domain`.

### Déroulement d'un virement

```text
Client HTTP ──▶ [Extracteur Idempotency-Key] ──▶ Réservation de la clé dans PostgreSQL
                       │
                       ▼
              [TransferService] ──▶ Valide les règles et crée la paire Débit/Crédit
                       │
                       ▼
       [Transaction PostgreSQL]
         ├─ 1. SELECT ... FOR UPDATE (ordonné par UUID)
         ├─ 2. Revérifie l'état et le solde des comptes
         ├─ 3. INSERT dans payments et ledger_entries
         ├─ 4. UPDATE des soldes
         └─ 5. INSERT dans outbox_events
                       │
                       ▼
       [Outbox Worker] ──(FOR UPDATE SKIP LOCKED)──▶ Kafka : payments.settled
```

---

## Choix de conception

**Partie double.** Chaque mouvement produit une `BalancedTransaction` avec une écriture au débit et une au crédit du même montant. `ledger_entries` est *append-only* : un trigger rejette `UPDATE` et `DELETE`.

**Arithmétique exacte.** Le projet utilise `rust_decimal::Decimal` et `NUMERIC(20, 4)`, jamais `f32`/`f64`. Les montants comportant des fractions de centime sont rejetés pour que la base de données n'arrondisse jamais.

**Concurrence sans interblocage.** Les deux comptes sont toujours verrouillés dans l'ordre des UUID : `A → B` et `B → A` ne peuvent donc pas s'attendre mutuellement. Le solde est revérifié une fois les lignes verrouillées, car la valeur lue auparavant peut être périmée.

**Idempotence.** La clé est réservée avec `INSERT ... ON CONFLICT DO NOTHING`, en même temps que le corps de la requête. De plus, `payments.idempotency_key` est `UNIQUE`, une seconde barrière contre les doubles débits.

***Transactional Outbox*.** L'événement est enregistré dans la même transaction que le paiement, ce qui évite la double écriture (*dual write*) entre PostgreSQL et Kafka. La livraison est **au moins une fois** : les consommateurs doivent dédupliquer sur `payment_id`, qui est aussi la clé du message.

**États du paiement.** `PaymentState` (`Initiated` → `Authorized` → `Settled`) est une `enum` dont les transitions sont validées à l'exécution.

---

## Configuration

| Variable        | Valeur par défaut                                   |
|-----------------|-----------------------------------------------------|
| `DATABASE_URL`  | `postgres://ledger:ledger@localhost:5432/ledger_db` |
| `KAFKA_BROKERS` | `127.0.0.1:9092`                                    |
| `BIND_ADDR`     | `127.0.0.1:8080`                                    |
| `RUST_LOG`      | `info,sqlx=warn`                                    |

---

## Tests

```bash
cargo test -p domain                     # tests unitaires, sans Docker
cargo test --workspace                   # tous les tests ; nécessite Docker
cargo clippy --workspace --all-targets   # analyse statique
```

Les tests d'intégration créent leur propre PostgreSQL avec **Testcontainers** : ils n'ont pas besoin de `docker compose`.

| Test | Ce qu'il vérifie |
|------|------------------|
| `domain` | Règles de virement, états du paiement et précision des montants |
| `infrastructure` | 500 virements simultanés dans les deux sens, sans interblocage et avec une masse monétaire intacte |
| `infrastructure` | 50 virements concurrents ne peuvent pas mettre un compte à découvert ; les écritures ne peuvent pas être supprimées |
| `api` | Rejeu idempotent, réutilisation de clé, en-tête absent et consultation du solde |

L'Outbox Worker n'a pas encore de tests automatisés.

---

## Limites connues

* Ni authentification ni autorisation.
* Aucun endpoint pour créer des comptes.
* Si le processus s'arrête brutalement pendant un virement, la clé reste `IN_PROGRESS` et les nouvelles tentatives reçoivent `409` jusqu'à un nettoyage manuel.
* L'état `Failed` existe dans le modèle, mais les paiements rejetés ne sont pas enregistrés dans `payments`.
* Pas de traçage distribué (Jaeger/OpenTelemetry), seulement des logs `tracing`.

---

## Stack

Rust 2024 · Tokio · Axum 0.8 · SQLx 0.9 · PostgreSQL 16 · Redpanda/Kafka (`rdkafka`, `acks=all` et producteur idempotent) · `tracing` · Testcontainers
