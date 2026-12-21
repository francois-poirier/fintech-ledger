-- Patrón Transactional Outbox para publicar eventos a Kafka de forma fiable
CREATE TABLE outbox_events (
                               id UUID PRIMARY KEY,
                               aggregate_type VARCHAR(50) NOT NULL,
                               aggregate_id UUID NOT NULL,
                               event_type VARCHAR(50) NOT NULL,
                               payload JSONB NOT NULL,
                               published BOOLEAN NOT NULL DEFAULT FALSE,
                               created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_outbox_unpublished ON outbox_events(created_at) WHERE published = FALSE;

-- Tabla para garantizar idempotencia en peticiones HTTP
CREATE TABLE idempotency_keys (
                                  key UUID PRIMARY KEY,
                                  request JSONB NOT NULL, -- cuerpo original: la clave no puede reutilizarse con otro
                                  status VARCHAR(20) NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
                                  response_code INT,
                                  response_body JSONB,
                                  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
