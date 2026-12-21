CREATE TABLE payments (
                          id UUID PRIMARY KEY,
                          idempotency_key UUID NOT NULL UNIQUE,
                          source_account_id UUID NOT NULL REFERENCES accounts(id),
                          destination_account_id UUID NOT NULL REFERENCES accounts(id),
                          amount NUMERIC(20, 4) NOT NULL CHECK (amount > 0),
                          currency VARCHAR(3) NOT NULL,
                          state VARCHAR(30) NOT NULL,
                          state_metadata JSONB NOT NULL,
                          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Tabla inmutable (Append-Only): Nunca recibe UPDATE ni DELETE
CREATE TABLE ledger_entries (
                                id UUID PRIMARY KEY,
                                transaction_id UUID NOT NULL,
                                payment_id UUID NOT NULL REFERENCES payments(id),
                                account_id UUID NOT NULL REFERENCES accounts(id),
                                direction VARCHAR(10) NOT NULL CHECK (direction IN ('Debit', 'Credit')),
                                amount NUMERIC(20, 4) NOT NULL CHECK (amount > 0),
                                currency VARCHAR(3) NOT NULL,
                                created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_ledger_entries_account ON ledger_entries(account_id, created_at);
CREATE INDEX idx_ledger_entries_tx ON ledger_entries(transaction_id);

CREATE FUNCTION reject_ledger_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entries es append-only';
END;
$$;

CREATE TRIGGER ledger_entries_append_only
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION reject_ledger_mutation();
