CREATE TABLE accounts (
                          id UUID PRIMARY KEY,
                          owner_id UUID NOT NULL,
                          currency VARCHAR(3) NOT NULL CHECK (currency IN ('EUR', 'USD', 'GBP')),
                          status VARCHAR(20) NOT NULL CHECK (status IN ('Active', 'Frozen', 'Closed')),
                          balance NUMERIC(20, 4) NOT NULL DEFAULT 0.0000 CHECK (balance >= 0),
                          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_accounts_owner ON accounts(owner_id);
