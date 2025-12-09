-- Your SQL goes here
CREATE TABLE holders (
    id SERIAL PRIMARY KEY,
    token_mint TEXT NOT NULL,
    holder_address TEXT NOT NULL,
    amount NUMERIC(30, 0) NOT NULL,
    sol_balance NUMERIC(20, 9) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(token_mint, holder_address)
);

CREATE INDEX idx_holders_token_mint ON holders(token_mint);
CREATE INDEX idx_holders_holder_address ON holders(holder_address);
CREATE INDEX idx_holders_amount ON holders(token_mint, amount DESC);