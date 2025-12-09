-- Your SQL goes here
CREATE TABLE bonding_curve_progress (
    id SERIAL PRIMARY KEY,
    mint TEXT NOT NULL UNIQUE,
    progress_percentage NUMERIC(5, 2) NOT NULL DEFAULT 0,
    sol_collected NUMERIC(20, 9) NOT NULL DEFAULT 0,
    tokens_sold BIGINT NOT NULL DEFAULT 0,
    graduation_target NUMERIC(20, 9) NOT NULL DEFAULT 75,
    is_graduated BOOLEAN NOT NULL DEFAULT FALSE,
    last_updated TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_bonding_curve_progress_mint ON bonding_curve_progress(mint);
CREATE INDEX idx_bonding_curve_progress_graduated ON bonding_curve_progress(is_graduated);