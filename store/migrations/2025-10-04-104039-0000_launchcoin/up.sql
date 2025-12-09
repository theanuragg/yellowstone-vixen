CREATE TABLE launchpad_coins (
    id SERIAL PRIMARY KEY,
    mint TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    symbol TEXT NOT NULL,
    description TEXT,
    image_uri TEXT,
    metadata_uri TEXT,
    twitter TEXT,
    telegram TEXT,
    website TEXT,
    bonding_curve TEXT,
    associated_bonding_curve TEXT,
    creator TEXT NOT NULL,
    created_timestamp BIGINT NOT NULL,
    raydium_pool TEXT,
    complete BOOLEAN NOT NULL DEFAULT FALSE,
    virtual_sol_reserves BIGINT NOT NULL DEFAULT 0,
    virtual_token_reserves BIGINT NOT NULL DEFAULT 0,
    hidden BOOLEAN,
    total_supply BIGINT NOT NULL DEFAULT 1000000000000000,
    show_name BOOLEAN DEFAULT TRUE,
    last_trade_timestamp BIGINT,
    king_of_the_hill_timestamp BIGINT,
    market_cap NUMERIC(20, 9),
    nsfw BOOLEAN DEFAULT FALSE,
    market_id TEXT,
    reply_count INTEGER NOT NULL DEFAULT 0,
    is_banned BOOLEAN NOT NULL DEFAULT FALSE,
    is_currently_live BOOLEAN DEFAULT FALSE,
    usd_market_cap NUMERIC(20, 9),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_launchpad_coins_mint ON launchpad_coins(mint);
CREATE INDEX idx_launchpad_coins_market_cap ON launchpad_coins(market_cap DESC NULLS LAST);
CREATE INDEX idx_launchpad_coins_created_timestamp ON launchpad_coins(created_timestamp DESC);
CREATE INDEX idx_launchpad_coins_creator ON launchpad_coins(creator);
CREATE INDEX idx_launchpad_coins_complete ON launchpad_coins(complete);
CREATE INDEX idx_launchpad_coins_bonding_curve ON launchpad_coins(bonding_curve);
