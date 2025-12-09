use anyhow::{Result, anyhow};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::Deserialize;
use sqlx::{Executor, PgPool, Row};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{info, warn};

// Cache for SOL price
lazy_static::lazy_static! {
    static ref SOL_PRICE_CACHE: Arc<RwLock<(f64, Instant)>> = Arc::new(RwLock::new((231.0, Instant::now())));
}

#[derive(Debug, Deserialize)]
struct SolPriceResponse {
    #[serde(rename = "solPrice")]
    sol_price: f64,
}

async fn get_sol_price_usd() -> f64 {
    {
        let cache = SOL_PRICE_CACHE.read().await;
        let (price, timestamp) = *cache;
        if timestamp.elapsed() < Duration::from_secs(60) {
            return price;
        }
    }

    match reqwest::get("https://frontend-api-v3.pump.fun/sol-price")
        .await
        .and_then(|r| r.error_for_status())
    {
        Ok(response) => match response.json::<SolPriceResponse>().await {
            Ok(data) => {
                let price = data.sol_price;
                // Update cache
                let mut cache = SOL_PRICE_CACHE.write().await;
                *cache = (price, Instant::now());
                price
            }
            Err(e) => {
                warn!("Failed to parse SOL price JSON, using cached value: {}", e);
                let cache = SOL_PRICE_CACHE.read().await;
                cache.0
            }
        },
        Err(e) => {
            warn!("Failed to fetch SOL price, using cached value: {}", e);
            let cache = SOL_PRICE_CACHE.read().await;
            cache.0
        }
    }
}

async fn get_graduation_target_sol() -> Decimal {
    const GRADUATION_TARGET_USD: f64 = 75_000.0;
    let sol_price = get_sol_price_usd().await;
    let target_sol = GRADUATION_TARGET_USD / sol_price;
    Decimal::from_f64_retain(target_sol).unwrap_or(Decimal::from(324))
}

use crate::types::AddTradePayload;

pub async fn ensure_trading_tables(pool: &PgPool) -> Result<()> {
    let create_trades_table_sql = r#"
        CREATE TABLE IF NOT EXISTS public.trades (
            id SERIAL,
            base_mint VARCHAR NOT NULL,
            pool_address VARCHAR,
            time TIMESTAMPTZ NOT NULL,
            price_raw BIGINT NOT NULL,
            quantity_raw BIGINT NOT NULL,
            volume_raw BIGINT NOT NULL,
            price_decimal NUMERIC(20, 9),
            quantity_decimal NUMERIC(20, 9),
            volume_decimal NUMERIC(20, 9),
            amount_in BIGINT NOT NULL,
            amount_out BIGINT NOT NULL,
            quote_mint TEXT NOT NULL,
            trader_address TEXT,
            trade_type TEXT,
            PRIMARY KEY (id, time)
        );
    "#;

    pool.execute(create_trades_table_sql).await?;
    info!("Ensured comprehensive trades table exists.");

    let create_trades_hypertable_sql =
        "SELECT create_hypertable('public.trades', 'time', if_not_exists => TRUE);";
    match pool.execute(create_trades_hypertable_sql).await {
        Ok(_) => info!("Trades table is a hypertable."),
        Err(e) => {
            if e.as_database_error().map_or(false, |db_err| {
                db_err.message().contains("already a hypertable")
            }) {
                warn!("Trades table was already a hypertable.");
            } else {
                return Err(anyhow!("Failed to create hypertable for trades: {}", e));
            }
        }
    }

    let indexes = [
        "CREATE INDEX IF NOT EXISTS idx_trades_pool_address_time ON public.trades (pool_address, time DESC);",
        "CREATE INDEX IF NOT EXISTS idx_trades_trader_address_time ON public.trades (trader_address, time DESC);",
        "CREATE INDEX IF NOT EXISTS idx_trades_time ON public.trades (time DESC);",
        "CREATE INDEX IF NOT EXISTS idx_trades_base_mint_time ON public.trades (base_mint, time DESC);",
        "CREATE INDEX IF NOT EXISTS idx_trades_quote_mint_time ON public.trades (quote_mint, time DESC);",
    ];

    for index_sql in indexes.iter() {
        sqlx::query(index_sql).execute(pool).await?;
    }

    info!("Created comprehensive indexes on trades table.");

    let intervals = [
        ("1s", "1 second"),
        ("15s", "15 seconds"),
        ("30s", "30 seconds"),
        ("1m", "1 minute"),
        ("5m", "5 minutes"),
        ("15m", "15 minutes"),
        ("30m", "30 minutes"),
        ("1h", "1 hour"),
        ("4h", "4 hours"),
        ("6h", "6 hours"),
        ("12h", "12 hours"),
        ("1d", "1 day"),
        ("7d", "7 days"),
        ("1M", "1 month"),
        ("3M", "3 months"),
        ("6M", "6 months"),
        ("1y", "1 year"),
    ];

    for (interval_label, interval_duration) in intervals.iter() {
        let mv_name = format!("ohlcv_{}", interval_label);

        let drop_mv_sql = format!("DROP MATERIALIZED VIEW IF EXISTS public.{}", mv_name);
        let _ = pool.execute(drop_mv_sql.as_str()).await;

        let create_mv_sql = format!(
            r#"
            CREATE MATERIALIZED VIEW public.{} AS
            SELECT 
                base_mint,
                time_bucket('{}', time) AS bucket,
                first(price_decimal, time) AS open,
                max(price_decimal) AS high,
                min(price_decimal) AS low,
                last(price_decimal, time) AS close,
                sum(volume_decimal) AS volume
            FROM public.trades
            WHERE base_mint IS NOT NULL
            GROUP BY base_mint, bucket
            WITH DATA;
            "#,
            mv_name, interval_duration
        );

        pool.execute(create_mv_sql.as_str()).await?;
        info!("Created materialized view public.{}", mv_name);

        let create_index_sql = format!(
            "CREATE INDEX IF NOT EXISTS idx_{}_base_mint_bucket ON public.{} (base_mint, bucket DESC);",
            mv_name, mv_name
        );
        pool.execute(create_index_sql.as_str()).await?;
        info!("Created index on public.{}", mv_name);
    }

    Ok(())
}

#[allow(dead_code)]
pub async fn process_trade(pool: &PgPool, trade_payload: &AddTradePayload) -> Result<()> {
    let amount_in_sol = rust_decimal::Decimal::from(trade_payload.amount_in)
        / rust_decimal::Decimal::from(1_000_000_000i64); // Convert lamports to SOL
    let amount_out_tokens = rust_decimal::Decimal::from(trade_payload.amount_out)
        / rust_decimal::Decimal::from(1_000_000_000i64); // Convert raw tokens to token units

    let price_decimal = if amount_in_sol > rust_decimal::Decimal::ZERO {
        amount_out_tokens / amount_in_sol
    } else {
        rust_decimal::Decimal::ZERO
    };

    let volume_decimal = amount_in_sol;

    let insert_trade_sql = r#"
        INSERT INTO public.trades (
            base_mint, pool_address, time, price_raw, quantity_raw, volume_raw,
            price_decimal, quantity_decimal, volume_decimal, amount_in, amount_out,
            quote_mint, trader_address, trade_type
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
    "#;

    sqlx::query(insert_trade_sql)
        .bind(&trade_payload.base_mint)
        .bind(&trade_payload.pool_address)
        .bind(trade_payload.time)
        .bind(trade_payload.amount_out)
        .bind(trade_payload.amount_out)
        .bind(trade_payload.amount_in)
        .bind(price_decimal)
        .bind(amount_out_tokens)
        .bind(volume_decimal)
        .bind(trade_payload.amount_in)
        .bind(trade_payload.amount_out)
        .bind(&trade_payload.quote_mint)
        .bind(&trade_payload.trader_address)
        .bind(&trade_payload.trade_type)
        .execute(pool)
        .await?;

    info!(
        "Inserted trade for {} - type: {}, trader: {}, amount_in: {}, amount_out: {}",
        trade_payload.base_mint,
        trade_payload.trade_type,
        trade_payload.trader_address,
        trade_payload.amount_in,
        trade_payload.amount_out
    );

    update_coin_reserves(pool, &trade_payload).await?;

    update_bonding_curve_progress(pool, &trade_payload.base_mint).await?;

    Ok(())
}

async fn update_coin_reserves(pool: &PgPool, trade_payload: &AddTradePayload) -> Result<()> {
    let get_reserves_sql = r#"
        SELECT virtual_sol_reserves, virtual_token_reserves 
        FROM launchpad_coins 
        WHERE mint = $1
    "#;

    let row = sqlx::query(get_reserves_sql)
        .bind(&trade_payload.base_mint)
        .fetch_optional(pool)
        .await?;

    if let Some(row) = row {
        let mut current_sol_reserves: i64 = row.get("virtual_sol_reserves");
        let mut current_token_reserves: i64 = row.get("virtual_token_reserves");

        if trade_payload.trade_type == "buy" {
            current_sol_reserves += trade_payload.amount_in;
            current_token_reserves -= trade_payload.amount_out;
        } else if trade_payload.trade_type == "sell" {
            current_sol_reserves -= trade_payload.amount_in;
            current_token_reserves += trade_payload.amount_out;
        }

        current_sol_reserves = current_sol_reserves.max(0);
        current_token_reserves = current_token_reserves.max(0);

        let update_reserves_sql = r#"
            UPDATE launchpad_coins 
            SET virtual_sol_reserves = $1, virtual_token_reserves = $2, updated_at = NOW()
            WHERE mint = $3
        "#;

        sqlx::query(update_reserves_sql)
            .bind(current_sol_reserves)
            .bind(current_token_reserves)
            .bind(&trade_payload.base_mint)
            .execute(pool)
            .await?;

        info!(
            "Updated reserves for {}: {} SOL, {} tokens",
            trade_payload.base_mint, current_sol_reserves, current_token_reserves
        );
    } else {
        warn!(
            "No launchpad coin found for mint: {}",
            trade_payload.base_mint
        );
    }

    Ok(())
}

async fn update_bonding_curve_progress(pool: &PgPool, mint: &str) -> Result<()> {
    let sol_reserves_query = r#"
        SELECT virtual_sol_reserves, virtual_token_reserves, total_supply
        FROM launchpad_coins 
        WHERE mint = $1
    "#;

    let row = sqlx::query(sol_reserves_query)
        .bind(mint)
        .fetch_optional(pool)
        .await?;

    if let Some(row) = row {
        let virtual_sol_reserves: i64 = row.get("virtual_sol_reserves");
        let virtual_token_reserves: i64 = row.get("virtual_token_reserves");
        let total_supply: i64 = row.get("total_supply");

        let sol_collected = Decimal::from(virtual_sol_reserves) / Decimal::from(1_000_000_000i64);
        let graduation_target = get_graduation_target_sol().await;

        let progress_percentage = if sol_collected >= graduation_target {
            Decimal::from(100)
        } else {
            (sol_collected / graduation_target) * Decimal::from(100)
        };

        let is_graduated = progress_percentage >= Decimal::from(100);

        let remaining_tokens_raw = virtual_token_reserves / 1_000_000_000i64;
        let total_supply_tokens = total_supply;
        let tokens_sold = if total_supply_tokens > remaining_tokens_raw {
            total_supply_tokens - remaining_tokens_raw
        } else {
            0i64
        };

        // Calculate market cap using the constant product formula
        // For a bonding curve: market_cap = (sol_reserves / token_reserves) * total_supply
        // Convert everything to decimal units first for proper calculation
        let sol_reserves_decimal = Decimal::from(virtual_sol_reserves) / Decimal::from(1_000_000_000i64);
        let token_reserves_decimal = Decimal::from(virtual_token_reserves) / Decimal::from(1_000_000_000i64);
        let total_supply_decimal = Decimal::from(total_supply);

        let market_cap = if token_reserves_decimal > Decimal::ZERO {
            // Price per token in SOL = sol_reserves / token_reserves
            // Market cap = price * total_supply
            let calculated_mc = (sol_reserves_decimal / token_reserves_decimal) * total_supply_decimal;
            info!(
                "Market cap calculation for {}: sol_reserves={} SOL, token_reserves={} tokens, total_supply={} tokens, market_cap={} SOL",
                mint, sol_reserves_decimal, token_reserves_decimal, total_supply_decimal, calculated_mc
            );
            calculated_mc
        } else {
            warn!("Cannot calculate market cap for {}: token_reserves is zero", mint);
            Decimal::ZERO
        };

        let upsert_sql = r#"
            INSERT INTO bonding_curve_progress (
                mint, progress_percentage, sol_collected, tokens_sold, 
                graduation_target, is_graduated
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (mint) 
            DO UPDATE SET
                progress_percentage = EXCLUDED.progress_percentage,
                sol_collected = EXCLUDED.sol_collected,
                tokens_sold = EXCLUDED.tokens_sold,
                graduation_target = EXCLUDED.graduation_target,
                is_graduated = EXCLUDED.is_graduated
        "#;

        sqlx::query(upsert_sql)
            .bind(mint)
            .bind(progress_percentage)
            .bind(sol_collected)
            .bind(tokens_sold)
            .bind(graduation_target)
            .bind(is_graduated)
            .execute(pool)
            .await?;

        // Update market cap in launchpad_coins table
        let market_cap_f64 = market_cap.to_f64().unwrap_or(0.0);
        
        let update_market_cap_sql = r#"
            UPDATE launchpad_coins 
            SET market_cap = $1, updated_at = NOW()
            WHERE mint = $2
        "#;

        let result = sqlx::query(update_market_cap_sql)
            .bind(market_cap_f64)
            .bind(mint)
            .execute(pool)
            .await?;

        info!(
            "Updated bonding curve progress for {}: {:.2}% ({} SOL collected, graduated: {}, market_cap: {:.4} SOL, rows_affected: {})",
            mint, progress_percentage, sol_collected, is_graduated, market_cap, result.rows_affected()
        );
    } else {
        warn!("No launchpad coin found for mint: {}", mint);
    }

    Ok(())
}
