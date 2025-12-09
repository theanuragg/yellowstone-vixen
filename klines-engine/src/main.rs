use crate::manager::ensure_trading_tables;
use crate::subscriber::RedisStreamSubscriber;
use anyhow::{Ok, Result};
use dotenvy::dotenv;
use futures::future;
use rust_decimal::prelude::ToPrimitive;
use sqlx::{PgPool, Row};
use tracing::{error, info};

mod manager;
mod subscriber;
mod types;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    dotenv().ok();

    let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let pool = PgPool::connect(&database_url).await?;

    ensure_trading_tables(&pool).await?;
    info!("Trading tables ensured successfully");

    info!("Real-time trade processing enabled via Redis stream consumer");

    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let redis_client = redis::Client::open(redis_url)?;

    let subscriber_pool = pool.clone();
    tokio::spawn(async move {
        let subscriber_result = RedisStreamSubscriber::new(redis_client, subscriber_pool).await;
        let mut subscriber = match subscriber_result {
            std::result::Result::Ok(subscriber) => subscriber,
            std::result::Result::Err(e) => {
                error!("Failed to create Redis subscriber: {:?}", e);
                return;
            }
        };

        if let Err(e) = subscriber.run().await {
            error!("Redis subscriber error: {:?}", e);
        }
    });

    let shutdown_signal = async {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
        info!("Received shutdown signal");
    };

    shutdown_signal.await;
    info!("Shutting down klines-engine...");

    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
    info!("Klines-engine shutdown complete");
    Ok(())
}

#[allow(dead_code)]
async fn refresh_views(pool: &PgPool) -> Result<()> {
    let views = sqlx::query(
        r#"
        SELECT matviewname
          FROM pg_matviews
         WHERE schemaname = 'public'
           AND matviewname LIKE 'ohlcv_%'
        "#
    )
    .fetch_all(pool)
    .await?;

    if views.is_empty() {
        info!("No materialized views found to refresh");
        return Ok(());
    }

    info!("Refreshing {} materialized views", views.len());

    let refresh_tasks: Vec<_> = views
        .into_iter()
        .map(|row| {
            let pool = pool.clone();
            let name: String = row.get("matviewname");
            tokio::spawn(async move {
                let sql = format!("REFRESH MATERIALIZED VIEW public.{}", name);
                match sqlx::query(&sql).execute(&pool).await {
                    std::result::Result::Ok(_) => {
                        info!("Refreshed mat‑view public.{}", name);
                        Ok(name)
                    }
                    std::result::Result::Err(e) => {
                        error!("Failed to refresh mat‑view public.{}: {:?}", name, e);
                        Err(anyhow::anyhow!("Database error: {}", e))
                    }
                }
            })
        })
        .collect();

    let results = future::join_all(refresh_tasks).await;

    let mut success_count = 0;
    let mut error_count = 0;

    for result in results {
        match result {
            std::result::Result::Ok(std::result::Result::Ok(name)) => {
                if let Err(e) = publish_klines_update(pool, &name).await {
                    error!("Failed to publish klines update for {}: {:?}", name, e);
                }
                success_count += 1;
            }
            std::result::Result::Ok(std::result::Result::Err(_)) => error_count += 1,
            std::result::Result::Err(e) => {
                error!("Task failed: {:?}", e);
                error_count += 1;
            }
        }
    }

    info!(
        "Materialized view refresh completed: {} success, {} errors",
        success_count, error_count
    );
    Ok(())
}

#[allow(dead_code)]
async fn publish_klines_update(pool: &PgPool, view_name: &str) -> Result<()> {
    use redis::{AsyncCommands, Client};

    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let client = Client::open(redis_url)?;
    let mut connection = client.get_multiplexed_async_connection().await?;

    let interval = view_name.strip_prefix("ohlcv_").unwrap_or("1m");

    let klines_query = format!(
        r#"
        SELECT 
            pool_address,
            (EXTRACT(EPOCH FROM bucket) * 1000)::BIGINT as start_timestamp,
            (EXTRACT(EPOCH FROM bucket + make_interval(secs => {})) * 1000)::BIGINT as end_timestamp,
            open, high, low, close, volume,
            volume * close as quote_volume,
            1::BIGINT as trades
        FROM public.{}
        WHERE bucket >= NOW() - INTERVAL '10 minutes'
        ORDER BY bucket DESC
        LIMIT 50
        "#,
        get_interval_seconds(interval),
        view_name
    );

    let rows = sqlx::query(&klines_query).fetch_all(pool).await?;

    if rows.is_empty() {
        info!("No recent klines data found for {}", view_name);
        return Ok(());
    }

    info!(
        "Publishing {} klines updates for interval {}",
        rows.len(),
        interval
    );

    let stream_name = "klines_updates";
    let row_count = rows.len();

    for row in rows {
        let pool_address: String = row.get("pool_address");
        let start_timestamp: i64 = row.get("start_timestamp");
        let end_timestamp: i64 = row.get("end_timestamp");
        let open: rust_decimal::Decimal = row.get("open");
        let high: rust_decimal::Decimal = row.get("high");
        let low: rust_decimal::Decimal = row.get("low");
        let close: rust_decimal::Decimal = row.get("close");
        let volume: rust_decimal::Decimal = row.get("volume");
        let quote_volume: rust_decimal::Decimal = row.get("quote_volume");
        let trades: i64 = row.get("trades");

        let kline_data = serde_json::json!({
            "pool_id": pool_address,
            "interval": interval,
            "start": start_timestamp.to_string(),
            "end": end_timestamp.to_string(),
            "open": open.to_f64().unwrap_or(0.0).to_string(),
            "high": high.to_f64().unwrap_or(0.0).to_string(),
            "low": low.to_f64().unwrap_or(0.0).to_string(),
            "close": close.to_f64().unwrap_or(0.0).to_string(),
            "volume": volume.to_f64().unwrap_or(0.0).to_string(),
            "quote_volume": quote_volume.to_f64().unwrap_or(0.0).to_string(),
            "trades": trades.to_string(),
            "timestamp": chrono::Utc::now().timestamp()
        });

        let data_string = kline_data.to_string();
        let interval_string = interval.to_string();

        let _: redis::RedisResult<String> = connection
            .xadd(
                stream_name,
                "*",
                &[
                    ("event_type", "klines_update"),
                    ("data", &data_string),
                    ("pool_id", &pool_address),
                    ("interval", &interval_string),
                ],
            )
            .await;
    }

    info!(
        "Published {} klines updates for interval {}",
        row_count, interval
    );
    Ok(())
}

#[allow(dead_code)]
fn get_interval_seconds(interval: &str) -> i64 {
    match interval {
        "1s" => 1,
        "15s" => 15,
        "30s" => 30,
        "1m" => 60,
        "5m" => 300,
        "15m" => 900,
        "30m" => 1800,
        "1h" => 3600,
        "4h" => 14400,
        "6h" => 21600,
        "12h" => 43200,
        _ => 60,
    }
}