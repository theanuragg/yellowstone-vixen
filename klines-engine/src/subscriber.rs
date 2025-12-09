use crate::manager::process_trade;
use crate::types::AddTradePayload;
use anyhow::Result;
use chrono::{DateTime, Utc};
use redis::{AsyncCommands, Client, RedisResult, Value};
use redis::streams::StreamReadReply;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use sqlx::PgPool;
use std::collections::HashMap;
use tracing::{error, info};

pub struct RedisStreamSubscriber {
    connection: redis::aio::MultiplexedConnection,
    consumer_group: String,
    consumer_name: String,
    swap_stream: String,
    damm_swap_stream: String,
    pool: PgPool,
}

impl RedisStreamSubscriber {
    pub async fn new(client: Client, pool: PgPool) -> Result<Self> {
        let connection = client.get_multiplexed_async_connection().await?;
        let consumer_group = "klines_processor_group".to_string();
        let consumer_name = format!("klines-processor-{}", std::process::id());

        let swap_stream = std::env::var("SWAP_STREAM").unwrap_or_else(|_| "dbc:swap".to_string());
        let damm_swap_stream = std::env::var("DAMM_SWAP_STREAM").unwrap_or_else(|_| "damm:swap".to_string());

        Ok(Self {
            connection,
            consumer_group,
            consumer_name,
            swap_stream,
            damm_swap_stream,
            pool,
        })
    }

    pub async fn run(&mut self) -> Result<()> {
        info!("Starting Redis stream subscriber for klines-engine");
        info!(
            "Consumer: {} in group: {}",
            self.consumer_name, self.consumer_group
        );

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.swap_stream, &self.consumer_group, "0")
            .await;

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.damm_swap_stream, &self.consumer_group, "0")
            .await;

        info!(
            "Consumer group '{}' created/verified for streams: {}, {}",
            self.consumer_group, self.swap_stream, self.damm_swap_stream
        );

        loop {
            if let Err(e) = self.consume_messages().await {
                error!("Error consuming messages: {}", e);
                tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
            }
        }
    }

    async fn consume_messages(&mut self) -> Result<()> {
        self.process_pending_messages().await?;

        let opts = redis::streams::StreamReadOptions::default()
            .group(&self.consumer_group, &self.consumer_name)
            .count(10)
            .block(1000);

        let results: RedisResult<redis::streams::StreamReadReply> = self
            .connection
            .xread_options(
                &[&self.swap_stream, &self.damm_swap_stream],
                &[">", ">"], // Read only new messages from both streams
                &opts,
            )
            .await;

        if let Ok(stream_reply) = results {
            self.process_stream_reply(stream_reply).await?;
        } else {
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }

        Ok(())
    }

    async fn process_pending_messages(&mut self) -> Result<()> {
        let opts = redis::streams::StreamReadOptions::default()
            .group(&self.consumer_group, &self.consumer_name)
            .count(50)
            .block(100);

        let results: RedisResult<StreamReadReply> = self
            .connection
            .xread_options(&[&self.swap_stream, &self.damm_swap_stream], &[">", ">"], &opts)
            .await;

        if let Ok(stream_reply) = results {
            if !stream_reply.keys.is_empty() {
                let total_messages: usize = stream_reply.keys.iter().map(|k| k.ids.len()).sum();

                if total_messages > 0 {
                    info!(
                        "Processing {} catch-up messages from before restart",
                        total_messages
                    );
                    self.process_stream_reply(stream_reply).await?;
                }
            }
        }

        Ok(())
    }

    async fn process_stream_reply(
        &mut self,
        stream_reply: redis::streams::StreamReadReply,
    ) -> Result<()> {
        for stream_key in stream_reply.keys {
            info!("Processing {} messages from stream", stream_key.ids.len());
            for stream_id in stream_key.ids {
                let mut fields = HashMap::new();
                for (key, value) in stream_id.map.iter() {
                    fields.insert(key.clone(), value.clone());
                }

                let stream_name = &stream_key.key;
                let ack_stream = if stream_name == &self.swap_stream {
                    self.swap_stream.clone()
                } else if stream_name == &self.damm_swap_stream {
                    self.damm_swap_stream.clone()
                } else {
                    continue;
                };

                if let Err(e) = self
                    .process_message(&stream_id.id, &fields, stream_name)
                    .await
                {
                    error!("Failed to process message {}: {}", stream_id.id, e);
                } else {
                    let _: RedisResult<i32> = self
                        .connection
                        .xack(&ack_stream, &self.consumer_group, &[&stream_id.id])
                        .await;
                }
            }
        }
        Ok(())
    }

    async fn process_message(
        &mut self,
        _message_id: &str,
        fields: &HashMap<String, Value>,
        stream_name: &str,
    ) -> Result<()> {
        let data = self.extract_field_as_string(fields, "data")?;
        
        info!("Klines-engine received message from stream {}: {}", stream_name, data);

        if stream_name == &self.swap_stream || stream_name == &self.damm_swap_stream {
            let swap_data = serde_json::from_str::<serde_json::Value>(&data)
                .map_err(|e| anyhow::anyhow!("JSON parsing error: {}", e))?;

            info!("Parsed swap data from {}: {:#?}", stream_name, swap_data);
            self.process_swap_as_trade(&swap_data).await?;
        } else {
            info!("Ignoring event from unknown stream: {}", stream_name);
        }

        Ok(())
    }

    async fn process_swap_as_trade(&mut self, swap_data: &serde_json::Value) -> Result<()> {
        let pool_id = swap_data["pool_id"].as_str().unwrap_or("UNKNOWN");
        let amount_in = swap_data["amount_in"].as_u64().unwrap_or(0);
        let minimum_amount_out = swap_data["minimum_amount_out"].as_u64().unwrap_or(0);
        let timestamp = swap_data["timestamp"].as_u64().unwrap_or(0);
        let base_mint = swap_data["base_mint"].as_str().unwrap_or("UNKNOWN");
        let quote_mint = swap_data["quote_mint"]
            .as_str()
            .unwrap_or("So11111111111111111111111111111111111111112");
        let user = swap_data["user"].as_str().unwrap_or("UNKNOWN");
        let input_token_account = swap_data["input_token_account"].as_str().unwrap_or("");
        
        // Always use the 'pool' field as the pool address (both Swap and DammSwap events have this field)
        let pool_address = swap_data["pool"].as_str().unwrap_or("UNKNOWN");

        let time = DateTime::from_timestamp(timestamp as i64, 0).unwrap_or_else(|| Utc::now());

        const BASE_MINT_DECIMALS: u32 = 9;
        const QUOTE_MINT_DECIMALS: u32 = 9;

        let amount_in_decimal =
            Decimal::from(amount_in) / Decimal::from(10_u64.pow(QUOTE_MINT_DECIMALS));
        let amount_out_decimal =
            Decimal::from(minimum_amount_out) / Decimal::from(10_u64.pow(BASE_MINT_DECIMALS));

        let _price = if amount_out_decimal > Decimal::ZERO {
            amount_in_decimal / amount_out_decimal
        } else {
            Decimal::ZERO
        };

        let _quantity = amount_out_decimal;
        let _ticker = base_mint.to_string();

        let trade_type = if input_token_account.contains(quote_mint) {
            "buy"
        } else if input_token_account.contains(base_mint) {
            "sell"
        } else {
            if amount_in < minimum_amount_out {
                "buy"
            } else {
                "sell"
            }
        };

        let trade_payload = AddTradePayload {
            trader_address: user.to_string(),
            time,
            pool_address: pool_address.to_string(),
            amount_in: amount_in as i64,
            amount_out: minimum_amount_out as i64,
            base_mint: base_mint.to_string(),
            quote_mint: quote_mint.to_string(),
            trade_type: trade_type.to_string(),
        };

        process_trade(&self.pool, &trade_payload).await?;

        self.refresh_views_for_pool(&base_mint).await?;

        self.publish_realtime_klines_update(&base_mint).await?;

        info!(
            "Processed swap as trade: {} {} tokens (pool: {}, type: {})",
            base_mint, amount_in, pool_id, trade_type
        );
        Ok(())
    }

    async fn refresh_views_for_pool(&self, base_mint: &str) -> Result<()> {
        let intervals = [
            "1s", "15s", "30s", "1m", "5m", "15m", "30m", "1h", "4h", "6h", "12h", "1d", "7d",
            "1M", "3M", "6M", "1y",
        ];

        for interval in intervals.iter() {
            let mv_name = format!("ohlcv_{}", interval);

            let refresh_sql = format!("REFRESH MATERIALIZED VIEW CONCURRENTLY public.{}", mv_name);

            if let Err(_e) = sqlx::query(&refresh_sql).execute(&self.pool).await {
                let refresh_sql_fallback = format!("REFRESH MATERIALIZED VIEW public.{}", mv_name);

                if let Err(e2) = sqlx::query(&refresh_sql_fallback).execute(&self.pool).await {
                    error!("Failed to refresh view {}: {}", mv_name, e2);
                }
            }
        }

        info!("Refreshed materialized views for token: {}", base_mint);
        Ok(())
    }

    async fn publish_realtime_klines_update(&self, base_mint: &str) -> Result<()> {
        use redis::{AsyncCommands, Client};

        let redis_url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
        let client = Client::open(redis_url)?;
        let mut connection = client.get_multiplexed_async_connection().await?;

        let intervals = [
            "1s", "15s", "30s", "1m", "5m", "15m", "30m", "1h", "4h", "6h", "12h", "1d", "7d",
            "1M", "3M", "6M", "1y",
        ];

        for interval in intervals.iter() {
            let mv_name = format!("ohlcv_{}", interval);

            let klines_query = format!(
                r#"
                SELECT 
                    base_mint,
                    (EXTRACT(EPOCH FROM bucket) * 1000)::BIGINT as start_timestamp,
                    (EXTRACT(EPOCH FROM bucket + make_interval(secs => {})) * 1000)::BIGINT as end_timestamp,
                    open, high, low, close, volume,
                    volume * close as quote_volume,
                    1::BIGINT as trades
                FROM public.{}
                WHERE base_mint = $1
                ORDER BY bucket DESC
                LIMIT 1
                "#,
                get_interval_seconds(interval),
                mv_name
            );

            let rows = sqlx::query(&klines_query)
                .bind(base_mint)
                .fetch_all(&self.pool)
                .await?;

            for row in rows {
                let base_mint_from_db: String = sqlx::Row::get(&row, "base_mint");
                let start_timestamp: i64 = sqlx::Row::get(&row, "start_timestamp");
                let end_timestamp: i64 = sqlx::Row::get(&row, "end_timestamp");
                let open: rust_decimal::Decimal = sqlx::Row::get(&row, "open");
                let high: rust_decimal::Decimal = sqlx::Row::get(&row, "high");
                let low: rust_decimal::Decimal = sqlx::Row::get(&row, "low");
                let close: rust_decimal::Decimal = sqlx::Row::get(&row, "close");
                let volume: rust_decimal::Decimal = sqlx::Row::get(&row, "volume");
                let quote_volume: rust_decimal::Decimal = sqlx::Row::get(&row, "quote_volume");
                let trades: i64 = sqlx::Row::get(&row, "trades");

                let kline_data = serde_json::json!({
                    "base_mint": base_mint_from_db,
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
                        "klines_updates",
                        "*",
                        &[
                            ("event_type", "klines_update"),
                            ("data", &data_string),
                            ("base_mint", &base_mint_from_db),
                            ("interval", &interval_string),
                        ],
                    )
                    .await;
            }
        }

        info!(
            "Published real-time klines updates for token: {}",
            base_mint
        );
        Ok(())
    }

    fn extract_field_as_string(
        &self,
        fields: &HashMap<String, Value>,
        field_name: &str,
    ) -> Result<String> {
        match fields.get(field_name) {
            Some(Value::BulkString(data)) => String::from_utf8(data.clone())
                .map_err(|e| anyhow::anyhow!("Failed to convert {} to string: {}", field_name, e)),
            Some(value) => {
                match value {
                    Value::SimpleString(s) => Ok(s.clone()),
                    Value::Int(i) => Ok(i.to_string()),
                    _ => Err(anyhow::anyhow!(
                        "Field {} has unexpected type: {:?}",
                        field_name,
                        value
                    )),
                }
            }
            None => Err(anyhow::anyhow!("Missing required field: {}", field_name)),
        }
    }
}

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
        "1d" => 86400,
        "7d" => 604800,
        "1M" => 2592000,
        "3M" => 7776000,
        "6M" => 15552000,
        "1y" => 31536000,
        _ => 60,
    }
}
