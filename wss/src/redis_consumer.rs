use anyhow::Result;
use chrono::{TimeZone, Utc};
use futures::SinkExt;
use redis::{
    AsyncCommands, Client, RedisResult, Value,
    aio::MultiplexedConnection,
    streams::{StreamReadOptions, StreamReadReply},
};
use std::collections::HashMap;
use tracing::{error, info};

use crate::state::SharedState;
use crate::types::{MeteoraEvent, ServerMessage, Trade};

pub struct RedisStreamConsumer {
    connection: MultiplexedConnection,
    consumer_group: String,
    consumer_name: String,
    swap_stream: String,
    damm_swap_stream: String,
    state: SharedState,
}

impl RedisStreamConsumer {
    pub async fn new(client: Client, state: SharedState) -> Result<Self> {
        let connection = client.get_multiplexed_async_connection().await?;
        let consumer_group = "wss_consumer_group".to_string();
        let consumer_name = format!("wss-consumer-{}", uuid::Uuid::new_v4());
        
        let swap_stream = std::env::var("SWAP_STREAM").unwrap_or_else(|_| "dbc:swap".to_string());
        let damm_swap_stream = std::env::var("DAMM_SWAP_STREAM").unwrap_or_else(|_| "damm:swap".to_string());

        Ok(Self {
            connection,
            consumer_group,
            consumer_name,
            swap_stream,
            damm_swap_stream,
            state,
        })
    }

    pub async fn run(&mut self) -> Result<()> {
        info!("Starting Redis stream consumer for trades WebSocket server");
        info!("Listening to swap streams: {}, {}", self.swap_stream, self.damm_swap_stream);

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.swap_stream, &self.consumer_group, "0")
            .await;

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.damm_swap_stream, &self.consumer_group, "0")
            .await;

        loop {
            if let Err(e) = self.consume_messages().await {
                error!("Error consuming messages: {}", e);
                tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
            }
        }
    }

    async fn consume_messages(&mut self) -> Result<()> {
        let opts = StreamReadOptions::default()
            .group(&self.consumer_group, &self.consumer_name)
            .count(10)
            .block(1000);

        let results: RedisResult<StreamReadReply> = self
            .connection
            .xread_options(&[&self.swap_stream, &self.damm_swap_stream], &[">", ">"], &opts)
            .await;

        if let std::result::Result::Ok(stream_reply) = results {
            for stream_key in stream_reply.keys {
                for stream_id in stream_key.ids {
                    let mut fields = HashMap::new();
                    for (key, value) in stream_id.map.iter() {
                        fields.insert(key.clone(), value.clone());
                    }

                    if let Err(e) = self.process_swap_message(&fields, &stream_key.key).await {
                        error!("Failed to process message {}: {}", stream_id.id, e);
                    } else {
                        let ack_stream = if stream_key.key == self.swap_stream {
                            &self.swap_stream
                        } else if stream_key.key == self.damm_swap_stream {
                            &self.damm_swap_stream
                        } else {
                            continue;
                        };
                        
                        let _: RedisResult<i32> = self
                            .connection
                            .xack(ack_stream, &self.consumer_group, &[&stream_id.id])
                            .await;
                    }
                }
            }
        } else if let std::result::Result::Err(_e) = results {
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }

        Ok(())
    }

    async fn process_swap_message(&self, fields: &HashMap<String, Value>, _stream_name: &str) -> Result<()> {
        let data = self.extract_field_as_string(fields, "data")?;

        info!("WebSocket server received swap data: {}", data);

        let event = serde_json::from_str::<MeteoraEvent>(&data)
            .map_err(|e| {
                error!("Failed to parse MeteoraEvent from data: {}. Error: {}", data, e);
                anyhow::anyhow!("JSON parsing error: {}", e)
            })?;

        let (timestamp, pool_id, user, amount_in, minimum_amount_out, base_mint, quote_mint, input_token_account) = match event {
            MeteoraEvent::Swap {
                timestamp,
                pool_id,
                user,
                amount_in,
                minimum_amount_out,
                base_mint,
                quote_mint,
                input_token_account,
                ..
            } => (timestamp, pool_id, user, amount_in, minimum_amount_out, base_mint, quote_mint, input_token_account),
            MeteoraEvent::DammSwap {
                timestamp,
                pool_id,
                user,
                amount_in,
                minimum_amount_out,
                base_mint,
                quote_mint,
                input_token_account,
                ..
            } => (timestamp, pool_id, user, amount_in, minimum_amount_out, base_mint, quote_mint, input_token_account),
        };

        let trade_type = if input_token_account.contains(&quote_mint) {
            "buy".to_string() // SOL -> Token
        } else if input_token_account.contains(&base_mint) {
            "sell".to_string() // Token -> SOL
        } else {
            if amount_in < minimum_amount_out {
                "buy".to_string()
            } else {
                "sell".to_string()
            }
        };

        let trade = Trade {
            trader_address: user,
            time: Utc.timestamp_opt(timestamp as i64, 0).unwrap(),
            pool_address: pool_id.clone(),
            amount_in: amount_in.to_string(),
            amount_out: minimum_amount_out.to_string(),
            base_mint: base_mint.clone(),
            quote_mint,
            trade_type,
        };

        info!("Processing swap for pool {} (base_mint: {}) - broadcasting to subscribers", pool_id, base_mint);
        
        let trade_msg = ServerMessage::Trade { data: trade };
        self.broadcast_to_mint(&base_mint, &trade_msg).await?;

        Ok(())
    }

    async fn broadcast_to_mint(&self, base_mint: &str, message: &ServerMessage) -> Result<()> {
        let subscribers = self.state.mint_subscribers.read().await;
        if let Some(mint_subscribers) = subscribers.get(base_mint) {
            info!("Broadcasting trade to base_mint '{}' with {} subscribers", base_mint, mint_subscribers.len());
            let message_json = serde_json::to_string(message)?;
            for subscriber in mint_subscribers {
                let mut sender = subscriber.lock().await;
                if let Err(e) = sender
                    .send(axum::extract::ws::Message::Text(
                        message_json.clone().into(),
                    ))
                    .await
                {
                    error!("Failed to send message to mint subscriber: {}", e);
                }
            }
        } else {
            info!("No subscribers found for base_mint '{}'", base_mint);
        }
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
            Some(value) => match value {
                Value::SimpleString(s) => Ok(s.clone()),
                Value::Int(i) => Ok(i.to_string()),
                _ => Err(anyhow::anyhow!(
                    "Field {} has unexpected type: {:?}",
                    field_name,
                    value
                )),
            },
            None => Err(anyhow::anyhow!("Missing required field: {}", field_name)),
        }
    }
}
