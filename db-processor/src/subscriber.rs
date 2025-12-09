use crate::types::MeteoraEvent;
use anyhow::Result;
use chrono::Utc;
use redis::{
    AsyncCommands, Client, RedisResult, Value,
    aio::MultiplexedConnection,
    streams::{StreamReadOptions, StreamReadReply},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::HashMap;
use std::result::Result::Ok;
use tracing::{error, info, warn};

#[derive(Debug, Deserialize)]
struct TokenMetadata {
    name: Option<String>,
    symbol: Option<String>,
    description: Option<String>,
    website: Option<String>,
    twitter: Option<String>,
    telegram: Option<String>,
    image: Option<String>,
}

pub struct RedisStreamSubscriber {
    connection: MultiplexedConnection,
    consumer_group: String,
    consumer_name: String,
    pool_created_stream: String,
    swap_stream: String,
    damm_swap_stream: String,
    metadata_created_stream: String,
    migration_stream: String,
    store: store::Store,
    http_client: reqwest::Client,
}

impl RedisStreamSubscriber {
    pub async fn new(client: Client) -> Result<Self> {
        let connection = client.get_multiplexed_async_connection().await?;
        let consumer_group = "db_processor_group".to_string();
        let consumer_name = format!("db-processor-{}", uuid::Uuid::new_v4());
        
        let pool_created_stream = std::env::var("POOL_CREATED_STREAM").unwrap_or_else(|_| "dbc:pool_created".to_string());
        let swap_stream = std::env::var("SWAP_STREAM").unwrap_or_else(|_| "dbc:swap".to_string());
        let damm_swap_stream = std::env::var("DAMM_SWAP_STREAM").unwrap_or_else(|_| "damm:swap".to_string());
        let metadata_created_stream = std::env::var("METADATA_CREATED_STREAM").unwrap_or_else(|_| "dbc:metadata_created".to_string());
        let migration_stream = std::env::var("MIGRATION_STREAM").unwrap_or_else(|_| "dbc:migration".to_string());

        let database_url = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://stardotfun:stardotfun@localhost:5432/stardotfun".to_string());
        let store = store::Store::new(&database_url)
            .map_err(|e| anyhow::anyhow!("Failed to connect to database: {}", e))?;

        let http_client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?;

        Ok(Self {
            connection,
            consumer_group,
            consumer_name,
            pool_created_stream,
            swap_stream,
            damm_swap_stream,
            metadata_created_stream,
            migration_stream,
            store,
            http_client,
        })
    }

    pub async fn run(&mut self) -> Result<()> {
        info!(
            "Starting Redis stream subscriber for DB-processor"
        );
        info!(
            "Consumer: {} in group: {}",
            self.consumer_name, self.consumer_group
        );

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.pool_created_stream, &self.consumer_group, "0")
            .await;

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.swap_stream, &self.consumer_group, "0")
            .await;

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.damm_swap_stream, &self.consumer_group, "0")
            .await;

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.metadata_created_stream, &self.consumer_group, "0")
            .await;

        let _: RedisResult<String> = self
            .connection
            .xgroup_create_mkstream(&self.migration_stream, &self.consumer_group, "0")
            .await;

        info!(
            "Consumer group '{}' created/verified for streams: {}, {}, {}, {}, {}",
            self.consumer_group, self.pool_created_stream, self.swap_stream, self.damm_swap_stream, self.metadata_created_stream, self.migration_stream
        );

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
            .xread_options(
                &[&self.pool_created_stream, &self.swap_stream, &self.damm_swap_stream, &self.metadata_created_stream, &self.migration_stream],
                &[">", ">", ">", ">", ">"],
                &opts,
            )
            .await;

        if let std::result::Result::Ok(stream_reply) = results {
            for stream_key in stream_reply.keys {
                for stream_id in stream_key.ids {
                    let mut fields = HashMap::new();
                    for (key, value) in stream_id.map.iter() {
                        fields.insert(key.clone(), value.clone());
                    }

                    let stream_name = &stream_key.key;
                    let ack_stream = if stream_name == &self.pool_created_stream {
                        self.pool_created_stream.clone()
                    } else if stream_name == &self.swap_stream {
                        self.swap_stream.clone()
                    } else if stream_name == &self.damm_swap_stream {
                        self.damm_swap_stream.clone()
                    } else if stream_name == &self.metadata_created_stream {
                        self.metadata_created_stream.clone()
                    } else if stream_name == &self.migration_stream {
                        self.migration_stream.clone()
                    } else {
                        continue;
                    };

                    if let Err(e) = self.process_message(&stream_id.id, &fields, stream_name).await {
                        error!("Failed to process message {}: {}", stream_id.id, e);
                    } else {
                        let _: RedisResult<i32> = self
                            .connection
                            .xack(&ack_stream, &self.consumer_group, &[&stream_id.id])
                            .await;
                    }
                }
            }
        } else if let std::result::Result::Err(_e) = results {
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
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

        info!("Raw stream data from {}: {}", stream_name, data);

        let event = serde_json::from_str::<MeteoraEvent>(&data)
            .map_err(|e| anyhow::anyhow!("JSON parsing error: {}", e))?;

        if stream_name == &self.pool_created_stream {
            self.handle_pool_creation_for_coin(&event).await?;
        } else if stream_name == &self.swap_stream {
            self.handle_swap_for_coin(&event).await?;
        } else if stream_name == &self.damm_swap_stream {
            self.handle_damm_swap_for_coin(&event).await?;
        } else if stream_name == &self.metadata_created_stream {
            info!("Received metadata event: {:?}", event);
        } else if stream_name == &self.migration_stream {
            self.handle_migration_for_coin(&event).await?;
        } else {
            info!("Received event from unknown stream: {}", stream_name);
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

    async fn handle_pool_creation_for_coin(&mut self, event: &MeteoraEvent) -> Result<()> {
        if let MeteoraEvent::PoolCreated {
            pool_id,
            creator,
            base_mint,
            name,
            symbol,
            uri,
            ..
        } = event
        {
            match self.store.get_launchpad_coin_by_mint(base_mint) {
                Ok(Some(_)) => {
                    info!(
                        "Launchpad coin for mint {} already exists, skipping creation",
                        base_mint
                    );
                    return Ok(());
                }
                Ok(None) => {}
                Err(e) => {
                    error!("Error checking if coin exists: {}", e);
                    return Err(anyhow::anyhow!("Failed to check if coin exists: {}", e));
                }
            }

            let metadata = self.fetch_token_metadata(uri).await;

            if metadata.is_some() {
                info!("Metadata successfully fetched and will be used for coin creation");
            } else {
                warn!("Metadata fetch failed, using event data as fallback");
            }

            let coin_name = metadata.as_ref()
                .and_then(|m| m.name.clone())
                .unwrap_or_else(|| name.clone());
            
            let coin_symbol = metadata.as_ref()
                .and_then(|m| m.symbol.clone())
                .unwrap_or_else(|| symbol.clone());

            let total_supply = 1_000_000_000i64;
            let initial_token_reserves = total_supply * 1_000_000_000; // Convert to raw units

            let new_coin = store::NewLaunchpadCoin {
                mint: base_mint.clone(),
                name: coin_name,
                symbol: coin_symbol,
                description: metadata.as_ref().and_then(|m| m.description.clone()),
                image_uri: metadata.as_ref().and_then(|m| m.image.clone()).or_else(|| Some(uri.clone())),
                metadata_uri: Some(uri.clone()),
                twitter: metadata.as_ref().and_then(|m| m.twitter.clone()),
                telegram: metadata.as_ref().and_then(|m| m.telegram.clone()),
                website: metadata.as_ref().and_then(|m| m.website.clone()),
                bonding_curve: Some(pool_id.clone()),
                associated_bonding_curve: None,
                creator: creator.clone(),
                created_timestamp: Utc::now().timestamp_millis(),
                raydium_pool: None,
                complete: false,
                virtual_sol_reserves: 0,
                virtual_token_reserves: initial_token_reserves,
                hidden: None,
                total_supply,
                show_name: Some(true),
                last_trade_timestamp: None,
                king_of_the_hill_timestamp: None,
                market_cap: None,
                nsfw: Some(false),
                market_id: None,
                reply_count: 0,
                is_banned: false,
                is_currently_live: Some(false),
                usd_market_cap: None,
            };

            self.store
                .create_launchpad_coin(new_coin)
                .map_err(|e| anyhow::anyhow!("Failed to create launchpad coin: {}", e))?;

            info!("Created launchpad coin for mint: {} with metadata", base_mint);
        }
        Ok(())
    }

    async fn fetch_token_metadata(&self, uri: &str) -> Option<TokenMetadata> {
        match self.http_client.get(uri).send().await {
            Ok(response) => {
                if response.status().is_success() {
                    match response.json::<TokenMetadata>().await {
                        Ok(mut metadata) => {
                            info!("Successfully fetched metadata from: {}", uri);
                            if metadata.description.as_deref() == Some("LoaderIcon") {
                                metadata.description = None;
                            }
                            if metadata.website.as_deref() == Some("LoaderIcon") {
                                metadata.website = None;
                            }
                            if metadata.twitter.as_deref() == Some("LoaderIcon") {
                                metadata.twitter = None;
                            }
                            if metadata.telegram.as_deref() == Some("LoaderIcon") {
                                metadata.telegram = None;
                            }
                            Some(metadata)
                        }
                        Err(e) => {
                            warn!("Failed to parse metadata JSON from {}: {}", uri, e);
                            None
                        }
                    }
                } else {
                    warn!("HTTP request to {} failed with status: {}", uri, response.status());
                    None
                }
            }
            Err(e) => {
                warn!("Failed to fetch metadata from {}: {}", uri, e);
                None
            }
        }
    }

    async fn handle_migration_for_coin(&mut self, event: &MeteoraEvent) -> Result<()> {
        if let MeteoraEvent::MigrationDammV2 { virtual_pool, .. } = event {
            match self.store.get_launchpad_coin_by_pool(virtual_pool) {
                Ok(Some(coin)) => {
                    self.store
                        .mark_coin_complete(&coin.mint)
                        .map_err(|e| anyhow::anyhow!("Failed to mark coin as complete: {}", e))?;

                    info!("Marked coin {} as complete (migrated)", coin.mint);
                }
                Ok(None) => {
                    info!(
                        "No launchpad coin found for pool {}, skipping migration",
                        virtual_pool
                    );
                }
                Err(e) => {
                    error!("Error finding coin for pool {}: {}", virtual_pool, e);
                }
            }
        }
        Ok(())
    }

    async fn handle_swap_for_coin(&mut self, swap: &MeteoraEvent) -> Result<()> {
        if let MeteoraEvent::Swap {
            pool_id,
            user,
            amount_in,
            minimum_amount_out,
            ..
        } = swap
        {
            if let Ok(Some(coin)) = self.store.get_launchpad_coin_by_pool(pool_id) {
                self.update_holder_balance(&coin.mint, user, *minimum_amount_out, *amount_in)
                    .await?;

                info!(
                    "Swap detected for coin {}: {} lamports -> {} tokens by user {}",
                    coin.mint, amount_in, minimum_amount_out, user
                );
            }
        }
        Ok(())
    }

    async fn handle_damm_swap_for_coin(&mut self, swap: &MeteoraEvent) -> Result<()> {
        if let MeteoraEvent::DammSwap {
            pool_id,
            user,
            amount_in,
            minimum_amount_out,
            ..
        } = swap
        {
            if let Ok(Some(coin)) = self.store.get_launchpad_coin_by_pool(pool_id) {
                self.update_holder_balance(&coin.mint, user, *minimum_amount_out, *amount_in)
                    .await?;

                info!(
                    "DAMM swap detected for coin {}: {} lamports -> {} tokens by user {}",
                    coin.mint, amount_in, minimum_amount_out, user
                );
            }
        }
        Ok(())
    }

    async fn update_holder_balance(
        &mut self,
        mint: &str,
        wallet_address: &str,
        token_amount: u64,
        sol_amount: u64,
    ) -> Result<()> {
        let token_amount_decimal = Decimal::from(token_amount) / Decimal::from(1_000_000_000i64);
        let sol_amount_decimal = Decimal::from(sol_amount) / Decimal::from(1_000_000_000i64); // Convert lamports to SOL

        match self.store.get_holder(mint, wallet_address) {
            Ok(Some(holder)) => {
                let new_amount = holder.amount + token_amount_decimal;
                let new_sol_balance = holder.sol_balance + sol_amount_decimal;

                let update_data = store::UpdateHolder {
                    amount: Some(new_amount),
                    sol_balance: Some(new_sol_balance),
                    updated_at: Some(Utc::now()),
                };

                if let Err(e) = self.store.update_holder(mint, wallet_address, update_data) {
                    tracing::error!("Failed to update holder balance: {}", e);
                }
            }
            Ok(None) => {
                let new_holder = store::NewHolder {
                    token_mint: mint.to_string(),
                    holder_address: wallet_address.to_string(),
                    amount: token_amount_decimal,
                    sol_balance: sol_amount_decimal,
                };

                if let Err(e) = self.store.upsert_holder(new_holder) {
                    tracing::error!("Failed to create holder: {}", e);
                }
            }
            Err(e) => {
                tracing::error!("Failed to check holder existence: {}", e);
            }
        }

        Ok(())
    }
}
