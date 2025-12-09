use std::{
    fmt::Debug,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
    collections::HashSet,
};

use crate::{redis::RedisClient, types::MeteoraEvent};
use tracing::{error, info};
use yellowstone_vixen::{self as vixen};
use yellowstone_vixen::vixen_core::Pubkey;
use tokio::sync::RwLock;
use std::str::FromStr;

#[derive(Debug, Clone)]
pub struct Logger {
    redis_client: Arc<RedisClient>,
    pool_created_stream: String,
    swap_stream: String,
    damm_swap_stream: String,
    metadata_created_stream: String,
    migration_stream: String,
    base_mints: Arc<RwLock<HashSet<String>>>,
    base_mints_redis_key: String,
}

impl Debug for RedisClient {
    fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Ok(())
    }
}

impl<V: std::fmt::Debug + Sync> vixen::Handler<V> for Logger {
    async fn handle(&self, value: &V) -> vixen::HandlerResult<()> {
        let debug_str = format!("{:#?}", value);

        if debug_str.contains("Swap(") || debug_str.contains("DammV2") || debug_str.contains("swap") {
            info!("Potential swap debug output:\n{}", debug_str);
        }

        if let Some(event) = self.parse_debug_to_event(&debug_str) {
            info!("Matched event:\n{:#?}", event);
            
            self.track_base_mint(&event).await;
            
            match serde_json::to_string(&event) {
                Ok(json_str) => {
                    let timestamp = Self::get_timestamp();
                
                    let (stream_key, event_type) = match &event {
                        MeteoraEvent::PoolCreated { .. } => (&self.pool_created_stream, "pool_created"),
                        MeteoraEvent::Swap { .. } => (&self.swap_stream, "swap"),
                        MeteoraEvent::DammSwap { .. } => (&self.damm_swap_stream, "damm_swap"),
                        MeteoraEvent::MetadataCreated { .. } => (&self.metadata_created_stream, "metadata_created"),
                        MeteoraEvent::MigrationMetadataCreated { .. } => (&self.migration_stream, "migration_metadata_created"),
                        MeteoraEvent::LockerCreated { .. } => (&self.migration_stream, "locker_created"),
                        MeteoraEvent::MigrationDammV2 { .. } => (&self.migration_stream, "migration_damm_v2"),
                    };

                    let result: Result<String, redis::RedisError> = redis::cmd("XADD")
                        .arg(stream_key)
                        .arg("*")
                        .arg("timestamp")
                        .arg(timestamp)
                        .arg("event_type")
                        .arg(event_type)
                        .arg("data")
                        .arg(&json_str)
                        .query(&mut *self.redis_client.connection.lock().await);

                    match result {
                        Ok(_) => info!(
                            "Event sent to Redis stream '{}':\n{:#?}",
                            stream_key,
                            match &event {
                                MeteoraEvent::Swap {
                                    pool_id, amount_in, ..
                                } => format!("SWAP: {} lamports in pool {}", amount_in, pool_id),
                                MeteoraEvent::DammSwap {
                                    pool_id, amount_in, user, ..
                                } => format!("DAMM_SWAP: {} lamports in pool {} by {}", amount_in, pool_id, user),
                                MeteoraEvent::PoolCreated { pool_id, .. } =>
                                    format!("POOL_CREATED: {}", pool_id),
                                MeteoraEvent::MetadataCreated { virtual_pool, .. } =>
                                    format!("METADATA_CREATED: {}", virtual_pool),
                                MeteoraEvent::MigrationMetadataCreated { virtual_pool, .. } =>
                                    format!("MIGRATION_METADATA_CREATED: {}", virtual_pool),
                                MeteoraEvent::LockerCreated { virtual_pool, .. } =>
                                    format!("LOCKER_CREATED: {}", virtual_pool),
                                MeteoraEvent::MigrationDammV2 {
                                    virtual_pool, pool, ..
                                } => format!("MIGRATION_DAMM_V2: {} -> {}", virtual_pool, pool),
                            }
                        ),
                        Err(e) => error!("Failed to send to Redis stream '{}':\n{:#?}", stream_key, e),
                    }
                }
                Err(e) => error!("Failed to serialize event:\n{:#?}", e),
            }
        }
        Ok(())
    }
}

impl Logger {
    pub fn new(redis_url: &str, _stream_key: String) -> Result<Self, Box<dyn std::error::Error>> {
        let redis_client = Arc::new(RedisClient::new(redis_url)?);
        
        let pool_created_stream = std::env::var("POOL_CREATED_STREAM").unwrap_or_else(|_| "dbc:pool_created".to_string());
        let swap_stream = std::env::var("SWAP_STREAM").unwrap_or_else(|_| "dbc:swap".to_string());
        let damm_swap_stream = std::env::var("DAMM_SWAP_STREAM").unwrap_or_else(|_| "damm:swap".to_string());
        let metadata_created_stream = std::env::var("METADATA_CREATED_STREAM").unwrap_or_else(|_| "dbc:metadata_created".to_string());
        let migration_stream = std::env::var("MIGRATION_STREAM").unwrap_or_else(|_| "dbc:migration".to_string());
        let base_mints_redis_key = std::env::var("BASE_MINTS_REDIS_KEY").unwrap_or_else(|_| "dbc:base_mints".to_string());
        
        let logger = Self {
            redis_client: redis_client.clone(),
            pool_created_stream,
            swap_stream,
            damm_swap_stream,
            metadata_created_stream,
            migration_stream,
            base_mints: Arc::new(RwLock::new(HashSet::new())),
            base_mints_redis_key,
        };
        
        Ok(logger)
    }

    fn get_timestamp() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }

    fn parse_debug_to_event(&self, debug_str: &str) -> Option<MeteoraEvent> {
        if debug_str.contains("Swap(") {
            if let Some(event) = self.extract_swap(debug_str) {
                return Some(event);
            }
        }

        if debug_str.contains("DammV2") && (debug_str.contains("Swap") || debug_str.contains("swap")) {
            if let Some(event) = self.extract_damm_v2_swap(debug_str) {
                return Some(event);
            }
        }

        if debug_str.contains("InitializeVirtualPoolWithSplToken") {
            if let Some(event) = self.extract_pool_creation(debug_str) {
                return Some(event);
            }
        }

        if debug_str.contains("MigrationDammV2(") {
            if let Some(event) = self.extract_migration_damm_v2(debug_str) {
                return Some(event);
            }
        }

        if debug_str.contains("MigrationDammV2CreateMetadata(") {
            if let Some(event) = self.extract_migration_metadata_created(debug_str) {
                return Some(event);
            }
        }

        if debug_str.contains("CreateLocker(") {
            if let Some(event) = self.extract_locker_created(debug_str) {
                return Some(event);
            }
        }

        if debug_str.contains("MeteoraDammV2Metadata(") {
            if let Some(event) = self.extract_metadata_created(debug_str) {
                return Some(event);
            }
        }

        None
    }

    fn extract_pool_creation(&self, debug_str: &str) -> Option<MeteoraEvent> {
        if !debug_str.contains("InitializeVirtualPoolWithSplToken(") {
            return None;
        }

        let timestamp = Self::get_timestamp();

        let _config = self.extract_field(debug_str, "config:")?;
        let creator = self.extract_field(debug_str, "creator:")?;
        let base_mint = self.extract_field(debug_str, "base_mint:")?;
        let quote_mint = self.extract_field(debug_str, "quote_mint:")?;
        let pool = self.extract_field(debug_str, "pool:")?;
        let base_vault = self.extract_field(debug_str, "base_vault:")?;
        let quote_vault = self.extract_field(debug_str, "quote_vault:")?;

        let name = self.extract_field(debug_str, "name:")?;
        let symbol = self.extract_field(debug_str, "symbol:")?;
        let uri = self.extract_field(debug_str, "uri:")?;


        let name = name.trim_matches('"').to_string();
        let symbol = symbol.trim_matches('"').to_string();
        let uri = uri.trim_matches('"').to_string();

        Some(MeteoraEvent::PoolCreated {
            timestamp,
            pool_id: pool,
            creator,
            base_mint,
            quote_mint,
            name,
            symbol,
            uri,
            base_vault,
            quote_vault,
        })
    }

    fn extract_swap(&self, debug_str: &str) -> Option<MeteoraEvent> {
        if !debug_str.contains("Swap(") {
            return None;
        }

        let timestamp = Self::get_timestamp();

        let pool = self.extract_field(debug_str, "pool:")?;
        let payer = self.extract_field(debug_str, "payer:")?;
        let input_token_account = self.extract_field(debug_str, "input_token_account:")?;
        let output_token_account = self.extract_field(debug_str, "output_token_account:")?;
        
        let base_mint = self.extract_field(debug_str, "base_mint:")
            .or_else(|| self.extract_field(debug_str, "token_a_mint:"))?;
        let quote_mint = self.extract_field(debug_str, "quote_mint:")
            .or_else(|| self.extract_field(debug_str, "token_b_mint:"))
            .unwrap_or_else(|| "So11111111111111111111111111111111111111112".to_string());

        let amount_in = self.extract_number_field(debug_str, "amount_in:")?;
        let minimum_amount_out = self.extract_number_field(debug_str, "minimum_amount_out:")?;

        let is_damm_v2 = debug_str.contains("cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG") || 
                        debug_str.contains("3rmHSu74h1ZcmAisVcWerTCiRDQbUrBKmcwptYGjHfet");

        if is_damm_v2 {
            Some(MeteoraEvent::DammSwap {
                timestamp,
                pool_id: base_mint.clone(),
                user: payer,
                amount_in,
                minimum_amount_out,
                input_token_account,
                output_token_account,
                base_mint,
                quote_mint,
                pool,
            })
        } else {
            Some(MeteoraEvent::Swap {
                timestamp,
                pool_id: base_mint.clone(),
                user: payer,
                amount_in,
                minimum_amount_out,
                input_token_account,
                output_token_account,
                base_mint,
                quote_mint,
                pool,
            })
        }
    }

    fn extract_damm_v2_swap(&self, debug_str: &str) -> Option<MeteoraEvent> {
        if !debug_str.contains("DammV2") || !(debug_str.contains("Swap") || debug_str.contains("swap")) {
            return None;
        }

        info!("Attempting to extract DAMM v2 swap from debug string");
        
        self.log_available_fields(debug_str);

        let timestamp = Self::get_timestamp();

        let pool = self.extract_field(debug_str, "pool:")
            .or_else(|| self.extract_field(debug_str, "pool_id:"))?;
        
        let user = self.extract_field(debug_str, "user:")
            .or_else(|| self.extract_field(debug_str, "payer:")
            .or_else(|| self.extract_field(debug_str, "trader:")))?;
        
        let input_token_account = self.extract_field(debug_str, "input_token_account:")
            .or_else(|| self.extract_field(debug_str, "source_token_account:"))
            .unwrap_or_else(|| "UNKNOWN".to_string());
        
        let output_token_account = self.extract_field(debug_str, "output_token_account:")
            .or_else(|| self.extract_field(debug_str, "destination_token_account:"))
            .unwrap_or_else(|| "UNKNOWN".to_string());
        
        let base_mint = self.extract_field(debug_str, "base_mint:")
            .or_else(|| self.extract_field(debug_str, "token_mint:"))?;
        
        let quote_mint = self.extract_field(debug_str, "quote_mint:")
            .unwrap_or_else(|| "So11111111111111111111111111111111111111112".to_string());

        let amount_in = self.extract_number_field(debug_str, "amount_in:")
            .or_else(|| self.extract_number_field(debug_str, "input_amount:")
            .or_else(|| self.extract_number_field(debug_str, "amount:")))?;
        
        let minimum_amount_out = self.extract_number_field(debug_str, "minimum_amount_out:")
            .or_else(|| self.extract_number_field(debug_str, "output_amount:")
            .or_else(|| self.extract_number_field(debug_str, "min_amount_out:")))
            .unwrap_or(0);

        info!("Extracted DAMM v2 swap fields: pool={}, user={}, base_mint={}, amount_in={}, minimum_amount_out={}", 
              pool, user, base_mint, amount_in, minimum_amount_out);

        if pool.is_empty() || user.is_empty() || base_mint.is_empty() || amount_in == 0 {
            error!("Missing essential fields for DAMM v2 swap: pool={}, user={}, base_mint={}, amount_in={}", 
                   pool, user, base_mint, amount_in);
            return None;
        }

        Some(MeteoraEvent::DammSwap {
            timestamp,
            pool_id: base_mint.clone(),
            user,
            amount_in,
            minimum_amount_out,
            input_token_account,
            output_token_account,
            base_mint,
            quote_mint,
            pool,
        })
    }

    fn log_available_fields(&self, debug_str: &str) {
        let fields_to_check = [
            "pool:", "pool_id:", "user:", "payer:", "trader:",
            "input_token_account:", "source_token_account:",
            "output_token_account:", "destination_token_account:",
            "base_mint:", "token_mint:", "quote_mint:", 
            "amount_in:", "input_amount:", "amount:",
            "minimum_amount_out:", "output_amount:", "min_amount_out:"
        ];
        
        info!("Checking for available fields in DAMM v2 swap:");
        for field in &fields_to_check {
            if let Some(value) = self.extract_field(debug_str, field) {
                info!("  {} = {}", field, value);
            }
        }
    }

    fn extract_field(&self, debug_str: &str, field_name: &str) -> Option<String> {
        if let Some(start) = debug_str.find(field_name) {
            let after_field = &debug_str[start + field_name.len()..];
            let trimmed = after_field.trim_start();

            let value_end = trimmed
                .find(',')
                .or_else(|| trimmed.find('\n'))
                .unwrap_or(trimmed.len());

            if value_end > 0 {
                return Some(trimmed[..value_end].trim().to_string());
            }
        }
        None
    }

    fn extract_number_field(&self, debug_str: &str, field_name: &str) -> Option<u64> {
        self.extract_field(debug_str, field_name)?
            .parse::<u64>()
            .ok()
    }

    fn extract_metadata_created(&self, debug_str: &str) -> Option<MeteoraEvent> {
        if !debug_str.contains("MeteoraDammV2Metadata(") {
            return None;
        }

        let timestamp = Self::get_timestamp();
        let virtual_pool = self.extract_field(debug_str, "virtual_pool:")?;
        let pool_creator = self.extract_field(debug_str, "pool_creator:")?;
        let partner = self.extract_field(debug_str, "partner:")?;

        Some(MeteoraEvent::MetadataCreated {
            timestamp,
            virtual_pool,
            pool_creator,
            partner,
        })
    }

    fn extract_migration_metadata_created(&self, debug_str: &str) -> Option<MeteoraEvent> {
        if !debug_str.contains("MigrationDammV2CreateMetadata(") {
            return None;
        }

        let timestamp = Self::get_timestamp();
        let virtual_pool = self.extract_field(debug_str, "virtual_pool:")?;
        let config = self.extract_field(debug_str, "config:")?;
        let migration_metadata = self.extract_field(debug_str, "migration_metadata:")?;
        let payer = self.extract_field(debug_str, "payer:")?;

        Some(MeteoraEvent::MigrationMetadataCreated {
            timestamp,
            virtual_pool,
            config,
            migration_metadata,
            payer,
        })
    }

    fn extract_locker_created(&self, debug_str: &str) -> Option<MeteoraEvent> {
        if !debug_str.contains("CreateLocker(") {
            return None;
        }

        let timestamp = Self::get_timestamp();
        let virtual_pool = self.extract_field(debug_str, "virtual_pool:")?;
        let config = self.extract_field(debug_str, "config:")?;
        let base_mint = self.extract_field(debug_str, "base_mint:")?;
        let creator = self.extract_field(debug_str, "creator:")?;
        let escrow = self.extract_field(debug_str, "escrow:")?;
        let escrow_token = self.extract_field(debug_str, "escrow_token:")?;

        Some(MeteoraEvent::LockerCreated {
            timestamp,
            virtual_pool,
            config,
            base_mint,
            creator,
            escrow,
            escrow_token,
        })
    }

    fn extract_migration_damm_v2(&self, debug_str: &str) -> Option<MeteoraEvent> {
        if !debug_str.contains("MigrationDammV2(") {
            return None;
        }

        let timestamp = Self::get_timestamp();
        let virtual_pool = self.extract_field(debug_str, "virtual_pool:")?;
        let config = self.extract_field(debug_str, "config:")?;
        let pool = self.extract_field(debug_str, "pool:")?;
        let base_mint = self.extract_field(debug_str, "base_mint:")?;
        let quote_mint = self.extract_field(debug_str, "quote_mint:")?;
        let payer = self.extract_field(debug_str, "payer:")?;
        let first_position_nft_mint = self.extract_field(debug_str, "first_position_nft_mint:")?;

        let second_position_nft_mint = if debug_str.contains("second_position_nft_mint: Some(") {
            if let Some(start) = debug_str.find("second_position_nft_mint: Some(") {
                let after_some = &debug_str[start + "second_position_nft_mint: Some(".len()..];
                if let Some(end) = after_some.find(")") {
                    Some(after_some[..end].trim().to_string())
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        Some(MeteoraEvent::MigrationDammV2 {
            timestamp,
            virtual_pool,
            config,
            pool,
            base_mint,
            quote_mint,
            payer,
            first_position_nft_mint,
            second_position_nft_mint,
        })
    }

    async fn track_base_mint(&self, event: &MeteoraEvent) {
        let base_mint = match event {
            MeteoraEvent::PoolCreated { base_mint, .. } => Some(base_mint),
            MeteoraEvent::Swap { base_mint, .. } => Some(base_mint),
            MeteoraEvent::DammSwap { base_mint, .. } => Some(base_mint),
            MeteoraEvent::LockerCreated { base_mint, .. } => Some(base_mint),
            MeteoraEvent::MigrationDammV2 { base_mint, .. } => Some(base_mint),
            _ => None,
        };

        if let Some(base_mint) = base_mint {
            let mut base_mints = self.base_mints.write().await;
            if base_mints.insert(base_mint.clone()) {
                info!("New base_mint tracked: {}", base_mint);
                
                if let Err(e) = self.save_base_mint_to_redis(base_mint).await {
                    error!("Failed to save base_mint to Redis: {}", e);
                }
            }
        }
    }

    async fn save_base_mint_to_redis(&self, base_mint: &str) -> Result<(), Box<dyn std::error::Error>> {
        let result: Result<String, redis::RedisError> = redis::cmd("SADD")
            .arg(&self.base_mints_redis_key)
            .arg(base_mint)
            .query(&mut *self.redis_client.connection.lock().await);

        match result {
            Ok(_) => {
                info!("Base_mint {} saved to Redis", base_mint);
                Ok(())
            }
            Err(e) => {
                error!("Failed to save base_mint {} to Redis: {}", base_mint, e);
                Err(Box::new(e))
            }
        }
    }

    pub async fn sync_base_mints_from_redis(&self) -> Result<(), Box<dyn std::error::Error>> {
        let result: Result<Vec<String>, redis::RedisError> = redis::cmd("SMEMBERS")
            .arg(&self.base_mints_redis_key)
            .query(&mut *self.redis_client.connection.lock().await);

        match result {
            Ok(redis_mints) => {
                let mut base_mints = self.base_mints.write().await;
                for mint in redis_mints {
                    if base_mints.insert(mint.clone()) {
                        info!("Synced base_mint from Redis: {}", mint);
                    }
                }
                Ok(())
            }
            Err(e) => {
                error!("Failed to sync base_mints from Redis: {}", e);
                Err(Box::new(e))
            }
        }
    }

    pub async fn start_periodic_sync(&self) {
        let logger = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30));
            loop {
                interval.tick().await;
                if let Err(e) = logger.sync_base_mints_from_redis().await {
                    error!("Failed to sync base_mints from Redis: {}", e);
                }
            }
        });
    }

    pub fn get_base_mints_for_filter(&self) -> Vec<Pubkey> {
        let mut pubkeys = Vec::new();
        
        let base_mints = self.base_mints.blocking_read();
        for base_mint in base_mints.iter() {
            if let Ok(pubkey) = Pubkey::from_str(base_mint) {
                pubkeys.push(pubkey);
            }
        }
        
        pubkeys
    }
}
