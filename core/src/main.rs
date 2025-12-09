use std::str::FromStr;

use clap::Parser;
use tracing::info;
use yellowstone_vixen::{
    self as vixen, Pipeline,
    filter_pipeline::FilterPipeline,
    vixen_core::{Prefilter, Pubkey},
};
use yellowstone_vixen_yellowstone_grpc_source::YellowstoneGrpcSource;

use crate::{logger::Logger, types::Opts};

mod logger;
mod redis;
mod types;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().init();

    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("Failed to install default provider");

    info!("DBC launchpad indexer started");

    let _redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let _stream_key =
        std::env::var("REDIS_STREAM_KEY").unwrap_or_else(|_| "dbc:events".to_string());

    let Opts { config } = Opts::parse();
    let config_content = std::fs::read_to_string(config).expect("Error reading config file");
    let config = toml::from_str(&config_content).expect("Error parsing config");

    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let stream_key = std::env::var("REDIS_STREAM_KEY").unwrap_or_else(|_| "dbc:events".to_string());

    let logger =
        Logger::new(&redis_url, stream_key).expect("Failed to create logger with Redis client");

    // Sync base_mints from Redis on startup
    if let Err(e) = tokio::runtime::Runtime::new().unwrap().block_on(logger.sync_base_mints_from_redis()) {
        tracing::warn!("Failed to sync base_mints from Redis on startup: {}", e);
    }

    // Start periodic sync to keep base_mints updated
    tokio::runtime::Runtime::new().unwrap().block_on(logger.start_periodic_sync());

    vixen::Runtime::<YellowstoneGrpcSource>::builder()
        .account(Pipeline::new(
            yellowstone_vixen_meteora_dbc_parser::accounts_parser::AccountParser,
            [logger.clone()],
        ))
        .account(Pipeline::new(
            yellowstone_vixen_meteora_amm_parser::accounts_parser::AccountParser,
            [logger.clone()],
        ))
        .instruction(FilterPipeline::new(
            yellowstone_vixen_meteora_dbc_parser::instructions_parser::InstructionParser,
            [logger.clone()],
            Prefilter::builder().transaction_accounts_include([Pubkey::from_str(
                "CUdxMBkGwYVJHmxBHpJcv2PLoYEULcVKFQGbiS8fahew",
            )
            .unwrap()]),
        ))
        .instruction(FilterPipeline::new(
            yellowstone_vixen_meteora_amm_parser::instructions_parser::InstructionParser,
            [logger.clone()],
            Prefilter::builder().transaction_accounts_include(
                logger.get_base_mints_for_filter()
            ),
        ))
        .build(config)
        .run();

    Ok(())
}
