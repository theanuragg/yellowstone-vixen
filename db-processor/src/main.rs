use anyhow::{Ok, Result};
use tracing::info;

use crate::subscriber::RedisStreamSubscriber;

mod subscriber;
mod types;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    info!("Connecting to Redis at: {}", redis_url);

    let client = redis::Client::open(redis_url)?;
    let mut subscriber = RedisStreamSubscriber::new(client).await?;

    info!("DB-processor initialized successfully");

    subscriber.run().await?;

    Ok(())
}
