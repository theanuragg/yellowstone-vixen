use poem::{
    Result as PoemResult, handler,
    http::StatusCode,
    web::Json,
};
use redis::{Client, Commands};
use serde::{Deserialize, Serialize};
use std::env;

#[derive(Serialize, Deserialize)]
pub struct TrackMintRequest {
    pub base_mint: String,
}

#[derive(Serialize, Deserialize)]
pub struct TrackMintResponse {
    pub success: bool,
    pub message: String,
}

#[derive(Serialize, Deserialize)]
pub struct UntrackMintRequest {
    pub base_mint: String,
}

#[derive(Serialize, Deserialize)]
pub struct UntrackMintResponse {
    pub success: bool,
    pub message: String,
}

#[derive(Serialize, Deserialize)]
pub struct TrackedMintsResponse {
    pub success: bool,
    pub mints: Vec<String>,
}

#[handler]
pub async fn track_mint(
    Json(request): Json<TrackMintRequest>,
) -> PoemResult<Json<TrackMintResponse>> {
    let redis_url = env::var("REDIS_URL")
        .map_err(|_| poem::Error::from_string("REDIS_URL not set", StatusCode::INTERNAL_SERVER_ERROR))?;
    
    let base_mints_redis_key = env::var("BASE_MINTS_REDIS_KEY")
        .unwrap_or_else(|_| "dbc:base_mints".to_string());

    let client = Client::open(redis_url)
        .map_err(|e| poem::Error::from_string(format!("Redis connection failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;
    
    let mut connection = client.get_connection()
        .map_err(|e| poem::Error::from_string(format!("Redis connection failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;

    let result: Result<i32, redis::RedisError> = connection.sadd(&base_mints_redis_key, &request.base_mint);
    
    match result {
        Ok(count) => {
            if count > 0 {
                tracing::info!("Added new base_mint to tracking: {}", request.base_mint);
                Ok(Json(TrackMintResponse {
                    success: true,
                    message: format!("Successfully added base_mint {} to tracking", request.base_mint),
                }))
            } else {
                tracing::info!("Base_mint already being tracked: {}", request.base_mint);
                Ok(Json(TrackMintResponse {
                    success: true,
                    message: format!("Base_mint {} is already being tracked", request.base_mint),
                }))
            }
        }
        Err(e) => {
            tracing::error!("Failed to add base_mint to Redis: {}", e);
            Err(poem::Error::from_string(
                format!("Failed to track base_mint: {}", e),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}

#[handler]
pub async fn untrack_mint(
    Json(request): Json<UntrackMintRequest>,
) -> PoemResult<Json<UntrackMintResponse>> {
    let redis_url = env::var("REDIS_URL")
        .map_err(|_| poem::Error::from_string("REDIS_URL not set", StatusCode::INTERNAL_SERVER_ERROR))?;
    
    let base_mints_redis_key = env::var("BASE_MINTS_REDIS_KEY")
        .unwrap_or_else(|_| "dbc:base_mints".to_string());

    let client = Client::open(redis_url)
        .map_err(|e| poem::Error::from_string(format!("Redis connection failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;
    
    let mut connection = client.get_connection()
        .map_err(|e| poem::Error::from_string(format!("Redis connection failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;

    // Remove the base_mint from the Redis set
    let result: Result<i32, redis::RedisError> = connection.srem(&base_mints_redis_key, &request.base_mint);
    
    match result {
        Ok(count) => {
            if count > 0 {
                tracing::info!("Removed base_mint from tracking: {}", request.base_mint);
                Ok(Json(UntrackMintResponse {
                    success: true,
                    message: format!("Successfully removed base_mint {} from tracking", request.base_mint),
                }))
            } else {
                tracing::info!("Base_mint was not being tracked: {}", request.base_mint);
                Ok(Json(UntrackMintResponse {
                    success: true,
                    message: format!("Base_mint {} was not being tracked", request.base_mint),
                }))
            }
        }
        Err(e) => {
            tracing::error!("Failed to remove base_mint from Redis: {}", e);
            Err(poem::Error::from_string(
                format!("Failed to untrack base_mint: {}", e),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}

#[handler]
pub async fn get_tracked_mints() -> PoemResult<Json<TrackedMintsResponse>> {
    let redis_url = env::var("REDIS_URL")
        .map_err(|_| poem::Error::from_string("REDIS_URL not set", StatusCode::INTERNAL_SERVER_ERROR))?;
    
    let base_mints_redis_key = env::var("BASE_MINTS_REDIS_KEY")
        .unwrap_or_else(|_| "dbc:base_mints".to_string());

    let client = Client::open(redis_url)
        .map_err(|e| poem::Error::from_string(format!("Redis connection failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;
    
    let mut connection = client.get_connection()
        .map_err(|e| poem::Error::from_string(format!("Redis connection failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;

    // Get all base_mints from the Redis set
    let result: Result<Vec<String>, redis::RedisError> = connection.smembers(&base_mints_redis_key);
    
    match result {
        Ok(mints) => {
            tracing::info!("Retrieved {} tracked base_mints", mints.len());
            Ok(Json(TrackedMintsResponse {
                success: true,
                mints,
            }))
        }
        Err(e) => {
            tracing::error!("Failed to get tracked base_mints from Redis: {}", e);
            Err(poem::Error::from_string(
                format!("Failed to get tracked base_mints: {}", e),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}
