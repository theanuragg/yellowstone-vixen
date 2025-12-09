use poem::{
    Result as PoemResult, handler,
    http::StatusCode,
    web::{Path, Query},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use std::env;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Trade {
    pub trader_address: String,
    pub time: i64,
    pub pool_address: String,
    pub amount_in: String,
    pub amount_out: String,
    pub base_mint: String,
    pub quote_mint: String,
    #[serde(rename = "type")]
    pub trade_type: String,
}

#[derive(Deserialize)]
pub struct TradesQuery {
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
}

#[handler]
pub async fn get_recent_trades(
    Path(mint): Path<String>,
    Query(params): Query<TradesQuery>,
) -> PoemResult<poem::web::Json<Vec<Trade>>> {
    let limit = params.limit.unwrap_or(100).min(1000); // Cap at 1000
    let offset = params.offset.unwrap_or(0);
    
    let database_url = env::var("DATABASE_URL")
        .map_err(|_| poem::Error::from_string("DATABASE_URL not set", StatusCode::INTERNAL_SERVER_ERROR))?;
    
    let pool = PgPool::connect(&database_url)
        .await
        .map_err(|e| poem::Error::from_string(format!("Database connection failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;

    // Build the base query
    let mut sql = r#"
        SELECT trader_address, time, pool_address, amount_in, amount_out, base_mint, quote_mint, trade_type
        FROM public.trades
        WHERE base_mint = $1
    "#.to_string();
    
    let mut param_count = 1;

    // Add time filters if provided
    if params.start_time.is_some() {
        param_count += 1;
        sql.push_str(&format!(" AND time >= to_timestamp(${})", param_count));
    }

    if params.end_time.is_some() {
        param_count += 1;
        sql.push_str(&format!(" AND time <= to_timestamp(${})", param_count));
    }

    // Add ordering and pagination
    param_count += 1;
    let limit_param = param_count;
    param_count += 1;
    let offset_param = param_count;
    sql.push_str(&format!(" ORDER BY time DESC LIMIT ${} OFFSET ${}", limit_param, offset_param));
    
    tracing::info!("Query params - mint: {}, limit: {}, offset: {}", mint, limit, offset);

    let mut query = sqlx::query(&sql).bind(&mint);

    if let Some(start_time) = &params.start_time {
        let start_timestamp = start_time.parse::<i64>().map_err(|e| {
            tracing::error!("Failed to parse start_time '{}': {}", start_time, e);
            poem::Error::from_string("Invalid start_time format", StatusCode::BAD_REQUEST)
        })?;
        
        // Convert to seconds if they're in milliseconds
        let start_seconds = if start_timestamp > 1_000_000_000_000 {
            start_timestamp / 1000
        } else {
            start_timestamp
        };
        query = query.bind(start_seconds);
    }

    if let Some(end_time) = &params.end_time {
        let end_timestamp = end_time.parse::<i64>().map_err(|e| {
            tracing::error!("Failed to parse end_time '{}': {}", end_time, e);
            poem::Error::from_string("Invalid end_time format", StatusCode::BAD_REQUEST)
        })?;
        
        // Convert to seconds if they're in milliseconds
        let end_seconds = if end_timestamp > 1_000_000_000_000 {
            end_timestamp / 1000
        } else {
            end_timestamp
        };
        query = query.bind(end_seconds);
    }

    query = query.bind(limit as i64).bind(offset as i64);

    let rows = query.fetch_all(&pool).await;

    match rows {
        Ok(results) => {
            tracing::info!("Query returned {} trades", results.len());
            
            let trades: Result<Vec<Trade>, _> = results
                .into_iter()
                .map(|row| -> Result<Trade, Box<dyn std::error::Error + Send + Sync>> {
                    Ok(Trade {
                        trader_address: row.try_get::<String, _>("trader_address")?,
                        time: row.try_get::<chrono::DateTime<chrono::Utc>, _>("time")?
                            .timestamp_millis(),
                        pool_address: row.try_get::<String, _>("pool_address")?,
                        amount_in: row.try_get::<i64, _>("amount_in")?.to_string(),
                        amount_out: row.try_get::<i64, _>("amount_out")?.to_string(),
                        base_mint: row.try_get::<String, _>("base_mint")?,
                        quote_mint: row.try_get::<String, _>("quote_mint")?,
                        trade_type: row.try_get::<String, _>("trade_type")?,
                    })
                })
                .collect();

            match trades {
                Ok(trades) => {
                    tracing::info!("Successfully converted {} trades", trades.len());
                    Ok(poem::web::Json(trades))
                }
                Err(e) => {
                    tracing::error!("Error converting row data: {}", e);
                    Err(poem::Error::from_string(
                        format!("Error processing query results: {}", e),
                        StatusCode::INTERNAL_SERVER_ERROR,
                    ))
                }
            }
        }
        Err(e) => {
            tracing::error!("DB error fetching trades: {:?}", e);
            Err(poem::Error::from_string(
                format!("Database query failed: {}", e),
                StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}

#[handler]
pub async fn get_trade_by_id(
    Path(id): Path<i32>,
) -> PoemResult<poem::web::Json<Option<Trade>>> {
    let database_url = env::var("DATABASE_URL")
        .map_err(|_| poem::Error::from_string("DATABASE_URL not set", StatusCode::INTERNAL_SERVER_ERROR))?;
    
    let pool = PgPool::connect(&database_url)
        .await
        .map_err(|e| poem::Error::from_string(format!("Database connection failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;

    let sql = r#"
        SELECT trader_address, time, pool_address, amount_in, amount_out, base_mint, quote_mint, trade_type
        FROM public.trades
        WHERE id = $1
    "#;

    let row = sqlx::query(sql)
        .bind(id)
        .fetch_optional(&pool)
        .await
        .map_err(|e| poem::Error::from_string(format!("Database query failed: {}", e), StatusCode::INTERNAL_SERVER_ERROR))?;

    match row {
        Some(row) => {
            let trade = Trade {
                trader_address: row.try_get::<String, _>("trader_address").map_err(|e| {
                    poem::Error::from_string(format!("Error processing query results: {}", e), StatusCode::INTERNAL_SERVER_ERROR)
                })?,
                time: row.try_get::<chrono::DateTime<chrono::Utc>, _>("time")
                    .map_err(|e| {
                        poem::Error::from_string(format!("Error processing query results: {}", e), StatusCode::INTERNAL_SERVER_ERROR)
                    })?
                    .timestamp_millis(),
                pool_address: row.try_get::<String, _>("pool_address").map_err(|e| {
                    poem::Error::from_string(format!("Error processing query results: {}", e), StatusCode::INTERNAL_SERVER_ERROR)
                })?,
                amount_in: row.try_get::<i64, _>("amount_in").map_err(|e| {
                    poem::Error::from_string(format!("Error processing query results: {}", e), StatusCode::INTERNAL_SERVER_ERROR)
                })?.to_string(),
                amount_out: row.try_get::<i64, _>("amount_out").map_err(|e| {
                    poem::Error::from_string(format!("Error processing query results: {}", e), StatusCode::INTERNAL_SERVER_ERROR)
                })?.to_string(),
                base_mint: row.try_get::<String, _>("base_mint").map_err(|e| {
                    poem::Error::from_string(format!("Error processing query results: {}", e), StatusCode::INTERNAL_SERVER_ERROR)
                })?,
                quote_mint: row.try_get::<String, _>("quote_mint").map_err(|e| {
                    poem::Error::from_string(format!("Error processing query results: {}", e), StatusCode::INTERNAL_SERVER_ERROR)
                })?,
                trade_type: row.try_get::<String, _>("trade_type").map_err(|e| {
                    poem::Error::from_string(format!("Error processing query results: {}", e), StatusCode::INTERNAL_SERVER_ERROR)
                })?,
            };
            Ok(poem::web::Json(Some(trade)))
        }
        None => Ok(poem::web::Json(None)),
    }
}
