use chrono::{DateTime, Utc};
use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct AddTradePayload {
    pub trader_address: String,
    pub time: DateTime<Utc>,
    pub pool_address: String,
    pub amount_in: i64,
    pub amount_out: i64,
    pub base_mint: String,
    pub quote_mint: String,
    #[serde(rename = "type")]
    pub trade_type: String, // "buy" or "sell"
}
