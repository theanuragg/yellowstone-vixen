use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "UPPERCASE")]
pub enum ClientRequest {
    #[serde(rename = "SUBSCRIBE")]
    Subscribe { base_mint: String },
    #[serde(rename = "UNSUBSCRIBE")]
    Unsubscribe { base_mint: String },
}

#[derive(Debug, Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Trade {
    pub trader_address: String,
    #[serde(serialize_with = "serialize_datetime_as_millis")]
    pub time: DateTime<Utc>,
    pub pool_address: String,
    pub amount_in: String,
    pub amount_out: String,
    pub base_mint: String,
    pub quote_mint: String,
    #[serde(rename = "type")]
    pub trade_type: String,
}

fn serialize_datetime_as_millis<S>(dt: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_i64(dt.timestamp_millis())
}

#[derive(Debug, Serialize, Clone)]
#[serde(tag = "type", rename_all = "UPPERCASE")]
pub enum ServerMessage {
    #[serde(rename = "TRADE")]
    Trade { data: Trade },
    #[serde(rename = "ERROR")]
    Error { message: String },
    #[serde(rename = "SUBSCRIPTION_CONFIRMED")]
    SubscriptionConfirmed { base_mint: String },
    #[serde(rename = "UNSUBSCRIPTION_CONFIRMED")]
    UnsubscriptionConfirmed { base_mint: String },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "event_type")]
pub enum MeteoraEvent {
    #[serde(rename = "swap")]
    Swap {
        timestamp: u64,
        pool_id: String,
        user: String,
        amount_in: u64,
        minimum_amount_out: u64,
        input_token_account: String,
        #[allow(dead_code)]
        output_token_account: String,
        base_mint: String,
        quote_mint: String,
    },
    #[serde(rename = "damm_swap")]
    DammSwap {
        timestamp: u64,
        pool_id: String,
        user: String,
        amount_in: u64,
        minimum_amount_out: u64,
        input_token_account: String,
        #[allow(dead_code)]
        output_token_account: String,
        base_mint: String,
        quote_mint: String,
        #[allow(dead_code)]
        pool: String,
    },
}
