use crate::schema::bonding_curve_progress;
use chrono::{DateTime, Utc};
use diesel::prelude::{AsChangeset, Insertable, Queryable};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Queryable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = bonding_curve_progress)]
pub struct BondingCurveProgress {
    pub id: i32,
    pub mint: String,
    pub progress_percentage: Decimal,
    pub sol_collected: Decimal,
    pub tokens_sold: i64,
    pub graduation_target: Decimal,
    pub is_graduated: bool,
    pub last_updated: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
}

#[derive(Insertable, Debug, Clone)]
#[diesel(table_name = bonding_curve_progress)]
pub struct NewBondingCurveProgress {
    pub mint: String,
    pub progress_percentage: Decimal,
    pub sol_collected: Decimal,
    pub tokens_sold: i64,
    pub graduation_target: Decimal,
    pub is_graduated: bool,
}

#[derive(AsChangeset, Debug, Clone)]
#[diesel(table_name = bonding_curve_progress)]
pub struct UpdateBondingCurveProgress {
    pub progress_percentage: Option<Decimal>,
    pub sol_collected: Option<Decimal>,
    pub tokens_sold: Option<i64>,
    pub graduation_target: Option<Decimal>,
    pub is_graduated: Option<bool>,
}
