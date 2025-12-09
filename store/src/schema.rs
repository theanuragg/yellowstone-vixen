// @generated automatically by Diesel CLI.

diesel::table! {
    bonding_curve_progress (id) {
        id -> Int4,
        mint -> Text,
        progress_percentage -> Numeric,
        sol_collected -> Numeric,
        tokens_sold -> Int8,
        graduation_target -> Numeric,
        is_graduated -> Bool,
        last_updated -> Timestamptz,
        created_at -> Timestamptz,
    }
}

diesel::table! {
    holders (id) {
        id -> Int4,
        token_mint -> Text,
        holder_address -> Text,
        amount -> Numeric,
        sol_balance -> Numeric,
        created_at -> Timestamptz,
        updated_at -> Timestamptz,
    }
}

diesel::table! {
    launchpad_coins (id) {
        id -> Int4,
        mint -> Text,
        name -> Text,
        symbol -> Text,
        description -> Nullable<Text>,
        image_uri -> Nullable<Text>,
        metadata_uri -> Nullable<Text>,
        twitter -> Nullable<Text>,
        telegram -> Nullable<Text>,
        website -> Nullable<Text>,
        bonding_curve -> Nullable<Text>,
        associated_bonding_curve -> Nullable<Text>,
        creator -> Text,
        created_timestamp -> Int8,
        raydium_pool -> Nullable<Text>,
        complete -> Bool,
        virtual_sol_reserves -> Int8,
        virtual_token_reserves -> Int8,
        hidden -> Nullable<Bool>,
        total_supply -> Int8,
        show_name -> Nullable<Bool>,
        last_trade_timestamp -> Nullable<Int8>,
        king_of_the_hill_timestamp -> Nullable<Int8>,
        market_cap -> Nullable<Numeric>,
        nsfw -> Nullable<Bool>,
        market_id -> Nullable<Text>,
        reply_count -> Int4,
        is_banned -> Bool,
        is_currently_live -> Nullable<Bool>,
        usd_market_cap -> Nullable<Numeric>,
        created_at -> Timestamptz,
        updated_at -> Timestamptz,
    }
}

diesel::table! {
    trades (id, time) {
        id -> Int4,
        base_mint -> Varchar,
        pool_address -> Nullable<Varchar>,
        time -> Timestamptz,
        price_raw -> Int8,
        quantity_raw -> Int8,
        volume_raw -> Int8,
        price_decimal -> Nullable<Numeric>,
        quantity_decimal -> Nullable<Numeric>,
        volume_decimal -> Nullable<Numeric>,
        amount_in -> Int8,
        amount_out -> Int8,
        quote_mint -> Text,
        trader_address -> Nullable<Text>,
        trade_type -> Nullable<Text>,
    }
}

diesel::allow_tables_to_appear_in_same_query!(
    bonding_curve_progress,
    holders,
    launchpad_coins,
    trades,
);
