use dotenvy::dotenv;
use poem::{
    EndpointExt, Route, Server, get, post, handler,
    http::Method,
    listener::TcpListener,
    middleware::{Cors, Tracing},
};

mod handlers;
use handlers::*;

#[handler]
pub fn health_check() -> &'static str {
    "OK"
}

#[tokio::main]
async fn main() -> Result<(), std::io::Error> {
    tracing_subscriber::fmt::init();

    dotenv().ok();

    let cors = Cors::new()
        .allow_origin("http://localhost:3000")
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers(vec!["Content-Type", "Authorization"])
        .allow_credentials(true);

    let app = Route::new()
        .at("/v1/health", get(health_check))
        .at("/api/v1/klines/:mint", get(klines::get_klines))
        .at("/api/v1/trades/:mint", get(trades::get_recent_trades))
        .at("/api/v1/trades/id/:id", get(trades::get_trade_by_id))
        .at("/api/v1/track-mint", post(tracking::track_mint))
        .at("/api/v1/untrack-mint", post(tracking::untrack_mint))
        .at("/api/v1/tracked-mints", get(tracking::get_tracked_mints))
        .with(Tracing)
        .with(cors);

    Server::new(TcpListener::bind("0.0.0.0:8001"))
        .name("stardotfun-api")
        .run(app)
        .await
}
