use axum::extract::ws::{Message, WebSocket};
use futures::{sink::SinkExt, stream::StreamExt};
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{error, info};

use crate::state::{SharedState, WebSocketSender};
use crate::types::{ClientRequest, ServerMessage};

pub async fn handle_socket(socket: WebSocket, state: SharedState) {
    let (websocket_sender, mut websocket_receiver) = socket.split();
    let shared_websocket_sender = Arc::new(Mutex::new(websocket_sender));

    info!("New WebSocket connection established");

    while let Some(Ok(msg)) = websocket_receiver.next().await {
        match msg {
            Message::Text(text) => match serde_json::from_str::<ClientRequest>(&text) {
                Ok(request) => match request {
                    ClientRequest::Subscribe { base_mint } => {
                        info!("Client subscribing to base_mint: {}", base_mint);
                        handle_subscribe(
                            base_mint,
                            shared_websocket_sender.clone(),
                            &state,
                        )
                        .await;
                    }
                    ClientRequest::Unsubscribe { base_mint } => {
                        info!("Client unsubscribing from base_mint: {}", base_mint);
                        handle_unsubscribe(base_mint, &state).await;
                    }
                },
                Err(e) => {
                    error!("Failed to parse client request: {}", e);
                    let error_msg = ServerMessage::Error {
                        message: format!("Invalid request format: {}", e),
                    };
                    if let Ok(json) = serde_json::to_string(&error_msg) {
                        let _ = shared_websocket_sender
                            .lock()
                            .await
                            .send(Message::Text(json.into()))
                            .await;
                    }
                }
            },
            Message::Close(_) => {
                info!("WebSocket connection closed");
                break;
            }
            Message::Ping(_) => {
                // Handle ping if needed
            }
            Message::Pong(_) => {
                // Handle pong if needed
            }
            _ => {
                // Handle other message types
            }
        }
    }

    info!("WebSocket connection ended");
}

async fn handle_subscribe(
    base_mint: String,
    sender: WebSocketSender,
    state: &SharedState,
) {
    {
        let mut subscribers = state.mint_subscribers.write().await;
        subscribers
            .entry(base_mint.clone())
            .or_insert_with(Vec::new)
            .push(sender.clone());
    }

    let confirmation = ServerMessage::SubscriptionConfirmed {
        base_mint: base_mint.clone(),
    };
    if let Ok(json) = serde_json::to_string(&confirmation) {
        let _ = sender.lock().await.send(Message::Text(json.into())).await;
    }

    info!("Client subscribed to trades for base_mint: {}", base_mint);
}

async fn handle_unsubscribe(base_mint: String, state: &SharedState) {
    {
        let mut subscribers = state.mint_subscribers.write().await;
        if let Some(_mint_subscribers) = subscribers.get_mut(&base_mint) {
            info!("Client unsubscribed from base_mint: {}", base_mint);
        }
    }

    let confirmation = ServerMessage::UnsubscriptionConfirmed {
        base_mint: base_mint.clone(),
    };
    if let Ok(_json) = serde_json::to_string(&confirmation) {
        info!("Unsubscription confirmed for base_mint: {}", base_mint);
    }
}
