use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query, State,
    },
    response::IntoResponse,
    routing::get,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, oneshot};
use tracing::info;

#[derive(Clone, Default)]
struct AppState {
    rooms: Arc<Mutex<HashMap<String, Room>>>,
}

#[derive(Default)]
struct Room {
    waiting: Option<WaitingPeer>,
}

struct WaitingPeer {
    /// Canal para enviarle mensajes a este peer (hacia su websocket).
    tx: mpsc::UnboundedSender<Message>,
    /// Para avisarle de que ya tiene rival y pasarle el tx del rival.
    matched: oneshot::Sender<mpsc::UnboundedSender<Message>>,
}

#[derive(Deserialize)]
struct Params {
    next: Option<usize>,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "hundir_la_floteitor_relay=info".into()),
        )
        .init();

    let state = AppState::default();
    let app = Router::new()
        .route("/", get(health))
        .route("/ws/{room}", get(ws_handler))
        .with_state(state);

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    info!("listening on {addr}");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn health() -> &'static str {
    "ok"
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Path(room): Path<String>,
    Query(params): Query<Params>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    let next = params.next.unwrap_or(2).max(2);
    let _ = next; // por ahora solo se soportan partidas de 2
    ws.on_upgrade(move |socket| handle_socket(socket, state, room))
}

async fn handle_socket(socket: WebSocket, state: AppState, room: String) {
    let (ws_sender, mut ws_receiver) = socket.split();

    // Canal de salida: lo que se escriba aquí se envía a ESTE websocket.
    let (tx, rx) = mpsc::unbounded_channel::<Message>();

    // Tarea de escritura: vuelca rx -> websocket.
    let mut send_task = tokio::spawn(async move {
        let mut ws_sender = ws_sender;
        let mut rx = rx;
        while let Some(msg) = rx.recv().await {
            if ws_sender.send(msg).await.is_err() {
                break;
            }
        }
    });

    // Intentar emparejar o quedar en espera.
    let (peer_tx, mut matched_rx) = {
        let mut rooms = state.rooms.lock().unwrap();
        let room_entry = rooms.entry(room.clone()).or_default();

        // Si el que estaba "esperando" ya se desconectó, descartarlo.
        if room_entry
            .waiting
            .as_ref()
            .is_some_and(|w| w.tx.is_closed() || w.matched.is_closed())
        {
            room_entry.waiting = None;
        }

        if let Some(waiting) = room_entry.waiting.take() {
            // Hay alguien esperando: le pasamos nuestro tx y nos quedamos con el suyo.
            let peer_tx = waiting.tx.clone();
            let _ = waiting.matched.send(tx.clone());
            // La entrada queda vacía (sin "waiting"); la partida vive en los handlers.
            rooms.remove(&room);
            (Some(peer_tx), None)
        } else {
            // Nadie esperando: nos registramos y esperamos a que llegue un rival.
            let (matched_tx, matched_rx) = oneshot::channel::<mpsc::UnboundedSender<Message>>();
            room_entry.waiting = Some(WaitingPeer {
                tx: tx.clone(),
                matched: matched_tx,
            });
            (None, Some(matched_rx))
        }
    };

    let peer_tx = if let Some(peer_tx) = peer_tx {
        // Somos el segundo: avisar a ambos.
        info!(room = %room, "matched two peers");
        let matched = Message::Text("{\"type\":\"matched\"}".into());
        let _ = tx.send(matched.clone());
        let _ = peer_tx.send(matched);
        peer_tx
    } else {
        // Somos el primero: avisar que estamos esperando y aguardar rival.
        info!(room = %room, "peer waiting");
        let _ = tx.send(Message::Text("{\"type\":\"waiting\"}".into()));

        // Esperar a que nos emparejen o a que nos desconectemos.
        let matched_rx = matched_rx.take().unwrap();
        tokio::select! {
            res = matched_rx => {
                match res {
                    Ok(peer_tx) => peer_tx,
                    Err(_) => {
                        // El canal se cerró (p.ej. limpieza). Salir.
                        cleanup_waiting(&state, &room, &tx);
                        send_task.abort();
                        return;
                    }
                }
            }
            _ = &mut send_task => {
                // El websocket se cerró mientras esperábamos.
                cleanup_waiting(&state, &room, &tx);
                return;
            }
        }
        // Al llegar aquí, el otro handler ya envió "matched" a ambos.
    };

    // Bucle de relay: reenviar mensajes de este websocket al rival.
    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = ws_receiver.next().await {
            match msg {
                Message::Binary(_) | Message::Text(_) => {
                    // Reenviar al rival (opaco).
                    if peer_tx.send(msg).is_err() {
                        break;
                    }
                }
                Message::Close(_) => break,
                // Ping/Pong/otros: ignorar (axum gestiona pings).
                _ => {}
            }
        }
        // Avisar al rival de que nos fuimos.
        let _ = peer_tx.send(Message::Text("{\"type\":\"peer_left\"}".into()));
        info!(room = %room, "peer disconnected");
    });

    tokio::select! {
        _ = &mut send_task => { recv_task.abort(); }
        _ = &mut recv_task => { send_task.abort(); }
    }
}

fn cleanup_waiting(state: &AppState, room: &str, tx: &mpsc::UnboundedSender<Message>) {
    let mut rooms = state.rooms.lock().unwrap();
    if let Some(room_entry) = rooms.get_mut(room) {
        let is_me = room_entry
            .waiting
            .as_ref()
            .map(|w| w.tx.same_channel(tx))
            .unwrap_or(false);
        if is_me {
            rooms.remove(room);
        }
    }
}
