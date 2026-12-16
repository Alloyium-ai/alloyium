//! Option A relay: existing framing, handshake and signing, with private live config IPC.
use crate::{
    ctrl::Ctrl,
    dynamic_queue::{self, Receiver},
    framing::{read_frame_bounded, write_frame, Frame, FrameType},
    hello::run_tunnel_handshake,
    mcp_pump::{read_stdio_bounded, write_stdio, StdioMode},
    signer::sign_canon_at,
    transport::connect,
    tunnel_config::TunnelConfig,
    tunnel_requests::Requests,
};
use serde_json::{json, Value};
use std::{
    io,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, BufReader},
    time,
};

enum Input {
    Body(Vec<u8>, StdioMode),
    Eof,
    Invalid,
}
struct InitializeReplay {
    id: Value,
    client_id: Value,
    started: Instant,
}

/// Run the registry-installed shim against a private capsule maintained by an enrolled consumer.
pub async fn run(path: &str) -> io::Result<()> {
    run_with_io(path, tokio::io::stdin(), tokio::io::stdout()).await
}
pub async fn run_with_io<I, O>(path: &str, stdin: I, mut stdout: O) -> io::Result<()>
where
    I: AsyncRead + Unpin + Send + 'static,
    O: AsyncWrite + Unpin,
{
    let mut live = TunnelConfig::load(path, 0)?;
    let (stdin_tx, mut stdin_rx, stdin_limit) = dynamic_queue::channel(live.limits.stdin_queue);
    let body_limit = Arc::new(AtomicUsize::new(live.limits.max_message_bytes));
    let header_limit = Arc::new(AtomicUsize::new(live.limits.max_header_bytes));
    let reader_body_limit = body_limit.clone();
    let reader_header_limit = header_limit.clone();
    let stdin_task = tokio::spawn(async move {
        let mut reader = BufReader::new(stdin);
        loop {
            let event = match read_stdio_bounded(
                &mut reader,
                reader_body_limit.load(Ordering::Acquire),
                reader_header_limit.load(Ordering::Acquire),
            )
            .await
            {
                Ok(Some(message)) => Input::Body(message.body, message.mode),
                Ok(None) => Input::Eof,
                Err(_) => Input::Invalid,
            };
            let terminal = matches!(event, Input::Eof | Input::Invalid);
            if stdin_tx.send(event).await.is_err() || terminal {
                break;
            }
        }
    });
    let result = relay(
        path,
        &mut live,
        &stdin_limit,
        &mut stdin_rx,
        &mut stdout,
        &body_limit,
        &header_limit,
    )
    .await;
    stdin_task.abort();
    let _ = stdin_task.await;
    result
}

async fn relay<O: AsyncWrite + Unpin>(
    path: &str,
    live: &mut TunnelConfig,
    stdin_limit: &dynamic_queue::Limit,
    stdin_rx: &mut Receiver<Input>,
    stdout: &mut O,
    body_limit: &Arc<AtomicUsize>,
    header_limit: &Arc<AtomicUsize>,
) -> io::Result<()> {
    let mut pending = Requests::default();
    let mut replay_sequence = 0_u64;
    let mut mode = StdioMode::JsonLine;
    let mut cached_init: Option<Vec<u8>> = None;
    let mut initialized_notification: Option<Vec<u8>> = None;
    let mut init_answered = false;
    let mut attempt = 0;
    loop {
        // Reconnect uses fresh verified settings. The monotonic floor prevents a
        // capsule rollback; the bridge additionally owns durable signed anchors.
        *live = TunnelConfig::load(path, live.revision)?;
        let mut stream = match time::timeout(
            live.config.connect_timeout(),
            connect(&live.config.core_sock),
        )
        .await
        {
            Ok(Ok(stream)) => stream,
            _ => {
                if attempt >= live.limits.reconnect_attempts {
                    return Err(denied("tunnel_connect_exhausted"));
                }
                let delay = live
                    .config
                    .reconnect_min_ms
                    .saturating_mul(2_u64.saturating_pow(attempt))
                    .min(live.config.reconnect_max_ms);
                time::sleep(Duration::from_millis(delay)).await;
                attempt += 1;
                continue;
            }
        };
        time::timeout(
            live.config.hello_timeout(),
            run_tunnel_handshake(&mut stream, &live.config, live.proto.clone()),
        )
        .await
        .map_err(|_| denied("tunnel_hello_timeout"))?
        .map_err(|_| denied("tunnel_hello_failed"))?;
        attempt = 0;
        let mut replay = if let Some(initialize) = cached_init.as_ref() {
            replay_sequence = replay_sequence
                .checked_add(1)
                .ok_or_else(|| denied("tunnel_replay_exhausted"))?;
            let (message, replay) = initialization_replay(initialize, replay_sequence)?;
            if message.len() > live.limits.max_message_bytes {
                return Err(denied("tunnel_replay_limit"));
            }
            time::timeout(
                live.config.request_timeout(),
                write_frame(&mut stream, FrameType::Mcp, &message),
            )
            .await
            .map_err(|_| denied("tunnel_write_timeout"))??;
            Some(replay)
        } else {
            None
        };
        let (reader, mut writer) = stream.into_split();
        let (uds_tx, mut uds_rx, uds_limit) = dynamic_queue::channel(live.limits.uds_queue);
        let reader_body_limit = body_limit.clone();
        let uds_task = AbortOnDrop(tokio::spawn(async move {
            let mut reader = reader;
            while let Ok(frame) =
                read_frame_bounded(&mut reader, reader_body_limit.load(Ordering::Acquire)).await
            {
                if uds_tx.send(frame).await.is_err() {
                    break;
                }
            }
        }));
        let route_at_connect = route(live);
        let connected_signing_key = live.config.signing_key_path.clone();
        let mut tick = time::interval(Duration::from_millis(live.limits.poll_ms));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        let mut end = false;
        let mut result: io::Result<()> = Ok(());
        loop {
            tokio::select! {
                input = stdin_rx.recv(), if replay.is_none() && !end => {
                    match input {
                        Some(Input::Body(body, selected_mode)) => {
                            mode = selected_mode;
                            let message: Value = match serde_json::from_slice(&body) { Ok(value) => value, Err(_) => { result = Err(denied("tunnel_invalid_json")); break; } };
                            let id = message.get("id").cloned();
                            let method = message.get("method").and_then(Value::as_str).unwrap_or("");
                            let available = match TunnelConfig::load(path, live.revision) {
                                Ok(next) => { *live = next; update_bounds(live, stdin_limit, &uds_limit, body_limit, header_limit); true },
                                Err(_) => false,
                            };
                            if !available || body.len() > live.limits.max_message_bytes || route(live) != route_at_connect {
                                if let Some(id) = id { rpc_error(stdout, mode, id, "tunnel_config_unavailable", live.config.request_timeout()).await?; }
                                continue;
                            }
                            if let Some(id) = id {
                                if let Err(code) = pending.admit(&id, method, live.limits.max_pending) {
                                    rpc_error(stdout, mode, id, code, live.config.request_timeout()).await?;
                                    continue;
                                }
                            }
                            if method == "initialize" { cached_init = Some(body.clone()); }
                            if method == "notifications/initialized" { initialized_notification = Some(body.clone()); }
                            if !matches!(time::timeout(live.config.request_timeout(), write_frame(&mut writer, FrameType::Mcp, &body)).await, Ok(Ok(()))) { break; }
                        }
                        Some(Input::Eof) | None => { end = true; if pending.is_empty() { break; } }
                        Some(Input::Invalid) => { result = Err(denied("tunnel_stdio_invalid")); break; }
                    }
                }
                frame = uds_rx.recv() => {
                    match frame {
                        Some(Frame { frame_type: FrameType::Ctrl, payload }) => {
                            let reply = match Ctrl::from_json(&payload).map_err(|_| denied("tunnel_ctrl_invalid"))? {
                                Ctrl::Sign { req_id, canon, signing_reference: _ } => Some(Ctrl::Sig { req_id, sig: sign_canon_at(&connected_signing_key, &canon).map_err(|_| denied("tunnel_sign_failed"))? }),
                                Ctrl::Ping { ts } => Some(Ctrl::Pong { ts }), _ => None,
                            };
                            if let Some(reply) = reply {
                                let bytes = reply.to_json().map_err(|_| denied("tunnel_ctrl_invalid"))?;
                                if !matches!(time::timeout(live.config.request_timeout(), write_frame(&mut writer, FrameType::Ctrl, &bytes)).await, Ok(Ok(()))) { break; }
                            }
                        }
                        Some(Frame { frame_type: FrameType::Mcp, payload }) => {
                            handle_mcp_response(&payload, &mut pending, &mut replay, &mut init_answered,
                                initialized_notification.as_deref(), &mut writer, stdout, mode, live).await?;
                        }
                        None => break,
                    }
                }
                _ = tick.tick() => {
                    match TunnelConfig::load(path, live.revision) {
                        Ok(next) => {
                            if next.limits.poll_ms != live.limits.poll_ms { tick = time::interval(Duration::from_millis(next.limits.poll_ms)); tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay); }
                            *live = next;
                            update_bounds(live, stdin_limit, &uds_limit, body_limit, header_limit);
                        }
                        Err(_) => {},
                    }
                    for id in pending.expire(live.config.mcp_request_timeout()) {
                        rpc_error(stdout, mode, id, "tunnel_call_ambiguous", live.config.request_timeout()).await?;
                    }
                    if replay.as_ref().is_some_and(|request| request.started.elapsed() >= live.config.mcp_request_timeout()) {
                        return Err(denied("tunnel_initialize_replay_timeout"));
                    }
                    // Client deadlines retain ownership until the core verifies settlement.
                    if (end || route(live) != route_at_connect) && pending.is_empty() && replay.is_none() { break; }
                }
            }
        }
        drop(uds_task);
        result?;
        if !pending.is_empty() {
            for id in pending.unanswered() {
                rpc_error(
                    stdout,
                    mode,
                    id,
                    "tunnel_call_ambiguous",
                    live.config.request_timeout(),
                )
                .await?;
            }
            // A lost socket cannot prove settlement. The marker holds this owner; the next container start reconciles it.
            return Err(denied("tunnel_drain_unresolved"));
        }
        if end {
            return Ok(());
        }
        // Only initialize is replayed. Tools/call, resources/read and writes are
        // never retried, including requests whose downstream outcome is unknown.
    }
}

fn initialization_replay(
    initialize: &[u8],
    sequence: u64,
) -> io::Result<(Vec<u8>, InitializeReplay)> {
    let mut request: Value =
        serde_json::from_slice(initialize).map_err(|_| denied("tunnel_initialize_invalid"))?;
    let client_id = request
        .get("id")
        .cloned()
        .ok_or_else(|| denied("tunnel_initialize_invalid"))?;
    let id = Value::String(format!("alloyium.tunnel.initialize.{sequence}"));
    request["id"] = id.clone();
    let bytes = serde_json::to_vec(&request).map_err(|_| denied("tunnel_initialize_invalid"))?;
    Ok((
        bytes,
        InitializeReplay {
            id,
            client_id,
            started: Instant::now(),
        },
    ))
}

async fn handle_mcp_response<W: AsyncWrite + Unpin, O: AsyncWrite + Unpin>(
    payload: &[u8],
    pending: &mut Requests,
    replay: &mut Option<InitializeReplay>,
    init_answered: &mut bool,
    initialized: Option<&[u8]>,
    writer: &mut W,
    stdout: &mut O,
    mode: StdioMode,
    live: &TunnelConfig,
) -> io::Result<()> {
    if payload.len() > live.limits.max_message_bytes {
        return Err(denied("tunnel_response_limit"));
    }
    let mut response: Value =
        serde_json::from_slice(payload).map_err(|_| denied("tunnel_mcp_invalid"))?;
    if let Some(method) = response.get("method").and_then(Value::as_str) {
        return handle_notification(method, &response, payload, pending, stdout, mode, live).await;
    }
    let id = response.get("id").cloned().unwrap_or(Value::Null);
    if replay.as_ref().is_some_and(|request| request.id == id) {
        let replay = replay.take().unwrap();
        if response.get("error").is_some() {
            return Err(denied("tunnel_initialize_replay_failed"));
        }
        if let Some(notification) = initialized {
            time::timeout(
                live.config.request_timeout(),
                write_frame(writer, FrameType::Mcp, notification),
            )
            .await
            .map_err(|_| denied("tunnel_write_timeout"))??;
        }
        if !*init_answered {
            response["id"] = replay.client_id;
            let bytes = serde_json::to_vec(&response).map_err(|_| denied("tunnel_mcp_invalid"))?;
            emit(stdout, &bytes, mode, live.config.request_timeout()).await?;
            *init_answered = true;
        }
        return Ok(());
    }
    let Some((method, deliver)) = pending.response(&id) else {
        return Ok(());
    };
    if method == "initialize" {
        *init_answered = true;
    }
    if deliver {
        emit(stdout, payload, mode, live.config.request_timeout()).await?;
    }
    Ok(())
}

async fn handle_notification<O: AsyncWrite + Unpin>(
    method: &str,
    response: &Value,
    payload: &[u8],
    pending: &mut Requests,
    stdout: &mut O,
    mode: StdioMode,
    live: &TunnelConfig,
) -> io::Result<()> {
    if method == "notifications/alloyium/tunnel/work" {
        let id = response
            .pointer("/params/requestId")
            .ok_or_else(|| denied("tunnel_work_state_invalid"))?;
        let state = response
            .pointer("/params/state")
            .and_then(Value::as_str)
            .ok_or_else(|| denied("tunnel_work_state_invalid"))?;
        pending.work_state(id, state).map_err(denied)?;
    } else if [
        "notifications/tools/list_changed",
        "notifications/resources/list_changed",
    ]
    .contains(&method)
    {
        emit(stdout, payload, mode, live.config.request_timeout()).await?;
    }
    Ok(())
}

fn denied(code: &str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, code)
}
async fn rpc_error<O: AsyncWrite + Unpin>(
    stdout: &mut O,
    mode: StdioMode,
    id: Value,
    code: &str,
    timeout: Duration,
) -> io::Result<()> {
    // JSON-RPC wire fields/codes are protocol invariants, not operational settings.
    let body = serde_json::to_vec(
        &json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32001, "message": code } }),
    )?;
    emit(stdout, &body, mode, timeout).await
}

// A cancelled relay must not leave a detached socket reader holding admission.
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
fn route(
    live: &TunnelConfig,
) -> (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
) {
    (
        live.config.core_sock.clone(),
        live.config.agent_id.clone(),
        live.config.deployment_id.clone(),
        live.config.bus_id.clone(),
        live.config.host_id.clone(),
        live.config.signing_key_path.clone(),
    )
}
fn update_bounds(
    live: &TunnelConfig,
    stdin: &dynamic_queue::Limit,
    uds: &dynamic_queue::Limit,
    body: &AtomicUsize,
    header: &AtomicUsize,
) {
    stdin.set(live.limits.stdin_queue);
    uds.set(live.limits.uds_queue);
    body.store(live.limits.max_message_bytes, Ordering::Release);
    header.store(live.limits.max_header_bytes, Ordering::Release);
}
async fn emit<O: AsyncWrite + Unpin>(
    stdout: &mut O,
    body: &[u8],
    mode: StdioMode,
    duration: Duration,
) -> io::Result<()> {
    time::timeout(duration, write_stdio(stdout, body, mode))
        .await
        .map_err(|_| denied("tunnel_stdout_timeout"))?
}
