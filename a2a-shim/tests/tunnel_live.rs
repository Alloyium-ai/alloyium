//! Isolated protocol fixtures: all values below are test inputs, not fleet defaults.
use a2a_shim::{
    framing::{read_frame, write_frame, FrameType},
    tunnel_app::run_with_io,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use ed25519_dalek::{Signature, SigningKey, Verifier};
use serde_json::{json, Value};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    time::timeout,
};

// Tests run on parallel threads of one process, so the pid and a clock reading can repeat
// ("File exists" in CI); the sequence number makes every fixture directory unique.
static FIXTURE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    dir: PathBuf,
    capsule: PathBuf,
    socket: PathBuf,
    value: Value,
}
impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "tunnel-live-{}-{}-{}",
            std::process::id(),
            FIXTURE_SEQUENCE.fetch_add(1, Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        let key = dir.join("access");
        fs::write(&key, STANDARD.encode([7; 32])).unwrap();
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
        let socket = dir.join("core.sock");
        let capsule = dir.join("capsule.json");
        let value = json!({"schema":"alloyium.mcp.tunnel.shim-capsule.v1", "revision":1, "valid_until_ms":a2a_shim::tunnel_config::now_ms()+60000,
            "config":{"agent_id":"chatgpt-fixture-host-1","signing_key_path":key,"sig_alg":"ed25519","core_sock":socket,"subs_key":"fixture:subs",
                "deployment_id":"fixture","bus_id":"fixture","host_id":"host","tool_only":true,"inbox_db_path":null,
                "hello_timeout_ms":1000,"request_timeout_ms":1000,"mcp_request_timeout_ms":1000,"connect_timeout_ms":1000,
                "reconnect_min_ms":10,"reconnect_max_ms":100,"ping_interval_ms":100,"inbox_wait_grace_ms":100,"inbox_wait_max_ms":100},
            "limits":{"poll_ms":10,"stdin_queue":2,"uds_queue":2,"max_pending":2,"max_message_bytes":4096,"max_header_bytes":512,"reconnect_attempts":3},
            "proto":{"protocol_version":"1.0.14","a2a":{"min":1,"max":1},"features":[],"app":{"name":"fixture","version":"fixture"}}});
        let fixture = Self {
            dir,
            capsule,
            socket,
            value,
        };
        fixture.save();
        fixture
    }
    fn save(&self) {
        let staged = self.dir.join("staged");
        fs::write(&staged, serde_json::to_vec(&self.value).unwrap()).unwrap();
        fs::set_permissions(&staged, fs::Permissions::from_mode(0o600)).unwrap();
        fs::rename(staged, &self.capsule).unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

async fn hello(listener: &UnixListener) -> UnixStream {
    hello_with_reference(listener, None).await
}

async fn hello_with_reference(listener: &UnixListener, reference: Option<Value>) -> UnixStream {
    hello_with_key(listener, reference, [7; 32]).await
}

async fn hello_with_key(
    listener: &UnixListener,
    reference: Option<Value>,
    seed: [u8; 32],
) -> UnixStream {
    let (mut socket, _) = listener.accept().await.unwrap();
    let frame = read_frame(&mut socket).await.unwrap();
    let hello: Value = serde_json::from_slice(&frame.payload).unwrap();
    assert_eq!(hello["agentId"], "chatgpt-fixture-host-1");
    assert_eq!(hello["toolOnly"], true);
    assert_eq!(hello["hostId"], "host");
    let nonce = [9; 32];
    let mut challenge = json!({"t":"challenge","nonce":STANDARD.encode(nonce)});
    if let Some(value) = reference {
        challenge["signingReference"] = value;
    }
    write_frame(
        &mut socket,
        FrameType::Ctrl,
        &serde_json::to_vec(&challenge).unwrap(),
    )
    .await
    .unwrap();
    let auth: Value =
        serde_json::from_slice(&read_frame(&mut socket).await.unwrap().payload).unwrap();
    let signature =
        Signature::from_slice(&STANDARD.decode(auth["sig"].as_str().unwrap()).unwrap()).unwrap();
    SigningKey::from_bytes(&seed)
        .verifying_key()
        .verify(&nonce, &signature)
        .unwrap();
    write_frame(
        &mut socket,
        FrameType::Ctrl,
        br#"{"t":"ok","session":"fixture","epoch":1}"#,
    )
    .await
    .unwrap();
    socket
}
async fn body(socket: &mut UnixStream) -> Value {
    serde_json::from_slice(&read_frame(socket).await.unwrap().payload).unwrap()
}
async fn input(io: &mut tokio::io::DuplexStream, value: Value) {
    io.write_all(format!("{}\n", value).as_bytes())
        .await
        .unwrap();
}
async fn output(reader: &mut BufReader<tokio::io::DuplexStream>) -> Value {
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    serde_json::from_str(&line).unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn tunnel_limits_revoke_restore_and_deadlines_apply_in_one_process() {
    timeout(Duration::from_secs(10), async {
        let mut f = Fixture::new();
        let listener = UnixListener::bind(&f.socket).unwrap();
        let (mut stdin, shim_in) = tokio::io::duplex(8192);
        let (shim_out, stdout) = tokio::io::duplex(8192);
        let mut stdout = BufReader::new(stdout);
        let path = f.capsule.to_str().unwrap().to_owned();
        let relay = tokio::spawn(async move { run_with_io(&path, shim_in, shim_out).await });
        let mut socket = hello(&listener).await;
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
        )
        .await;
        assert_eq!(body(&mut socket).await["id"], 1);
        f.value["revision"] = json!(2);
        f.value["limits"]["max_pending"] = json!(1);
        f.value["config"]["mcp_request_timeout_ms"] = json!(50);
        f.save();
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call"}),
        )
        .await;
        assert_eq!(
            output(&mut stdout).await["error"]["message"],
            "tunnel_capacity_unavailable"
        );
        assert_eq!(
            output(&mut stdout).await["error"]["message"],
            "tunnel_call_ambiguous"
        );
        // A client timeout does not release the old request's drain ownership.
        write_frame(
            &mut socket,
            FrameType::Mcp,
            br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}"#,
        )
        .await
        .unwrap();
        write_frame(&mut socket, FrameType::Ctrl, br#"{"t":"ping","ts":73}"#)
            .await
            .unwrap();
        assert_eq!(body(&mut socket).await["t"], "pong");
        f.value["valid_until_ms"] = json!(1);
        f.save();
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":3,"method":"tools/list"}),
        )
        .await;
        assert_eq!(
            output(&mut stdout).await["error"]["message"],
            "tunnel_config_unavailable"
        );
        f.value["revision"] = json!(3);
        f.value["valid_until_ms"] = json!(a2a_shim::tunnel_config::now_ms() + 10000);
        f.save();
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":4,"method":"tools/list"}),
        )
        .await;
        assert_eq!(body(&mut socket).await["id"], 4);
        write_frame(
            &mut socket,
            FrameType::Mcp,
            br#"{"jsonrpc":"2.0","id":4,"result":{"tools":[]}}"#,
        )
        .await
        .unwrap();
        assert_eq!(output(&mut stdout).await["id"], 4);
        drop(stdin);
        assert!(relay.await.unwrap().is_ok());
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn tunnel_disconnect_with_unsettled_calls_requires_reconciliation() {
    timeout(Duration::from_secs(10), async {
        let f = Fixture::new();
        let listener = UnixListener::bind(&f.socket).unwrap();
        let (mut stdin, shim_in) = tokio::io::duplex(8192);
        let (shim_out, stdout) = tokio::io::duplex(8192);
        let mut stdout = BufReader::new(stdout);
        let path = f.capsule.to_str().unwrap().to_owned();
        let relay = tokio::spawn(async move { run_with_io(&path, shim_in, shim_out).await });
        let mut socket = hello(&listener).await;
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":1,"method":"initialize"}),
        )
        .await;
        assert_eq!(body(&mut socket).await["method"], "initialize");
        write_frame(
            &mut socket,
            FrameType::Mcp,
            br#"{"jsonrpc":"2.0","id":1,"result":{}}"#,
        )
        .await
        .unwrap();
        assert_eq!(output(&mut stdout).await["id"], 1);
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        )
        .await;
        assert_eq!(
            body(&mut socket).await["method"],
            "notifications/initialized"
        );
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call"}),
        )
        .await;
        assert_eq!(body(&mut socket).await["id"], 2);
        drop(socket);
        assert_eq!(
            output(&mut stdout).await["error"]["message"],
            "tunnel_call_ambiguous"
        );
        assert_eq!(
            relay.await.unwrap().unwrap_err().to_string(),
            "tunnel_drain_unresolved"
        );
        assert!(timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err());
        drop(stdin);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn tunnel_signing_retains_capsule_key_with_public_references() {
    timeout(Duration::from_secs(10), async {
        let fixture = Fixture::new();
        let listener = UnixListener::bind(&fixture.socket).unwrap();
        let (stdin, shim_in) = tokio::io::duplex(8192);
        let (shim_out, _stdout) = tokio::io::duplex(8192);
        let path = fixture.capsule.to_str().unwrap().to_owned();
        let relay = tokio::spawn(async move { run_with_io(&path, shim_in, shim_out).await });
        let reference =
            json!({"path":"/unrelated/public/access", "publicKey":STANDARD.encode([1; 32])});
        let mut socket = hello_with_reference(&listener, Some(reference.clone())).await;
        let canon = "fixture-canonical";
        write_frame(
            &mut socket,
            FrameType::Ctrl,
            &serde_json::to_vec(&json!({
                "t":"sign", "reqId":17, "canon":canon, "signingReference":reference,
            }))
            .unwrap(),
        )
        .await
        .unwrap();
        let response = body(&mut socket).await;
        assert_eq!(response["t"], "sig");
        assert_eq!(response["reqId"], 17);
        let signature =
            Signature::from_slice(&STANDARD.decode(response["sig"].as_str().unwrap()).unwrap())
                .unwrap();
        SigningKey::from_bytes(&[7; 32])
            .verifying_key()
            .verify(canon.as_bytes(), &signature)
            .unwrap();
        drop(stdin);
        assert!(relay.await.unwrap().is_ok());
    })
    .await
    .unwrap();
}

async fn respond(socket: &mut UnixStream, id: Value, result: Value) {
    write_frame(
        socket,
        FrameType::Mcp,
        &serde_json::to_vec(&json!({"jsonrpc":"2.0","id":id,"result":result})).unwrap(),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn initialize_id_reuse_remains_visible_before_and_after_internal_replay() {
    timeout(Duration::from_secs(10), async {
        let fixture = Fixture::new();
        let listener = UnixListener::bind(&fixture.socket).unwrap();
        let (mut stdin, shim_in) = tokio::io::duplex(8192);
        let (shim_out, stdout) = tokio::io::duplex(8192);
        let mut stdout = BufReader::new(stdout);
        let path = fixture.capsule.to_str().unwrap().to_owned();
        let relay = tokio::spawn(async move { run_with_io(&path, shim_in, shim_out).await });
        let mut socket = hello(&listener).await;
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":1,"method":"initialize"}),
        )
        .await;
        assert_eq!(body(&mut socket).await["id"], 1);
        respond(&mut socket, json!(1), json!({})).await;
        assert_eq!(output(&mut stdout).await["id"], 1);
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        )
        .await;
        assert_eq!(
            body(&mut socket).await["method"],
            "notifications/initialized"
        );
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
        )
        .await;
        assert_eq!(body(&mut socket).await["method"], "tools/list");
        respond(&mut socket, json!(1), json!({"tools":[]})).await;
        assert_eq!(output(&mut stdout).await["result"]["tools"], json!([]));
        drop(socket);
        let mut socket = hello(&listener).await;
        let replay = body(&mut socket).await;
        assert_eq!(replay["method"], "initialize");
        assert_ne!(replay["id"], json!(1));
        respond(&mut socket, replay["id"].clone(), json!({})).await;
        assert_eq!(
            body(&mut socket).await["method"],
            "notifications/initialized"
        );
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
        )
        .await;
        assert_eq!(body(&mut socket).await["method"], "tools/list");
        respond(&mut socket, json!(1), json!({"tools":[]})).await;
        assert_eq!(output(&mut stdout).await["result"]["tools"], json!([]));
        drop(stdin);
        assert!(relay.await.unwrap().is_ok());
    })
    .await
    .unwrap();
}

async fn work_state(socket: &mut UnixStream, id: Value, state: &str) {
    write_frame(
        socket,
        FrameType::Mcp,
        &serde_json::to_vec(&json!({"jsonrpc":"2.0",
        "method":"notifications/alloyium/tunnel/work","params":{"requestId":id,"state":state}}))
        .unwrap(),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn route_changes_wait_for_a_late_response_after_the_client_deadline() {
    drain_route_fixture(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn route_changes_wait_for_downstream_settlement_after_the_core_timeout_response() {
    drain_route_fixture(true).await;
}

async fn drain_route_fixture(core_timeout: bool) {
    timeout(Duration::from_secs(10), async {
        let mut fixture = Fixture::new();
        // Only the late-response case needs a short client deadline. A client
        // timeout racing the simulated core response would test the wrong path.
        if !core_timeout {
            fixture.value["config"]["mcp_request_timeout_ms"] = json!(40);
        }
        fixture.save();
        let listener = UnixListener::bind(&fixture.socket).unwrap();
        let next_socket = fixture.dir.join("next.sock");
        let next_listener = UnixListener::bind(&next_socket).unwrap();
        let (mut stdin, shim_in) = tokio::io::duplex(8192);
        let (shim_out, stdout) = tokio::io::duplex(8192);
        let mut stdout = BufReader::new(stdout);
        let path = fixture.capsule.to_str().unwrap().to_owned();
        let relay = tokio::spawn(async move { run_with_io(&path, shim_in, shim_out).await });
        let mut socket = hello(&listener).await;
        input(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":7,"method":"tools/call"}),
        )
        .await;
        assert_eq!(body(&mut socket).await["id"], 7);
        if core_timeout {
            work_state(&mut socket, json!(7), "started").await;
            respond(
                &mut socket,
                json!(7),
                json!({"isError":true,"content":[{"type":"text","text":"timeout"}]}),
            )
            .await;
        }
        fixture.value["revision"] = json!(2);
        fixture.value["config"]["core_sock"] = json!(next_socket);
        let next_key = fixture.dir.join("next-access");
        fs::write(&next_key, STANDARD.encode([9; 32])).unwrap();
        fs::set_permissions(&next_key, fs::Permissions::from_mode(0o600)).unwrap();
        fixture.value["config"]["signing_key_path"] = json!(next_key);
        fixture.save();
        let answer = output(&mut stdout).await;
        if core_timeout {
            assert_eq!(answer["result"]["isError"], true);
        } else {
            assert_eq!(answer["error"]["message"], "tunnel_call_ambiguous");
        }
        assert!(timeout(Duration::from_millis(80), next_listener.accept())
            .await
            .is_err());
        write_frame(&mut socket, FrameType::Ctrl, br#"{"t":"ping","ts":73}"#)
            .await
            .unwrap();
        assert_eq!(body(&mut socket).await["t"], "pong");
        write_frame(
            &mut socket,
            FrameType::Ctrl,
            br#"{"t":"sign","reqId":19,"canon":"old-route"}"#,
        )
        .await
        .unwrap();
        let signed = body(&mut socket).await;
        let signature =
            Signature::from_slice(&STANDARD.decode(signed["sig"].as_str().unwrap()).unwrap())
                .unwrap();
        SigningKey::from_bytes(&[7; 32])
            .verifying_key()
            .verify(b"old-route", &signature)
            .unwrap();
        if core_timeout {
            work_state(&mut socket, json!(7), "settled").await;
        } else {
            respond(&mut socket, json!(7), json!({"ok":true})).await;
        }
        let _next = hello_with_key(&next_listener, None, [9; 32]).await;
        drop(stdin);
        assert!(relay.await.unwrap().is_ok());
    })
    .await
    .unwrap();
}
