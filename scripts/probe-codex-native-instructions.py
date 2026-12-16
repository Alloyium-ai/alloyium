#!/usr/bin/env python3
"""Verify native instruction retention with a loopback Responses fixture and isolated Codex home."""

import argparse
import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


class FixtureServer(ThreadingHTTPServer):
    """Record marker counts only. Run no inference and store no request bodies."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), FixtureHandler)
        self.requests: list[dict[str, Any]] = []
        self.reject_next = False

    def response_events(self) -> list[dict[str, Any]]:
        item = {"type": "message", "id": "msg_fixture", "role": "assistant",
                "status": "completed", "content": [{"type": "output_text", "text": "ACK",
                                                     "annotations": []}]}
        response = {"id": f"resp_fixture_{len(self.requests)}", "object": "response",
                    "created_at": 1, "status": "completed", "output": [item],
                    "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2,
                              "input_tokens_details": {"cached_tokens": 0},
                              "output_tokens_details": {"reasoning_tokens": 0}}}
        return [
            {"type": "response.created", "response": {**response, "status": "in_progress",
                                                       "output": []}},
            {"type": "response.output_item.added", "output_index": 0,
             "item": {**item, "status": "in_progress", "content": []}},
            {"type": "response.output_text.delta", "item_id": item["id"], "output_index": 0,
             "content_index": 0, "delta": "ACK"},
            {"type": "response.output_item.done", "output_index": 0, "item": item},
            {"type": "response.completed", "response": response},
        ]


class FixtureHandler(BaseHTTPRequestHandler):
    """Serve only the Responses routes used by this isolated probe."""

    def log_message(self, *_args: Any) -> None:
        pass

    def do_POST(self) -> None:
        state: FixtureServer = self.server  # type: ignore[assignment]
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        text = json.dumps(body)
        state.requests.append({
            "path": self.path, "bytes": len(text.encode()),
            "static_count": text.count("STATIC_KEEP"),
            "operator_count": text.count("OPERATOR_KEEP"),
            "config_operator_count": text.count("OPERATOR_FROM_CONFIG"),
            "revision_count": text.count("REVISION_TWO"),
        })
        if len(state.requests) > 12:
            self.send_error(503, "probe request bound exceeded")
            return
        if state.reject_next:
            state.reject_next = False
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"fixture rejects first input"}}')
            return
        if self.path.endswith("/compact"):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            result = {"id": "compact_fixture", "object": "response.compaction", "created_at": 1,
                      "output": [{"type": "compaction", "encrypted_content": "fixture-state"}],
                      "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}
            self.wfile.write(json.dumps(result).encode())
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for event in state.response_events():
            self.wfile.write((f"event: {event['type']}\ndata: {json.dumps(event)}\n\n").encode())
        self.wfile.flush()


class ProbeClient:
    """Run a separate app-server with no user credentials, MCP configuration, or fleet identity."""

    def __init__(self, binary: str, root: Path, port: int, model: str) -> None:
        for name in ["codex", "tmp", "home", "cwd"]:
            (root / name).mkdir(exist_ok=True)
        env = {key: value for key, value in os.environ.items() if key in ["PATH", "LANG"]}
        env.update(CODEX_HOME=str(root / "codex"), TMPDIR=str(root / "tmp"), HOME=str(root / "home"))
        config = {
            "model_provider": '"fixture"', "model": json.dumps(model),
            "model_providers.fixture.name": '"Isolated fixture"',
            "model_providers.fixture.base_url": f'"http://127.0.0.1:{port}/v1"',
            "model_providers.fixture.wire_api": '"responses"',
            "model_providers.fixture.requires_openai_auth": "false",
            "model_providers.fixture.supports_websockets": "false",
            "developer_instructions": '"OPERATOR_FROM_CONFIG"', "analytics.enabled": "false",
        }
        args = [binary, "app-server"]
        for key, value in config.items():
            args.extend(["-c", f"{key}={value}"])
        self.process = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.DEVNULL, text=True, env=env,
                                        cwd=root / "cwd")
        self.counter = 0
        self.responses: dict[int, queue.Queue[dict[str, Any]]] = {}
        self.notifications: queue.Queue[dict[str, Any]] = queue.Queue()
        self.compaction_signals: dict[str, int] = {}
        threading.Thread(target=self.read_output, daemon=True).start()
        try:
            self.request("initialize", {"clientInfo": {"name": "native_policy_fixture", "version": "1"},
                                        "capabilities": {"experimentalApi": True}})
            self.send({"method": "initialized", "params": {}})
        except Exception:
            self.close()
            raise

    def read_output(self) -> None:
        assert self.process.stdout is not None
        for line in self.process.stdout:
            message = json.loads(line)
            if "id" in message and message["id"] in self.responses:
                self.responses[message["id"]].put(message)
                continue
            method = message.get("method", "")
            item = message.get("params", {}).get("item", {})
            if method == "thread/compacted" or item.get("type") == "contextCompaction":
                self.compaction_signals[method] = self.compaction_signals.get(method, 0) + 1
            self.notifications.put(message)

    def send(self, message: dict[str, Any]) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def begin_request(self, method: str, params: dict[str, Any]) -> int:
        self.counter += 1
        self.responses[self.counter] = queue.Queue()
        self.send({"id": self.counter, "method": method, "params": params})
        return self.counter

    def request(self, method: str, params: dict[str, Any]) -> Any:
        ident = self.begin_request(method, params)
        message = self.responses[ident].get(timeout=15)
        del self.responses[ident]
        if "error" in message:
            raise RuntimeError(f"probe RPC failed: {method}")
        return message["result"]

    def completed(self) -> str:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            message = self.notifications.get(timeout=max(.1, deadline - time.monotonic()))
            if message.get("method") == "turn/completed":
                return message["params"]["turn"]["status"]
        raise TimeoutError("probe turn completion")

    def turn(self, thread: str, text: str, expected: str = "completed") -> None:
        self.request("turn/start", {"threadId": thread, "input": [{"type": "text", "text": text}]})
        assert self.completed() == expected

    def close(self) -> None:
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=3)


def run_probe(binary: str, root: Path, model: str) -> dict[str, Any]:
    """Check failed first input, repeated turns, compaction, lost RPC reply, resume and revision."""
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    server = FixtureServer()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    client: ProbeClient | None = None
    instruction = "OPERATOR_FROM_CONFIG\nOPERATOR_KEEP\nSTATIC_KEEP"
    try:
        client = ProbeClient(binary, root, server.server_address[1], model)
        config = client.request("config/read", {"includeLayers": False, "cwd": str(root / "cwd")})
        assert config["config"]["developer_instructions"] == "OPERATOR_FROM_CONFIG"
        args = {"model": model, "cwd": str(root / "cwd"), "approvalPolicy": "never",
                "sandbox": "read-only", "baseInstructions": "BASE_KEEP",
                "developerInstructions": instruction}
        thread = client.request("thread/start", args)["thread"]["id"]
        loaded_status = client.request("thread/read", {"threadId": thread, "includeTurns": False})["thread"]["status"]["type"]
        assert loaded_status != "notLoaded"
        server.reject_next = True
        client.turn(thread, "rejected-first-input", expected="failed")
        client.turn(thread, "first-accepted-input")
        client.turn(thread, "second-accepted-input")
        client.request("thread/compact/start", {"threadId": thread})
        assert client.completed() == "completed"
        client.turn(thread, "after-compact")
        # Ignore an accepted turn/start response, as if a caller lost that RPC reply.
        client.begin_request("turn/start", {"threadId": thread,
                                            "input": [{"type": "text", "text": "unobserved-rpc"}]})
        assert client.completed() == "completed"
        signals = dict(client.compaction_signals)
        assert signals, "runtime did not report compaction"
        client.close()
        client = ProbeClient(binary, root, server.server_address[1], model)
        unloaded_status = client.request("thread/read", {"threadId": thread, "includeTurns": False})["thread"]["status"]["type"]
        assert unloaded_status == "notLoaded"
        client.request("thread/resume", {"threadId": thread, "developerInstructions": instruction,
                                         "baseInstructions": "BASE_KEEP"})
        client.turn(thread, "after-restart-resume")
        client.request("thread/resume", {"threadId": thread,
                                         "developerInstructions": instruction + "\nREVISION_TWO"})
        client.turn(thread, "after-policy-revision")
        assert all(row["static_count"] == 1 for row in server.requests)
        assert all(row["operator_count"] == 1 for row in server.requests)
        assert all(row["config_operator_count"] == 1 for row in server.requests)
        loaded_resume_revision_applied = server.requests[-1]["revision_count"] == 1
        fresh_args = {**args, "developerInstructions": instruction + "\nREVISION_TWO"}
        fresh = client.request("thread/start", fresh_args)["thread"]["id"]
        client.turn(fresh, "after-revision-fresh-thread")
        assert server.requests[-1]["revision_count"] == 1
        assert all(row["static_count"] == row["operator_count"] == row["config_operator_count"] == 1 for row in server.requests)
        return {"cli": subprocess.check_output([binary, "--version"], text=True).strip(),
                "requests": server.requests, "compaction_signals": signals,
                "loaded_resume_revision_applied": loaded_resume_revision_applied,
                "loaded_status": loaded_status, "unloaded_status": unloaded_status,
                "real_inference_tokens": 0, "bus_connections": 0}
    finally:
        if client is not None:
            client.close()
        server.shutdown()
        server.server_close()


def main() -> None:
    """Require a unique scratch directory and print only sanitized proof counts."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--codex-bin", required=True)
    parser.add_argument("--model", required=True, help="Configured model ID; the fixture performs no inference")
    parser.add_argument("--scratch", required=True, type=Path)
    args = parser.parse_args()
    if not args.model.strip():
        parser.error("--model must be a non-empty configured model ID")
    if not args.scratch.is_absolute():
        parser.error("--scratch must be an absolute unique directory")
    result = run_probe(args.codex_bin, args.scratch, args.model)
    (args.scratch / "RESULT.json").write_text(json.dumps(result, indent=2) + "\n")
    sys.stdout.write(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
