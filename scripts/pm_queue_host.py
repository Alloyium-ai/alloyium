#!/usr/bin/env python3
"""Strict protocol shared by the PM queue SSH adapter and its delegate.

This module deliberately does not invoke a shell.  The SSH-facing adapter parses a
small command language, sends a framed request to a per-PM Unix socket, and the
delegate repeats validation before appending the arguments to a fixed queue command.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import pwd
import re
import selectors
import signal
import socket
import stat
import struct

# The delegate executes a fixed prefix plus strictly validated argv with shell=False.
import subprocess  # nosec B404
import time
from pathlib import Path
from typing import Any, Sequence


SCHEMA_REQUEST = "alloyium.pm-queue-request/v1"
SCHEMA_RESPONSE = "alloyium.pm-queue-response/v1"
SCHEMA_CONTRACT = "alloyium.pm-queue-host/v1"
ABSOLUTE_PROMPT_CAP = 64 * 1024
ABSOLUTE_OUTPUT_CAP = 4 * 1024 * 1024

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_REFUSED = 3
EXIT_UNAVAILABLE = 4

_RAW_COMMAND_RE = re.compile(r"^[A-Za-z0-9._/:@,+%= -]+$")
_IDENTITY_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
_LIBRARY_ROOT_RE = re.compile(r"^/[A-Za-z0-9._/-]+$")
_REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")
_FULL_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_BRANCH_RE = re.compile(r"^[A-Za-z0-9._/-]+$")
_ENDPOINT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/,-]{0,2079}$")
_MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$")
_TAG_RE = re.compile(r"^[A-Za-z0-9._-]{1,40}$")
_JOB_ID_RE = re.compile(
    r"^[0-9]{8}T[0-9]{4}(?:[0-9]{2})?Z-(?:review|build|spec|report)-"
    r"[a-z0-9._-]{1,40}-[0-9]{4,}$"
)

_ADD_VALUE_FLAGS = {
    "kind",
    "role",
    "repo",
    "pr",
    "head",
    "base",
    "source-sha",
    "branch",
    "endpoint",
    "priority",
    "task",
    "max-tokens",
    "timeout",
    "tag",
    "backend",
    "model",
    "effort",
    "routing-policy",
}
_NEVER_FLAGS = {"config", "redis", "prefix", "spec", "prompt-file"}
_KINDS = {"review", "build", "spec", "report"}
_ROLES = {
    "review": {"code-reviewer", "security-auditor"},
    "build": {"developer"},
    "spec": {"code-reviewer", "security-auditor"},
    "report": {"code-reviewer", "security-auditor"},
}
_STATES = {"queued", "running", "done", "failed", "cancelled"}
_EFFORTS = {"off", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"}


class QueueRefused(ValueError):
    """The public queue boundary refused the request."""


@dataclasses.dataclass(frozen=True)
class QueueContract:
    agent_ids: tuple[str, ...]
    prompt_cap_bytes: int
    command_cap_bytes: int
    header_cap_bytes: int
    output_cap_bytes: int
    prompt_ingress_timeout_seconds: float
    frame_timeout_seconds: float
    connect_timeout_seconds: float
    queue_timeout_seconds: float
    response_timeout_seconds: float
    ssh_account: str
    socket_root: str
    prompt_host_root: str
    prompt_runtime_root: str
    queue_library_root: str
    queue_redis_timeout_ms: int
    queue_command: tuple[str, ...]
    exact_command: tuple[str, ...]
    exact_bridge_path: str


@dataclasses.dataclass(frozen=True)
class QueueRequest:
    identity: str
    argv: tuple[str, ...]
    prompt: bytes = b""

    @property
    def verb(self) -> str:
        return self.argv[0]


@dataclasses.dataclass(frozen=True)
class QueueResponse:
    exit_code: int
    stdout: bytes = b""
    stderr: bytes = b""


def _bounded_number(value: Any, name: str, minimum: float, maximum: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise QueueRefused(f"contract {name} must be numeric")
    number = float(value)
    if not minimum <= number <= maximum:
        raise QueueRefused(
            f"contract {name} must be between {minimum:g} and {maximum:g}"
        )
    return number


def _bounded_integer(value: Any, name: str, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise QueueRefused(f"contract {name} must be an integer")
    if not minimum <= value <= maximum:
        raise QueueRefused(f"contract {name} must be between {minimum} and {maximum}")
    return value


def contract_from_document(value: Any) -> QueueContract:
    if not isinstance(value, dict) or value.get("schema") != SCHEMA_CONTRACT:
        raise QueueRefused(f"queue host contract schema must be {SCHEMA_CONTRACT}")
    identities = value.get("agent_ids")
    if (
        not isinstance(identities, list)
        or not identities
        or len(identities) > 32
        or not all(
            isinstance(identity, str) and _IDENTITY_RE.fullmatch(identity)
            for identity in identities
        )
        or len(set(identities)) != len(identities)
    ):
        raise QueueRefused("contract agent_ids must be unique safe agent identities")
    limits = value.get("limits")
    if not isinstance(limits, dict):
        raise QueueRefused("contract limits must be an object")
    prompt_cap = _bounded_integer(
        limits.get("prompt_cap_bytes"),
        "prompt_cap_bytes",
        1,
        ABSOLUTE_PROMPT_CAP,
    )
    command_cap = _bounded_integer(
        limits.get("command_cap_bytes"), "command_cap_bytes", 256, 64 * 1024
    )
    header_cap = _bounded_integer(
        limits.get("header_cap_bytes"), "header_cap_bytes", 1024, 64 * 1024
    )
    output_cap = _bounded_integer(
        limits.get("output_cap_bytes"),
        "output_cap_bytes",
        64 * 1024,
        ABSOLUTE_OUTPUT_CAP,
    )
    prompt_timeout = _bounded_number(
        limits.get("prompt_ingress_timeout_seconds"),
        "prompt_ingress_timeout_seconds",
        1,
        120,
    )
    frame_timeout = _bounded_number(
        limits.get("frame_timeout_seconds"), "frame_timeout_seconds", 1, 120
    )
    connect_timeout = _bounded_number(
        limits.get("connect_timeout_seconds"), "connect_timeout_seconds", 1, 30
    )
    queue_timeout = _bounded_number(
        limits.get("queue_timeout_seconds"), "queue_timeout_seconds", 1, 300
    )
    response_timeout = _bounded_number(
        limits.get("response_timeout_seconds"),
        "response_timeout_seconds",
        queue_timeout * 2,
        queue_timeout * 2 + 120,
    )
    ssh_account = value.get("ssh_account")
    socket_root = value.get("socket_root")
    prompt_host_root = value.get("prompt_host_root")
    prompt_runtime_root = value.get("prompt_runtime_root")
    queue_library_root = value.get("queue_library_root")
    queue_redis_timeout_ms = _bounded_integer(
        value.get("queue_redis_timeout_ms"),
        "queue_redis_timeout_ms",
        100,
        30_000,
    )
    queue_command = value.get("queue_command")
    exact_command = value.get("exact_command")
    exact_bridge_path = value.get("exact_bridge_path")
    if not isinstance(ssh_account, str) or not re.fullmatch(
        r"[a-z_][a-z0-9_-]{0,30}", ssh_account
    ):
        raise QueueRefused("contract ssh_account is invalid")
    for name, path in (
        ("socket_root", socket_root),
        ("prompt_host_root", prompt_host_root),
        ("prompt_runtime_root", prompt_runtime_root),
        ("queue_library_root", queue_library_root),
        ("exact_bridge_path", exact_bridge_path),
    ):
        if (
            not isinstance(path, str)
            or not path.startswith("/")
            or os.path.normpath(path) != path
            or path == "/"
        ):
            raise QueueRefused(
                f"contract {name} must be an absolute normalized path below /"
            )
    socket_root = str(socket_root)
    prompt_host_root = str(prompt_host_root)
    prompt_runtime_root = str(prompt_runtime_root)
    queue_library_root = str(queue_library_root)
    if not _LIBRARY_ROOT_RE.fullmatch(
        queue_library_root
    ) or queue_library_root.startswith("//"):
        raise QueueRefused(
            "contract queue_library_root contains unsupported path characters"
        )
    exact_bridge_path = str(exact_bridge_path)
    if (
        not isinstance(queue_command, list)
        or not queue_command
        or not all(
            isinstance(token, str)
            and token
            and "\x00" not in token
            and "\n" not in token
            for token in queue_command
        )
    ):
        raise QueueRefused("contract queue_command is invalid")
    if not queue_command[0].startswith("/"):
        raise QueueRefused("contract queue_command executable must be absolute")
    if (
        not isinstance(exact_command, list)
        or not exact_command
        or not all(
            isinstance(token, str)
            and token
            and "\x00" not in token
            and "\n" not in token
            for token in exact_command
        )
        or not exact_command[0].startswith("/")
    ):
        raise QueueRefused("contract exact_command is invalid")
    return QueueContract(
        agent_ids=tuple(identities),
        prompt_cap_bytes=prompt_cap,
        command_cap_bytes=command_cap,
        header_cap_bytes=header_cap,
        output_cap_bytes=output_cap,
        prompt_ingress_timeout_seconds=prompt_timeout,
        frame_timeout_seconds=frame_timeout,
        connect_timeout_seconds=connect_timeout,
        queue_timeout_seconds=queue_timeout,
        response_timeout_seconds=response_timeout,
        ssh_account=ssh_account,
        socket_root=socket_root,
        prompt_host_root=prompt_host_root,
        prompt_runtime_root=prompt_runtime_root,
        queue_library_root=queue_library_root,
        queue_redis_timeout_ms=queue_redis_timeout_ms,
        queue_command=tuple(queue_command),
        exact_command=tuple(exact_command),
        exact_bridge_path=exact_bridge_path,
    )


def load_contract(path: str) -> QueueContract:
    if (
        not os.path.isabs(path)
        or os.path.realpath(path) != path
        or os.path.islink(path)
    ):
        raise QueueRefused("contract path must be absolute and nonsymlinked")
    try:
        info = os.lstat(path)
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) & 0o022:
            raise QueueRefused(
                "contract must be a regular file that is not group/world writable"
            )
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise QueueRefused(f"cannot read queue host contract: {error}") from error
    return contract_from_document(value)


def validate_identity(identity: str, contract: QueueContract) -> str:
    if not _IDENTITY_RE.fullmatch(identity) or identity not in contract.agent_ids:
        raise QueueRefused("identity is not an exact PM queue identity")
    return identity


def _validate_prompt(prompt: bytes, expected: bool, contract: QueueContract) -> bytes:
    if not expected:
        if prompt:
            raise QueueRefused("prompt bytes require --prompt-stdin")
        return b""
    if not prompt:
        raise QueueRefused("--prompt-stdin requires non-empty prompt text")
    if len(prompt) > contract.prompt_cap_bytes:
        raise QueueRefused(f"prompt exceeds the {contract.prompt_cap_bytes}-byte limit")
    if b"\x00" in prompt:
        raise QueueRefused("prompt text may not contain NUL")
    try:
        prompt.decode("utf-8")
    except UnicodeDecodeError as error:
        raise QueueRefused("prompt text must be valid UTF-8") from error
    return prompt


def _value_problem(name: str, value: str) -> str | None:
    if not value or len(value) > 2080:
        return f"--{name} has an invalid length"
    if name == "kind" and value not in _KINDS:
        return "--kind is not supported"
    if name == "role" and value not in {
        role for roles in _ROLES.values() for role in roles
    }:
        return "--role is not supported"
    if name == "repo" and (len(value) > 200 or not _REPO_RE.fullmatch(value)):
        return "--repo must be OWNER/NAME"
    if name == "pr" and (
        not value.isdigit() or value.startswith("0") or len(value) > 10
    ):
        return "--pr must be a positive integer of at most ten digits"
    if name == "head" and not _SHA_RE.fullmatch(value):
        return "--head must be a 7-40 character lowercase Git SHA"
    if name == "source-sha" and not _FULL_SHA_RE.fullmatch(value):
        return "--source-sha must be a full lowercase Git SHA"
    if name in {"base", "branch"}:
        cap = 200 if name == "base" else 120
        if (
            len(value) > cap
            or not _BRANCH_RE.fullmatch(value)
            or ".." in value.split("/")
        ):
            return f"--{name} is invalid"
    if name == "endpoint" and not _ENDPOINT_RE.fullmatch(value):
        return "--endpoint is invalid"
    if name == "priority":
        if not value.isdigit() or not 0 <= int(value) <= 100:
            return "--priority must be 0-100"
    if name == "task" and (not value.isdigit() or len(value) > 10):
        return "--task must be an integer of at most ten digits"
    if name == "max-tokens" and (not value.isdigit() or int(value) < 1):
        return "--max-tokens must be a positive integer"
    if name == "timeout" and not re.fullmatch(r"[1-9][0-9]{0,8}(?:s|m|h)?", value):
        return "--timeout is invalid"
    if name == "tag" and not _TAG_RE.fullmatch(value):
        return "--tag is invalid"
    if name == "backend" and value not in {"pi", "codex"}:
        return "--backend is invalid"
    if name == "model" and not _MODEL_RE.fullmatch(value):
        return "--model is invalid"
    if name == "effort" and value not in _EFFORTS:
        return "--effort is invalid"
    if name == "routing-policy" and value not in {"pinned", "flexible"}:
        return "--routing-policy is invalid"
    return None


def _parse_flags(
    tokens: Sequence[str], *, value_flags: set[str], bool_flags: set[str]
) -> tuple[list[str], dict[str, str | bool], list[str]]:
    normalized: list[str] = []
    values: dict[str, str | bool] = {}
    positional: list[str] = []
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if not token.startswith("--"):
            positional.append(token)
            index += 1
            continue
        raw = token[2:]
        if not raw:
            raise QueueRefused("bare -- is not accepted")
        name, equals, inline = raw.partition("=")
        if name in _NEVER_FLAGS:
            raise QueueRefused(f"--{name} may not cross the queue-only boundary")
        if name in values:
            raise QueueRefused(f"duplicate --{name} is not accepted")
        if name in bool_flags:
            if equals:
                raise QueueRefused(f"--{name} does not take a value")
            values[name] = True
            normalized.append(f"--{name}")
            index += 1
            continue
        if name not in value_flags:
            raise QueueRefused(f"unknown or disallowed option --{name}")
        if equals:
            value = inline
        else:
            index += 1
            if index >= len(tokens) or tokens[index].startswith("--"):
                raise QueueRefused(f"--{name} needs a value")
            value = tokens[index]
        problem = _value_problem(name, value)
        if problem:
            raise QueueRefused(problem)
        values[name] = value
        normalized.extend((f"--{name}", value))
        index += 1
    return normalized, values, positional


def parse_original_command(
    identity: str,
    original: str,
    prompt: bytes = b"",
    *,
    contract: QueueContract,
) -> QueueRequest:
    """Parse SSH_ORIGINAL_COMMAND without invoking shell syntax."""
    validate_identity(identity, contract)
    encoded = original.encode("utf-8", "strict")
    if not encoded or len(encoded) > contract.command_cap_bytes:
        raise QueueRefused("command is empty or too long")
    if not _RAW_COMMAND_RE.fullmatch(original):
        raise QueueRefused(
            "command contains quoting, controls, or shell metacharacters"
        )
    tokens = original.strip().split()
    if tokens and tokens[0] in {"oneshot-queue", "/opt/oneshot/scripts/oneshot-queue"}:
        tokens = tokens[1:]
    if not tokens:
        raise QueueRefused("a queue verb is required")
    verb, rest = tokens[0], tokens[1:]
    if verb not in {"add", "ls", "show", "cancel"}:
        raise QueueRefused("only add, ls, show, and cancel are available")

    if verb == "add":
        normalized, values, positional = _parse_flags(
            rest,
            value_flags=_ADD_VALUE_FLAGS,
            bool_flags={"prompt-stdin", "json"},
        )
        if positional:
            raise QueueRefused("add does not accept positional arguments")
        has_prompt = values.get("prompt-stdin") is True
        prompt = _validate_prompt(prompt, has_prompt, contract)
        normalized = [part for part in normalized if part != "--prompt-stdin"]
        kind = str(values.get("kind", "review"))
        role = values.get("role")
        if role and role not in _ROLES[kind]:
            raise QueueRefused(f"role {role} cannot run a {kind} job")
        if kind in {"build", "spec", "report"} and not has_prompt:
            raise QueueRefused(f"a {kind} job requires --prompt-stdin")
        if (
            kind == "review"
            and not has_prompt
            and not (values.get("repo") and values.get("pr"))
        ):
            raise QueueRefused("a review requires repo+pr or --prompt-stdin")
        if kind == "build" and not all(
            values.get(name) for name in ("repo", "base", "branch")
        ):
            raise QueueRefused("a build requires --repo, --base, and --branch")
        if values.get("backend") == "codex" and not all(
            values.get(name) for name in ("model", "effort")
        ):
            raise QueueRefused("the codex backend requires --model and --effort")
        return QueueRequest(identity, tuple([verb, *normalized]), prompt)

    if prompt:
        raise QueueRefused("prompt bytes are accepted only by add --prompt-stdin")
    if verb == "ls":
        normalized, values, positional = _parse_flags(
            rest, value_flags={"state"}, bool_flags={"json"}
        )
        if positional:
            raise QueueRefused("ls does not accept positional arguments")
        if "state" in values:
            states = str(values["state"]).split(",")
            if (
                not states
                or any(state not in _STATES for state in states)
                or len(set(states)) != len(states)
            ):
                raise QueueRefused("--state contains an invalid or duplicate state")
        return QueueRequest(identity, tuple([verb, *normalized]))

    allowed_bool = {"json"} if verb == "show" else set()
    normalized, _values, positional = _parse_flags(
        rest, value_flags=set(), bool_flags=allowed_bool
    )
    if len(positional) != 1 or not _JOB_ID_RE.fullmatch(positional[0]):
        raise QueueRefused(f"{verb} requires one exact queue job id")
    return QueueRequest(identity, tuple([verb, positional[0], *normalized]))


def validate_structured_request(
    request: QueueRequest, contract: QueueContract
) -> QueueRequest:
    """Repeat public validation for an already framed request in the delegate."""
    command = " ".join(request.argv)
    if request.prompt:
        command += " --prompt-stdin"
    reparsed = parse_original_command(
        request.identity, command, request.prompt, contract=contract
    )
    if reparsed != request:
        raise QueueRefused("request is not in canonical form")
    return request


def read_prompt_input(fd: int, contract: QueueContract) -> bytes:
    """Read prompt stdin under one total deadline, including the wait for EOF."""
    data = bytearray()
    deadline = time.monotonic() + contract.prompt_ingress_timeout_seconds
    selector = selectors.DefaultSelector()
    was_blocking = os.get_blocking(fd)
    try:
        os.set_blocking(fd, False)
        selector.register(fd, selectors.EVENT_READ)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise QueueRefused("prompt input did not finish before its deadline")
            if not selector.select(remaining):
                raise QueueRefused("prompt input did not finish before its deadline")
            room = contract.prompt_cap_bytes + 1 - len(data)
            chunk = os.read(fd, min(65536, room))
            if not chunk:
                return bytes(data)
            data.extend(chunk)
            if len(data) > contract.prompt_cap_bytes:
                raise QueueRefused(
                    f"prompt exceeds the {contract.prompt_cap_bytes}-byte limit"
                )
    finally:
        selector.close()
        os.set_blocking(fd, was_blocking)


def _recv_chunk(sock: socket.socket, size: int, deadline: float) -> bytes:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise QueueRefused("frame did not finish before its deadline")
    sock.settimeout(remaining)
    try:
        return sock.recv(size)
    except TimeoutError as error:
        raise QueueRefused("frame did not finish before its deadline") from error


def _recv_line(sock: socket.socket, cap: int, deadline: float) -> bytes:
    data = bytearray()
    while len(data) <= cap:
        chunk = _recv_chunk(sock, 1, deadline)
        if not chunk:
            raise QueueRefused("connection closed before the frame header")
        if chunk == b"\n":
            return bytes(data)
        data.extend(chunk)
    raise QueueRefused("frame header is too large")


def _recv_exact(sock: socket.socket, length: int, cap: int, deadline: float) -> bytes:
    if length < 0 or length > cap:
        raise QueueRefused("frame payload length is invalid")
    data = bytearray()
    while len(data) < length:
        chunk = _recv_chunk(sock, length - len(data), deadline)
        if not chunk:
            raise QueueRefused("connection closed before the frame payload")
        data.extend(chunk)
    return bytes(data)


def send_request(
    sock: socket.socket, request: QueueRequest, contract: QueueContract
) -> None:
    header = json.dumps(
        {
            "schema": SCHEMA_REQUEST,
            "identity": request.identity,
            "argv": list(request.argv),
            "prompt_bytes": len(request.prompt),
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    if len(header) > contract.header_cap_bytes:
        raise QueueRefused("request header is too large")
    sock.sendall(header + b"\n" + request.prompt)


def receive_request(sock: socket.socket, contract: QueueContract) -> QueueRequest:
    deadline = time.monotonic() + contract.frame_timeout_seconds
    try:
        raw = json.loads(_recv_line(sock, contract.header_cap_bytes, deadline))
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise QueueRefused("request header is not valid JSON") from error
    if not isinstance(raw, dict) or raw.get("schema") != SCHEMA_REQUEST:
        raise QueueRefused("request schema is invalid")
    identity = raw.get("identity")
    argv = raw.get("argv")
    prompt_bytes = raw.get("prompt_bytes")
    if (
        not isinstance(identity, str)
        or not isinstance(argv, list)
        or not argv
        or not all(isinstance(value, str) for value in argv)
    ):
        raise QueueRefused("request identity or argv is invalid")
    if (
        not isinstance(prompt_bytes, int)
        or not 0 <= prompt_bytes <= contract.prompt_cap_bytes
    ):
        raise QueueRefused("request prompt length is invalid")
    return validate_structured_request(
        QueueRequest(
            identity,
            tuple(argv),
            _recv_exact(sock, prompt_bytes, contract.prompt_cap_bytes, deadline),
        ),
        contract,
    )


def send_response(
    sock: socket.socket, response: QueueResponse, contract: QueueContract
) -> None:
    stdout = response.stdout[: contract.output_cap_bytes]
    stderr = response.stderr[: contract.output_cap_bytes]
    header = json.dumps(
        {
            "schema": SCHEMA_RESPONSE,
            "exit_code": response.exit_code,
            "stdout_bytes": len(stdout),
            "stderr_bytes": len(stderr),
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    sock.sendall(header + b"\n" + stdout + stderr)


def receive_response(sock: socket.socket, contract: QueueContract) -> QueueResponse:
    deadline = time.monotonic() + contract.response_timeout_seconds
    try:
        raw = json.loads(_recv_line(sock, contract.header_cap_bytes, deadline))
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise QueueRefused("response header is not valid JSON") from error
    if not isinstance(raw, dict) or raw.get("schema") != SCHEMA_RESPONSE:
        raise QueueRefused("response schema is invalid")
    exit_code = raw.get("exit_code")
    stdout_bytes = raw.get("stdout_bytes")
    stderr_bytes = raw.get("stderr_bytes")
    if not isinstance(exit_code, int) or not 0 <= exit_code <= 255:
        raise QueueRefused("response exit code is invalid")
    if not isinstance(stdout_bytes, int) or not isinstance(stderr_bytes, int):
        raise QueueRefused("response lengths are invalid")
    stdout = _recv_exact(sock, stdout_bytes, contract.output_cap_bytes, deadline)
    stderr = _recv_exact(sock, stderr_bytes, contract.output_cap_bytes, deadline)
    return QueueResponse(exit_code, stdout, stderr)


def socket_path(identity: str, contract: QueueContract) -> str:
    validate_identity(identity, contract)
    root = os.path.abspath(contract.socket_root)
    if (
        root != contract.socket_root
        or root == "/"
        or os.path.realpath(root) != root
        or os.path.islink(root)
    ):
        raise QueueRefused("delegate socket root must be an absolute nonsymlink path")
    return os.path.join(root, f"{identity}.sock")


def _check_private_directory(path: str, *, create: bool = False) -> None:
    if not os.path.isabs(path) or os.path.realpath(path) != path:
        raise QueueRefused(
            f"private directory is not an absolute physical path: {path}"
        )
    if create:
        os.makedirs(path, mode=0o700, exist_ok=True)
    info = os.lstat(path)
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) != 0o700
    ):
        raise QueueRefused(
            f"private directory must be a 0700 directory owned by the delegate: {path}"
        )


def stage_prompt(
    prompt: bytes, *, identity: str, contract: QueueContract
) -> tuple[str, str, bool]:
    """Store prompt bytes under a content-addressed, per-PM private path."""
    validate_identity(identity, contract)
    _validate_prompt(prompt, True, contract)
    host_root = contract.prompt_host_root
    runtime_root = contract.prompt_runtime_root
    if (
        not os.path.isabs(runtime_root)
        or os.path.normpath(runtime_root) != runtime_root
        or runtime_root == "/"
    ):
        raise QueueRefused("runtime prompt root must be an absolute normalized path")
    _check_private_directory(host_root, create=True)
    identity_root = os.path.join(host_root, identity)
    _check_private_directory(identity_root, create=True)
    digest = hashlib.sha256(prompt).hexdigest()
    name = f"prompt-{digest}.md"
    host_path = os.path.join(identity_root, name)
    runtime_path = os.path.join(runtime_root, identity, name)
    created = False
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(host_path, flags, 0o600)
    except FileExistsError:
        descriptor = os.open(host_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(descriptor, "rb", closefd=True) as handle:
            info = os.fstat(handle.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.geteuid()
            ):
                raise QueueRefused(
                    "existing prompt object is not a private regular file"
                )
            existing = handle.read(contract.prompt_cap_bytes + 1)
        if existing != prompt:
            raise QueueRefused(
                "content-addressed prompt file does not match its digest"
            )
    else:
        created = True
        with os.fdopen(descriptor, "wb", closefd=True) as handle:
            handle.write(prompt)
            handle.flush()
            os.fsync(handle.fileno())
    return host_path, runtime_path, created


def read_trusted_source(path: str, cap: int = 64 * 1024) -> bytes:
    if (
        not os.path.isabs(path)
        or os.path.realpath(path) != path
        or os.path.islink(path)
    ):
        raise QueueRefused("exact bridge path must be absolute and nonsymlinked")
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    with os.fdopen(descriptor, "rb", closefd=True) as handle:
        info = os.fstat(handle.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or stat.S_IMODE(info.st_mode) & 0o022
            or info.st_size > cap
        ):
            raise QueueRefused(
                "exact bridge must be a bounded regular file that is not group/world writable"
            )
        return handle.read(cap + 1)


def _bounded_process(
    argv: Sequence[str],
    *,
    timeout_seconds: float,
    output_cap: int,
    env: dict[str, str],
    stdin_data: bytes | None = None,
) -> QueueResponse:
    # The queue prefix is trusted provisioning config; request argv passed public validation twice.
    process = subprocess.Popen(  # nosec B603
        list(argv),
        stdin=subprocess.PIPE if stdin_data is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        shell=False,
        close_fds=True,
        start_new_session=True,
        env=env,
    )
    if process.stdout is None or process.stderr is None:
        raise RuntimeError("subprocess pipes were not created")
    if stdin_data is not None:
        if process.stdin is None:
            raise RuntimeError("subprocess stdin pipe was not created")
        try:
            process.stdin.write(stdin_data)
            process.stdin.flush()
        except BrokenPipeError:
            pass
        finally:
            process.stdin.close()
    selector = selectors.DefaultSelector()
    for stream, name in ((process.stdout, "stdout"), (process.stderr, "stderr")):
        os.set_blocking(stream.fileno(), False)
        selector.register(stream, selectors.EVENT_READ, name)
    captured = {"stdout": bytearray(), "stderr": bytearray()}
    deadline = time.monotonic() + timeout_seconds
    overflow = False
    try:
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            for key, _events in selector.select(min(remaining, 0.25)):
                chunk = os.read(key.fd, 65536)
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                target = captured[key.data]
                room = output_cap - len(target)
                target.extend(chunk[: max(room, 0)])
                if len(chunk) > room:
                    overflow = True
                    raise BufferError
        return_code = process.wait(timeout=max(deadline - time.monotonic(), 0.01))
    except (TimeoutError, subprocess.TimeoutExpired):
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=2)
        return QueueResponse(
            EXIT_UNAVAILABLE,
            bytes(captured["stdout"]),
            b"pm-queue: delegate command timed out\n",
        )
    except BufferError:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=2)
        return QueueResponse(
            EXIT_REFUSED,
            bytes(captured["stdout"]),
            b"pm-queue: queue output exceeded the adapter limit\n",
        )
    finally:
        selector.close()
        process.stdout.close()
        process.stderr.close()
    if overflow:
        return QueueResponse(
            EXIT_REFUSED,
            bytes(captured["stdout"]),
            b"pm-queue: queue output exceeded the adapter limit\n",
        )
    return QueueResponse(
        return_code, bytes(captured["stdout"]), bytes(captured["stderr"])
    )


def delegate_environment(source: dict[str, str] | None = None) -> dict[str, str]:
    """Keep only rootless-runtime variables supplied by the trusted service unit."""
    source_env = os.environ if source is None else source
    allowed = (
        "HOME",
        "USER",
        "LOGNAME",
        "XDG_RUNTIME_DIR",
        "DBUS_SESSION_BUS_ADDRESS",
        "CONTAINERS_CONF",
        "CONTAINERS_STORAGE_CONF",
    )
    result = {name: source_env[name] for name in allowed if source_env.get(name)}
    result["PATH"] = "/usr/local/bin:/usr/bin:/bin"
    result["LANG"] = "C.UTF-8"
    result["LC_ALL"] = "C.UTF-8"
    return result


def execute_request(
    request: QueueRequest,
    *,
    configured_identity: str,
    contract: QueueContract,
    env: dict[str, str] | None = None,
) -> QueueResponse:
    validate_structured_request(request, contract)
    if request.identity != validate_identity(configured_identity, contract):
        raise QueueRefused("request identity does not match the selected delegate")
    process_env = delegate_environment(env)

    if request.verb in {"show", "cancel"}:
        bridge = read_trusted_source(contract.exact_bridge_path)
        return _bounded_process(
            [
                *contract.exact_command,
                contract.queue_library_root,
                str(contract.queue_redis_timeout_ms),
                *request.argv,
            ],
            timeout_seconds=contract.queue_timeout_seconds,
            output_cap=contract.output_cap_bytes,
            env=process_env,
            stdin_data=bridge,
        )

    argv = [*contract.queue_command, *request.argv]
    if request.prompt:
        _staged_path, runtime_path, _created = stage_prompt(
            request.prompt, identity=request.identity, contract=contract
        )
        argv.extend(("--prompt-file", runtime_path))
    # Once execution starts, every nonzero/timeout/output failure is uncertain: the
    # queue may have committed before the client lost its result.  Keep the
    # content-addressed prompt until queue-owner retention proves it unreferenced.
    return _bounded_process(
        argv,
        timeout_seconds=contract.queue_timeout_seconds,
        output_cap=contract.output_cap_bytes,
        env=process_env,
    )


def peer_uid(connection: socket.socket) -> int:
    if not hasattr(socket, "SO_PEERCRED"):
        raise QueueRefused("peer credentials are unavailable")
    raw = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
    _pid, uid, _gid = struct.unpack("3i", raw)
    return uid


def resolve_user_uid(user: str) -> int:
    if not user or any(character in user for character in "\x00\r\n:/"):
        raise QueueRefused("delegate client user is invalid")
    try:
        return pwd.getpwnam(user).pw_uid
    except KeyError as error:
        raise QueueRefused("delegate client user does not exist") from error
