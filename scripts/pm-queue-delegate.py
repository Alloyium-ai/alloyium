#!/usr/bin/env python3
"""Rootless service delegate for validated PM queue requests."""

from __future__ import annotations

import argparse
import socket
import sys

from pm_queue_host import (
    EXIT_REFUSED,
    QueueRefused,
    QueueResponse,
    execute_request,
    load_contract,
    peer_uid,
    receive_request,
    resolve_user_uid,
    send_response,
    validate_identity,
)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--identity", required=True)
    result.add_argument("--contract", required=True)
    result.add_argument("--listen-fd", type=int, default=3)
    return result


def serve_connection(connection, args, allowed_uid, contract) -> None:
    try:
        connection.settimeout(contract.frame_timeout_seconds)
        if peer_uid(connection) != allowed_uid:
            raise QueueRefused("delegate peer uid is not authorized")
        request = receive_request(connection, contract)
        response = execute_request(
            request,
            configured_identity=args.identity,
            contract=contract,
        )
    except QueueRefused as error:
        response = QueueResponse(
            EXIT_REFUSED, stderr=f"pm-queue: refused: {error}\n".encode()
        )
    except Exception:
        # The journal receives the local traceback.  The client receives no host detail.
        print("pm-queue delegate: internal failure", file=sys.stderr)
        response = QueueResponse(
            EXIT_REFUSED, stderr=b"pm-queue: delegate refused the request\n"
        )
    try:
        connection.settimeout(contract.frame_timeout_seconds)
        send_response(connection, response, contract)
    except OSError:
        pass


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        contract = load_contract(args.contract)
        validate_identity(args.identity, contract)
        allowed_uid = resolve_user_uid(contract.ssh_account)
        listener = socket.socket(fileno=args.listen_fd)
        if listener.family != socket.AF_UNIX or listener.type & socket.SOCK_STREAM == 0:
            raise QueueRefused(
                "systemd did not provide the expected Unix stream socket"
            )
    except QueueRefused as error:
        print(f"pm-queue delegate: {error}", file=sys.stderr)
        return EXIT_REFUSED

    while True:
        connection, _address = listener.accept()
        with connection:
            serve_connection(connection, args, allowed_uid, contract)


if __name__ == "__main__":
    raise SystemExit(main())
