#!/usr/bin/env python3
"""OpenSSH forced command for the PM one-shot queue boundary."""

from __future__ import annotations

import argparse
import os
import socket
import sys

from pm_queue_host import (
    EXIT_REFUSED,
    EXIT_UNAVAILABLE,
    QueueRefused,
    load_contract,
    parse_original_command,
    read_prompt_input,
    receive_response,
    send_request,
    socket_path,
)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(add_help=False)
    result.add_argument("--identity", required=True)
    result.add_argument("--contract", required=True)
    return result


def main(argv: list[str] | None = None) -> int:
    try:
        args = parser().parse_args(argv)
        contract = load_contract(args.contract)
        original = os.environ.get("SSH_ORIGINAL_COMMAND", "")
        wants_prompt = "--prompt-stdin" in original.split()
        prompt = (
            read_prompt_input(sys.stdin.fileno(), contract) if wants_prompt else b""
        )
        request = parse_original_command(
            args.identity, original, prompt, contract=contract
        )
        target = socket_path(args.identity, contract)
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(contract.connect_timeout_seconds)
        try:
            connection.connect(target)
            connection.settimeout(contract.response_timeout_seconds)
            send_request(connection, request, contract)
            connection.shutdown(socket.SHUT_WR)
            response = receive_response(connection, contract)
        finally:
            connection.close()
        sys.stdout.buffer.write(response.stdout)
        sys.stderr.buffer.write(response.stderr)
        return response.exit_code
    except QueueRefused as error:
        print(f"pm-queue: refused: {error}", file=sys.stderr)
        return EXIT_REFUSED
    except (OSError, TimeoutError) as error:
        print(f"pm-queue: delegate unavailable: {error}", file=sys.stderr)
        return EXIT_UNAVAILABLE


if __name__ == "__main__":
    raise SystemExit(main())
