"""Command line entrypoint."""

from __future__ import annotations

import argparse
import ipaddress
import os


# Embeddings are opt-in for open-source installs: if no service URL is
# configured, the backend resolver uses the deterministic local hash fallback.
DEFAULT_EMBEDDING_BASE_URL = ""
DEFAULT_EMBEDDING_MODEL = "BAAI/bge-m3"


def _add_embedding_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--embedding-backend",
        default=None,
        choices=["auto", "http", "hash"],
        help="Embedding backend. Defaults to auto (http when a service is configured).",
    )
    parser.add_argument(
        "--embedding-base-url",
        default=DEFAULT_EMBEDDING_BASE_URL,
        help="OpenAI-compatible embedding service base URL. Defaults to disabled.",
    )
    parser.add_argument(
        "--embedding-model",
        default=DEFAULT_EMBEDDING_MODEL,
        help="Embedding model id served by the embedding service.",
    )
    parser.add_argument(
        "--require-remote",
        action="store_true",
        help="Fail closed: never silently fall back to hash; refuse to start if the "
        "embedding service is unreachable. Recommended for production deployments.",
    )


def _apply_embedding_env(args: argparse.Namespace) -> None:
    """Translate embedding flags into env, without clobbering explicit env."""

    if args.embedding_backend:
        os.environ["BRAIN_EMBEDDING_BACKEND"] = args.embedding_backend
    if (
        args.embedding_base_url
        and not os.getenv("BRAIN_EMBEDDING_BASE_URL")
        and not os.getenv("BRAIN_EMBEDDING_ENDPOINT")
    ):
        os.environ["BRAIN_EMBEDDING_BASE_URL"] = args.embedding_base_url
    if args.embedding_model and not os.getenv("BRAIN_EMBEDDING_MODEL"):
        os.environ["BRAIN_EMBEDDING_MODEL"] = args.embedding_model
    if getattr(args, "require_remote", False):
        os.environ["BRAIN_EMBEDDING_REQUIRE_REMOTE"] = "1"


def _preflight_embedding() -> None:
    """Probe the embedding service before serving so degradation is not silent.

    With ``--require-remote`` (or BRAIN_EMBEDDING_REQUIRE_REMOTE=1) an
    unreachable service is fatal: refusing to start beats silently embedding
    every query with hash and returning zero hits store-wide.
    """

    from brain_notepad.embeddings import embed_text_http, resolve_backend

    if resolve_backend() != "http":
        return
    require_remote = os.getenv("BRAIN_EMBEDDING_REQUIRE_REMOTE") == "1"
    try:
        embed_text_http("preflight")
        print("[brain] embedding service preflight OK")
    except Exception as exc:  # noqa: BLE001 - surface any failure to the operator
        message = f"[brain] embedding service preflight FAILED: {exc}"
        if require_remote:
            print(message + " — refusing to start (require-remote set)")
            raise SystemExit(2)
        print(message + " — starting anyway; queries DEGRADE to hash until it recovers")


def _print_backend_banner() -> None:
    from brain_notepad.embeddings import embedding_backend_info

    info = embedding_backend_info()
    print(
        f"[brain] embedding backend={info['backend']} model={info['model']} "
        f"service={info['service'] or '-'}"
    )
    if info["degraded"]:
        print(
            "[brain] WARNING: using DEGRADED local hash embeddings — semantic recall "
            "will be poor. Set --embedding-base-url / BRAIN_EMBEDDING_BASE_URL."
        )


def _add_storage_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--db", default=os.getenv("BRAIN_NOTEPAD_DB") or "brain-notepad.sqlite3")
    parser.add_argument(
        "--content-root",
        default=os.getenv("BRAIN_NOTEPAD_CONTENT_ROOT") or None,
        help="Directory containing raw markdown source files. Defaults to a sibling of the database.",
    )


def _is_loopback(host: str) -> bool:
    """Only allow the local hostname and literal loopback addresses by default."""
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return host.lower() == "localhost"


def main() -> None:
    parser = argparse.ArgumentParser(prog="brain-notepad")
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="Run the API and web UI")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8787)
    _add_storage_args(serve)
    _add_embedding_args(serve)

    reembed = sub.add_parser("reembed", help="Re-embed pages with the configured backend (migration)")
    _add_storage_args(reembed)
    reembed.add_argument("--source", default=None, help="Limit to one source id")
    reembed.add_argument("--force", action="store_true", help="Re-embed every page, not just stale/mismatched ones")
    reembed.add_argument("--batch-size", type=int, default=32)
    _add_embedding_args(reembed)

    args = parser.parse_args()

    if args.command == "serve":
        if not _is_loopback(args.host) and not os.getenv("BRAIN_API_TOKEN", "").strip():
            parser.error("Set BRAIN_API_TOKEN before listening outside loopback.")
        _apply_embedding_env(args)
        _print_backend_banner()
        _preflight_embedding()
        import uvicorn

        from brain_notepad.api import create_app

        uvicorn.run(create_app(args.db, content_root=args.content_root), host=args.host, port=args.port)
    elif args.command == "reembed":
        _apply_embedding_env(args)
        _print_backend_banner()
        _preflight_embedding()
        from brain_notepad.store import BrainStore

        store = BrainStore(args.db, content_root=args.content_root)
        count = store.ensure_embeddings(source_id=args.source, force=args.force, batch_size=args.batch_size)
        store.close()
        print(f"[brain] re-embedded {count} page(s)")


if __name__ == "__main__":
    main()
