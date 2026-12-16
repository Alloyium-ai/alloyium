"""Prepare or explicitly start one detached, bounded historical EMA research job."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

SCHEMA = "alloyium.ema.research-job.v1"
REQUIRED = {"work_root", "lake_root", "image_digest", "catalog", "source", "symbols", "start", "end",
            "cpus", "memory_bytes", "threads", "max_seconds", "max_files", "max_rows", "max_bytes",
            "taker_bps", "slippage_bps", "cost_scenario", "threshold"}


def validate_config(value: dict[str, Any]) -> dict[str, Any]:
    """Require explicit paths, immutable image identity, and a small CPU research budget."""
    if set(value) != REQUIRED:
        raise ValueError("launcher_contract_fields")
    for key in ("work_root", "lake_root"):
        path = Path(value[key])
        if not path.is_absolute() or path.is_symlink() or path.resolve() != path or not path.is_dir():
            raise ValueError("launcher_path")
    work, lake = Path(value["work_root"]), Path(value["lake_root"])
    if work.is_relative_to(lake) or lake.is_relative_to(work):
        raise ValueError("launcher_source_boundary")
    catalog = (work/value["catalog"]).resolve()
    if not catalog.is_relative_to(work) or not catalog.is_file():
        raise ValueError("launcher_catalog")
    image = value["image_digest"]
    if re.fullmatch(r"(?:[a-z0-9][a-z0-9./:_-]+@)?sha256:[0-9a-f]{64}", image) is None:
        raise ValueError("launcher_image_identity")
    bounds = {"cpus": (1, 4), "memory_bytes": (128*1024**2, 16*1024**3), "threads": (1, 4),
              "max_seconds": (1, 900), "max_files": (1, 16), "max_rows": (1, 200000),
              "max_bytes": (1, 256*1024**2), "taker_bps": (0, 1000), "slippage_bps": (0, 1000),
              "threshold": (0.5, 0.7)}
    for key, (low, high) in bounds.items():
        if isinstance(value[key], bool) or not isinstance(value[key], (int, float)) or not low <= value[key] <= high:
            raise ValueError("launcher_budget")
    for key in ("memory_bytes", "threads", "max_seconds", "max_files", "max_rows", "max_bytes"):
        if not isinstance(value[key], int):
            raise ValueError("launcher_integer_budget")
    if not isinstance(value["symbols"], list) or len(set(value["symbols"])) != len(value["symbols"]):
        raise ValueError("launcher_universe")
    if value["threads"] > value["cpus"] or not 0 < len(value["symbols"]) <= 10:
        raise ValueError("launcher_universe_budget")
    if any(not isinstance(s, str) or re.fullmatch(r"[A-Za-z0-9_-]{1,64}", s) is None for s in value["symbols"]) or re.fullmatch(r"[A-Za-z0-9_-]{1,80}", value["cost_scenario"]) is None:
        raise ValueError("launcher_selector")
    for key in ("start", "end"):
        if datetime.fromisoformat(value[key].replace("Z", "+00:00")).tzinfo is None:
            raise ValueError("launcher_clock")
    if datetime.fromisoformat(value["start"].replace("Z", "+00:00")) >= datetime.fromisoformat(value["end"].replace("Z", "+00:00")):
        raise ValueError("launcher_dates")
    return value


def command(config: dict[str, Any], output: Path) -> list[str]:
    """Build shell-free Docker arguments with a read-only lake, no network, and host ownership."""
    config = validate_config(config)
    work = Path(config["work_root"])
    if output.resolve().is_relative_to(Path(config["lake_root"])) or not output.resolve().is_relative_to(work):
        raise ValueError("launcher_output_boundary")
    name = "ema-research-"+output.name
    if re.fullmatch(r"[A-Za-z0-9_.-]{1,120}", name) is None:
        raise ValueError("launcher_output_name")
    args = ["docker", "run", "--rm", "--name", name, "--label", "alloyium.quant-research.output="+str(output), "--user", f"{os.getuid()}:{os.getgid()}", "--cpus", str(config["cpus"]),
            "--memory", str(config["memory_bytes"]), "--network", "none", "-v", f"{work}:{work}",
            "-v", f"{work/'repo'}:{work/'repo'}:ro", "-v", f"{work/'.venv'}:{work/'.venv'}:ro",
            "-v", f"{work/config['catalog']}:{work/config['catalog']}:ro",
            "-v", f"{config['lake_root']}:/lake:ro", "-w", str(work/"repo"),
            "-e", "PYTHONDONTWRITEBYTECODE=1",
            "-e", f"TMPDIR={work/'cache/tmp'}", "-e", f"OPENBLAS_NUM_THREADS={config['threads']}",
            "-e", f"OMP_NUM_THREADS={config['threads']}", "-e", f"MKL_NUM_THREADS={config['threads']}",
            config["image_digest"], str(work/".venv/bin/ema-xover"), "research", "run",
            "--catalog", str(work/config["catalog"]), "--lake-root", "/lake", "--source", config["source"],
            "--symbols", *config["symbols"]]
    for key in ("start", "end", "max_files", "max_rows", "max_bytes", "max_seconds", "threads",
                "taker_bps", "slippage_bps", "cost_scenario", "threshold"):
        args.extend(["--"+key.replace("_", "-"), str(config[key])])
    return args+["--output", str(output)]


def write_receipt(path: Path, value: dict[str, Any]) -> None:
    """Atomically persist a job state on its own durable filesystem."""
    body = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    temporary = path.with_name(path.name+f".write-{os.getpid()}")
    with temporary.open("xb") as stream:
        os.chmod(temporary, 0o600)
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)
    descriptor = os.open(path.parent, os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def worker(path: Path) -> int:
    """Run only the validated request type and retain explicit start/terminal receipts."""
    request = json.loads(path.read_text())
    if request.get("schema") != SCHEMA or request.get("research") is not True:
        raise ValueError("launcher_request_type")
    uuid.UUID(request["job_id"])
    config = validate_config(request["config"])
    output = Path(config["work_root"])/"runs"/("ema-job-"+request["job_id"])
    state = {"schema": SCHEMA, "job_id": request["job_id"], "status": "running",
             "started_at": datetime.now(UTC).isoformat(), "qualification": False, "output": str(output)}
    write_receipt(path.with_name("status.json"), state)
    try:
        result = subprocess.run(command(config, output), check=False, timeout=config["max_seconds"]+30)
        state |= {"status": "completed" if result.returncode == 0 else "failed", "exit_code": result.returncode}
    except subprocess.TimeoutExpired:
        name = "ema-research-"+output.name
        check = subprocess.run(["docker", "inspect", "--format", '{{ index .Config.Labels "alloyium.quant-research.output" }}', name],
                               check=False, capture_output=True, text=True, timeout=5)
        if check.returncode == 0 and check.stdout.strip() == str(output):
            subprocess.run(["docker", "stop", "--time", "5", name], check=False, capture_output=True, timeout=10)
        state |= {"status": "failed", "error_code": "launcher_deadline", "exit_code": 124}
    except OSError:
        state |= {"status": "failed", "error_code": "launcher_execution_unavailable", "exit_code": 127}
    state["finished_at"] = datetime.now(UTC).isoformat()
    write_receipt(path.with_name("status.json"), state)
    return int(state["exit_code"])


def main(argv: list[str] | None = None) -> int:
    """Default to preparation; the explicit --run flag starts one disposable research job."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path)
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--worker", type=Path)
    args = parser.parse_args(argv)
    if args.worker:
        return worker(args.worker)
    if args.config is None:
        parser.error("--config is required")
    config = validate_config(json.loads(args.config.read_text()))
    job_id = str(uuid.uuid4())
    output = Path(config["work_root"])/"runs"/("ema-job-"+job_id)
    prepared = {"schema": SCHEMA, "job_id": job_id, "research": True, "qualification": False,
                "config": config, "config_hash": hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()}
    if not args.run:
        print(json.dumps({"status": "prepared", "job_id": job_id, "arguments": command(config, output), "qualification": False}))
        return 0
    root = Path(config["work_root"])/"jobs"/job_id
    root.mkdir(parents=True, mode=0o700)
    write_receipt(root/"request.json", prepared)
    write_receipt(root/"status.json", {"job_id": job_id, "status": "admitted", "qualification": False})
    with (root/"output.log").open("xb") as stream:
        process = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "--worker", str(root/"request.json")],
                                   start_new_session=True, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT)
    print(json.dumps({"status": "admitted", "job_id": job_id, "pid": process.pid,
                      "status_path": str(root/"status.json"), "output": str(output), "qualification": False}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
