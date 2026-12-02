#!/usr/bin/env python3
"""Run experiment files from a local drag-and-drop page or a terminal."""

import argparse
import json
import secrets
import signal
import subprocess
import sys
import threading
import webbrowser
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit
from uuid import uuid4

from experiment import HERE, check_cluster, lab_lock, read_configs, run_case
from experiment_lab import dataset_identity, ensure_chaos, ensure_dataset, ensure_lab
from experiment_results import report

MAX_FILES = 12
MAX_FILE_BYTES = 64 * 1024
REPORTS = {"comparison.csv", "runs.csv", "phase-comparison.csv"}
PRESETS = {
    "quick-check": {"title": "Quick check", "description": "One 15-second run to verify the lab and reports."},
    "worker-sweep": {"title": "Worker sweep", "description": "Compare 1, 5, 10, and 25 concurrent workers."},
    "network-latency": {"title": "Network latency", "description": "Compare 0, 25, and 50 ms of delay. Requires Helm for first-time Chaos Mesh setup."},
}


def config_cases(source):
    return read_configs(SimpleNamespace(command="launch", docker=None), source=source)


def new_output_root():
    now = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return HERE / "results" / "launcher" / f"{now}-{uuid4().hex[:8]}"


def run_files(files, root):
    configs = [config for file in files for config in config_cases(file.read_text())]
    sizes = [config["nodes"] for config in configs]
    if sizes != sorted(sizes):
        raise ValueError("Run cases in ascending node count. The launcher never shrinks the lab.")
    for config in configs:
        dataset_identity(config)
    root.mkdir(parents=True, exist_ok=True)
    print(f"Results directory: {root}", flush=True)
    with lab_lock():
        ensure_lab(configs[0])
        ensure_chaos(configs)
        try:
            for config in configs:
                check_cluster(config, None, grow=True)
                database = ensure_dataset(config, root)
                for repetition in range(1, config["repetitions"] + 1):
                    run_case(config, None, root, repetition, grow=False, database=database)
        finally:
            if any(root.glob("*/run.json")):
                report(root)


@dataclass
class Batch:
    root: Path
    process: subprocess.Popen
    files: list[str]
    trials: int


class Dashboard:
    def __init__(self):
        self.token = secrets.token_urlsafe(32)
        self.lock = threading.Lock()
        self.batch = None

    def start(self, requested):
        if not isinstance(requested, list) or not 1 <= len(requested) <= MAX_FILES:
            raise ValueError(f"Choose between 1 and {MAX_FILES} case files.")
        files = []
        configs = []
        for item in requested:
            if not isinstance(item, dict):
                raise ValueError("Invalid case file.")
            name, source = item.get("name"), item.get("source")
            if (not isinstance(name, str) or not name.lower().endswith(".toml")
                    or len(name) > 128 or not isinstance(source, str)
                    or len(source.encode()) > MAX_FILE_BYTES):
                raise ValueError("Choose TOML case files up to 64 KB.")
            try:
                configs.extend(config_cases(source))
            except ValueError as exc:
                raise ValueError(f"{name}: {exc}") from exc
            files.append((name, source))
        with self.lock:
            if self.batch and self.batch.process.poll() is None:
                raise ValueError("A batch is already running.")
            root = new_output_root()
            inputs = root / "cases"
            inputs.mkdir(parents=True)
            paths = []
            for index, (_, source) in enumerate(files, 1):
                path = inputs / f"case-{index:02d}.toml"
                path.write_text(source)
                paths.append(path)
            with (root / "launcher.log").open("w") as log:
                process = subprocess.Popen(
                    [sys.executable, "-u", __file__, "--results", root, "--run", *paths],
                    stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
                )
            self.batch = Batch(root, process, [name for name, _ in files],
                               sum(config["repetitions"] for config in configs))

    def status(self):
        with self.lock:
            batch = self.batch
            if not batch:
                return {"status": "idle", "log": "", "reports": []}
            code = batch.process.poll()
            with (batch.root / "launcher.log").open("rb") as log:
                log.seek(max(0, log.seek(0, 2) - 24000))
                output = log.read().decode(errors="replace")
            return {
                "status": {None: "running", 0: "complete", 130: "cancelled"}.get(code, "failed"),
                "path": str(batch.root), "files": batch.files, "trials": batch.trials, "log": output,
                "reports": sorted(name for name in REPORTS if (batch.root / name).is_file()),
            }

    def cancel(self):
        with self.lock:
            batch = self.batch
            if batch and batch.process.poll() is None:
                batch.process.send_signal(signal.SIGTERM)
            return batch


def handler_for(dashboard):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def send_content(self, content, content_type, status=200, attachment=None):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy",
                             "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                             "connect-src 'self'; frame-ancestors 'none'")
            if attachment:
                self.send_header("Content-Disposition", f'attachment; filename="{attachment}"')
            self.end_headers()
            self.wfile.write(content)

        def send_json(self, payload, status=200):
            self.send_content(json.dumps(payload).encode(), "application/json", status)

        def valid_host(self):
            return self.headers.get("Host") == f"127.0.0.1:{self.server.server_port}"

        def do_GET(self):
            if not self.valid_host():
                return self.send_error(403)
            path = urlsplit(self.path).path
            if path == "/":
                html = (HERE / "launcher.html").read_text().replace("__LAUNCHER_TOKEN__", dashboard.token)
                return self.send_content(html.encode(), "text/html; charset=utf-8")
            if path == "/api/status":
                return self.send_json(dashboard.status())
            if path == "/api/presets":
                return self.send_json(PRESETS)
            if path.startswith("/case/"):
                key = path.removeprefix("/case/")
                if key in PRESETS:
                    name = f"{key}.toml"
                    return self.send_content((HERE / "cases" / name).read_bytes(), "text/plain", attachment=name)
            if path.startswith("/report/"):
                name = path.removeprefix("/report/")
                with dashboard.lock:
                    if dashboard.batch and name in REPORTS:
                        file = dashboard.batch.root / name
                        if file.is_file():
                            return self.send_content(file.read_bytes(), "text/csv; charset=utf-8", attachment=name)
            self.send_error(404)

        def do_POST(self):
            if not self.valid_host() or not secrets.compare_digest(
                self.headers.get("X-Launcher-Token", ""), dashboard.token,
            ):
                return self.send_error(403)
            try:
                if self.path == "/api/cancel":
                    dashboard.cancel()
                    return self.send_json({"ok": True})
                if self.path == "/api/start":
                    size = int(self.headers.get("Content-Length", "0"))
                    if not 0 < size <= MAX_FILES * MAX_FILE_BYTES * 2:
                        raise ValueError("Request exceeds the case file limit.")
                    dashboard.start(json.loads(self.rfile.read(size)))
                elif self.path.startswith("/api/preset/"):
                    key = self.path.removeprefix("/api/preset/")
                    if key not in PRESETS:
                        return self.send_error(404)
                    case = HERE / "cases" / f"{key}.toml"
                    dashboard.start([{"name": case.name, "source": case.read_text()}])
                else:
                    return self.send_error(404)
            except (ValueError, OSError) as exc:
                return self.send_json({"error": str(exc)}, 400)
            self.send_json({"ok": True})

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, nargs="+", metavar="CASE")
    parser.add_argument("--results", type=Path)
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args()
    if args.run:
        run_files(args.run, (args.results or new_output_root()).resolve())
        return
    if args.results:
        parser.error("--results requires --run")
    dashboard = Dashboard()
    with ThreadingHTTPServer(("127.0.0.1", 0), handler_for(dashboard)) as server:
        address = f"http://127.0.0.1:{server.server_port}"
        print(f"Experiment launcher: {address}", flush=True)
        if not args.no_browser:
            threading.Thread(target=webbrowser.open, args=(address,), daemon=True).start()
        try:
            server.serve_forever()
        finally:
            batch = dashboard.cancel()
            if batch:
                batch.process.wait()


if __name__ == "__main__":
    def interrupt(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    try:
        main()
    except KeyboardInterrupt:
        print("Cancelled", file=sys.stderr)
        sys.exit(130)
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"Experiment error: {exc}", file=sys.stderr)
        sys.exit(1)
