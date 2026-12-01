"""Shared CockroachDB commands for the benchmark runners."""

import shlex
import subprocess

CRDB = "/cockroach/cockroach"
SERVICE = "cockroachdb-public"


def run_command(command, *, timeout=20, data=None):
    command = list(map(str, command))
    process = subprocess.run(command, text=True, input=data, capture_output=True, timeout=timeout)
    if process.returncode:
        output = "\n".join(part.strip() for part in (process.stdout, process.stderr) if part.strip())
        raise RuntimeError(f"{shlex.join(command)} exited {process.returncode}: {output}")
    return process.stdout
