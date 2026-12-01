#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if ! python3 -c 'import sys; sys.exit(sys.version_info < (3, 11))'; then
    echo 'Install Python 3.11 or newer to run this lab.' >&2
    exit 1
fi
exec python3 -u "$script_dir/bench.py" "$@"
