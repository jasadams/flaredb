#!/usr/bin/env bash
# Create the pinned PyIceberg virtualenv used by the Iceberg interoperability
# tests (FLA-253). PyIceberg is test tooling only; FlareDB stays pure Rust.
#
# Usage:
#   scripts/iceberg-interop/setup-venv.sh
#   PYTHON=/path/to/python3.12 scripts/iceberg-interop/setup-venv.sh
#
# The tests look for the venv at $FLAREDB_ICEBERG_INTEROP_VENV, defaulting to
# ${XDG_CACHE_HOME:-$HOME/.cache}/flaredb/iceberg-interop-venv. Point
# FLAREDB_ICEBERG_INTEROP_PYTHON at an interpreter directly to bypass the venv.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
venv=${FLAREDB_ICEBERG_INTEROP_VENV:-${XDG_CACHE_HOME:-$HOME/.cache}/flaredb/iceberg-interop-venv}
python=${PYTHON:-python3}

if ! "$python" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 10) else 1)'; then
    echo "error: PyIceberg 0.12 needs Python >= 3.10, and '$python' is:" >&2
    "$python" --version >&2 || true
    echo "  set PYTHON to a newer interpreter, e.g. PYTHON=python3.12 $0" >&2
    exit 1
fi

mkdir -p "$(dirname "$venv")"
if [ ! -x "$venv/bin/python" ]; then
    "$python" -m venv "$venv"
fi

"$venv/bin/python" -m pip install \
    --disable-pip-version-check \
    --quiet \
    --requirement "$here/requirements.txt" \
    --constraint "$here/constraints.txt"

"$venv/bin/python" -c 'import pyiceberg, pyarrow; print("pyiceberg", pyiceberg.__version__, "pyarrow", pyarrow.__version__)'
echo "Iceberg interoperability venv ready at $venv"
