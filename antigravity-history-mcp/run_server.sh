#!/bin/bash
# Antigravity History MCP Wrapper
# Ensures the server stays alive, handles stdio transport, and isolates dependencies.

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
export PYTHONPATH="$DIR"

PY="$DIR/venv/bin/python3"
if [ -x "$PY" ] && "$PY" -c "import fastmcp" >/dev/null 2>&1; then
    exec "$PY" "$DIR/server.py" "$@"
fi

if command -v python3 >/dev/null 2>&1 && python3 -c "import fastmcp" >/dev/null 2>&1; then
    exec python3 "$DIR/server.py" "$@"
fi

# Bootstrap isolated venv strictly on stderr so MCP stdio JSON-RPC on stdout stays clean
if [ ! -x "$PY" ]; then
    echo "[antigravity-history-mcp] Bootstrapping virtualenv at $DIR/venv ..." >&2
    python3 -m venv "$DIR/venv" >&2
fi
if [ -f "$DIR/requirements.txt" ]; then
    "$PY" -m pip install --quiet --disable-pip-version-check -r "$DIR/requirements.txt" >&2
else
    "$PY" -m pip install --quiet --disable-pip-version-check fastmcp >&2
fi
exec "$PY" "$DIR/server.py" "$@"
