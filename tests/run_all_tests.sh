#!/usr/bin/env bash
# Master test suite runner for all AGY modules and launchers

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${REPO_DIR}"

echo "=============================================="
echo " Running AGY Modular Test Suites "
echo "=============================================="

PYTHONPATH="${REPO_DIR}" python3 -m unittest discover -s tests -p "test_*.py" -v

MCP_DIR="${REPO_DIR}/antigravity-history-mcp"
if [ -d "${MCP_DIR}/tests" ]; then
    MCP_PY="python3"
    if [ -x "${MCP_DIR}/venv/bin/python" ] && "${MCP_DIR}/venv/bin/python" -c "import fastmcp" >/dev/null 2>&1; then
        MCP_PY="${MCP_DIR}/venv/bin/python"
    fi
    if "${MCP_PY}" -c "import fastmcp" >/dev/null 2>&1; then
        PYTHONPATH="${MCP_DIR}" "${MCP_PY}" -m unittest discover -s "${MCP_DIR}/tests" -p "test_*.py" -v
    else
        PYTHONPATH="${MCP_DIR}" "${MCP_PY}" "${MCP_DIR}/tests/test_engine.py" -v
    fi
fi

if [ -d "${REPO_DIR}/skills" ]; then
    python3 "${REPO_DIR}/scripts/sanitize_skills.py" --verify-only "${REPO_DIR}/skills"
fi

echo ""
echo "=============================================="
echo " Verifying All Launcher Executables "
echo "=============================================="

for launcher in bin/agy-*; do
    if [ -x "${launcher}" ]; then
        echo -n "Checking ${launcher} ... "
        "${launcher}" --probe >/dev/null 2>&1 || "${launcher}" --status >/dev/null 2>&1
        echo "OK"
    fi
done

echo ""
echo "All AGY tests and launcher validations passed successfully!"
