#!/usr/bin/env bash
# Install/uninstall the OpenCode Go proxy as a user systemd service.
#
#   ./scripts/install_opencode_go_service.sh              # install + enable + start
#   ./scripts/install_opencode_go_service.sh --uninstall  # stop + disable + remove
#
# The unit is generated with the absolute path of this checkout, so it works
# from any clone location (repo checkout, ~/.local/share/agy-mod, …).
set -euo pipefail

REPO_DIR="$(cd -P "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")/.." && pwd)"
UNIT_DIR="${HOME}/.config/systemd/user"
UNIT_NAME="opencode-go-proxy.service"
UNIT_PATH="${UNIT_DIR}/${UNIT_NAME}"
PORT="${OPENCODE_GO_PORT:-8849}"

uninstall() {
    systemctl --user disable --now "${UNIT_NAME}" 2>/dev/null || true
    rm -f "${UNIT_PATH}"
    systemctl --user daemon-reload
    echo "✓ ${UNIT_NAME} entfernt"
}

install_unit() {
    command -v python3 >/dev/null || { echo "python3 fehlt" >&2; exit 1; }
    mkdir -p "${UNIT_DIR}"

    cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=OpenCode Go local bridge (Gemini adapter for agy)
After=network-online.target

[Service]
Type=simple
ExecStart=/usr/bin/env python3 ${REPO_DIR}/scripts/opencode_go_proxy.py --port ${PORT}
WorkingDirectory=${REPO_DIR}
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
EOF

    systemctl --user daemon-reload
    systemctl --user enable --now "${UNIT_NAME}"
    sleep 1
    if systemctl --user is-active --quiet "${UNIT_NAME}"; then
        echo "✓ ${UNIT_NAME} aktiv → http://127.0.0.1:${PORT}"
    else
        echo "✗ ${UNIT_NAME} nicht aktiv — siehe: journalctl --user -u ${UNIT_NAME} -n 30" >&2
        exit 1
    fi
}

case "${1:-}" in
    --uninstall|-u) uninstall ;;
    --help|-h) sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//' ;;
    *) install_unit ;;
esac
