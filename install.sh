#!/usr/bin/env bash
# ==============================================================================
# Antigravity Full-Stack Mod Installer
#
# Universal installer for the Antigravity Full-Stack Suite, including:
#   - Full-Stack Mod Launcher (agy-full, agy-modular, agy-epistemic, etc.)
#   - Bundled Antigravity History MCP Server (antigravity-history-mcp)
#   - Universal Prompts from bartman081523/prompts
#   - Sanitized Antigravity & Claude Skills Hub
#   - Multi-Account Quota Guard & Native Bubbletea Statusline
#
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/google-antigravity/antigravity-cli/main/install.sh | bash
#   or locally:
#   ./install.sh [--help] [--dry-run] [--no-skills] [--no-prompts] [--no-mcp]
# ==============================================================================

set -euo pipefail

BOLD="$(tput bold 2>/dev/null || echo '')"
GREEN="$(tput setaf 2 2>/dev/null || echo '')"
CYAN="$(tput setaf 6 2>/dev/null || echo '')"
YELLOW="$(tput setaf 3 2>/dev/null || echo '')"
RED="$(tput setaf 1 2>/dev/null || echo '')"
RESET="$(tput sgr0 2>/dev/null || echo '')"

PROG_NAME="Antigravity Full-Stack Installer"
INSTALL_DIR="${HOME}/.local/share/agy-mod"
BIN_DIR="${HOME}/.local/bin"
PROMPTS_DIR="${HOME}/.gemini/antigravity-cli/prompts"
SKILLS_DIR="${HOME}/.gemini/config/skills"
CLAUDE_SKILLS_DIR="${HOME}/.claude/skills"
MOD_REPO_URL="${MOD_REPO_URL:-https://github.com/bartman081523/agy.git}"
SKILLS_REPO_URL="${SKILLS_REPO_URL:-https://github.com/bartman081523/skills.git}"
PROMPTS_REPO_URL="${PROMPTS_REPO_URL:-https://github.com/bartman081523/prompts.git}"
GITHUB_REPO="bartman081523/agy"

DRY_RUN=0
INSTALL_SKILLS=1
INSTALL_PROMPTS=1
INSTALL_MCP=1
INSTALL_CONNECTOR=0
CONNECTOR_HOST=""
CONNECTOR_PORT=""
INSTALL_GO_PROXY=0
GO_PROXY_PORT=""

show_help() {
    cat << EOF
${BOLD}${PROG_NAME}${RESET}

Usage:
  install.sh [OPTIONS]

Options:
  --dry-run           Preview actions without making changes
  --no-skills         Skip installing skills
  --no-prompts        Skip cloning prompts repository
  --no-mcp            Skip installing and registering antigravity-history MCP
  --with-connector    Install the agy-connector service (App access, always on)
  --connector-host H  Bind address for the service (default 0.0.0.0)
  --connector-port P  Port for the service (default 47800)
  --with-go-proxy     Install the OpenCode Go proxy service (Gemini bridge on 127.0.0.1:8849)
  --go-proxy-port P   Port for the Go proxy service (default 8849)
  --help, -h          Show this help message
EOF
}

while [ "$#" -gt 0 ]; do
    arg="$1"
    case "$arg" in
        --dry-run)
            DRY_RUN=1
            ;;
        --no-skills)
            INSTALL_SKILLS=0
            ;;
        --no-prompts)
            INSTALL_PROMPTS=0
            ;;
        --no-mcp)
            INSTALL_MCP=0
            ;;
        --with-connector)
            INSTALL_CONNECTOR=1
            ;;
        --connector-host=*)
            CONNECTOR_HOST="${arg#*=}"
            INSTALL_CONNECTOR=1
            ;;
        --connector-host)
            if [ "$#" -lt 2 ]; then
                echo "${RED}Error: --connector-host requires a value${RESET}" >&2
                exit 2
            fi
            CONNECTOR_HOST="$2"
            shift
            INSTALL_CONNECTOR=1
            ;;
        --connector-port=*)
            CONNECTOR_PORT="${arg#*=}"
            INSTALL_CONNECTOR=1
            ;;
        --connector-port)
            if [ "$#" -lt 2 ]; then
                echo "${RED}Error: --connector-port requires a value${RESET}" >&2
                exit 2
            fi
            CONNECTOR_PORT="$2"
            shift
            INSTALL_CONNECTOR=1
            ;;
        --with-go-proxy)
            INSTALL_GO_PROXY=1
            ;;
        --go-proxy-port=*)
            GO_PROXY_PORT="${arg#*=}"
            INSTALL_GO_PROXY=1
            ;;
        --go-proxy-port)
            if [ "$#" -lt 2 ]; then
                echo "${RED}Error: --go-proxy-port requires a value${RESET}" >&2
                exit 2
            fi
            GO_PROXY_PORT="$2"
            shift
            INSTALL_GO_PROXY=1
            ;;
        --help|-h)
            show_help
            exit 0
            ;;
        *)
            echo "${YELLOW}Unknown option: ${arg}${RESET}" >&2
            ;;
    esac
    shift
done

cat << 'EOF'
      ▄▀▀▄        Antigravity Full-Stack Suite Installer
     ▀▀▀▀▀▀       Modular Agentic AI Architecture
    ▀▀▀▀▀▀▀▀      Epistemic · Symbolic · Socratic · SymComp · QuotaGuard
   ▄▀▀    ▀▀▄     Prompts & Skills Ecosystem
  ▄▀▀      ▀▀▄
EOF

echo ""
echo "${CYAN}${BOLD}==> Initializing Antigravity Full-Stack Installation...${RESET}"

# 1. Dependency Checks
echo "${CYAN}--> Checking system prerequisites...${RESET}"
for cmd in git python3 curl; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
        echo "${RED}Error: Required command '$cmd' is not installed.${RESET}" >&2
        exit 1
    fi
done
echo "    ✓ git, python3, curl found."

# 2. Check or install upstream Antigravity CLI
echo "${CYAN}--> Checking upstream Antigravity CLI (agy)...${RESET}"
agy_is_working() {
    if command -v agy >/dev/null 2>&1 && agy --version >/dev/null 2>&1; then
        return 0
    fi
    if [ -x "${HOME}/.local/bin/agy" ] && "${HOME}/.local/bin/agy" --version >/dev/null 2>&1; then
        return 0
    fi
    return 1
}

if agy_is_working; then
    echo "    ✓ Upstream agy binary detected and functioning."
else
    echo "${YELLOW}    Upstream agy binary not detected or corrupted in PATH.${RESET}"
    if [ "$DRY_RUN" = "0" ]; then
        if [ -f "${HOME}/.local/bin/agy" ] && ! "${HOME}/.local/bin/agy" --version >/dev/null 2>&1; then
            echo "${YELLOW}    Removing corrupted/truncated binary at ${HOME}/.local/bin/agy...${RESET}"
            rm -f "${HOME}/.local/bin/agy"
        fi
        echo "    Installing upstream Antigravity CLI via official installer..."
        curl -fsSL https://antigravity.google/cli/install.sh | bash || {
            echo "${YELLOW}    Notice: Official installer exited with code; verifying result...${RESET}"
        }
        if agy_is_working; then
            echo "    ✓ Upstream agy binary successfully installed."
        else
            echo "${YELLOW}    Notice: Upstream agy binary not ready yet; continuing setup.${RESET}"
        fi
    fi
fi

# 3. Determine Mod Source Location
SCRIPT_SOURCE_DIR=""
if [ -n "${BASH_SOURCE[0]:-}" ] && [ -f "${BASH_SOURCE[0]}" ]; then
    CANDIDATE="$(cd -P "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    if [ -d "${CANDIDATE}/agy_modules" ] && [ -d "${CANDIDATE}/bin" ]; then
        SCRIPT_SOURCE_DIR="${CANDIDATE}"
    fi
fi

mkdir -p "${BIN_DIR}"

if [ -n "${SCRIPT_SOURCE_DIR}" ]; then
    echo "${CYAN}--> Using local repository at: ${SCRIPT_SOURCE_DIR}${RESET}"
    TARGET_REPO_DIR="${SCRIPT_SOURCE_DIR}"
else
    echo "${CYAN}--> Deploying AGY Mod from GitHub to: ${INSTALL_DIR}${RESET}"
    TARGET_REPO_DIR="${INSTALL_DIR}"
    if [ "$DRY_RUN" = "0" ]; then
        INSTALLED_FROM_RELEASE=0
        mkdir -p "${INSTALL_DIR}"
        MOD_BRANCH="${MOD_BRANCH:-main}"
        echo "    Checking latest release on GitHub (https://api.github.com/repos/${GITHUB_REPO}/releases/latest)..."
        RELEASE_JSON="$(curl -fsSL -H "User-Agent: AGY-Installer" "https://api.github.com/repos/${GITHUB_REPO}/releases/latest" 2>/dev/null || true)"
        RELEASE_TAG=""
        DOWNLOAD_URL=""
        if [ -n "${RELEASE_JSON}" ]; then
            RELEASE_TAG="$(echo "${RELEASE_JSON}" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d.get("tag_name",""))' 2>/dev/null || true)"
            DOWNLOAD_URL="$(echo "${RELEASE_JSON}" | grep -o 'https://[^"]*agy-release\.tar\.gz' | head -n 1 || true)"
            if [ -z "${DOWNLOAD_URL}" ]; then
                DOWNLOAD_URL="$(echo "${RELEASE_JSON}" | grep -o 'https://[^"]*\.tar\.gz' | head -n 1 || true)"
            fi
        fi

        # Compare published release against remote v* tags and branch VERSION so stale releases never block updates
        REMOTE_TAG="$(git ls-remote --tags --refs "${MOD_REPO_URL}" "v*" 2>/dev/null | awk -F/ '{print $NF}' | sort -V | tail -n 1 || true)"
        BRANCH_VERSION="$(curl -fsSL "https://raw.githubusercontent.com/${GITHUB_REPO}/${MOD_BRANCH}/VERSION" 2>/dev/null | tr -d '[:space:]' || true)"
        NEWER_REF="$(python3 -c '
import re, sys
def sv(s):
    nums = [int(x) for x in re.findall(r"\d+", s or "")]
    return tuple(nums) if nums else (0,)
rel, rtag, bver, mbranch = sys.argv[1:5]
best_ref = ""
best_ver = sv(rel)
if sv(rtag) > best_ver:
    best_ver = sv(rtag)
    best_ref = rtag
if sv(bver) > best_ver:
    best_ver = sv(bver)
    best_ref = mbranch
print(best_ref)
' "${RELEASE_TAG}" "${REMOTE_TAG}" "${BRANCH_VERSION}" "${MOD_BRANCH}" 2>/dev/null || true)"

        if [ -n "${NEWER_REF}" ]; then
            echo "    Newer repository ref detected (${NEWER_REF}; release is ${RELEASE_TAG:-none}); updating via git..."
            if [ -d "${INSTALL_DIR}/.git" ]; then
                git -C "${INSTALL_DIR}" fetch origin "${NEWER_REF}" --depth 1 2>/dev/null || true
                if git -C "${INSTALL_DIR}" checkout -f FETCH_HEAD 2>/dev/null || git -C "${INSTALL_DIR}" pull --ff-only 2>/dev/null; then
                    INSTALLED_FROM_RELEASE=1
                fi
            else
                TMP_CLONE="$(mktemp -d)"
                if git clone --depth 1 --branch "${NEWER_REF}" "${MOD_REPO_URL}" "${TMP_CLONE}" 2>/dev/null; then
                    rm -rf "${INSTALL_DIR}"
                    mv "${TMP_CLONE}" "${INSTALL_DIR}"
                    INSTALLED_FROM_RELEASE=1
                    echo "    ✓ Cloned newer ${NEWER_REF} into ${INSTALL_DIR}"
                else
                    rm -rf "${TMP_CLONE}"
                fi
            fi
        fi

        if [ "${INSTALLED_FROM_RELEASE}" = "0" ] && [ -n "${DOWNLOAD_URL}" ]; then
            echo "    Downloading latest release package from: ${DOWNLOAD_URL}..."
            TMP_TAR="$(mktemp --suffix=.tar.gz)"
            if curl -fsSL -o "${TMP_TAR}" "${DOWNLOAD_URL}"; then
                echo "    Extracting release bundle..."
                tar -xzf "${TMP_TAR}" -C "${INSTALL_DIR}"
                rm -f "${TMP_TAR}"
                INSTALLED_FROM_RELEASE=1
                echo "    ✓ Extracted release bundle into ${INSTALL_DIR}"
            fi
        fi

        if [ "${INSTALLED_FROM_RELEASE}" = "0" ]; then
            if [ -d "${INSTALL_DIR}/.git" ]; then
                echo "    Updating existing mod checkout..."
                git -C "${INSTALL_DIR}" pull --ff-only || true
            else
                echo "    Cloning AGY Mod repository (${MOD_REPO_URL})..."
                rm -rf "${INSTALL_DIR}"
                git clone "${MOD_REPO_URL}" "${INSTALL_DIR}"
            fi
        fi
    fi
fi

# 4. Install Command Wrappers in ~/.local/bin
echo "${CYAN}--> Installing launcher binaries into ${BIN_DIR}...${RESET}"
LAUNCHERS=(
    "agy-full"
    "agy-modular"
    "agy-epistemic"
    "agy-socratic"
    "agy-symbolic"
    "agy-symbolic-epistemic"
    "agy-symcomp"
    "agy-infrastruktur"
    "agy-connector"
    "login"
)

if [ "$DRY_RUN" = "0" ]; then
    for l in "${LAUNCHERS[@]}"; do
        SRC_BIN="${TARGET_REPO_DIR}/bin/${l}"
        if [ -f "${SRC_BIN}" ]; then
            chmod +x "${SRC_BIN}"
            ln -sf "${SRC_BIN}" "${BIN_DIR}/${l}"
            if [ "${l}" = "login" ]; then
                ln -sf "${SRC_BIN}" "${BIN_DIR}/agy-login"
            fi
            echo "    ✓ ${l} -> ${BIN_DIR}/${l}"
        fi
    done
    # Setup agy-update symlink
    if [ -f "${TARGET_REPO_DIR}/bin/agy-full" ]; then
        ln -sf "${TARGET_REPO_DIR}/bin/agy-full" "${BIN_DIR}/agy-update"
        echo "    ✓ agy-update -> ${BIN_DIR}/agy-update"
    fi
fi

# 5. Clone or update Prompts Repository
if [ "$INSTALL_PROMPTS" = "1" ]; then
    echo "${CYAN}--> Setting up Prompts from bartman081523/prompts...${RESET}"
    if [ "$DRY_RUN" = "0" ]; then
        mkdir -p "$(dirname "${PROMPTS_DIR}")"
        if [ -d "${PROMPTS_DIR}/.git" ]; then
            echo "    Updating existing prompts repository..."
            git -C "${PROMPTS_DIR}" pull --ff-only || true
        else
            LOCAL_ML3="${PROMPTS_LOCAL_PATH:-}"
            if [ -z "${LOCAL_ML3}" ] && [ -d "${HOME}/prompts" ]; then
                LOCAL_ML3="${HOME}/prompts"
            fi
            if [ -n "${LOCAL_ML3}" ] && [ -d "${LOCAL_ML3}" ]; then
                echo "    Linking local prompts from ${LOCAL_ML3}..."
                ln -sfn "${LOCAL_ML3}" "${PROMPTS_DIR}"
            else
                echo "    Cloning ${PROMPTS_REPO_URL}..."
                git clone "${PROMPTS_REPO_URL}" "${PROMPTS_DIR}" || true
            fi
        fi
        echo "    ✓ Prompts available at ${PROMPTS_DIR}"
    fi
fi

# 6. Install Sanitized Skills
if [ "$INSTALL_SKILLS" = "1" ]; then
    echo "${CYAN}--> Installing sanitized agent skills from ${SKILLS_REPO_URL}...${RESET}"
    SKILLS_SRC="${TARGET_REPO_DIR}/skills"
    if [ "$DRY_RUN" = "0" ]; then
        mkdir -p "${SKILLS_DIR}"
        if [ -d "${SKILLS_SRC}" ] && [ -n "$(ls -A "${SKILLS_SRC}" 2>/dev/null)" ]; then
            cp -rn "${SKILLS_SRC}/"* "${SKILLS_DIR}/" 2>/dev/null || true
            echo "    ✓ Sanitized skills installed into ${SKILLS_DIR}"
        else
            if [ -d "${SKILLS_DIR}/.git" ]; then
                git -C "${SKILLS_DIR}" pull --ff-only || true
            else
                git clone "${SKILLS_REPO_URL}" "${SKILLS_DIR}" || true
            fi
            echo "    ✓ Skills cloned into ${SKILLS_DIR}"
        fi

        if [ -d "${HOME}/.claude" ]; then
            mkdir -p "${CLAUDE_SKILLS_DIR}"
            if [ -d "${SKILLS_SRC}" ] && [ -n "$(ls -A "${SKILLS_SRC}" 2>/dev/null)" ]; then
                cp -rn "${SKILLS_SRC}/"* "${CLAUDE_SKILLS_DIR}/" 2>/dev/null || true
            else
                cp -rn "${SKILLS_DIR}/"* "${CLAUDE_SKILLS_DIR}/" 2>/dev/null || true
            fi
            echo "    ✓ Sanitized skills synchronized with ${CLAUDE_SKILLS_DIR}"
        fi
    fi
fi

# 7. Install & Register Antigravity History MCP Server
if [ "$INSTALL_MCP" = "1" ]; then
    echo "${CYAN}--> Installing and registering antigravity-history MCP server...${RESET}"
    MCP_DIR="${TARGET_REPO_DIR}/antigravity-history-mcp"
    if [ "$DRY_RUN" = "1" ]; then
        echo "    [dry-run] Would ensure fastmcp runtime in ${MCP_DIR}/venv and register antigravity-history in ${HOME}/.gemini/config/mcp_config.json"
    else
        if [ -f "${MCP_DIR}/run_server.sh" ]; then
            chmod +x "${MCP_DIR}/run_server.sh"
        fi
        MCP_SYNC_OUT="$(python3 "${TARGET_REPO_DIR}/agy_modules/infrastruktur/mcp_sync.py" --install-deps 2>/dev/null || true)"
        if echo "${MCP_SYNC_OUT}" | python3 -c "import json,sys; d=json.load(sys.stdin); sys.exit(0 if d.get('status')=='synced' else 1)" 2>/dev/null; then
            HIST_STATUS="$(echo "${MCP_SYNC_OUT}" | python3 -c "import json,sys; d=json.load(sys.stdin); print((d.get('antigravity_history') or {}).get('status','unknown'))" 2>/dev/null || echo "unknown")"
            if [ "${HIST_STATUS}" = "error" ]; then
                echo "${YELLOW}    ⚠ antigravity-history MCP registered in ${HOME}/.gemini/config/mcp_config.json, but fastmcp install failed (retry online via ${MCP_DIR}/run_server.sh).${RESET}"
            else
                echo "    ✓ antigravity-history MCP ready (${HIST_STATUS}) and registered in ${HOME}/.gemini/config/mcp_config.json"
            fi
        else
            echo "${YELLOW}    Notice: antigravity-history MCP registration finished with warnings.${RESET}"
        fi
    fi
fi

# 8. Configure Native StatusLine and Task Rules
echo "${CYAN}--> Configuring native StatusLine and global task rules...${RESET}"
if [ "$DRY_RUN" = "0" ]; then
    python3 "${TARGET_REPO_DIR}/agy_modules/infrastruktur/quota_guard.py" --setup-statusline 2>/dev/null || true
    python3 -c "
import sys, os
sys.path.insert(0, '${TARGET_REPO_DIR}')
from agy_modules.epistemic import install_epistemic_rule, install_task_automation_rule
global_rules = os.path.expanduser('~/.gemini/config/rules')
install_epistemic_rule(global_rules)
install_task_automation_rule(global_rules)
" 2>/dev/null || true
    echo "    ✓ Native statusline and task automation rules installed."
    sync 2>/dev/null || true
fi

# 9. Optional: run the connector as a background service
if [ "$INSTALL_CONNECTOR" = "1" ]; then
    echo "${CYAN}--> Setting up the agy-connector service...${RESET}"
    CONNECTOR_HOST="${CONNECTOR_HOST:-0.0.0.0}"
    CONNECTOR_PORT="${CONNECTOR_PORT:-47800}"
    if [ "$DRY_RUN" = "1" ]; then
        echo "    [dry-run] would run: agy-connector service install --host ${CONNECTOR_HOST} --port ${CONNECTOR_PORT}"
        echo "    [dry-run] service install writes systemd user unit (or pidfile fallback) and starts agy-connector on ${CONNECTOR_HOST}:${CONNECTOR_PORT}"
        echo "    [dry-run] pairing: 'agy-connector pair' for the App, 'POST /api/connector/peer/invite' to pair another agy connector"
    else
        # The service generates and stores a password on first install, so it
        # is printed exactly once here and never echoed again.
        CONNECTOR_INSTALL_LOG="$(mktemp /tmp/agy-connector-install.XXXXXX 2>/dev/null || echo "/tmp/agy-connector-install.$$")"
        if "${BIN_DIR}/agy-connector" service install \
                --host "${CONNECTOR_HOST}" --port "${CONNECTOR_PORT}" 2>&1 | tee "${CONNECTOR_INSTALL_LOG}"; then
            CONNECTOR_OK=1
        else
            CONNECTOR_OK=0
        fi
        rm -f "${CONNECTOR_INSTALL_LOG}" 2>/dev/null || true
        if [ "$CONNECTOR_OK" = "1" ]; then
            echo "    ✓ Connector service installed and listening on ${CONNECTOR_HOST}:${CONNECTOR_PORT}."
            echo "    Pair a device with: ${CYAN}agy-connector pair${RESET}"
            echo "    Pair another connector over LAN via POST /api/connector/peer/invite and /claim."
        else
            echo "${YELLOW}    Notice: the connector service could not be installed.${RESET}"
            echo "    Run 'agy-connector service install' manually to see why."
        fi
    fi
fi

# 9b. Optional: run the OpenCode Go proxy as a background service
# The Go account slot points agy at http://127.0.0.1:8849; without this bridge
# the CLI retries "Model unavailable" and the App only sees a single fallback
# model. A connector install therefore enables it unless explicitly disabled.
if [ "$INSTALL_CONNECTOR" = "1" ] && [ "$INSTALL_GO_PROXY" = "0" ]; then
    INSTALL_GO_PROXY=1
fi
if [ "$INSTALL_GO_PROXY" = "1" ]; then
    echo "${CYAN}--> Setting up the OpenCode Go proxy service...${RESET}"
    GO_PROXY_PORT="${GO_PROXY_PORT:-${OPENCODE_GO_PORT:-8849}}"
    GO_PROXY_SCRIPT="${TARGET_REPO_DIR}/scripts/install_opencode_go_service.sh"
    if [ "$DRY_RUN" = "1" ]; then
        echo "    [dry-run] would run: OPENCODE_GO_PORT=${GO_PROXY_PORT} ${GO_PROXY_SCRIPT}"
        echo "    [dry-run] writes systemd user unit opencode-go-proxy.service and listens on 127.0.0.1:${GO_PROXY_PORT}"
    elif [ ! -f "${GO_PROXY_SCRIPT}" ]; then
        echo "${YELLOW}    Notice: ${GO_PROXY_SCRIPT} not found; skipping Go proxy service.${RESET}"
    else
        chmod +x "${GO_PROXY_SCRIPT}" 2>/dev/null || true
        if OPENCODE_GO_PORT="${GO_PROXY_PORT}" "${GO_PROXY_SCRIPT}"; then
            echo "    ✓ OpenCode Go proxy service installed on http://127.0.0.1:${GO_PROXY_PORT}."
            echo "    It reads the active OpenCode credential from ~/.local/share/opencode/opencode.db per request."
        else
            echo "${YELLOW}    Notice: the OpenCode Go proxy service could not be installed.${RESET}"
            echo "    Run '${GO_PROXY_SCRIPT}' manually to see why."
        fi
    fi
fi

# 10. Check PATH configuration
echo ""
case ":${PATH}:" in
    *":${BIN_DIR}:"*)
        PATH_CONFIGURED=1
        ;;
    *)
        PATH_CONFIGURED=0
        ;;
esac

echo "${GREEN}${BOLD}================================================================${RESET}"
echo "${GREEN}${BOLD}✓ Antigravity Full-Stack Mod successfully installed!${RESET}"
echo "${GREEN}${BOLD}================================================================${RESET}"
echo ""
echo "Installed Launchers in ${BOLD}${BIN_DIR}${RESET}:"
echo "  • ${CYAN}agy-full${RESET}            - Full-stack agent (Epistemic + Symbolic + Socratic + SymComp + Quota)"
echo "  • ${CYAN}agy-modular${RESET}         - Configurable stack with modular flags"
echo "  • ${CYAN}agy-epistemic${RESET}       - Rigorous empirical falsification mode"
echo "  • ${CYAN}agy-symbolic${RESET}        - Cognitive construct tracking mode"
echo "  • ${CYAN}agy-socratic${RESET}        - Dialectical three-move inquiry mode"
echo "  • ${CYAN}agy-symcomp${RESET}         - Autonomous construct token compactor"
echo "  • ${CYAN}agy-login${RESET}           - Interactive Multi-Account & Google OAuth Manager"
echo "  • ${CYAN}antigravity-history${RESET} - Bundled MCP server (~/.gemini/config/mcp_config.json)"
echo ""

if [ "$PATH_CONFIGURED" = "0" ]; then
    echo "${YELLOW}${BOLD}Notice: ${BIN_DIR} is not currently in your PATH.${RESET}"
    echo "Add it by appending this line to your ~/.bashrc or ~/.zshrc:"
    echo "  ${CYAN}export PATH=\"\$HOME/.local/bin:\$PATH\"${RESET}"
    echo ""
fi

echo "To start coding right away, simply run:"
echo "  ${CYAN}${BOLD}agy-full${RESET}"
echo ""
