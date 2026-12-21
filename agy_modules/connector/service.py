"""Run the connector as a background service, so the App always finds it.

Why this exists
---------------
A connector that only lives as long as a terminal window is useless to a
phone: the App reconnects whenever the screen wakes, and every reconnect
against a dead port reads as "server unreachable". The service keeps one
process listening, restarts it when it dies, and starts it again at login.

Two mechanisms, chosen by what the machine offers:

systemd --user
    The normal case on a desktop Linux. One unit file, `Restart=always`, and
    the password read from the state file so no secret sits in the unit.
`setsid` + pidfile
    Containers, WSL, and anything without a user session bus. Detached from
    the terminal so it survives the shell that started it.

The password is never written into the unit: `ExecStart` carries only host and
port, and the server reads the rest from `~/.gemini/antigravity-cli/connector/
server.json` (0600). That also means rotating the password is one write, not
an edit of a file systemd owns.
"""
from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

from .pairing import DEFAULT_STATE_DIR, resolve_password, store_password

UNIT_NAME = "agy-connector.service"
SOCKET_UNIT_NAME = "agy-connector.socket"
PID_FILE = os.path.join(DEFAULT_STATE_DIR, "connector.pid")
LOG_FILE = os.path.join(DEFAULT_STATE_DIR, "connector.log")


def _unit_dir() -> str:
    base = os.environ.get("XDG_CONFIG_HOME") or os.path.expanduser("~/.config")
    return os.path.join(base, "systemd", "user")


def unit_path() -> str:
    return os.path.join(_unit_dir(), UNIT_NAME)


def socket_unit_path() -> str:
    return os.path.join(_unit_dir(), SOCKET_UNIT_NAME)


def _systemctl(*args: str) -> Tuple[int, str]:
    """Run systemctl --user; (returncode, combined output).

    Never raises: a missing or unreachable user bus is a normal state on the
    machines where the pidfile fallback is the right answer.
    """
    try:
        result = subprocess.run(
            ["systemctl", "--user", *args],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return 1, f"{type(exc).__name__}: {exc}"
    return result.returncode, (result.stdout or "") + (result.stderr or "")


def has_systemd() -> bool:
    """True when a user session bus answers, not merely when the binary exists."""
    if not shutil.which("systemctl"):
        return False
    code, _ = _systemctl("is-system-running")
    # `is-system-running` returns non-zero for "degraded", which is still a
    # working bus; a bus that is absent answers with a connection error.
    if code == 0:
        return True
    code, output = _systemctl("show-environment")
    return code == 0 and "=" in output


def launcher_path(repo_dir: Optional[str] = None) -> str:
    """The `bin/agy-connector` launcher, resolved from this package."""
    if repo_dir:
        return os.path.join(repo_dir, "bin", "agy-connector")
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.normpath(os.path.join(here, "..", "..", "bin", "agy-connector"))


def _service_path() -> str:
    """PATH for the unit: the user's own bin dirs first, then the system ones.

    The service must be able to run `agy`, and `agy` is installed per user.
    Taking the current PATH would bake in whatever shell started the install,
    so the list is explicit and stable.
    """
    home = os.path.expanduser("~")
    return ":".join([
        os.path.join(home, ".local", "bin"),
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
    ])


def render_socket_unit(host: str, port: int, launcher: str) -> str:
    """Socket unit so systemd holds the listening port across service restarts."""
    repo_dir = os.path.dirname(os.path.dirname(os.path.abspath(launcher)))
    listen = f"{host}:{port}" if host and host not in ("::",) else str(port)
    return "\n".join([
        "[Unit]",
        "Description=Antigravity connector socket (zero-downtime listener)",
        f"Documentation=file://{os.path.join(repo_dir, 'docs', 'connector.md')}",
        "",
        "[Socket]",
        f"ListenStream={listen}",
        "ReusePort=yes",
        "Backlog=128",
        f"Service={UNIT_NAME}",
        "",
        "[Install]",
        "WantedBy=sockets.target",
        "",
    ])


def render_unit(host: str, port: int, launcher: str,
                python: Optional[str] = None) -> str:
    """The unit file text. No password, no token, no secret of any kind.

    The unit runs the module, not the shell launcher, so a changed PATH or a
    missing `bash` cannot break it.
    """
    interpreter = python or sys.executable or "/usr/bin/python3"
    repo_dir = os.path.dirname(os.path.dirname(os.path.abspath(launcher)))
    return "\n".join([
        "[Unit]",
        "Description=Antigravity connector (serve sessions to the OpenCode App)",
        f"Documentation=file://{os.path.join(repo_dir, 'docs', 'connector.md')}",
        f"Requires={SOCKET_UNIT_NAME}",
        f"After=network-online.target {SOCKET_UNIT_NAME}",
        # A tight restart loop must not hammer the disk or the CPU. These two
        # keys belong to [Unit]; in [Service] systemd ignores them silently.
        "StartLimitIntervalSec=60",
        "StartLimitBurst=5",
        "",
        "[Service]",
        "Type=simple",
        f"WorkingDirectory={repo_dir}",
        f"Environment=PYTHONPATH={repo_dir}",
        # systemd starts with PATH=/usr/local/bin:/usr/bin:… — `agy` lives in
        # ~/.local/bin, so without this line every prompt died with
        # "agy not found in PATH" while the service itself looked healthy.
        f"Environment=PATH={_service_path()}",
        # `-m`, not the file path: the module uses relative imports, which a
        # plain script start turns into "attempted relative import with no
        # known parent package".
        "ExecStart=" + " ".join([
            interpreter, "-m", "agy_modules.connector.service",
            "--run", "--host", host, "--port", str(port),
        ]),
        # Only stop the Python HTTP process on restart so in-flight `agy`
        # sessions and `agy server` children survive connector replacements.
        "KillMode=process",
        "TimeoutStopSec=10",
        "Restart=always",
        "RestartSec=3",
        "",
        "[Install]",
        "WantedBy=default.target",
        "",
    ])


def _wait_until_listening(port: int, host: str = "127.0.0.1",
                          timeout: float = 6.0) -> bool:
    """True once something accepts connections on the port.

    `systemctl restart` returns 0 as soon as the job is accepted, which is
    also true for a unit that then crash-loops. Asking the socket is the only
    answer that cannot be wrong.
    """
    import socket

    probe_host = "127.0.0.1" if host in ("0.0.0.0", "::", "") else host
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.settimeout(0.4)
            if probe.connect_ex((probe_host, port)) == 0:
                return True
        time.sleep(0.2)
    return False


def _generate_password() -> str:
    import secrets

    return secrets.token_urlsafe(24)


def install(host: str, port: int, password: Optional[str] = None,
            repo_dir: Optional[str] = None, enable: bool = True) -> Dict[str, Any]:
    """Write the unit, store the password, and start the service.

    Returns a dict describing what happened, so the CLI can print an honest
    summary instead of assuming success.
    """
    launcher = launcher_path(repo_dir)
    if not os.path.exists(launcher):
        raise FileNotFoundError(f"launcher not found: {launcher}")

    secret = password or resolve_password() or _generate_password()
    # Persisted before the unit starts: the service reads it on boot, so the
    # first start after a reboot does not need any flag.
    store_password(secret, host=host, port=port)

    if has_systemd():
        directory = _unit_dir()
        os.makedirs(directory, exist_ok=True)
        path = unit_path()
        sock_path = socket_unit_path()
        with open(sock_path, "w", encoding="utf-8") as handle:
            handle.write(render_socket_unit(host, port, launcher))
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(render_unit(host, port, launcher))
        _systemctl("daemon-reload")
        if enable:
            _systemctl("enable", SOCKET_UNIT_NAME)
            _systemctl("enable", UNIT_NAME)
        sock_code, _ = _systemctl("is-active", SOCKET_UNIT_NAME)
        if sock_code != 0:
            # First-time transition from non-socket-activated service: release
            # the port so systemd can bind the persistent socket unit.
            _systemctl("stop", UNIT_NAME)
            _systemctl("start", SOCKET_UNIT_NAME)
        code, output = _systemctl("restart", UNIT_NAME)
        listening = _wait_until_listening(port, host)
        return {
            "mode": "systemd",
            "unit": path,
            "socket_unit": sock_path,
            "enabled": enable,
            "started": code == 0 and listening,
            "listening": listening,
            "detail": output.strip(),
            "password": secret,
            "host": host,
            "port": port,
        }

    return _install_pidfile(host, port, secret, launcher)


def _install_pidfile(host: str, port: int, password: str,
                     launcher: str) -> Dict[str, Any]:
    """Start a detached process and record its pid."""
    _stop_pidfile()
    os.makedirs(DEFAULT_STATE_DIR, exist_ok=True)
    command = [launcher, "--host", host, "--port", str(port),
               "--password", password]
    with open(LOG_FILE, "ab") as log:
        process = subprocess.Popen(
            command,
            stdout=log, stderr=log, stdin=subprocess.DEVNULL,
            # A new session is what lets it outlive the shell that ran install.
            start_new_session=True,
        )
    with open(PID_FILE, "w", encoding="utf-8") as handle:
        handle.write(str(process.pid))
    listening = _wait_until_listening(port, host)
    return {
        "mode": "pidfile",
        "pid": process.pid,
        "pidfile": PID_FILE,
        "log": LOG_FILE,
        "started": process.poll() is None and listening,
        "listening": listening,
        "password": password,
        "host": host,
        "port": port,
    }


def _stop_pidfile() -> bool:
    """Stop the process named in the pidfile, if it is still ours."""
    try:
        with open(PID_FILE, "r", encoding="utf-8") as handle:
            pid = int(handle.read().strip())
    except (OSError, ValueError):
        return False
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        pass
    for _ in range(20):
        time.sleep(0.1)
        try:
            os.kill(pid, 0)
        except OSError:
            break
    try:
        os.unlink(PID_FILE)
    except OSError:
        pass
    return True


def uninstall() -> Dict[str, Any]:
    """Stop the service and remove the unit. Credentials are left alone."""
    removed: List[str] = []
    stopped = False
    if os.path.exists(unit_path()) or os.path.exists(socket_unit_path()):
        _systemctl("stop", UNIT_NAME)
        _systemctl("stop", SOCKET_UNIT_NAME)
        _systemctl("disable", UNIT_NAME)
        _systemctl("disable", SOCKET_UNIT_NAME)
        for p in (unit_path(), socket_unit_path()):
            try:
                os.unlink(p)
                removed.append(p)
            except OSError:
                pass
        _systemctl("daemon-reload")
        stopped = True
    if _stop_pidfile():
        stopped = True
    return {"stopped": stopped, "removed": removed}


def status() -> Dict[str, Any]:
    """What is running, and how it is being kept alive."""
    info: Dict[str, Any] = {"mode": "none", "running": False}
    if os.path.exists(unit_path()):
        code, output = _systemctl("is-active", UNIT_NAME)
        info.update({
            "mode": "systemd",
            "unit": unit_path(),
            "running": code == 0,
            "detail": output.strip(),
        })
        return info
    if os.path.exists(PID_FILE):
        try:
            with open(PID_FILE, "r", encoding="utf-8") as handle:
                pid = int(handle.read().strip())
        except (OSError, ValueError):
            pid = 0
        alive = False
        if pid:
            try:
                os.kill(pid, 0)
                alive = True
            except OSError:
                alive = False
        info.update({"mode": "pidfile", "pid": pid, "running": alive,
                     "log": LOG_FILE})
    return info


def restart(host: str = "0.0.0.0", port: int = 47800) -> Dict[str, Any]:
    """Restart whichever mechanism is installed."""
    if os.path.exists(unit_path()):
        code, output = _systemctl("restart", UNIT_NAME)
        listening = _wait_until_listening(port, host)
        return {"mode": "systemd", "ok": code == 0 and listening,
                "listening": listening, "detail": output.strip()}
    if os.path.exists(PID_FILE):
        password = resolve_password()
        if not password:
            return {"mode": "pidfile", "ok": False,
                    "detail": "no stored password; run `agy-connector service install`"}
        _stop_pidfile()
        info = _install_pidfile(host, port, password, launcher_path())
        info["ok"] = info["started"]
        return info
    return {"mode": "none", "ok": False, "detail": "nothing installed"}


def main(argv: Optional[List[str]] = None) -> int:
    """`python .../service.py --run ...` is the unit's ExecStart.

    Keeping the unit pointed at this module (rather than at the shell launcher)
    means a missing `bash` or a changed PATH cannot silently break the service.
    """
    import argparse

    parser = argparse.ArgumentParser(prog="agy-connector-service")
    parser.add_argument("--run", action="store_true",
                        help="run the server in the foreground (used by the unit)")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=47800)
    args = parser.parse_args(argv)

    if not args.run:
        parser.error("only --run is supported here")

    from .server import main as server_main

    # No password on the command line: it comes from the 0600 state file.
    return server_main(["--host", args.host, "--port", str(args.port)])


if __name__ == "__main__":
    sys.exit(main())
