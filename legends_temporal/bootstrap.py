# SPDX-License-Identifier: MIT
"""Zero-to-running Temporal cluster and ScriptJob worker bootstrap helpers.

`legends-temporal bootstrap` solves three classic adoption traps:
  1. `bootstrap local`: Standard `temporal server start-dev` runs in-memory only and
     wipes every schedule on restart. `bootstrap local` enforces `--db-filename`
     SQLite persistence, previews the command (`--dry-run`), and with `--start`
     spawns the local server in the background and waits for gRPC readiness.
  2. `bootstrap compose`: Self-hosted Docker Compose stacks often bind gRPC 7233 to
     0.0.0.0, exposing an unauthenticated Temporal frontend to the public internet.
     `bootstrap compose` generates a hardened PostgreSQL 16 + Temporal Server +
     Temporal UI + control-worker `docker-compose.yml` bound strictly to 127.0.0.1
     (or an explicit Tailscale IP via `--bind-ip`).
  3. `bootstrap systemd`: Generates Linux systemd unit files for the ScriptJob
     worker (`legends-temporal-worker.service`) and a daily PostgreSQL `pg_dump`
     backup timer deliberately kept outside Temporal.
"""
from __future__ import annotations

import ipaddress
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from .config import Profile, tcp_reachable

NO_WINDOW = 0x08000000 if os.name == "nt" else 0

TEMPORAL_POSTGRES_IMAGE = "postgres:16-alpine"
TEMPORAL_SERVER_IMAGE = "temporalio/server:1.32.4"
TEMPORAL_ADMIN_TOOLS_IMAGE = "temporalio/admin-tools:1.32.4"
TEMPORAL_UI_IMAGE = "temporalio/ui:2.61.0"

MIN_TEMPORAL_CLI_VERSION = (1, 10, 1)
MIN_TEMPORAL_CLI_VERSION_STR = "1.10.1"
_TEMPORAL_CLI_VER_RE = re.compile(r"\btemporal\s+version\s+v?(\d+)\.(\d+)(?:\.(\d+))?\b", re.IGNORECASE)
_SEMVER_RE = re.compile(r"\bv?(\d+)\.(\d+)(?:\.(\d+))?\b")
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_VALID_ROLES = frozenset({"control", "exec", "all"})
_CGNAT_NET = ipaddress.IPv4Network("100.64.0.0/10")
_BROADCAST_V4 = ipaddress.IPv4Address("255.255.255.255")
_DOC_NETS = (
    ipaddress.IPv4Network("192.0.2.0/24"),
    ipaddress.IPv4Network("198.51.100.0/24"),
    ipaddress.IPv4Network("203.0.113.0/24"),
    ipaddress.IPv6Network("2001:db8::/32"),
)


def parse_semver(text: str | None) -> tuple[int, int, int] | None:
    """Extract major.minor[.patch] version tuple from CLI output, preferring anchored `temporal version`."""
    if not text:
        return None
    match = _TEMPORAL_CLI_VER_RE.search(text) or _SEMVER_RE.search(text)
    if not match:
        return None
    return (int(match.group(1)), int(match.group(2)), int(match.group(3) or 0))


def _validate_ident(label: str, value: Any) -> str:
    if not isinstance(value, str) or not _SAFE_IDENT_RE.fullmatch(value):
        raise ValueError(
            f"Invalid {label} {value!r}: must match ^[A-Za-z0-9._-]+$ "
            "(no spaces, quotes, or control characters)."
        )
    return value


def _validate_port(label: str, port: Any) -> int:
    if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
        raise ValueError(f"Invalid {label} {port!r}: must be an integer between 1 and 65535.")
    return port


def _is_link_or_junction(path: Path) -> bool:
    if path.is_symlink():
        return True
    is_junction = getattr(path, "is_junction", None)
    return bool(is_junction and is_junction())


def _write_bootstrap_files(out_dir: Path, files: dict[str, str]) -> None:
    """Safely write bootstrap files with LF line endings, refusing symlinked/junctioned dirs or targets."""
    for candidate in (out_dir, *out_dir.parents):
        if _is_link_or_junction(candidate):
            raise ValueError(f"Refusing to write through symlink or junction: {candidate}")
    out_dir.mkdir(parents=True, exist_ok=True)
    if _is_link_or_junction(out_dir):
        raise ValueError(f"Refusing to write through symlink or junction: {out_dir}")
    resolved_out = out_dir.resolve()
    for fpath, content in files.items():
        target = Path(fpath)
        if _is_link_or_junction(target):
            raise ValueError(f"Refusing to overwrite symlink or junction: {target}")
        if target.parent.resolve() != resolved_out:
            raise ValueError(f"Refusing to write outside output directory: {target}")
        target.write_text(content, encoding="utf-8", newline="\n")


def detect_temporal_cli(
    cli_path: str | None = None,
    *,
    runner: Any = subprocess.run,
) -> dict[str, Any]:
    """Detect optional `temporal` CLI binary and verify minimum version >= 1.10.1."""
    resolved = shutil.which("temporal") if cli_path is None else (cli_path or None)
    if not resolved:
        return {
            "found": False,
            "path": None,
            "version": None,
            "meets_minimum": False,
            "min_version": MIN_TEMPORAL_CLI_VERSION_STR,
            "hint": (
                f"Install Temporal CLI >= {MIN_TEMPORAL_CLI_VERSION_STR} "
                "(includes Chrome 158+ Web UI CSP fix #4126): "
                "`brew install temporal`, `scoop install temporal-cli`, or "
                "https://temporal.io/setup/install-temporal-cli"
            ),
        }

    output = ""
    returncode: int | None = None
    try:
        proc = runner(
            [resolved, "--version"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
            creationflags=NO_WINDOW,
        )
        returncode = getattr(proc, "returncode", 0)
        output = f"{getattr(proc, 'stdout', '') or ''}\n{getattr(proc, 'stderr', '') or ''}"
    except (OSError, subprocess.SubprocessError):
        output = ""
        returncode = None

    if returncode is not None and returncode != 0:
        return {
            "found": True,
            "path": resolved,
            "version": None,
            "meets_minimum": False,
            "min_version": MIN_TEMPORAL_CLI_VERSION_STR,
            "hint": (
                f"`temporal --version` exited with code {returncode}; ensure Temporal CLI >= "
                f"{MIN_TEMPORAL_CLI_VERSION_STR} is properly installed and executable."
            ),
        }

    parsed = parse_semver(output)
    if parsed is None:
        return {
            "found": True,
            "path": resolved,
            "version": None,
            "meets_minimum": False,
            "min_version": MIN_TEMPORAL_CLI_VERSION_STR,
            "hint": (
                f"Could not parse `temporal --version`; ensure Temporal CLI >= {MIN_TEMPORAL_CLI_VERSION_STR} "
                "for Chrome 158+ Web UI CSP compatibility."
            ),
        }

    ver_str = f"{parsed[0]}.{parsed[1]}.{parsed[2]}"
    meets = parsed >= MIN_TEMPORAL_CLI_VERSION
    hint = None
    if not meets:
        hint = (
            f"Upgrade Temporal CLI from {ver_str} to >= {MIN_TEMPORAL_CLI_VERSION_STR} "
            "(includes Chrome 158+ Web UI CSP fix #4126): "
            "`brew upgrade temporal` or `scoop update temporal-cli`."
        )
    return {
        "found": True,
        "path": resolved,
        "version": ver_str,
        "meets_minimum": meets,
        "min_version": MIN_TEMPORAL_CLI_VERSION_STR,
        "hint": hint,
    }


def plan_local(
    profile: Profile,
    *,
    db_path: str | None = None,
    port: int = 7233,
    ui_port: int = 8233,
    namespace: str | None = None,
    start: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Plan or launch a SQLite-persisted local Temporal dev server."""
    _validate_ident("profile.name", profile.name)
    ns = _validate_ident("namespace", namespace if namespace is not None else (profile.namespace or "default"))
    _validate_ident("workflow_queue", profile.workflow_queue or "legends-temporal")
    port = _validate_port("port", port)
    ui_port = _validate_port("ui_port", ui_port)
    resolved_db = Path(db_path).expanduser() if db_path else (Path.home() / ".legends-temporal" / "temporal-dev.db")
    cli_info = detect_temporal_cli()
    temporal_bin = cli_info["path"]
    address = f"127.0.0.1:{port}"
    ui_url = f"http://127.0.0.1:{ui_port}"
    cmd = [
        temporal_bin or "temporal",
        "server",
        "start-dev",
        "--db-filename",
        str(resolved_db),
        "--port",
        str(port),
        "--ui-port",
        str(ui_port),
        "--namespace",
        ns,
    ]
    already_running = tcp_reachable(address, timeout=0.8)
    out: dict[str, Any] = {
        "ok": True,
        "target": "local",
        "dry_run": dry_run or not start,
        "temporal_cli_found": cli_info["found"],
        "temporal_cli_path": temporal_bin,
        "temporal_cli_version": cli_info["version"],
        "temporal_cli_min_version": cli_info["min_version"],
        "temporal_cli_meets_minimum": cli_info["meets_minimum"],
        "address": address,
        "ui_url": ui_url,
        "namespace": ns,
        "db_path": str(resolved_db),
        "persistent": True,
        "already_running": already_running,
        "command": cmd,
        "worker_command": [sys.executable, "-m", "legends_temporal", "--address", address, "--namespace", ns, "worker", "--role", "all"],
    }
    if cli_info["found"] and not cli_info["meets_minimum"] and cli_info["hint"]:
        out["upgrade_hint"] = cli_info["hint"]
    if not start or dry_run:
        out["action"] = "already-running" if already_running else "would-start"
        if not temporal_bin:
            out["install_hint"] = (
                f"{cli_info['hint']} Then re-run with --start."
            )
        return out

    if already_running:
        out["action"] = "already-running"
        return out
    if not temporal_bin:
        return {
            **out,
            "ok": False,
            "error": "TEMPORAL_CLI_MISSING",
            "message": (
                f"The `temporal` CLI binary (>= {MIN_TEMPORAL_CLI_VERSION_STR}) is not on PATH; "
                "install it or use `legends-temporal bootstrap compose` for Docker."
            ),
        }

    resolved_db.parent.mkdir(parents=True, exist_ok=True)
    log_path = resolved_db.parent / "temporal-dev.log"
    with open(log_path, "ab") as log_fh:
        proc = subprocess.Popen(
            cmd,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            creationflags=NO_WINDOW,
            start_new_session=(os.name != "nt"),
        )
    deadline = time.monotonic() + 15.0
    ready = False
    while time.monotonic() < deadline:
        if tcp_reachable(address, timeout=0.5):
            ready = True
            break
        if proc.poll() is not None:
            break
        time.sleep(0.25)
    out.update(
        ok=ready,
        action="started" if ready else "start-failed",
        pid=proc.pid,
        log_path=str(log_path),
    )
    if not ready:
        out["message"] = f"temporal server start-dev did not answer on {address} within 15s (see {log_path})"
    return out


def _parse_bind_ip(bind_ip: str) -> tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, str, str]:
    """Validate bind_ip, allowing only loopback, private, link-local, or CGNAT (100.64.0.0/10) addresses."""
    if not isinstance(bind_ip, str):
        raise ValueError(
            "Invalid bind_ip: must be a non-empty IPv4 or IPv6 address "
            "(use 127.0.0.1, ::1, or a private Tailscale/WireGuard IP)."
        )
    raw = bind_ip.strip()
    if raw.startswith("[") and raw.endswith("]"):
        raw = raw[1:-1].strip()
    if not raw or "%" in raw:
        raise ValueError(
            f"Invalid bind_ip {bind_ip!r}: must be a non-empty, unscoped IPv4 or IPv6 address "
            "(use 127.0.0.1, ::1, or a private Tailscale/WireGuard IP)."
        )
    try:
        ip = ipaddress.ip_address(raw)
    except ValueError as exc:
        raise ValueError(
            f"Invalid bind_ip {bind_ip!r}: must be a valid IPv4 or IPv6 address "
            "(use 127.0.0.1, ::1, or a private Tailscale/WireGuard IP)."
        ) from exc
    if getattr(ip, "scope_id", None):
        raise ValueError(
            f"Refusing scoped IPv6 bind_ip {bind_ip!r}; "
            "use 127.0.0.1, ::1, or an unscoped private Tailscale/WireGuard IP."
        )
    effective = ip.ipv4_mapped if (isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None) else ip
    if effective.is_unspecified:
        raise ValueError(
            f"Refusing to bind unauthenticated Temporal gRPC to unspecified address {ip}; "
            "use 127.0.0.1, ::1, or a private Tailscale/WireGuard IP."
        )
    if effective.is_multicast or effective == _BROADCAST_V4:
        raise ValueError(
            f"Refusing to bind unauthenticated Temporal gRPC to multicast/broadcast address {ip}; "
            "use 127.0.0.1, ::1, or a private Tailscale/WireGuard IP."
        )
    if any(effective in net for net in _DOC_NETS if effective.version == net.version):
        raise ValueError(
            f"Refusing to bind unauthenticated Temporal gRPC to documentation address {ip}; "
            "use 127.0.0.1, ::1, or a private Tailscale/WireGuard IP."
        )
    in_cgnat = isinstance(effective, ipaddress.IPv4Address) and effective in _CGNAT_NET
    is_allowed_scope = effective.is_loopback or effective.is_private or effective.is_link_local or in_cgnat
    if effective.is_global or not is_allowed_scope:
        raise ValueError(
            f"Refusing to bind unauthenticated Temporal gRPC to non-private address {ip}; "
            "use 127.0.0.1, ::1, or a private Tailscale/WireGuard IP."
        )
    canonical = str(ip)
    host_bind = f"[{canonical}]" if ip.version == 6 else canonical
    return ip, canonical, host_bind


def plan_compose(
    profile: Profile,
    *,
    output_dir: str = "./temporal-stack",
    bind_ip: str = "127.0.0.1",
    grpc_port: int = 7233,
    ui_port: int = 8088,
    namespace: str | None = None,
    write: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Generate a hardened self-hosted PostgreSQL + Temporal + UI + control-worker Docker Compose blueprint."""
    ip, canonical_ip, host_bind = _parse_bind_ip(bind_ip)
    _validate_ident("profile.name", profile.name)
    ns = _validate_ident("namespace", namespace if namespace is not None else (profile.namespace or "default"))
    wq = _validate_ident("workflow_queue", profile.workflow_queue or "legends-temporal")
    grpc_port = _validate_port("grpc_port", grpc_port)
    ui_port = _validate_port("ui_port", ui_port)
    out_dir = Path(output_dir)
    grpc_address = f"{host_bind}:{grpc_port}"
    ui_url = f"http://{host_bind}:{ui_port}"
    cors_origins = f"http://localhost:{ui_port}" if ip.is_loopback else f"http://localhost:{ui_port},{ui_url}"

    ns_setup_cmd = (
        f"docker compose --profile admin run --rm temporal-admin-tools "
        f"temporal operator namespace create --namespace {ns} --retention 30d"
    )
    compose_yaml = f"""# Generated by legends-temporal bootstrap compose
# Hardened self-hosted Temporal stack: gRPC and UI bind strictly to {canonical_ip} (never 0.0.0.0 or ::).
# - Server {TEMPORAL_SERVER_IMAGE} meets the >=1.28 server floor required by official temporalio/temporal-mcp.
# - UI {TEMPORAL_UI_IMAGE} includes the Chrome 158+ CSP fix (#4126) and Workflow Execution Chain view.
# - temporal-schema-setup runs idempotent temporal-sql-tool migrations via {TEMPORAL_ADMIN_TOOLS_IMAGE}.
# - First-time namespace registration (run once after `docker compose up -d`):
#     {ns_setup_cmd}
services:
  temporal-postgres:
    image: {TEMPORAL_POSTGRES_IMAGE}
    container_name: legends-temporal-postgres
    restart: unless-stopped
    environment:
      POSTGRES_USER: ${{TEMPORAL_PG_USER:-temporal}}
      POSTGRES_PASSWORD: ${{TEMPORAL_PG_PASSWORD:?Set TEMPORAL_PG_PASSWORD in .env}}
      POSTGRES_DB: temporal
    volumes:
      - temporal_pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $${{TEMPORAL_PG_USER:-temporal}} -d temporal"]
      interval: 5s
      timeout: 5s
      retries: 10

  temporal-schema-setup:
    image: {TEMPORAL_ADMIN_TOOLS_IMAGE}
    container_name: legends-temporal-schema-setup
    restart: "no"
    depends_on:
      temporal-postgres:
        condition: service_healthy
    environment:
      POSTGRES_USER: ${{TEMPORAL_PG_USER:-temporal}}
      SQL_PASSWORD: ${{TEMPORAL_PG_PASSWORD:?Set TEMPORAL_PG_PASSWORD in .env}}
    entrypoint: ["/bin/sh", "-ec"]
    command:
      - |
        temporal-sql-tool --plugin postgres12 --ep temporal-postgres -p 5432 -u "$$POSTGRES_USER" --db temporal create-database || true
        temporal-sql-tool --plugin postgres12 --ep temporal-postgres -p 5432 -u "$$POSTGRES_USER" --db temporal setup-schema -v 0.0 || true
        temporal-sql-tool --plugin postgres12 --ep temporal-postgres -p 5432 -u "$$POSTGRES_USER" --db temporal update-schema -d /etc/temporal/schema/postgresql/v12/temporal/versioned
        temporal-sql-tool --plugin postgres12 --ep temporal-postgres -p 5432 -u "$$POSTGRES_USER" --db temporal_visibility create-database || true
        temporal-sql-tool --plugin postgres12 --ep temporal-postgres -p 5432 -u "$$POSTGRES_USER" --db temporal_visibility setup-schema -v 0.0 || true
        temporal-sql-tool --plugin postgres12 --ep temporal-postgres -p 5432 -u "$$POSTGRES_USER" --db temporal_visibility update-schema -d /etc/temporal/schema/postgresql/v12/visibility/versioned

  temporal-server:
    image: {TEMPORAL_SERVER_IMAGE}
    container_name: legends-temporal-server
    restart: unless-stopped
    depends_on:
      temporal-schema-setup:
        condition: service_completed_successfully
    environment:
      DB: postgres12
      DB_PORT: "5432"
      POSTGRES_USER: ${{TEMPORAL_PG_USER:-temporal}}
      POSTGRES_PWD: ${{TEMPORAL_PG_PASSWORD:?Set TEMPORAL_PG_PASSWORD in .env}}
      POSTGRES_SEEDS: temporal-postgres
    ports:
      - "{host_bind}:{grpc_port}:7233"

  temporal-admin-tools:
    image: {TEMPORAL_ADMIN_TOOLS_IMAGE}
    container_name: legends-temporal-admin-tools
    profiles: ["admin"]
    depends_on:
      - temporal-server
    environment:
      TEMPORAL_ADDRESS: temporal-server:7233

  temporal-ui:
    image: {TEMPORAL_UI_IMAGE}
    container_name: legends-temporal-ui
    restart: unless-stopped
    depends_on:
      - temporal-server
    environment:
      TEMPORAL_ADDRESS: temporal-server:7233
      TEMPORAL_CORS_ORIGINS: {cors_origins}
    ports:
      - "{host_bind}:{ui_port}:8080"

volumes:
  temporal_pgdata:
"""
    env_example = f"""# Copy to .env and set a strong random database password before running `docker compose up -d`
TEMPORAL_PG_USER=temporal
TEMPORAL_PG_PASSWORD=replace_with_32_char_random_password
TEMPORAL_ADDRESS={grpc_address}
TEMPORAL_NAMESPACE={ns}
LEGENDS_TEMPORAL_WORKFLOW_QUEUE={wq}
"""
    files = {
        str(out_dir / "docker-compose.yml"): compose_yaml,
        str(out_dir / ".env.example"): env_example,
    }
    should_write = bool(write and not dry_run)
    if should_write:
        _write_bootstrap_files(out_dir, files)
    return {
        "ok": True,
        "target": "compose",
        "dry_run": not should_write,
        "action": "written" if should_write else "preview",
        "bind_ip": canonical_ip,
        "grpc_address": grpc_address,
        "ui_url": ui_url,
        "namespace": ns,
        "output_dir": str(out_dir),
        "images": {
            "postgres": TEMPORAL_POSTGRES_IMAGE,
            "server": TEMPORAL_SERVER_IMAGE,
            "admin_tools": TEMPORAL_ADMIN_TOOLS_IMAGE,
            "ui": TEMPORAL_UI_IMAGE,
        },
        "namespace_setup_command": ns_setup_cmd,
        "files": files,
    }


def plan_systemd(
    profile: Profile,
    *,
    output_dir: str = "./systemd",
    role: str = "control",
    write: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Generate Linux systemd service and backup timer units for legends-temporal."""
    _validate_ident("profile.name", profile.name)
    _validate_ident("namespace", profile.namespace or "default")
    _validate_ident("workflow_queue", profile.workflow_queue or "legends-temporal")
    if not isinstance(role, str) or role not in _VALID_ROLES:
        raise ValueError(f"Invalid role {role!r}: must be one of {sorted(_VALID_ROLES)}.")
    out_dir = Path(output_dir)
    worker_unit = f"""[Unit]
Description=legends-temporal ScriptJob Worker (role={role}, profile={profile.name})
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart={sys.executable} -m legends_temporal --profile {profile.name} worker --role {role}
Restart=always
RestartSec=5
Environment=PYTHONUTF8=1

[Install]
WantedBy=default.target
"""
    backup_service = """[Unit]
Description=legends-temporal PostgreSQL backup (deliberately outside Temporal)

[Service]
Type=oneshot
ExecStart=/usr/bin/env bash -c 'mkdir -p ~/.legends-temporal/backups && pg_dump -Fc temporal > ~/.legends-temporal/backups/temporal-$(date -u +%Y%m%dT%H%M%SZ).dump'
"""
    backup_timer = """[Unit]
Description=Daily PostgreSQL backup timer for legends-temporal

[Timer]
OnCalendar=*-*-* 03:30:00
Persistent=true

[Install]
WantedBy=timers.target
"""
    files = {
        str(out_dir / f"legends-temporal-worker-{role}.service"): worker_unit,
        str(out_dir / "legends-temporal-backup.service"): backup_service,
        str(out_dir / "legends-temporal-backup.timer"): backup_timer,
    }
    should_write = bool(write and not dry_run)
    if should_write:
        _write_bootstrap_files(out_dir, files)
    return {
        "ok": True,
        "target": "systemd",
        "dry_run": not should_write,
        "action": "written" if should_write else "preview",
        "role": role,
        "profile": profile.name,
        "output_dir": str(out_dir),
        "files": files,
    }
