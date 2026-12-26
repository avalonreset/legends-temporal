# SPDX-License-Identifier: MIT
"""Connection wrapper over temporalio.client.Client plus HTTP UI and SSH probes.

Every operation in this package returns plain JSON-serializable dicts.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .config import Profile

NO_WINDOW = 0x08000000 if os.name == "nt" else 0  # CREATE_NO_WINDOW

# Exit codes (see docs/CLI-CONTRACT.json)
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_USAGE = 2
EXIT_NOT_FOUND = 3
EXIT_WORKFLOW_FAILED = 4
EXIT_CONNECT = 5


class LegendsTemporalError(Exception):
    def __init__(self, code: str, message: str, exit_code: int = EXIT_ERROR):
        super().__init__(message)
        self.code = code
        self.message = message
        self.exit_code = exit_code

    def to_dict(self) -> dict[str, Any]:
        return {"ok": False, "error": self.code, "message": self.message}


def cluster_safe(exc: BaseException) -> str:
    """Short, single-line error text safe to show an agent (no stack, bounded)."""
    return f"{type(exc).__name__}: {' '.join(str(exc).split())[:300]}"


def require_temporalio():
    try:
        import temporalio  # noqa: F401
        return temporalio
    except ImportError as exc:  # pragma: no cover - exercised only without SDK
        raise LegendsTemporalError(
            "SDK_MISSING", "temporalio is not installed: python -m pip install temporalio", EXIT_USAGE) from exc


def _read_bytes(path: str) -> bytes:
    return Path(path).expanduser().read_bytes()


async def connect(profile: Profile, identity: str | None = None, timeout_s: float = 10.0):
    """Connect to Temporal with optional TLS/mTLS/API key. Raises LegendsTemporalError(CONNECT_FAILED)."""
    require_temporalio()
    from temporalio.client import Client
    from temporalio.service import TLSConfig

    inline_ca: bytes | None = getattr(profile, "_inline_tls_ca", None) or None
    inline_cert: bytes | None = getattr(profile, "_inline_tls_cert", None) or None
    inline_key: bytes | None = getattr(profile, "_inline_tls_key", None) or None

    tls: Any = False
    if profile.tls or profile.tls_cert or profile.tls_ca or inline_cert or inline_ca:
        tls = TLSConfig(
            server_root_ca_cert=inline_ca or (_read_bytes(profile.tls_ca) if profile.tls_ca else None),
            client_cert=inline_cert or (_read_bytes(profile.tls_cert) if profile.tls_cert else None),
            client_private_key=inline_key or (_read_bytes(profile.tls_key) if profile.tls_key else None),
            domain=profile.tls_server_name or None,
        )
    api_key = profile.api_key()
    if api_key and tls is False:
        tls = True  # API keys always travel over TLS
    kwargs: dict[str, Any] = {"namespace": profile.namespace, "tls": tls}
    if api_key:
        kwargs["api_key"] = api_key
    if identity:
        kwargs["identity"] = identity
    try:
        return await asyncio.wait_for(Client.connect(profile.address, **kwargs), timeout=timeout_s)
    except asyncio.TimeoutError as exc:
        raise LegendsTemporalError("CONNECT_TIMEOUT", f"no answer from {profile.address} in {timeout_s}s",
                                   EXIT_CONNECT) from exc
    except Exception as exc:  # noqa: BLE001 - SDK raises several RuntimeError shapes
        raise LegendsTemporalError("CONNECT_FAILED", f"{profile.address}: {exc}", EXIT_CONNECT) from exc


def run(coro):
    return asyncio.run(coro)


# ---------- conversion helpers ----------

def iso(value: Any) -> str | None:
    """datetime or protobuf Timestamp -> ISO-8601 UTC string."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if hasattr(value, "seconds") and hasattr(value, "nanos"):
        if not value.seconds and not value.nanos:
            return None
        dt = datetime.fromtimestamp(value.seconds + value.nanos / 1e9, tz=timezone.utc)
        return dt.isoformat().replace("+00:00", "Z")
    return str(value)


def seconds(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, timedelta):
        return value.total_seconds()
    if hasattr(value, "seconds") and hasattr(value, "nanos"):
        return value.seconds + value.nanos / 1e9
    return float(value)


def decode_payloads(payloads: Any) -> list[Any]:
    """Decode a Payloads protobuf (or list of Payload) with the default JSON converter."""
    if payloads is None:
        return []
    items = list(getattr(payloads, "payloads", payloads))
    if not items:
        return []
    from temporalio.converter import default
    conv = default().payload_converter
    out = []
    for p in items:
        try:
            out.append(conv.from_payloads([p])[0])
        except Exception:  # noqa: BLE001
            out.append({"undecodable_payload_bytes": len(getattr(p, "data", b""))})
    return out


def jsonable(value: Any) -> Any:
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [jsonable(v) for v in value]
    if isinstance(value, datetime):
        return iso(value)
    if isinstance(value, timedelta):
        return value.total_seconds()
    if hasattr(value, "__dataclass_fields__"):
        return {k: jsonable(getattr(value, k)) for k in value.__dataclass_fields__}
    if hasattr(value, "name") and hasattr(value, "value"):  # enums
        return value.name
    return str(value)


def dumps(value: Any, pretty: bool = True) -> str:
    return json.dumps(jsonable(value), indent=2 if pretty else None, ensure_ascii=False, sort_keys=False)


# ---------- non-gRPC probes ----------

_HOST_NOT_ALLOWED_HINT = (
    "Temporal UI >=2.61.0 rejects non-localhost/non-IP Host headers on loopback binds; "
    "set TEMPORAL_UI_ALLOWED_HOSTS=<hostname> (or allowedHosts in UI config)."
)


def _is_host_not_allowed(status: int, body: str) -> bool:
    return status == 403 and "host not allowed" in (body or "").lower()


def _ui_result(url: str, status: int, body: str = "", *, via: str = "") -> dict[str, Any]:
    out: dict[str, Any] = {"checked": True, "url": url}
    if via:
        out["via"] = via
    out["status"] = status
    if _is_host_not_allowed(status, body):
        out["ok"] = False
        out["error"] = "host not allowed"
        out["hint"] = _HOST_NOT_ALLOWED_HINT
        return out
    out["ok"] = 200 <= status < 400 or status in (401, 403)
    return out


def _pinned_get(url: str, ip: str, timeout_s: float) -> tuple[int, str]:
    """GET url while connecting to `ip` (TLS SNI and Host stay the URL's hostname)."""
    import http.client
    import socket as _socket
    import ssl
    from urllib.parse import urlsplit

    parts = urlsplit(url)
    host = parts.hostname or ""
    port = parts.port or (443 if parts.scheme == "https" else 80)
    raw = _socket.create_connection((ip.strip("[]"), port), timeout=timeout_s)
    if parts.scheme == "https":
        try:
            sock = ssl.create_default_context().wrap_socket(raw, server_hostname=host)
        except BaseException:
            raw.close()
            raise
        conn = http.client.HTTPSConnection(host, port, timeout=timeout_s)
    else:
        sock = raw
        conn = http.client.HTTPConnection(host, port, timeout=timeout_s)
    conn.sock = sock
    target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    try:
        conn.request("GET", target, headers={"User-Agent": "legends-temporal-doctor"})
        resp = conn.getresponse()
        body = resp.read(512).decode("utf-8", errors="replace") if resp.status == 403 else ""
        return resp.status, body
    finally:
        conn.close()


def ui_status(url: str, timeout_s: float = 8.0, resolve_ip: str = "") -> dict[str, Any]:
    if not url:
        return {"checked": False, "reason": "no ui_url configured"}
    if resolve_ip:
        try:
            res = _pinned_get(url, resolve_ip, timeout_s)
            status, body = res if isinstance(res, tuple) else (res, "")
            return _ui_result(url, status, body, via=resolve_ip)
        except Exception as exc:  # noqa: BLE001
            return {"checked": True, "url": url, "via": resolve_ip, "ok": False, "error": str(exc)[:200]}
    req = urllib.request.Request(url, method="GET", headers={"User-Agent": "legends-temporal-doctor"})
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:  # noqa: S310 - operator-configured URL
            return _ui_result(url, resp.status)
    except urllib.error.HTTPError as exc:
        body = ""
        try:
            if exc.code == 403:
                body = exc.read(512).decode("utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            body = ""
        finally:
            try:
                exc.close()
            except Exception:  # noqa: BLE001
                pass
        return _ui_result(url, exc.code, body)
    except Exception as exc:  # noqa: BLE001
        return {"checked": True, "url": url, "ok": False, "error": str(exc)[:200]}


_SAFE_SSH_HOST_RE = re.compile(r"[^\s\x00-\x1f]+")
_SAFE_SYSTEMD_UNIT_RE = re.compile(r"[A-Za-z0-9_.@-]+")


def ssh_systemd(host: str, units: list[str], user_units: bool = True, ssh_bin: str = "ssh",
                timeout_s: float = 20.0) -> dict[str, Any]:
    """Read-only `systemctl is-active` over SSH (BatchMode, no password prompts)."""
    if not host or not units:
        return {"checked": False, "reason": "no ssh host/units configured"}
    if host.startswith("-") or not _SAFE_SSH_HOST_RE.fullmatch(host):
        return {"checked": True, "host": host, "ok": False, "error": "invalid ssh host"}
    for u in units:
        if not isinstance(u, str) or not _SAFE_SYSTEMD_UNIT_RE.fullmatch(u):
            return {"checked": True, "host": host, "ok": False, "error": f"invalid systemd unit name: {u!r}"}
    scope = "--user " if user_units else ""
    remote = " ; ".join(f"echo {u}=$(systemctl {scope}is-active {u})" for u in units)
    cmd = [ssh_bin, "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "--", host, remote]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_s, creationflags=NO_WINDOW)
    except FileNotFoundError:
        return {"checked": True, "ok": False, "error": f"ssh binary not found: {ssh_bin}"}
    except subprocess.TimeoutExpired:
        return {"checked": True, "ok": False, "error": "ssh timed out"}
    states: dict[str, str] = {}
    for line in proc.stdout.splitlines():
        if "=" in line:
            k, _, v = line.partition("=")
            states[k.strip()] = v.strip()
    ok = proc.returncode in (0, 3) and bool(states) and all(v == "active" for v in states.values())
    out: dict[str, Any] = {"checked": True, "host": host, "units": states, "ok": ok}
    if not states:
        out["error"] = (proc.stderr or "no output")[-300:]
    return out
