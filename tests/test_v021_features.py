"""Unit tests for v0.2.1 features: image pins, Paused workflow status, and UI 2.61.0 Host-check 403 handling."""
from __future__ import annotations

import asyncio
import http.server
import json
import threading
import types
from contextlib import contextmanager
from pathlib import Path

import pytest

from legends_temporal import bootstrap, client, doctor, workflows
from legends_temporal.config import Profile

ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def _local_http_server(status: int, body: bytes, content_type: str = "application/json"):
    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _fmt, *_args):  # pragma: no cover - silence test server stderr
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield port
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


# ---------------- SDK 1.38.0 Paused status parity ----------------

@pytest.mark.parametrize("raw", ["paused", "Paused", "PAUSED", " paused "])
def test_workflow_build_query_accepts_paused_status(raw):
    assert workflows.STATUS_ALIASES["paused"] == "Paused"
    assert workflows.build_query(status=raw) == 'ExecutionStatus="Paused"'


def test_workflow_build_query_unknown_status_lists_paused():
    with pytest.raises(ValueError, match="Paused"):
        workflows.build_query(status="not-a-status")


def test_workflow_status_helper_handles_paused_enum():
    fake_enum = types.SimpleNamespace(name="PAUSED", value=8)
    assert workflows._status(fake_enum) == "PAUSED"
    from temporalio.client import WorkflowExecutionStatus

    if hasattr(WorkflowExecutionStatus, "PAUSED"):
        assert workflows._status(WorkflowExecutionStatus.PAUSED) == "PAUSED"


# ---------------- UI 2.61.0 loopback Host-header 403 detection ----------------

def test_ui_status_flags_403_host_not_allowed_direct_and_pinned():
    payload = b'{"message":"host not allowed"}\n'
    with _local_http_server(403, payload) as port:
        direct = client.ui_status(f"http://127.0.0.1:{port}/", timeout_s=3.0)
        assert direct["checked"] is True
        assert direct["status"] == 403
        assert direct["ok"] is False
        assert direct["error"] == "host not allowed"
        assert "TEMPORAL_UI_ALLOWED_HOSTS" in direct["hint"]

        pinned = client.ui_status(f"http://temporal.alias.test:{port}/", timeout_s=3.0, resolve_ip="127.0.0.1")
        assert pinned["checked"] is True
        assert pinned["via"] == "127.0.0.1"
        assert pinned["status"] == 403
        assert pinned["ok"] is False
        assert pinned["error"] == "host not allowed"
        assert "TEMPORAL_UI_ALLOWED_HOSTS" in pinned["hint"]


def test_ui_status_preserves_ok_for_auth_403_401_and_200():
    with _local_http_server(403, b"Forbidden: sign in required", "text/plain") as port:
        direct = client.ui_status(f"http://127.0.0.1:{port}/", timeout_s=3.0)
        assert direct["ok"] is True
        assert direct["status"] == 403
        assert "error" not in direct
        assert "hint" not in direct

        pinned = client.ui_status(f"http://temporal.alias.test:{port}/", timeout_s=3.0, resolve_ip="127.0.0.1")
        assert pinned["ok"] is True
        assert pinned["status"] == 403
        assert "error" not in pinned

    with _local_http_server(401, b"Unauthorized", "text/plain") as port:
        assert client.ui_status(f"http://127.0.0.1:{port}/", timeout_s=3.0)["ok"] is True
        assert client.ui_status(f"http://temporal.alias.test:{port}/", timeout_s=3.0, resolve_ip="127.0.0.1")["ok"] is True

    with _local_http_server(200, b"<html>ok</html>", "text/html") as port:
        assert client.ui_status(f"http://127.0.0.1:{port}/", timeout_s=3.0)["ok"] is True
        assert client.ui_status(f"http://temporal.alias.test:{port}/", timeout_s=3.0, resolve_ip="127.0.0.1")["ok"] is True

    with _local_http_server(500, b"Internal Server Error", "text/plain") as port:
        assert client.ui_status(f"http://127.0.0.1:{port}/", timeout_s=3.0)["ok"] is False
        assert client.ui_status(f"http://temporal.alias.test:{port}/", timeout_s=3.0, resolve_ip="127.0.0.1")["ok"] is False


def test_doctor_live_warns_on_ui_host_not_allowed(monkeypatch):
    async def fake_connect(_profile, timeout_s=10.0):
        return object()

    async def fake_describe_ns(_client, name):
        return {"name": name, "state": "REGISTERED", "retention_days": 7, "cluster": "local", "server_version": "1.32.4"}

    monkeypatch.setattr(doctor, "connect", fake_connect)
    monkeypatch.setattr("legends_temporal.namespaces.describe_namespace", fake_describe_ns)

    with _local_http_server(403, b'{"message":"host not allowed"}') as port:
        prof = Profile(
            name="local-alias",
            address="127.0.0.1:7233",
            namespace="default",
            watch_queues=[],
            ui_url=f"http://temporal.alias.test:{port}/",
            ui_resolve="127.0.0.1",
        )
        checks = {c["name"]: c for c in asyncio.run(doctor.live_checks(prof, timeout_s=3.0))}
        assert checks["ui_http"]["status"] == "WARN"
        assert checks["ui_http"]["detail"]["ok"] is False
        assert checks["ui_http"]["detail"]["error"] == "host not allowed"
        assert "TEMPORAL_UI_ALLOWED_HOSTS" in checks["ui_http"]["detail"]["hint"]


# ---------------- v0.2.1 image pin & docs parity ----------------

def test_v021_pins_and_docs_parity():
    assert bootstrap.TEMPORAL_SERVER_IMAGE == "temporalio/server:1.32.4"
    assert bootstrap.TEMPORAL_ADMIN_TOOLS_IMAGE == "temporalio/admin-tools:1.32.4"
    assert bootstrap.TEMPORAL_UI_IMAGE == "temporalio/ui:2.61.0"
    assert bootstrap.MIN_TEMPORAL_CLI_VERSION == (1, 10, 1)

    routes = json.loads((ROOT / "routes.json").read_text(encoding="utf-8"))
    compose_route = next(r for r in routes["cli_routes"] if r["command"] == "bootstrap compose")
    assert "temporalio/server:1.32.4" in compose_route["summary"]
    assert "ui:2.61.0" in compose_route["summary"]

    recipe = (ROOT / "docs/AGENT-RECIPE.md").read_text(encoding="utf-8")
    assert "temporalio/server:1.32.4" in recipe
    assert "temporalio/admin-tools:1.32.4" in recipe
    assert "temporalio/ui:2.61.0" in recipe
    assert "1.38.0" in recipe

    integrations = (ROOT / "docs/INTEGRATIONS.md").read_text(encoding="utf-8")
    assert "temporalio/server:1.32.4" in integrations

    troubleshooting = (ROOT / "docs/TROUBLESHOOTING.md").read_text(encoding="utf-8")
    assert "TEMPORAL_UI_ALLOWED_HOSTS" in troubleshooting

    candidate = json.loads((ROOT / "docs/catalog-entry.candidate.json").read_text(encoding="utf-8"))
    assert candidate["version"] == "0.2.1"
    assert "server:1.32.4" in candidate["summary"]
    assert "ui:2.61.0" in candidate["summary"]
