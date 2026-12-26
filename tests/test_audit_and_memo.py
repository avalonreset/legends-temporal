"""Unit tests for full wire/policy/state spec drift diff in audit_cluster and schedule memo sync."""
from __future__ import annotations

import asyncio
from typing import Any

import pytest
from temporalio.client import ScheduleAlreadyRunningError
from temporalio.converter import DataConverter

from legends_temporal import audit, queues, schedules
from legends_temporal.config import Profile

PROFILE = Profile(
    name="t",
    address="127.0.0.1:9",
    namespace="ops",
    workflow_queue="ctl",
    exec_queue="exe",
    interpreter="python",
    cwd="/work",
    notify_channel="ops",
    timezone="America/New_York",
)


def _base_def() -> dict[str, Any]:
    return {
        "job_id": "job-alpha",
        "title": "Alpha Check",
        "script": "/work/alpha.py",
        "args": ["--flag", "1"],
        "cwd": "/work",
        "interpreter": "python",
        "queue": "exe",
        "timeout_s": 300,
        "wait_for_worker_s": 3600,
        "notify_channel": "ops",
        "cron": "15 8 * * *",
        "timezone": "America/New_York",
        "overlap": "SKIP",
        "jitter": "120s",
        "catchup_window": "600s",
        "paused": False,
    }


def _matching_desc(defn: dict[str, Any]) -> dict[str, Any]:
    return {
        "ok": True,
        "id": defn["job_id"],
        "memo": {"title": defn["title"]},
        "action": {
            "workflow_type": "ScriptJob",
            "id": defn["job_id"],
            "task_queue": PROFILE.workflow_queue,
            "args": [{
                "job_id": defn["job_id"],
                "title": defn["title"],
                "queue": defn["queue"],
                "interpreter": defn["interpreter"],
                "script": defn["script"],
                "args": list(defn["args"]),
                "cwd": defn["cwd"],
                "timeout_s": defn["timeout_s"],
                "wait_for_worker_s": defn["wait_for_worker_s"],
                "notify_channel": defn["notify_channel"],
                "cron": defn["cron"],
            }],
        },
        "spec": {
            "crons": [defn["cron"]],
            "calendars": [],
            "intervals": [],
            "timezone": defn["timezone"],
            "jitter_s": 120,
        },
        "policy": {
            "overlap": defn["overlap"],
            "catchup_window_s": 600,
            "pause_on_failure": False,
        },
        "state": {
            "paused": defn["paused"],
            "note": defn["title"],
            "limited_actions": False,
            "remaining_actions": None,
        },
        "info": {
            "num_actions": 1,
            "missed_catchup_window": 0,
            "skipped_overlap": 0,
            "running": [],
            "recent_actions": [],
            "next_runs": ["2026-12-20T13:15:00Z"],
        },
    }


def _patch_live(monkeypatch, desc: dict[str, Any]) -> None:
    async def fake_list(_client, limit=500):
        return {"ok": True, "count": 1, "schedules": [{"id": desc["id"]}]}

    async def fake_desc(_client, sid):
        assert sid == desc["id"]
        return desc

    async def fake_queue(_client, _ns, qname):
        return {
            "healthy": True,
            "live_pollers": 2,
            "workflow_pollers": [{"live": True}],
            "activity_pollers": [{"live": True}],
        }

    monkeypatch.setattr(schedules, "list_schedules", fake_list)
    monkeypatch.setattr(schedules, "describe_schedule", fake_desc)
    monkeypatch.setattr(queues, "describe_queue", fake_queue)


def test_audit_cluster_in_sync_when_all_fields_match(monkeypatch):
    defn = _base_def()
    _patch_live(monkeypatch, _matching_desc(defn))
    res = asyncio.run(audit.audit_cluster(object(), PROFILE, [defn]))
    assert res["drift"]["in_sync"] == ["job-alpha"]
    assert res["drift"]["spec_drifted"] == []


@pytest.mark.parametrize(
    "mutator,expected_prefix",
    [
        (lambda d: d["action"]["args"][0].update(script="/work/other.py"), "script:"),
        (lambda d: d["action"]["args"][0].update(args=["--flag", "2"]), "args:"),
        (lambda d: d["action"]["args"][0].update(interpreter="/usr/bin/python3"), "interpreter:"),
        (lambda d: d["action"]["args"][0].update(cwd="/tmp"), "cwd:"),
        (lambda d: d["action"]["args"][0].update(timeout_s=900), "timeout_s:"),
        (lambda d: d["action"]["args"][0].update(wait_for_worker_s=7200), "wait_for_worker_s:"),
        (lambda d: d["action"]["args"][0].update(notify_channel="lab"), "notify_channel:"),
        (lambda d: d["action"]["args"][0].update(title="Old Title"), "title:"),
        (lambda d: d["policy"].update(overlap="ALLOW_ALL"), "overlap:"),
        (lambda d: d["spec"].update(jitter_s=0), "jitter_s:"),
        (lambda d: d["policy"].update(catchup_window_s=3600), "catchup_window_s:"),
        (lambda d: d["state"].update(paused=True), "paused:"),
        (lambda d: d["memo"].update(title="Alpha Check (PAUSED)"), "memo.title:"),
    ],
)
def test_audit_cluster_detects_full_wire_policy_state_and_memo_drift(monkeypatch, mutator, expected_prefix):
    defn = _base_def()
    desc = _matching_desc(defn)
    mutator(desc)
    _patch_live(monkeypatch, desc)

    res = asyncio.run(audit.audit_cluster(object(), PROFILE, [defn]))
    assert res["drift"]["in_sync"] == []
    drifted = res["drift"]["spec_drifted"]
    assert len(drifted) == 1
    assert drifted[0]["job_id"] == "job-alpha"
    assert any(diff.startswith(expected_prefix) for diff in drifted[0]["differences"]), drifted[0]["differences"]


def test_apply_definitions_updates_schedule_memo_on_existing_schedule():
    captured: list[Any] = []

    class FakeWorkflowService:
        async def update_schedule(self, req, retry=True):
            captured.append((req, retry))

    class FakeClient:
        namespace = "ops"
        identity = "test-client"
        data_converter = DataConverter.default
        workflow_service = FakeWorkflowService()

        async def create_schedule(self, _sid, _schedule, memo=None):
            raise ScheduleAlreadyRunningError()

    defn = _base_def()
    defn["title"] = "Alpha Check (ACTIVE)"
    res = asyncio.run(schedules.apply_definitions(FakeClient(), PROFILE, [defn]))
    assert res["ok"] is True
    assert res["schedules"][0]["action"] == "updated"
    assert len(captured) == 1
    req, retry = captured[0]
    assert retry is True
    assert req.namespace == "ops"
    assert req.schedule_id == "job-alpha"
    assert "title" in req.memo.fields
    decoded = asyncio.run(DataConverter.default.decode([req.memo.fields["title"]]))
    assert decoded == ["Alpha Check (ACTIVE)"]


def test_paused_workflow_sdk_upgrade_error():
    from legends_temporal import client as lt_client, workflows

    class FakeListClient:
        async def list_workflows(self, query=None, limit=20):
            raise ValueError("8 is not a valid WorkflowExecutionStatus")
            yield  # pragma: no cover

    class FakeHandle:
        async def describe(self):
            raise ValueError("8 is not a valid WorkflowExecutionStatus")

    class FakeDescClient:
        def get_workflow_handle(self, workflow_id, run_id=None):
            return FakeHandle()

    with pytest.raises(lt_client.LegendsTemporalError) as exc1:
        asyncio.run(workflows.list_workflows(FakeListClient()))
    assert exc1.value.code == "SDK_UPGRADE_REQUIRED"
    assert exc1.value.exit_code == lt_client.EXIT_ERROR

    with pytest.raises(lt_client.LegendsTemporalError) as exc2:
        asyncio.run(workflows.describe_workflow(FakeDescClient(), "wf-1"))
    assert exc2.value.code == "SDK_UPGRADE_REQUIRED"
    assert exc2.value.exit_code == lt_client.EXIT_ERROR


def test_ssh_systemd_and_profile_reject_unsafe_host_and_units():
    from legends_temporal import client as lt_client
    from legends_temporal.config import ConfigError, SSHConfig, validate_profile

    bad_host = lt_client.ssh_systemd("-oProxyCommand=evil", ["worker.service"])
    assert bad_host["ok"] is False
    assert "invalid ssh host" in bad_host["error"]

    bad_unit = lt_client.ssh_systemd("user@host", ["worker.service;id"])
    assert bad_unit["ok"] is False
    assert "invalid systemd unit" in bad_unit["error"]

    p_bad_host = Profile(name="t", ssh=SSHConfig(host="-oProxyCommand=evil", units=["worker.service"]))
    with pytest.raises(ConfigError):
        validate_profile(p_bad_host)

    p_bad_unit = Profile(name="t", ssh=SSHConfig(host="user@host", units=["bad unit"]))
    with pytest.raises(ConfigError):
        validate_profile(p_bad_unit)


def test_pinned_get_strips_ipv6_brackets_and_keeps_query(monkeypatch):
    import http.client
    import socket as _socket
    from legends_temporal import client as lt_client

    seen: dict[str, Any] = {}

    class FakeSock:
        def close(self):
            seen["sock_closed"] = True

    def fake_create_connection(addr, timeout=None):
        seen["addr"] = addr
        return FakeSock()

    class FakeResp:
        status = 200
        def read(self, n=-1):
            return b""

    class FakeHTTPConnection:
        def __init__(self, host, port, timeout=None):
            seen["host_port"] = (host, port)
            self.sock = None
        def request(self, method, target, headers=None):
            seen["target"] = target
        def getresponse(self):
            return FakeResp()
        def close(self):
            seen["conn_closed"] = True

    monkeypatch.setattr(_socket, "create_connection", fake_create_connection)
    monkeypatch.setattr(http.client, "HTTPConnection", FakeHTTPConnection)
    status, body = lt_client._pinned_get("http://ui.local:8080/namespaces/default?tab=1", "[::1]", 5.0)
    assert status == 200
    assert body == ""
    assert seen["addr"] == ("::1", 8080)
    assert seen["target"] == "/namespaces/default?tab=1"
    assert seen["conn_closed"] is True

