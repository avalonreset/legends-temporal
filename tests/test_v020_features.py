"""Unit tests for v0.2.0 features: bootstrap image pins, CLI version check, temporal.toml fallback, and routes.json."""
from __future__ import annotations

import builtins
import json
import math
import types
from datetime import datetime, timezone
from pathlib import Path

import pytest

import legends_temporal
from legends_temporal import bootstrap, cli, config, doctor, mcp_server, queues
from legends_temporal.config import ConfigError, Profile, resolve_profile

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = json.loads((ROOT / "docs/CLI-CONTRACT.json").read_text(encoding="utf-8"))
PROFILE = Profile(name="t", address="127.0.0.1:9", workflow_queue="ctl", exec_queue="exe", timezone="UTC")


# ---------------- bootstrap image pins & topology ----------------

def test_bootstrap_compose_uses_upgraded_images_and_schema_setup(tmp_path):
    assert bootstrap.TEMPORAL_SERVER_IMAGE == "temporalio/server:1.32.2"
    assert bootstrap.TEMPORAL_ADMIN_TOOLS_IMAGE == "temporalio/admin-tools:1.32.2"
    assert bootstrap.TEMPORAL_UI_IMAGE == "temporalio/ui:2.58.1"

    comp_dir = tmp_path / "stack"
    res = bootstrap.plan_compose(PROFILE, output_dir=str(comp_dir), bind_ip="127.0.0.1", write=True)
    assert res["ok"] is True
    assert res["images"]["server"] == "temporalio/server:1.32.2"
    assert res["images"]["admin_tools"] == "temporalio/admin-tools:1.32.2"
    assert res["images"]["ui"] == "temporalio/ui:2.58.1"
    assert "temporal operator namespace create" in res["namespace_setup_command"]

    compose_text = (comp_dir / "docker-compose.yml").read_text(encoding="utf-8")
    assert "temporalio/server:1.32.2" in compose_text
    assert "temporalio/admin-tools:1.32.2" in compose_text
    assert "temporalio/ui:2.58.1" in compose_text
    assert "temporal-schema-setup:" in compose_text
    assert "temporal-sql-tool --plugin postgres12" in compose_text
    assert "condition: service_completed_successfully" in compose_text
    assert "temporal-admin-tools:" in compose_text
    assert "127.0.0.1:7233:7233" in compose_text
    assert "127.0.0.1:8088:8080" in compose_text
    assert "temporalio/auto-setup:1.26.2" not in compose_text
    assert "temporalio/ui:2.34.0" not in compose_text


# ---------------- temporal CLI minimum version check ----------------

@pytest.mark.parametrize(
    "raw,expected",
    [
        ("temporal version 1.10.1 (Server 1.32.2, UI 2.58.1)", (1, 10, 1)),
        ("temporal version 1.5.1 (server 1.26.2)", (1, 5, 1)),
        ("v1.12.0", (1, 12, 0)),
        ("2.0", (2, 0, 0)),
        ("", None),
        ("no version here", None),
    ],
)
def test_parse_semver(raw, expected):
    assert bootstrap.parse_semver(raw) == expected


def test_detect_temporal_cli_states():
    missing = bootstrap.detect_temporal_cli(cli_path="")
    assert missing["found"] is False
    assert missing["meets_minimum"] is False
    assert missing["min_version"] == "1.10.1"
    assert "1.10.1" in missing["hint"]

    def fake_ok(*_a, **_kw):
        return types.SimpleNamespace(stdout="temporal version 1.10.1 (Server 1.32.2, UI 2.58.1)\n", stderr="")

    ok_info = bootstrap.detect_temporal_cli(cli_path="/usr/bin/temporal", runner=fake_ok)
    assert ok_info["found"] is True
    assert ok_info["version"] == "1.10.1"
    assert ok_info["meets_minimum"] is True
    assert ok_info["hint"] is None

    def fake_old(*_a, **_kw):
        return types.SimpleNamespace(stdout="temporal version 1.9.0 (Server 1.29.1, UI 2.34.0)\n", stderr="")

    old_info = bootstrap.detect_temporal_cli(cli_path="/usr/bin/temporal", runner=fake_old)
    assert old_info["found"] is True
    assert old_info["version"] == "1.9.0"
    assert old_info["meets_minimum"] is False
    assert "1.10.1" in old_info["hint"]
    assert "Chrome 158+" in old_info["hint"]

    def fake_bad(*_a, **_kw):
        return types.SimpleNamespace(stdout="temporal dev build\n", stderr="")

    bad_info = bootstrap.detect_temporal_cli(cli_path="/usr/bin/temporal", runner=fake_bad)
    assert bad_info["found"] is True
    assert bad_info["version"] is None
    assert bad_info["meets_minimum"] is False
    assert "1.10.1" in bad_info["hint"]


def test_doctor_and_bootstrap_local_report_cli_version_floor(monkeypatch, tmp_path):
    monkeypatch.setattr(
        doctor,
        "detect_temporal_cli",
        lambda: {
            "found": True,
            "path": "/usr/local/bin/temporal",
            "version": "1.10.1",
            "meets_minimum": True,
            "min_version": "1.10.1",
            "hint": None,
        },
    )
    checks_ok = {c["name"]: c for c in doctor.offline_checks(PROFILE, root=ROOT)}
    assert checks_ok["temporal_cli"]["status"] == "PASS"
    assert checks_ok["temporal_cli"]["detail"]["version"] == "1.10.1"

    old_payload = {
        "found": True,
        "path": "/usr/local/bin/temporal",
        "version": "1.5.0",
        "meets_minimum": False,
        "min_version": "1.10.1",
        "hint": "Upgrade Temporal CLI from 1.5.0 to >= 1.10.1 (Chrome 158+ CSP fix).",
    }
    monkeypatch.setattr(doctor, "detect_temporal_cli", lambda: old_payload)
    checks_old = {c["name"]: c for c in doctor.offline_checks(PROFILE, root=ROOT)}
    assert checks_old["temporal_cli"]["status"] == "WARN"
    assert "1.10.1" in checks_old["temporal_cli"]["detail"]["hint"]

    monkeypatch.setattr(bootstrap, "detect_temporal_cli", lambda: old_payload)
    monkeypatch.setattr(bootstrap, "tcp_reachable", lambda *_a, **_kw: False)
    plan = bootstrap.plan_local(PROFILE, db_path=str(tmp_path / "dev.db"), start=False, dry_run=True)
    assert plan["temporal_cli_version"] == "1.5.0"
    assert plan["temporal_cli_min_version"] == "1.10.1"
    assert plan["temporal_cli_meets_minimum"] is False
    assert "1.10.1" in plan["upgrade_hint"]


# ---------------- optional temporal.toml envconfig fallback ----------------

def test_temporal_toml_profile_discovery_and_secret_redaction(tmp_path):
    toml_file = tmp_path / "temporal.toml"
    toml_file.write_text(
        '[profile.default]\n'
        'address = "10.10.0.5:7233"\n'
        'namespace = "ops"\n'
        'api_key = "top-secret-toml-token"\n'
        '[profile.default.tls]\n'
        'server_name = "ops.internal"\n'
        '\n'
        '[profile.staging]\n'
        'address = "10.10.0.6:7233"\n'
        'namespace = "staging"\n',
        encoding="utf-8",
    )
    missing_json = str(tmp_path / "no-config.json")
    env = {"LEGENDS_TEMPORAL_CONFIG": missing_json, "TEMPORAL_CONFIG_FILE": str(toml_file)}

    prof = resolve_profile(env=env, probe=lambda _a: False)
    assert prof.name == "default"
    assert prof.address == "10.10.0.5:7233"
    assert prof.namespace == "ops"
    assert prof.tls is True
    assert prof.tls_server_name == "ops.internal"
    assert prof.source.startswith("temporal.toml:")
    assert prof.api_key() == "top-secret-toml-token"
    pub = prof.public_dict()
    assert pub["api_key_present"] is True
    assert "top-secret-toml-token" not in json.dumps(pub)

    # Named profile via --profile or TEMPORAL_PROFILE
    stg = resolve_profile(profile="staging", env=env, probe=lambda _a: False)
    assert (stg.address, stg.namespace) == ("10.10.0.6:7233", "staging")
    stg2 = resolve_profile(env={**env, "TEMPORAL_PROFILE": "staging"}, probe=lambda _a: False)
    assert (stg2.address, stg2.namespace) == ("10.10.0.6:7233", "staging")

    # TEMPORAL_ADDRESS and CLI flags beat temporal.toml
    ov_env = resolve_profile(env={**env, "TEMPORAL_ADDRESS": "env:7233"}, probe=lambda _a: False)
    assert ov_env.address == "env:7233"
    ov_flag = resolve_profile(address="flag:7233", namespace="nflag", env={**env, "TEMPORAL_ADDRESS": "env:7233"})
    assert (ov_flag.address, ov_flag.namespace) == ("flag:7233", "nflag")


def test_house_json_profile_beats_temporal_toml(tmp_path):
    toml_file = tmp_path / "temporal.toml"
    toml_file.write_text('[profile.default]\naddress = "toml:7233"\nnamespace = "from-toml"\n', encoding="utf-8")
    cfg_json = tmp_path / "config.json"
    cfg_json.write_text(
        json.dumps({
            "default_profile": "house",
            "profiles": {
                "house": {
                    "address": "house:7233",
                    "namespace": "house-ns",
                    "workflow_queue": "house-ctl",
                    "exec_queue": "house-exe",
                }
            },
        }),
        encoding="utf-8",
    )
    env = {"LEGENDS_TEMPORAL_CONFIG": str(cfg_json), "TEMPORAL_CONFIG_FILE": str(toml_file)}
    prof = resolve_profile(env=env, probe=lambda _a: False)
    assert prof.name == "house"
    assert (prof.address, prof.namespace) == ("house:7233", "house-ns")
    assert prof.workflow_queue == "house-ctl"
    assert prof.source == f"config:{cfg_json}"


def test_temporal_toml_graceful_fallback_when_envconfig_unavailable(monkeypatch, tmp_path):
    real_import = builtins.__import__

    def blocked_import(name, *args, **kwargs):
        if name == "temporalio.envconfig":
            raise ImportError("simulated older temporalio without envconfig")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", blocked_import)
    toml_file = tmp_path / "temporal.toml"
    toml_file.write_text('[profile.default]\naddress = "toml:7233"\n', encoding="utf-8")
    profiles, _ = config.load_temporal_toml_profiles(
        env={"TEMPORAL_CONFIG_FILE": str(toml_file)},
    )
    assert profiles == {}
    prof = resolve_profile(
        env={"LEGENDS_TEMPORAL_CONFIG": str(tmp_path / "none.json"), "TEMPORAL_CONFIG_FILE": str(toml_file)},
        probe=lambda _a: False,
    )
    assert (prof.address, prof.namespace) == ("localhost:7233", "default")


def test_temporal_toml_invalid_file_raises_config_error(tmp_path):
    bad = tmp_path / "bad.toml"
    bad.write_text("[profile.default\naddress = broken\n", encoding="utf-8")
    with pytest.raises(ConfigError):
        resolve_profile(
            env={"LEGENDS_TEMPORAL_CONFIG": str(tmp_path / "none.json"), "TEMPORAL_CONFIG_FILE": str(bad)},
            probe=lambda _a: False,
        )


# ---------------- routes.json contract parity ----------------

def test_routes_json_covers_all_cli_and_mcp_surfaces():
    routes = json.loads((ROOT / "routes.json").read_text(encoding="utf-8"))
    assert routes["schema"] == "legends.routes/v1"
    assert routes["module"] == "legends-temporal"
    assert routes["version"] == legends_temporal.__version__

    cli_routes = routes["cli_routes"]
    cli_cmds = [r["command"] for r in cli_routes]
    assert len(cli_cmds) == len(set(cli_cmds))
    assert set(cli_cmds) == set(CONTRACT["commands"])

    contract_mutating = set(CONTRACT["mutating"])
    contract_dry_run = set(CONTRACT["dry_run_capable"])
    contract_confirm = dict(CONTRACT["confirm_required"])
    for r in cli_routes:
        assert r["cost"] == "$0"
        assert r["mutating"] is (r["command"] in contract_mutating), r["command"]
        assert r["dry_run"] is (r["command"] in contract_dry_run), r["command"]
        assert r["confirm_flag"] == contract_confirm.get(r["command"]), r["command"]

    mcp_routes = routes["mcp_routes"]
    mcp_tools = [r["tool"] for r in mcp_routes]
    assert len(mcp_tools) == len(set(mcp_tools))
    assert mcp_tools == [t["name"] for t in mcp_server.TOOLS]
    for r in mcp_routes:
        assert r["cost"] == "$0"
        if r["tool"] == "temporal_timer_schedule":
            assert r["mutating"] is True
            assert r["confirm_field"] == "confirm"
        else:
            assert r["mutating"] is False
            assert r["confirm_field"] is None

    official = routes["upstream_companions"]["official_mcp"]
    assert official["repository"] == "temporalio/temporal-mcp"
    assert official["version_checked"] == "v0.0.8"
    assert official["default_mode"] == "read-only"
    assert "allow_writes: true" in official["write_gate"]
    assert official["min_server_version"] == "1.28.0"


# ---------------- bootstrap bind_ip, API-key TLS, and poller skew regressions ----------------

@pytest.mark.parametrize(
    "bad_ip",
    [
        "0.0.0.0",
        " 0.0.0.0 ",
        "::",
        "[::]",
        " [ :: ] ",
        "::ffff:0.0.0.0",
        "",
        "   ",
        "[]",
        "not-an-ip",
        "[::1",
    ],
)
def test_bootstrap_compose_rejects_unspecified_blank_and_invalid_bind_ips(bad_ip):
    with pytest.raises(ValueError):
        bootstrap.plan_compose(PROFILE, bind_ip=bad_ip, dry_run=True)


def test_bootstrap_compose_cli_rejects_ipv6_wildcard(capsys):
    rc = cli.main(["bootstrap", "compose", "--bind-ip", "::", "--dry-run", "--json"])
    assert rc == 2
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False
    assert out["error"] == "USAGE"


@pytest.mark.parametrize("raw_ip", ["::1", "[::1]", " ::1 "])
def test_bootstrap_compose_formats_ipv6_loopback_with_brackets(raw_ip, tmp_path):
    res = bootstrap.plan_compose(PROFILE, output_dir=str(tmp_path / "v6"), bind_ip=raw_ip, dry_run=True)
    assert res["ok"] is True
    assert res["bind_ip"] == "::1"
    assert res["grpc_address"] == "[::1]:7233"
    assert res["ui_url"] == "http://[::1]:8088"
    compose_text = res["files"][str(tmp_path / "v6" / "docker-compose.yml")]
    env_text = res["files"][str(tmp_path / "v6" / ".env.example")]
    assert '"[::1]:7233:7233"' in compose_text
    assert '"[::1]:8088:8080"' in compose_text
    assert "TEMPORAL_CORS_ORIGINS: http://localhost:8088\n" in compose_text
    assert "TEMPORAL_ADDRESS=[::1]:7233\n" in env_text


def test_bootstrap_compose_private_ip_adds_cors_origin(tmp_path):
    res_v4 = bootstrap.plan_compose(PROFILE, output_dir=str(tmp_path / "ts4"), bind_ip="100.64.1.2", dry_run=True)
    compose_v4 = res_v4["files"][str(tmp_path / "ts4" / "docker-compose.yml")]
    assert res_v4["ui_url"] == "http://100.64.1.2:8088"
    assert '"100.64.1.2:7233:7233"' in compose_v4
    assert '"100.64.1.2:8088:8080"' in compose_v4
    assert "TEMPORAL_CORS_ORIGINS: http://localhost:8088,http://100.64.1.2:8088\n" in compose_v4

    res_v6 = bootstrap.plan_compose(PROFILE, output_dir=str(tmp_path / "ts6"), bind_ip="fd7a:115c:a1e0::1", dry_run=True)
    compose_v6 = res_v6["files"][str(tmp_path / "ts6" / "docker-compose.yml")]
    assert res_v6["ui_url"] == "http://[fd7a:115c:a1e0::1]:8088"
    assert '"[fd7a:115c:a1e0::1]:7233:7233"' in compose_v6
    assert '"[fd7a:115c:a1e0::1]:8088:8080"' in compose_v6
    assert "TEMPORAL_CORS_ORIGINS: http://localhost:8088,http://[fd7a:115c:a1e0::1]:8088\n" in compose_v6


def test_resolve_profile_sets_tls_true_when_api_key_in_env(tmp_path, monkeypatch, capsys):
    cfg_json = tmp_path / "config.json"
    cfg_json.write_text(
        json.dumps({
            "default_profile": "plain",
            "profiles": {
                "plain": {
                    "address": "10.20.0.1:7233",
                    "namespace": "ops",
                    "tls": False,
                },
                "custom": {
                    "address": "10.20.0.2:7233",
                    "namespace": "ops",
                    "tls": False,
                    "api_key_env": "CUSTOM_TEMPORAL_TOKEN",
                },
            },
        }),
        encoding="utf-8",
    )

    # Pure env-dict resolution (no os.environ mutation)
    prof_no_key = resolve_profile(config=str(cfg_json), env={})
    assert prof_no_key.tls is False

    prof_env_key = resolve_profile(config=str(cfg_json), env={"TEMPORAL_API_KEY": "synth-secret-token"})
    assert prof_env_key.tls is True

    prof_custom = resolve_profile(profile="custom", config=str(cfg_json), env={"CUSTOM_TEMPORAL_TOKEN": "synth-custom"})
    assert prof_custom.tls is True

    # End-to-end `config show --json` with env var set reflects tls=true and never leaks the secret
    monkeypatch.setenv("TEMPORAL_API_KEY", "synth-secret-token")
    rc = cli.main(["config", "show", "--config", str(cfg_json), "--json"])
    assert rc == 0
    raw_out = capsys.readouterr().out
    assert "synth-secret-token" not in raw_out
    shown = json.loads(raw_out)["profile"]
    assert shown["tls"] is True
    assert shown["api_key_present"] is True


def test_queue_poller_clamps_negative_clock_skew_age():
    now = datetime(2026, 12, 2, 14, 0, 0, tzinfo=timezone.utc)
    now_s = int(now.timestamp())

    future_poller = types.SimpleNamespace(
        identity="worker-ahead@host",
        last_access_time=types.SimpleNamespace(seconds=now_s + 2, nanos=900_000_000),
        rate_per_second=1.25,
    )
    res_future = queues._poller(future_poller, now)
    assert res_future["age_s"] == 0.0
    assert math.copysign(1.0, res_future["age_s"]) == 1.0
    assert res_future["live"] is True

    tiny_future_poller = types.SimpleNamespace(
        identity="worker-tiny-ahead@host",
        last_access_time=types.SimpleNamespace(seconds=now_s, nanos=40_000_000),
        rate_per_second=0.5,
    )
    res_tiny = queues._poller(tiny_future_poller, now)
    assert res_tiny["age_s"] == 0.0
    assert math.copysign(1.0, res_tiny["age_s"]) == 1.0
    assert res_tiny["live"] is True

    past_poller = types.SimpleNamespace(
        identity="worker-normal@host",
        last_access_time=types.SimpleNamespace(seconds=now_s - 12, nanos=660_000_000),
        rate_per_second=2.0,
    )
    res_past = queues._poller(past_poller, now)
    assert res_past["age_s"] == 11.3
    assert res_past["live"] is True

    stale_poller = types.SimpleNamespace(
        identity="worker-stale@host",
        last_access_time=types.SimpleNamespace(seconds=now_s - 200, nanos=0),
        rate_per_second=0.0,
    )
    res_stale = queues._poller(stale_poller, now)
    assert res_stale["age_s"] == 200.0
    assert res_stale["live"] is False


# ---------------- Stage 4C security & contract regressions (F-01 through F-07) ----------------

@pytest.mark.parametrize(
    "bad_ip",
    [
        'fe80::1%"\n  evil: true',
        "fe80::1%eth0",
        "[fe80::1%eth0]",
        "8.8.8.8",
        "1.1.1.1",
        "2606:4700:4700::1111",
        "::ffff:8.8.8.8",
        "224.0.0.1",
        "ff02::1",
        "255.255.255.255",
        "192.0.2.1",
        "198.51.100.1",
        "203.0.113.1",
        "2001:db8::1",
    ],
)
def test_f01_bootstrap_compose_rejects_scoped_public_multicast_broadcast_and_doc_ips(bad_ip):
    with pytest.raises(ValueError):
        bootstrap.plan_compose(PROFILE, bind_ip=bad_ip, dry_run=True)


@pytest.mark.parametrize(
    "allowed_ip",
    [
        "127.0.0.1",
        "::1",
        "10.0.0.5",
        "172.16.0.5",
        "192.168.1.5",
        "100.64.1.2",
        "fd7a:115c:a1e0::1",
    ],
)
def test_f01_bootstrap_compose_allows_loopback_private_and_cgnat_ips(allowed_ip, tmp_path):
    res = bootstrap.plan_compose(PROFILE, output_dir=str(tmp_path / "ok"), bind_ip=allowed_ip, dry_run=True)
    assert res["ok"] is True
    assert res["bind_ip"] == allowed_ip


def test_f01_mcp_bootstrap_plan_blocks_scoped_ipv6_injection():
    resp = mcp_server.handle_message(
        {
            "jsonrpc": "2.0",
            "id": 91,
            "method": "tools/call",
            "params": {
                "name": "temporal_bootstrap_plan",
                "arguments": {"target": "compose", "bind_ip": 'fe80::1%"\n      privileged: true\n      x: "'},
            },
        },
        PROFILE,
    )
    assert resp is not None
    assert resp["result"]["isError"] is True
    body = json.loads(resp["result"]["content"][0]["text"])
    assert body["error"] == "BAD_ARGUMENTS"


def test_f02_temporal_toml_inline_tls_bytes_and_mixed_mtls(tmp_path, monkeypatch, capsys):
    import asyncio
    from temporalio.client import Client
    from temporalio.service import TLSConfig
    from legends_temporal import client as lt_client

    cert_file = tmp_path / "client.crt"
    cert_file.write_bytes(b"FILE-CERT-BYTES")

    fake_key_pem = "-----BEGIN " + "PRIVATE KEY-----\nSYNTH-INLINE-KEY-MATERIAL\n-----END " + "PRIVATE KEY-----"
    toml_file = tmp_path / "temporal.toml"
    toml_file.write_text(
        '[profile.inline_all]\n'
        'address = "10.10.0.5:7233"\n'
        'namespace = "ops"\n'
        '[profile.inline_all.tls]\n'
        'server_name = "ops.internal"\n'
        'server_ca_cert_data = "SYNTH-CA-BYTES"\n'
        'client_cert_data = "SYNTH-CERT-BYTES"\n'
        f'client_key_data = """{fake_key_pem}"""\n'
        '\n'
        '[profile.mixed]\n'
        'address = "10.10.0.6:7233"\n'
        'namespace = "ops"\n'
        '[profile.mixed.tls]\n'
        f'client_cert_path = "{cert_file.as_posix()}"\n'
        'client_key_data = "SYNTH-MIXED-KEY-BYTES"\n'
        '\n'
        '[profile.incomplete]\n'
        'address = "10.10.0.7:7233"\n'
        'namespace = "ops"\n'
        '[profile.incomplete.tls]\n'
        'client_cert_data = "ONLY-CERT"\n',
        encoding="utf-8",
        newline="\n",
    )
    missing_json = str(tmp_path / "no-config.json")
    env = {"LEGENDS_TEMPORAL_CONFIG": missing_json, "TEMPORAL_CONFIG_FILE": str(toml_file)}

    prof = resolve_profile(profile="inline_all", env=env, probe=lambda _a: False)
    assert prof.tls is True
    assert prof.tls_ca == "" and prof.tls_cert == "" and prof.tls_key == ""
    pub = prof.public_dict()
    assert pub["tls_ca_present"] is True
    assert pub["tls_cert_present"] is True
    assert pub["tls_key_present"] is True
    assert "SYNTH-INLINE-KEY-MATERIAL" not in json.dumps(pub)
    assert "SYNTH-CERT-BYTES" not in json.dumps(pub)
    assert "SYNTH-CA-BYTES" not in json.dumps(pub)

    captured: list[dict] = []

    async def fake_connect(address, **kwargs):
        captured.append({"address": address, **kwargs})
        return "FAKE_CLIENT"

    monkeypatch.setattr(Client, "connect", staticmethod(fake_connect))
    assert asyncio.run(lt_client.connect(prof)) == "FAKE_CLIENT"
    tls_cfg = captured[-1]["tls"]
    assert isinstance(tls_cfg, TLSConfig)
    assert tls_cfg.server_root_ca_cert == b"SYNTH-CA-BYTES"
    assert tls_cfg.client_cert == b"SYNTH-CERT-BYTES"
    assert tls_cfg.client_private_key == fake_key_pem.encode("utf-8")
    assert tls_cfg.domain == "ops.internal"

    # Mixed client_cert_path + client_key_data must validate and connect cleanly
    mixed = resolve_profile(profile="mixed", env=env, probe=lambda _a: False)
    assert mixed.tls_cert == str(cert_file)
    assert mixed.tls_key == ""
    assert mixed.public_dict()["tls_cert_present"] is True
    assert mixed.public_dict()["tls_key_present"] is True
    assert "SYNTH-MIXED-KEY-BYTES" not in json.dumps(mixed.public_dict())
    assert asyncio.run(lt_client.connect(mixed)) == "FAKE_CLIENT"
    tls_mixed = captured[-1]["tls"]
    assert isinstance(tls_mixed, TLSConfig)
    assert tls_mixed.client_cert == b"FILE-CERT-BYTES"
    assert tls_mixed.client_private_key == b"SYNTH-MIXED-KEY-BYTES"

    # Incomplete inline mTLS must raise ConfigError
    with pytest.raises(ConfigError, match="mTLS needs both"):
        resolve_profile(profile="incomplete", env=env, probe=lambda _a: False)

    # str DataSource in ClientConfigTLS must never leak into public_dict or config show
    str_tls = types.SimpleNamespace(
        disabled=False,
        server_name="str.internal",
        server_root_ca_cert="STR-CA-PEM",
        client_cert="STR-CERT-PEM",
        client_private_key=fake_key_pem,
    )
    str_prof_raw = types.SimpleNamespace(address="10.10.0.8:7233", namespace="ops", api_key=None, tls=str_tls)
    str_prof = config._profile_from_temporal_toml("str_prof", str_prof_raw, "temporal.toml:mem")
    assert str_prof.tls_key == "" and str_prof.tls_cert == "" and str_prof.tls_ca == ""
    assert "SYNTH-INLINE-KEY-MATERIAL" not in json.dumps(str_prof.public_dict())
    assert str_prof.public_dict()["tls_key_present"] is True

    # End-to-end `config show --json` with TEMPORAL_CONFIG_FILE redacts inline PEM key
    monkeypatch.setenv("LEGENDS_TEMPORAL_CONFIG", missing_json)
    monkeypatch.setenv("TEMPORAL_CONFIG_FILE", str(toml_file))
    rc = cli.main(["config", "show", "--profile", "inline_all", "--json"])
    assert rc == 0
    raw_out = capsys.readouterr().out
    assert "SYNTH-INLINE-KEY-MATERIAL" not in raw_out
    shown = json.loads(raw_out)["profile"]
    assert shown["tls"] is True
    assert shown["tls_ca_present"] is True
    assert shown["tls_cert_present"] is True
    assert shown["tls_key_present"] is True

    # Custom env api_key_present stays accurate in public_dict() without os.environ mutation
    monkeypatch.delenv("TEMPORAL_API_KEY", raising=False)
    prof_custom_env = resolve_profile(
        env={"LEGENDS_TEMPORAL_CONFIG": missing_json, "TEMPORAL_API_KEY": "synth-env-only-key"},
        probe=lambda _a: False,
    )
    assert prof_custom_env.tls is True
    assert prof_custom_env.public_dict()["api_key_present"] is True
    assert "synth-env-only-key" not in json.dumps(prof_custom_env.public_dict())


def test_f03_malformed_temporal_toml_never_leaks_secrets(tmp_path, monkeypatch, capsys):
    bad = tmp_path / "secret-bad.toml"
    bad.write_text(
        '[profile.default]\n'
        'api_key = "synth-secret-token" BROKEN\n',
        encoding="utf-8",
    )
    missing_json = str(tmp_path / "no-config.json")
    env = {"LEGENDS_TEMPORAL_CONFIG": missing_json, "TEMPORAL_CONFIG_FILE": str(bad)}

    with pytest.raises(ConfigError) as exc_info:
        resolve_profile(env=env, probe=lambda _a: False)
    msg = str(exc_info.value)
    assert "synth-secret-token" not in msg
    assert "|" not in msg

    monkeypatch.setenv("LEGENDS_TEMPORAL_CONFIG", missing_json)
    monkeypatch.setenv("TEMPORAL_CONFIG_FILE", str(bad))
    rc = cli.main(["config", "show", "--json"])
    assert rc == 2
    out = capsys.readouterr().out
    assert "synth-secret-token" not in out
    parsed = json.loads(out)
    assert parsed["ok"] is False
    assert parsed["error"] == "USAGE"


def test_f04_bootstrap_sanitizes_identifiers_roles_ports_symlinks_and_lf(tmp_path, monkeypatch):
    # Newline / shell-char namespace rejected across local, compose, systemd
    for bad_ns in ("ops\n  evil:\n    image: alpine", "ops; rm -rf /", "ops space", ""):
        with pytest.raises(ValueError):
            bootstrap.plan_local(PROFILE, namespace=bad_ns, dry_run=True)
        with pytest.raises(ValueError):
            bootstrap.plan_compose(PROFILE, namespace=bad_ns, dry_run=True)
        bad_prof = Profile(name="t", namespace=bad_ns or "ops;id", workflow_queue="ctl", exec_queue="exe")
        with pytest.raises(ValueError):
            bootstrap.plan_systemd(bad_prof, dry_run=True)

    # Unsafe workflow_queue and profile.name rejected
    with pytest.raises(ValueError):
        bootstrap.plan_compose(Profile(name="t", workflow_queue="q\nEVIL=1"), dry_run=True)
    with pytest.raises(ValueError):
        bootstrap.plan_systemd(Profile(name="bad name\nExecStart=/bin/sh"), dry_run=True)

    # Invalid role rejected directly and via MCP
    for bad_role in ("../../evil", "control\nExecStart=/bin/sh", "admin"):
        with pytest.raises(ValueError):
            bootstrap.plan_systemd(PROFILE, role=bad_role, dry_run=True)
    resp = mcp_server.handle_message(
        {
            "jsonrpc": "2.0",
            "id": 92,
            "method": "tools/call",
            "params": {"name": "temporal_bootstrap_plan", "arguments": {"target": "systemd", "role": "../../evil"}},
        },
        PROFILE,
    )
    assert resp is not None and resp["result"]["isError"] is True

    # Out-of-range and bool ports rejected
    for bad_port in (0, -1, 65536, 99999, True, False):
        with pytest.raises(ValueError):
            bootstrap.plan_local(PROFILE, port=bad_port, dry_run=True)
        with pytest.raises(ValueError):
            bootstrap.plan_local(PROFILE, ui_port=bad_port, dry_run=True)
        with pytest.raises(ValueError):
            bootstrap.plan_compose(PROFILE, grpc_port=bad_port, dry_run=True)
        with pytest.raises(ValueError):
            bootstrap.plan_compose(PROFILE, ui_port=bad_port, dry_run=True)

    # Written files use pure LF bytes (no CRLF even on Windows)
    comp_dir = tmp_path / "lf-compose"
    bootstrap.plan_compose(PROFILE, output_dir=str(comp_dir), write=True)
    for fname in ("docker-compose.yml", ".env.example"):
        raw = (comp_dir / fname).read_bytes()
        assert b"\r\n" not in raw and b"\n" in raw

    sysd_dir = tmp_path / "lf-systemd"
    bootstrap.plan_systemd(PROFILE, output_dir=str(sysd_dir), role="control", write=True)
    for fname in (
        "legends-temporal-worker-control.service",
        "legends-temporal-backup.service",
        "legends-temporal-backup.timer",
    ):
        raw = (sysd_dir / fname).read_bytes()
        assert b"\r\n" not in raw and b"\n" in raw

    # Symlink / junction refusal on out_dir and target files
    link_dir = tmp_path / "sym-out"
    orig_is_link = bootstrap._is_link_or_junction
    monkeypatch.setattr(bootstrap, "_is_link_or_junction", lambda p: p == link_dir or orig_is_link(p))
    with pytest.raises(ValueError, match="symlink or junction"):
        bootstrap.plan_compose(PROFILE, output_dir=str(link_dir), write=True)
    with pytest.raises(ValueError, match="symlink or junction"):
        bootstrap.plan_systemd(PROFILE, output_dir=str(link_dir), write=True)


def test_f05_detect_temporal_cli_exit_code_anchored_semver_and_doctor_prerelease(monkeypatch):
    def fake_nonzero(*_a, **_kw):
        return types.SimpleNamespace(returncode=1, stdout="", stderr="loader error 1.15.0 failed\n")

    nz = bootstrap.detect_temporal_cli(cli_path="/usr/bin/temporal", runner=fake_nonzero)
    assert nz["found"] is True
    assert nz["version"] is None
    assert nz["meets_minimum"] is False
    assert "exited with code 1" in nz["hint"]

    def fake_banner(*_a, **_kw):
        return types.SimpleNamespace(
            returncode=0,
            stdout="wrapper 9.9.9\ntemporal version 1.9.0 (Server 1.29.1, UI 2.34.0)\n",
            stderr="",
        )

    banner = bootstrap.detect_temporal_cli(cli_path="/usr/bin/temporal", runner=fake_banner)
    assert banner["version"] == "1.9.0"
    assert banner["meets_minimum"] is False

    import importlib.metadata as md

    monkeypatch.setattr(md, "version", lambda _pkg: "2.0rc1")
    checks_rc = {c["name"]: c for c in doctor.offline_checks(PROFILE, root=ROOT)}
    assert checks_rc["temporalio_sdk"]["status"] == "FAIL"
    assert checks_rc["temporalio_sdk"]["detail"] == "2.0rc1"

    monkeypatch.setattr(md, "version", lambda _pkg: "1.38b1")
    checks_beta = {c["name"]: c for c in doctor.offline_checks(PROFILE, root=ROOT)}
    assert checks_beta["temporalio_sdk"]["status"] == "PASS"
    assert checks_beta["temporalio_sdk"]["detail"] == "1.38b1"

    def _raise_missing(_pkg):
        raise md.PackageNotFoundError("temporalio")

    monkeypatch.setattr(md, "version", _raise_missing)
    checks_missing = {c["name"]: c for c in doctor.offline_checks(PROFILE, root=ROOT)}
    assert checks_missing["temporalio_sdk"]["status"] == "FAIL"
    assert "not installed" in checks_missing["temporalio_sdk"]["detail"]


def test_f07_gitattributes_and_check_release_version_parity():
    attrs = (ROOT / ".gitattributes").read_text(encoding="utf-8")
    assert "* text=auto eol=lf" in attrs
    assert "*.png binary" in attrs
    assert "*.webp binary" in attrs

    import importlib.util

    spec = importlib.util.spec_from_file_location("check_release", ROOT / "scripts" / "check_release.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.check_release(ROOT) == []
