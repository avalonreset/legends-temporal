# SPDX-License-Identifier: MIT
"""Profile and environment resolution.

Precedence (highest first):
  1. CLI flags (--address, --namespace)
  2. Environment (TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE, TEMPORAL_TLS_*)
  3. Selected profile from the config file (--profile, LEGENDS_TEMPORAL_PROFILE,
     or the file's "default_profile")
  4. Auto-detected profile from the config file: the first profile with
     "detect": true whose address answers a TCP probe (only when no profile
     was selected explicitly)
  5. Optional official `temporal.toml` envconfig profile discovered via
     `temporalio.envconfig.ClientConfig` (`TEMPORAL_CONFIG_FILE` or standard
     Temporal config path; profile selected by --profile, TEMPORAL_PROFILE, or
     "default") when no config.json profile matched
  6. Portable defaults (localhost:7233, namespace "default")

Config file: --config, LEGENDS_TEMPORAL_CONFIG, or ~/.legends-temporal/config.json.
No user-specific paths, hosts or secrets live in this module.
"""
from __future__ import annotations

import json
import os
import re
import socket
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

ENV_CONFIG = "LEGENDS_TEMPORAL_CONFIG"
ENV_PROFILE = "LEGENDS_TEMPORAL_PROFILE"
ENV_TEMPORAL_CONFIG_FILE = "TEMPORAL_CONFIG_FILE"
ENV_TEMPORAL_PROFILE = "TEMPORAL_PROFILE"
DEFAULT_CONFIG_PATH = Path.home() / ".legends-temporal" / "config.json"


class ConfigError(ValueError):
    """Invalid configuration (exit code 2)."""


@dataclass
class NotifyConfig:
    """How a worker posts failure notices. kind: stdout | buzz | webhook | none."""
    kind: str = "stdout"
    buzz_exe: str = "buzz"
    buzz_relay: str = ""
    buzz_identity_file: str = ""          # JSON file with {"private_key": ...}; read at call time
    channels: dict[str, str] = field(default_factory=dict)  # friendly name -> channel id
    webhook_url_env: str = "LEGENDS_TEMPORAL_WEBHOOK_URL"  # URL read from env, never stored


@dataclass
class SSHConfig:
    host: str = ""                        # user@host for systemd inspection (optional)
    ssh_bin: str = "ssh"
    units: list[str] = field(default_factory=list)
    user_units: bool = True


@dataclass
class Profile:
    name: str = "portable"
    address: str = "localhost:7233"
    namespace: str = "default"
    api_key_env: str = "TEMPORAL_API_KEY"   # name of env var holding an API key (never the key)
    tls: bool = False
    tls_cert: str = ""
    tls_key: str = ""
    tls_ca: str = ""
    tls_server_name: str = ""
    workflow_queue: str = "legends-temporal"   # where ScriptJob workflows run (control worker)
    exec_queue: str = "legends-temporal"       # where scripts execute (exec worker)
    watch_queues: list[str] = field(default_factory=list)
    interpreter: str = "python"                # interpreter path on the exec worker machine
    cwd: str = ""
    agent_ctl: str = ""                        # path to agent_ctl.py on the exec machine
    stipend_script: str = ""                   # path to stipend router script on the exec machine
    agent_ids: dict[str, str] = field(default_factory=dict)        # alias -> agent controller id
    excluded_agents: dict[str, str] = field(default_factory=dict)  # alias -> exclusion reason
    model_aliases: dict[str, str] = field(default_factory=dict)    # model alias -> canonical model id
    sessions: dict[str, str] = field(default_factory=dict)         # alias -> agent session id
    timezone: str = "UTC"
    notify_channel: str = "ops"
    ui_url: str = ""
    ui_resolve: str = ""                       # optional IP to connect to for ui_url (keeps TLS hostname)
    detect: bool = False
    jobs_source: str = ""                      # module:ATTR of a Python JOBS inventory
    canaries_source: str = ""
    jobs_pythonpath: list[str] = field(default_factory=list)
    notify: NotifyConfig = field(default_factory=NotifyConfig)
    ssh: SSHConfig = field(default_factory=SSHConfig)
    source: str = "defaults"

    def api_key(self, env: Mapping[str, str] | None = None) -> str | None:
        env_map = os.environ if env is None else env
        val = env_map.get(self.api_key_env or "", "")
        if val:
            return val
        inline = getattr(self, "_inline_api_key", None)
        return str(inline) if inline else None

    def public_dict(self, env: Mapping[str, str] | None = None) -> dict[str, Any]:
        d = asdict(self)
        if env is None and hasattr(self, "_api_key_resolved"):
            api_key_present = bool(getattr(self, "_api_key_resolved"))
        else:
            api_key_present = bool(self.api_key(env))
        d["api_key_present"] = api_key_present
        d["tls_ca_present"] = bool(self.tls_ca or getattr(self, "_inline_tls_ca", None))
        d["tls_cert_present"] = bool(self.tls_cert or getattr(self, "_inline_tls_cert", None))
        d["tls_key_present"] = bool(self.tls_key or getattr(self, "_inline_tls_key", None))
        return d


_PROFILE_KEYS = set(Profile.__dataclass_fields__) - {"notify", "ssh", "source", "name"}
_LEGACY_CTL_KEY = "omni" + "gent_ctl"


def config_path(explicit: str | None = None, env: dict[str, str] | None = None) -> Path:
    env = os.environ if env is None else env
    if explicit:
        return Path(explicit).expanduser()
    if env.get(ENV_CONFIG):
        return Path(env[ENV_CONFIG]).expanduser()
    return DEFAULT_CONFIG_PATH


def load_config_file(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"config file {path} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"config file {path} must be a JSON object")
    if not isinstance(data.get("profiles", {}), dict):
        raise ConfigError("'profiles' must be an object of name -> profile")
    return data


def profile_from_dict(name: str, raw: dict[str, Any], source: str) -> Profile:
    raw = dict(raw)
    if _LEGACY_CTL_KEY in raw:
        raw.setdefault("agent_ctl", raw.pop(_LEGACY_CTL_KEY))
    unknown = set(raw) - _PROFILE_KEYS - {"notify", "ssh", "description"}
    if unknown:
        raise ConfigError(f"profile '{name}' has unknown keys: {sorted(unknown)}")
    kwargs = {k: v for k, v in raw.items() if k in _PROFILE_KEYS}
    prof = Profile(name=name, source=source, **kwargs)
    try:
        if isinstance(raw.get("notify"), dict):
            prof.notify = NotifyConfig(**raw["notify"])
        if isinstance(raw.get("ssh"), dict):
            prof.ssh = SSHConfig(**raw["ssh"])
    except TypeError as exc:
        raise ConfigError(f"profile '{name}': {exc}") from exc
    validate_profile(prof)
    return prof


def validate_profile(p: Profile) -> None:
    if ":" not in p.address:
        raise ConfigError(f"address '{p.address}' must be host:port")
    if not p.namespace:
        raise ConfigError("namespace must not be empty")
    if p.notify.kind not in {"stdout", "buzz", "webhook", "none"}:
        raise ConfigError(f"notify.kind '{p.notify.kind}' must be stdout|buzz|webhook|none")
    has_cert = bool(p.tls_cert or getattr(p, "_inline_tls_cert", None))
    has_key = bool(p.tls_key or getattr(p, "_inline_tls_key", None))
    if has_cert != has_key:
        raise ConfigError("mTLS needs both tls_cert and tls_key")
    if p.ssh.host:
        if p.ssh.host.startswith("-") or not re.fullmatch(r"[^\s\x00-\x1f]+", p.ssh.host):
            raise ConfigError(f"invalid ssh.host '{p.ssh.host}'")
    for u in p.ssh.units:
        if not isinstance(u, str) or not re.fullmatch(r"[A-Za-z0-9_.@-]+", u):
            raise ConfigError(f"invalid ssh.units entry '{u}'")


def tcp_reachable(address: str, timeout: float = 1.5) -> bool:
    host, _, port = address.rpartition(":")
    try:
        with socket.create_connection((host.strip("[]"), int(port)), timeout=timeout):
            return True
    except (OSError, ValueError):
        return False


_TOML_SNIPPET_LINE_RE = re.compile(r"^\s*\d*\s*\|.*$|^\s*[\^~]+\s*$")
_TOML_SECRET_KV_RE = re.compile(
    r"(?i)\b(api_key|client_key(?:_data|_path)?|client_private_key)\b\s*=\s*[^\r\n]+"
)
_PEM_BLOCK_RE = re.compile(r"-----BEGIN [^-]+-----.*", re.DOTALL)


def _safe_toml_error(exc: BaseException) -> str:
    """Strip Rust TOML source-snippet frames and redact secret/PEM literals from parse errors."""
    kept: list[str] = []
    for raw_line in str(exc).splitlines():
        if _TOML_SNIPPET_LINE_RE.match(raw_line):
            continue
        line = raw_line.strip()
        if not line:
            continue
        line = _PEM_BLOCK_RE.sub("[REDACTED_PEM]", line)
        line = _TOML_SECRET_KV_RE.sub(r"\1 = [REDACTED]", line)
        kept.append(line)
    if not kept:
        return f"{type(exc).__name__}: invalid temporal.toml configuration"
    return ": ".join(kept)


def _assign_tls_source(prof: Profile, path_attr: str, inline_attr: str, src: Any) -> None:
    """Store Path TLS artifacts in public path fields and inline bytes/str PEM data in private attributes."""
    if isinstance(src, Path):
        setattr(prof, path_attr, str(src))
    elif isinstance(src, bytes):
        if src:
            setattr(prof, inline_attr, src)
    elif isinstance(src, str):
        if src:
            setattr(prof, inline_attr, src.encode("utf-8"))


def load_temporal_toml_profiles(
    env: Mapping[str, str] | None = None,
    config_file: str | Path | None = None,
) -> tuple[dict[str, Any], str]:
    """Optionally discover profiles from official `temporal.toml` via `temporalio.envconfig.ClientConfig`.

    Returns `(profiles_map, source_label)`. Falls back to `({}, "temporal.toml")` if
    `temporalio.envconfig` is unavailable or no config file is present.
    """
    env_map = dict(os.environ if env is None else env)
    explicit_file = str(config_file) if config_file else env_map.get(ENV_TEMPORAL_CONFIG_FILE, "")
    source = f"temporal.toml:{explicit_file}" if explicit_file else "temporal.toml"
    try:
        from temporalio.envconfig import ClientConfig
    except ImportError:
        return {}, source

    try:
        if config_file:
            cfg = ClientConfig.load(config_source=Path(config_file).expanduser())
        else:
            cfg = ClientConfig.load(override_env_vars=env_map)
    except Exception as exc:  # noqa: BLE001
        if explicit_file:
            raise ConfigError(
                f"temporal.toml config {explicit_file} could not be loaded: {_safe_toml_error(exc)}"
            ) from exc
        return {}, source

    return dict(getattr(cfg, "profiles", None) or {}), source


def _profile_from_temporal_toml(name: str, cfg_prof: Any, source: str) -> Profile:
    """Translate a `temporalio.envconfig.ClientConfigProfile` into a `Profile` without leaking secrets."""
    prof = Profile(
        name=name,
        address=getattr(cfg_prof, "address", None) or "localhost:7233",
        namespace=getattr(cfg_prof, "namespace", None) or "default",
        source=source,
    )
    api_key = getattr(cfg_prof, "api_key", None)
    if api_key:
        prof._inline_api_key = str(api_key)  # type: ignore[attr-defined]
        prof.tls = True
    tls = getattr(cfg_prof, "tls", None)
    if tls is not None:
        if getattr(tls, "disabled", None) is True:
            prof.tls = False
        else:
            prof.tls = True
            if getattr(tls, "server_name", None):
                prof.tls_server_name = str(tls.server_name)
            _assign_tls_source(prof, "tls_ca", "_inline_tls_ca", getattr(tls, "server_root_ca_cert", None))
            _assign_tls_source(prof, "tls_cert", "_inline_tls_cert", getattr(tls, "client_cert", None))
            _assign_tls_source(prof, "tls_key", "_inline_tls_key", getattr(tls, "client_private_key", None))
    validate_profile(prof)
    return prof


def resolve_profile(
    profile: str | None = None,
    config: str | None = None,
    address: str | None = None,
    namespace: str | None = None,
    env: dict[str, str] | None = None,
    probe=tcp_reachable,
) -> Profile:
    custom_env = env is not None
    env = os.environ if env is None else env
    path = config_path(config, env)
    data = load_config_file(path)
    profiles: dict[str, Any] = data.get("profiles", {})
    wanted = profile or env.get(ENV_PROFILE) or data.get("default_profile")

    if wanted:
        if wanted in profiles:
            prof = profile_from_dict(wanted, profiles[wanted], f"config:{path}")
        else:
            toml_profiles, toml_source = load_temporal_toml_profiles(env)
            if wanted in toml_profiles:
                prof = _profile_from_temporal_toml(wanted, toml_profiles[wanted], toml_source)
            else:
                raise ConfigError(f"profile '{wanted}' not found in {path}")
    else:
        prof = None
        for name, raw in profiles.items():
            if isinstance(raw, dict) and raw.get("detect") and raw.get("address") and probe(raw["address"]):
                prof = profile_from_dict(name, raw, f"detected:{path}")
                break
        if prof is None:
            toml_profiles, toml_source = load_temporal_toml_profiles(env)
            toml_wanted = env.get(ENV_TEMPORAL_PROFILE) or "default"
            if toml_wanted in toml_profiles:
                prof = _profile_from_temporal_toml(toml_wanted, toml_profiles[toml_wanted], toml_source)
            elif env.get(ENV_TEMPORAL_PROFILE) and (toml_profiles or env.get(ENV_TEMPORAL_CONFIG_FILE)):
                raise ConfigError(f"profile '{toml_wanted}' not found in {toml_source}")
            else:
                prof = Profile()

    if env.get("TEMPORAL_ADDRESS"):
        prof.address = env["TEMPORAL_ADDRESS"]
    if env.get("TEMPORAL_NAMESPACE"):
        prof.namespace = env["TEMPORAL_NAMESPACE"]
    for key, attr, inline_attr in (
        ("TEMPORAL_TLS_CERT", "tls_cert", "_inline_tls_cert"),
        ("TEMPORAL_TLS_KEY", "tls_key", "_inline_tls_key"),
        ("TEMPORAL_TLS_CA", "tls_ca", "_inline_tls_ca"),
        ("TEMPORAL_TLS_SERVER_NAME", "tls_server_name", None),
    ):
        if env.get(key):
            setattr(prof, attr, env[key])
            if inline_attr and hasattr(prof, inline_attr):
                delattr(prof, inline_attr)
            prof.tls = True
    if env.get("TEMPORAL_TLS", "").lower() in {"1", "true", "yes"}:
        prof.tls = True
    has_api_key = bool(prof.api_key(env))
    if has_api_key:
        prof.tls = True
    if custom_env:
        prof._api_key_resolved = has_api_key  # type: ignore[attr-defined]
    if address:
        prof.address = address
    if namespace:
        prof.namespace = namespace
    if not prof.watch_queues:
        prof.watch_queues = sorted({prof.workflow_queue, prof.exec_queue})
    validate_profile(prof)
    return prof
