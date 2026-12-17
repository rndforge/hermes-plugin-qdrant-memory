"""Local-only setup evidence. Never construct a service client, ledger, or probe."""

import json
import os
import re
import stat
from pathlib import Path
from urllib.parse import urlsplit

from .config import DEFAULTS, _loopback_host, validate, validate_url, validated_settings
from .version import VERSION


def _stamp(entry):
    return (
        entry.st_dev,
        entry.st_ino,
        entry.st_mode,
        entry.st_size,
        entry.st_mtime_ns,
        entry.st_ctime_ns,
    )


def _open_settings(path):
    if os.name == "nt":
        from .windows_files import open_read

        return open_read(path)
    return os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)


def _entry(path):
    if os.name != "nt":
        return path.lstat()
    # On Windows lstat of the leaf alone can traverse a directory junction.
    with os.fdopen(_open_settings(path), "rb") as stream:
        return os.fstat(stream.fileno())


def _explicit(values):
    if not isinstance(values, dict):
        raise ValueError("Settings must be an object")
    extras = {
        "qdrant": {"path"},
        "llm": {"provider", "model", "base_url", "api_key"},
        "embedding": {
            "api_key",
            "model_cache_dir",
            "model_revision",
            "inherit_fallback",
            "query_instruction",
            "document_instruction",
            "normalization_version",
        },
    }
    for key, val in values.items():
        default = DEFAULTS.get(key)
        if key in {"shared_read", "shared_write"} and val:
            return True
        if key in DEFAULTS and not isinstance(default, dict):
            return True
        if (
            isinstance(default, dict)
            and isinstance(val, dict)
            and (default.keys() | extras.get(key, set())) & val.keys()
        ):
            return True
    return False


def _offline_destination(cfg):
    q = cfg["qdrant"]
    if "path" in q:
        path = q["path"]
        if not isinstance(path, str) or not path.strip() or "\x00" in path:
            raise ValueError("Invalid explicit storage path")
        # Check home expansion as the Runtime does, without resolving or opening storage.
        Path(path).expanduser()
    if q["mode"] == "embedded":
        return None
    for field in ("url_env", "api_key_env"):
        if (
            not isinstance(q[field], str)
            or not q[field].strip()
            or "\x00" in q[field]
            or "=" in q[field]
        ):
            raise ValueError("Invalid reference")
    url = q.get("url")
    if url is None:
        return "endpoint_unresolved"
    if not isinstance(url, str) or any(ch.isspace() or ord(ch) < 32 for ch in url):
        raise ValueError("Invalid endpoint")
    validate_url(url, cloud=q["mode"] == "cloud", api_key=q.get("api_key"))
    parts = urlsplit(url)
    hostname = parts.hostname or ""
    if parts.username is not None or parts.port == 0 or parts.netloc.endswith(":"):
        raise ValueError("Invalid endpoint authority")
    if ":" not in hostname and not all(
        re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
        for label in hostname.encode("idna").decode("ascii").rstrip(".").split(".")
    ):
        raise ValueError("Invalid endpoint host")
    if not q.get("api_key") and (
        q["mode"] == "cloud" or (parts.scheme == "http" and not _loopback_host(hostname))
    ):
        return "credential_unresolved"
    return None


def _validate_snapshot(home, config_loader, reader):
    if config_loader is not None:
        from .standalone import STANDALONE_DEFAULTS, load_standalone_config

        if config_loader is not load_standalone_config:
            return config_loader(home, resolve_secrets=False, json_reader=reader)
        return validated_settings(reader(None), defaults=STANDALONE_DEFAULTS)
    return validated_settings(reader(None))


def offline_report(home, *, config_loader=None):
    """Report only observed local evidence, never echo configuration or exceptions."""
    result = {
        "schema_version": 1,
        "runtime_version": VERSION,
        "mode": "offline",
        "ok": True,
        "checks": {
            "installed": "pass",
            "configured": "not_run",
            "connected": "not_run",
            "verified": "not_run",
        },
    }
    path = home / "qdrant-memory.json"
    try:
        try:
            entry = _entry(path)
        except FileNotFoundError:
            result.update(
                status="degraded",
                reason="implicit_defaults",
                next_step="Confirm the selected profile; no explicit settings file was found. "
                "Do not initialize or switch a provider without approval.",
            )
            return result
        if not stat.S_ISREG(entry.st_mode):
            raise ValueError("Not a regular settings file")
        limit = 1024 * 1024
        with os.fdopen(_open_settings(path), "rb") as stream:
            opened = os.fstat(stream.fileno())
            # Path and descriptor stat metadata may be represented differently
            # on Windows. Compare identity across APIs; compare change stamps
            # only against another sample from the same API.
            if (
                not os.path.samestat(opened, entry)
                or not stat.S_ISREG(opened.st_mode)
                or opened.st_size != entry.st_size
                or opened.st_size > limit
            ):
                raise ValueError("Settings changed or too large")
            data = stream.read(limit + 1)
            if len(data) != entry.st_size or _stamp(os.fstat(stream.fileno())) != _stamp(opened):
                raise ValueError("Settings changed while reading")
        consumed = False
        explicit = False

        def read_snapshot(_path):
            nonlocal consumed, explicit
            consumed = True
            values = json.loads(data.decode("utf-8" if config_loader else "utf-8-sig"))
            explicit = _explicit(values)
            return values

        cfg = _validate_snapshot(home, config_loader, read_snapshot)
        if not isinstance(cfg, dict) or not DEFAULTS.keys() <= cfg.keys():
            raise ValueError("Loader must return validated settings")
        validate(cfg)
        deferred_reason = _offline_destination(cfg)
        if not consumed or _stamp(entry) != _stamp(_entry(path)):
            raise ValueError("Settings changed during inspection")
    except (
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        OSError,
        RuntimeError,
        OverflowError,
    ):
        result["checks"]["configured"] = "fail"
        result.update(
            ok=False,
            status="blocked",
            reason="settings_unreadable_or_invalid",
            next_step="Check the selected profile and repair its settings; do not reset storage.",
        )
        return result
    if not explicit or deferred_reason:
        result.update(
            status="degraded",
            reason="no_effective_settings" if not explicit else deferred_reason,
            next_step="Confirm explicit settings and endpoint references for this profile; no secrets were resolved.",
        )
        return result
    result["checks"]["configured"] = "pass"
    result.update(
        status="configured",
        reason="explicit_settings_valid_offline",
        next_step="Confirm the host selects this profile. With separate authorization, run "
        "doctor to check connectivity, then test a synthetic save and blind recall in a new session.",
    )
    return result
