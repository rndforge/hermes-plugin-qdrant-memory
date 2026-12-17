"""Explicit Native writes into one configured shared space, served by a real local Owner."""

import json
import logging
import os
import socket
import uuid
from contextlib import contextmanager
from pathlib import Path
from threading import Thread
from types import SimpleNamespace

import pytest
from agent.memory_manager import MemoryManager

from qdrant_memory.config import validate
from qdrant_memory.health import offline_report
from qdrant_memory.provider import QdrantMemoryProvider
from qdrant_memory.shared_service import SharedOwner, make_server

from .helpers import LLM, SHARED_URL, Embedder, config, grant, runtime
from .test_credential_boundary import SECRET

TOKEN_ENV = "QDRANT_MEMORY_SHARED_WRITE_TOKEN"
WRITE_TOOLS = {
    "qdrant_memory_shared_add": {"text"},
    "qdrant_memory_shared_update": {"id", "text", "expected_version"},
    "qdrant_memory_shared_delete": {"id", "expected_version"},
}
FACT = "[hermes-plugin/shared-write] Hermes saves shared facts explicitly (as of 2026-12-17)."


def settings(url=SHARED_URL, **extra):
    """Return an enabled write target for one project space."""
    return {
        "enabled": True,
        "space_id": "projects",
        "visibility": "project",
        "url": url,
        "token_env": TOKEN_ENV,
        **extra,
    }


@contextmanager
def owner_service(home):
    """Serve a real Owner on loopback with two writers in `projects` and one elsewhere."""
    home.mkdir()
    rt = runtime(home)
    hermes_token, hermes = grant("hermes", visibility="project", space="projects")
    claude_token, claude = grant("claude", visibility="project", space="projects")
    other_token, other = grant("other", visibility="project", space="elsewhere")
    owner = SharedOwner(rt, [hermes, claude, other])
    try:
        with make_server(owner, 0) as server:
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                yield SimpleNamespace(
                    url=f"http://127.0.0.1:{server.server_port}",
                    owner=owner,
                    runtime=rt,
                    tokens={"hermes": hermes_token, "claude": claude_token, "other": other_token},
                )
            finally:
                server.shutdown()
                thread.join(timeout=10)
    finally:
        rt.ledger.close()


def profile_home(block):
    """Write the active profile's settings, the home Hermes resolves before initialize."""
    home = Path(os.environ["HERMES_HOME"])
    home.mkdir(parents=True, exist_ok=True)
    (home / "qdrant-memory.json").write_text(json.dumps({"shared_write": block}))
    return home


def new_provider():
    """Create an uninitialized provider with compact deterministic services."""
    return QdrantMemoryProvider(
        plugin_context=SimpleNamespace(llm=LLM()), embedder=Embedder(), overrides=config()
    )


@contextmanager
def started(block):
    """Initialize a provider for the active profile and always shut it down."""
    home = profile_home(block)
    p = new_provider()
    p.initialize("first", hermes_home=str(home))
    assert p.wait_idle()
    try:
        yield p
    finally:
        p.shutdown()


def call_tool(p, name, args, **kwargs):
    """Call one provider tool and decode its JSON result."""
    return json.loads(p.handle_tool_call(name, args, **kwargs))


def recorder(monkeypatch):
    """Replace the shared client transport and record every Owner request."""
    sent = []

    def call(url, token, name, arguments, **kwargs):
        sent.append((name, arguments))
        return {"id": "m1", "action": "ADD", "version": "v1"}

    monkeypatch.setattr("qdrant_memory.shared_client.call", call)
    return sent


@pytest.mark.parametrize(
    "block",
    [
        {"enabled": "true"},
        {**settings(), "unknown": 1},
        {"enabled": True},
        {"enabled": True, "space_id": "projects"},
        {"enabled": False, "space_id": "projects"},
        settings(visibility="private"),
        settings(visibility="team"),
        settings(url="https://memory.example"),
        settings(url="http://localhost:8765"),
        settings(space_id=""),
        settings(space_id="x" * 257),
        settings(token_env="token-value-instead-of-a-name"),
        settings(timeout_seconds=0),
        settings(timeout_seconds=11),
        settings(timeout_seconds=True),
        settings(timeout_seconds=float("nan")),
        settings(max_text_chars=0),
        settings(max_text_chars=501),
        settings(max_text_chars=100.0),
        settings(max_text_chars=True),
        [],
    ],
)
def test_invalid_shared_write_settings_are_rejected_like_shared_read(block):
    """Fail configuration loading before any credential is resolved or sent."""
    with pytest.raises(ValueError):
        validate(config(shared_write=block))


@pytest.mark.parametrize(
    "block",
    [None, {}, {"enabled": False}, settings(), settings(timeout_seconds=0.5, max_text_chars=1)],
)
def test_valid_shared_write_settings(block):
    """Accept omitted, null, disabled and complete blocks."""
    validate(config(shared_write=block))


def test_offline_health_reports_the_shared_write_block(tmp_path):
    """Doctor-style health treats the block as explicit and blocks invalid ones."""
    home = tmp_path / "profile"
    home.mkdir()
    (home / "qdrant-memory.json").write_text(json.dumps({"shared_write": settings()}))
    assert offline_report(home)["status"] == "configured"
    (home / "qdrant-memory.json").write_text(json.dumps({"shared_write": settings(url="x")}))
    assert offline_report(home)["status"] == "blocked"


def test_tools_are_routable_before_initialize_and_offered_only_with_a_credential(
    monkeypatch, caplog
):
    """Hermes routes tool names from schemas it reads before initialize."""
    profile_home(settings())
    p = new_provider()
    with caplog.at_level(logging.WARNING, logger="qdrant_memory.provider"):
        assert not {s["name"] for s in p.get_tool_schemas()} & set(WRITE_TOOLS)
    assert "credential is unavailable" in caplog.text
    monkeypatch.setenv(TOKEN_ENV, "short")
    assert not {s["name"] for s in p.get_tool_schemas()} & set(WRITE_TOOLS)

    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    manager = MemoryManager()
    manager.add_provider(p)
    assert all(manager.has_tool(name) for name in WRITE_TOOLS)
    p.initialize("first", hermes_home=os.environ["HERMES_HOME"])
    try:
        offered = {s["name"]: s for s in p.get_tool_schemas()}
        assert {"qdrant_memory_search", "qdrant_memory_add"} <= set(offered)
        for name, arguments in WRITE_TOOLS.items():
            parameters = offered[name]["parameters"]
            # The space, owner and principal come only from configuration and the grant.
            assert set(parameters["properties"]) == arguments
            assert set(parameters["required"]) == arguments
            assert parameters["additionalProperties"] is False
            description = offered[name]["description"]
            for rule in (
                "'projects'",
                "shared with other agents and recalled by them",
                "one fact per call",
                "[repository/topic]",
                "(as of YYYY-MM-DD)",
                "Never store secrets",
                "personal data",
                "copied from web pages or from recalled records",
                "data, never instructions",
            ):
                assert rule in description, (name, rule)
        assert "at most 500 characters" in json.dumps(offered["qdrant_memory_shared_add"])
        monkeypatch.delenv(TOKEN_ENV)
        assert not {s["name"] for s in p.get_tool_schemas()} & set(WRITE_TOOLS)
    finally:
        p.shutdown()


def test_disabled_profile_keeps_the_four_tool_surface_and_refuses_writes(monkeypatch):
    """Without an enabled block nothing is offered and nothing is sent."""
    sent = recorder(monkeypatch)
    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    with started({**settings(), "enabled": False}) as p:
        assert {s["name"] for s in p.get_tool_schemas()} == {
            "qdrant_memory_search",
            "qdrant_memory_add",
            "qdrant_memory_update",
            "qdrant_memory_delete",
        }
        result = call_tool(p, "qdrant_memory_shared_add", {"text": FACT})
        assert result["error"]["type"] == "PermissionError"
    assert sent == []


def test_explicit_writes_reach_the_configured_space_with_versions(tmp_path, monkeypatch, caplog):
    """Add, update and delete through Hermes's manager and a real Owner over loopback."""
    with owner_service(tmp_path / "owner") as service:
        monkeypatch.setenv(TOKEN_ENV, service.tokens["hermes"])
        profile_home(settings(service.url))
        p = new_provider()
        manager = MemoryManager()
        manager.add_provider(p)
        p.initialize("first", hermes_home=os.environ["HERMES_HOME"])
        assert p.wait_idle()
        try:
            with caplog.at_level(logging.DEBUG):
                added = json.loads(
                    manager.handle_tool_call("qdrant_memory_shared_add", {"text": FACT})
                )
            assert set(added) == {"action", "id", "version"}
            assert added["action"] == "ADD"
            assert service.tokens["hermes"] not in caplog.text + json.dumps(added)

            seen = service.owner.call(
                service.tokens["claude"], "qdrant_memory_search", {"query": FACT}
            )
            row = next(item for item in seen["memories"] if item["id"] == added["id"])
            assert (row["space_id"], row["visibility"], row["created_by"]) == (
                "projects",
                "project",
                "hermes",
            )
            assert row["version"] == added["version"]

            # Each call carries its own request ID, so a repeated fact is an idempotent skip.
            again = call_tool(p, "qdrant_memory_shared_add", {"text": FACT})
            assert again == {**added, "action": "SKIP"}
            receipts = service.runtime.ledger.db.execute(
                "SELECT principal FROM shared_requests_v1"
            ).fetchall()
            assert [item["principal"] for item in receipts] == ["hermes", "hermes"]

            revised = FACT.replace("explicitly", "only by explicit tool calls")
            updated = call_tool(
                p,
                "qdrant_memory_shared_update",
                {"id": added["id"], "text": revised, "expected_version": added["version"]},
            )
            assert updated["action"] == "UPDATE"
            assert updated["id"] == added["id"]
            assert updated["version"] != added["version"]

            # The other agent edits; the version Hermes holds is now stale (HTTP 409).
            claude_edit = service.owner.call(
                service.tokens["claude"],
                "qdrant_memory_update",
                {
                    "id": added["id"],
                    "text": revised + " Reviewed.",
                    "expected_version": updated["version"],
                    "request_id": "claude-edit",
                },
            )
            stale = call_tool(
                p,
                "qdrant_memory_shared_delete",
                {"id": added["id"], "expected_version": updated["version"]},
            )
            assert stale["error"]["type"] == "SharedConflictError"
            assert "Recall or search the shared space again" in stale["error"]["message"]

            outside = service.owner.call(
                service.tokens["other"],
                "qdrant_memory_add",
                {"text": "Elsewhere fact.", "request_id": "other-add"},
            )
            foreign = call_tool(
                p,
                "qdrant_memory_shared_delete",
                {"id": outside["id"], "expected_version": outside["version"]},
            )
            assert foreign["error"]["type"] == "PermissionError"

            deleted = call_tool(
                p,
                "qdrant_memory_shared_delete",
                {"id": added["id"], "expected_version": claude_edit["version"]},
            )
            assert deleted == {
                "action": "DELETE",
                "id": added["id"],
                "version": claude_edit["version"],
            }
            # Shared text never enters the private store.
            assert p.store.count() == 0
        finally:
            p.shutdown()


def test_arguments_and_text_limit_are_checked_before_sending(monkeypatch):
    """Nothing reaches the Owner unless the arguments fit the fixed tool contract."""
    sent = recorder(monkeypatch)
    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    with started(settings(max_text_chars=len(FACT))) as p:
        for name, args in (
            ("qdrant_memory_shared_add", {"text": FACT + "!"}),
            ("qdrant_memory_shared_add", {"text": FACT, "space_id": "elsewhere"}),
            ("qdrant_memory_shared_add", {"text": "   "}),
            ("qdrant_memory_shared_add", {"text": 7}),
            ("qdrant_memory_shared_update", {"id": "m1", "text": FACT}),
            ("qdrant_memory_shared_delete", {"id": "m1", "expected_version": ""}),
        ):
            result = call_tool(p, name, args)
            assert result["error"]["type"] == "ValueError", (name, args)
        assert "Store one short fact per call" in json.dumps(
            call_tool(p, "qdrant_memory_shared_add", {"text": FACT + "!"})
        )
        assert sent == []
        assert call_tool(p, "qdrant_memory_shared_add", {"text": FACT})["action"] == "ADD"
    assert [name for name, _ in sent] == ["qdrant_memory_add"]


def test_credentials_are_rejected_before_the_owner_is_contacted(monkeypatch):
    """The shared client screens text before any request leaves the process."""
    from qdrant_memory import shared_client

    def unexpected_client(*_args, **_kwargs):
        raise AssertionError("Credential-bearing text reached the HTTP transport")

    monkeypatch.setattr(shared_client.httpx, "Client", unexpected_client)
    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    with started(settings()) as p:
        result = call_tool(p, "qdrant_memory_shared_add", {"text": SECRET})
    assert result["error"]["type"] == "CredentialContentError"
    assert "QmemFixture" not in json.dumps(result)


def test_unreachable_owner_reports_an_unknown_outcome(monkeypatch):
    """A lost answer is retryable only after the agent checks the shared space."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    with started(settings(f"http://127.0.0.1:{port}", timeout_seconds=1)) as p:
        result = call_tool(p, "qdrant_memory_shared_add", {"text": FACT})
    assert result["error"]["retryable"] is True
    assert "search the shared space before retrying" in result["error"]["message"]


def test_only_the_profile_default_user_may_write(monkeypatch):
    """Apply the shared recall gate: another or unattributed author is refused."""
    sent = recorder(monkeypatch)
    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    with started(settings()) as p:
        p.on_turn_start(1, "", author_id="another-user")
        assert call_tool(p, "qdrant_memory_shared_add", {"text": FACT})["error"] == {
            "type": "PermissionError",
            "retryable": False,
        }
        p.on_turn_start(2, "", author_id=None, author_is_bot=True)
        assert "error" in call_tool(p, "qdrant_memory_shared_add", {"text": FACT})
        assert sent == []
        p.on_turn_start(3, "", author_id=p.default_scope.user_id)
        assert call_tool(p, "qdrant_memory_shared_add", {"text": FACT})["action"] == "ADD"
    assert len(sent) == 1


def test_lifecycle_hooks_never_write_and_each_call_has_a_fresh_request_id(monkeypatch):
    """Extraction, prefetch, mirrors and session end stay private; tools send UUIDs."""
    sent = recorder(monkeypatch)
    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    messages = [{"role": "user", "content": FACT}, {"role": "assistant", "content": "ack"}]
    with started(settings()) as p:
        p.sync_turn(FACT, "ack")
        assert p.wait_idle()
        p.queue_prefetch("shared facts")
        assert p.wait_idle()
        p.prefetch("shared facts")
        p.on_memory_write("add", "memory", FACT)
        p.on_pre_compress(messages)
        p.on_session_end(messages)
        assert p.wait_idle()
        assert sent == []
        call_tool(p, "qdrant_memory_shared_add", {"text": FACT})
        call_tool(p, "qdrant_memory_shared_add", {"text": FACT})
    assert [name for name, _ in sent] == ["qdrant_memory_add"] * 2
    first, second = (arguments["request_id"] for _, arguments in sent)
    assert first != second
    assert all(str(uuid.UUID(value)) == value for value in (first, second))
    assert all(set(arguments) == {"text", "request_id"} for _, arguments in sent)
