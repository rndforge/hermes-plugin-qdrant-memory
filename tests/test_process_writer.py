"""Providers of one profile in one process share one destination writer."""

import json
from threading import Barrier, Event, Thread
from types import SimpleNamespace

import pytest
from qdrant_client import QdrantClient

import qdrant_memory.provider as provider_module
from qdrant_memory import process_writer
from qdrant_memory.config import load_config
from qdrant_memory.ledger import Ledger
from qdrant_memory.ownership import WriterBusyError, WriterLease
from qdrant_memory.provider import CLEANUP_FAILED_MESSAGE, QdrantMemoryProvider

from .helpers import LLM, Embedder, config, lease_refused_in_child_process


@pytest.fixture(autouse=True)
def built_embedder(monkeypatch):
    """Build the fake embedder the way production builds one, without injection."""
    monkeypatch.setattr(provider_module, "build_embedder", lambda *_args, **_kwargs: Embedder())


def started(home, session):
    """Initialize a provider as Hermes does for one gateway session."""
    p = QdrantMemoryProvider(plugin_context=SimpleNamespace(llm=LLM()), overrides=config())
    p.initialize(session, hermes_home=str(home))
    assert p.wait_idle()
    return p


def lease_is_free(home, cfg):
    """Report whether a new writer lease for the destination can be taken now."""
    try:
        lease = WriterLease.for_config(str(home), cfg)
    except WriterBusyError:
        return False
    lease.close()
    return True


def texts(p, query):
    """Return the memory texts one provider finds through its search tool."""
    found = json.loads(p.handle_tool_call("qdrant_memory_search", {"query": query}))
    return sorted(item["text"] for item in found["memories"])


def gated_ledger(entered, release, *, fail_open=False, gate_close=False):
    """Return a Ledger class that holds its open or close at a deterministic point."""

    class GatedLedger(Ledger):
        def __init__(self, *args, **kwargs):
            if not gate_close:
                entered.set()
                assert release.wait(10)
                if fail_open:
                    raise RuntimeError("synthetic ledger open failure")
            super().__init__(*args, **kwargs)

        def close(self):
            if gate_close:
                entered.set()
                assert release.wait(10)
            super().close()

    return GatedLedger


@pytest.fixture
def attach_waiting(monkeypatch):
    """Signal when a provider starts waiting for a writer to settle."""
    waiting = Event()
    original = process_writer._condition.wait

    def wait(timeout=None):
        waiting.set()
        return original(timeout)

    monkeypatch.setattr(process_writer._condition, "wait", wait)
    return waiting


def initializing(home, session):
    """Initialize a provider on a thread and collect its outcome."""
    p = QdrantMemoryProvider(plugin_context=SimpleNamespace(llm=LLM()), overrides=config())
    outcome = []

    def run():
        try:
            p.initialize(session, hermes_home=str(home))
            outcome.append(None)
        except Exception as exc:
            outcome.append(exc)

    thread = Thread(target=run)
    thread.start()
    return p, thread, outcome


def test_sessions_in_one_process_share_one_writer(tmp_path):
    """A second session gets memory; another process still meets the lease."""
    first = started(tmp_path, "first")
    second = started(tmp_path, "second")
    try:
        assert first.lifecycle_state == second.lifecycle_state == "READY"
        assert first.runtime is second.runtime
        assert first.ledger is second.ledger
        assert first.store is second.store

        first.sync_turn("cats are preferred", "ack", session_id="first")
        second.sync_turn("dogs are preferred", "ack", session_id="second")
        assert first.wait_idle()
        assert second.wait_idle()
        assert first.ledger.stats()["events"]["COMMITTED"] == 2
        assert first.store.count() == 2
        assert texts(second, "cats") == ["cats are preferred", "dogs are preferred"]
        assert lease_refused_in_child_process(tmp_path, first.cfg)
    finally:
        first.shutdown()
        second.shutdown()
    assert lease_is_free(tmp_path, first.cfg)


def test_writer_outlives_its_opener(tmp_path):
    """The opener's shutdown neither closes nor defers the remaining session's work."""
    opener = started(tmp_path, "first")
    joiner = started(tmp_path, "second")
    cfg = opener.cfg
    opener.shutdown()
    try:
        assert opener.lifecycle_state == "STOPPED"
        assert joiner.lifecycle_state == "READY"
        assert not lease_is_free(tmp_path, cfg)

        # The opener's drain deadline has passed; the joiner's work must still run.
        joiner.sync_turn("dogs are preferred", "ack", session_id="second")
        assert joiner.wait_idle()
        assert joiner.ledger.stats()["events"]["COMMITTED"] == 1
        assert texts(joiner, "dogs") == ["dogs are preferred"]
    finally:
        joiner.shutdown()
    assert joiner.lifecycle_state == "STOPPED"
    assert lease_is_free(tmp_path, cfg)


def test_old_and_new_provider_of_one_session_overlap(tmp_path):
    """Hermes can initialize a session's new provider before the old one shuts down."""
    old = started(tmp_path, "session")
    new = started(tmp_path, "session")
    old.shutdown()
    try:
        new.sync_turn("cats are preferred", "ack", session_id="session")
        assert new.wait_idle()
        assert texts(new, "cats") == ["cats are preferred"]
    finally:
        new.shutdown()
    assert lease_is_free(tmp_path, new.cfg)


def test_remaining_provider_replays_deferred_work(tmp_path, monkeypatch):
    """A drain deadline defers one session's events; a remaining provider commits them."""
    opener = started(tmp_path, "first")
    retiring = started(tmp_path, "second")
    entered, release = Event(), Event()
    # The shared Runtime extracts with the opener's plugin context.
    original = opener.context.llm.complete_structured

    def blocked(*args, **kwargs):
        """Hold the first extraction until the retiring provider's deadline passed."""
        entered.set()
        assert release.wait(10)
        return original(*args, **kwargs)

    monkeypatch.setattr(opener.context.llm, "complete_structured", blocked)
    retiring.cfg["write"]["shutdown_timeout_seconds"] = 0
    try:
        retiring.sync_turn("cats are preferred", "ack", session_id="second")
        assert entered.wait(5)
        retiring.sync_turn("dogs are preferred", "ack", session_id="second")
        with pytest.raises(TimeoutError, match="ownership"):
            retiring.shutdown()
    finally:
        release.set()
        retiring._worker.join(10)
    try:
        assert not retiring._worker.is_alive()
        assert retiring.lifecycle_state == "STOPPED"
        assert opener.wait_idle()
        assert opener.ledger.stats()["events"].get("PENDING", 0) == 0
        assert opener.ledger.stats()["events"]["COMMITTED"] == 2
        assert texts(opener, "cats") == ["cats are preferred", "dogs are preferred"]
    finally:
        opener.shutdown()


def test_failed_open_leaves_writer_to_next_provider(tmp_path, monkeypatch):
    """An opener that fails closes what it opened, so the next session opens anew."""
    failures = [RuntimeError("synthetic ledger open failure")]

    class OpenFailingLedger(Ledger):
        def __init__(self, *args, **kwargs):
            if failures:
                raise failures.pop()
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(provider_module, "Ledger", OpenFailingLedger)
    failed = QdrantMemoryProvider(plugin_context=SimpleNamespace(llm=LLM()), overrides=config())
    with pytest.raises(RuntimeError, match="synthetic ledger open failure"):
        failed.initialize("first", hermes_home=str(tmp_path))
    assert failed.initialization_error == {"code": "initialization_failed", "type": "RuntimeError"}
    cfg = load_config(str(tmp_path), config())
    assert process_writer.writer_key(str(tmp_path), cfg) not in process_writer._writers
    assert lease_is_free(tmp_path, cfg)

    second = started(tmp_path, "second")
    try:
        assert second.lifecycle_state == "READY"
    finally:
        second.shutdown()


def test_idle_session_shuts_down_during_another_extraction(tmp_path, monkeypatch):
    """Detaching never waits for the Runtime lock that another session's work holds."""
    busy = started(tmp_path, "first")
    idle = started(tmp_path, "second")
    entered, release = Event(), Event()
    original = busy.context.llm.complete_structured

    def blocked(*args, **kwargs):
        """Hold an extraction, and with it the Runtime lock, until released."""
        entered.set()
        assert release.wait(10)
        return original(*args, **kwargs)

    monkeypatch.setattr(busy.context.llm, "complete_structured", blocked)
    idle.cfg["write"]["shutdown_timeout_seconds"] = 1
    try:
        busy.sync_turn("cats are preferred", "ack", session_id="first")
        assert entered.wait(5)
        idle.shutdown()
        assert idle.lifecycle_state == "STOPPED"
    finally:
        release.set()
    try:
        assert busy.wait_idle()
        assert busy.ledger.stats()["events"]["COMMITTED"] == 1
    finally:
        busy.shutdown()


def test_switch_to_another_providers_session_marks_history_unknown(tmp_path):
    """A resumed session another provider reset is not certified by a stale snapshot."""
    opener = started(tmp_path, "first")
    opener.on_session_switch("shared", reset=True)
    joiner = started(tmp_path, "joiner")
    try:
        assert opener.ledger.session_provenance("shared")["shared"]["history_known"] is True
        joiner.on_session_switch("shared")
        before = sum(joiner.ledger.stats()["events"].values())
        joiner.on_session_end([{"role": "user", "content": "cats are preferred"}])
        assert sum(joiner.ledger.stats()["events"].values()) == before

        joiner.on_session_switch("branch", parent_session_id="shared")
        assert joiner.ledger.session_provenance("branch")["branch"]["history_known"] is False
    finally:
        opener.shutdown()
        joiner.shutdown()


def test_return_to_session_another_provider_served_reloads_it(tmp_path):
    """A provider that left a session does not certify what another provider saw there."""
    opener = started(tmp_path, "first")
    joiner = started(tmp_path, "joiner")
    try:
        opener.on_session_switch("shared", reset=True)
        opener.on_session_switch("elsewhere", reset=True)
        joiner.on_session_switch("shared")
        joiner.on_turn_start(1, "", author_id="intruder")
        opener.on_session_switch("shared")
        before = sum(opener.ledger.stats()["events"].values())
        opener.on_session_end([{"role": "user", "content": "cats are preferred"}])
        assert sum(opener.ledger.stats()["events"].values()) == before
    finally:
        opener.shutdown()
        joiner.shutdown()


def test_reset_keeps_quarantine_another_provider_set(tmp_path):
    """A reset cannot clear a bot quarantine that another provider recorded meanwhile."""
    opener = started(tmp_path, "first")
    joiner = started(tmp_path, "joiner")
    try:
        opener.on_session_switch("shared", reset=True)
        opener.on_session_switch("elsewhere", reset=True)
        joiner.on_session_switch("shared")
        joiner.on_turn_start(1, "", author_is_bot=True)
        opener.on_session_switch("shared", reset=True)
        assert "shared" in opener.ledger.unattributed_sessions()
    finally:
        opener.shutdown()
        joiner.shutdown()


def test_provider_waits_for_opener_then_attaches(tmp_path, monkeypatch, attach_waiting):
    """A second session that starts while the first opens the writer attaches to it."""
    entered, release = Event(), Event()
    monkeypatch.setattr(provider_module, "Ledger", gated_ledger(entered, release))
    opener, opener_thread, opened = initializing(tmp_path, "first")
    assert entered.wait(5)
    joiner, joiner_thread, joined = initializing(tmp_path, "second")
    assert attach_waiting.wait(5)
    release.set()
    opener_thread.join(10)
    joiner_thread.join(10)
    try:
        assert not opener_thread.is_alive()
        assert not joiner_thread.is_alive()
        assert opened == joined == [None]
        assert joiner.runtime is opener.runtime
    finally:
        opener.shutdown()
        joiner.shutdown()


def test_attach_wait_is_bounded(tmp_path, monkeypatch):
    """Waiting for an opener is bounded and fails with a retryable writer_busy."""
    entered, release = Event(), Event()
    monkeypatch.setattr(provider_module, "Ledger", gated_ledger(entered, release))
    monkeypatch.setattr(process_writer, "ATTACH_TIMEOUT_SECONDS", 0.2)
    opener, opener_thread, opened = initializing(tmp_path, "first")
    assert entered.wait(5)
    joiner = QdrantMemoryProvider(plugin_context=SimpleNamespace(llm=LLM()), overrides=config())
    try:
        with pytest.raises(WriterBusyError):
            joiner.initialize("second", hermes_home=str(tmp_path))
        assert joiner.initialization_error == {"code": "writer_busy", "type": "WriterBusyError"}
    finally:
        release.set()
        opener_thread.join(10)
    try:
        assert not opener_thread.is_alive()
        assert opened == [None]
        joiner.initialize("second", hermes_home=str(tmp_path))
        assert joiner.runtime is opener.runtime
    finally:
        opener.shutdown()
        joiner.shutdown()


def test_waiting_provider_opens_anew_after_opener_fails(tmp_path, monkeypatch, attach_waiting):
    """A failed opener releases its waiters, and one of them opens the writer."""
    entered, release = Event(), Event()
    failing = gated_ledger(entered, release, fail_open=True)
    monkeypatch.setattr(provider_module, "Ledger", failing)
    opener, opener_thread, opened = initializing(tmp_path, "first")
    assert entered.wait(5)
    monkeypatch.setattr(provider_module, "Ledger", Ledger)
    joiner, joiner_thread, joined = initializing(tmp_path, "second")
    assert attach_waiting.wait(5)
    release.set()
    opener_thread.join(10)
    joiner_thread.join(10)
    try:
        assert not opener_thread.is_alive()
        assert not joiner_thread.is_alive()
        assert isinstance(opened[0], RuntimeError)
        assert joined == [None]
        assert joiner.lifecycle_state == "READY"
    finally:
        joiner.shutdown()


def test_provider_waits_for_closing_writer_then_opens_anew(tmp_path, monkeypatch, attach_waiting):
    """A session that starts while the last one closes the writer opens a new one."""
    entered, release = Event(), Event()
    monkeypatch.setattr(provider_module, "Ledger", gated_ledger(entered, release, gate_close=True))
    last = started(tmp_path, "first")
    closing = Thread(target=last.shutdown)
    closing.start()
    assert entered.wait(5)
    newcomer, newcomer_thread, outcome = initializing(tmp_path, "second")
    assert attach_waiting.wait(5)
    release.set()
    closing.join(10)
    newcomer_thread.join(10)
    try:
        assert not closing.is_alive()
        assert not newcomer_thread.is_alive()
        assert last.lifecycle_state == "STOPPED"
        assert outcome == [None]
        assert newcomer.runtime is not last.runtime
    finally:
        newcomer.shutdown()


def test_last_provider_closes_services_before_lease(tmp_path, monkeypatch):
    """Detaching earlier providers closes nothing; the last one closes in order."""
    closed = []

    class RecordingLedger(Ledger):
        def close(self):
            closed.append("ledger")
            super().close()

    original_close = WriterLease.close

    def recording_close(lease):
        closed.append("lease")
        original_close(lease)

    monkeypatch.setattr(provider_module, "Ledger", RecordingLedger)
    monkeypatch.setattr(WriterLease, "close", recording_close)
    first = started(tmp_path, "first")
    second = started(tmp_path, "second")
    first.shutdown()
    assert closed == []
    second.shutdown()
    assert closed == ["ledger", "lease"]


def test_failed_writer_close_keeps_lease_until_retried(tmp_path, monkeypatch):
    """A close failure fails closed for newcomers and the retry releases the lease."""
    failures = [RuntimeError("synthetic ledger close failure")]

    class CloseFailingLedger(Ledger):
        def close(self):
            if failures:
                raise failures.pop()
            super().close()

    monkeypatch.setattr(provider_module, "Ledger", CloseFailingLedger)
    first = started(tmp_path, "first")
    second = started(tmp_path, "second")
    cfg = first.cfg
    first.shutdown()
    with pytest.raises(RuntimeError, match=CLEANUP_FAILED_MESSAGE):
        second.shutdown()
    assert second.lifecycle_state == "FAILED"
    assert not lease_is_free(tmp_path, cfg)

    newcomer = QdrantMemoryProvider(plugin_context=SimpleNamespace(llm=LLM()), overrides=config())
    with pytest.raises(WriterBusyError):
        newcomer.initialize("third", hermes_home=str(tmp_path))
    assert newcomer.initialization_error == {"code": "writer_busy", "type": "WriterBusyError"}

    second.shutdown()
    assert lease_is_free(tmp_path, cfg)
    newcomer.initialize("third", hermes_home=str(tmp_path))
    try:
        assert newcomer.lifecycle_state == "READY"
    finally:
        newcomer.shutdown()


def test_other_settings_and_injected_services_keep_exclusive_writers(tmp_path):
    """Only providers with the same configuration and no injected services share."""
    shared = started(tmp_path, "first")
    try:
        other_settings = QdrantMemoryProvider(
            plugin_context=SimpleNamespace(llm=LLM()),
            overrides=config(write={"shutdown_timeout_seconds": 7}),
        )
        with pytest.raises(WriterBusyError):
            other_settings.initialize("second", hermes_home=str(tmp_path))
        injected = QdrantMemoryProvider(
            plugin_context=SimpleNamespace(llm=LLM()), embedder=Embedder(), overrides=config()
        )
        with pytest.raises(WriterBusyError):
            injected.initialize("third", hermes_home=str(tmp_path))
        assert not hasattr(injected, "runtime")
    finally:
        shared.shutdown()


def test_exclusive_writer_does_not_register_for_sharing(tmp_path):
    """A provider with an injected client never lets another provider attach."""
    exclusive = QdrantMemoryProvider(
        plugin_context=SimpleNamespace(llm=LLM()),
        embedder=Embedder(),
        client=QdrantClient(":memory:"),
        overrides=config(),
    )
    exclusive.initialize("first", hermes_home=str(tmp_path))
    try:
        contender = QdrantMemoryProvider(
            plugin_context=SimpleNamespace(llm=LLM()), overrides=config()
        )
        with pytest.raises(WriterBusyError):
            contender.initialize("second", hermes_home=str(tmp_path))
        assert contender.initialization_error["code"] == "writer_busy"
    finally:
        exclusive.shutdown()


def test_attaching_provider_invalidates_only_its_session_history(tmp_path):
    """Live sessions keep proven history when another session's provider attaches."""
    first = started(tmp_path, "first")
    first.ledger.reset_session_provenance("first", "user")
    first.ledger.reset_session_provenance("second", "user")
    second = started(tmp_path, "second")
    try:
        provenance = first.ledger.session_provenance()
        assert provenance["first"]["history_known"] is True
        assert provenance["second"]["history_known"] is False
    finally:
        first.shutdown()
        second.shutdown()


def test_concurrent_attach_and_detach_leave_no_writer_behind(tmp_path):
    """Racing initializations share one writer, and racing shutdowns release it once."""
    count = 6
    barrier = Barrier(count)
    providers, errors = [None] * count, []

    def initialize(index):
        try:
            p = QdrantMemoryProvider(plugin_context=SimpleNamespace(llm=LLM()), overrides=config())
            barrier.wait(10)
            p.initialize(f"session-{index}", hermes_home=str(tmp_path))
            providers[index] = p
        except Exception as exc:
            errors.append(exc)

    threads = [Thread(target=initialize, args=(index,)) for index in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not any(thread.is_alive() for thread in threads)
    assert errors == []
    assert len({id(p.runtime) for p in providers}) == 1
    cfg = providers[0].cfg

    threads = [Thread(target=p.shutdown) for p in providers]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not any(thread.is_alive() for thread in threads)
    assert [p.lifecycle_state for p in providers] == ["STOPPED"] * count
    assert process_writer.writer_key(str(tmp_path), cfg) not in process_writer._writers
    assert lease_is_free(tmp_path, cfg)
