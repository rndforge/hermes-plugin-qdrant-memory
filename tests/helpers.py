"""Deterministic service fixtures backed by real Qdrant and SQLite components."""

from types import SimpleNamespace

from qdrant_client import QdrantClient

from qdrant_memory.config import DEFAULTS, merge
from qdrant_memory.extraction import Extractor
from qdrant_memory.ledger import Ledger
from qdrant_memory.qdrant_store import QdrantStore
from qdrant_memory.runtime import Runtime

SHARED_URL = "http://127.0.0.1:8765"


def capture_committed_event_payloads(monkeypatch, ledger):
    """Capture event bodies at acknowledgement before retention scrubs them."""
    import json

    captured = []
    finish = ledger.finish

    def capture(table, key, status="COMMITTED"):
        """Snapshot a committed event immediately before its durable body is scrubbed."""
        if table == "events" and status == "COMMITTED":
            row = ledger.row("events", key)
            if row:
                captured.append(json.loads(row["payload_json"]))
        return finish(table, key, status)

    monkeypatch.setattr(ledger, "finish", capture)
    return captured


class Embedder:
    """Provide deterministic three-dimensional vectors for behavior contracts."""

    dimensions = 3
    fingerprint = "test-embedding-space-v1"

    def embed_documents(self, texts):
        """Embed fixture texts in input order."""
        return [self.embed_query(text) for text in texts]

    def embed_query(self, text):
        # Fixed, interpretable embedding fixture: three unrelated topics.
        """Map fixture topics to deterministic unit vectors."""
        if "cat" in text.lower():
            return [1.0, 0.0, 0.0]
        if "dog" in text.lower():
            return [0.0, 1.0, 0.0]
        return [0.0, 0.0, 1.0]


class LLM:
    """Return controlled structured LLM responses and capture routing options."""

    def __init__(self, relation="UNRELATED"):
        """Initialize the relation decision and captured-call list."""
        self.calls = []
        self.relation_value = relation

    def complete_structured(self, **kwargs):
        """Return fixture facts or the configured relation without contacting a model."""
        import json

        self.calls.append(kwargs)
        if kwargs["purpose"].endswith("relation"):
            return SimpleNamespace(parsed={"relation": self.relation_value})
        turn = json.loads(kwargs["input"][0]["text"])
        return SimpleNamespace(
            parsed={
                "memories": [{"text": turn["user"], "category": ["preference"], "importance": 0.8}]
            }
        )


def config(**overrides):
    """Merge compact test defaults with scenario-specific settings."""
    return merge(
        merge(
            DEFAULTS,
            {
                "embedding": {"dimensions": 3},
                "write": {"backoff_base_seconds": 0, "backoff_max_seconds": 0},
            },
        ),
        overrides,
    )


def grant(name, *, visibility, space="team", permission="write", logical=None):
    """Build one explicit shared grant without loading a policy file."""
    import hashlib

    token = ("synthetic-credential-" + name).ljust(48, "x").encode()
    value = {
        "token_sha256": hashlib.sha256(token).hexdigest(),
        "principal": name,
        "owner_id": "user",
        "space_id": space,
        "permission": permission,
        "visibility": visibility,
    }
    if logical is not None:
        value["logical_agent_id"] = logical
        value["device_id"] = "device-" + name
    if visibility != "private":
        value["capture_rule_id"] = "rule-" + name
    return token.decode(), value


def runtime(home, client=None, cfg=None, llm=None, ledger_namespace=None):
    """Build a real Qdrant store and ledger with deterministic injected services."""
    cfg = cfg or config()
    client = client or QdrantClient(":memory:")
    store = QdrantStore(client, cfg, Embedder())
    store.initialize()
    return Runtime(
        cfg,
        store,
        Ledger(home, ledger_namespace or store.collection),
        Extractor(llm or LLM(), cfg["llm"]),
    )


def lease_refused_in_child_process(home, cfg):
    """Report whether another process is refused the destination's writer lease."""
    import json
    import subprocess
    import sys
    from pathlib import Path

    import utils

    child = """
import json, sys
sys.path[:0] = sys.argv[3:]
from qdrant_memory.ownership import WriterBusyError, WriterLease
try:
    lease = WriterLease.for_config(sys.argv[1], json.loads(sys.argv[2]))
except WriterBusyError:
    sys.exit(23)
lease.close()
sys.exit(24)
"""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            child,
            str(home),
            json.dumps(cfg),
            str(Path(__file__).resolve().parents[1]),
            str(Path(utils.__file__).resolve().parent),
        ],
        timeout=10,
        check=False,
    )
    assert completed.returncode in {23, 24}
    return completed.returncode == 23
