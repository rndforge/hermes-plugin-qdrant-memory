"""Share one writer lease, Ledger, store and Runtime among the providers of a process.

Providers of one resolved profile home and effective configuration attach to one
writer; the last to detach closes it, lease last. Other processes still meet the lease.
"""

import time
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from threading import Condition

from .models import digest
from .ownership import WriterBusyError

# Bounds the wait for another provider that opens or closes the same writer.
ATTACH_TIMEOUT_SECONDS = 30.0

_STOP_CHECK = ContextVar("qdrant_memory_stop_check", default=None)

# Process-wide by necessity: providers have no other way to find each other. The key
# holds the resolved profile home, so profiles never share a writer. _condition guards
# _writers and each writer's state and attachments; release() calls into other
# providers only after dropping it.
_condition = Condition()
_writers = {}


@contextmanager
def stop_check(stop_requested):
    """Answer the shared Runtime's stop check with one provider's drain deadline."""
    token = _STOP_CHECK.set(stop_requested)
    try:
        yield
    finally:
        _STOP_CHECK.reset(token)


def writer_key(home, cfg):
    """Return the key under which providers of one profile and configuration share."""
    return str(Path(home).expanduser().resolve()), digest(cfg)


class ProcessWriter:
    """Own one destination's lease and services for the providers attached to it."""

    def __init__(self, key):
        """Start in INITIALIZING until the opening provider publishes the writer."""
        self.key = key
        self.state = "INITIALIZING"
        self.lease = self.resources = None
        self.embedder = self.ledger = self.store = self.runtime = None
        self._attached = {}

    def own(self, lease, resources):
        """Take the lease and the cleanup stack that the opener opens services into."""
        self.lease, self.resources = lease, resources

    def bind(self, embedder, ledger, store, runtime):
        """Record the opened services that attaching providers use."""
        self.embedder, self.ledger, self.store, self.runtime = embedder, ledger, store, runtime

    def stop_requested(self):
        """Answer for the provider running the work, or for the writer's final close."""
        check = _STOP_CHECK.get()
        return check() if check is not None else self.state == "STOPPING"

    def publish(self):
        """Admit waiting providers once the opener is ready."""
        with _condition:
            if self.state == "INITIALIZING":
                self.state = "READY"
                _condition.notify_all()

    def release(self, provider):
        """Detach a provider; the last one closes the services, then the lease."""
        with _condition:
            self._attached.pop(provider, None)
            remaining = list(self._attached.values())
            if not remaining:
                self.state = "STOPPING"
        if remaining:
            # A drain deadline may have deferred the detached provider's work.
            for recover in remaining:
                if recover():
                    break
            return
        try:
            self._close()
        except BaseException:
            # Keep the lease; the provider retains this callback and retries it.
            with _condition:
                self.state = "FAILED"
                _condition.notify_all()
            raise
        with _condition:
            if _writers.get(self.key) is self:
                del _writers[self.key]
            _condition.notify_all()

    def _close(self):
        """Close the services under the Runtime lock, then release the lease."""
        if self.resources is not None:
            if self.runtime is None:
                self.resources.close()
            else:
                with self.runtime.lock:
                    self.resources.close()
        if self.lease is not None:
            self.lease.close()


def attach(key, provider, recover):
    """Attach a provider to the writer for ``key`` and report whether it must open it."""
    deadline = time.monotonic() + ATTACH_TIMEOUT_SECONDS
    with _condition:
        while True:
            writer = _writers.get(key)
            if writer is None:
                writer = _writers[key] = ProcessWriter(key)
                writer._attached[provider] = recover
                return writer, True
            if writer.state == "READY":
                writer._attached[provider] = recover
                return writer, False
            if writer.state == "FAILED":
                raise WriterBusyError("A failed writer still owns this profile destination")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WriterBusyError("Another provider is opening or closing this writer")
            _condition.wait(remaining)
