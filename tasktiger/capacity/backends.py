"""Backend registry for the cross-Redis capacity pool.

A backend is one independent Redis instance (with its own TaskTiger workers)
that stores and executes the inspection tasks. The coordinator only keeps
metadata about backends; the actual task data never leaves the backend Redis.
"""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, List, Optional, Set, cast

import redis as redis_lib

if TYPE_CHECKING:
    from .pool import CapacityPool


@dataclass(frozen=True)
class Backend:
    """Description of one TaskTiger backend Redis."""

    id: str
    url: str
    queue: str
    status: str
    updated_at: float

    @property
    def active(self) -> bool:
        return self.status == "active"


class BackendRegistry:
    """Manages the backends that accept new registrations."""

    def __init__(self, pool: "CapacityPool") -> None:
        self.pool = pool

    def register(
        self,
        backend_id: str,
        url: str,
        queue: str,
        *,
        activate: bool = True,
    ) -> Backend:
        """
        Add (or re-add) a backend. Re-registering an existing backend updates
        its URL/queue and marks it active again, so operators can rotate the
        Redis behind a backend id without downtime for the other backends.
        """
        now = self.pool.now()
        self.pool.scripts["register_backend"](
            keys=[self.pool.key("backends"), self.pool.key("backend", backend_id)],
            args=[
                backend_id,
                url,
                queue,
                "active" if activate else "draining",
                self.pool._now_str(),
            ],
        )
        return Backend(
            backend_id,
            url,
            queue,
            "active" if activate else "draining",
            now,
        )

    def set_status(self, backend_id: str, status: str) -> None:
        """Mark a backend active/draining/removed-at-source."""
        if status not in ("active", "draining", "gone"):
            raise ValueError(f"invalid backend status: {status}")
        result = self.pool.scripts["set_backend_status"](
            keys=[self.pool.key("backend", backend_id)],
            args=[status, self.pool._now_str()],
        )
        if not result:
            from .exceptions import BackendNotFound

            raise BackendNotFound(f"backend {backend_id!r} is not registered")
    def deactivate(self, backend_id: str) -> None:
        """
        Stop sending *new* registrations to this backend. Already accepted
        materials keep executing there unchanged.
        """
        self.set_status(backend_id, "draining")

    def activate(self, backend_id: str) -> None:
        """Resume sending new registrations to this backend."""
        self.set_status(backend_id, "active")

    def remove(self, backend_id: str) -> None:
        """
        Remove a backend from rotation entirely.

        The metadata is retained with a ``gone`` status so the reconciler can
        reclaim every slot that pointed at the backend (immediately for
        finished tasks, after the grace period for unfinished ones). Slots are
        therefore never lost permanently and the quota is fully restored.
        """
        from .exceptions import BackendNotFound

        if self.get(backend_id) is None:
            raise BackendNotFound(f"backend {backend_id!r} is not registered")
        self.set_status(backend_id, "gone")

    def list(self) -> List[Backend]:
        """Return all registered backends."""
        ids = cast(
            Set[str], self.pool.coordinator.smembers(self.pool.key("backends"))
        )
        if not ids:
            return []
        sorted_ids = sorted(ids)
        pipe = self.pool.coordinator.pipeline()
        for backend_id in sorted_ids:
            pipe.hgetall(self.pool.key("backend", backend_id))
        rows = pipe.execute()
        backends: List[Backend] = []
        for backend_id, data in zip(sorted_ids, rows):
            data = cast(Dict[str, str], data)
            if not data:
                # Metadata vanished while we were listing; ignore.
                continue
            backends.append(
                Backend(
                    id=backend_id,
                    url=data["url"],
                    queue=data["queue"],
                    status=data.get("status", "active"),
                    updated_at=float(data.get("updated_at", 0) or 0),
                )
            )
        return backends

    def active(self) -> List[Backend]:
        """Return backends that may accept new registrations."""
        return [backend for backend in self.list() if backend.active]

    def get(self, backend_id: str) -> Optional[Backend]:
        data = cast(
            Dict[str, str],
            self.pool.coordinator.hgetall(self.pool.key("backend", backend_id)),
        )
        if not data:
            return None
        return Backend(
            id=backend_id,
            url=data["url"],
            queue=data["queue"],
            status=data.get("status", "active"),
            updated_at=float(data.get("updated_at", 0) or 0),
        )

    def connect(self, backend: Backend) -> redis_lib.Redis:
        """Open a decode_responses Redis connection to the given backend."""
        return redis_lib.Redis.from_url(backend.url, decode_responses=True)
