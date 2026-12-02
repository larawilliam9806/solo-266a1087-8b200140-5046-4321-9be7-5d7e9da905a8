"""In-memory fake cloud disk backend used by the drill.

The real system under drill is a Kubernetes provisioning path that calls a
cloud disk API. Here every create/delete call is modelled as an asynchronous
*operation* that starts in ``pending`` and is resolved either:

* explicitly through the ``/control/.../resolve`` endpoints (the main demo
  mechanism — the caller decides created/failed/deleted), or
* automatically by the current :class:`CloudPolicy` (useful for a one-shot
  compose smoke run).

The cloud is deliberately honest about uncertainty: a create operation that
has not been resolved may still produce a volume *later* (the "late-built
old attempt" scenario). Nothing in the provisioning layer may assume a timed
out create never succeeded.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

from .schemas import PolicyUpdate


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


@dataclass
class CreateOperation:
    id: str
    zone: str
    size_gib: int
    created_at: float
    status: str = "pending"  # pending | created | failed
    volume_id: Optional[str] = None
    error: Optional[str] = None
    resolved_at: Optional[float] = None
    event: asyncio.Event = field(default_factory=asyncio.Event)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": "create",
            "zone": self.zone,
            "size_gib": self.size_gib,
            "status": self.status,
            "volume_id": self.volume_id,
            "error": self.error,
            "created_at": self.created_at,
            "resolved_at": self.resolved_at,
        }


@dataclass
class DeleteOperation:
    id: str
    volume_id: str
    zone: str
    created_at: float
    status: str = "pending"  # pending | deleted | failed
    error: Optional[str] = None
    resolved_at: Optional[float] = None
    event: asyncio.Event = field(default_factory=asyncio.Event)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": "delete",
            "volume_id": self.volume_id,
            "zone": self.zone,
            "status": self.status,
            "error": self.error,
            "created_at": self.created_at,
            "resolved_at": self.resolved_at,
        }


@dataclass
class ExpandOperation:
    """First expansion receipt: cloud disk ExpandVolume (size only grows)."""

    id: str
    volume_id: str
    zone: str
    source_gib: int
    target_gib: int
    created_at: float
    expansion_id: Optional[str] = None
    status: str = "pending"  # pending | succeeded | failed
    error: Optional[str] = None
    resolved_at: Optional[float] = None
    event: asyncio.Event = field(default_factory=asyncio.Event)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": "cloud_expand",
            "expansion_id": self.expansion_id,
            "volume_id": self.volume_id,
            "zone": self.zone,
            "source_gib": self.source_gib,
            "target_gib": self.target_gib,
            "status": self.status,
            "error": self.error,
            "created_at": self.created_at,
            "resolved_at": self.resolved_at,
        }


@dataclass
class FsExpandOperation:
    """Second expansion receipt: in-Pod filesystem grow (resize2fs/xfs_growfs)."""

    id: str
    volume_id: str
    target_gib: int
    created_at: float
    expansion_id: Optional[str] = None
    status: str = "pending"  # pending | succeeded | failed
    error: Optional[str] = None
    resolved_at: Optional[float] = None
    event: asyncio.Event = field(default_factory=asyncio.Event)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": "fs_expand",
            "expansion_id": self.expansion_id,
            "volume_id": self.volume_id,
            "target_gib": self.target_gib,
            "status": self.status,
            "error": self.error,
            "created_at": self.created_at,
            "resolved_at": self.resolved_at,
        }


@dataclass
class Volume:
    id: str
    zone: str
    size_gib: int
    create_op_id: str
    created_at: float
    # available = cloud volume exists and is not being deleted
    # deleting  = a delete operation is in flight
    # deleted   = delete confirmed (record retained for audit)
    state: str = "available"
    delete_op_id: Optional[str] = None
    deleted_at: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "volume_id": self.id,
            "zone": self.zone,
            "size_gib": self.size_gib,
            "state": self.state,
            "create_op_id": self.create_op_id,
            "delete_op_id": self.delete_op_id,
            "created_at": self.created_at,
            "deleted_at": self.deleted_at,
        }


class CloudConflict(RuntimeError):
    """An operation/volume cannot be transitioned as requested."""


class SimCloud:
    """Thread/loop-local in-memory cloud. All mutations are synchronous; the
    only awaited points are the per-operation ``asyncio.Event`` waits."""

    def __init__(self, policy: PolicyUpdate | None = None) -> None:
        self.policy = policy or PolicyUpdate()
        self.create_ops: dict[str, CreateOperation] = {}
        self.delete_ops: dict[str, DeleteOperation] = {}
        self.expand_ops: dict[str, ExpandOperation] = {}
        self.fs_expand_ops: dict[str, FsExpandOperation] = {}
        self.volumes: dict[str, Volume] = {}
        self._auto_tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------ policy
    def update_policy(self, policy: PolicyUpdate) -> PolicyUpdate:
        self.policy = policy
        return self.policy

    def policy_dict(self) -> dict:
        return self.policy.model_dump()

    def _spawn_auto(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._auto_tasks.add(task)
        task.add_done_callback(self._auto_tasks.discard)

    # ------------------------------------------------------------- create path
    def start_create(self, zone: str, size_gib: int) -> CreateOperation:
        op = CreateOperation(
            id=_new_id("cop"), zone=zone, size_gib=size_gib, created_at=time.time()
        )
        self.create_ops[op.id] = op
        self._schedule_auto_create(op)
        return op

    def _schedule_auto_create(self, op: CreateOperation) -> None:
        policy = self.policy
        if policy.create_mode == "manual":
            return

        async def _auto_resolve() -> None:
            try:
                await asyncio.sleep(policy.create_delay_seconds)
                if op.status != "pending":
                    return
                if policy.create_mode == "success":
                    self.resolve_create(op.id, "created")
                else:
                    self.resolve_create(
                        op.id, "failed", error="simulated create failure (auto policy)"
                    )
            except asyncio.CancelledError:
                raise

        self._spawn_auto(_auto_resolve())

    def resolve_create(
        self, op_id: str, outcome: str, error: str | None = None
    ) -> CreateOperation:
        op = self.create_ops.get(op_id)
        if op is None:
            raise KeyError(op_id)
        if op.status != "pending":
            raise CloudConflict(
                f"create operation {op_id} already resolved as {op.status}"
            )
        op.resolved_at = time.time()
        if outcome == "created":
            volume = Volume(
                id=_new_id("vol"),
                zone=op.zone,
                size_gib=op.size_gib,
                create_op_id=op.id,
                created_at=time.time(),
            )
            self.volumes[volume.id] = volume
            op.status = "created"
            op.volume_id = volume.id
        elif outcome == "failed":
            op.status = "failed"
            op.error = error or "simulated create failure"
        else:  # pragma: no cover - guarded by schema Literal
            raise ValueError(f"unknown create outcome {outcome!r}")
        op.event.set()
        return op

    # ------------------------------------------------------------- delete path
    def start_delete(self, volume: Volume) -> DeleteOperation:
        if volume.state == "deleted":
            raise CloudConflict(f"volume {volume.id} is already deleted")
        dop = DeleteOperation(
            id=_new_id("dop"),
            volume_id=volume.id,
            zone=volume.zone,
            created_at=time.time(),
        )
        self.delete_ops[dop.id] = dop
        volume.state = "deleting"
        volume.delete_op_id = dop.id
        self._schedule_auto_delete(dop, volume)
        return dop

    def _schedule_auto_delete(self, dop: DeleteOperation, volume: Volume) -> None:
        policy = self.policy
        if policy.delete_mode == "manual":
            return

        async def _auto_resolve() -> None:
            try:
                await asyncio.sleep(policy.delete_delay_seconds)
                if dop.status != "pending":
                    return
                if policy.delete_mode == "success":
                    self.resolve_delete(dop.id, "deleted")
                else:
                    self.resolve_delete(
                        dop.id, "failed", error="simulated delete failure (auto policy)"
                    )
            except asyncio.CancelledError:
                raise

        self._spawn_auto(_auto_resolve())

    def resolve_delete(
        self, op_id: str, outcome: str, error: str | None = None
    ) -> DeleteOperation:
        dop = self.delete_ops.get(op_id)
        if dop is None:
            raise KeyError(op_id)
        if dop.status != "pending":
            raise CloudConflict(
                f"delete operation {op_id} already resolved as {dop.status}"
            )
        dop.resolved_at = time.time()
        volume = self.volumes.get(dop.volume_id)
        if outcome == "deleted":
            dop.status = "deleted"
            if volume is not None:
                volume.state = "deleted"
                volume.deleted_at = dop.resolved_at
        elif outcome == "failed":
            dop.status = "failed"
            dop.error = error or "simulated delete failure"
            # Cloud still owns the volume; the caller may retry DeleteVolume.
            if volume is not None and volume.state == "deleting":
                volume.state = "available"
        else:  # pragma: no cover - guarded by schema Literal
            raise ValueError(f"unknown delete outcome {outcome!r}")
        dop.event.set()
        return dop

    # ----------------------------------------------------------- expand path
    def start_expand(
        self, volume: Volume, target_gib: int, expansion_id: str | None = None
    ) -> ExpandOperation:
        """Start a cloud-disk resize. The volume's confirmed size only moves
        when the operation is resolved ``succeeded``."""
        if volume.state == "deleted":
            raise CloudConflict(f"volume {volume.id} is already deleted")
        if target_gib <= volume.size_gib:
            raise ValueError(
                f"expand target {target_gib} GiB must exceed confirmed cloud size "
                f"{volume.size_gib} GiB of volume {volume.id}"
            )
        op = ExpandOperation(
            id=_new_id("cex"),
            volume_id=volume.id,
            zone=volume.zone,
            source_gib=volume.size_gib,
            target_gib=target_gib,
            created_at=time.time(),
            expansion_id=expansion_id,
        )
        self.expand_ops[op.id] = op
        self._schedule_auto_expand(op)
        return op

    def _schedule_auto_expand(self, op: ExpandOperation) -> None:
        policy = self.policy
        if policy.expand_mode == "manual":
            return

        async def _auto_resolve() -> None:
            try:
                await asyncio.sleep(policy.expand_delay_seconds)
                if op.status != "pending":
                    return
                if policy.expand_mode == "success":
                    self.resolve_expand(op.id, "succeeded")
                else:
                    self.resolve_expand(
                        op.id, "failed",
                        error="simulated cloud expand failure (auto policy)",
                    )
            except asyncio.CancelledError:
                raise

        self._spawn_auto(_auto_resolve())

    def resolve_expand(
        self, op_id: str, outcome: str, error: str | None = None
    ) -> ExpandOperation:
        op = self.expand_ops.get(op_id)
        if op is None:
            raise KeyError(op_id)
        if op.status != "pending":
            raise CloudConflict(
                f"expand operation {op_id} already resolved as {op.status}"
            )
        op.resolved_at = time.time()
        volume = self.volumes.get(op.volume_id)
        if outcome == "succeeded":
            op.status = "succeeded"
            # The cloud disk now reports the larger confirmed capacity.
            if volume is not None:
                volume.size_gib = op.target_gib
        elif outcome == "failed":
            op.status = "failed"
            op.error = error or "simulated cloud expand failure"
            # Confirmed cloud capacity stays at source_gib; the caller refunds
            # the delta reservation.
        else:  # pragma: no cover - guarded by schema Literal
            raise ValueError(f"unknown expand outcome {outcome!r}")
        op.event.set()
        return op

    def start_fs_expand(
        self, volume: Volume, target_gib: int, expansion_id: str | None = None
    ) -> FsExpandOperation:
        """Start the in-Pod filesystem grow (second receipt of an expansion)."""
        op = FsExpandOperation(
            id=_new_id("fex"),
            volume_id=volume.id,
            target_gib=target_gib,
            created_at=time.time(),
            expansion_id=expansion_id,
        )
        self.fs_expand_ops[op.id] = op
        self._schedule_auto_fs_expand(op)
        return op

    def _schedule_auto_fs_expand(self, op: FsExpandOperation) -> None:
        policy = self.policy
        if policy.fs_expand_mode == "manual":
            return

        async def _auto_resolve() -> None:
            try:
                await asyncio.sleep(policy.fs_expand_delay_seconds)
                if op.status != "pending":
                    return
                if policy.fs_expand_mode == "success":
                    self.resolve_fs_expand(op.id, "succeeded")
                else:
                    self.resolve_fs_expand(
                        op.id, "failed",
                        error="simulated filesystem expand failure (auto policy)",
                    )
            except asyncio.CancelledError:
                raise

        self._spawn_auto(_auto_resolve())

    def resolve_fs_expand(
        self, op_id: str, outcome: str, error: str | None = None
    ) -> FsExpandOperation:
        op = self.fs_expand_ops.get(op_id)
        if op is None:
            raise KeyError(op_id)
        if op.status != "pending":
            raise CloudConflict(
                f"filesystem expand operation {op_id} already resolved as {op.status}"
            )
        op.resolved_at = time.time()
        if outcome == "succeeded":
            op.status = "succeeded"
        elif outcome == "failed":
            op.status = "failed"
            op.error = error or "simulated filesystem expand failure"
        else:  # pragma: no cover - guarded by schema Literal
            raise ValueError(f"unknown fs expand outcome {outcome!r}")
        op.event.set()
        return op

    # ------------------------------------------------------------------- reset
    async def areset(self) -> None:
        tasks = list(self._auto_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._auto_tasks.clear()
        self.create_ops.clear()
        self.delete_ops.clear()
        self.expand_ops.clear()
        self.fs_expand_ops.clear()
        self.volumes.clear()
