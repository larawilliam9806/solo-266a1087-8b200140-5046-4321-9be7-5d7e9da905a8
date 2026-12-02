"""In-memory drill state, per-zone capacity ledger and background-task registry.

Capacity invariant (enforced under a single asyncio lock):

    zone.held_gib == sum(size_gib of every attempt with capacity_held=True)
                  + sum(reserved_gib of every Expansion with
                        reservation_active=True)

An attempt reserves capacity the moment its create call is issued — while the
create result is still pending, while a late volume is being deleted, and
while a bound volume exists. Capacity is released exactly once, and only when

  * the create operation is confirmed failed (nothing was built), or
  * a late-built / deleted volume's delete operation is confirmed deleted.

A successful bind never moves the ledger: the same reservation becomes the
occupancy of the bound PVC/volume.

In-place expansion of a bound PVC adds a second kind of reservation: at
acceptance the delta ``target_gib - confirmed_cloud_size_gib`` is reserved in
the bound volume's AZ. A cloud-expand failure refunds that exact reservation;
a confirmed cloud expansion keeps it (the delta is now real cloud occupancy)
and it is released together with the bound attempt when the volume deletion is
confirmed. Filesystem growth never changes the ledger.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

from .config import Settings
from .schemas import DrillCreate
from .simcloud import SimCloud


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


class DrillNotFound(KeyError):
    """Raised when a drill id does not exist."""


class CapacityError(RuntimeError):
    """No runnable zone can admit a request right now."""

    def __init__(self, message: str, zone_free: dict[str, int] | None = None):
        super().__init__(message)
        self.zone_free = zone_free or {}


class DrillStateConflict(RuntimeError):
    """A transition is not legal for the drill's current state."""


class ExpansionInProgress(DrillStateConflict):
    """A bound volume has an expansion step still awaiting a cloud/fs receipt,
    so deleting the volume (or starting another cloud expansion) is rejected."""

    def __init__(self, message: str, pending: list[dict] | None = None):
        super().__init__(message)
        self.pending = pending or []


@dataclass
class ZoneLedger:
    name: str
    capacity_gib: int
    held_gib: int = 0


@dataclass
class Expansion:
    """One in-place expansion request on a bound PVC/volume.

    Two sequential receipts drive it:

    ``cloud_expanding``  -> cloud ExpandVolume op pending
        ``cloud_failed``  -> the delta reservation is refunded (terminal)
        ``fs_expanding``  -> cloud confirmed at ``target_gib``; filesystem
                             grow op pending (its own receipt may be retried)
            ``completed``  -> filesystem confirmed at this request's target
            ``fs_failed``  -> cloud capacity + reservation kept; the FS step
                              can be retried with a fresh fex op

    A newer expansion may be accepted while this record is ``fs_expanding``
    (the cloud step is already confirmed); per volume only the cloud step is
    serialised — at most one ``cloud_expanding`` record per volume.
    """

    id: str
    drill_id: str
    volume_id: str
    zone: str
    seq: int
    target_gib: int
    base_cloud_gib: int
    reserved_gib: int
    state: str = "cloud_expanding"
    cloud_op_id: Optional[str] = None
    fs_op_id: Optional[str] = None
    fs_attempts: list[str] = field(default_factory=list)
    fs_failures: int = 0
    reservation_active: bool = True
    last_error: Optional[str] = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def touch(self) -> None:
        self.updated_at = time.time()

    def to_dict(self) -> dict:
        return {
            "expansion_id": self.id,
            "drill_id": self.drill_id,
            "volume_id": self.volume_id,
            "zone": self.zone,
            "seq": self.seq,
            "target_gib": self.target_gib,
            "base_cloud_gib": self.base_cloud_gib,
            "reserved_gib": self.reserved_gib,
            "state": self.state,
            "cloud_op_id": self.cloud_op_id,
            "fs_op_id": self.fs_op_id,
            "fs_attempts": list(self.fs_attempts),
            "fs_failures": self.fs_failures,
            "reservation_active": self.reservation_active,
            "last_error": self.last_error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass
class Attempt:
    id: str
    drill_id: str
    zone: str
    size_gib: int
    seq: int
    reason: str
    state: str = "creating"
    create_op_id: Optional[str] = None
    volume_id: Optional[str] = None
    delete_op_ids: list[str] = field(default_factory=list)
    delete_failures: int = 0
    capacity_held: bool = True
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def touch(self) -> None:
        self.updated_at = time.time()

    def to_dict(self) -> dict:
        return {
            "attempt_id": self.id,
            "seq": self.seq,
            "zone": self.zone,
            "size_gib": self.size_gib,
            "reason": self.reason,
            "state": self.state,
            "create_op_id": self.create_op_id,
            "volume_id": self.volume_id,
            "delete_op_ids": list(self.delete_op_ids),
            "delete_failures": self.delete_failures,
            "capacity_held": self.capacity_held,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass
class Drill:
    id: str
    name: str
    pod: str
    pvc: str
    zones: list[str]
    size_gib: int
    create_timeout_seconds: float
    status: str = "provisioning"
    current_attempt_id: Optional[str] = None
    bound_attempt_id: Optional[str] = None
    bound_volume_id: Optional[str] = None
    bound_zone: Optional[str] = None
    # Confirmed capacities reported in drill detail. ``cloud_capacity_gib``
    # moves only when a cloud expand receipt succeeds;
    # ``pod_available_capacity_gib`` is the in-Pod filesystem size and is
    # updated monotonically (max) by filesystem expand receipts so a stale
    # older receipt can never make the available capacity regress.
    cloud_capacity_gib: Optional[int] = None
    pod_available_capacity_gib: Optional[int] = None
    failure_reason: Optional[str] = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    attempts: list[Attempt] = field(default_factory=list)
    expansions: list[Expansion] = field(default_factory=list)
    history: list[dict] = field(default_factory=list)

    def touch(self) -> None:
        self.updated_at = time.time()

    def attempt_by_id(self, attempt_id: str) -> Attempt:
        for attempt in self.attempts:
            if attempt.id == attempt_id:
                return attempt
        raise DrillNotFound(f"attempt {attempt_id} not found on drill {self.id}")

    def expansion_by_id(self, expansion_id: str) -> Expansion:
        for expansion in self.expansions:
            if expansion.id == expansion_id:
                return expansion
        raise DrillNotFound(f"expansion {expansion_id} not found on drill {self.id}")

    def latest_attempt(self) -> Attempt:
        return self.attempts[-1]

    def log(self, event: str, detail: dict | None = None) -> None:
        self.history.append(
            {"ts": time.time(), "event": event, "detail": detail or {}}
        )
        self.touch()

    def to_dict(self) -> dict:
        return {
            "drill_id": self.id,
            "name": self.name,
            "pod": self.pod,
            "pvc": self.pvc,
            "zones": list(self.zones),
            "size_gib": self.size_gib,
            "create_timeout_seconds": self.create_timeout_seconds,
            "status": self.status,
            "current_attempt_id": self.current_attempt_id,
            "bound_attempt_id": self.bound_attempt_id,
            "bound_volume_id": self.bound_volume_id,
            "bound_zone": self.bound_zone,
            "cloud_capacity_gib": self.cloud_capacity_gib,
            "pod_available_capacity_gib": self.pod_available_capacity_gib,
            "failure_reason": self.failure_reason,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "attempts": [a.to_dict() for a in self.attempts],
            "expansions": [e.to_dict() for e in self.expansions],
            "history": list(self.history),
        }


class Store:
    def __init__(self, settings: Settings, cloud: SimCloud) -> None:
        self.settings = settings
        self.cloud = cloud
        self.zones: dict[str, ZoneLedger] = {
            name: ZoneLedger(name=name, capacity_gib=cap)
            for name, cap in settings.zone_capacities.items()
        }
        self.drills: dict[str, Drill] = {}
        self.lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()
        self._name_counter = 0

    # ------------------------------------------------------------- task registry
    def spawn(self, coro) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def cancel_background_tasks(self) -> None:
        tasks = [t for t in list(self._tasks) if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()

    # ----------------------------------------------------------------- queries
    def get_drill(self, drill_id: str) -> Drill:
        drill = self.drills.get(drill_id)
        if drill is None:
            raise DrillNotFound(drill_id)
        return drill

    def list_drills(self) -> list[Drill]:
        return sorted(self.drills.values(), key=lambda d: d.created_at)

    def zone_snapshot(self) -> list[dict]:
        rows = []
        for name, zone in self.zones.items():
            occupancy: list[dict] = []
            for drill in self.drills.values():
                for attempt in drill.attempts:
                    if attempt.zone == name and attempt.capacity_held:
                        occupancy.append(
                            {
                                "kind": "attempt",
                                "drill_id": drill.id,
                                "drill_name": drill.name,
                                "attempt_id": attempt.id,
                                "size_gib": attempt.size_gib,
                                "attempt_state": attempt.state,
                            }
                        )
                for expansion in drill.expansions:
                    if expansion.zone == name and expansion.reservation_active:
                        occupancy.append(
                            {
                                "kind": "expansion_reservation",
                                "drill_id": drill.id,
                                "drill_name": drill.name,
                                "expansion_id": expansion.id,
                                "volume_id": expansion.volume_id,
                                "size_gib": expansion.reserved_gib,
                                "expansion_state": expansion.state,
                                "target_gib": expansion.target_gib,
                            }
                        )
            rows.append(
                {
                    "zone": name,
                    "capacity_gib": zone.capacity_gib,
                    "held_gib": zone.held_gib,
                    "free_gib": zone.capacity_gib - zone.held_gib,
                    "occupancy": occupancy,
                }
            )
        return rows

    def ledger_totals(self) -> dict[str, int]:
        return {name: z.held_gib for name, z in self.zones.items()}

    def get_expansion(self, expansion_id: str) -> Expansion:
        for drill in self.drills.values():
            for expansion in drill.expansions:
                if expansion.id == expansion_id:
                    return expansion
        raise DrillNotFound(f"expansion {expansion_id} does not exist")

    # ------------------------------------------------------------- selection
    def _select_zone_locked(
        self, zones: list[str], size_gib: int, excluded: set[str]
    ) -> Optional[str]:
        for name in zones:
            if name in excluded:
                continue
            zone = self.zones.get(name)
            if zone is None:
                continue
            if zone.held_gib + size_gib <= zone.capacity_gib:
                return name
        return None

    def _free_map_locked(self) -> dict[str, int]:
        return {name: z.capacity_gib - z.held_gib for name, z in self.zones.items()}

    # ----------------------------------------------------------------- create
    async def create_drill(self, payload: DrillCreate) -> Drill:
        async with self.lock:
            unknown = [z for z in payload.zones if z not in self.zones]
            if unknown:
                raise ValueError(f"unknown zone(s): {unknown}")
            if len(set(payload.zones)) != len(payload.zones):
                raise ValueError("zones must not contain duplicates")
            size = payload.size_gib
            candidate = self._select_zone_locked(payload.zones, size, excluded=set())
            if candidate is None:
                raise CapacityError(
                    "no runnable zone has enough free capacity for this PVC",
                    zone_free=self._free_map_locked(),
                )

            self._name_counter += 1
            if payload.name:
                name = payload.name
            else:
                name = f"statefulpod-{self._name_counter:03d}-{uuid.uuid4().hex[:6]}"
            drill = Drill(
                id=_new_id("drill"),
                name=name,
                pod=f"statefulset/{name}",
                pvc=f"pvc/{name}",
                zones=list(payload.zones),
                size_gib=size,
                create_timeout_seconds=(
                    payload.create_timeout_seconds
                    or self.settings.create_timeout_seconds
                ),
                cloud_capacity_gib=size,
                pod_available_capacity_gib=size,
            )
            self.drills[drill.id] = drill
            attempt = self._reserve_attempt_locked(drill, candidate, reason="initial")
            drill.log(
                "submitted",
                {
                    "zones": drill.zones,
                    "size_gib": size,
                    "selected_zone": candidate,
                    "attempt_id": attempt.id,
                    "create_op_id": attempt.create_op_id,
                    "create_timeout_seconds": drill.create_timeout_seconds,
                },
            )
            return drill

    def _reserve_attempt_locked(
        self, drill: Drill, zone_name: str, reason: str
    ) -> Attempt:
        zone = self.zones[zone_name]
        if zone.held_gib + drill.size_gib > zone.capacity_gib:
            # Defensive: callers must have selected via _select_zone_locked.
            raise CapacityError(
                f"zone {zone_name} over capacity", zone_free=self._free_map_locked()
            )
        zone.held_gib += drill.size_gib
        attempt = Attempt(
            id=_new_id("att"),
            drill_id=drill.id,
            zone=zone_name,
            size_gib=drill.size_gib,
            seq=len(drill.attempts) + 1,
            reason=reason,
            create_op_id=None,
        )
        op = self.cloud.start_create(zone_name, drill.size_gib)
        attempt.create_op_id = op.id
        drill.attempts.append(attempt)
        drill.current_attempt_id = attempt.id
        drill.status = "provisioning"
        drill.failure_reason = None
        attempt.touch()
        return attempt

    async def start_failover(
        self, drill_id: str, reason: str
    ) -> Optional[Attempt]:
        """Reserve a new attempt in the next not-yet-tried runnable zone that
        currently has room. Returns None when no such zone exists."""
        async with self.lock:
            drill = self.drills.get(drill_id)
            if drill is None:
                raise DrillNotFound(drill_id)
            tried = {a.zone for a in drill.attempts}
            candidate = self._select_zone_locked(
                drill.zones, drill.size_gib, excluded=tried
            )
            if candidate is None:
                return None
            attempt = self._reserve_attempt_locked(drill, candidate, reason=reason)
            drill.log(
                "failover_started",
                {
                    "reason": reason,
                    "zone": candidate,
                    "attempt_id": attempt.id,
                    "create_op_id": attempt.create_op_id,
                    "tried_zones": sorted(tried),
                    "zone_held_gib": self.zones[candidate].held_gib,
                },
            )
            return attempt

    # ------------------------------------------------------------- transitions
    async def mark_timeout(self, drill_id: str, attempt_id: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            attempt.state = "timed_out"
            attempt.touch()
            drill.log(
                "create_wait_timeout",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "create_op_id": attempt.create_op_id,
                    "timeout_seconds": drill.create_timeout_seconds,
                    "note": "cloud result unknown; capacity stays held pending outcome",
                },
            )

    async def confirm_create_failed(
        self, drill_id: str, attempt_id: str, error: str | None
    ) -> None:
        """A create operation resolved as failed: no volume will exist."""
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            if attempt.state in ("create_failed", "cleaned"):
                return
            attempt.state = "create_failed"
            attempt.touch()
            self._release_capacity_locked(
                drill, attempt, "create_failed_capacity_released",
                {"error": error},
            )
            drill.log(
                "create_confirmed_failed",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "error": error,
                },
            )

    async def bind(
        self, drill_id: str, attempt_id: str, volume_id: str
    ) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            attempt.state = "bound"
            attempt.volume_id = volume_id
            attempt.touch()
            volume = self.cloud.volumes.get(volume_id)
            confirmed_size = volume.size_gib if volume is not None else attempt.size_gib
            drill.status = "bound"
            drill.current_attempt_id = None
            drill.bound_attempt_id = attempt.id
            drill.bound_volume_id = volume_id
            drill.bound_zone = attempt.zone
            # The freshly built cloud disk and the initial filesystem both
            # report the requested PVC size.
            drill.cloud_capacity_gib = confirmed_size
            drill.pod_available_capacity_gib = confirmed_size
            drill.failure_reason = None
            drill.log(
                "bound",
                {
                    "attempt_id": attempt.id,
                    "zone": attempt.zone,
                    "volume_id": volume_id,
                    "cloud_capacity_gib": confirmed_size,
                    "pod_available_capacity_gib": confirmed_size,
                    "pod": drill.pod,
                    "pvc": drill.pvc,
                },
            )

    async def mark_late_created(
        self, drill_id: str, attempt_id: str, volume_id: str
    ) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            attempt.state = "late_created"
            attempt.volume_id = volume_id
            attempt.touch()
            drill.log(
                "late_volume_detected",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "volume_id": volume_id,
                    "note": "superseded attempt built after timeout; scheduling deletion",
                },
            )

    async def record_delete_started(
        self, drill_id: str, attempt_id: str, delete_op_id: str
    ) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            if delete_op_id not in attempt.delete_op_ids:
                attempt.delete_op_ids.append(delete_op_id)
            attempt.state = "deleting"
            attempt.touch()
            drill.log(
                "delete_started",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "volume_id": attempt.volume_id,
                    "delete_op_id": delete_op_id,
                    "delete_attempt": len(attempt.delete_op_ids),
                },
            )

    async def record_delete_failure(
        self, drill_id: str, attempt_id: str, error: str | None
    ) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            attempt.delete_failures += 1
            attempt.touch()
            drill.log(
                "delete_failed_retry_scheduled",
                {
                    "attempt_id": attempt_id,
                    "volume_id": attempt.volume_id,
                    "error": error,
                    "delete_failures": attempt.delete_failures,
                    "note": "capacity remains held until deletion is confirmed",
                },
            )

    async def confirm_attempt_cleaned(self, drill_id: str, attempt_id: str) -> None:
        """Terminal cleanup for a superseded/late attempt: delete confirmed."""
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            if attempt.state == "cleaned":
                return
            attempt.state = "cleaned"
            attempt.touch()
            self._release_capacity_locked(
                drill,
                attempt,
                "late_volume_deleted_capacity_released",
                {"volume_id": attempt.volume_id},
            )
            drill.log(
                "old_attempt_cleaned",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "volume_id": attempt.volume_id,
                },
            )

    async def mark_waiting_capacity(self, drill_id: str, reason: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            drill.status = "waiting_capacity"
            drill.touch()
            drill.log("waiting_for_capacity", {"reason": reason})

    async def mark_provisioning(self, drill_id: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status == "waiting_capacity":
                drill.status = "provisioning"
                drill.touch()
                drill.log("capacity_available_resuming", {})

    async def mark_failed(self, drill_id: str, reason: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status in ("bound", "deleted"):
                return
            drill.status = "failed"
            drill.current_attempt_id = None
            drill.failure_reason = reason
            drill.touch()
            drill.log("drill_failed", {"reason": reason})

    async def begin_drill_deletion(
        self, drill_id: str
    ) -> tuple[Drill, Attempt | None, object | None, bool]:
        """Start deleting the volume bound to a BOUND drill.

        Returns ``(drill, attempt, delete_op, created_new_op)``. A repeated
        DELETE while deletion is already in flight returns the existing op
        with ``created_new_op=False``.
        """
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status == "deleted":
                return drill, None, None, False
            if drill.status == "deleting":
                bound = drill.attempt_by_id(drill.bound_attempt_id)  # type: ignore[arg-type]
                dop_id = bound.delete_op_ids[-1] if bound.delete_op_ids else None
                dop = self.cloud.delete_ops.get(dop_id) if dop_id else None
                return drill, bound, dop, False
            if drill.status != "bound":
                raise DrillStateConflict(
                    f"drill {drill_id} is {drill.status}; only bound drills can be deleted"
                )
            pending = self._pending_expansion_receipts_locked(drill)
            if pending:
                steps = ", ".join(
                    f"{item['step']} {item['op_id']}" for item in pending
                )
                raise ExpansionInProgress(
                    f"drill {drill_id} has an expansion step awaiting a receipt "
                    f"({steps}); resolve or retry it before deleting the volume",
                    pending=pending,
                )
            attempt = drill.attempt_by_id(drill.bound_attempt_id)  # type: ignore[arg-type]
            volume = self.cloud.volumes.get(attempt.volume_id or "")
            if volume is None:
                raise DrillStateConflict(
                    f"bound volume {attempt.volume_id} missing from cloud"
                )
            dop = self.cloud.start_delete(volume)
            attempt.delete_op_ids.append(dop.id)
            attempt.state = "deleting"
            attempt.touch()
            drill.status = "deleting"
            drill.touch()
            drill.log(
                "bound_volume_deletion_started",
                {"volume_id": volume.id, "delete_op_id": dop.id, "zone": volume.zone},
            )
            return drill, attempt, dop, True

    async def confirm_drill_deleted(self, drill_id: str, attempt_id: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            if drill.status == "deleted":
                return
            attempt.state = "cleaned"
            attempt.touch()
            drill.status = "deleted"
            drill.current_attempt_id = None
            drill.touch()
            self._release_capacity_locked(
                drill, attempt, "bound_volume_deleted_capacity_released",
                {"volume_id": attempt.volume_id},
            )
            # Every expansion delta still counted as occupancy belonged to this
            # same volume; deleting the volume frees the whole grown size.
            for expansion in drill.expansions:
                self._release_expansion_reservation_locked(
                    expansion,
                    "expansion_occupancy_released_with_volume_delete",
                    {"volume_id": expansion.volume_id},
                )
            drill.log(
                "drill_deleted",
                {"attempt_id": attempt_id, "volume_id": attempt.volume_id},
            )

    # ------------------------------------------------------------- expansions
    def _pending_expansion_receipts_locked(self, drill: Drill) -> list[dict]:
        """Return expansion steps whose cloud/fs operation is still pending.

        State flags are authoritative under the lock; the cloud op status is
        checked too so a receipt that was resolved but whose watcher has not
        yet advanced the record is still reported conservatively.
        """
        pending: list[dict] = []
        for exp in drill.expansions:
            if exp.state == "cloud_expanding":
                cop = self.cloud.expand_ops.get(exp.cloud_op_id or "")
                if cop is None or cop.status == "pending":
                    pending.append(
                        {
                            "expansion_id": exp.id,
                            "step": "cloud_expand",
                            "op_id": exp.cloud_op_id,
                            "target_gib": exp.target_gib,
                        }
                    )
            elif exp.state == "fs_expanding":
                fop = self.cloud.fs_expand_ops.get(exp.fs_op_id or "")
                if fop is None or fop.status == "pending":
                    pending.append(
                        {
                            "expansion_id": exp.id,
                            "step": "fs_expand",
                            "op_id": exp.fs_op_id,
                            "target_gib": exp.target_gib,
                        }
                    )
        return pending

    async def submit_expansion(self, drill_id: str, target_gib: int) -> Expansion:
        """Accept an in-place expansion on a bound PVC.

        Under the same lock: verify the drill/volume state, enforce the
        one-cloud-expand-in-flight rule per volume, compute the delta against
        the *confirmed* cloud size, reserve it in the AZ ledger and issue the
        cloud ExpandVolume operation.
        """
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status != "bound":
                raise DrillStateConflict(
                    f"drill {drill_id} is {drill.status}; "
                    "only a bound PVC can be expanded in place"
                )
            attempt = drill.attempt_by_id(drill.bound_attempt_id)  # type: ignore[arg-type]
            volume = self.cloud.volumes.get(attempt.volume_id or "")
            if volume is None:
                raise DrillStateConflict(
                    f"bound volume {attempt.volume_id} missing from cloud"
                )
            if volume.state == "deleted":
                raise DrillStateConflict(
                    f"bound volume {volume.id} is deleted; cannot expand"
                )

            # At most one cloud-disk expansion in flight per volume. A newer
            # request may overlap an *earlier* expansion that is already at
            # the filesystem-wait stage (its cloud op is terminal).
            for exp in drill.expansions:
                if exp.volume_id != volume.id or exp.state != "cloud_expanding":
                    continue
                cop = self.cloud.expand_ops.get(exp.cloud_op_id or "")
                if cop is None or cop.status == "pending":
                    raise ExpansionInProgress(
                        f"volume {volume.id} already has a cloud expansion "
                        f"{exp.id} ({exp.cloud_op_id}) in flight to "
                        f"{exp.target_gib} GiB; wait for its receipt before "
                        "submitting another cloud expansion",
                        pending=[
                            {
                                "expansion_id": exp.id,
                                "step": "cloud_expand",
                                "op_id": exp.cloud_op_id,
                                "target_gib": exp.target_gib,
                            }
                        ],
                    )

            confirmed_cloud = volume.size_gib
            if target_gib <= confirmed_cloud:
                raise ValueError(
                    f"target_gib={target_gib} must be greater than the confirmed "
                    f"cloud capacity {confirmed_cloud} GiB of volume {volume.id}; "
                    "in-place expansion only grows the disk"
                )

            reserved = target_gib - confirmed_cloud
            zone = self.zones.get(drill.bound_zone or "")
            if zone is None:
                raise DrillStateConflict(
                    f"bound zone {drill.bound_zone} is not in the zone ledger"
                )
            if zone.held_gib + reserved > zone.capacity_gib:
                raise CapacityError(
                    f"zone {zone.name} has only "
                    f"{zone.capacity_gib - zone.held_gib} GiB free after existing "
                    f"reservations; expansion delta {reserved} GiB does not fit",
                    zone_free=self._free_map_locked(),
                )

            zone.held_gib += reserved
            expansion = Expansion(
                id=_new_id("exr"),
                drill_id=drill.id,
                volume_id=volume.id,
                zone=zone.name,
                seq=len(drill.expansions) + 1,
                target_gib=target_gib,
                base_cloud_gib=confirmed_cloud,
                reserved_gib=reserved,
                state="cloud_expanding",
            )
            cop = self.cloud.start_expand(
                volume, target_gib, expansion_id=expansion.id
            )
            expansion.cloud_op_id = cop.id
            drill.expansions.append(expansion)
            drill.log(
                "expansion_submitted",
                {
                    "expansion_id": expansion.id,
                    "volume_id": volume.id,
                    "zone": zone.name,
                    "target_gib": target_gib,
                    "confirmed_cloud_gib": confirmed_cloud,
                    "reserved_delta_gib": reserved,
                    "cloud_op_id": cop.id,
                    "zone_held_gib_after": zone.held_gib,
                },
            )
            expansion.touch()
            return expansion

    async def confirm_expansion_cloud_succeeded(self, expansion_id: str):
        """Cloud expand receipt succeeded: adopt the new cloud size and issue
        the filesystem grow operation for the expansion's own target.

        The fex op is created while holding the lock so no DELETE can observe
        the record in a state where the cloud step is done but no FS receipt
        is yet registered. Returns the new FsExpandOperation.
        """
        async with self.lock:
            expansion = self.get_expansion(expansion_id)
            drill = self.get_drill(expansion.drill_id)
            if expansion.state != "cloud_expanding":
                # Already advanced (e.g. duplicate watcher); return the current
                # fs op when present.
                fop = self.cloud.fs_expand_ops.get(expansion.fs_op_id or "")
                return fop
            volume = self.cloud.volumes.get(expansion.volume_id)
            if volume is None:
                raise DrillStateConflict(
                    f"expansion {expansion_id}: volume {expansion.volume_id} missing"
                )
            fop = self.cloud.start_fs_expand(
                volume, expansion.target_gib, expansion_id=expansion.id
            )
            expansion.fs_op_id = fop.id
            expansion.fs_attempts.append(fop.id)
            expansion.state = "fs_expanding"
            expansion.last_error = None
            expansion.touch()
            drill.cloud_capacity_gib = expansion.target_gib
            drill.log(
                "expansion_cloud_confirmed",
                {
                    "expansion_id": expansion.id,
                    "cloud_op_id": expansion.cloud_op_id,
                    "volume_id": expansion.volume_id,
                    "cloud_capacity_gib": expansion.target_gib,
                    "fs_op_id": fop.id,
                    "note": "cloud disk at target; filesystem expansion now started",
                },
            )
            return fop

    async def confirm_expansion_cloud_failed(
        self, expansion_id: str, error: str | None
    ) -> None:
        """Cloud expand definitively failed: refund this expansion's delta."""
        async with self.lock:
            expansion = self.get_expansion(expansion_id)
            drill = self.get_drill(expansion.drill_id)
            if expansion.state == "cloud_failed":
                return
            expansion.state = "cloud_failed"
            expansion.last_error = error
            expansion.touch()
            self._release_expansion_reservation_locked(
                expansion,
                "expansion_cloud_failed_reservation_refunded",
                {"cloud_op_id": expansion.cloud_op_id, "error": error},
            )
            drill.log(
                "expansion_cloud_failed",
                {
                    "expansion_id": expansion.id,
                    "cloud_op_id": expansion.cloud_op_id,
                    "target_gib": expansion.target_gib,
                    "reserved_gib": expansion.reserved_gib,
                    "error": error,
                    "note": "delta reservation refunded; confirmed cloud size unchanged",
                },
            )

    async def confirm_expansion_fs_succeeded(
        self, expansion_id: str, fs_op_id: str, target_gib: int
    ) -> None:
        """Filesystem grow receipt succeeded.

        The receipt confirms only the target of *this* operation; the drill's
        Pod-visible capacity moves monotonically so a stale older receipt can
        never roll the reported capacity back.
        """
        async with self.lock:
            expansion = self.get_expansion(expansion_id)
            drill = self.get_drill(expansion.drill_id)
            expansion.state = "completed"
            expansion.fs_op_id = fs_op_id
            expansion.last_error = None
            expansion.touch()
            previous = drill.pod_available_capacity_gib or drill.size_gib
            new_capacity = max(previous, target_gib)
            drill.pod_available_capacity_gib = new_capacity
            drill.log(
                "expansion_filesystem_confirmed",
                {
                    "expansion_id": expansion.id,
                    "fs_op_id": fs_op_id,
                    "confirmed_target_gib": target_gib,
                    "pod_available_capacity_gib": new_capacity,
                    "previous_pod_capacity_gib": previous,
                    "note": (
                        "receipt confirms this request's target; displayed "
                        "capacity is monotonic and never regresses"
                    ),
                },
            )

    async def confirm_expansion_fs_failed(
        self, expansion_id: str, fs_op_id: str, error: str | None
    ) -> None:
        """Filesystem grow failed: keep the confirmed cloud size and the
        reservation/occupancy; the FS step is retryable on its own."""
        async with self.lock:
            expansion = self.get_expansion(expansion_id)
            drill = self.get_drill(expansion.drill_id)
            if expansion.state == "completed":
                return
            expansion.state = "fs_failed"
            expansion.fs_op_id = fs_op_id
            expansion.fs_failures += 1
            expansion.last_error = error
            expansion.touch()
            drill.log(
                "expansion_filesystem_failed",
                {
                    "expansion_id": expansion.id,
                    "fs_op_id": fs_op_id,
                    "fs_failures": expansion.fs_failures,
                    "target_gib": expansion.target_gib,
                    "cloud_capacity_gib": drill.cloud_capacity_gib,
                    "error": error,
                    "note": "confirmed cloud capacity and reservation retained; "
                    "retry the filesystem expansion separately",
                },
            )

    async def retry_expansion_fs(self, drill_id: str, expansion_id: str) -> Expansion:
        """Start a fresh filesystem grow op for a ``fs_failed`` expansion."""
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status != "bound":
                raise DrillStateConflict(
                    f"drill {drill_id} is {drill.status}; filesystem retry is "
                    "only allowed while the bound PVC is still in use"
                )
            expansion = drill.expansion_by_id(expansion_id)
            if expansion.state != "fs_failed":
                raise DrillStateConflict(
                    f"expansion {expansion_id} is {expansion.state}; "
                    "only a filesystem-failed expansion can retry its FS step"
                )
            volume = self.cloud.volumes.get(expansion.volume_id)
            if volume is None:
                raise DrillStateConflict(
                    f"bound volume {expansion.volume_id} missing from cloud"
                )
            fop = self.cloud.start_fs_expand(
                volume, expansion.target_gib, expansion_id=expansion.id
            )
            expansion.fs_op_id = fop.id
            expansion.fs_attempts.append(fop.id)
            expansion.state = "fs_expanding"
            expansion.last_error = None
            expansion.touch()
            drill.log(
                "expansion_fs_retry_started",
                {
                    "expansion_id": expansion.id,
                    "fs_op_id": fop.id,
                    "fs_attempt": len(expansion.fs_attempts),
                    "target_gib": expansion.target_gib,
                },
            )
            return expansion

    # ------------------------------------------------------------- ledger core
    def _release_capacity_locked(
        self,
        drill: Drill,
        attempt: Attempt,
        event: str,
        detail: dict | None = None,
    ) -> None:
        if not attempt.capacity_held:
            return
        attempt.capacity_held = False
        zone = self.zones[attempt.zone]
        zone.held_gib -= attempt.size_gib
        if zone.held_gib < 0:  # invariant guard; never expected
            zone.held_gib = 0
        payload = {
            "attempt_id": attempt.id,
            "zone": attempt.zone,
            "size_gib": attempt.size_gib,
            "zone_held_gib_after": zone.held_gib,
        }
        if detail:
            payload.update(detail)
        drill.log(event, payload)

    def _release_expansion_reservation_locked(
        self,
        expansion: Expansion,
        event: str,
        detail: dict | None = None,
    ) -> None:
        if not expansion.reservation_active:
            return
        expansion.reservation_active = False
        zone = self.zones[expansion.zone]
        zone.held_gib -= expansion.reserved_gib
        if zone.held_gib < 0:  # invariant guard; never expected
            zone.held_gib = 0
        drill = self.drills.get(expansion.drill_id)
        payload = {
            "expansion_id": expansion.id,
            "zone": expansion.zone,
            "reserved_gib": expansion.reserved_gib,
            "zone_held_gib_after": zone.held_gib,
        }
        if detail:
            payload.update(detail)
        if drill is not None:
            drill.log(event, payload)

    # ------------------------------------------------------------------- reset
    async def reset(self) -> None:
        await self.cancel_background_tasks()
        async with self.lock:
            self.drills.clear()
            self._name_counter = 0
            for zone in self.zones.values():
                zone.held_gib = 0
        await self.cloud.areset()
