#!/usr/bin/env python3
"""End-to-end self-test for the disk-provisioning drill API.

It drives the REAL HTTP API and the /control plane and asserts the headline
invariant: after a create timeout the drill fails over to another capped AZ,
binds only the new attempt's volume, and the old attempt's late-built volume
is deleted before the old AZ capacity is returned.

Also covers:
  * atomic admission under concurrent submissions (no over-allocation);
  * new applications accepted while create/delete operations are in flight;
  * delete-result failure -> retry -> success and capacity release;
  * the one-call scripted scenario and the automatic policy mode;
  * in-place PVC expansion: two receipts (cloud disk then Pod filesystem),
    delta reservation against confirmed cloud size, one cloud expand in
    flight per volume, same-zone intake after reservation deduction,
    cloud-failure refund, FS-failure keep-and-retry, interleaved larger
    cloud target while an FS receipt is pending, monotonic Pod capacity
    against stale receipts, and 409 on volume delete while any receipt waits;
  * basic error mappings.

Usage:
  python3 scripts/selftest.py --spawn                 # boot uvicorn on :8123
  python3 scripts/selftest.py --base-url http://127.0.0.1:8000
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    CHECKS.append((name, bool(cond), detail))
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail and not cond else ""))
    return bool(cond)


class Client:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def request(self, method: str, path: str, body=None, timeout: float = 20.0):
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"raw": raw}
            return exc.code, payload

    def get(self, path):
        return self.request("GET", path)

    def post(self, path, body=None):
        return self.request("POST", path, body if body is not None else {})

    def put(self, path, body=None):
        return self.request("PUT", path, body if body is not None else {})

    def delete(self, path):
        return self.request("DELETE", path)


def wait_for(predicate, timeout: float = 15.0, interval: float = 0.03, what: str = "condition"):
    deadline = time.time() + timeout
    last: object = None
    while time.time() < deadline:
        try:
            result = predicate()
        except Exception as exc:  # noqa: BLE001 - poll until deadline
            result = None
            last = repr(exc)
        if result:
            return result
        last = last or "predicate returned falsy"
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {what} (last: {last!r})")


def spawn_server(port: int, log_path: Path):
    env = os.environ.copy()
    env.update(
        {
            "ZONE_CAPACITIES": '{"az-a": 30, "az-b": 30}',
            "CREATE_TIMEOUT_SECONDS": "1.5",
            "DELETE_RETRY_DELAY_SECONDS": "0.2",
            "WAIT_POLL_SECONDS": "0.1",
            "PYTHONPATH": str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""),
        }
    )
    log_fh = open(log_path, "wb")  # noqa: SIM115 - kept until process teardown
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT),
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
    )
    client = Client(f"http://127.0.0.1:{port}")
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            status, _ = client.get("/healthz")
            if status == 200:
                return proc, client, log_fh
        except (urllib.error.URLError, ConnectionError):
            time.sleep(0.2)
    proc.terminate()
    raise RuntimeError(f"spawned server did not become healthy; see {log_path}")


# --------------------------------------------------------------------------- tests
def zone_map(client: Client) -> dict[str, dict]:
    _, payload = client.get("/api/v1/zones")
    return {z["zone"]: z for z in payload["zones"]}


def get_drill(client: Client, did: str) -> dict:
    status, payload = client.get(f"/api/v1/drills/{did}")
    assert status == 200, (status, payload)
    return payload["drill"]


def wait_drill_status(client: Client, did: str, statuses, timeout: float = 15.0) -> dict:
    if isinstance(statuses, str):
        statuses = {statuses}
    return wait_for(
        lambda: (lambda d: d if d["status"] in statuses else None)(get_drill(client, did)),
        timeout=timeout,
        what=f"drill {did} status in {statuses}",
    )


def test_concurrency_and_admission(client: Client, size: int) -> int:
    print("\n== Phase 1: concurrent admission / no over-allocation ==")
    client.post("/control/reset")
    zones = zone_map(client)
    cap_a = zones["az-a"]["capacity_gib"]
    admitted_capacity = cap_a // size * size
    total = cap_a // size + 2  # two requests beyond capacity

    def submit(i: int):
        return client.post(
            "/api/v1/drills",
            {"name": f"conc-{i:02d}", "zones": ["az-a"],
             "size_gib": size, "create_timeout_seconds": 30},
        )

    with ThreadPoolExecutor(max_workers=total) as pool:
        responses = list(pool.map(submit, range(total)))

    created = [(st, p) for st, p in responses if st == 201]
    rejected = [(st, p) for st, p in responses if st != 201]
    check(f"exactly {cap_a // size} of {total} concurrent requests admitted",
          len(created) == cap_a // size,
          f"admitted={len(created)} expected={cap_a // size}")
    check("all over-capacity requests rejected with 409 NO_CAPACITY",
          all(st == 409 and p.get("error", {}).get("code") == "NO_CAPACITY"
              for st, p in rejected) and len(rejected) == 2,
          f"rejected={[(st, p.get('error', {}).get('code')) for st, p in rejected]}")

    zones = zone_map(client)
    check("az-a held capacity equals cap (no over-allocation)",
          zones["az-a"]["held_gib"] == admitted_capacity == cap_a,
          f"held={zones['az-a']['held_gib']} cap={cap_a}")

    # All admitted creates are still pending: resolve them and confirm binds.
    for _, payload in created:
        drill = payload["drill"]
        op_id = drill["attempts"][0]["create_op_id"]
        st, res = client.post(f"/control/create-ops/{op_id}/resolve",
                             {"outcome": "created"})
        assert st == 200, (st, res)
        wait_drill_status(client, drill["drill_id"], "bound")
    zones = zone_map(client)
    check("bound volumes keep the same ledger occupancy",
          zones["az-a"]["held_gib"] == cap_a, f"held={zones['az-a']['held_gib']}")
    return len(created)


def test_late_old_volume_after_switch(client: Client, size: int, timeout: float):
    print("\n== Phase 2: timeout -> switch -> bind new -> late old volume deleted ==")
    client.post("/control/reset")
    zones = zone_map(client)
    cap_a, cap_b = zones["az-a"]["capacity_gib"], zones["az-b"]["capacity_gib"]

    st, payload = client.post("/api/v1/drills", {
        "name": "selftest-late-switch",
        "zones": ["az-a", "az-b"],
        "size_gib": size,
        "create_timeout_seconds": timeout,
    })
    check("submit drill returns 201", st == 201, f"status={st} payload={payload}")
    drill = payload["drill"]
    did = drill["drill_id"]
    op_a = drill["attempts"][0]["create_op_id"]
    check("first attempt starts in preferred zone az-a",
          drill["attempts"][0]["zone"] == "az-a" and drill["status"] == "provisioning")

    zones = zone_map(client)
    check("az-a capacity occupied immediately while create is pending",
          zones["az-a"]["held_gib"] == size, f"held={zones['az-a']['held_gib']}")
    check("az-b untouched before failover", zones["az-b"]["held_gib"] == 0)

    # Tight loop: the moment the second attempt exists, resolve ITS create
    # as created — well before its own timeout.
    op_b, att2 = None, None
    deadline = time.time() + 10
    while time.time() < deadline:
        current = get_drill(client, did)
        if len(current["attempts"]) >= 2:
            att2 = current["attempts"][1]
            op_b = att2["create_op_id"]
            break
        time.sleep(0.02)
    check("failover created a second attempt in az-b",
          att2 is not None and att2["zone"] == "az-b" and att2["reason"] == "create_timeout",
          f"attempt2={att2}")
    check("old az-a attempt is marked timed_out but still holds capacity",
          get_drill(client, did)["attempts"][0]["state"] == "timed_out")

    st, res = client.post(f"/control/create-ops/{op_b}/resolve", {"outcome": "created"})
    check("new attempt create resolved created via control API", st == 200, f"{st} {res}")
    vol_b = res["volume"]["volume_id"]

    bound = wait_drill_status(client, did, "bound", timeout=10)
    check("drill is BOUND only after new attempt succeeds", bound["status"] == "bound")
    check("returns the NEW volume id and deployment zone az-b",
          bound["bound_volume_id"] == vol_b and bound["bound_zone"] == "az-b"
          and bound["bound_attempt_id"] == bound["attempts"][1]["attempt_id"],
          f"bound={bound['bound_volume_id']}@{bound['bound_zone']}")

    zones = zone_map(client)
    check("both zones still hold their attempt reservations after bind",
          zones["az-a"]["held_gib"] == size and zones["az-b"]["held_gib"] == size,
          f"A={zones['az-a']['held_gib']} B={zones['az-b']['held_gib']}")

    volumes = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("only the new az-b volume exists in the cloud so far",
          set(volumes) == {vol_b} and volumes[vol_b]["zone"] == "az-b"
          and volumes[vol_b]["state"] == "available",
          f"volumes={list(volumes)}")

    # Now the OLD attempt's create finally reports success (late build).
    st, res = client.post(f"/control/create-ops/{op_a}/resolve", {"outcome": "created"})
    check("old create op resolves created LATE", st == 200 and res["operation"]["status"] == "created",
          f"{st} {res}")
    vol_a = res["volume"]["volume_id"]
    check("late volume is distinct from the bound volume and lives in az-a",
          vol_a != vol_b and res["volume"]["zone"] == "az-a")

    # Watcher detects it and starts a delete op.
    def late_delete_started():
        d = get_drill(client, did)
        a0 = d["attempts"][0]
        if a0["delete_op_ids"] and a0["state"] in ("deleting", "cleaned"):
            return a0
        return None
    a0 = wait_for(late_delete_started, timeout=10, what="late attempt delete op")
    dop_a = a0["delete_op_ids"][-1]
    check("late volume deletion was automatically initiated", bool(dop_a), f"attempt={a0}")

    # Control the delete result: success.
    st, res = client.post(f"/control/delete-ops/{dop_a}/resolve", {"outcome": "deleted"})
    check("late delete op resolved deleted", st == 200 and res["operation"]["status"] == "deleted",
          f"{st} {res}")

    cleaned = wait_for(
        lambda: (lambda d: d["attempts"][0] if d["attempts"][0]["state"] == "cleaned" else None)(
            get_drill(client, did)),
        timeout=10, what="old attempt cleaned",
    )
    check("old attempt reaches CLEANED", cleaned["state"] == "cleaned"
          and cleaned["capacity_held"] is False)

    zones = zone_map(client)
    check("OLD az-a capacity returned only after delete confirmed",
          zones["az-a"]["held_gib"] == 0 and zones["az-a"]["free_gib"] == cap_a,
          f"held={zones['az-a']['held_gib']} free={zones['az-a']['free_gib']}")
    check("new az-b bound occupancy remains",
          zones["az-b"]["held_gib"] == size and zones["az-b"]["free_gib"] == cap_b - size)

    final = get_drill(client, did)
    volumes = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("late old volume recorded as deleted; bound volume still available",
          volumes[vol_a]["state"] == "deleted" and volumes[vol_b]["state"] == "available")
    check("drill remains bound to the new az-b volume (no rebind to old)",
          final["status"] == "bound" and final["bound_volume_id"] == vol_b
          and final["bound_zone"] == "az-b")

    events = [h["event"] for h in final["history"]]
    expected_order = [
        "submitted",
        "create_wait_timeout",
        "failover_started",
        "bound",
        "late_volume_detected",
        "delete_started",
        "late_volume_deleted_capacity_released",
        "old_attempt_cleaned",
    ]
    pos = -1
    ordered = True
    for event in expected_order:
        try:
            idx = events.index(event, pos + 1)
        except ValueError:
            ordered = False
            break
        pos = idx
    check("history records the full ordered failover/cleanup trail",
          ordered, f"events={events}")
    return did, vol_a, vol_b


def test_create_failure_failover(client: Client, size: int):
    print("\n== Phase 2b: confirmed create failure releases old zone and fails over ==")
    client.post("/control/reset")
    st, p = client.post("/api/v1/drills", {
        "name": "selftest-create-failed",
        "zones": ["az-a", "az-b"],
        "size_gib": size,
        "create_timeout_seconds": 30,
    })
    check("submit create-failure drill 201", st == 201, f"{st} {p}")
    did = p["drill"]["drill_id"]
    op_a = p["drill"]["attempts"][0]["create_op_id"]

    st, res = client.post(f"/control/create-ops/{op_a}/resolve",
                          {"outcome": "failed", "error": "simulated disk backend outage"})
    check("first create resolved failed", st == 200 and res["operation"]["status"] == "failed")

    def second_attempt():
        d = get_drill(client, did)
        return d["attempts"][1] if len(d["attempts"]) >= 2 else None
    att2 = wait_for(second_attempt, timeout=10, what="failover attempt after create failure")
    check("supervisor failed over to az-b after confirmed failure",
          att2["zone"] == "az-b" and att2["reason"] == "create_failed", f"att2={att2}")

    zones = zone_map(client)
    check("old az-a capacity released once create failure is confirmed",
          zones["az-a"]["held_gib"] == 0, f"A held={zones['az-a']['held_gib']}")
    check("new az-b attempt holds its reservation", zones["az-b"]["held_gib"] == size)

    st, _ = client.post(f"/control/create-ops/{att2['create_op_id']}/resolve",
                        {"outcome": "created"})
    d = wait_drill_status(client, did, "bound")
    check("drill binds the az-b volume after failure failover",
          d["bound_zone"] == "az-b" and bool(d["bound_volume_id"]), f"{d['status']}")
    a0 = get_drill(client, did)["attempts"][0]
    check("failed attempt terminal state create_failed and no capacity held",
          a0["state"] == "create_failed" and a0["capacity_held"] is False)


def test_deletion_window_and_retry(client: Client, size: int):
    print("\n== Phase 3: acceptance during deletion + delete failure retry ==")
    client.post("/control/reset")

    st, p = client.post("/api/v1/drills", {
        "name": "selftest-delete-main", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    did = p["drill"]["drill_id"]
    op = p["drill"]["attempts"][0]["create_op_id"]
    client.post(f"/control/create-ops/{op}/resolve", {"outcome": "created"})
    wait_drill_status(client, did, "bound")
    zones = zone_map(client)
    check("bound drill holds az-a capacity", zones["az-a"]["held_gib"] == size)

    st, p = client.delete(f"/api/v1/drills/{did}")
    check("DELETE bound drill starts deletion (200)", st == 200, f"{st} {p}")
    d = p["drill"]
    check("drill status deleting and delete op created",
          d["status"] == "deleting" and d["attempts"][0]["state"] == "deleting"
          and bool(d["attempts"][0]["delete_op_ids"]))
    dop1 = d["attempts"][0]["delete_op_ids"][-1]

    zones = zone_map(client)
    check("capacity STILL occupied while delete result is pending",
          zones["az-a"]["held_gib"] == size, f"held={zones['az-a']['held_gib']}")

    # A new application in the same zone must still be accepted (room exists).
    st, p2 = client.post("/api/v1/drills", {
        "name": "selftest-during-delete", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    check("new application accepted in same zone during deletion",
          st == 201, f"{st} {p2}")
    did2 = p2["drill"]["drill_id"]
    op2 = p2["drill"]["attempts"][0]["create_op_id"]
    zones = zone_map(client)
    check("ledger reflects both occupancies without over-allocation",
          zones["az-a"]["held_gib"] == 2 * size, f"held={zones['az-a']['held_gib']}")

    # First delete result: failure -> watcher retries with a fresh delete op.
    st, res = client.post(f"/control/delete-ops/{dop1}/resolve",
                          {"outcome": "failed", "error": "simulated cloud delete 500"})
    check("first delete op resolved failed", st == 200 and res["operation"]["status"] == "failed")

    def retry_started():
        d = get_drill(client, did)
        a = d["attempts"][0]
        if len(a["delete_op_ids"]) >= 2:
            return a
        return None
    att = wait_for(retry_started, timeout=10, what="delete retry op")
    dop2 = att["delete_op_ids"][-1]
    check("delete failure triggered a retry with a new delete operation",
          dop2 != dop1 and att["delete_failures"] >= 1,
          f"ops={att['delete_op_ids']} failures={att['delete_failures']}")
    zones = zone_map(client)
    check("capacity remains held through delete failure/retry",
          zones["az-a"]["held_gib"] == 2 * size)

    st, _ = client.post(f"/control/delete-ops/{dop2}/resolve", {"outcome": "deleted"})
    check("retry delete resolved deleted", st == 200)
    wait_drill_status(client, did, "deleted", timeout=10)
    zones = zone_map(client)
    check("main drill capacity released after confirmed delete",
          zones["az-a"]["held_gib"] == size, f"held={zones['az-a']['held_gib']}")

    # Clean up the neighbor drill the same way.
    client.post(f"/control/create-ops/{op2}/resolve", {"outcome": "created"})
    wait_drill_status(client, did2, "bound")
    st, p = client.delete(f"/api/v1/drills/{did2}")
    dop = p["drill"]["attempts"][0]["delete_op_ids"][-1]
    client.post(f"/control/delete-ops/{dop}/resolve", {"outcome": "deleted"})
    wait_drill_status(client, did2, "deleted")
    zones = zone_map(client)
    check("all capacity returned after both deletes confirmed",
          zones["az-a"]["held_gib"] == 0 and zones["az-b"]["held_gib"] == 0)


def test_scripted_scenario(client: Client, size: int):
    print("\n== Phase 4: one-call scripted late-switch scenario ==")
    client.post("/control/reset")
    st, p = client.post("/control/scenarios/late-switch", {
        "size_gib": size,
        "create_timeout_seconds": 1.0,
        "late_success_delay_seconds": 2.2,
        "delete_delay_seconds": 0.1,
    })
    check("scenario endpoint returns 201", st == 201, f"{st} {p}")
    did = p["drill"]["drill_id"]
    check("script describes first/second zones",
          p["script"]["zone_first"] == "az-a" and p["script"]["zone_second"] == "az-b")

    def scenario_done():
        d = get_drill(client, did)
        if d["status"] == "bound" and d["attempts"][0]["state"] == "cleaned":
            return d
        if d["status"] == "failed":
            return d
        return None
    d = wait_for(scenario_done, timeout=25, what="scripted scenario completion")
    check("scripted drill ends BOUND to az-b",
          d["status"] == "bound" and d["bound_zone"] == "az-b" and bool(d["bound_volume_id"]),
          f"status={d['status']} reason={d.get('failure_reason')}")
    zones = zone_map(client)
    check("scripted run released az-a after late cleanup and keeps az-b bound",
          zones["az-a"]["held_gib"] == 0 and zones["az-b"]["held_gib"] == size,
          f"A={zones['az-a']['held_gib']} B={zones['az-b']['held_gib']}")


def test_policy_auto_mode_and_errors(client: Client, size: int):
    print("\n== Phase 5: automatic policy mode + error mappings ==")
    client.post("/control/reset")
    st, _ = client.put("/control/policy", {
        "create_mode": "success", "create_delay_seconds": 0.1,
        "delete_mode": "success", "delete_delay_seconds": 0.1})
    check("policy update accepted", st == 200)
    st, p = client.post("/api/v1/drills", {
        "name": "selftest-auto", "zones": ["az-b"], "size_gib": size,
        "create_timeout_seconds": 10})
    did = p["drill"]["drill_id"]
    d = wait_drill_status(client, did, "bound", timeout=10)
    check("auto-success policy binds without manual resolve",
          d["bound_zone"] == "az-b" and d["attempts"][0]["state"] == "bound")

    # Reset policy to manual so a shared server is left in the documented mode.
    client.put("/control/policy", {
        "create_mode": "manual", "delete_mode": "manual"})
    client.post("/control/reset")

    print("\n== Phase 6: error mapping ==")
    st, p = client.get("/api/v1/drills/does-not-exist")
    check("unknown drill -> 404 DRILL_NOT_FOUND",
          st == 404 and p["error"]["code"] == "DRILL_NOT_FOUND", f"{st} {p}")
    st, p = client.post("/control/create-ops/cop-nope/resolve", {"outcome": "created"})
    check("unknown create op -> 404 CREATE_OP_NOT_FOUND",
          st == 404 and p["error"]["code"] == "CREATE_OP_NOT_FOUND", f"{st} {p}")
    st, p = client.post("/api/v1/drills", {
        "zones": ["az-x"], "size_gib": size})
    check("unknown zone -> 400 INVALID_REQUEST",
          st == 400 and p["error"]["code"] == "INVALID_REQUEST", f"{st} {p}")
    st, p = client.post("/api/v1/drills", {
        "zones": ["az-a"], "size_gib": 100000})
    check("PVC size above schema max -> 422", st == 422, f"{st}")


# ----------------------------------------------------------------- expansion
def bind_fresh_drill(client: Client, name: str, zones: list[str], size: int):
    """Create a drill, resolve its first create as created and wait for bind."""
    st, p = client.post("/api/v1/drills", {
        "name": name, "zones": zones, "size_gib": size,
        "create_timeout_seconds": 30})
    assert st == 201, (st, p)
    did = p["drill"]["drill_id"]
    op = p["drill"]["attempts"][0]["create_op_id"]
    st, res = client.post(f"/control/create-ops/{op}/resolve",
                          {"outcome": "created"})
    assert st == 200, (st, res)
    d = wait_drill_status(client, did, "bound", timeout=10)
    return did, d["bound_volume_id"], d["bound_zone"]


def expansion_by_id(drill: dict, eid: str) -> dict | None:
    return next((e for e in drill.get("expansions", [])
                 if e["expansion_id"] == eid), None)


def wait_expansion_state(client: Client, did: str, eid: str,
                         states, timeout: float = 10.0) -> dict:
    if isinstance(states, str):
        states = {states}

    def pred():
        e = expansion_by_id(get_drill(client, did), eid)
        return e if e is not None and e["state"] in states else None

    return wait_for(pred, timeout=timeout,
                    what=f"expansion {eid} state in {sorted(states)}")


def assert_ledger_matches_occupancy(client: Client, zone_name: str, cap: int):
    """The ledger held total must equal the sum of occupancy rows."""
    z = zone_map(client)[zone_name]
    occ_sum = sum(o["size_gib"] for o in z["occupancy"])
    check(f"{zone_name} held_gib equals sum(occupancy rows)",
          z["held_gib"] == occ_sum,
          f"held={z['held_gib']} occupancy_sum={occ_sum}")
    check(f"{zone_name} free_gib = cap - held",
          z["free_gib"] == cap - z["held_gib"],
          f"cap={cap} held={z['held_gib']} free={z['free_gib']}")
    return z


def resolve_delete_and_wait(client: Client, did: str):
    st, p = client.delete(f"/api/v1/drills/{did}")
    assert st == 200, (st, p)
    dop = p["drill"]["attempts"][0]["delete_op_ids"][-1]
    st, res = client.post(f"/control/delete-ops/{dop}/resolve",
                          {"outcome": "deleted"})
    assert st == 200, (st, res)
    wait_drill_status(client, did, "deleted", timeout=10)


def test_expansion_happy_two_receipts(client: Client, size: int) -> None:
    print("\n== Phase 7a: expansion happy path (cloud receipt + fs receipt) ==")
    client.post("/control/reset")
    cap = zone_map(client)["az-a"]["capacity_gib"]
    target = size + 5  # 15 on the 20/30 GiB test zones

    did, vol, zone = bind_fresh_drill(client, "selftest-exp-happy", ["az-a"], size)
    check("bound volume/zone recorded", bool(vol) and zone == "az-a", f"{vol}@{zone}")
    d = get_drill(client, did)
    check("initial drill detail reports cloud == Pod capacity == PVC size",
          d["cloud_capacity_gib"] == size and d["pod_available_capacity_gib"] == size,
          f"cloud={d['cloud_capacity_gib']} pod={d['pod_available_capacity_gib']}")

    st, p = client.post(f"/api/v1/drills/{did}/expansions", {"target_gib": target})
    check("expansion accepted 201", st == 201, f"{st} {p}")
    e = p["expansion"]
    eid, cex = e["expansion_id"], e["cloud_op_id"]
    check("acceptance reserves delta against confirmed cloud size",
          e["state"] == "cloud_expanding" and e["base_cloud_gib"] == size
          and e["reserved_gib"] == target - size and e["target_gib"] == target,
          f"exp={e}")
    d = p["drill"]
    check("acceptance response keeps volume id/zone and shows old capacities",
          d["bound_volume_id"] == vol and d["bound_zone"] == "az-a"
          and d["cloud_capacity_gib"] == size
          and d["pod_available_capacity_gib"] == size,
          f"drill={d['bound_volume_id']} cloud={d['cloud_capacity_gib']} "
          f"pod={d['pod_available_capacity_gib']}")

    z = assert_ledger_matches_occupancy(client, "az-a", cap)
    check("delta reservation added to zone held immediately",
          z["held_gib"] == target, f"held={z['held_gib']} expected={target}")
    res_rows = [o for o in z["occupancy"]
                if o["kind"] == "expansion_reservation" and o["expansion_id"] == eid]
    check("zone snapshot lists the expansion reservation row",
          len(res_rows) == 1 and res_rows[0]["size_gib"] == target - size,
          f"rows={z['occupancy']}")

    st, p = client.delete(f"/api/v1/drills/{did}")
    check("DELETE conflicts while cloud expand receipt is pending",
          st == 409 and p["error"]["code"] == "EXPANSION_IN_PROGRESS"
          and p["error"]["details"]["pending_expansions"][0]["step"] == "cloud_expand",
          f"{st} {p}")

    st, p = client.post(f"/api/v1/drills/{did}/expansions",
                         {"target_gib": target + 1})
    check("second cloud expansion rejected while one cloud op is in flight",
          st == 409 and p["error"]["code"] == "EXPANSION_IN_PROGRESS",
          f"{st} {p}")

    st, res = client.post(f"/control/expand-ops/{cex}/resolve",
                          {"outcome": "succeeded"})
    check("cloud expand resolved succeeded -> cloud volume size grows",
          st == 200 and res["operation"]["status"] == "succeeded"
          and res["volume"]["size_gib"] == target, f"{st} {res}")

    e = wait_expansion_state(client, did, eid, "fs_expanding")
    fex = e["fs_op_id"]
    check("cloud confirmation automatically starts the filesystem expand op",
          bool(fex) and e["fs_attempts"] == [fex], f"exp={e}")
    d = get_drill(client, did)
    check("drill detail now shows grown CLOUD capacity but old POD capacity",
          d["cloud_capacity_gib"] == target
          and d["pod_available_capacity_gib"] == size,
          f"cloud={d['cloud_capacity_gib']} pod={d['pod_available_capacity_gib']}")

    st, p = client.delete(f"/api/v1/drills/{did}")
    check("DELETE conflicts while filesystem receipt is pending",
          st == 409 and p["error"]["code"] == "EXPANSION_IN_PROGRESS"
          and p["error"]["details"]["pending_expansions"][0]["step"] == "fs_expand",
          f"{st} {p}")

    st, res = client.post(f"/control/fs-expand-ops/{fex}/resolve",
                         {"outcome": "succeeded"})
    check("fs expand resolved succeeded", st == 200 and res["operation"]["status"] == "succeeded",
          f"{st} {res}")
    e = wait_expansion_state(client, did, eid, "completed")
    d = get_drill(client, did)
    check("expansion completed; both cloud and Pod capacities at target",
          e["state"] == "completed" and d["cloud_capacity_gib"] == target
          and d["pod_available_capacity_gib"] == target,
          f"exp={e['state']} cloud={d['cloud_capacity_gib']} pod={d['pod_available_capacity_gib']}")
    z = assert_ledger_matches_occupancy(client, "az-a", cap)
    check("grown occupancy stays counted after completion (reservation retained)",
          z["held_gib"] == target, f"held={z['held_gib']}")
    vols = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("cloud volume record reports the new size and stays available",
          vols[vol]["size_gib"] == target and vols[vol]["state"] == "available",
          f"vol={vols.get(vol)}")


def test_expansion_intake_deduction(client: Client, size: int) -> None:
    print("\n== Phase 7b: same-zone new applications use post-reservation balance ==")
    client.post("/control/reset")
    cap = zone_map(client)["az-a"]["capacity_gib"]
    target = size + 5
    room = cap - target  # headroom left after the expansion reservation
    assert room > 0, f"test zone cap {cap} too small for expansion target {target}"

    did, _, _ = bind_fresh_drill(client, "selftest-exp-intake", ["az-a"], size)
    st, p = client.post(f"/api/v1/drills/{did}/expansions", {"target_gib": target})
    assert st == 201, (st, p)
    z = zone_map(client)["az-a"]
    check("expansion reservation deducted before new applications are admitted",
          z["held_gib"] == target and z["free_gib"] == room,
          f"held={z['held_gib']} free={z['free_gib']} room={room}")

    st, p2 = client.post("/api/v1/drills", {
        "name": "selftest-exp-neighbor", "zones": ["az-a"],
        "size_gib": room, "create_timeout_seconds": 30})
    check("new same-zone application for exactly the remaining balance accepted",
          st == 201, f"{st} {p2}")
    z = zone_map(client)["az-a"]
    check("ledger reaches cap after the neighbor admission (no over-allocation)",
          z["held_gib"] == cap and z["free_gib"] == 0,
          f"held={z['held_gib']} cap={cap}")

    st, p3 = client.post("/api/v1/drills", {
        "name": "selftest-exp-overflow", "zones": ["az-a"],
        "size_gib": 1, "create_timeout_seconds": 30})
    check("further application rejected 409 NO_CAPACITY with zone free map",
          st == 409 and p3["error"]["code"] == "NO_CAPACITY"
          and p3["error"]["details"]["zone_free_gib"].get("az-a") == 0,
          f"{st} {p3}")


def test_expansion_cloud_failure_refund(client: Client, size: int) -> None:
    print("\n== Phase 7c: cloud expand failure refunds the delta reservation ==")
    client.post("/control/reset")
    cap = zone_map(client)["az-a"]["capacity_gib"]
    target = size + 5

    did, vol, _ = bind_fresh_drill(client, "selftest-exp-cloudfail", ["az-a"], size)
    st, p = client.post(f"/api/v1/drills/{did}/expansions", {"target_gib": target})
    e = p["expansion"]
    eid, cex = e["expansion_id"], e["cloud_op_id"]
    assert st == 201, (st, p)
    check("reservation held while cloud expand pending",
          zone_map(client)["az-a"]["held_gib"] == target)

    st, res = client.post(f"/control/expand-ops/{cex}/resolve",
                          {"outcome": "failed", "error": "simulated ExpandVolume 500"})
    check("cloud expand resolved failed",
          st == 200 and res["operation"]["status"] == "failed", f"{st} {res}")

    e = wait_expansion_state(client, did, eid, "cloud_failed")
    check("expansion terminal cloud_failed and reservation released flag set",
          e["state"] == "cloud_failed" and e["reservation_active"] is False
          and e["fs_op_id"] is None and "500" in (e["last_error"] or ""),
          f"exp={e}")
    z = assert_ledger_matches_occupancy(client, "az-a", cap)
    check("delta reservation refunded: held back to the bound PVC size",
          z["held_gib"] == size, f"held={z['held_gib']} expected={size}")
    d = get_drill(client, did)
    check("confirmed cloud capacity stays at the old size after cloud failure",
          d["cloud_capacity_gib"] == size and d["pod_available_capacity_gib"] == size,
          f"cloud={d['cloud_capacity_gib']} pod={d['pod_available_capacity_gib']}")
    vols = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("cloud volume size unchanged after failed expand",
          vols[vol]["size_gib"] == size, f"vol={vols.get(vol)}")

    # No receipt is pending anymore -> deletion must be allowed.
    resolve_delete_and_wait(client, did)
    z = zone_map(client)["az-a"]
    check("delete after cloud-failed expansion frees the original occupancy",
          z["held_gib"] == 0 and z["free_gib"] == cap,
          f"held={z['held_gib']}")


def test_expansion_fs_failure_retry(client: Client, size: int) -> None:
    print("\n== Phase 7d: filesystem failure keeps cloud+occupancy; FS retry ==")
    client.post("/control/reset")
    cap = zone_map(client)["az-a"]["capacity_gib"]
    target = size + 5

    did, _, _ = bind_fresh_drill(client, "selftest-exp-fsfail", ["az-a"], size)
    st, p = client.post(f"/api/v1/drills/{did}/expansions", {"target_gib": target})
    e = p["expansion"]
    eid = e["expansion_id"]
    assert st == 201, (st, p)
    client.post(f"/control/expand-ops/{e['cloud_op_id']}/resolve",
                {"outcome": "succeeded"})
    e = wait_expansion_state(client, did, eid, "fs_expanding")
    fex1 = e["fs_op_id"]

    st, res = client.post(f"/control/fs-expand-ops/{fex1}/resolve",
                           {"outcome": "failed", "error": "simulated resize2fs exit 1"})
    check("filesystem expand resolved failed",
          st == 200 and res["operation"]["status"] == "failed", f"{st} {res}")
    e = wait_expansion_state(client, did, eid, "fs_failed")
    check("expansion marked fs_failed with failure count and retained reservation",
          e["state"] == "fs_failed" and e["fs_failures"] == 1
          and e["reservation_active"] is True, f"exp={e}")
    d = get_drill(client, did)
    check("confirmed cloud capacity kept at target; Pod capacity still old",
          d["cloud_capacity_gib"] == target
          and d["pod_available_capacity_gib"] == size,
          f"cloud={d['cloud_capacity_gib']} pod={d['pod_available_capacity_gib']}")
    z = assert_ledger_matches_occupancy(client, "az-a", cap)
    check("occupancy/reservation retained after FS failure",
          z["held_gib"] == target, f"held={z['held_gib']}")

    st, p = client.post(
        f"/api/v1/drills/{did}/expansions/{eid}/retry-fs")
    check("retry-fs accepted 200", st == 200, f"{st} {p}")
    e2 = p["expansion"]
    fex2 = e2["fs_op_id"]
    check("retry starts a NEW filesystem op for the same target",
          e2["state"] == "fs_expanding" and fex2 and fex2 != fex1
          and e2["fs_attempts"] == [fex1, fex2] and e2["target_gib"] == target,
          f"exp={e2}")

    st, p = client.delete(f"/api/v1/drills/{did}")
    check("DELETE conflicts while the retried FS receipt is pending",
          st == 409 and p["error"]["code"] == "EXPANSION_IN_PROGRESS"
          and p["error"]["details"]["pending_expansions"][0]["op_id"] == fex2,
          f"{st} {p}")

    st, res = client.post(f"/control/fs-expand-ops/{fex2}/resolve",
                          {"outcome": "succeeded"})
    check("retried filesystem expand succeeds", st == 200, f"{st} {res}")
    e = wait_expansion_state(client, did, eid, "completed")
    d = get_drill(client, did)
    check("expansion completed after standalone FS retry; capacities at target",
          e["state"] == "completed" and e["fs_failures"] == 1
          and d["cloud_capacity_gib"] == target
          and d["pod_available_capacity_gib"] == target,
          f"exp={e['state']} cloud={d['cloud_capacity_gib']} pod={d['pod_available_capacity_gib']}")

    st, p = client.post(f"/api/v1/drills/{did}/expansions/{eid}/retry-fs")
    check("retry-fs on a completed expansion -> 409 EXPANSION_STATE_CONFLICT",
          st == 409 and p["error"]["code"] == "EXPANSION_STATE_CONFLICT",
          f"{st} {p}")

    resolve_delete_and_wait(client, did)
    z = zone_map(client)["az-a"]
    check("deleting the fully expanded volume frees attempt + expansion occupancy",
          z["held_gib"] == 0 and z["occupancy"] == [],
          f"held={z['held_gib']} occ={z['occupancy']}")


def test_expansion_interleaving_stale_receipt(client: Client, size: int) -> None:
    print("\n== Phase 7e: FS waiting -> bigger cloud target; stale receipt no rollback ==")
    client.post("/control/reset")
    cap = zone_map(client)["az-a"]["capacity_gib"]
    t1 = size + 5   # 15
    t2 = t1 + 5     # 20 (fits the 20 GiB compose zone exactly)
    assert t2 <= cap, f"interleave targets {t2} exceed test cap {cap}"

    did, vol, _ = bind_fresh_drill(client, "selftest-exp-interleave", ["az-a"], size)

    # E1: 10 -> 15; drive cloud receipt, then leave its FS receipt pending.
    st, p = client.post(f"/api/v1/drills/{did}/expansions", {"target_gib": t1})
    e1 = p["expansion"]
    eid1, c1 = e1["expansion_id"], e1["cloud_op_id"]
    assert st == 201, (st, p)
    client.post(f"/control/expand-ops/{c1}/resolve", {"outcome": "succeeded"})
    e1 = wait_expansion_state(client, did, eid1, "fs_expanding")
    f1 = e1["fs_op_id"]
    check("E1 cloud confirmed and its FS receipt is pending at target 15",
          f1 and e1["target_gib"] == t1, f"e1={e1}")

    # While E1's filesystem is still waiting, E2 may enlarge the cloud again.
    st, p = client.post(f"/api/v1/drills/{did}/expansions", {"target_gib": t2})
    check("E2 accepted while E1 FS receipt is pending", st == 201, f"{st} {p}")
    e2 = p["expansion"]
    eid2, c2 = e2["expansion_id"], e2["cloud_op_id"]
    check("E2 reserves only the delta against the CONFIRMED cloud size (15)",
          e2["base_cloud_gib"] == t1 and e2["reserved_gib"] == t2 - t1
          and e2["state"] == "cloud_expanding", f"e2={e2}")
    z = assert_ledger_matches_occupancy(client, "az-a", cap)
    check("ledger telescopes to the latest chain target 20",
          z["held_gib"] == t2, f"held={z['held_gib']} expected={t2}")

    st, p = client.post(f"/api/v1/drills/{did}/expansions", {"target_gib": t2 + 1})
    check("E3 blocked: per-volume cloud expand in flight (E2)",
          st == 409 and p["error"]["code"] == "EXPANSION_IN_PROGRESS",
          f"{st} {p}")
    st, p = client.delete(f"/api/v1/drills/{did}")
    check("DELETE conflicts while E2 cloud receipt pending",
          st == 409 and p["error"]["code"] == "EXPANSION_IN_PROGRESS", f"{st} {p}")

    # E2 cloud confirms -> E2 FS op (target 20) starts; now two FS receipts
    # (f1=15 old, f2=20 new) are simultaneously pending.
    st, res = client.post(f"/control/expand-ops/{c2}/resolve",
                          {"outcome": "succeeded"})
    check("E2 cloud resolve succeeded; cloud volume at 20",
          st == 200 and res["volume"]["size_gib"] == t2, f"{st} {res}")
    e2 = wait_expansion_state(client, did, eid2, "fs_expanding")
    f2 = e2["fs_op_id"]
    check("E2 filesystem op started at the bigger target 20",
          f2 and f2 != f1 and e2["target_gib"] == t2, f"e2={e2}")
    st, p = client.delete(f"/api/v1/drills/{did}")
    check("DELETE still conflicts with two FS receipts pending",
          st == 409 and p["error"]["code"] == "EXPANSION_IN_PROGRESS", f"{st} {p}")

    # Newer FS receipt arrives first and confirms 20.
    st, _ = client.post(f"/control/fs-expand-ops/{f2}/resolve",
                         {"outcome": "succeeded"})
    e2 = wait_expansion_state(client, did, eid2, "completed")
    d = get_drill(client, did)
    check("newer FS success sets Pod available capacity to 20",
          e2["state"] == "completed"
          and d["pod_available_capacity_gib"] == t2
          and d["cloud_capacity_gib"] == t2,
          f"e2={e2['state']} pod={d['pod_available_capacity_gib']}")

    # The OLDER receipt (target 15) arrives late and succeeds: it confirms
    # only its own target; the reported Pod capacity must not regress.
    st, res = client.post(f"/control/fs-expand-ops/{f1}/resolve",
                          {"outcome": "succeeded"})
    check("old FS receipt resolves succeeded (late)",
          st == 200 and res["operation"]["status"] == "succeeded", f"{st} {res}")
    e1 = wait_expansion_state(client, did, eid1, "completed")
    d = get_drill(client, did)
    check("old receipt completes E1 at its own target 15",
          e1["state"] == "completed", f"e1={e1}")
    check("Pod available capacity does NOT regress to 15 after the old receipt",
          d["pod_available_capacity_gib"] == t2,
          f"pod={d['pod_available_capacity_gib']} expected={t2}")
    check("cloud capacity stays at the largest confirmed target 20",
          d["cloud_capacity_gib"] == t2 and d["bound_volume_id"] == vol
          and d["bound_zone"] == "az-a",
          f"cloud={d['cloud_capacity_gib']} vol={d['bound_volume_id']}@{d['bound_zone']}")
    z = assert_ledger_matches_occupancy(client, "az-a", cap)
    check("interleaved chain keeps total occupancy at 20",
          z["held_gib"] == t2, f"held={z['held_gib']}")

    events = [h["event"] for h in d["history"]]
    check("history records both expansion chains and the monotonic confirmation",
          "expansion_submitted" in events
          and events.count("expansion_submitted") == 2
          and events.count("expansion_filesystem_confirmed") == 2,
          f"events={events}")

    # Everything is terminal -> delete allowed; cleanup releases all reserves.
    resolve_delete_and_wait(client, did)
    z = zone_map(client)["az-a"]
    check("after interleaved drill deletion the zone ledger is fully released",
          z["held_gib"] == 0 and z["free_gib"] == cap and z["occupancy"] == [],
          f"held={z['held_gib']} occ={z['occupancy']}")


def test_expansion_error_mappings(client: Client, size: int) -> None:
    print("\n== Phase 7f: expansion error mappings ==")
    client.post("/control/reset")
    st, p = client.post("/api/v1/drills/drill-does-not-exist/expansions",
                         {"target_gib": 20})
    check("expansion on unknown drill -> 404 DRILL_NOT_FOUND",
          st == 404 and p["error"]["code"] == "DRILL_NOT_FOUND", f"{st} {p}")

    # A provisioning (not yet bound) drill cannot be expanded.
    st, p = client.post("/api/v1/drills", {
        "name": "selftest-exp-unbound", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    did_unbound = p["drill"]["drill_id"]
    st, p = client.post(f"/api/v1/drills/{did_unbound}/expansions",
                        {"target_gib": size + 5})
    check("expansion on a non-bound drill -> 409 DRILL_STATE_CONFLICT",
          st == 409 and p["error"]["code"] == "DRILL_STATE_CONFLICT", f"{st} {p}")

    did, _, _ = bind_fresh_drill(client, "selftest-exp-bad-target", ["az-a"], size)
    st, p = client.post(f"/api/v1/drills/{did}/expansions",
                        {"target_gib": size})
    check("target equal to confirmed cloud size -> 400 INVALID_REQUEST",
          st == 400 and p["error"]["code"] == "INVALID_REQUEST", f"{st} {p}")
    st, p = client.post(f"/api/v1/drills/{did}/expansions",
                        {"target_gib": 0})
    check("target 0 -> 422 validation", st == 422, f"{st}")
    st, p = client.post("/control/expand-ops/cex-nope/resolve",
                        {"outcome": "succeeded"})
    check("unknown expand op resolve -> 404 EXPAND_OP_NOT_FOUND",
          st == 404 and p["error"]["code"] == "EXPAND_OP_NOT_FOUND", f"{st} {p}")
    st, p = client.post("/control/fs-expand-ops/fex-nope/resolve",
                        {"outcome": "succeeded"})
    check("unknown fs expand op resolve -> 404 FS_EXPAND_OP_NOT_FOUND",
          st == 404 and p["error"]["code"] == "FS_EXPAND_OP_NOT_FOUND", f"{st} {p}")
    st, p = client.post(f"/api/v1/drills/{did}/expansions/exr-nope/retry-fs")
    check("retry unknown expansion -> 404 EXPANSION_NOT_FOUND",
          st == 404 and p["error"]["code"] == "EXPANSION_NOT_FOUND", f"{st} {p}")
    client.post("/control/reset")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--spawn", action="store_true",
                        help="spawn uvicorn on a free local port with test capacities")
    parser.add_argument("--port", type=int, default=8123)
    args = parser.parse_args()

    proc = log_fh = None
    if args.spawn:
        log_path = Path("/tmp/selftest-drill-server.log")
        print(f"Spawning uvicorn (capacities az-a=30Gi, az-b=30Gi) on port {args.port}; "
              f"log: {log_path}")
        proc, client, log_fh = spawn_server(args.port, log_path)
        base = f"http://127.0.0.1:{args.port}"
    else:
        client = Client(args.base_url)
        try:
            status, _ = client.get("/healthz")
            if status != 200:
                raise RuntimeError(f"healthz returned {status}")
        except Exception as exc:  # noqa: BLE001
            print(f"Cannot reach API at {args.base_url}: {exc}", file=sys.stderr)
            return 2
        base = args.base_url

    try:
        zones = zone_map(client)
        cap_a = zones["az-a"]["capacity_gib"]
        size = min(10, cap_a // 2) or 1
        print(f"Using PVC size {size} GiB (az-a capacity {cap_a} GiB) against {base}")

        test_concurrency_and_admission(client, size)
        test_late_old_volume_after_switch(client, size, timeout=1.5 if args.spawn else 2.0)
        test_create_failure_failover(client, size)
        test_deletion_window_and_retry(client, size)
        test_scripted_scenario(client, size)
        test_policy_auto_mode_and_errors(client, size)
        test_expansion_happy_two_receipts(client, size)
        test_expansion_intake_deduction(client, size)
        test_expansion_cloud_failure_refund(client, size)
        test_expansion_fs_failure_retry(client, size)
        test_expansion_interleaving_stale_receipt(client, size)
        test_expansion_error_mappings(client, size)
        client.post("/control/reset")
    except AssertionError as exc:
        print(f"\nSELF-TEST ABORTED: {exc}", file=sys.stderr)
        if proc is not None:
            print(f"Server log tail:\n{Path('/tmp/selftest-drill-server.log').read_text(errors='replace')[-3000:]}",
                  file=sys.stderr)
        return 1
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
            if log_fh:
                log_fh.close()

    passed = sum(1 for _, ok, _ in CHECKS if ok)
    failed = len(CHECKS) - passed
    print(f"\n{'=' * 64}\nSELF-TEST RESULT: {passed} passed, {failed} failed "
          f"({len(CHECKS)} checks)")
    if failed:
        print("Failed checks:")
        for name, ok, detail in CHECKS:
            if not ok:
                print(f"  - {name} {('-- ' + detail) if detail else ''}")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
