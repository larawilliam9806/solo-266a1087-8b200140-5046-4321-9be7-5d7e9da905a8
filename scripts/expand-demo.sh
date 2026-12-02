#!/usr/bin/env bash
#
# Guided demo + live assertion script for the in-place PVC expansion API.
#
# It drives the REAL HTTP API and the /control plane and simulates the TWO
# receipts of every expansion with explicit requests:
#
#   Step 1  POST /control/expand-ops/{cex}/resolve      {outcome:"succeeded"|"failed"}
#           -> cloud disk ExpandVolume receipt (cloud_capacity_gib moves)
#   Step 2  POST /control/fs-expand-ops/{fex}/resolve  {outcome:"succeeded"|"failed"}
#           -> in-Pod filesystem grow receipt (pod_available_capacity_gib moves)
#
# Acts:
#   Act 1  happy path: 10GiB bound PVC -> expand to 20GiB; both receipts;
#          DELETE returns 409 while each receipt is pending; final delete.
#   Act 2  interleaving: while expansion E1's filesystem receipt (15GiB) is
#          pending, accept E2 to 20GiB (delta reserved against the confirmed
#          cloud size 15); the newer FS receipt (20) arrives before the old
#          one (15); the reported Pod capacity must stay 20 (no rollback).
#   Act 3  failure & retry: cloud expand failed -> delta reservation refunded;
#          re-apply; filesystem expand failed -> cloud capacity/occupancy kept;
#          POST .../retry-fs with a new fex op -> success.
#
# Requirements: curl + python3 (JSON extraction). jq is optional (pretty print).
#
# Usage:
#   docker compose up --build          # in another terminal (publishes :8000)
#   bash scripts/expand-demo.sh
#   BASE_URL=http://127.0.0.1:8000 bash scripts/expand-demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

GREEN='\033[1;32m'; CYAN='\033[1;36m'; YELLOW='\033[1;33m'; RED='\033[1;31m'; BOLD='\033[1m'; OFF='\033[0m'
FAILED=0

say()  { printf '\n%b▶ %s%b\n' "$CYAN$BOLD" "$*" "$OFF" >&2; }
ok()   { printf '%b✔ %s%b\n' "$GREEN" "$*" "$OFF" >&2; }
note() { printf '%b%s%b\n' "$YELLOW" "$*" "$OFF" >&2; }
bad()  { printf '%b✘ %s%b\n' "$RED" "$*" "$OFF" >&2; FAILED=$((FAILED + 1)); }
pretty() { if command -v jq >/dev/null 2>&1; then jq -C .; else python3 -m json.tool; fi; }
jp() { python3 "$HERE/jsonpath.py" "$1" "$2"; }

# http_req METHOD PATH [JSON_BODY]
# Writes the response body to $TMP_DIR/resp.json and sets HTTP_CODE.
http_req() {
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    HTTP_CODE="$(curl -sS --max-time 20 -o "$TMP_DIR/resp.json" -w '%{http_code}' \
      -X "$method" "$BASE_URL$path" -H 'Content-Type: application/json' -d "$body")"
  else
    HTTP_CODE="$(curl -sS --max-time 20 -o "$TMP_DIR/resp.json" -w '%{http_code}' \
      -X "$method" "$BASE_URL$path")"
  fi
}

# curl_echo METHOD PATH [BODY] — print the equivalent copy-paste curl line.
curl_echo() {
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    printf '+ curl -s -X %s %s%s -H '"'"'Content-Type: application/json'"'"' -d '"'"'%s'"'"'\n' \
      "$method" "$BASE_URL" "$path" "$body" >&2
  else
    printf '+ curl -s -X %s %s%s\n' "$method" "$BASE_URL" "$path" >&2
  fi
}

check_code() { # expected_code label
  if [ "$HTTP_CODE" = "$1" ]; then ok "HTTP $HTTP_CODE — $2"; else
    bad "$2: expected HTTP $1, got $HTTP_CODE"; cat "$TMP_DIR/resp.json" >&2 || true; fi
}

check_eq() { # actual expected label
  if [ "$1" = "$2" ]; then ok "$3 = $1"; else bad "$3: expected '$2', got '$1'"; fi
}

check_contains() { # file needle label
  if grep -q "$2" "$1"; then ok "$3 (contains $2)"; else bad "$3: response missing $2"; cat "$1" >&2 || true; fi
}

wait_health() {
  say "Waiting for API at $BASE_URL (docker compose publishes 8000)..."
  for _ in $(seq 1 60); do
    if curl -sS --max-time 2 "$BASE_URL/healthz" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "API not reachable at $BASE_URL" >&2
  exit 1
}

wait_health

# ------------------------------------------------------------------ helpers
reset_state() {
  say "Reset simulation state"
  curl_echo POST /control/reset
  http_req POST /control/reset '{}'
  check_code 200 "reset"
}

# create + bind a 10GiB drill in az-a with manual create receipts; prints DID.
bind_az_a_10() { # name -> DID
  local name="$1" body
  body="$(python3 -c 'import json,sys; print(json.dumps({"name":sys.argv[1],"zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}))' "$name")"
  curl_echo POST /api/v1/drills "$body"
  http_req POST /api/v1/drills "$body"
  check_code 201 "submit drill $name"
  local did cop
  did="$(jp "$TMP_DIR/resp.json" drill.drill_id)"
  cop="$(jp "$TMP_DIR/resp.json" drill.attempts[0].create_op_id)"
  curl_echo POST "/control/create-ops/$cop/resolve" '{"outcome":"created"}'
  http_req POST "/control/create-ops/$cop/resolve" '{"outcome":"created"}'
  check_code 200 "resolve create $cop as created"
  for _ in $(seq 1 100); do
    http_req GET "/api/v1/drills/$did"
    [ "$(jp "$TMP_DIR/resp.json" drill.status)" = "bound" ] && break
    sleep 0.05
  done
  check_eq "$(jp "$TMP_DIR/resp.json" drill.status)" bound "drill $name status"
  echo "$did"
}

drill_json() { # did -> writes $TMP_DIR/drill.json
  http_req GET "/api/v1/drills/$1"
  cp "$TMP_DIR/resp.json" "$TMP_DIR/drill.json"
}

exp_state() { # did eid -> state
  drill_json "$1"
  python3 -c '
import json,sys
d=json.load(open(sys.argv[1]))["drill"]
e=next((e for e in d.get("expansions",[]) if e["expansion_id"]==sys.argv[2]),None)
print(e["state"] if e else "")
' "$TMP_DIR/drill.json" "$2"
}

wait_exp_state() { # did eid expected [timeout_s]
  local did="$1" eid="$2" expected="$3" timeout_s="${4:-10}" i st
  for i in $(seq 1 $((timeout_s * 20))); do
    st="$(exp_state "$did" "$eid")"
    [ "$st" = "$expected" ] && { printf '%s' "$st"; return 0; }
    sleep 0.05
  done
  echo "timed out waiting expansion $eid state=$expected (last=$st)" >&2
  return 1
}

zone_held_a() {
  http_req GET /api/v1/zones
  jp "$TMP_DIR/resp.json" "zones[0].held_gib"
}

# delete the bound drill and confirm the delete op; waits for status deleted.
delete_and_confirm() { # did
  local did="$1" dop
  curl_echo DELETE "/api/v1/drills/$did"
  http_req DELETE "/api/v1/drills/$did"
  check_code 200 "DELETE bound drill $did"
  dop="$(jp "$TMP_DIR/resp.json" drill.attempts[0].delete_op_ids[-1])"
  curl_echo POST "/control/delete-ops/$dop/resolve" '{"outcome":"deleted"}'
  http_req POST "/control/delete-ops/$dop/resolve" '{"outcome":"deleted"}'
  check_code 200 "resolve delete op $dop as deleted"
  for _ in $(seq 1 100); do
    drill_json "$did"
    [ "$(jp "$TMP_DIR/drill.json" drill.status)" = "deleted" ] && return 0
    sleep 0.05
  done
  bad "drill $did did not reach deleted"
}

assert_no_delete_while_pending() { # did label
  curl_echo DELETE "/api/v1/drills/$1"
  http_req DELETE "/api/v1/drills/$1"
  check_code 409 "$2 -> delete rejected"
  check_contains "$TMP_DIR/resp.json" EXPANSION_IN_PROGRESS "$2 -> error code"
}

# =================================================================== Act 1
reset_state
say "Act 1 — 两步回执 Happy Path：10GiB 已绑定 PVC 原地扩到 20GiB"
DID1="$(bind_az_a_10 expand-demo-basic)"
note "drill=$DID1；演练详情同时给出 cloud_capacity_gib 与 pod_available_capacity_gib"
drill_json "$DID1"
python3 - "$TMP_DIR/drill.json" <<'PY'
import json,sys
d=json.load(open(sys.argv[1]))["drill"]
print(f"  => volume={d['bound_volume_id']} zone={d['bound_zone']} "
      f"cloud_capacity_gib={d['cloud_capacity_gib']} pod_available_capacity_gib={d['pod_available_capacity_gib']}")
PY

say "Act 1.1 — 提交扩容目标 20GiB（受理时按已确认云盘容量 10 预留差额 10）"
BODY='{"target_gib":20}'
curl_echo POST "/api/v1/drills/$DID1/expansions" "$BODY"
http_req POST "/api/v1/drills/$DID1/expansions" "$BODY"
check_code 201 "expansion accepted"
pretty < "$TMP_DIR/resp.json"
EID1="$(jp "$TMP_DIR/resp.json" expansion.expansion_id)"
CEX1="$(jp "$TMP_DIR/resp.json" expansion.cloud_op_id)"
check_eq "$(jp "$TMP_DIR/resp.json" expansion.state)" cloud_expanding "E1 state"
check_eq "$(jp "$TMP_DIR/resp.json" expansion.base_cloud_gib)" 10 "E1 base confirmed cloud"
check_eq "$(jp "$TMP_DIR/resp.json" expansion.reserved_gib)" 10 "E1 reserved delta"
check_eq "$(zone_held_a)" 20 "az-a held after reservation (10 attempt + 10 delta)"

say "Act 1.2 — 云盘增容在途时：重复提交 / 删卷都必须 409"
http_req POST "/api/v1/drills/$DID1/expansions" '{"target_gib":21}'
check_code 409 "duplicate cloud expansion (one in flight per volume)"
check_contains "$TMP_DIR/resp.json" EXPANSION_IN_PROGRESS "duplicate expansion code"
assert_no_delete_while_pending "$DID1" "cloud receipt pending"

say "Act 1.3 — 模拟【第一步回执】云盘扩容成功"
curl_echo POST "/control/expand-ops/$CEX1/resolve" '{"outcome":"succeeded"}'
http_req POST "/control/expand-ops/$CEX1/resolve" '{"outcome":"succeeded"}'
check_code 200 "cloud expand resolve"
check_eq "$(jp "$TMP_DIR/resp.json" operation.status)" succeeded "cex status"
check_eq "$(jp "$TMP_DIR/resp.json" volume.size_gib)" 20 "cloud volume size after receipt"
wait_exp_state "$DID1" "$EID1" fs_expanding 10 > "$TMP_DIR/fsstate"
FEX1="$(drill_json "$DID1" >/dev/null; python3 -c '
import json,sys
d=json.load(open("'$TMP_DIR'/drill.json"))["drill"]
e=next(e for e in d["expansions"] if e["expansion_id"]=="'$EID1'")
print(e["fs_op_id"])')"
ok "cloud confirmed; service automatically started filesystem op=$FEX1"
drill_json "$DID1"
check_eq "$(jp "$TMP_DIR/drill.json" drill.cloud_capacity_gib)" 20 "drill cloud capacity"
check_eq "$(jp "$TMP_DIR/drill.json" drill.pod_available_capacity_gib)" 10 "drill Pod capacity still 10 (FS receipt pending)"

say "Act 1.4 — 文件系统回执在途时删卷仍返回冲突"
assert_no_delete_while_pending "$DID1" "filesystem receipt pending"

say "Act 1.5 — 模拟【第二步回执】文件系统扩容成功"
curl_echo POST "/control/fs-expand-ops/$FEX1/resolve" '{"outcome":"succeeded"}'
http_req POST "/control/fs-expand-ops/$FEX1/resolve" '{"outcome":"succeeded"}'
check_code 200 "fs expand resolve"
check_eq "$(jp "$TMP_DIR/resp.json" operation.status)" succeeded "fex status"
wait_exp_state "$DID1" "$EID1" completed 10 >/dev/null
drill_json "$DID1"
check_eq "$(jp "$TMP_DIR/drill.json" drill.cloud_capacity_gib)" 20 "final cloud capacity"
check_eq "$(jp "$TMP_DIR/drill.json" drill.pod_available_capacity_gib)" 20 "final Pod available capacity"
check_eq "$(zone_held_a)" 20 "ledger occupancy retained at 20"

say "Act 1.6 — 扩容完成后删卷并确认，台账全部归还"
delete_and_confirm "$DID1"
check_eq "$(zone_held_a)" 0 "az-a held after delete confirmed"

# =================================================================== Act 2
reset_state
say "Act 2 — 交错扩容：E1 文件系统等回执时，云盘继续扩到更大目标；旧回执不回退"
DID2="$(bind_az_a_10 expand-demo-interleave)"

say "Act 2.1 — E1 扩到 15：只完成云盘第一步，让 FS 回执挂起"
http_req POST "/api/v1/drills/$DID2/expansions" '{"target_gib":15}'
check_code 201 "E1 accepted"
EID1="$(jp "$TMP_DIR/resp.json" expansion.expansion_id)"
CEX1="$(jp "$TMP_DIR/resp.json" expansion.cloud_op_id)"
curl_echo POST "/control/expand-ops/$CEX1/resolve" '{"outcome":"succeeded"}'
http_req POST "/control/expand-ops/$CEX1/resolve" '{"outcome":"succeeded"}'
check_code 200 "E1 cloud receipt succeeded"
wait_exp_state "$DID2" "$EID1" fs_expanding 10 >/dev/null
FEX1="$(drill_json "$DID2" >/dev/null; python3 -c '
import json
d=json.load(open("'$TMP_DIR'/drill.json"))["drill"]
e=next(e for e in d["expansions"] if e["expansion_id"]=="'$EID1'")
print(e["fs_op_id"])')"
ok "E1 filesystem receipt $FEX1 (target 15) is pending"

say "Act 2.2 — E1 的 FS 还在等回执，受理 E2 扩到 20（按已确认云盘 15 预留差额 5）"
curl_echo POST "/api/v1/drills/$DID2/expansions" '{"target_gib":20}'
http_req POST "/api/v1/drills/$DID2/expansions" '{"target_gib":20}'
check_code 201 "E2 accepted during E1 FS wait"
pretty < "$TMP_DIR/resp.json"
EID2="$(jp "$TMP_DIR/resp.json" expansion.expansion_id)"
CEX2="$(jp "$TMP_DIR/resp.json" expansion.cloud_op_id)"
check_eq "$(jp "$TMP_DIR/resp.json" expansion.base_cloud_gib)" 15 "E2 base = confirmed cloud 15"
check_eq "$(jp "$TMP_DIR/resp.json" expansion.reserved_gib)" 5 "E2 reserved delta = 20-15"
check_eq "$(zone_held_a)" 20 "ledger telescopes 10 attempt + 5 E1 + 5 E2 = 20"
http_req POST "/api/v1/drills/$DID2/expansions" '{"target_gib":21}'
check_code 409 "E3 blocked: E2 cloud expand in flight"
check_contains "$TMP_DIR/resp.json" EXPANSION_IN_PROGRESS "E3 code"
assert_no_delete_while_pending "$DID2" "E2 cloud receipt pending"

say "Act 2.3 — E2 云盘回执成功 -> E2 的 FS(目标20) 也开始等回执"
curl_echo POST "/control/expand-ops/$CEX2/resolve" '{"outcome":"succeeded"}'
http_req POST "/control/expand-ops/$CEX2/resolve" '{"outcome":"succeeded"}'
check_code 200 "E2 cloud receipt succeeded"
wait_exp_state "$DID2" "$EID2" fs_expanding 10 >/dev/null
FEX2="$(drill_json "$DID2" >/dev/null; python3 -c '
import json
d=json.load(open("'$TMP_DIR'/drill.json"))["drill"]
e=next(e for e in d["expansions"] if e["expansion_id"]=="'$EID2'")
print(e["fs_op_id"])')"
ok "E2 filesystem receipt $FEX2 (target 20) pending alongside old $FEX1 (target 15)"
assert_no_delete_while_pending "$DID2" "two FS receipts pending"

say "Act 2.4 — 先回新回执 FEX2=成功(20)，再回旧回执 FEX1=成功(15)，容量不得回退"
curl_echo POST "/control/fs-expand-ops/$FEX2/resolve" '{"outcome":"succeeded"}'
http_req POST "/control/fs-expand-ops/$FEX2/resolve" '{"outcome":"succeeded"}'
check_code 200 "newer FS receipt (20) succeeded"
wait_exp_state "$DID2" "$EID2" completed 10 >/dev/null
drill_json "$DID2"
check_eq "$(jp "$TMP_DIR/drill.json" drill.pod_available_capacity_gib)" 20 "Pod capacity after newer receipt"

curl_echo POST "/control/fs-expand-ops/$FEX1/resolve" '{"outcome":"succeeded"}'
http_req POST "/control/fs-expand-ops/$FEX1/resolve" '{"outcome":"succeeded"}'
check_code 200 "older FS receipt (15) succeeded late"
wait_exp_state "$DID2" "$EID1" completed 10 >/dev/null
drill_json "$DID2"
POD_AFTER_OLD="$(jp "$TMP_DIR/drill.json" drill.pod_available_capacity_gib)"
CLOUD_NOW="$(jp "$TMP_DIR/drill.json" drill.cloud_capacity_gib)"
check_eq "$POD_AFTER_OLD" 20 "Pod capacity does NOT regress from 20 to 15"
check_eq "$CLOUD_NOW" 20 "cloud capacity stays at largest confirmed target"
ok "交错时序下卷号/可用区不变：$(jp "$TMP_DIR/drill.json" drill.bound_volume_id) @ $(jp "$TMP_DIR/drill.json" drill.bound_zone)"

say "Act 2.5 — 全部回执终态后删卷，台账归零"
delete_and_confirm "$DID2"
check_eq "$(zone_held_a)" 0 "az-a held after interleaved drill deletion"

# =================================================================== Act 3
reset_state
say "Act 3 — 失败与单独重试：云盘失败退预留；FS 失败保留云盘/占用并单独重试"
DID3="$(bind_az_a_10 expand-demo-retry)"

say "Act 3.1 — E1 目标 15，模拟【第一步云盘回执失败】"
http_req POST "/api/v1/drills/$DID3/expansions" '{"target_gib":15}'
check_code 201 "E1 accepted"
EID1="$(jp "$TMP_DIR/resp.json" expansion.expansion_id)"
CEX1="$(jp "$TMP_DIR/resp.json" expansion.cloud_op_id)"
check_eq "$(zone_held_a)" 15 "reservation held before cloud result"
curl_echo POST "/control/expand-ops/$CEX1/resolve" \
  '{"outcome":"failed","error":"simulated ExpandVolume 500"}'
http_req POST "/control/expand-ops/$CEX1/resolve" \
  '{"outcome":"failed","error":"simulated ExpandVolume 500"}'
check_code 200 "cloud expand failure resolved"
wait_exp_state "$DID3" "$EID1" cloud_failed 10 >/dev/null
drill_json "$DID3"
check_eq "$(python3 -c 'import json;e=next(e for e in json.load(open("'$TMP_DIR'/drill.json"))["drill"]["expansions"] if e["expansion_id"]=="'$EID1'");print(e["reservation_active"])')" "False" "E1 reservation inactive (refunded)"
check_eq "$(zone_held_a)" 10 "delta refunded: held back to 10"
check_eq "$(jp "$TMP_DIR/drill.json" drill.cloud_capacity_gib)" 10 "confirmed cloud size unchanged at 10"

say "Act 3.2 — 云盘失败后用同一目标重新提交一笔扩容（新预留）"
curl_echo POST "/api/v1/drills/$DID3/expansions" '{"target_gib":15}'
http_req POST "/api/v1/drills/$DID3/expansions" '{"target_gib":15}'
check_code 201 "re-apply expansion accepted"
EID2="$(jp "$TMP_DIR/resp.json" expansion.expansion_id)"
CEX2="$(jp "$TMP_DIR/resp.json" expansion.cloud_op_id)"
check_eq "$(zone_held_a)" 15 "new delta reserved again"
curl_echo POST "/control/expand-ops/$CEX2/resolve" '{"outcome":"succeeded"}'
http_req POST "/control/expand-ops/$CEX2/resolve" '{"outcome":"succeeded"}'
check_code 200 "new cloud expand succeeded"
wait_exp_state "$DID3" "$EID2" fs_expanding 10 >/dev/null
FEX1="$(drill_json "$DID3" >/dev/null; python3 -c '
import json
d=json.load(open("'$TMP_DIR'/drill.json"))["drill"]
e=next(e for e in d["expansions"] if e["expansion_id"]=="'$EID2'")
print(e["fs_op_id"])')"

say "Act 3.3 — 模拟【第二步文件系统回执失败】：云盘容量与占用保留"
curl_echo POST "/control/fs-expand-ops/$FEX1/resolve" \
  '{"outcome":"failed","error":"simulated resize2fs exit 1"}'
http_req POST "/control/fs-expand-ops/$FEX1/resolve" \
  '{"outcome":"failed","error":"simulated resize2fs exit 1"}'
check_code 200 "fs expand failure resolved"
wait_exp_state "$DID3" "$EID2" fs_failed 10 >/dev/null
drill_json "$DID3"
check_eq "$(jp "$TMP_DIR/drill.json" drill.cloud_capacity_gib)" 15 "cloud capacity kept at 15"
check_eq "$(jp "$TMP_DIR/drill.json" drill.pod_available_capacity_gib)" 10 "Pod capacity stays at 10 (FS not confirmed)"
check_eq "$(zone_held_a)" 15 "occupancy/reservation kept after FS failure"
check_eq "$(python3 -c 'import json;e=next(e for e in json.load(open("'$TMP_DIR'/drill.json"))["drill"]["expansions"] if e["expansion_id"]=="'$EID2'");print(e["fs_failures"])')" 1 "fs_failures counted"

say "Act 3.4 — 不重做云盘，单独重试文件系统扩展（新 fex 回执）"
curl_echo POST "/api/v1/drills/$DID3/expansions/$EID2/retry-fs"
http_req POST "/api/v1/drills/$DID3/expansions/$EID2/retry-fs" '{}'
check_code 200 "retry-fs accepted"
FEX2="$(jp "$TMP_DIR/resp.json" expansion.fs_op_id)"
check_ne() { [ "$1" != "$2" ] && ok "$3: $1 != $2" || bad "$3: retry reused $2"; }
check_ne "$FEX2" "$FEX1" "retry uses a NEW filesystem op"
assert_no_delete_while_pending "$DID3" "retried FS receipt pending"
curl_echo POST "/control/fs-expand-ops/$FEX2/resolve" '{"outcome":"succeeded"}'
http_req POST "/control/fs-expand-ops/$FEX2/resolve" '{"outcome":"succeeded"}'
check_code 200 "retried fs receipt succeeded"
wait_exp_state "$DID3" "$EID2" completed 10 >/dev/null
drill_json "$DID3"
check_eq "$(jp "$TMP_DIR/drill.json" drill.pod_available_capacity_gib)" 15 "Pod capacity confirmed at 15 after retry"

say "Act 3.5 — 收尾删卷"
delete_and_confirm "$DID3"
check_eq "$(zone_held_a)" 0 "az-a held after final delete"

# ------------------------------------------------------------------ summary
printf '\n%b============================================================%b\n' "$BOLD" "$OFF"
if [ "$FAILED" -eq 0 ]; then
  printf '%bEXPANSION DEMO PASSED — all interleaving / refund / retry assertions held.%b\n' "$GREEN$BOLD" "$OFF"
  cat <<'EOF'

Manual two-receipt cheat sheet (against http://127.0.0.1:8000):

  # 1) submit expansion (target GiB) on a bound drill
  curl -s -X POST $B/api/v1/drills/<drill_id>/expansions \
    -H 'Content-Type: application/json' -d '{"target_gib":20}'

  # 2) FIRST receipt: cloud disk ExpandVolume (id from expansion.cloud_op_id)
  curl -s -X POST $B/control/expand-ops/<cex_id>/resolve \
    -H 'Content-Type: application/json' -d '{"outcome":"succeeded"}'
  #    failure path (reservation is refunded automatically):
  curl -s -X POST $B/control/expand-ops/<cex_id>/resolve \
    -H 'Content-Type: application/json' \
    -d '{"outcome":"failed","error":"ExpandVolume 500"}'

  # 3) SECOND receipt: in-Pod filesystem grow (id from expansion.fs_op_id)
  curl -s -X POST $B/control/fs-expand-ops/<fex_id>/resolve \
    -H 'Content-Type: application/json' -d '{"outcome":"succeeded"}'
  #    failure path (cloud capacity/occupancy kept; retry the FS step only):
  curl -s -X POST $B/control/fs-expand-ops/<fex_id>/resolve \
    -H 'Content-Type: application/json' \
    -d '{"outcome":"failed","error":"resize2fs exit 1"}'
  curl -s -X POST $B/api/v1/drills/<drill_id>/expansions/<exr_id>/retry-fs

  # observe the two independent capacity readings:
  curl -s $B/api/v1/drills/<drill_id> | python3 -m json.tool
  #   drill.cloud_capacity_gib            (confirmed cloud disk size)
  #   drill.pod_available_capacity_gib     (confirmed filesystem/Pod size)
  curl -s $B/api/v1/zones | python3 -m json.tool     # ledger + reservations
EOF
  exit 0
fi
printf '%bEXPANSION DEMO FAILED: %s assertion(s) failed%b\n' "$RED$BOLD" "$FAILED" "$OFF" >&2
exit 1
