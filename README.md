# Kubernetes 有状态 Pod 供盘演练 API（FastAPI + Docker Compose）

一个用 FastAPI 实现的**有状态 Pod 供盘演练服务**：内置两个带容量上限的可用区
（`az-a` / `az-b`），用内存假云盘后端模拟 Kubernetes 供给 PVC 时的异步建盘/删卷，
并在已绑定 PVC 上提供**原地扩容 API**（云盘扩容 + Pod 文件系统扩容两步回执、
差额预留、交错扩容、失败退回/单独重试、在途删卷冲突）。
重点演练题目要求的故障语义：

> 供盘等待超时后，旧区的盘**仍可能迟到建成**；超时可换到另一个有余量的可运行区；
> 换区后只绑定新尝试建成的卷并返回卷号与部署区；旧尝试迟到建成的卷必须删除，
> **确认未建成或删除成功后才归还旧区容量**；建盘/删卷期间同区有余量仍可受理，
> 并发不得超配。

以及原地扩容语义：

> 调用方提交目标容量（GiB），演练详情分别给出**云盘容量**与 **Pod 可用容量**，
> 卷号与可用区不变；每卷最多一笔云盘增容在途，受理时按**已确认云盘容量**预留差额，
> 同区新申请按扣除预留后的余额受理；云盘增容失败退回该笔预留，云盘确认成功后才扩
> 文件系统；文件系统等回执期间云盘可继续扩到更大目标；文件系统成功只确认发起时目标、
> 可用容量不因旧回执回退；文件系统失败保留已确认云盘容量与占用、可单独重试；
> 任一步在等回执时删卷返回 409。

服务自带 `/control` 控制面，可以用 API 请求**手动决定每一次本地建盘、删卷、
云盘扩容、文件系统扩容的结果**（建成 / 失败 / 迟到建成 / 删除失败重试 / 扩容两步回执），
并附 `scripts/demo.sh`（供盘换区演示）、`scripts/expand-demo.sh`（扩容交错与失败重试
演示，自带断言）和 `scripts/selftest.py` 端到端自测（129 项断言，含 Phase 7 扩容
全链路）。

---

## 1. 快速开始（Docker Compose，推荐）

```bash
docker compose up --build        # 构建并启动，监听 http://127.0.0.1:8000
curl -s http://127.0.0.1:8000/healthz
# {"status":"ok","service":"disk-provision-drill","version":"1.0.0"}

# 交互式 API 文档： http://127.0.0.1:8000/docs
# 引导式 curl 演示（自动跑完“换区 + 旧卷迟到 + 删除”全流程）：
bash scripts/demo.sh
# 扩容专题演示（两步回执 + 交错扩容 + 云盘失败退预留 + FS 失败单独重试）：
bash scripts/expand-demo.sh
```

Compose 为演示设置了两个各 **20 GiB** 的可用区、默认建盘超时 2s、删卷重试间隔 1s
（见 `docker-compose.yml` 的环境变量；可用 `DRILL_PORT=8010 docker compose up` 改端口）。

没有 Docker 时也可以直接用 Python 运行（已在 Python 3.11 + FastAPI 0.165 验证）：

```bash
python3 -m pip install -r requirements.txt
ZONE_CAPACITIES='{"az-a": 20, "az-b": 20}' \
CREATE_TIMEOUT_SECONDS=2 DELETE_RETRY_DELAY_SECONDS=1 \
python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

一键自测（会自己拉起一个 30 GiB 双区的临时 uvicorn，结束后自动关闭）：

```bash
python3 scripts/selftest.py --spawn
# 或对已运行的 Compose 栈跑同一套断言：
python3 scripts/selftest.py --base-url http://127.0.0.1:8000
```

> `scripts/selftest.py` 只用 Python 标准库发 HTTP；`--spawn` 模式需要运行它的
> Python 能 `import uvicorn`（即装过 `requirements.txt` 的解释器）。

---

## 2. 核心模型与容量不变量

### 2.1 资源

- **可用区 Zone**：`{zone, capacity_gib, held_gib, free_gib, occupancy[]}`，容量来自
  `ZONE_CAPACITIES`。`held_gib` 是该区所有“仍占容量的尝试”的大小之和。
- **演练 Drill**：一次“给有状态 Pod 供盘”的请求，对应 `statefulset/<name>` 与
  `pvc/<name>`；包含有序的可运行区列表、PVC 大小、建盘超时、若干 **Attempt**。
- **尝试 Attempt**：在某个区发起的一次建盘，状态机：

  ```
  creating ──建盘成功──▶ bound（drill 绑定此卷，容量继续由该卷占用）
      │
      ├──建盘失败(confirmed)──▶ create_failed（立即归还该区容量）
      │
      └──等待超时──▶ timed_out（不归还容量！后台 watcher 继续跟踪云操作）
                       │
                       ├──云操作最终 failed ──▶ create_failed（确认未建成，归还容量）
                       └──云操作最终 created（迟到）──▶ late_created
                                └──自动发起删卷 ──▶ deleting
                                         ├──删除失败 ──▶ 重试新 delete op（容量仍占用）
                                         └──删除成功 ──▶ cleaned（归还该区容量）
  ```

- **云操作 / 卷**：`CreateOperation`（`cop-...`，pending/created/failed）、
  `DeleteOperation`（`dop-...`，pending/deleted/failed）、`Volume`（`vol-...`，
  available/deleting/deleted，`size_gib` 只在云盘扩容回执成功后增长）。
- **扩容单 Expansion**（`exr-...`）：一笔“给已绑定 PVC 原地扩容”的请求，挂在演练详情的
  `expansions[]` 里，记录 `target_gib`（本次目标）、`base_cloud_gib`（受理时已确认的
  云盘容量）、`reserved_gib`（= target − base，受理即预留的差额）、两个回执操作
  `cloud_op_id`（`cex-...` 云盘扩容）与 `fs_op_id`（`fex-...` 文件系统扩容，重试时
  `fs_attempts[]` 追加新 op），状态机：

  ```
  cloud_expanding ──云盘回执 succeeded──▶ fs_expanding ──FS 回执 succeeded──▶ completed
        │                                      │
        └──云盘回执 failed──▶ cloud_failed     └──FS 回执 failed──▶ fs_failed
              （退回 reserved_gib 预留，            （保留已确认云盘容量与预留占用；
                终态；可用新请求重新扩容）             POST .../retry-fs 起新 fex 重试）
  ```

  交错规则：每卷**最多一笔云盘增容在途**（`cloud_expanding` 且 cex 仍 pending 时，
  再提扩容/删卷均 409）；但一笔扩容已到 `fs_expanding`（云盘已确认）后，允许同一卷
  再受理一笔更大目标的扩容——它按当前**已确认云盘容量**（含前一笔云盘成果）预留差额。

### 2.2 容量记账不变量（`app/store.py`）

```
zone.held_gib == Σ size(attempt where attempt.capacity_held == True)
               + Σ reserved_gib(expansion where expansion.reservation_active == True)
```

- 提交 POST 的**同一把 asyncio 锁内**完成“选区 → 校验 `held + size ≤ capacity`
  → `held += size` → 登记 Attempt → 向假云发起 create op”，因此**并发受理不会超配**；
  装不下的请求同步得到 `409 NO_CAPACITY`（响应里带各区剩余）。
- 建盘等待期间容量已占用；超时换区时**旧区预留不释放**（结果未知，可能迟到建成）。
- 一次 Attempt 的容量**恰好释放一次**，且只发生在：
  1. create op 被确认为 `failed`（确认没建成）；或
  2. 迟到卷 / 已绑定卷的 delete op 被确认为 `deleted`。
- 成功 bind 不搬动台账：该 Attempt 的预留直接成为已绑定 PVC 的占用。
- 删卷失败会用**新的 delete op 重试**，重试期间容量始终不归还。
- **扩容差额预留**：扩容受理时在绑定卷所在 AZ（`bound_zone`，不重新选区）把
  `target_gib − 已确认云盘容量` 计入 `held_gib`，`/api/v1/zones` 的 `occupancy[]`
  以 `kind:"expansion_reservation"` 列出该笔预留；因此同区新的建盘申请（以及同区其他
  扩容）看到的 `free_gib` 已经扣除全部扩容预留。
  - 云盘扩容回执 `failed` → 立即把这笔 `reserved_gib` 从台账退回（`reservation_active=false`），
    已确认云盘容量不变；
  - 云盘扩容回执 `succeeded` → 云盘 `size_gib` 与演练的 `cloud_capacity_gib` 前进到目标，
    差额预留**不释放**（它已变成真实的云盘占用），后续 FS 等待/失败/完成都保持占用；
  - FS 扩容只更新演练的 `pod_available_capacity_gib`（单调取 `max`），不动台账；
  - 卷删除确认时，绑定 Attempt 的原始占用与该卷所有仍 active 的扩容预留一并释放。
- **删卷冲突**：`DELETE /api/v1/drills/{id}` 在该卷任一扩容步骤的回执仍 pending
  （cex 或当前 fex 未终态）时返回 `409 EXPANSION_IN_PROGRESS`，`details.pending_expansions`
  列出具体步骤与 op id；`fs_failed` / `cloud_failed` / `completed` 等无在途回执的状态
  不阻塞删卷。

### 2.3 换区与“只绑新卷”（`app/provisioner.py`）

每个 Drill 一个 supervisor 后台任务：

1. 对当前 Attempt 的 create 事件做 `wait_for(timeout)`；
2. `created` → 用**该 op 返回的那个 volume_id** 调 `bind()`，写入
   `bound_volume_id` / `bound_zone` 后结束；
3. `failed` → 释放本 Attempt 容量，在**下一个尚未尝试且有余量**的可运行区起新 Attempt；
4. `timeout` → 置 `timed_out`，**为旧 Attempt 单独 arm 一个永不超时的
   `watch_superseded_attempt`**，然后立即在另一个有余量的区起新 Attempt；
5. 若所有提交的区都已尝试完仍未成功，Drill 置 `failed`（旧尝试的后台清理继续，
   容量按规则归还）；若还有未尝试区但当前没容量，则进入 `waiting_capacity` 轮询等待。

旧 Attempt 的 watcher 等到云操作终态：失败则释放旧区容量；成功（迟到卷）则自动
`DeleteVolume`（带失败重试），删除确认后才把旧 Attempt 置 `cleaned` 并归还旧区容量。

---

## 3. HTTP API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| GET | `/` | 服务索引 |
| GET | `/docs` | Swagger / OpenAPI 交互文档 |
| GET | `/api/v1/zones` | 两区容量台账 + 占用明细 |
| POST | `/api/v1/drills` | 提交供盘演练 `{name?, zones[], size_gib, create_timeout_seconds?}` → `201` |
| GET | `/api/v1/drills` | 全部演练（含 attempts/history） |
| GET | `/api/v1/drills/{id}` | 单个演练完整状态 |
| DELETE | `/api/v1/drills/{id}` | 删除已绑定卷（异步删卷，结果受 control 控制；扩容回执在途时 409） |
| POST | `/api/v1/drills/{id}/expansions` | 对已绑定 PVC 提交原地扩容 `{target_gib}` → `201`，返回 expansion 与最新 drill |
| POST | `/api/v1/drills/{id}/expansions/{exp_id}/retry-fs` | 对 `fs_failed` 的扩容单独重试文件系统步骤（新 `fex` op） |
| GET | `/api/v1/volumes` | 假云全部卷（`size_gib` 随云盘扩容回执增长） |
| GET/PUT | `/control/policy` | 新操作的自动策略 `manual/success/failure` + 延迟（含 `expand_mode` / `fs_expand_mode`） |
| GET | `/control/create-ops` | 建盘操作列表（可 `?status=pending`） |
| GET | `/control/delete-ops` | 删卷操作列表 |
| GET | `/control/expand-ops` | 云盘扩容操作列表（`cex-...`，可 `?status=`） |
| GET | `/control/fs-expand-ops` | 文件系统扩容操作列表（`fex-...`，可 `?status=`） |
| POST | `/control/create-ops/{op_id}/resolve` | **控制建盘结果** `{outcome:"created"|"failed", error?}` |
| POST | `/control/delete-ops/{op_id}/resolve` | **控制删卷结果** `{outcome:"deleted"|"failed", error?}` |
| POST | `/control/expand-ops/{op_id}/resolve` | **控制第一步（云盘扩容）回执** `{outcome:"succeeded"|"failed", error?}` |
| POST | `/control/fs-expand-ops/{op_id}/resolve` | **控制第二步（文件系统扩容）回执** `{outcome:"succeeded"|"failed", error?}` |
| POST | `/control/scenarios/late-switch` | 一键脚本化“换区+旧卷迟到”场景 |
| POST | `/control/reset` | 清空全部演练/操作/卷与台账（演示可重复） |
| GET | `/control/snapshot` | 全量调试快照（含四类 op 与 expansions） |

错误统一为 `{"error":{"code","message","details"}}`：`400 INVALID_REQUEST`
（如扩容目标不大于已确认云盘容量）、`404 DRILL_NOT_FOUND / EXPANSION_NOT_FOUND /
*_OP_NOT_FOUND`、`409 NO_CAPACITY / OP_ALREADY_RESOLVED / DRILL_NOT_BOUND /
DRILL_STATE_CONFLICT / EXPANSION_IN_PROGRESS / EXPANSION_STATE_CONFLICT`、`422` 参数校验。

---

## 4. API 请求演示：手动控制建盘与删卷结果

下面是 `scripts/demo.sh` 的等价手写 curl 序列（Compose 默认端口 8000，
区容量 20 GiB；`jq` 仅用于取 ID，也可直接从响应里复制）。

### 4.1 准备：重置 + 看容量

```bash
B=http://127.0.0.1:8000
curl -X POST $B/control/reset
curl -s $B/api/v1/zones | jq '.zones[] | {zone,capacity_gib,held_gib,free_gib}'
# az-a / az-b: capacity 20, held 0, free 20
```

### 4.2 提交演练：Pod 可运行区 [az-a, az-b]，PVC 10Gi，超时 5s

```bash
curl -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d '{"name":"demo-late-switch","zones":["az-a","az-b"],
       "size_gib":10,"create_timeout_seconds":5}' > /tmp/d.json

DID=$(jq -r '.drill.drill_id' /tmp/d.json)
OPA=$(jq -r '.drill.attempts[0].create_op_id' /tmp/d.json)
# 第一个 Attempt 已在 az-a 登记建盘操作 cop-...，且 az-a 立刻 held=10
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'
# {"zone":"az-a","held_gib":10} {"zone":"az-b","held_gib":0}
```

### 4.3 不解决第一个建盘操作，等 5s 超时 → 自动换到 az-b

```bash
# 轮询直到出现第二个 attempt（约 5s）
until [ "$(curl -s $B/api/v1/drills/$DID | jq '.drill.attempts | length')" = "2" ]; do
  sleep 0.2; done
curl -s $B/api/v1/drills/$DID | jq '.drill.attempts[] | {seq,zone,state,reason,create_op_id}'
# seq1 az-a timed_out reason=initial        create_op_id=$OPA（容量仍 held=10）
# seq2 az-b creating  reason=create_timeout create_op_id=OPB
OPB=$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[1].create_op_id')
```

### 4.4 控制“新尝试”建盘结果为建成 → 只绑定新卷，返回卷号与部署区

```bash
curl -X POST $B/control/create-ops/$OPB/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"created"}'
# → operation.status=created, operation.volume_id=vol-<new>（位于 az-b）

until [ "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.status')" = bound ]; do sleep 0.1; done
curl -s $B/api/v1/drills/$DID | jq '.drill | {status,bound_volume_id,bound_zone}'
# { "status": "bound", "bound_volume_id": "vol-xxxx", "bound_zone": "az-b" }

curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'
# az-a held=10（旧结果未知，不归还）；az-b held=10（新卷已绑定）
```

### 4.5 控制“旧尝试”建盘**迟到建成** → 服务自动删旧卷

```bash
curl -X POST $B/control/create-ops/$OPA/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"created"}'
# → 旧 op 此刻才 created，并产生 vol-<old>（az-a）；后台 watcher 自动发起删卷

# 等自动删卷操作出现
until [ -n "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].delete_op_ids[-1]')" ]; do
  sleep 0.05; done
DOPA=$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].delete_op_ids[-1]')

# 控制删卷结果为删除成功
curl -X POST $B/control/delete-ops/$DOPA/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"deleted"}'

# 旧 Attempt cleaned 后，旧区容量才归还
until [ "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].state')" = cleaned ]; do
  sleep 0.1; done
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib,free_gib}'
# az-a held=0 free=20  ✅ 旧区容量在删除确认后归还
# az-b held=10 free=10 ✅ 新绑定卷继续占用

curl -s $B/api/v1/volumes | jq -c '.volumes[] | {volume_id,zone,state}'
# vol-<old> az-a state=deleted；vol-<new> az-b state=available
```

演练的完整时间线可在 `GET /api/v1/drills/{id}` 的 `history` 中按序看到：
`submitted → create_wait_timeout → failover_started → bound →
late_volume_detected → delete_started →
late_volume_deleted_capacity_released → old_attempt_cleaned`。

### 4.6 控制建盘失败 / 删卷失败与重试

```bash
# 建盘直接失败：supervisor 确认“未建成”，立即释放该区并换区
curl -X POST $B/control/create-ops/cop-xxxx/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"failed","error":"disk backend 500"}'

# 删卷先失败：watcher 记录失败，按 DELETE_RETRY_DELAY_SECONDS 用新 dop 重试
curl -X POST $B/control/delete-ops/dop-xxxx/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"failed","error":"DeleteVolume 500"}'
# 随后 GET /api/v1/drills/{id} 可见 attempts[].delete_failures 增加、
# delete_op_ids 出现新的 dop；再把新 dop resolve 成 deleted 即可归还容量。
```

### 4.7 不想手动一步步控制？两个一键方式

```bash
# A. 脚本化完整“换区 + 旧卷迟到 + 自动删”时序（服务端按延迟自动 resolve）
curl -X POST $B/control/scenarios/late-switch -H 'Content-Type: application/json' \
  -d '{"size_gib":10,"create_timeout_seconds":1.0,
       "late_success_delay_seconds":2.2,"delete_delay_seconds":0.1}'

# B. 把“新操作”策略改成自动成功（对之后新建的 op 生效）
curl -X PUT $B/control/policy -H 'Content-Type: application/json' \
  -d '{"create_mode":"success","create_delay_seconds":0.2,
       "delete_mode":"success","delete_delay_seconds":0.1}'
curl -X PUT $B/control/policy -H 'Content-Type: application/json' \
  -d '{"create_mode":"manual","delete_mode":"manual"}'   # 恢复手动控制
```

### 4.8 原地扩容：两步回执、交错扩容与失败重试

下面的序列与 `scripts/expand-demo.sh`（自带断言、退出码非 0 即失败）一一对应；
Compose 的两个区各 20 GiB，用 10 GiB 已绑定 PVC 演示数字刚好贴合上限。

先准备一笔已绑定的演练（卷号/可用区在扩容全程不变）：

```bash
B=http://127.0.0.1:8000
curl -X POST $B/control/reset
curl -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d '{"name":"expand-demo","zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}' > /tmp/e0.json
DID=$(jq -r '.drill.drill_id' /tmp/e0.json)
COP=$(jq -r '.drill.attempts[0].create_op_id' /tmp/e0.json)
curl -X POST $B/control/create-ops/$COP/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"created"}' >/dev/null
until [ "$(curl -s $B/api/v1/drills/$DID | jq -r .drill.status)" = bound ]; do sleep 0.1; done
curl -s $B/api/v1/drills/$DID | jq '.drill | {bound_volume_id,bound_zone,
  cloud_capacity_gib,pod_available_capacity_gib}'
# { "bound_volume_id": "vol-...", "bound_zone": "az-a",
#   "cloud_capacity_gib": 10, "pod_available_capacity_gib": 10 }
```

**① 受理扩容**：调用方只提交目标容量；服务按**已确认云盘容量**预留差额
（20−10=10 GiB），并立刻发出第一笔云盘扩容操作 `cex-...`：

```bash
curl -X POST $B/api/v1/drills/$DID/expansions -H 'Content-Type: application/json' \
  -d '{"target_gib":20}' > /tmp/e1.json
EID=$(jq -r '.expansion.expansion_id' /tmp/e1.json)
CEX=$(jq -r '.expansion.cloud_op_id' /tmp/e1.json)
jq '.expansion | {expansion_id,state,target_gib,base_cloud_gib,reserved_gib,cloud_op_id}' /tmp/e1.json
# state=cloud_expanding base_cloud_gib=10 reserved_gib=10 cloud_op_id=cex-...
curl -s $B/api/v1/zones | jq -c '.zones[0] | {zone,held_gib,free_gib}'
# {"zone":"az-a","held_gib":20,"free_gib":0}  （10 原占用 + 10 差额预留）

# 在途约束：每卷最多一笔云盘增容；任一步等回执时删卷 -> 409
curl -s -o /dev/null -w '%{http_code}\n' -X POST $B/api/v1/drills/$DID/expansions \
  -H 'Content-Type: application/json' -d '{"target_gib":21}'   # 409 EXPANSION_IN_PROGRESS
curl -s -X DELETE $B/api/v1/drills/$DID | jq '.error.code'      # "EXPANSION_IN_PROGRESS"
```

**② 模拟第一步回执（云盘扩容）**：成功后云盘容量确认到 20，服务自动发起第二步
文件系统扩容 `fex-...`；此时演练详情里**云盘容量已是 20，Pod 可用容量仍是 10**：

```bash
curl -X POST $B/control/expand-ops/$CEX/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"succeeded"}' | jq '{operation:.operation.status, volume:.volume.size_gib}'
# { "operation": "succeeded", "volume": 20 }
until [ "$(curl -s $B/api/v1/drills/$DID | jq -r \
  ".drill.expansions[]|select(.expansion_id==\"$EID\")|.state")" = fs_expanding ]; do sleep 0.05; done
FEX=$(curl -s $B/api/v1/drills/$DID | jq -r \
  ".drill.expansions[]|select(.expansion_id==\"$EID\")|.fs_op_id")
curl -s $B/api/v1/drills/$DID | jq '.drill | {cloud_capacity_gib,pod_available_capacity_gib}'
# { "cloud_capacity_gib": 20, "pod_available_capacity_gib": 10 }
curl -s -X DELETE $B/api/v1/drills/$DID | jq '.error.code'     # FS 回执在途 -> EXPANSION_IN_PROGRESS
```

**③ 模拟第二步回执（Pod 文件系统扩容）**：成功后 Pod 可用容量才到 20：

```bash
curl -X POST $B/control/fs-expand-ops/$FEX/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"succeeded"}' >/dev/null
until [ "$(curl -s $B/api/v1/drills/$DID | jq -r \
  ".drill.expansions[]|select(.expansion_id==\"$EID\")|.state")" = completed ]; do sleep 0.05; done
curl -s $B/api/v1/drills/$DID | jq '.drill | {cloud_capacity_gib,pod_available_capacity_gib}'
# { "cloud_capacity_gib": 20, "pod_available_capacity_gib": 20 }
```

**④ 交错扩容（FS 等回执时云盘继续扩到更大目标）+ 旧回执不回退**：

```bash
# 新演练 10GiB 绑定后：E1 扩 15，云盘回执成功、FS(f1=15) 挂起
# （完整可运行版本见 scripts/expand-demo.sh Act 2）
curl -X POST $B/api/v1/drills/$DID2/expansions -H 'Content-Type: application/json' \
  -d '{"target_gib":15}'                          # -> E1 / c1
curl -X POST $B/control/expand-ops/$C1/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"succeeded"}' >/dev/null
# 等 E1 state=fs_expanding 拿到 f1 …

# E1 的 FS 还在等回执 -> 受理 E2 扩到 20：差额按“已确认云盘容量 15”算 = 5
curl -X POST $B/api/v1/drills/$DID2/expansions -H 'Content-Type: application/json' \
  -d '{"target_gib":20}' | jq '.expansion | {base_cloud_gib,reserved_gib,cloud_op_id}'
# { "base_cloud_gib": 15, "reserved_gib": 5, "cloud_op_id": "cex-..." }
# 台账：10(attempt) + 5(E1) + 5(E2) = 20；E2 云盘成功后出现 f2(目标20)

# 先回新回执 f2=成功(20)，再回旧回执 f1=成功(15)：
curl -X POST $B/control/fs-expand-ops/$F2/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"succeeded"}' >/dev/null
curl -X POST $B/control/fs-expand-ops/$F1/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"succeeded"}' >/dev/null
curl -s $B/api/v1/drills/$DID2 | jq '.drill | {cloud_capacity_gib,
  pod_available_capacity_gib}'
# 旧回执只确认它自己发起时的目标 15；Pod 可用容量保持 20，绝不回退
# { "cloud_capacity_gib": 20, "pod_available_capacity_gib": 20 }
```

**⑤ 云盘扩容失败 → 退回这笔预留**（之后可用同一目标重新提交）：

```bash
curl -X POST $B/control/expand-ops/$CEX/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"failed","error":"simulated ExpandVolume 500"}' >/dev/null
until [ "$(curl -s $B/api/v1/drills/$DID | jq -r \
  ".drill.expansions[]|select(.expansion_id==\"$EID\")|.state")" = cloud_failed ]; do sleep 0.05; done
curl -s $B/api/v1/zones | jq -c '.zones[0] | {held_gib}'   # 20 -> 10，差额 10 已退回
curl -s $B/api/v1/drills/$DID | jq '.drill | {cloud_capacity_gib,
  pod_available_capacity_gib}'                             # 仍为 10/10，云盘没变大
```

**⑥ 文件系统扩容失败 → 保留云盘容量与占用，单独重试 FS**：

```bash
curl -X POST $B/control/fs-expand-ops/$FEX/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"failed","error":"simulated resize2fs exit 1"}' >/dev/null
# expansion.state=fs_failed；cloud_capacity_gib=15、held 仍含该笔差额
curl -X POST $B/api/v1/drills/$DID/expansions/$EID/retry-fs \
  -H 'Content-Type: application/json'                      # 200，返回新的 fex op
curl -X POST $B/control/fs-expand-ops/$NEW_FEX/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"succeeded"}' >/dev/null                  # 再等 completed 即 15/15
```

不想逐条手敲时，直接 `bash scripts/expand-demo.sh`：它会按上述顺序真实打 HTTP 请求，
并对每个关键不变量做断言（交错不回退、预留退回/保留、新 fex op、409 码与步骤、
删后台账归零），全部通过时退出码 0。新 op 也支持 `/control/policy` 的
`expand_mode` / `fs_expand_mode`（`manual` 默认；`success`/`failure` + 延迟可自动回执）。

---

## 5. 并发与容量超配的验证方式

`scripts/selftest.py` Phase 1 并发向仅含 `az-a`（cap 30 / 20）的区同时提交
`cap/size + 2` 个 10GiB 请求：

- 恰好 `cap/size` 个返回 `201`（30GiB→3 个，20GiB→2 个），其余全部 `409 NO_CAPACITY`；
- 提交结束后 `held_gib == capacity_gib`，没有任何超配；
- 被受理的请求其建盘操作都还 pending——证明“建盘等待期间已占容量且同区并发受理
  不超配”。Phase 3 还验证删卷 pending 期间同区新申请被受理、删卷失败重试期间容量
  不释放、删除确认后才释放。
- Phase 7（扩容，75 项断言）验证：两步回执下 `cloud_capacity_gib` 与
  `pod_available_capacity_gib` 分别前进；受理即按差额占台账且 `occupancy` 可对账；
  同区新申请按扣除扩容预留后的余额受理（恰好吃满剩余、再多 1GiB 即 409）；云盘失败
  全额退预留；FS 失败保留云盘/占用并经 `retry-fs` 用新 fex op 成功；FS 等回执期间
  受理更大目标的第二笔扩容、旧回执晚到不回退；任意回执 pending 时 DELETE 与重复云盘
  扩容均 409 `EXPANSION_IN_PROGRESS`；终态删卷后 attempt+扩容预留全部释放。

---

## 6. 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `ZONE_CAPACITIES` | `{"az-a": 100, "az-b": 100}` | 两区容量（GiB），JSON 对象或 `az-a:20,az-b:20` |
| `CREATE_TIMEOUT_SECONDS` | `2` | 建盘等待默认超时；请求体 `create_timeout_seconds` 可覆盖（0.2–300） |
| `DELETE_RETRY_DELAY_SECONDS` | `1` | 删卷失败后重试间隔 |
| `WAIT_POLL_SECONDS` | `0.5` | 无候选区时等待容量释放的轮询间隔 |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | uvicorn 监听 |

---

## 7. 与真实 Kubernetes 的对应关系

本服务是**演练/模拟器**：不连接真实集群或云账号。`examples/k8s-statefulset.yaml`
给出了该 API 对应的真实对象形态——`StatefulSet` + `volumeClaimTemplates`（10Gi）+
`WaitForFirstConsumer` 的 `StorageClass`（`zones: az-a,az-b`）+ 区拓扑约束。
真实链路中 `app/provisioner.py` 的 supervisor/watcher 对应 provisioner 的
CreateVolume 轮询、超时换区与孤儿卷 GC；`app/simcloud.py` 的 control resolve 对应
人为注入的云盘结果，便于演练和测试。

---

## 8. 交付核对与本轮实测

### 8.1 本轮新增：已绑定 PVC 原地扩容 API（题目要求）

**改动文件：**

- `app/schemas.py`：新增 `ExpansionCreate{target_gib}`、`ExpandOpResolve`、
  `FsExpandOpResolve`；`PolicyUpdate` 增加 `expand_mode/expand_delay_seconds`、
  `fs_expand_mode/fs_expand_delay_seconds`（默认 `manual`，旧请求体不受影响）。
- `app/simcloud.py`：新增两类假云异步操作 `ExpandOperation`（`cex-...`，云盘
  ExpandVolume，成功回执才把 `Volume.size_gib` 推进到目标）与
  `FsExpandOperation`（`fex-...`，Pod 内文件系统扩容），含 start/resolve/自动策略/
  reset 清理；`GET /control/expand-ops`、`/control/fs-expand-ops` 及各自 resolve 端点。
- `app/store.py`：新增 `Expansion` 记录与 `ExpansionInProgress` 异常；`Drill` 增加
  `cloud_capacity_gib`（已确认云盘容量）与 `pod_available_capacity_gib`（Pod 可用/
  文件系统容量，单调 `max` 更新）和 `expansions[]`；台账不变量扩展为
  `held == Σ attempt 占用 + Σ active 扩容预留`，`/zones` 占用明细增加
  `kind:"expansion_reservation"` 行；新增受理（锁内校验“仅 bound、每卷至多一笔云盘
  在途、目标须大于已确认云盘、差额容量”）、云盘成功/失败迁移、FS 成功/失败迁移、
  FS 单独重试、在途回执检查；`begin_drill_deletion` 在任一步等回执时抛
  `ExpansionInProgress`（路由映射 `409 EXPANSION_IN_PROGRESS` + pending 明细）；
  删卷确认时释放该卷全部仍 active 的扩容预留。
- `app/provisioner.py`：新增 `submit_expansion` / `retry_fs_expansion` 与
  `watch_expansion_cloud`（等 cex → 失败退预留 / 成功则在锁内创建 fex）、
  `watch_fs_expansion`（等 fex → 单调确认或标记 fs_failed 保留占用）后台任务。
- `app/api.py` / `app/main.py`：新增
  `POST /api/v1/drills/{id}/expansions`（201）、
  `POST /api/v1/drills/{id}/expansions/{exp_id}/retry-fs`（200）、
  4 个 control 扩容端点；DELETE 路由区分 `EXPANSION_IN_PROGRESS`；索引与
  `/control/snapshot` 暴露新端点与新操作列表。OpenAPI 路径从 14 条增至 **20 条**。
- `scripts/selftest.py`：新增 **Phase 7（75 项断言）**，全套断言从 54 增至 **129**；
  `scripts/expand-demo.sh`：**新增**自带断言的扩容专题脚本（三幕：两步 Happy Path、
  交错+旧回执不回退、云盘失败退预留+FS 失败单独重试），并在结尾打印两步回执 curl
  速查。
- `README.md`：新增 4.8 节完整 curl 时序、模型/不变量/API 表/验证方式更新。
- `docker-compose.yml` / `Dockerfile` / `requirements.txt`：**无需改动**（新端点同属
  一个镜像；依赖未变，钉版 fastapi 0.165.0 / uvicorn 0.55.0 / pydantic 2.14.4）。

**语义对照题目逐条落实：**

| 题目要求 | 实现位置与行为 |
| --- | --- |
| 提交目标容量（GiB） | `POST /api/v1/drills/{id}/expansions {"target_gib":N}`，pydantic 校验 1–10240 |
| 详情分别查云盘容量 / Pod 可用容量 | drill 详情 `cloud_capacity_gib` 与 `pod_available_capacity_gib`；`GET /api/v1/volumes` 的 `size_gib` 即云盘容量佐证；卷号 `bound_volume_id`、`bound_zone` 不变 |
| 每卷最多一笔云盘增容在途 | 受理锁内检查该卷 `cloud_expanding` 且 cex pending；重复提交 `409 EXPANSION_IN_PROGRESS` |
| 受理按已确认云盘容量预留差额 | `reserved_gib = target - volume.size_gib`（cex 成功才更新该值），锁内 `held += reserved`，不足 `409 NO_CAPACITY` |
| 同区新申请按扣预留后余额受理 | 建盘选区与扩容共用同一 `ZoneLedger.held_gib`；`free_gib = cap - held` 已含扩容预留（Phase 7b 实测恰好吃满/再拒 1GiB） |
| 云盘失败退回这笔预留 | `confirm_expansion_cloud_failed` 置 `reservation_active=false` 并 `held -= reserved`；expansion 终态 `cloud_failed`，可重新提交 |
| 云盘确认成功后才可扩文件系统 | watcher 等 cex `succeeded` 后才 `start_fs_expand`；FS 操作的 target 等于该笔扩容目标 |
| FS 等回执时云盘可继续扩更大目标 | E1 处于 `fs_expanding` 时允许受理 E2；E2 基线取已确认云盘（含 E1 云盘成果），预留新差额 |
| FS 成功只确认发起时目标、可用容量不因旧回执回退 | `confirm_expansion_fs_succeeded` 写 `pod = max(pod, op.target_gib)`；Phase 7e 先回 20 再回 15，Pod 保持 20 |
| FS 失败保留已确认云盘容量和占用，可单独重试 | 置 `fs_failed`，不动 `cloud_capacity_gib` 与预留；`POST .../retry-fs` 新建 fex（`fs_attempts` 追加），不重发云盘 |
| 任一步等回执时删卷冲突 | `begin_drill_deletion` 检查 pending cex/fex → `409 EXPANSION_IN_PROGRESS` + `details.pending_expansions`；两个 FS 并存、重试 fex 在途同样拦截 |
| Docker Compose 启动 + 可模拟两步回执的 API 请求 | compose 配置不变（`docker compose up --build` 即含新 API）；`/control/expand-ops/{id}/resolve` 与 `/control/fs-expand-ops/{id}/resolve` 模拟两步；`scripts/expand-demo.sh` 与 4.8 节给出完整请求 |

### 8.2 本轮在沙箱内的实测结果（真实运行）

环境说明：本沙箱初始只有 Python 3.11.2、无 pip、无 Docker；我先用 get-pip 引导
用户态 pip 并按 `requirements.txt` 安装了与 Dockerfile 钉版完全一致的依赖，然后用
**与 `docker-compose.yml` 完全相同的环境变量与 CMD**
（`ZONE_CAPACITIES={"az-a":20,"az-b":20}`、`CREATE_TIMEOUT_SECONDS=2`、
`DELETE_RETRY_DELAY_SECONDS=1`、`WAIT_POLL_SECONDS=0.5`、
`python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000`）启动服务实测。

- `python3 -m compileall app scripts` 通过；`app` 导入成功，OpenAPI 列出 20 条路径；
  `docker-compose.yml` 通过 PyYAML 解析并核对了端口/环境/健康检查与 Dockerfile
  COPY 源。
- **`python3 scripts/selftest.py --spawn`**（自启 30GiB 双区临时服务）：
  **129 passed, 0 failed**（原 54 项 + 新增 Phase 7 的 75 项）。
- **`python3 scripts/selftest.py --base-url http://127.0.0.1:8000`**（对 Compose
  同款 20GiB 服务）：同样 **129 passed, 0 failed**；其中 Phase 7e 交错链
  10→E1 15（FS 挂起）→E2 20 恰好打满 az-a 20GiB 上限，验证了差额链式预留与
  不超配。
- **`bash scripts/expand-demo.sh`**：退出码 **0**，三幕全部断言通过——
  Act 1 两步 Happy Path（受理 held=20、两次删卷 409、重复扩容 409、cex 后
  cloud=20/pod=10、fex 后双 20、删后 held=0）；Act 2 交错（E2 基线 15/预留 5、
  E3 与删卷 409、f2(20) 先成、f1(15) 旧回执晚到后 Pod 仍为 20、卷号
  `vol-fd27ce7bdfb8 @ az-a` 不变、删后台账归零）；Act 3（cex 失败后 held 20→10
  且 `reservation_active=False`、重新受理再预留、fex 失败后 cloud=15/held=15/
  fs_failures=1、retry-fs 产生新 fex 且在途删卷 409、重试成功 pod=15、收尾归零）。
- 回归：**`bash scripts/demo.sh`** 退出码 0，原“换区→绑 az-b→旧卷迟到→自动删→
  台账归还”与删卷失败重试链路全部照旧通过；旧 54 项自测在改动后两次全绿。
- 额外验证了新自动策略：`PUT /control/policy` 设 `expand_mode=success`、
  `fs_expand_mode=success` 时扩容无需手动回执即自动 `completed`（10→17 双容量确认）；
  `expand_mode=failure` 时自动云盘失败并退预留（held 回到 17）。
- 服务日志无 traceback / 未捕获异常；仅有预期的 `LATE volume ...` 与
  `filesystem ... failed ... FS retry available` WARNING（脚本主动注入的失败）。

### 8.3 基线能力（第 1 轮交付，仍然有效）

完整 FastAPI 服务、两个容量上限 AZ、锁内原子记账并发不超配、超时换区只绑新卷、
旧迟到卷自动删除（失败重试）且确认后才归还容量、建盘/删卷在途同区可受理、
`/control` 全套控制端点 + 自动策略 + 一键 late-switch 场景 + reset/snapshot、
Dockerfile/compose/requirements、`demo.sh` / `jsonpath.py` / `selftest.py`、
K8s StatefulSet 示例与本 README。基线实测（54 项断言、demo.sh、并发恰好受理数）
记录在 git 初始归档对应的上一版 README 中，本轮回归未破坏。

### 8.4 未完成 / 本环境限制（如实说明）

- 本沙箱**没有 `docker` / `docker compose` 可执行文件、没有 Docker daemon/socket，
  也无 root/ sudo 与 rootless 容器工具**，因此未能在此处真正执行
  `docker compose up --build`；已用与镜像内相同的 Python 3.11 + 钉版依赖、
  Compose 同款环境变量与 uvicorn CMD 在宿主机完成等价启动和全部 HTTP 实测，
  Compose YAML 已解析校验。在有 Docker 的机器上 `docker compose up --build` 后
  运行 `bash scripts/expand-demo.sh` 与
  `python3 scripts/selftest.py --base-url http://127.0.0.1:8000` 即可复现。
  （若构建时拉 PyPI 失败，可配置内网镜像或放宽 `requirements.txt`。）
- 这是**进程内模拟**：没有对接真实 Kubernetes API / 云盘 / 节点文件系统；
  `fex` 回执对应 `resize2fs`/`xfs_growfs` 的模拟，K8s 清单未在集群 apply。
- 扩容仅支持**单调增大**（`target_gib` 必须严格大于已确认云盘容量，否则 400）；
  未实现缩容、扩容中变更目标/取消、扩容速率限制、鉴权与多副本（状态与后台任务
  依赖单进程 asyncio 锁，Compose 固定单副本；内存状态 reset/重启即清空）。
- `scripts/expand-demo.sh` 依赖 `curl` 与 `python3`（JSON 提取用仓库自带
  `jsonpath.py`，`jq` 仅用于美化）；Windows 原生 shell 需在 WSL/容器内运行。

### 8.5 复现实验的最短命令

```bash
# 终端 A（有 Docker 时；本轮新 API 已包含在镜像中）
docker compose up --build
# 终端 B
bash scripts/demo.sh           # 原有供盘换区/迟到清理演示（回归）
bash scripts/expand-demo.sh     # 本轮：扩容交错 + 两步回执 + 失败重试（自带断言）
python3 scripts/selftest.py --base-url http://127.0.0.1:8000   # 129 项全量断言
```

无 Docker 时（两个终端；本轮实测即用此法，环境变量与 compose 一致）：

```bash
# 终端 A
python3 -m pip install --user -r requirements.txt   # 沙箱中需先 bootstrap pip
ZONE_CAPACITIES='{"az-a": 20, "az-b": 20}' \
CREATE_TIMEOUT_SECONDS=2 DELETE_RETRY_DELAY_SECONDS=1 WAIT_POLL_SECONDS=0.5 \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
# 终端 B
bash scripts/expand-demo.sh
python3 scripts/selftest.py --base-url http://127.0.0.1:8000
# 或完全自包含、自动启停临时服务（30GiB 双区）：
python3 scripts/selftest.py --spawn
```
