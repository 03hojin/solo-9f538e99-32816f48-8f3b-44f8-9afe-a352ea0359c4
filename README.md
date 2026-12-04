# ECMP 哈希桶改道本地演练台（FastAPI + Docker Compose）

一条 ECMP 上联口超载，需要把部分哈希桶流量改到另外两口。本项目在本机用 FastAPI 做完整演练：

- 预置 **3 个上联口 P1/P2/P3** 与 **最多 12 个哈希桶（桶号 1–12）** 的转发表，**每桶只走一口**；
- 在 `/docs`（Swagger UI）或内置演练台 `/` 录入**各桶实测速率**、**三口容量**、**改道流量上限**，全部为**整数 Mbps**；
- 求解同时满足「三口容量 + 改道上限」的整表试排，给出每口预计负载与改道流量；
- 确认时按**最新速率 + 当前在用表**重新复核：通过才**整表原子生效**；无解或复核失败一律**沿用在用表**并给出原因；
- 发送**带桶号的本地 UDP 探测包**（`ECMP-PROBE-V1 bucket=n nonce=…`），由三个出口采集器实际收包并回执，核对每个桶的真实出口；
- **探测轮按版钉死**：每轮在开始时锁定同一版在用表（表版本号 + 12 桶→口快照）再发包与核对；网管即使在一轮发包/等回执期间确认改道，该轮仍返回**同一版表的结果和所用版号**（`table_version`），不会一轮混用两张表却报全匹配；
- **观测按当前表版本给状态**：改道刚生效时 `/api/probe/observations` 的 `current_check.state=pending`（新表尚未核对），同版探测轮结束后才给 `completed` 矩阵；旧轮晚完成只归档到自己的版本，不改写当前表核对状态；确认失败时当前表已有结果照常可查。
- 提供可一键启动的 **Docker Compose** 环境（1 个 API + 3 个 UDP 出口采集器）。

> 详细实现说明、本机实测记录与待补项见 [`docs/交付报告.md`](docs/交付报告.md)；
> 端到端试跑实录见 [`docs/demo-transcript.txt`](docs/demo-transcript.txt)（运行 `scripts/run_demo.py`
> 会重新生成到 `artifacts/demo-transcript.txt`，两份内容一致）。

---

## 1. 快速开始（Docker Compose，推荐）

要求：Docker Engine 20.10+ 与 Docker Compose v2（`docker compose`）。

```bash
cd /workspace
docker compose up --build -d
# 查看状态
docker compose ps
docker compose logs -f app
```

启动后：

| 入口 | 地址 | 说明 |
|---|---|---|
| 可视化演练台 | http://localhost:8000/ | 填表、生成试排、确认、UDP 核对、审计 |
| Swagger 文档 | http://localhost:8000/docs | 所有接口可直接 Try it out |
| OpenAPI | http://localhost:8000/openapi.json | 接口契约 |
| 健康检查 | http://localhost:8000/healthz | 含目标采集器地址 |

三个出口采集器在 Compose 网络内分别为 `egress-p1:9100`、`egress-p2:9100`、`egress-p3:9100`（UDP），
并把宿主机 UDP 端口 `9101/9102/9103` 分别映射到 P1/P2/P3，可用手工探测脚本直连：

```bash
python3 scripts/udp_probe.py --host 127.0.0.1 --port 9101 --bucket 5   # 直打 P1 采集器
docker compose logs egress-p1            # 能看到 “✔ 收到带桶号探测包 bucket=…”
docker compose exec egress-p1 sh -c 'cat /var/log/ecmp-egress/receipts_P1.jsonl | tail'
```

可选：`cp .env.example .env` 后修改 `APP_PORT` / `EGRESS_Px_PORT` / `PROBE_INTERNAL_TOKEN`。

停止并清理：

```bash
docker compose down              # 保留命名卷中的状态与收包日志
docker compose down -v           # 连同状态卷、采集日志卷一起删除（回到全新种子）
```

## 2. 本机直跑（无 Docker 时）

需要 Python 3.11+（依赖见 `requirements.txt`）：

```bash
python3 -m pip install -r requirements.txt          # 如遇 PEP 668：加 --user --break-system-packages
bash scripts/run_local.sh                           # 启动 3 个采集器(9101-9103) + uvicorn(8000)
```

另开一个终端跑端到端演练（三场景 + 断言，自动写实录）：

```bash
python3 scripts/run_demo.py                         # 默认 http://127.0.0.1:8000
# 对 Docker 映射端口运行同样适用：
BASE_URL=http://127.0.0.1:8000 python3 scripts/run_demo.py
```

单元/接口测试（求解器仅需标准库；API 测试需要 `httpx`，缺失时自动跳过）：

```bash
python3 -m unittest discover -s tests -v
```

## 3. 预置基线与标准解

种子数据（`app/store.py:seed_state`，可随时 `POST /api/reset` 恢复）：

| 桶 | 速率 | 在用出口 |
|---|---|---|
| 1–5 | 各 100 Mbps | **P1**（P1 负载 500，容量 400 → 超载 100） |
| 6–9 | 各 100 Mbps | P2（负载 400，容量 600） |
| 10–12 | 各 100 Mbps | P3（负载 300，容量 600） |

改道流量上限 **300 Mbps**。求解器的确定性最优解为：

> **把桶 5（100 Mbps）从 P1 改到 P3** —— 改道流量 100 ≤ 300；
> 生效后 P1=400、P2=400、P3=400，三口全部满足容量且负载均衡。

## 4. 典型 API 操作（也可全部在 /docs 点选）

```bash
# 1) 录入各桶实测速率（整数 Mbps；单桶也可用 PUT /api/buckets/5/rate）
curl -X POST http://localhost:8000/api/buckets/rates \
  -H 'Content-Type: application/json' \
  -d '{"rates":{"1":100,"2":100,"3":100,"4":100,"5":100,"6":100,"7":100,"8":100,"9":100,"10":100,"11":100,"12":100}}'

# 2) 填写三口容量与改道上限
curl -X PUT http://localhost:8000/api/constraints \
  -H 'Content-Type: application/json' \
  -d '{"capacities_mbps":{"P1":400,"P2":600,"P3":600},"reroute_cap_mbps":300}'

# 3) 生成试排表（无解时 feasible=false 并带量化诊断）
curl -X POST http://localhost:8000/api/plans -H 'Content-Type: application/json' -d '{}'

# 4) 确认前按最新数据复核（不生效）
curl -X POST http://localhost:8000/api/plans/<plan_id>/verify

# 5) 确认：通过 -> 200 整表生效（表版本+1）；失败 -> 409 且在用表不变
curl -X POST http://localhost:8000/api/plans/<plan_id>/confirm

# 6) 发一轮带桶号 UDP 探测并拿回“期望出口 vs 实际收到出口”矩阵
#    响应含 round_id / table_version（本轮钉住的表版本）/ table_snapshot /
#    current_table_version / table_changed_during_round；轮内换表也只按钉版核对
curl -X POST http://localhost:8000/api/probe/round \
  -H 'Content-Type: application/json' -d '{"wait_seconds":4}'

# 7) 观测：current_table_version + current_check.state
#    pending=当前新表尚未核对；running=同版轮进行中；completed=含该轮 12 行矩阵
curl http://localhost:8000/api/probe/observations
# 轮次历史与单轮详情（每轮带 table_version / table_snapshot / 迟到回执）
curl http://localhost:8000/api/probe/rounds
curl http://localhost:8000/api/probe/rounds/rnd_xxxxxxxxxxxx

# 8) 审计 / 重置
curl http://localhost:8000/api/audit?limit=50
curl -X POST http://localhost:8000/api/reset
```

> **交错场景自测**（发包与确认交错、旧回执迟到、确认失败）：
> - 对已启动的 Compose/本地栈做黑盒状态机验收：`python3 scripts/verify_live.py`
>   （实录 `artifacts/live-race-walkthrough.txt`，23 项断言全过）；
> - 确定性交错自测（脚本自拉真实 uvicorn + 可延迟回执的 UDP 采集器，覆盖
>   「旧轮等回执时确认改道 → 旧轮按 v1 定稿、观测仍显示 v2 pending → 新轮用 v2 →
>   确认失败保留 v2 结果」）：`python3 scripts/verify_race.py`
>   （实录 `artifacts/race-verification.txt`，41 项断言全过）；
> - 单元/接口回归：`python3 -m unittest discover -s tests -v`（20 个测试，
>   含 `tests/test_probe_race.py` 的「第 4 包后确认换表」钉版回归）。

## 5. 目录结构

```
/workspace
├── app/
│   ├── main.py            # FastAPI 路由、确认/复核、探测轮编排、静态页
│   ├── model.py          # 常量(3口/12桶) 与 StrictInt 请求模型
│   ├── solver.py          # 3^12 DFS 求解、选优、最新数据复核、无解诊断
│   ├── store.py           # 状态/版本/审计/方案/回执聚合 + JSON 持久化
│   ├── probe.py           # UDP 报文编解码与发送、出口目标配置
│   └── static/index.html  # 零依赖中文演练台
├── services/
│   └── egress_collector.py  # 出口 UDP 采集器（收包→JSONL→HTTP 回调，纯标准库）
├── scripts/
│   ├── run_local.sh      # 本机一键启动（3 采集器 + API）
│   ├── run_demo.py        # 三场景端到端试跑 + 断言 + 实录
│   ├── verify_live.py     # 对已启动栈（Compose/本地）的钉版观测黑盒验收
│   ├── verify_race.py     # 发包/确认交错 + 旧回执迟到 + 确认失败的确定性自测
│   └── udp_probe.py      # 手工带桶号 UDP 探测 CLI
├── tests/
│   ├── test_solver.py    # 求解/复核单元测试（标准库）
│   ├── test_api.py       # FastAPI 接口测试（有 httpx 时运行）
│   └── test_probe_race.py# 探测轮钉版/观测状态机回归（真实临时 UDP 端口）
├── docs/交付报告.md        # 实现 / 实测 / 待补项（含本轮钉版修复专章）
├── docs/demo-transcript.txt # 三场景端到端试跑实录快照
├── docs/race-verification.txt   # 交错自测实录（41 断言）
├── docs/live-race-walkthrough.txt # 对运行栈的黑盒验收实录（23 断言）
├── docs/bug-before-fix.txt      # 修复前旧代码复现证据
├── artifacts/demo-transcript.txt  # run_demo.py 最新一次实录输出
├── Dockerfile             # 同一镜像：app 与 collector 两种命令
├── docker-compose.yml     # app + egress-p1/p2/p3 + 卷 + 健康检查
├── .env.example
└── requirements.txt
```

## 6. 规则要点（与需求逐条对应）

1. **每桶只走一口**：分配是 12 个桶到 `{P1,P2,P3}` 的完整映射，求解器枚举整表，不允许一桶多口。
2. **整数 Mbps**：速率/容量/上限全部使用 Pydantic `StrictInt`（`100.5`、`true` 均 422 拒绝），接口文档标明单位。
3. **双硬约束**：`Σ速率(assigned→p) ≤ 容量[p]`；`Σ速率(b: 新表≠在用表) ≤ 改道上限`。
4. **有解才给试排**：返回完整试排表、各口预计负载/利用率/余量、改道明细分项与合计；无解返回 `feasible:false` 和量化诊断（总容量缺口或最小改道流量 vs 上限）。
5. **确认时二次复核**：`/confirm` 在同一把锁内用**当前最新速率与当前在用表**重算两条硬约束；任一不过返回 409 与原因，**不替换**在用表；通过则整表替换、版本号 +1、写审计。
6. **UDP 实证与轮次钉版**：探测包携带桶号与 nonce；每轮在 `Store.start_round` 锁内钉住 `table_version` 与该版 `{桶: 出口}` 快照，轮内所有包按快照选口发送（`app/main.py:probe_round`）；采集器真实 `recvfrom` 后写 `receipts_Px.jsonl` 并回调；轮定稿按钉版快照逐桶核对，响应含 `round_id/table_version/table_snapshot/current_table_version/table_changed_during_round`。`GET /api/probe/observations` 以**当前表版本**为锚返回 `current_check.state`（`pending/running/completed`）与当前版矩阵；每版核对槽 `table_checks[version]` 只由该版轮次定稿写入，旧轮晚完成或旧回执迟到都不能改写当前表状态；确认失败不触碰探测状态，当前版结果照常可查。另有 `GET /api/probe/rounds` 与 `/api/probe/rounds/{round_id}` 审计每轮所用版号与明细。
