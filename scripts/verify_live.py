#!/usr/bin/env python3
"""对已启动的演练栈（Docker Compose 或 run_local.sh）做「钉版观测」黑盒验收。

前提：`docker compose up --build -d`（或 `bash scripts/run_local.sh`），
API 在 http://127.0.0.1:8000。本脚本纯标准库，只走 HTTP，不依赖伪采集器：

  1. reset → 生成标准方案 → 确认改道（v1→v2，桶5 P1→P3）；
  2. 确认后立即 GET /api/probe/observations：current_check.state 必须是 pending
     （新表尚未核对），last_round 为空；
  3. POST /api/probe/round：响应必须带 table_version=2，12/12 匹配，桶5 实际 P3；
  4. 再 GET observations：current_check.state=completed 且指向本轮 round_id；
  5. 制造一次确认失败（方案生成后改桶1速率→150，再 confirm → 409，版本仍 v2），
     observations 中 v2 的既有核对结果（同一 round_id、12/12）照常可查；
  6. 校验 /docs 与 /openapi.json 可访问、新轮次接口存在。

用法：
  python3 scripts/verify_live.py
  BASE_URL=http://localhost:8000 python3 scripts/verify_live.py
实录写入 artifacts/live-race-walkthrough.txt。
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
TRANSCRIPT = ROOT / "artifacts" / "live-race-walkthrough.txt"
BASE = os.getenv("BASE_URL", "http://127.0.0.1:8000").rstrip("/")


class Tee:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.fh = path.open("w", encoding="utf-8")

    def log(self, msg: str = "") -> None:
        print(msg, flush=True)
        self.fh.write(msg + "\n")
        self.fh.flush()

    def close(self) -> None:
        self.fh.close()


def request(
    method: str, path: str, body: Optional[Dict[str, Any]] = None, timeout: float = 30.0
) -> Tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}
    except urllib.error.URLError as exc:
        raise RuntimeError(f"无法连接 {BASE}{path}: {exc.reason}") from None


def wait_health(log: Tee) -> None:
    for _ in range(60):
        try:
            status, data = request("GET", "/healthz", timeout=2)
            if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
                log(f"[健康检查] ok，当前表 v{data.get('table_version')}，targets={data.get('egress_targets')}")
                return
        except RuntimeError:
            pass
        time.sleep(0.5)
    raise SystemExit(f"服务在 {BASE} 未就绪：请先 docker compose up --build -d 或 bash scripts/run_local.sh")


def main() -> int:
    tee = Tee(TRANSCRIPT)
    log = tee.log
    failures: List[str] = []

    def check(cond: bool, name: str, detail: str = "") -> None:
        log(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  {detail}" if not cond else ""))
        if not cond:
            failures.append(name)

    log("=" * 78)
    log("钉版观测黑盒验收（对已运行的 Compose / 本地栈）")
    log(f"BASE_URL={BASE}  时间={datetime.now().isoformat(timespec='seconds')}")
    log(f"实录={TRANSCRIPT}")
    log("=" * 78)

    wait_health(log)

    try:
        with urllib.request.urlopen(BASE + "/docs", timeout=5) as resp:
            docs_ok = resp.status == 200 and b"ECMP" in resp.read()
        check(docs_ok, "/docs Swagger UI 可访问（在浏览器打开 {}/docs 可逐项 Try it out）".format(BASE))
        status, spec = request("GET", "/openapi.json")
        paths = set(spec.get("paths", {})) if isinstance(spec, dict) else set()
        check(status == 200 and {"/api/probe/round", "/api/probe/observations",
                                 "/api/probe/rounds", "/api/probe/rounds/{round_id}"} <= paths,
              "OpenAPI 含钉版轮次与观测接口")

        status, state = request("POST", "/api/reset")
        check(status == 200 and state["table_version"] == 1, "reset 回种子 v1")

        status, plan = request("POST", "/api/plans", {"label": "live-walkthrough"})
        check(status == 200 and plan.get("feasible") and
              [m["bucket_id"] for m in plan["trial"]["rerouted_buckets"]] == [5],
              "标准方案：桶 5 P1→P3")
        pid = plan["plan_id"]

        status, confirmed = request("POST", f"/api/plans/{pid}/confirm")
        check(status == 200 and confirmed.get("applied") and confirmed.get("table_version") == 2,
              "确认改道成功，表版本 1→2")

        # —— 改道刚生效：观测必须显示新表尚未核对 ——
        status, obs = request("GET", "/api/probe/observations")
        cc = obs.get("current_check", {})
        log(f"  改道后立即观测: current_table_version={obs.get('current_table_version')} "
            f"state={cc.get('state')} round_id={cc.get('round_id')}")
        check(obs.get("current_table_version") == 2, "observations.current_table_version=2")
        check(cc.get("state") == "pending" and cc.get("round_id") is None,
              "新表 v2 尚未核对（state=pending）", json.dumps(cc, ensure_ascii=False)[:200])
        check(obs.get("last_round") == [], "pending 时 last_round=[]（不返回旧表矩阵）")

        # —— 对新表发一轮真实 UDP 探测 ——
        status, rnd = request("POST", "/api/probe/round", {"wait_seconds": 5.0})
        check(status == 200, "POST /api/probe/round 200")
        log(f"  新表轮次: round_id={rnd.get('round_id')} table_version=v{rnd.get('table_version')} "
            f"changed_mid_round={rnd.get('table_changed_during_round')} "
            f"回执={rnd.get('receipted')}/{rnd.get('total')} 匹配={rnd.get('matched')}")
        check(rnd.get("table_version") == 2, "轮次响应携带所用版号 table_version=2")
        check(rnd.get("table_changed_during_round") is False, "本轮期间未再换表")
        check(rnd.get("all_matched") is True and rnd.get("matched") == 12,
              "新表轮 12/12 全部匹配",
              json.dumps([r for r in rnd.get("rows", []) if not r.get("matched")], ensure_ascii=False))
        row5 = next((r for r in rnd["rows"] if r["bucket_id"] == 5), None)
        check(row5 and row5["expected_port"] == "P3" and row5["observed_port"] == "P3",
              "桶 5 按新表期望/实际均为 P3", str(row5))
        rid = rnd["round_id"]

        status, obs = request("GET", "/api/probe/observations")
        cc = obs.get("current_check", {})
        log(f"  探测后观测: state={cc.get('state')} round_id={cc.get('round_id')} "
            f"matched={cc.get('matched')}/{cc.get('total')}")
        check(cc.get("state") == "completed" and cc.get("round_id") == rid,
              "新表探测结束后观测给出 completed 结果且指向本轮", json.dumps(cc, ensure_ascii=False)[:200])
        check(cc.get("matched") == 12 and cc.get("all_matched") is True, "当前 v2 核对结果 12/12 一致")
        check(len(obs.get("last_round", [])) == 12, "last_round 为当前 v2 的 12 行矩阵")
        check(any(r.get("round_id") == rid and r.get("table_version") == 2 for r in obs.get("rounds", [])),
              "轮次历史含 v2 本轮")

        # —— 确认失败：当前表既有结果照常可查 ——
        status, plan2 = request("POST", "/api/plans", {"label": "live-stale"})
        check(status == 200 and plan2.get("base_table_version") == 2, "在 v2 上生成后续方案")
        status, _ = request("PUT", "/api/buckets/1/rate", {"rate_mbps": 150})
        check(status == 200, "方案生成后桶 1 速率改为 150（制造复核失败）")
        status, rejected = request("POST", f"/api/plans/{plan2['plan_id']}/confirm")
        detail = rejected.get("detail", rejected)
        check(status == 409 and detail.get("applied") is False, "陈旧方案确认 409 且 applied=false")
        status, state = request("GET", "/api/state")
        check(state["table_version"] == 2 and state["active_table"]["5"] == "P3",
              "确认失败后在用表仍为 v2（桶5=P3）")
        status, obs = request("GET", "/api/probe/observations")
        cc = obs.get("current_check", {})
        check(cc.get("state") == "completed" and cc.get("round_id") == rid and cc.get("matched") == 12,
              "确认失败后 v2 的 R 轮核对结果原样可查",
              json.dumps({k: cc.get(k) for k in ("state", "round_id", "matched")}, ensure_ascii=False))
        status, detail_round = request("GET", f"/api/probe/rounds/{rid}")
        check(status == 200 and detail_round.get("table_version") == 2, "GET /api/probe/rounds/{id} 可查")

        # 恢复种子，方便 /docs 演示者从头操作
        request("POST", "/api/reset")
        log("\n[收尾] 已 POST /api/reset 恢复种子基线，可直接在 /docs 按 README 流程演示。")
    except RuntimeError as exc:
        check(False, "脚本执行", str(exc))

    log("\n" + "=" * 78)
    if failures:
        log(f"黑盒验收结果：{len(failures)} 项失败：{failures}")
        tee.close()
        return 1
    log("黑盒验收结果：全部断言通过 ✔（pending→completed 状态机、钉版号、失败保留结果、/docs 契约）")
    log(f"实录: {TRANSCRIPT}")
    log("=" * 78)
    tee.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
