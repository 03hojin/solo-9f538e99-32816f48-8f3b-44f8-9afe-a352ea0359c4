#!/usr/bin/env python3
"""探测轮「钉版 + 观测状态机」交错自测（真实进程 / 真实 UDP / 真实 HTTP 回调）。

与 tests/test_probe_race.py 的区别：本脚本拉起**真实的 uvicorn 进程**
（与 Docker Compose 中 app 同款启动方式 `python -m uvicorn app.main:app`），
并在脚本进程内运行 3 个**可控制回执时延的伪出口采集器**（真实 UDP recvfrom，
再以 HTTP 回调 /api/internal/probe-receipt），确定性复现题目点名的三类交错：

  场景 1 发包/等待回执与确认改道交错：
      R1（钉 v1，wait=6s）发出 12 包后，采集器把回执延迟 ~2.5s；
      脚本趁 R1 等回执时确认标准改道（v1→v2）；
      断言 R1 仍返回 v1 结果与版号、table_changed_during_round=true、12/12 匹配；
      观测接口在确认后立即显示 v2=pending，R1 晚定稿后仍是 v2=pending
      （旧轮不能改写当前表核对状态）；迟到回执全部落库为证据。
  场景 2 确认成功后发起的 R2 用新表 v2：12/12 匹配，桶 5 实际由 P3 收到；
      观测接口 v2=completed 且指向 R2。
  场景 3 确认失败：在 v2 已核对的前提下，生成方案后把桶 1 速率改为 150，
      旧方案确认 409、版本仍 v2；观测接口中 R2 的核对结果照常可查。
  附加：/docs 与 /openapi.json 可访问，新接口已在契约中。

用法：
  python3 scripts/verify_race.py                 # 自动拉起本机 uvicorn + 伪采集器
  RACE_API_PORT=18000 python3 scripts/verify_race.py
实录写入 artifacts/race-verification.txt，uvicorn 日志写入 artifacts/race-uvicorn.log。
纯标准库编写（被测服务依赖 fastapi/uvicorn，需已按 requirements.txt 安装）。
"""
from __future__ import annotations

import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
TRANSCRIPT = ROOT / "artifacts" / "race-verification.txt"
UVICORN_LOG = ROOT / "artifacts" / "race-uvicorn.log"

API_PORT = int(os.getenv("RACE_API_PORT", "18000"))
COLLECTOR_PORTS = {
    "P1": int(os.getenv("RACE_P1_PORT", "19101")),
    "P2": int(os.getenv("RACE_P2_PORT", "19102")),
    "P3": int(os.getenv("RACE_P3_PORT", "19103")),
}
TOKEN = os.getenv("RACE_TOKEN", "race-verify-token")
BASE = f"http://127.0.0.1:{API_PORT}"
PORT_IDS = ("P1", "P2", "P3")
PACKET_RE = re.compile(
    r"ECMP-PROBE-V1\s+bucket=(\d+)\s+nonce=([0-9A-Za-z\-]+)\s+ts=(\d+)"
)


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
    method: str, path: str, body: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None, timeout: float = 30.0,
) -> Tuple[int, Any]:
    url = BASE + path
    data = None
    hdrs = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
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
        raise RuntimeError(f"无法连接 {url}: {exc.reason}") from None


# ---------------------------------------------------------------- 伪采集器

class DelayedCollectors:
    """3 个真实 UDP 监听；收包后按共享 delay 策略延迟 HTTP 回调。"""

    def __init__(self) -> None:
        self.socks: Dict[str, socket.socket] = {}
        self.threads: List[threading.Thread] = []
        self.stop_event = threading.Event()
        self.delay = 0.0
        self.events: List[Dict[str, Any]] = []
        self._lock = threading.Lock()

    def start(self) -> None:
        for port_id, listen_port in COLLECTOR_PORTS.items():
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", listen_port))
            except OSError as exc:
                raise SystemExit(
                    f"伪采集器 UDP {listen_port}（{port_id}）绑定失败: {exc}；"
                    f"可用 RACE_P{port_id}_PORT 环境变量换端口"
                ) from None
            sock.settimeout(0.2)
            self.socks[port_id] = sock
            t = threading.Thread(target=self._serve, args=(port_id, sock), daemon=True)
            t.start()
            self.threads.append(t)

    def set_delay(self, seconds: float) -> None:
        self.delay = float(seconds)

    def received_count(self) -> int:
        with self._lock:
            return len(self.events)

    def events_snapshot(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self.events)

    def _serve(self, port_id: str, sock: socket.socket) -> None:
        while not self.stop_event.is_set():
            try:
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            text = data.decode("utf-8", errors="replace").strip()
            match = PACKET_RE.search(text)
            if not match:
                continue
            event = {
                "port_id": port_id,
                "bucket_id": int(match.group(1)),
                "nonce": match.group(2),
                "ts_ms": int(match.group(3)),
                "peer": f"{addr[0]}:{addr[1]}",
                "recv_at": time.time(),
            }
            with self._lock:
                self.events.append(event)
            threading.Thread(target=self._deliver, args=(event,), daemon=True).start()

    def _deliver(self, event: Dict[str, Any]) -> None:
        delay = self.delay
        if delay > 0:
            time.sleep(delay)
        body = {
            "port_id": event["port_id"],
            "bucket_id": event["bucket_id"],
            "nonce": event["nonce"],
            "collector_ts_ms": event["ts_ms"],
            "raw": f"ECMP-PROBE-V1 bucket={event['bucket_id']} nonce={event['nonce']} ts={event['ts_ms']}",
        }
        req = urllib.request.Request(
            BASE + "/api/internal/probe-receipt",
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "X-Probe-Token": TOKEN,
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                resp.read()
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            print(f"[fake-egress {event['port_id']}] 回调失败 nonce={event['nonce'][:8]}: {exc}",
                  flush=True)

    def stop(self) -> None:
        self.stop_event.set()
        for sock in self.socks.values():
            try:
                sock.close()
            except OSError:
                pass


# ---------------------------------------------------------------- uvicorn 进程

def start_uvicorn() -> subprocess.Popen:
    state_dir = Path(tempfile.mkdtemp(prefix="ecmp-race-state-"))
    env = dict(os.environ)
    env.update(
        {
            "ECMP_STATE_FILE": str(state_dir / "state.json"),
            "PROBE_INTERNAL_TOKEN": TOKEN,
            "EGRESS_TARGETS": json.dumps(
                {p: f"127.0.0.1:{COLLECTOR_PORTS[p]}" for p in PORT_IDS},
                ensure_ascii=False,
            ),
            "PYTHONPATH": str(ROOT) + (os.pathsep + env.get("PYTHONPATH", "") if env.get("PYTHONPATH") else ""),
            "PYTHONUNBUFFERED": "1",
        }
    )
    UVICORN_LOG.parent.mkdir(parents=True, exist_ok=True)
    log_fh = UVICORN_LOG.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(API_PORT)],
        cwd=str(ROOT),
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        preexec_fn=os.setsid if hasattr(os, "setsid") else None,
    )
    return proc


def wait_health(log: Tee, proc: subprocess.Popen) -> Dict[str, Any]:
    for _ in range(80):
        if proc.poll() is not None:
            tail = UVICORN_LOG.read_text(encoding="utf-8", errors="replace")[-3000:]
            raise SystemExit(f"uvicorn 提前退出 code={proc.returncode}，日志尾部:\n{tail}")
        try:
            status, data = request("GET", "/healthz", timeout=2.0)
            if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
                return data
        except RuntimeError:
            pass
        time.sleep(0.5)
    raise SystemExit(f"服务在 {BASE} 未就绪，见 {UVICORN_LOG}")


def wait_until(predicate, timeout: float, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


# ---------------------------------------------------------------- 主流程

def main() -> int:
    tee = Tee(TRANSCRIPT)
    log = tee.log
    failures: List[str] = []

    def check(cond: bool, name: str, detail: str = "") -> None:
        if cond:
            log(f"  [PASS] {name}")
        else:
            log(f"  [FAIL] {name}  {detail}")
            failures.append(name)

    log("=" * 78)
    log("探测轮钉版 / 观测状态机 —— 交错自测（真实 uvicorn + 真实 UDP 伪采集器）")
    log(f"时间={datetime.now().isoformat(timespec='seconds')}  BASE={BASE}")
    log(f"采集器 UDP={COLLECTOR_PORTS}  令牌={TOKEN}")
    log(f"实录={TRANSCRIPT}  uvicorn 日志={UVICORN_LOG}")
    log("=" * 78)

    collectors = DelayedCollectors()
    proc: Optional[subprocess.Popen] = None
    try:
        collectors.start()
        log(f"[准备] 3 个伪出口采集器已在 {COLLECTOR_PORTS} 监听 UDP")
        proc = start_uvicorn()
        health = wait_health(log, proc)
        log(f"[健康检查] /healthz v{health['table_version']} targets={health['egress_targets']}")

        # /docs 与 OpenAPI 契约先验
        try:
            with urllib.request.urlopen(BASE + "/docs", timeout=5) as resp:
                docs_html = resp.read().decode("utf-8", errors="replace")
            check(resp.status == 200 and "ECMP" in docs_html, "Docker 等价栈 /docs Swagger UI 可访问（HTTP 200）")
            status, openapi = request("GET", "/openapi.json")
            paths = set(openapi.get("paths", {}).keys()) if isinstance(openapi, dict) else set()
            check(status == 200 and "/api/probe/round" in paths
                  and "/api/probe/observations" in paths
                  and "/api/probe/rounds" in paths
                  and "/api/probe/rounds/{round_id}" in paths,
                  "OpenAPI 包含 /api/probe/round、/observations、/rounds、/rounds/{id}",
                  str(sorted(p for p in paths if "probe" in p)))
        except RuntimeError as exc:
            check(False, "/docs 与 openapi 检查", str(exc))

        # 回到种子基线
        status, seed = request("POST", "/api/reset")
        check(status == 200 and seed["table_version"] == 1, "POST /api/reset 恢复种子 v1")
        v1_table = {int(k): v for k, v in seed["active_table"].items()}
        check(v1_table[5] == "P1", "种子 v1：桶 5 在 P1")

        # 标准改道方案（桶5 P1→P3），先不确认
        status, plan = request("POST", "/api/plans", {"label": "race-interleave"})
        check(status == 200 and plan.get("feasible"), "生成标准改道方案（桶5 P1→P3）",
              json.dumps(plan.get("diagnostics"), ensure_ascii=False))
        pid = plan["plan_id"]

        # ------------------------------------------------------------ 场景 1
        log("\n" + "-" * 78)
        log("场景 1：旧轮 R1 等回执期间确认改道（回执人为延迟 2.5s）")
        log("-" * 78)
        collectors.set_delay(2.5)
        r1_holder: Dict[str, Any] = {}

        def run_r1() -> None:
            r1_holder["result"] = request("POST", "/api/probe/round",
                                         {"wait_seconds": 6.0}, timeout=30.0)

        t_r1 = threading.Thread(target=run_r1, daemon=True)
        t_r1.start()

        got_all = wait_until(lambda: collectors.received_count() >= 12, timeout=10)
        check(got_all, "R1 的 12 个 UDP 包已被伪采集器真实收到（发送阶段完成）",
              f"events={collectors.received_count()}")
        time.sleep(0.4)  # 确保 R1 已进入等回执轮询

        # 趁旧轮等回执时确认改道
        status, confirm = request("POST", f"/api/plans/{pid}/confirm")
        check(status == 200 and confirm.get("applied") is True,
              "旧轮等待期间确认改道成功", f"HTTP {status} {json.dumps(confirm, ensure_ascii=False)[:300]}")
        check(confirm.get("table_version") == 2, "表版本 1 → 2", str(confirm.get("table_version")))

        # 改道刚生效：观测接口必须显示新表 v2 尚未核对
        status, obs_pending = request("GET", "/api/probe/observations")
        cc = obs_pending.get("current_check", {})
        check(obs_pending.get("current_table_version") == 2,
              "观测接口当前版本=v2", str(obs_pending.get("current_table_version")))
        check(cc.get("state") == "pending" and cc.get("round_id") is None,
              "改道刚生效：current_check.state=pending（新表尚未核对）",
              json.dumps(cc, ensure_ascii=False)[:300])
        check(obs_pending.get("last_round") == [], "pending 时 last_round 为空数组（不拿旧轮冒充）")

        # 等旧轮 R1 定稿（迟到回执 ~2.5s 后到齐，轮询立即结束）
        t_r1.join(timeout=25)
        check(not t_r1.is_alive() and "result" in r1_holder, "旧轮 R1 在等待窗口内完成返回")
        r1_status, r1 = r1_holder.get("result", (0, None))
        check(r1_status == 200 and isinstance(r1, dict), "R1 HTTP 200 返回轮结果", f"status={r1_status}")
        if isinstance(r1, dict):
            log(f"  R1: round_id={r1.get('round_id')} 所用表版本=v{r1.get('table_version')} "
                f"当前版本=v{r1.get('current_table_version')} 中途换表={r1.get('table_changed_during_round')} "
                f"回执={r1.get('receipted')}/{r1.get('total')} 匹配={r1.get('matched')} all_matched={r1.get('all_matched')}")
            check(r1.get("table_version") == 1, "R1 返回所用版号 table_version=1（钉住轮首表）",
                  str(r1.get("table_version")))
            check(r1.get("current_table_version") == 2 and r1.get("table_changed_during_round") is True,
                  "R1 标注返回时刻已是 v2 且本轮期间发生换表")
            check(r1.get("total") == 12 and r1.get("receipted") == 12
                  and r1.get("matched") == 12 and r1.get("all_matched") is True,
                  "R1 按 v1 快照核对：12/12 回执且全部 MATCH（不是混表后的假全匹配）",
                  json.dumps([r for r in r1.get("rows", []) if not r.get("matched")], ensure_ascii=False))
            row5_r1 = next((r for r in r1["rows"] if r["bucket_id"] == 5), None)
            check(row5_r1 is not None and row5_r1["expected_port"] == "P1"
                  and row5_r1["observed_port"] == "P1",
                  "R1 桶 5 按 v1 期望/实测均为 P1（确认发生在发包之后，本轮不使用 v2）",
                  str(row5_r1))
            mismatched_snapshot = [
                (r["bucket_id"], r["expected_port"], v1_table[r["bucket_id"]])
                for r in r1["rows"] if r["expected_port"] != v1_table[r["bucket_id"]]
            ]
            check(not mismatched_snapshot, "R1 全部 12 行期望出口均等于钉住的 v1 快照",
                  str(mismatched_snapshot))

            # 真实采集器事件 ↔ R1 nonce：实际收包口与 v1 选口一致
            r1_nonce_port = {p["nonce"]: p["expected_port"] for p in r1.get("packets", [])}
            events = collectors.events_snapshot()
            event_by_nonce = {e["nonce"]: e for e in events if e["nonce"] in r1_nonce_port}
            wrong = [(n, e["port_id"], r1_nonce_port[n]) for n, e in event_by_nonce.items()
                     if e["port_id"] != r1_nonce_port[n]]
            check(len(event_by_nonce) == 12 and not wrong,
                  "伪采集器真实收包口与 R1 钉版选口一一对应（12/12）",
                  f"events={len(event_by_nonce)} wrong={wrong}")

        # R1 晚定稿后再看观测：当前 v2 仍必须是 pending（旧轮不能改写当前表核对状态）
        status, obs_after_old = request("GET", "/api/probe/observations")
        cc_after = obs_after_old.get("current_check", {})
        check(obs_after_old.get("current_table_version") == 2
              and cc_after.get("state") == "pending" and cc_after.get("round_id") is None,
              "旧轮 R1 晚完成后，观测接口仍显示当前 v2 尚未核对（R1 只归档 v1）",
              json.dumps(cc_after, ensure_ascii=False)[:300])
        r1_id = r1.get("round_id") if isinstance(r1, dict) else None
        rounds_views = {r["round_id"]: r for r in obs_after_old.get("rounds", [])}
        check(r1_id in rounds_views and rounds_views[r1_id]["table_version"] == 1
              and rounds_views[r1_id]["status"] == "completed",
              "轮次历史中 R1 以 table_version=1 completed 归档")
        # 迟到回执已进入累计证据
        recent_nonces = {e["nonce"] for e in obs_after_old.get("recent_receipts", [])}
        check(r1_id and all(p["nonce"] in recent_nonces for p in r1.get("packets", [])),
              "R1 的 12 条迟到回执均已落库并出现在 recent_receipts")

        # ------------------------------------------------------------ 场景 2
        log("\n" + "-" * 78)
        log("场景 2：确认成功后发起 R2（回执立即返回），必须使用新表 v2")
        log("-" * 78)
        collectors.set_delay(0.0)
        status, r2 = request("POST", "/api/probe/round", {"wait_seconds": 5.0})
        check(status == 200 and isinstance(r2, dict), "R2 HTTP 200", f"HTTP {status}")
        if isinstance(r2, dict):
            log(f"  R2: round_id={r2.get('round_id')} 所用表版本=v{r2.get('table_version')} "
                f"中途换表={r2.get('table_changed_during_round')} 匹配={r2.get('matched')}/{r2.get('total')}")
            check(r2.get("table_version") == 2 and r2.get("current_table_version") == 2
                  and r2.get("table_changed_during_round") is False,
                  "R2 钉住并使用新表 v2，本轮期间未再换表")
            check(r2.get("all_matched") is True and r2.get("matched") == 12,
                  "R2 按 v2 核对 12/12 全部 MATCH",
                  json.dumps([r for r in r2.get("rows", []) if not r.get("matched")], ensure_ascii=False))
            row5_r2 = next((r for r in r2["rows"] if r["bucket_id"] == 5), None)
            check(row5_r2 is not None and row5_r2["expected_port"] == "P3"
                  and row5_r2["observed_port"] == "P3",
                  "新表下桶 5 的包实际由 P3 采集器收到（P1 不再收桶5）",
                  str(row5_r2))
            check(r2["observed_buckets_by_port"]["P1"] == [1, 2, 3, 4]
                  and r2["observed_buckets_by_port"]["P3"] == [5, 10, 11, 12],
                  "各口实际收桶集合符合 v2：P1=[1-4]、P3=[5,10,11,12]",
                  json.dumps(r2["observed_buckets_by_port"], ensure_ascii=False))

            status, obs_r2 = request("GET", "/api/probe/observations")
            cc_r2 = obs_r2.get("current_check", {})
            check(cc_r2.get("state") == "completed" and cc_r2.get("round_id") == r2["round_id"]
                  and cc_r2.get("table_version") == 2 and cc_r2.get("all_matched") is True,
                  "新表探测结束后：观测接口给出 v2 completed 结果并指向 R2",
                  json.dumps({k: cc_r2.get(k) for k in ("state", "round_id", "table_version", "matched")},
                             ensure_ascii=False))
            check(len(obs_r2.get("last_round", [])) == 12, "observations.last_round 为当前 v2 的 12 行矩阵")
            status, detail_r2 = request("GET", f"/api/probe/rounds/{r2['round_id']}")
            check(status == 200 and detail_r2.get("table_version") == 2,
                  "GET /api/probe/rounds/{id} 返回 R2 详情且版号=2")
            r2_id = r2["round_id"]
        else:
            r2_id = None

        # ------------------------------------------------------------ 场景 3
        log("\n" + "-" * 78)
        log("场景 3：确认失败 —— 当前表 v2 已有的 R2 核对结果必须照常可查")
        log("-" * 78)
        # 先在 v2 + 全 100 速率下生成方案（最优试排为不动表），再制造速率变化使复核失败
        status, plan2 = request("POST", "/api/plans", {"label": "race-failed-confirm"})
        check(status == 200 and plan2.get("feasible") and plan2.get("base_table_version") == 2,
              "在 v2 上生成方案（base_table_version=2）", f"HTTP {status}")
        status, rate_state = request("PUT", "/api/buckets/1/rate", {"rate_mbps": 150})
        check(status == 200 and rate_state["buckets"][0]["rate_mbps"] == 150,
              "方案生成后把桶 1 速率改为 150（使 v2 中 P1=450 超载）")

        status, rejected = request("POST", f"/api/plans/{plan2['plan_id']}/confirm")
        detail = rejected.get("detail", rejected) if isinstance(rejected, dict) else {}
        check(status == 409 and detail.get("applied") is False,
              "旧方案确认返回 409 且 applied=false", f"HTTP {status}")
        reasons = detail.get("verification", {}).get("reasons", []) if isinstance(detail, dict) else []
        check(any("P1" in r and "450" in r for r in reasons),
              "复核原因指出 P1 最新负载 450 > 400", json.dumps(reasons, ensure_ascii=False))

        status, state_after = request("GET", "/api/state")
        check(state_after["table_version"] == 2
              and state_after["active_table"]["5"] == "P3"
              and state_after["active_table"]["1"] == "P1",
              "确认失败后在用表保持 v2 不变（桶5=P3、桶1=P1）",
              f"v{state_after['table_version']}")

        status, obs_fail = request("GET", "/api/probe/observations")
        cc_fail = obs_fail.get("current_check", {})
        check(cc_fail.get("state") == "completed" and cc_fail.get("round_id") == r2_id
              and cc_fail.get("matched") == 12 and cc_fail.get("all_matched") is True,
              "确认失败后观测接口中 v2 的 R2 结果原样可查",
              json.dumps({k: cc_fail.get(k) for k in ("state", "round_id", "matched", "all_matched")},
                         ensure_ascii=False))
        status, detail_r2_after = request("GET", f"/api/probe/rounds/{r2_id}") if r2_id else (0, None)
        check(status == 200 and detail_r2_after.get("status") == "completed",
              "R2 轮次详情在确认失败后仍可查询")

        # ------------------------------------------------------------ 收尾
        log("\n" + "-" * 78)
        log("收尾：审计尾部（应含 probe_round_started/completed、table_applied、confirm_rejected）")
        log("-" * 78)
        status, audit = request("GET", "/api/audit?limit=30")
        types = [e["type"] for e in audit.get("events", [])]
        for wanted in ("probe_round_started", "probe_round_completed", "table_applied", "confirm_rejected"):
            check(wanted in types, f"审计含事件 {wanted}")
        for event in audit.get("events", [])[:14]:
            log(f"  #{event['seq']:>3} {event['ts'][11:19]}  {event['type']}  "
                f"{json.dumps(event.get('detail', {}), ensure_ascii=False)[:120]}")

        log("\n" + "=" * 78)
        if failures:
            log(f"交错自测结果：{len(failures)} 项断言失败：{failures}")
            log(f"详见实录 {TRANSCRIPT} 与 {UVICORN_LOG}")
            return 1
        log("交错自测结果：全部断言通过 ✔")
        log("已验证：发包/确认交错钉版、旧轮晚定稿不改写当前核对状态、旧回执迟到留证、")
        log("        确认成功后新轮用新表、确认失败时当前表结果照常可查、/docs 契约可访问。")
        log(f"实录: {TRANSCRIPT}")
        log("=" * 78)
        return 0
    finally:
        if proc is not None:
            try:
                if hasattr(os, "killpg"):
                    os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                else:
                    proc.terminate()
            except (ProcessLookupError, PermissionError):
                proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
        collectors.stop()
        tee.close()


if __name__ == "__main__":
    raise SystemExit(main())
