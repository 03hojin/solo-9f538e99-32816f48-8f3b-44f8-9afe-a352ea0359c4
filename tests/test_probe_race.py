"""探测轮「钉版」与观测状态机的回归测试。

覆盖本次修复的核心不变量（不依赖外部 Docker 采集器）：

1. 一轮探测在开始时钉住同一版在用表；即使网管在两次发包之间确认改道，
   本轮所有包仍按旧版快照选口/核对，响应返回该轮结果与所用版号；
2. 改道刚生效时 /api/probe/observations 显示当前新版本 pending（尚未核对），
   同版新轮结束后才给出 completed 结果；
3. 旧轮即使在换表后才定稿（或旧回执迟到），也不能改写当前表的核对状态；
4. 确认失败（409、在用表不变）时，当前表已有核对结果照常可查；
5. /api/probe/rounds 历史与单轮详情携带表版本、快照与逐桶行。

测试用真实 UDP socket 在临时端口上起 3 个“伪出口采集器”，收到包后直接写入
同一个 Store（等价于采集器回调 /api/internal/probe-receipt 后的落库路径；
HTTP 回调鉴权链路由 test_api.py 覆盖）。
"""
from __future__ import annotations

import os
import socket
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

_TMP = tempfile.mkdtemp(prefix="ecmp-race-test-")
os.environ["ECMP_STATE_FILE"] = str(Path(_TMP) / "state.json")
os.environ.setdefault("PROBE_INTERNAL_TOKEN", "unit-test-token")

try:
    import httpx  # noqa: F401
    from fastapi.testclient import TestClient
except ImportError:  # pragma: no cover
    httpx = None
    TestClient = None

from app import main as app_main  # noqa: E402
from app.model import PORT_IDS  # noqa: E402
from app.probe import parse_packet  # noqa: E402

TOKEN = os.environ["PROBE_INTERNAL_TOKEN"]


class FakeEgressCollectors:
    """三个绑定临时 UDP 端口的伪采集器：真实 recvfrom，回执直接写 Store。"""

    def __init__(self) -> None:
        self._socks: dict[str, socket.socket] = {}
        self._threads: list[threading.Thread] = []
        self._stop = threading.Event()
        self.received: list[tuple[str, int, str]] = []
        self.targets: dict[str, str] = {}

    def start(self) -> None:
        for port_id in PORT_IDS:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", 0))
            actual_port = sock.getsockname()[1]
            self._socks[port_id] = sock
            self.targets[port_id] = f"127.0.0.1:{actual_port}"
            thread = threading.Thread(
                target=self._serve, args=(port_id, sock), daemon=True
            )
            thread.start()
            self._threads.append(thread)
        # 让 app 把探测包发到这三个临时端口（调用时读取模块全局，补丁即时生效）
        app_main.EGRESS_TARGETS = dict(self.targets)

    def _serve(self, port_id: str, sock: socket.socket) -> None:
        sock.settimeout(0.2)
        while not self._stop.is_set():
            try:
                data, _addr = sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            parsed = parse_packet(data)
            if parsed is None:
                continue
            self.received.append((port_id, parsed["bucket_id"], parsed["nonce"]))
            app_main.store.record_receipt(
                port_id=port_id,
                bucket_id=parsed["bucket_id"],
                nonce=parsed["nonce"],
                collector_ts_ms=parsed.get("ts_ms"),
                raw=parsed.get("raw"),
            )

    def stop(self) -> None:
        self._stop.set()
        for sock in self._socks.values():
            try:
                sock.close()
            except OSError:
                pass
        for thread in self._threads:
            thread.join(timeout=2)


@unittest.skipIf(TestClient is None, "未安装 httpx，跳过 API 层测试")
class ProbeVersionPinningTests(unittest.TestCase):
    def setUp(self) -> None:
        self.client = TestClient(app_main.app)
        self.orig_targets = dict(app_main.EGRESS_TARGETS)
        self.client.post("/api/reset")
        self.collectors = FakeEgressCollectors()
        self.collectors.start()
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        self.collectors.stop()
        app_main.EGRESS_TARGETS = dict(self.orig_targets)

    def _canonical_plan(self) -> dict:
        r = self.client.post("/api/plans", json={"label": "race-test"})
        self.assertEqual(r.status_code, 200, r.text)
        plan = r.json()
        self.assertTrue(plan["feasible"], plan.get("diagnostics"))
        return plan

    def _confirm(self, plan_id: str) -> dict:
        r = self.client.post(f"/api/plans/{plan_id}/confirm")
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def _round(self, **overrides) -> dict:
        body = {"wait_seconds": 5.0}
        body.update(overrides)
        r = self.client.post("/api/probe/round", json=body)
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def test_mid_round_confirm_between_sends_keeps_one_version(self) -> None:
        """核心回归：第 4 个包发出后、桶 5 选口前确认改道，轮次必须仍按 v1 走完。"""
        plan = self._canonical_plan()
        pid = plan["plan_id"]
        seed = self.client.get("/api/state").json()
        v1_table = {int(k): v for k, v in seed["active_table"].items()}
        self.assertEqual(v1_table[5], "P1")

        real_send = app_main.send_udp
        hook_state = {"calls": 0, "confirm": None}

        def hooked_send(payload: bytes, target: str):
            host, port_no = real_send(payload, target)  # 真实 UDP 发给伪采集器
            hook_state["calls"] += 1
            if hook_state["calls"] == 4:
                # 网管在“两次发包之间”确认改道：v1（桶5→P1）→ v2（桶5→P3）
                hook_state["confirm"] = app_main.store.confirm_plan(pid)
            return host, port_no

        with mock.patch.object(app_main, "send_udp", side_effect=hooked_send):
            data = self._round()

        # 钩子确实在第 4 个包后触发，且确认成功换版
        self.assertEqual(hook_state["calls"], 12)
        self.assertIsNotNone(hook_state["confirm"])
        self.assertTrue(hook_state["confirm"]["applied"], hook_state["confirm"])
        self.assertEqual(hook_state["confirm"]["table_version"], 2)

        # 轮次返回：所用版号仍是开始时钉住的 v1；返回时刻当前已是 v2
        self.assertEqual(data["round_id"].startswith("rnd_"), True)
        self.assertEqual(data["table_version"], 1)
        self.assertEqual(data["current_table_version"], 2)
        self.assertTrue(data["table_changed_during_round"])
        self.assertEqual((data["total"], data["receipted"], data["matched"]), (12, 12, 12))
        self.assertTrue(data["all_matched"])

        # 每一行的期望出口都必须等于钉住的 v1 快照（而不是换表后的 v2）
        for row in data["rows"]:
            self.assertEqual(row["table_version"], 1)
            self.assertEqual(row["expected_port"], v1_table[row["bucket_id"]], row)
            self.assertTrue(row["received"], row)
            self.assertTrue(row["matched"], row)
        row5 = next(r for r in data["rows"] if r["bucket_id"] == 5)
        self.assertEqual((row5["expected_port"], row5["observed_port"]), ("P1", "P1"))

        # 真实 UDP 旁证：伪采集器确实在各目标口收到了本轮 12 个包
        self.assertEqual(len(self.collectors.received), 12)
        received_pairs = {(pid_, bucket) for pid_, bucket, _ in self.collectors.received}
        self.assertIn(("P1", 5), received_pairs)  # v1 下桶 5 仍打到 P1

        # 观测接口：当前 v2 尚未核对；旧轮 R1 只挂在 v1 名下
        obs = self.client.get("/api/probe/observations").json()
        self.assertEqual(obs["current_table_version"], 2)
        self.assertEqual(obs["table_version"], 2)
        self.assertEqual(obs["current_check"]["state"], "pending")
        self.assertFalse(obs["current_check"]["checked"])
        self.assertIsNone(obs["current_check"]["round_id"])
        self.assertEqual(obs["last_round"], [])
        views = {r["round_id"]: r for r in obs["rounds"]}
        self.assertEqual(views[data["round_id"]]["table_version"], 1)
        self.assertEqual(views[data["round_id"]]["status"], "completed")
        self.assertEqual(obs["latest_round"]["round_id"], data["round_id"])

        # 单轮详情可查，版号/快照/行齐全
        detail = self.client.get(f"/api/probe/rounds/{data['round_id']}")
        self.assertEqual(detail.status_code, 200)
        detail_json = detail.json()
        self.assertEqual(detail_json["table_version"], 1)
        self.assertEqual(detail_json["table_snapshot"]["5"], "P1")
        self.assertEqual(len(detail_json["rows"]), 12)

        # 网管确认成功后发起的新探测必须用新表 v2，且全部匹配新出口
        data2 = self._round()
        self.assertEqual(data2["table_version"], 2)
        self.assertEqual(data2["current_table_version"], 2)
        self.assertFalse(data2["table_changed_during_round"])
        self.assertTrue(
            data2["all_matched"],
            [r for r in data2["rows"] if not r["matched"]],
        )
        row5b = next(r for r in data2["rows"] if r["bucket_id"] == 5)
        self.assertEqual((row5b["expected_port"], row5b["observed_port"]), ("P3", "P3"))

        obs2 = self.client.get("/api/probe/observations").json()
        cc2 = obs2["current_check"]
        self.assertEqual(cc2["state"], "completed")
        self.assertTrue(cc2["checked"])
        self.assertEqual(cc2["round_id"], data2["round_id"])
        self.assertEqual(cc2["table_version"], 2)
        self.assertEqual(cc2["matched"], 12)
        self.assertTrue(cc2["all_matched"])
        self.assertEqual(len(obs2["last_round"]), 12)
        obs_row5 = next(r for r in obs2["last_round"] if r["bucket_id"] == 5)
        self.assertEqual(obs_row5["expected_port"], "P3")
        # 轮次列表最新一条是 v2 新轮
        self.assertEqual(obs2["rounds"][0]["round_id"], data2["round_id"])

    def test_observations_pending_immediately_after_apply(self) -> None:
        plan = self._canonical_plan()
        confirmed = self._confirm(plan["plan_id"])
        self.assertEqual(confirmed["table_version"], 2)

        obs = self.client.get("/api/probe/observations").json()
        self.assertEqual(obs["current_table_version"], 2)
        self.assertEqual(obs["current_check"]["state"], "pending")
        self.assertIn("尚未完成", obs["current_check"]["message"])
        self.assertEqual(obs["last_round"], [])
        self.assertEqual(obs["rounds"], [])

    def test_failed_confirm_keeps_current_table_check_queryable(self) -> None:
        # 先把基线改道确认到 v2，并用一轮真实 UDP 核对建立 v2 的核对结果 R2
        plan = self._canonical_plan()
        self._confirm(plan["plan_id"])
        round_r2 = self._round()
        self.assertTrue(round_r2["all_matched"])
        rid = round_r2["round_id"]

        # 在 v2 上生成一张方案（全 100 速率时最优试排就是不动表），
        # 随后把桶 1 速率改成 150（发生在方案生成之后、确认之前）
        plan2 = self._canonical_plan()
        self.assertEqual(plan2["base_table_version"], 2)
        rate_r = self.client.put("/api/buckets/1/rate", json={"rate_mbps": 150})
        self.assertEqual(rate_r.status_code, 200, rate_r.text)

        rejected = self.client.post(f"/api/plans/{plan2['plan_id']}/confirm")
        self.assertEqual(rejected.status_code, 409)
        self.assertFalse(rejected.json()["detail"]["applied"])

        state = self.client.get("/api/state").json()
        self.assertEqual(state["table_version"], 2)  # 确认失败不换版
        self.assertEqual(state["active_table"]["5"], "P3")
        self.assertEqual(state["active_table"]["1"], "P1")

        # 当前表 v2 已有的核对结果照常可查，且仍指向 R2
        obs = self.client.get("/api/probe/observations").json()
        cc = obs["current_check"]
        self.assertEqual(cc["state"], "completed")
        self.assertEqual(cc["round_id"], rid)
        self.assertEqual(cc["table_version"], 2)
        self.assertEqual(cc["matched"], 12)
        self.assertTrue(cc["all_matched"])
        row5 = next(r for r in cc["rows"] if r["bucket_id"] == 5)
        self.assertEqual((row5["expected_port"], row5["observed_port"]), ("P3", "P3"))
        detail = self.client.get(f"/api/probe/rounds/{rid}")
        self.assertEqual(detail.status_code, 200)

    def test_late_receipt_callback_does_not_rewrite_current_check(self) -> None:
        plan = self._canonical_plan()
        self._confirm(plan["plan_id"])
        round_r2 = self._round()
        rid = round_r2["round_id"]
        before = self.client.get("/api/probe/observations").json()["current_check"]

        # 一条迟到的内部回执（陌生 nonce），走真实回调鉴权端点
        payload = {
            "port_id": "P2",
            "bucket_id": 7,
            "nonce": "late-old-nonce-0001",
            "raw": "ECMP-PROBE-V1 bucket=7 nonce=late-old-nonce-0001",
        }
        r = self.client.post(
            "/api/internal/probe-receipt",
            json=payload,
            headers={"X-Probe-Token": TOKEN},
        )
        self.assertEqual(r.status_code, 200, r.text)

        obs = self.client.get("/api/probe/observations").json()
        cc = obs["current_check"]
        # 当前表核对槽位与计数不被迟到回执改写
        self.assertEqual(cc["state"], "completed")
        self.assertEqual(cc["round_id"], rid)
        self.assertEqual(cc["matched"], before["matched"])
        self.assertEqual(cc["total"], before["total"])
        # 但回执证据仍在累计统计与最近回执中可查
        self.assertIn(
            "late-old-nonce-0001",
            [e["nonce"] for e in obs["recent_receipts"]],
        )
        self.assertGreaterEqual(obs["per_port_received"]["P2"]["packets"], 2)

    def test_round_endpoint_rejects_duplicate_and_bad_buckets(self) -> None:
        r = self.client.post("/api/probe/round", json={"bucket_ids": [1, 1]})
        self.assertEqual(r.status_code, 422)
        r = self.client.post("/api/probe/round", json={"bucket_ids": [13]})
        self.assertEqual(r.status_code, 422)

    def test_failed_round_does_not_stick_observations_at_running(self) -> None:
        ctx = app_main.store.start_round(bucket_ids=[1, 2], wait_seconds=1.0)
        rid = ctx["round_id"]
        obs = app_main.store.observations()
        self.assertEqual(obs["current_table_version"], 1)
        self.assertEqual(obs["current_check"]["state"], "running")
        self.assertEqual(obs["current_check"]["round_id"], rid)

        app_main.store.fail_round(rid, "OSError: simulated send failure")
        detail = app_main.store.get_round(rid)
        self.assertEqual(detail["status"], "failed")
        self.assertIn("simulated send failure", detail["error"])

        # 失败轮不发布核对槽：当前版本回到 pending，不会永久卡在 running
        obs2 = app_main.store.observations()
        self.assertEqual(obs2["current_check"]["state"], "pending")
        self.assertIsNone(obs2["current_check"]["round_id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
