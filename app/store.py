"""演练台内存状态 + 可选 JSON 持久化 + 审计日志。

单进程 FastAPI 使用线程锁保证“复核 + 整表生效”的原子性。
状态文件由 ECMP_STATE_FILE 指定（Docker 中挂到 /data/state.json）；
文件不可写时退化为纯内存模式，不影响演练。
"""
from __future__ import annotations

import json
import os
import threading
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from .model import BUCKET_IDS, PORT_IDS, PORT_NAMES
from . import solver


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def seed_state() -> Dict[str, Any]:
    """预置基线：

    - 12 个桶各 100 Mbps（合计 1200）；
    - 在用表：P1 承载桶 1..5 = 500 Mbps，而 P1 容量 400 → 初始即超载 100；
      P2 承载桶 6..9 = 400（容量 600）；P3 承载桶 10..12 = 300（容量 600）；
    - 改道流量上限 300 Mbps。
    存在明确可行解：把桶 5（100 Mbps）从 P1 改到 P3 后三口均为 400 Mbps。
    """
    active: Dict[int, str] = {}
    for bucket in BUCKET_IDS:
        if bucket <= 5:
            active[bucket] = "P1"
        elif bucket <= 9:
            active[bucket] = "P2"
        else:
            active[bucket] = "P3"
    return {
        "version": 1,
        "rates": {b: 100 for b in BUCKET_IDS},
        "capacities": {"P1": 400, "P2": 600, "P3": 600},
        "reroute_cap_mbps": 300,
        "active": active,
        "updated_at": now_iso(),
    }


class Store:
    def __init__(self, state_file: Optional[str] = None) -> None:
        self.lock = threading.RLock()
        self.state_file = Path(state_file) if state_file else None
        if self.state_file is not None:
            self.data_dir = self.state_file.parent
        else:
            self.data_dir = Path(__file__).resolve().parent.parent / "data"
        self.audit_file = self.data_dir / "audit.jsonl"

        self.state: Dict[str, Any] = self._load_state()
        self.plans: Dict[str, Dict[str, Any]] = {}
        self.probes: Dict[str, Dict[str, Any]] = {}
        self.receipts: Dict[str, Dict[str, Any]] = {}
        # 探测轮登记：每个轮次在创建时钉住一个表版本与该版整表快照，
        # 轮内所有包都按这份快照选口；旧轮晚完成只写它自己版本的核对槽位。
        self.rounds: Dict[str, Dict[str, Any]] = {}
        #: table_version -> 该版本最近一次已完成探测轮的核对摘要
        self.table_checks: Dict[int, Dict[str, Any]] = {}
        self.last_round: List[Dict[str, Any]] = []
        self.audit_events: List[Dict[str, Any]] = []
        self._audit_seq = 0

        self._ensure_data_dir()
        self._persist_locked()
        self._audit_locked("system_start", {"state_file": str(self.state_file) if self.state_file else None})

    # ---------- 持久化 ----------

    def _ensure_data_dir(self) -> None:
        try:
            self.data_dir.mkdir(parents=True, exist_ok=True)
        except OSError:
            pass

    def _load_state(self) -> Dict[str, Any]:
        if self.state_file is None or not self.state_file.exists():
            return seed_state()
        try:
            raw = json.loads(self.state_file.read_text(encoding="utf-8"))
            state = seed_state()
            state["version"] = int(raw.get("version", 1))
            state["updated_at"] = raw.get("updated_at", state["updated_at"])
            rates = {int(k): int(v) for k, v in raw.get("rates", {}).items()}
            for b in BUCKET_IDS:
                if b in rates:
                    state["rates"][b] = rates[b]
            caps = raw.get("capacities", {})
            for p in PORT_IDS:
                if p in caps:
                    state["capacities"][p] = int(caps[p])
            state["reroute_cap_mbps"] = int(
                raw.get("reroute_cap_mbps", state["reroute_cap_mbps"])
            )
            active_raw = raw.get("active", {})
            active = {int(k): str(v) for k, v in active_raw.items()}
            for b in BUCKET_IDS:
                if active.get(b) in PORT_IDS:
                    state["active"][b] = active[b]
            return state
        except (OSError, json.JSONDecodeError, ValueError, TypeError):
            return seed_state()

    def _persist_locked(self) -> None:
        if self.state_file is None:
            return
        try:
            self._ensure_data_dir()
            tmp = self.state_file.with_name(self.state_file.name + ".tmp")
            payload = {
                "version": self.state["version"],
                "updated_at": self.state["updated_at"],
                "rates": {str(b): self.state["rates"][b] for b in BUCKET_IDS},
                "capacities": dict(self.state["capacities"]),
                "reroute_cap_mbps": self.state["reroute_cap_mbps"],
                "active": {str(b): self.state["active"][b] for b in BUCKET_IDS},
            }
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self.state_file)
        except OSError:
            # 只读文件系统等情况下退化为纯内存
            pass

    # ---------- 审计 ----------

    def _audit_locked(self, event_type: str, detail: Optional[Dict[str, Any]] = None) -> None:
        self._audit_seq += 1
        event = {
            "seq": self._audit_seq,
            "ts": now_iso(),
            "type": event_type,
            "detail": detail or {},
        }
        self.audit_events.append(event)
        if len(self.audit_events) > 500:
            self.audit_events = self.audit_events[-500:]
        try:
            self._ensure_data_dir()
            with self.audit_file.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(event, ensure_ascii=False) + "\n")
        except OSError:
            pass

    def audit_tail(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self.lock:
            return list(reversed(self.audit_events[-limit:]))

    # ---------- 状态视图 ----------

    def state_view(self) -> Dict[str, Any]:
        with self.lock:
            rates = dict(self.state["rates"])
            caps = dict(self.state["capacities"])
            active = dict(self.state["active"])
            loads = {p: 0 for p in PORT_IDS}
            for bucket in BUCKET_IDS:
                loads[active[bucket]] += rates[bucket]

            ports = []
            for port in PORT_IDS:
                capacity = int(caps[port])
                load = int(loads[port])
                ports.append(
                    {
                        "port_id": port,
                        "name": PORT_NAMES[port],
                        "capacity_mbps": capacity,
                        "load_mbps": load,
                        "free_mbps": capacity - load,
                        "utilization_pct": round(100.0 * load / capacity, 1)
                        if capacity > 0
                        else None,
                        "overloaded": load > capacity,
                    }
                )

            buckets = [
                {
                    "bucket_id": b,
                    "rate_mbps": int(rates[b]),
                    "active_port": active[b],
                }
                for b in BUCKET_IDS
            ]
            return {
                "service": "ecmp-hash-bucket-reroute-drill",
                "table_version": int(self.state["version"]),
                "updated_at": self.state["updated_at"],
                "reroute_cap_mbps": int(self.state["reroute_cap_mbps"]),
                "ports": ports,
                "buckets": buckets,
                "active_table": {str(b): active[b] for b in BUCKET_IDS},
                "total_rate_mbps": int(sum(rates.values())),
                "total_capacity_mbps": int(sum(caps.values())),
                "overloaded_ports": [p for p in PORT_IDS if loads[p] > caps[p]],
            }

    def current_port(self, bucket_id: int) -> str:
        with self.lock:
            return str(self.state["active"][bucket_id])

    # ---------- 变更 ----------

    def update_rate(self, bucket_id: int, rate_mbps: int) -> Dict[str, Any]:
        with self.lock:
            old = int(self.state["rates"][bucket_id])
            self.state["rates"][bucket_id] = int(rate_mbps)
            self.state["updated_at"] = now_iso()
            self._persist_locked()
            self._audit_locked(
                "rate_updated",
                {"bucket_id": bucket_id, "old_mbps": old, "new_mbps": int(rate_mbps)},
            )
            return self.state_view()

    def update_rates(self, rates: Dict[int, int]) -> Dict[str, Any]:
        with self.lock:
            changes = []
            for bucket, rate in rates.items():
                old = int(self.state["rates"][bucket])
                self.state["rates"][bucket] = int(rate)
                changes.append({"bucket_id": bucket, "old_mbps": old, "new_mbps": int(rate)})
            self.state["updated_at"] = now_iso()
            self._persist_locked()
            self._audit_locked("rates_batch_updated", {"changes": changes})
            return self.state_view()

    def update_constraints(
        self,
        capacities: Optional[Dict[str, int]] = None,
        reroute_cap_mbps: Optional[int] = None,
    ) -> Dict[str, Any]:
        with self.lock:
            detail: Dict[str, Any] = {}
            if capacities:
                old_caps = dict(self.state["capacities"])
                for port, cap in capacities.items():
                    self.state["capacities"][port] = int(cap)
                detail["capacities"] = {
                    port: {"old_mbps": int(old_caps[port]), "new_mbps": int(capacities[port])}
                    for port in capacities
                }
            if reroute_cap_mbps is not None:
                old_cap = int(self.state["reroute_cap_mbps"])
                self.state["reroute_cap_mbps"] = int(reroute_cap_mbps)
                detail["reroute_cap"] = {
                    "old_mbps": old_cap,
                    "new_mbps": int(reroute_cap_mbps),
                }
            self.state["updated_at"] = now_iso()
            self._persist_locked()
            self._audit_locked("constraints_updated", detail)
            return self.state_view()

    def reset(self) -> Dict[str, Any]:
        with self.lock:
            self.state = seed_state()
            self.plans.clear()
            self.probes.clear()
            self.receipts.clear()
            self.rounds.clear()
            self.table_checks.clear()
            self.last_round = []
            self._persist_locked()
            self._audit_locked("reset_to_seed", {"reason": "operator/demo reset"})
            return self.state_view()

    # ---------- 表版本快照（探测轮钉版） ----------

    def current_table_version(self) -> int:
        with self.lock:
            return int(self.state["version"])

    def table_snapshot(self, bucket_ids: List[int]) -> tuple[int, Dict[int, str]]:
        """在同一把锁内取「当前表版本 + 指定桶→出口」快照，供一轮探测全程使用。"""
        with self.lock:
            version = int(self.state["version"])
            snapshot = {int(b): str(self.state["active"][int(b)]) for b in bucket_ids}
            return version, snapshot

    # ---------- 试排方案 ----------

    @staticmethod
    def _trial_view(outcome: solver.SolveOutcome) -> Dict[str, Any]:
        assert outcome.assignment is not None
        caps = {p: 0 for p in PORT_IDS}  # 由调用方补充最新容量更稳妥，这里用 loads 即可
        return {
            "assignments": {str(b): outcome.assignment[b] for b in BUCKET_IDS},
            "port_loads_mbps": {p: int(outcome.loads[p]) for p in PORT_IDS},
            "moved_traffic_mbps": int(outcome.moved_traffic_mbps),
            "moved_bucket_count": int(outcome.moved_bucket_count),
            "rerouted_buckets": [
                {
                    "bucket_id": m.bucket_id,
                    "rate_mbps": m.rate_mbps,
                    "from_port": m.from_port,
                    "to_port": m.to_port,
                }
                for m in outcome.moves
            ],
            "search_nodes_visited": int(outcome.nodes_visited),
        }

    def create_plan(self, label: Optional[str] = None) -> Dict[str, Any]:
        with self.lock:
            state = self.state
            outcome = solver.solve_assignment(
                rates=state["rates"],
                capacities=state["capacities"],
                active=state["active"],
                reroute_cap_mbps=int(state["reroute_cap_mbps"]),
            )
            plan_id = "pl_" + uuid.uuid4().hex[:12]
            plan: Dict[str, Any] = {
                "plan_id": plan_id,
                "label": label,
                "created_at": now_iso(),
                "base_table_version": int(state["version"]),
                "feasible": outcome.feasible,
                "diagnostics": outcome.diagnostics,
                "snapshot": {
                    "rates_mbps": {str(b): int(state["rates"][b]) for b in BUCKET_IDS},
                    "capacities_mbps": {p: int(state["capacities"][p]) for p in PORT_IDS},
                    "reroute_cap_mbps": int(state["reroute_cap_mbps"]),
                    "active_table": {str(b): state["active"][b] for b in BUCKET_IDS},
                },
                "trial": None,
                "verification": None,
            }
            if outcome.feasible:
                trial = self._trial_view(outcome)
                trial["port_capacities_mbps"] = {
                    p: int(state["capacities"][p]) for p in PORT_IDS
                }
                trial["port_utilization_pct"] = {
                    p: (
                        round(100.0 * trial["port_loads_mbps"][p] / state["capacities"][p], 1)
                        if state["capacities"][p] > 0
                        else None
                    )
                    for p in PORT_IDS
                }
                plan["trial"] = trial
            self.plans[plan_id] = plan
            self._audit_locked(
                "plan_created",
                {
                    "plan_id": plan_id,
                    "feasible": outcome.feasible,
                    "moved_traffic_mbps": outcome.moved_traffic_mbps,
                    "moved_buckets": [m.bucket_id for m in outcome.moves],
                    "diagnostics": outcome.diagnostics,
                },
            )
            return json.loads(json.dumps(plan, ensure_ascii=False))

    def get_plan(self, plan_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            plan = self.plans.get(plan_id)
            return json.loads(json.dumps(plan, ensure_ascii=False)) if plan else None

    def list_plans(self, limit: int = 20) -> List[Dict[str, Any]]:
        with self.lock:
            items = list(self.plans.values())[-limit:]
            return [
                {
                    "plan_id": p["plan_id"],
                    "created_at": p["created_at"],
                    "feasible": p["feasible"],
                    "base_table_version": p["base_table_version"],
                    "moved_traffic_mbps": (p["trial"] or {}).get("moved_traffic_mbps"),
                    "moved_buckets": [
                        b["bucket_id"] for b in (p["trial"] or {}).get("rerouted_buckets", [])
                    ],
                    "verified": p["verification"] is not None,
                    "applied": bool(p.get("applied_at")),
                }
                for p in reversed(items)
            ]

    def _verify_locked(self, plan: Dict[str, Any]) -> Dict[str, Any]:
        if not plan["feasible"] or not plan.get("trial"):
            return {
                "ok": False,
                "reasons": ["该试排方案在生成时即无解，不能确认生效，请重新生成试排表。"],
                "load_checks": [],
                "moves": [],
            }
        assignment = {int(b): p for b, p in plan["trial"]["assignments"].items()}
        state = self.state
        report = solver.verify_assignment(
            assignment=assignment,
            rates=state["rates"],
            capacities=state["capacities"],
            active=state["active"],
            reroute_cap_mbps=int(state["reroute_cap_mbps"]),
        )
        report["plan_id"] = plan["plan_id"]
        report["checked_at"] = now_iso()
        report["current_table_version"] = int(state["version"])
        report["base_table_version"] = int(plan["base_table_version"])
        report["version_matches_base"] = int(state["version"]) == int(plan["base_table_version"])
        return report

    def verify_plan(self, plan_id: str) -> Dict[str, Any]:
        with self.lock:
            plan = self.plans.get(plan_id)
            if plan is None:
                raise KeyError(plan_id)
            report = self._verify_locked(plan)
            plan["verification"] = report
            self._audit_locked(
                "plan_verified",
                {"plan_id": plan_id, "ok": report["ok"], "reasons": report.get("reasons", [])},
            )
            return json.loads(json.dumps(report, ensure_ascii=False))

    def confirm_plan(self, plan_id: str) -> Dict[str, Any]:
        """复核通过才整表原子生效；否则在用表原样保留。"""
        with self.lock:
            plan = self.plans.get(plan_id)
            if plan is None:
                raise KeyError(plan_id)
            report = self._verify_locked(plan)
            plan["verification"] = report

            if not report["ok"]:
                self._audit_locked(
                    "confirm_rejected",
                    {"plan_id": plan_id, "reasons": report.get("reasons", [])},
                )
                return {
                    "applied": False,
                    "plan_id": plan_id,
                    "message": "最新速率/在用表复核未通过，沿用在用表。",
                    "verification": report,
                    "state": self.state_view(),
                }

            assignment = {int(b): p for b, p in plan["trial"]["assignments"].items()}
            old_version = int(self.state["version"])
            self.state["active"] = assignment  # 整表替换
            self.state["version"] = old_version + 1
            self.state["updated_at"] = now_iso()
            plan["applied_at"] = now_iso()
            plan["applied_version"] = self.state["version"]
            self._persist_locked()
            self._audit_locked(
                "table_applied",
                {
                    "plan_id": plan_id,
                    "from_version": old_version,
                    "to_version": self.state["version"],
                    "moved_traffic_mbps": report["moved_traffic_mbps"],
                    "moved_buckets": [m["bucket_id"] for m in report["moves"]],
                    "table": {str(b): assignment[b] for b in BUCKET_IDS},
                },
            )
            return {
                "applied": True,
                "plan_id": plan_id,
                "message": "复核通过，试排表已整表生效。",
                "table_version": self.state["version"],
                "verification": report,
                "state": self.state_view(),
            }

    # ---------- UDP 探测轮（每轮钉住同一版在用表） ----------

    @staticmethod
    def _round_public_locked(rnd: Dict[str, Any]) -> Dict[str, Any]:
        """深拷贝轮次记录用于返回/序列化（rows/summary 在定稿时写入）。"""
        return json.loads(json.dumps(rnd, ensure_ascii=False))

    def start_round(self, *, bucket_ids: List[int], wait_seconds: float) -> Dict[str, Any]:
        """创建探测轮，并在同一把锁内钉住当前表版本与「桶→出口」快照。

        轮次一旦创建，其后即使 /confirm 整表换版，本轮所有包仍按这份快照选口；
        轮次结果始终携带自己的 ``table_version``，不会与别的表版本混淆。
        """
        with self.lock:
            version = int(self.state["version"])
            snapshot = {int(b): str(self.state["active"][int(b)]) for b in bucket_ids}
            round_id = "rnd_" + uuid.uuid4().hex[:12]
            rnd: Dict[str, Any] = {
                "round_id": round_id,
                "table_version": version,
                "table_snapshot": {str(b): snapshot[b] for b in bucket_ids},
                "bucket_ids": [int(b) for b in bucket_ids],
                "wait_seconds": float(wait_seconds),
                "nonces": [],
                "status": "running",  # running -> completed
                "created_at": now_iso(),
                "started_at": now_iso(),
                "finished_at": None,
                "rows": [],
                "summary": None,
                "late_receipts": [],
            }
            self.rounds[round_id] = rnd
            self._audit_locked(
                "probe_round_started",
                {
                    "round_id": round_id,
                    "table_version": version,
                    "bucket_ids": [int(b) for b in bucket_ids],
                    "wait_seconds": float(wait_seconds),
                },
            )
            return self._round_public_locked(rnd)

    def record_probe_packet(
        self,
        *,
        nonce: str,
        bucket_id: int,
        expected_port: str,
        target: str,
        payload: str,
        round_id: Optional[str] = None,
        table_version: Optional[int] = None,
    ) -> None:
        with self.lock:
            if table_version is None and round_id is not None and round_id in self.rounds:
                table_version = int(self.rounds[round_id]["table_version"])
            self.probes[nonce] = {
                "nonce": nonce,
                "round_id": round_id,
                "table_version": int(table_version) if table_version is not None else None,
                "bucket_id": bucket_id,
                "expected_port": expected_port,
                "target": target,
                "payload": payload,
                "sent_at": now_iso(),
                "receipt": None,
            }
            if round_id is not None and round_id in self.rounds:
                rnd = self.rounds[round_id]
                if nonce not in rnd["nonces"]:
                    rnd["nonces"].append(nonce)

    def record_receipt(
        self, *, port_id: str, bucket_id: int, nonce: str, collector_ts_ms: Optional[int], raw: Optional[str]
    ) -> Dict[str, Any]:
        with self.lock:
            receipt = {
                "port_id": port_id,
                "bucket_id": bucket_id,
                "nonce": nonce,
                "collector_ts_ms": collector_ts_ms,
                "received_at": now_iso(),
                "raw": raw,
            }
            self.receipts[nonce] = receipt
            if nonce in self.probes:
                probe = self.probes[nonce]
                probe["receipt"] = receipt
                # 迟到回执：若所属轮次已经定稿，只登记为该轮的迟到证据，
                # 不重算已返回的轮结果，更不会改写当前表版本的核对状态。
                rid = probe.get("round_id")
                if rid and rid in self.rounds and self.rounds[rid]["status"] == "completed":
                    rnd = self.rounds[rid]
                    late_item = {
                        "nonce": nonce,
                        "port_id": port_id,
                        "bucket_id": bucket_id,
                        "received_at": receipt["received_at"],
                    }
                    if late_item not in rnd["late_receipts"]:
                        rnd["late_receipts"].append(late_item)
                        # 仅同步该轮所属版本核对槽上的“迟到计数”；
                        # 已定稿的 matched/rows 与当前版本指向的轮次均不变。
                        slot = self.table_checks.get(int(rnd["table_version"]))
                        if slot is not None and slot.get("round_id") == rid:
                            slot["late_receipt_count"] = len(rnd["late_receipts"])
            return receipt

    def receipts_ready(self, nonces: List[str]) -> bool:
        with self.lock:
            return all(nonce in self.receipts for nonce in nonces)

    def _build_round_rows_locked(self, rnd: Dict[str, Any]) -> List[Dict[str, Any]]:
        """按轮次钉住的快照逐包核对回执（期望出口以快照为权威）。"""
        snapshot = {int(b): str(p) for b, p in rnd["table_snapshot"].items()}
        rows: List[Dict[str, Any]] = []
        for nonce in rnd["nonces"]:
            probe = self.probes.get(nonce)
            if probe is None:
                continue
            bucket = int(probe["bucket_id"])
            expected = snapshot.get(bucket, str(probe["expected_port"]))
            receipt = self.receipts.get(nonce)
            observed = receipt["port_id"] if receipt else None
            observed_bucket = receipt["bucket_id"] if receipt else None
            matched = bool(
                receipt
                and receipt["port_id"] == expected
                and observed_bucket == bucket
            )
            rows.append(
                {
                    "round_id": rnd["round_id"],
                    "table_version": int(rnd["table_version"]),
                    "bucket_id": bucket,
                    "nonce": nonce,
                    "sent_at": probe["sent_at"],
                    "expected_port": expected,
                    "target": probe["target"],
                    "received": receipt is not None,
                    "observed_port": observed,
                    "observed_bucket_id": observed_bucket,
                    "matched": matched,
                    "receipted_at": receipt["received_at"] if receipt else None,
                }
            )
        return rows

    def finish_round(self, round_id: str) -> Dict[str, Any]:
        """聚合回执、按钉版快照核对并定稿轮次。

        定稿摘要只登记到 ``table_checks[本轮钉住的版本]``；因此旧轮（例如 v1）
        在换表到 v2 之后才完成，也不可能覆盖当前 v2 的核对状态。
        """
        with self.lock:
            rnd = self.rounds.get(round_id)
            if rnd is None:
                raise KeyError(round_id)
            rows = self._build_round_rows_locked(rnd)
            rnd["rows"] = rows
            rnd["status"] = "completed"
            rnd["finished_at"] = now_iso()

            total = len(rows)
            receipted = sum(1 for row in rows if row["received"])
            matched = sum(1 for row in rows if row["matched"])
            observed_ports: Dict[str, List[int]] = {p: [] for p in PORT_IDS}
            for row in rows:
                if row["observed_port"] in observed_ports and row["observed_bucket_id"] is not None:
                    observed_ports[row["observed_port"]].append(int(row["bucket_id"]))

            summary: Dict[str, Any] = {
                "round_id": round_id,
                "table_version": int(rnd["table_version"]),
                "status": "completed",
                "created_at": rnd["created_at"],
                "started_at": rnd["started_at"],
                "finished_at": rnd["finished_at"],
                "wait_seconds": rnd["wait_seconds"],
                "total": total,
                "receipted": receipted,
                "matched": matched,
                "all_matched": total > 0 and matched == total,
                "observed_buckets_by_port": {p: sorted(set(bs)) for p, bs in observed_ports.items()},
                "late_receipt_count": len(rnd["late_receipts"]),
            }
            rnd["summary"] = summary
            self.table_checks[int(rnd["table_version"])] = dict(summary)
            self.last_round = rows
            self._audit_locked(
                "probe_round_completed",
                {
                    "round_id": round_id,
                    "table_version": int(rnd["table_version"]),
                    "total": total,
                    "receipted": receipted,
                    "matched": matched,
                    "all_matched": summary["all_matched"],
                    "late_receipts": len(rnd["late_receipts"]),
                },
            )
            return self._round_public_locked(rnd)

    def fail_round(self, round_id: str, error: str) -> Optional[Dict[str, Any]]:
        """轮次在发送/等待阶段异常时定稿为 failed，避免观测状态长期停在 running。

        不写 table_checks：该版本若已有历史 completed 核对，观测仍展示旧结果；
        否则回到 pending，提示重新发起探测。
        """
        with self.lock:
            rnd = self.rounds.get(round_id)
            if rnd is None:
                return None
            message = str(error)[:500]
            rnd["status"] = "failed"
            rnd["finished_at"] = now_iso()
            rnd["error"] = message
            rnd["summary"] = {
                "round_id": round_id,
                "table_version": int(rnd["table_version"]),
                "status": "failed",
                "created_at": rnd["created_at"],
                "started_at": rnd["started_at"],
                "finished_at": rnd["finished_at"],
                "wait_seconds": rnd["wait_seconds"],
                "total": len(rnd["bucket_ids"]),
                "receipted": 0,
                "matched": 0,
                "all_matched": False,
                "error": message[:500],
                "late_receipt_count": len(rnd["late_receipts"]),
            }
            self._audit_locked(
                "probe_round_failed",
                {
                    "round_id": round_id,
                    "table_version": int(rnd["table_version"]),
                    "error": message[:500],
                },
            )
            return self._round_public_locked(rnd)

    def list_rounds(self, limit: int = 20) -> List[Dict[str, Any]]:
        with self.lock:
            items = list(self.rounds.values())[-limit:]
            views: List[Dict[str, Any]] = []
            for rnd in reversed(items):
                if rnd.get("summary") is not None:
                    view = dict(rnd["summary"])
                else:
                    view = {
                        "round_id": rnd["round_id"],
                        "table_version": int(rnd["table_version"]),
                        "status": rnd["status"],
                        "created_at": rnd["created_at"],
                        "started_at": rnd["started_at"],
                        "finished_at": rnd["finished_at"],
                        "wait_seconds": rnd["wait_seconds"],
                        "total": len(rnd["bucket_ids"]),
                        "receipted": None,
                        "matched": None,
                        "all_matched": None,
                        "observed_buckets_by_port": None,
                        "late_receipt_count": len(rnd["late_receipts"]),
                    }
                views.append(json.loads(json.dumps(view, ensure_ascii=False)))
            return views

    def get_round(self, round_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            rnd = self.rounds.get(round_id)
            return self._round_public_locked(rnd) if rnd else None

    def _current_check_locked(self, current_version: int) -> Dict[str, Any]:
        """当前在用表版本的核对状态：pending（尚未核对）/ running（核对中）/ completed。"""
        running = [
            rnd
            for rnd in self.rounds.values()
            if int(rnd["table_version"]) == current_version and rnd["status"] == "running"
        ]
        if running:
            rnd = max(running, key=lambda r: r["created_at"])
            return {
                "table_version": current_version,
                "state": "running",
                "status": "running",
                "checked": False,
                "verified": False,
                "round_id": rnd["round_id"],
                "started_at": rnd["started_at"],
                "completed_at": None,
                "message": (
                    f"当前在用表 v{current_version} 的探测轮 {rnd['round_id']} "
                    "已按该版表发出，正在等待出口采集器回执。"
                ),
                "rows": [],
            }

        check = self.table_checks.get(current_version)
        if check is not None:
            rnd = self.rounds.get(check["round_id"])
            rows = rnd["rows"] if rnd else []
            all_matched = bool(check.get("all_matched"))
            return {
                "table_version": current_version,
                "state": "completed",
                "status": "completed",
                "checked": True,
                "verified": all_matched,
                "round_id": check["round_id"],
                "started_at": check.get("started_at"),
                "completed_at": check.get("finished_at"),
                "finished_at": check.get("finished_at"),
                "total": check.get("total"),
                "receipted": check.get("receipted"),
                "matched": check.get("matched"),
                "all_matched": all_matched,
                "observed_buckets_by_port": check.get("observed_buckets_by_port"),
                "late_receipt_count": check.get("late_receipt_count", 0),
                "message": (
                    f"当前在用表 v{current_version} 已由轮次 {check['round_id']} 核对："
                    f"{check.get('matched')}/{check.get('total')} 个桶出口一致。"
                    if all_matched
                    else f"当前在用表 v{current_version} 已由轮次 {check['round_id']} 核对，"
                    f"但存在无回执/不一致：{check.get('matched')}/{check.get('total')}。"
                ),
                "rows": json.loads(json.dumps(rows, ensure_ascii=False)),
            }

        return {
            "table_version": current_version,
            "state": "pending",
            "status": "pending",
            "checked": False,
            "verified": False,
            "round_id": None,
            "started_at": None,
            "completed_at": None,
            "finished_at": None,
            "message": (
                f"当前在用表 v{current_version} 刚生效（或刚重置），"
                "尚未完成同一表版本的 UDP 探测核对；请发起一轮探测。"
            ),
            "rows": [],
        }

    def observations(self, limit: int = 50) -> Dict[str, Any]:
        with self.lock:
            current_version = int(self.state["version"])
            current_table = {str(b): str(self.state["active"][b]) for b in BUCKET_IDS}
            current_check = self._current_check_locked(current_version)

            recent = list(self.receipts.values())[-limit:]
            per_port = {p: {"packets": 0, "buckets": {}} for p in PORT_IDS}
            for receipt in self.receipts.values():
                port = receipt["port_id"]
                if port in per_port:
                    per_port[port]["packets"] += 1
                    bucket = receipt["bucket_id"]
                    per_port[port]["buckets"][str(bucket)] = (
                        per_port[port]["buckets"].get(str(bucket), 0) + 1
                    )
            rounds_view = self.list_rounds(limit=20)
            return {
                "current_table_version": current_version,
                # 别名：调用方取当前在用版号时 table_version 字段同样可用
                "table_version": current_version,
                "current_table": current_table,
                "current_check": current_check,
                # 兼容旧契约：last_round 只放“当前表版本”最近完成轮的逐桶行；
                # 新表尚未核对时为 []，绝不拿旧版本轮次冒充当前表结果。
                "last_round": json.loads(
                    json.dumps(current_check.get("rows", []), ensure_ascii=False)
                ),
                "latest_round": rounds_view[0] if rounds_view else None,
                "rounds": rounds_view,
                "per_port_received": per_port,
                "recent_receipts": list(reversed(recent)),
            }


def build_store() -> Store:
    state_file = os.getenv("ECMP_STATE_FILE", "").strip()
    return Store(state_file or None)
