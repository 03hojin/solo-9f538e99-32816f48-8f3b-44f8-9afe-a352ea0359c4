"""ECMP 哈希桶改道本地演练台 —— FastAPI 入口。

工作流（全部可在 /docs Swagger UI 中操作）：
  1. PUT  /api/buckets/{id}/rate 或 POST /api/buckets/rates 录入各桶实测速率（整数 Mbps）；
  2. PUT  /api/constraints       填写三口容量与改道流量上限（整数 Mbps）；
  3. POST /api/plans             求解并返回满足容量 + 改道上限的试排表（无解则给诊断）；
  4. POST /api/plans/{id}/verify 按最新速率与在用表干跑复核；
  5. POST /api/plans/{id}/confirm 复核通过才整表原子生效，否则沿用在用表；
  6. POST /api/probe/round       发带桶号的本地 UDP 探测包，按采集器回执核对实际出口。
"""
from __future__ import annotations

import os
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from .model import (
    BUCKET_IDS,
    PORT_IDS,
    BatchRatesIn,
    ConstraintsIn,
    ProbeRoundIn,
    RateIn,
    ReceiptIn,
)
from .probe import encode_packet, load_targets, send_udp
from .store import Store, build_store

ROOT_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = Path(__file__).resolve().parent / "static"

INTERNAL_TOKEN = os.getenv("PROBE_INTERNAL_TOKEN", "").strip()
EGRESS_TARGETS = load_targets()

store: Store = build_store()

app = FastAPI(
    title="ECMP 哈希桶改道演练台",
    version="1.0.0",
    description=(
        "三口上联、12 个哈希桶的本地 ECMP 改道演练。\n\n"
        "- 每桶只走一口；试排表必须同时满足三口容量与改道流量上限（均为整数 Mbps）。\n"
        "- 确认时按**最新速率 + 当前在用表**重新复核，通过才整表生效；\n"
        "- 无解或复核失败一律沿用在用表。\n"
        "- UDP 探测报文携带桶号，由三个出口采集器（P1/P2/P3）实际收包并回执核对。\n"
        "- **探测轮钉版**：每轮在开始时锁定同一版在用表（版本号 + 桶→口快照），轮内即使确认改道"
        "也按该版实发与核对，响应返回 `table_version`；`/api/probe/observations` 按**当前在用版本**"
        "给出 `current_check.state`（pending 尚未核对 / running 核对中 / completed 已核对），"
        "旧轮晚完成只归档到自己的版本，不会改写当前表的核对状态。\n\n"
        "可视化演练台：<a href='/ui'>/ui</a>；交互式文档：/docs。"
    ),
    openapi_tags=[
        {"name": "01-状态与参数", "description": "查看转发表、录入实测速率、填写容量与改道上限"},
        {"name": "02-试排与确认", "description": "求解试排表、最新数据复核、整表生效或拒绝"},
        {"name": "03-UDP探测核对", "description": "带桶号 UDP 探测与出口实际收包核对"},
        {"name": "04-审计与重置", "description": "操作审计与恢复种子基线"},
    ],
)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ---------------------------------------------------------------- 基础页面

@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/ui", include_in_schema=False)
def ui_redirect() -> RedirectResponse:
    return RedirectResponse(url="/")


@app.get("/healthz", tags=["04-审计与重置"])
def healthz() -> Dict[str, Any]:
    return {
        "status": "ok",
        "service": "ecmp-hash-bucket-reroute-drill",
        "table_version": store.state_view()["table_version"],
        "egress_targets": EGRESS_TARGETS,
        "internal_token_required": bool(INTERNAL_TOKEN),
        "time_ms": int(time.time() * 1000),
    }


# ---------------------------------------------------------------- 状态与参数

@app.get("/api/state", tags=["01-状态与参数"], summary="获取完整演练状态（在用表/速率/容量/负载）")
def get_state() -> Dict[str, Any]:
    return store.state_view()


@app.put(
    "/api/buckets/{bucket_id}/rate",
    tags=["01-状态与参数"],
    summary="更新单个哈希桶的实测速率（整数 Mbps）",
)
def update_bucket_rate(bucket_id: int, body: RateIn) -> Dict[str, Any]:
    if bucket_id not in BUCKET_IDS:
        raise HTTPException(status_code=404, detail=f"桶号必须在 1..12 之间: {bucket_id}")
    return store.update_rate(bucket_id, body.rate_mbps)


@app.post(
    "/api/buckets/rates",
    tags=["01-状态与参数"],
    summary="批量更新 12 个桶的实测速率（整数 Mbps）",
)
def update_bucket_rates(body: BatchRatesIn) -> Dict[str, Any]:
    rates = {int(k): int(v) for k, v in body.rates.items()}
    return store.update_rates(rates)


@app.put(
    "/api/ports/{port_id}/capacity",
    tags=["01-状态与参数"],
    summary="填写某个上联口的容量（整数 Mbps）",
)
def update_port_capacity(port_id: str, body: RateIn) -> Dict[str, Any]:
    if port_id not in PORT_IDS:
        raise HTTPException(status_code=404, detail=f"端口必须是 P1/P2/P3: {port_id}")
    return store.update_constraints(capacities={port_id: body.rate_mbps})


@app.put(
    "/api/constraints",
    tags=["01-状态与参数"],
    summary="填写三口容量和改道流量上限（整数 Mbps，可只传变化项）",
)
def update_constraints(body: ConstraintsIn) -> Dict[str, Any]:
    return store.update_constraints(
        capacities=body.capacities_mbps,
        reroute_cap_mbps=body.reroute_cap_mbps,
    )


# ---------------------------------------------------------------- 试排与确认

@app.post(
    "/api/plans",
    tags=["02-试排与确认"],
    summary="按当前最新数据求解试排表（满足容量与改道上限）",
)
def create_plan(body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    label = None
    if body and isinstance(body.get("label"), str):
        label = body["label"]
    return store.create_plan(label=label)


@app.get("/api/plans", tags=["02-试排与确认"], summary="列出最近的试排方案")
def list_plans() -> Dict[str, Any]:
    return {"plans": store.list_plans()}


@app.get("/api/plans/{plan_id}", tags=["02-试排与确认"], summary="查看某个试排方案详情")
def get_plan(plan_id: str) -> Dict[str, Any]:
    plan = store.get_plan(plan_id)
    if plan is None:
        raise HTTPException(status_code=404, detail=f"方案不存在: {plan_id}")
    return plan


@app.post(
    "/api/plans/{plan_id}/verify",
    tags=["02-试排与确认"],
    summary="按最新速率和在用表干跑复核（不生效）",
)
def verify_plan(plan_id: str) -> Dict[str, Any]:
    try:
        return store.verify_plan(plan_id)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"方案不存在: {plan_id}") from None


@app.post(
    "/api/plans/{plan_id}/confirm",
    tags=["02-试排与确认"],
    summary="确认方案：复核通过则整表生效，否则 409 并沿用在用表",
)
def confirm_plan(plan_id: str) -> Dict[str, Any]:
    try:
        result = store.confirm_plan(plan_id)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"方案不存在: {plan_id}") from None
    if not result["applied"]:
        # 409 + 结构化复核报告：调用方据此保持在用表
        raise HTTPException(status_code=409, detail=result)
    return result


# ---------------------------------------------------------------- UDP 探测

def _check_internal_token(x_probe_token: Optional[str] = Header(default=None)) -> None:
    if INTERNAL_TOKEN and x_probe_token != INTERNAL_TOKEN:
        raise HTTPException(status_code=401, detail="内部回调令牌不匹配（X-Probe-Token）")


def _select_buckets(bucket_ids: Optional[List[int]]) -> List[int]:
    if bucket_ids is None:
        return list(BUCKET_IDS)
    return list(bucket_ids)


@app.post(
    "/api/probe/send",
    tags=["03-UDP探测核对"],
    summary="按同一版在用表向各出口采集器发送带桶号 UDP 探测包（不等回执）",
)
def probe_send(body: ProbeRoundIn) -> Dict[str, Any]:
    buckets = _select_buckets(body.bucket_ids)
    # 整批发送也在入口处一次性钉住表版本与快照，避免批次中途换表导致选口混用。
    table_version, snapshot = store.table_snapshot(buckets)
    sent = []
    for bucket in buckets:
        port = snapshot[bucket]
        nonce = uuid.uuid4().hex
        payload, nonce, ts_ms = encode_packet(bucket, nonce=nonce)
        target = EGRESS_TARGETS[port]
        host, port_no = send_udp(payload, target)
        store.record_probe_packet(
            nonce=nonce,
            bucket_id=bucket,
            expected_port=port,
            target=f"{host}:{port_no}",
            payload=payload.decode("utf-8", errors="replace").strip(),
            table_version=table_version,
        )
        sent.append(
            {
                "bucket_id": bucket,
                "nonce": nonce,
                "egress_port": port,
                "target": f"{host}:{port_no}",
                "payload": payload.decode("utf-8", errors="replace").strip(),
                "ts_ms": ts_ms,
                "table_version": table_version,
            }
        )
    return {
        "sent_count": len(sent),
        "table_version": table_version,
        "packets": sent,
        "protocol": "ECMP-PROBE-V1",
    }


@app.post(
    "/api/probe/round",
    tags=["03-UDP探测核对"],
    summary="发起一轮钉版探测：全程按同一版在用表实发 UDP 并核对出口，返回该轮结果与所用版号",
)
def probe_round(body: ProbeRoundIn) -> Dict[str, Any]:
    buckets = _select_buckets(body.bucket_ids)

    # 轮首在 Store 锁内钉住表版本 + 该版桶→出口快照。即使发包/等回执期间
    # 网管确认改道（table_version+1、整表替换），本轮仍按钉住的版本选口与核对，
    # 发起人拿到的始终是“同一版表”的一轮结果及其版号。
    round_ctx = store.start_round(bucket_ids=buckets, wait_seconds=body.wait_seconds)
    round_id = round_ctx["round_id"]
    pinned_version = int(round_ctx["table_version"])
    pinned_table = {int(b): str(p) for b, p in round_ctx["table_snapshot"].items()}

    try:
        nonces: List[str] = []
        packets: List[Dict[str, Any]] = []
        for bucket in buckets:
            port = pinned_table[bucket]
            nonce = uuid.uuid4().hex
            payload, nonce, ts_ms = encode_packet(bucket, nonce=nonce)
            target = EGRESS_TARGETS[port]
            host, port_no = send_udp(payload, target)
            store.record_probe_packet(
                nonce=nonce,
                bucket_id=bucket,
                expected_port=port,
                target=f"{host}:{port_no}",
                payload=payload.decode("utf-8", errors="replace").strip(),
                round_id=round_id,
                table_version=pinned_version,
            )
            nonces.append(nonce)
            packets.append(
                {
                    "bucket_id": bucket,
                    "nonce": nonce,
                    "expected_port": port,
                    "target": f"{host}:{port_no}",
                    "ts_ms": ts_ms,
                    "table_version": pinned_version,
                }
            )

        deadline = time.monotonic() + max(0.0, body.wait_seconds)
        while time.monotonic() < deadline:
            if store.receipts_ready(nonces):
                break
            time.sleep(0.05)

        # 定稿只按本轮钉版快照核对，并把摘要登记到该版本的核对槽；
        # 旧轮晚完成不会改写当前表版本的核对状态（见 Store.finish_round/observations）。
        round_rec = store.finish_round(round_id)
    except Exception as exc:
        # 发送/聚合异常时把轮次标记 failed，避免观测状态永久停在 running；异常仍上抛为 500
        store.fail_round(round_id, f"{type(exc).__name__}: {exc}")
        raise

    current_version = store.current_table_version()
    summary = round_rec.get("summary") or {}
    return {
        "round_at": int(time.time() * 1000),
        "protocol": "ECMP-PROBE-V1",
        "round_id": round_id,
        # 本轮实际使用（钉住）的在用表版本与快照
        "table_version": pinned_version,
        "table_snapshot": {str(b): pinned_table[b] for b in buckets},
        # 返回时刻的当前在用版本；与 table_version 不同即说明本轮期间发生过换表
        "current_table_version": current_version,
        "table_changed_during_round": current_version != pinned_version,
        "targets": EGRESS_TARGETS,
        "wait_seconds": body.wait_seconds,
        "total": summary.get("total", len(round_rec.get("rows", []))),
        "receipted": summary.get("receipted", 0),
        "matched": summary.get("matched", 0),
        "all_matched": summary.get("all_matched", False),
        "rows": round_rec.get("rows", []),
        "observed_buckets_by_port": summary.get("observed_buckets_by_port")
        or {p: [] for p in PORT_IDS},
        "late_receipt_count": summary.get("late_receipt_count", 0),
        "packets": packets,
    }


@app.post(
    "/api/internal/probe-receipt",
    tags=["03-UDP探测核对"],
    summary="出口采集器收到 UDP 包后的内部回执回调",
    dependencies=[Depends(_check_internal_token)],
)
def probe_receipt(body: ReceiptIn) -> Dict[str, Any]:
    receipt = store.record_receipt(
        port_id=body.port_id,
        bucket_id=body.bucket_id,
        nonce=body.nonce,
        collector_ts_ms=body.collector_ts_ms,
        raw=body.raw,
    )
    return {"ok": True, "receipt": receipt}


@app.get(
    "/api/probe/observations",
    tags=["03-UDP探测核对"],
    summary="查看当前在用表版本的核对状态（未核对/核对中/已核对）、当前轮矩阵与累计收包统计",
)
def probe_observations() -> Dict[str, Any]:
    return store.observations()


@app.get(
    "/api/probe/rounds",
    tags=["03-UDP探测核对"],
    summary="列出最近探测轮（含每轮钉住的表版本、状态与匹配汇总；新→旧）",
)
def list_probe_rounds(limit: int = 20) -> Dict[str, Any]:
    limit = max(1, min(int(limit), 100))
    return {"rounds": store.list_rounds(limit=limit)}


@app.get(
    "/api/probe/rounds/{round_id}",
    tags=["03-UDP探测核对"],
    summary="查看某个探测轮详情：钉住的表版本/快照、逐桶核对行、迟到回执记录",
)
def get_probe_round(round_id: str) -> Dict[str, Any]:
    round_rec = store.get_round(round_id)
    if round_rec is None:
        raise HTTPException(status_code=404, detail=f"探测轮不存在: {round_id}")
    return round_rec


# ---------------------------------------------------------------- 审计 / 重置

@app.get("/api/audit", tags=["04-审计与重置"], summary="查看最近审计事件（速率/约束/方案/生效/拒绝）")
def get_audit(limit: int = 100) -> Dict[str, Any]:
    limit = max(1, min(limit, 500))
    return {"events": store.audit_tail(limit)}


@app.post("/api/reset", tags=["04-审计与重置"], summary="恢复预置种子基线（清空方案与探测记录）")
def reset_state() -> Dict[str, Any]:
    return store.reset()
