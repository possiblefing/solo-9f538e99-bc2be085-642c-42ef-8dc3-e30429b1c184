"""FastAPI 历史查询网页：源目录成组修改、提交点查询、捕获进度。

初始化未完成（phase != STREAMING）时，所有历史查询接口返回 503，
不对外开放尚未完整的历史；源目录修改走源库自身事务，不受此限制。
"""
from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Annotated, Literal, Union

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field, field_validator

from .capture import CaptureWorker
from .config import settings
from .source import ReceiptConflict, SourceDB, SourceError
from .storage import (
    STATUS_MATCH,
    STATUS_MISMATCH,
    STATUS_NOT_FOUND,
    STATUS_PENDING,
    HistoryStore,
    lsn_to_num,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("web")

SHA256_RE = r"^[0-9a-fA-F]{64}$"


def _check_sha(v: str) -> str:
    import re

    if not re.match(SHA256_RE, v):
        raise ValueError("sha256 必须是 64 位十六进制")
    return v


class _Columns(BaseModel):
    """增/改共用的四列固定字段，严格拒绝额外列。"""

    artifact_no: int = Field(gt=0)
    service_name: str = Field(min_length=1, max_length=200)
    version: str = Field(min_length=1, max_length=100)
    sha256: str

    @field_validator("sha256")
    @classmethod
    def _sha(cls, v: str) -> str:
        return _check_sha(v)


class InsertOp(_Columns):
    op: Literal["insert"]


class UpdateOp(_Columns):
    op: Literal["update"]


class DeleteOp(BaseModel):
    op: Literal["delete"]
    artifact_no: int = Field(gt=0)


AnyOp = Annotated[
    Union[InsertOp, UpdateOp, DeleteOp], Field(discriminator="op")
]


class BatchRequest(BaseModel):
    operations: list[AnyOp] = Field(min_length=1)


class ReceiptRequest(BaseModel):
    """部署回执录入：唯一部署号 + 制品编号 + 实际 SHA-256。"""

    deployment_no: str = Field(min_length=1, max_length=100)
    artifact_no: int = Field(gt=0)
    actual_sha256: str

    @field_validator("actual_sha256")
    @classmethod
    def _sha(cls, v: str) -> str:
        return _check_sha(v)


store = HistoryStore(settings.sqlite_path)
source = SourceDB(settings)
worker = CaptureWorker(store, source, settings)


@asynccontextmanager
async def lifespan(app: FastAPI):
    worker.start()
    try:
        yield
    finally:
        worker.stop()
        store.close()


app = FastAPI(title="制品目录历史查询", lifespan=lifespan)


def _require_ready() -> None:
    if not store.is_ready():
        progress = store.get_progress()
        raise HTTPException(
            status_code=503,
            detail={
                "message": "捕获初始化尚未完成，历史暂不开放",
                "phase": progress.get("phase"),
                "last_error": progress.get("last_error"),
            },
        )


# --------------------------------------------------------------------- 页面
@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(
        os.path.join(os.path.dirname(__file__), "static", "index.html")
    )


# --------------------------------------------------------------------- 进度
@app.get("/api/progress")
def api_progress() -> dict:
    return store.get_progress()


# --------------------------------------------------------------- 源目录读写
@app.get("/api/source/artifacts")
def api_source_list() -> dict:
    return {"artifacts": source.list_artifacts()}


@app.post("/api/source/operations")
def api_batch_write(req: BatchRequest) -> dict:
    """成组修改源目录；整组在一个源事务内提交，失败整体回滚。"""
    payload = [op.model_dump() for op in req.operations]
    try:
        result = source.apply_operations(payload)
    except SourceError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"源库错误: {exc}")
    result["operations"] = len(payload)
    return result


# ---------------------------------------------------------------- 历史查询
@app.get("/api/points")
def api_points() -> dict:
    _require_ready()
    return {"points": store.get_points()}


@app.get("/api/directory")
def api_directory(point: str) -> JSONResponse:
    """按提交点（LSN，如 0/16B3748）查看该时刻的整张目录。"""
    _require_ready()
    try:
        lsn_num = lsn_to_num(point)
    except (ValueError, IndexError):
        raise HTTPException(status_code=400, detail="point 必须是 LSN，形如 0/16B3748")
    points = store.get_points()
    valid_nums = {p["lsn_num"] for p in points}
    if lsn_num not in valid_nums:
        raise HTTPException(
            status_code=404,
            detail="该 LSN 不是已捕获的提交点，请先在 /api/points 中选择",
        )
    return JSONResponse(
        {
            "point": point,
            "point_lsn_num": lsn_num,
            "artifacts": store.get_directory_at(lsn_num),
        }
    )


@app.get("/api/history/{artifact_no}")
def api_artifact_history(artifact_no: int) -> dict:
    """单个制品编号的完整变更链；删除后重用编号，旧历史也全部保留。"""
    _require_ready()
    return {
        "artifact_no": artifact_no,
        "history": store.get_history_of(artifact_no),
    }


# ---------------------------------------------------------------- 部署回执
def _frozen_receipt_view(row: dict) -> dict:
    """已捕获回执：结论在捕获事务内冻结，并附上当时目录快照作为判定依据。"""
    lsn_num = row["commit_lsn_num"]
    then_state = store.get_artifact_state_at_point(row["artifact_no"], lsn_num)
    return {
        "deployment_no": row["deployment_no"],
        "artifact_no": row["artifact_no"],
        "actual_sha256": row["actual_sha256"],
        "submitted_at": row["submitted_at"],
        "status": row["status"],
        "captured": True,
        "commit_lsn": row["commit_lsn"],
        "xid": row["xid"],
        "captured_at": row["captured_at"],
        "directory_at_submission": then_state,  # 回执提交时刻的目录（当前目录不参与）
    }


@app.post("/api/receipts")
def api_create_receipt(req: ReceiptRequest) -> JSONResponse:
    """录入部署回执。

    回执先在源库事务内持久化（响应丢失/断线/重启都不会漏），再由逻辑复制
    流按源事务提交顺序捕获并冻结核对结论：
    - 同号同内容重试：幂等返回原回执与原状态，不产生新结论；
    - 同号异内容：409 冲突，源库旧记录不可改写；
    - 已提交但捕获未追上：status=PENDING 待核对，绝不按当前目录提前判定。
    """
    # 复制槽建立前提交的回执不会进入逻辑流——初始化窗口禁止录入，杜绝漏判。
    if not store.is_ready():
        progress = store.get_progress()
        raise HTTPException(
            status_code=503,
            detail={
                "message": "捕获初始化尚未完成，请稍后再录入回执",
                "phase": progress.get("phase"),
                "last_error": progress.get("last_error"),
            },
        )
    try:
        saved, inserted = source.insert_receipt(
            req.deployment_no, req.artifact_no, req.actual_sha256
        )
    except ReceiptConflict as exc:
        raise HTTPException(
            status_code=409,
            detail={
                "message": "同号回执内容不一致，已存在的回执不可改写",
                "existing": exc.existing,
                "submitted": req.model_dump(),
            },
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"源库错误: {exc}")

    frozen = store.get_receipt(req.deployment_no)
    if frozen is None:
        # 已落源库但本地复制流尚未追到该提交点：待核对，不提前给结论
        body = {
            **saved,
            "status": STATUS_PENDING,
            "captured": False,
            "inserted": inserted,
            "message": "回执已提交，等待捕获后按提交时刻目录核对",
        }
        return JSONResponse(body, status_code=202)
    body = {
        **_frozen_receipt_view(frozen),
        "inserted": inserted,
    }
    return JSONResponse(body, status_code=200)


@app.get("/api/receipts")
def api_list_receipts() -> dict:
    """回执与核对状态一览：已冻结的本地结论 + 源库已提交但未捕获的 PENDING。

    合并源库（权威持久化）与本地（冻结结论）两侧，保证任何已提交回执
    都会出现；PENDING 项等捕获追上后由同一视图自动转为冻结结论。
    """
    items: dict[str, dict] = {}
    try:
        for r in source.list_receipts():
            items[r["deployment_no"]] = {
                **r,
                "status": STATUS_PENDING,
                "captured": False,
            }
    except Exception as exc:  # 源库瞬断时仍可展示已冻结的本地结论
        log.warning("list source receipts failed: %r", exc)
    for row in store.list_receipts():
        items[row["deployment_no"]] = _frozen_receipt_view(row)
    ordered = sorted(
        items.values(),
        key=lambda x: (x.get("submitted_at") or "", x["deployment_no"]),
        reverse=True,
    )
    summary = {
        STATUS_MATCH: 0,
        STATUS_MISMATCH: 0,
        STATUS_NOT_FOUND: 0,
        STATUS_PENDING: 0,
    }
    for it in ordered:
        summary[it["status"]] = summary.get(it["status"], 0) + 1
    return {"receipts": ordered, "summary": summary}


@app.get("/api/receipts/{deployment_no}")
def api_get_receipt(deployment_no: str) -> dict:
    """单个回执：已捕获返回冻结结论与当时目录；未捕获但源库已存在返回 PENDING。"""
    frozen = store.get_receipt(deployment_no)
    if frozen is not None:
        return _frozen_receipt_view(frozen)
    try:
        saved = source.get_receipt(deployment_no)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"源库错误: {exc}")
    if saved is None:
        raise HTTPException(status_code=404, detail="该部署号不存在")
    return {**saved, "status": STATUS_PENDING, "captured": False}
