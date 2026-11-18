"""源 PostgreSQL 访问：固定结构的增/改/删、快照基线、复制槽推进。

所有写接口都只操作 artifacts 表的四列固定结构，不接受任意 SQL。
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

import psycopg2
import psycopg2.errors
import psycopg2.extras

from .config import Settings

FIXED_COLUMNS = ("artifact_no", "service_name", "version", "sha256")


class SourceError(Exception):
    pass


class ReceiptConflict(Exception):
    """同号回执内容不一致：源库已持久化的回执不可改写。"""

    def __init__(self, existing: dict[str, Any]) -> None:
        super().__init__(
            f"deployment_no={existing['deployment_no']} 已存在且内容不同"
        )
        self.existing = existing


class SourceDB:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    @contextmanager
    def connect(self) -> Iterator[psycopg2.extensions.connection]:
        conn = psycopg2.connect(self._settings.pg_dsn)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def ensure_schema(self) -> None:
        """幂等建表 + 空表播种（固定结构，无 DDL 变更通道）。"""
        import os

        sql_path = os.path.join(
            os.path.dirname(os.path.dirname(__file__)), "init", "01_schema.sql"
        )
        with self.connect() as conn, conn.cursor() as cur:
            with open(sql_path, "r", encoding="utf-8") as fh:
                cur.execute(fh.read())

    # ------------------------------------------------------------- 业务写入
    def apply_operations(self, operations: list[dict[str, Any]]) -> dict[str, Any]:
        """成组修改源目录：全部操作在同一个源事务里，要么全成功要么全回滚。"""
        inserted = updated = deleted = 0
        with self.connect() as conn, conn.cursor() as cur:
            for op in operations:
                kind = op["op"]
                if kind == "insert":
                    cur.execute(
                        "INSERT INTO artifacts(artifact_no, service_name, version,"
                        " sha256) VALUES (%s, %s, %s, %s)",
                        (
                            op["artifact_no"],
                            op["service_name"],
                            op["version"],
                            op["sha256"],
                        ),
                    )
                    inserted += 1
                elif kind == "update":
                    cur.execute(
                        "UPDATE artifacts SET service_name=%s, version=%s,"
                        " sha256=%s WHERE artifact_no=%s",
                        (
                            op["service_name"],
                            op["version"],
                            op["sha256"],
                            op["artifact_no"],
                        ),
                    )
                    if cur.rowcount == 0:
                        raise SourceError(
                            f"UPDATE 失败：artifact_no={op['artifact_no']} 不存在"
                        )
                    updated += 1
                elif kind == "delete":
                    cur.execute(
                        "DELETE FROM artifacts WHERE artifact_no=%s",
                        (op["artifact_no"],),
                    )
                    if cur.rowcount == 0:
                        raise SourceError(
                            f"DELETE 失败：artifact_no={op['artifact_no']} 不存在"
                        )
                    deleted += 1
                else:  # pydantic 已拦截，这里只是防御
                    raise SourceError(f"不支持的操作类型: {kind}")
        return {"inserted": inserted, "updated": updated, "deleted": deleted}

    def list_artifacts(self) -> list[dict[str, Any]]:
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT artifact_no, service_name, version, sha256"
                " FROM artifacts ORDER BY artifact_no"
            )
            return [dict(zip(FIXED_COLUMNS, row)) for row in cur.fetchall()]

    # ------------------------------------------------------------- 回执持久化
    def insert_receipt(
        self, deployment_no: str, artifact_no: int, actual_sha256: str
    ) -> tuple[dict[str, Any], bool]:
        """在源库事务内持久化部署回执。

        回执先落源库（即使 HTTP 响应丢失，记录仍在），再由逻辑复制流捕获。
        返回 (回执行, 是否本次新插入)：
        - 同号同内容重试：不新增、不报错，返回已存在行与 False（幂等）；
        - 同号异内容：抛 ReceiptConflict，旧行绝不被改写；
        - 新号：插入并返回 True。
        """
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT deployment_no, artifact_no, actual_sha256,"
                " submitted_at FROM deployment_receipts"
                " WHERE deployment_no=%s",
                (deployment_no,),
            )
            row = cur.fetchone()
            if row is not None:
                existing = {
                    "deployment_no": row[0],
                    "artifact_no": row[1],
                    "actual_sha256": row[2],
                    "submitted_at": row[3].isoformat() if row[3] else None,
                }
                if (
                    existing["artifact_no"] == artifact_no
                    and existing["actual_sha256"].lower() == actual_sha256.lower()
                ):
                    return existing, False
                raise ReceiptConflict(existing)
            # 并发同号提交可能双双通过上面的 SELECT，在 INSERT 上撞源库主键：
            # 用保存点兜住唯一冲突，回滚后重读，按幂等/冲突规则给出确定结论。
            cur.execute("SAVEPOINT receipt_insert")
            try:
                cur.execute(
                    "INSERT INTO deployment_receipts"
                    "(deployment_no, artifact_no, actual_sha256)"
                    " VALUES (%s, %s, %s)"
                    " RETURNING submitted_at",
                    (deployment_no, artifact_no, actual_sha256),
                )
                submitted_at = cur.fetchone()[0]
            except psycopg2.errors.UniqueViolation:
                cur.execute("ROLLBACK TO SAVEPOINT receipt_insert")
                cur.execute(
                    "SELECT deployment_no, artifact_no, actual_sha256,"
                    " submitted_at FROM deployment_receipts"
                    " WHERE deployment_no=%s",
                    (deployment_no,),
                )
                row = cur.fetchone()
                existing = {
                    "deployment_no": row[0],
                    "artifact_no": row[1],
                    "actual_sha256": row[2],
                    "submitted_at": row[3].isoformat() if row[3] else None,
                }
                if (
                    existing["artifact_no"] == artifact_no
                    and existing["actual_sha256"].lower()
                    == actual_sha256.lower()
                ):
                    return existing, False
                raise ReceiptConflict(existing)
        return (
            {
                "deployment_no": deployment_no,
                "artifact_no": artifact_no,
                "actual_sha256": actual_sha256,
                "submitted_at": submitted_at.isoformat() if submitted_at else None,
            },
            True,
        )

    def get_receipt(self, deployment_no: str) -> dict[str, Any] | None:
        """查询源库已持久化的回执（用于响应丢失后重试时确认记录未漏）。"""
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT deployment_no, artifact_no, actual_sha256, submitted_at"
                " FROM deployment_receipts WHERE deployment_no=%s",
                (deployment_no,),
            )
            row = cur.fetchone()
            if row is None:
                return None
            return {
                "deployment_no": row[0],
                "artifact_no": row[1],
                "actual_sha256": row[2],
                "submitted_at": row[3].isoformat() if row[3] else None,
            }

    def count_receipts(self) -> int:
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM deployment_receipts")
            return cur.fetchone()[0]

    def list_receipts(self) -> list[dict[str, Any]]:
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT deployment_no, artifact_no, actual_sha256, submitted_at"
                " FROM deployment_receipts ORDER BY submitted_at, deployment_no"
            )
            return [
                {
                    "deployment_no": r[0],
                    "artifact_no": r[1],
                    "actual_sha256": r[2],
                    "submitted_at": r[3].isoformat() if r[3] else None,
                }
                for r in cur.fetchall()
            ]

    # ------------------------------------------------------------- 复制槽
    def slot_exists(self, slot_name: str) -> bool:
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s",
                (slot_name,),
            )
            return cur.fetchone() is not None

    def create_slot_with_snapshot(
        self, slot_name: str
    ) -> tuple[str, psycopg2.extensions.connection, str]:
        """创建逻辑复制槽并返回 (consistent_point LSN, 持有快照的连接, snapshot_id)。

        在一条普通连接的事务里先建槽（拿到槽的一致性 LSN），再
        pg_export_snapshot() 导出同一时刻快照；事务在基线读取完成前保持
        打开，另一条普通连接 SET TRANSACTION SNAPSHOT 复用该快照做基线，
        保证基线与复制流起点严格一致。兼容 PG 14/15/16。
        """
        conn = psycopg2.connect(self._settings.pg_dsn)
        conn.autocommit = False
        cur = conn.cursor()
        try:
            cur.execute("BEGIN")
            cur.execute(
                "SELECT lsn::text FROM pg_create_logical_replication_slot(%s, %s)",
                (slot_name, "test_decoding"),
            )
            consistent_lsn = cur.fetchone()[0]
            cur.execute("SELECT pg_export_snapshot()")
            snapshot_id = cur.fetchone()[0]
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise
        return consistent_lsn, conn, snapshot_id

    def baseline_rows_using_snapshot(self, snapshot_id: str) -> list[tuple]:
        """在普通连接上复用导出快照，读取基线时刻整目录。"""
        conn = psycopg2.connect(self._settings.pg_dsn)
        try:
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                cur.execute("SET TRANSACTION SNAPSHOT %s", (snapshot_id,))
                cur.execute(
                    "SELECT artifact_no, service_name, version, sha256"
                    " FROM artifacts ORDER BY artifact_no"
                )
                rows = cur.fetchall()
            conn.rollback()  # 只读事务，回滚即可释放快照引用
            return rows
        finally:
            conn.close()
