"""SQLite 历史库：只增不改的变更日志 + 部署回执 + 捕获状态。

关键约束：
- 所有写入在一把进程内锁内串行化，SQLite 开启 WAL；
- 一个源事务的全部行变更（含制品目录变更与回执插入）与该事务的提交点
  在同一个 SQLite 事务里落盘，保证多行事务整体可见、不会出现半条事务；
- 回执核对结论在落盘同一事务内、按"回执提交时刻（严格早于该提交 LSN）
  的目录"计算并冻结，之后任何换版都不会改写旧结论；
- 复制槽的推进位置（last_commit_lsn）与对应数据在同一事务更新，
  崩溃重启后靠 xid 去重，绝不重复、也不丢数据。
"""
from __future__ import annotations

import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Iterable

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS capture_state (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS txns (
    xid            INTEGER PRIMARY KEY,
    commit_lsn     TEXT NOT NULL,
    commit_lsn_num INTEGER NOT NULL,
    commit_ts      TEXT
);

CREATE TABLE IF NOT EXISTS artifact_history (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    artifact_no  INTEGER NOT NULL,
    change_type  TEXT NOT NULL,              -- BASELINE / INSERT / UPDATE / DELETE
    service_name TEXT,
    version      TEXT,
    sha256       TEXT,
    xid          INTEGER,
    commit_lsn   TEXT,
    commit_lsn_num INTEGER,
    captured_at  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_hist_artifact ON artifact_history(artifact_no, id);
CREATE INDEX IF NOT EXISTS idx_hist_lsn ON artifact_history(commit_lsn_num);

-- 回执仅增日志：源库 deployment_receipts 的每次插入原样留痕
CREATE TABLE IF NOT EXISTS receipt_history (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    deployment_no  TEXT NOT NULL,
    artifact_no    INTEGER NOT NULL,
    actual_sha256  TEXT NOT NULL,
    submitted_at   TEXT,
    status         TEXT NOT NULL,            -- 落盘当刻冻结的核对结论
    xid            INTEGER NOT NULL,
    commit_lsn     TEXT NOT NULL,
    commit_lsn_num INTEGER NOT NULL,
    captured_at    TEXT NOT NULL
);

-- 回执当前状态表：只 INSERT 不 UPDATE，结论一旦冻结不可变。
-- 同号重试在源库即被主键拒绝，因此这里每个 deployment_no 至多一行。
CREATE TABLE IF NOT EXISTS receipt_status (
    deployment_no  TEXT PRIMARY KEY,
    artifact_no    INTEGER NOT NULL,
    actual_sha256  TEXT NOT NULL,
    submitted_at   TEXT,
    status         TEXT NOT NULL,            -- MATCH / MISMATCH / NOT_FOUND
    xid            INTEGER NOT NULL,
    commit_lsn     TEXT NOT NULL,
    commit_lsn_num INTEGER NOT NULL,
    captured_at    TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_receipt_lsn ON receipt_status(commit_lsn_num);
"""

PHASE_INITIALIZING = "INITIALIZING"
PHASE_STREAMING = "STREAMING"
PHASE_ERROR = "ERROR"

# 回执核对结论
STATUS_MATCH = "MATCH"            # 编号存在且 SHA-256 与回执提交时刻目录一致
STATUS_MISMATCH = "MISMATCH"      # 编号存在但摘要不符
STATUS_NOT_FOUND = "NOT_FOUND"    # 回执提交时刻目录中该编号不存在（含已删除）
STATUS_PENDING = "PENDING"        # 回执已在源库提交，但本地尚未捕获到其提交点


def lsn_to_num(lsn: str) -> int:
    """'0/16B3748' -> 整数，便于比较先后。"""
    high, low = lsn.split("/", 1)
    return (int(high, 16) << 32) | int(low, 16)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


class HistoryStore:
    def __init__(self, path: str, receipt_table: str = "deployment_receipts") -> None:
        import os

        directory = os.path.dirname(path) or "."
        os.makedirs(directory, exist_ok=True)
        self._receipt_table = receipt_table
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            path, check_same_thread=False, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=FULL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------ state
    def _get_state(self, key: str) -> str | None:
        row = self._conn.execute(
            "SELECT value FROM capture_state WHERE key=?", (key,)
        ).fetchone()
        return row["value"] if row else None

    def get_state(self) -> dict[str, str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT key, value FROM capture_state"
            ).fetchall()
            return {r["key"]: r["value"] for r in rows}

    def get_phase(self) -> str:
        return self._get_state("phase") or PHASE_INITIALIZING

    def is_ready(self) -> bool:
        return self.get_phase() == PHASE_STREAMING

    def _set_many(self, items: dict[str, Any]) -> None:
        self._conn.executemany(
            """
            INSERT INTO capture_state(key, value) VALUES(?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            [(k, str(v)) for k, v in items.items()],
        )

    def mark_initializing(self, slot_name: str) -> None:
        with self._lock:
            self._set_many(
                {
                    "phase": PHASE_INITIALIZING,
                    "slot_name": slot_name,
                    "initialized_at": utc_now_iso(),
                    "last_error": "",
                }
            )

    def mark_error(self, message: str) -> None:
        with self._lock:
            self._set_many({"phase": PHASE_ERROR, "last_error": message})

    def clear_error(self) -> None:
        with self._lock:
            self._set_many({"last_error": ""})

    def update_last_message_lsn(self, lsn: str) -> None:
        with self._lock:
            self._set_many({"last_message_lsn": lsn})

    # ----------------------------------------------------------------- writes
    def save_baseline(
        self, rows: Iterable[sqlite3.Row | tuple[int, str, str, str]], lsn: str
    ) -> None:
        """整批基线与基线提交点在一个 SQLite 事务里落盘。"""
        now = utc_now_iso()
        lsn_num = lsn_to_num(lsn)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._set_many(
                    {
                        "phase": PHASE_INITIALIZING,
                        "baseline_lsn": lsn,
                        "baseline_lsn_num": lsn_num,
                        "baseline_captured_at": now,
                    }
                )
                payload = [
                    (
                        r[0],
                        "BASELINE",
                        r[1],
                        r[2],
                        r[3],
                        None,
                        lsn,
                        lsn_num,
                        now,
                    )
                    for r in rows
                ]
                self._conn.executemany(
                    """
                    INSERT INTO artifact_history(
                        artifact_no, change_type, service_name, version, sha256,
                        xid, commit_lsn, commit_lsn_num, captured_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    payload,
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def mark_streaming(self) -> None:
        with self._lock:
            self._set_many({"phase": PHASE_STREAMING, "streaming_at": utc_now_iso()})

    def _evaluate_receipt(self, change: dict[str, Any], lsn_num: int) -> str:
        """按回执提交时刻的目录判定结论（在落盘同一事务内、本事务变更已写后调用）。

        取该编号截至本提交点（含同一源事务）的最后一条变更：无记录或最后一条
        是 DELETE => 编号不存在；否则比较 SHA-256。
        - 同一源事务内先 INSERT 再录回执：本事务变更已在同事务落盘，纳入判定；
        - 不同事务之间仍严格按提交顺序，回执提交之后才发生的换版（更大 LSN）
          不可见，结论绝不会被提交后的当前目录提前/反向影响。
        """
        row = self._conn.execute(
            """
            SELECT change_type, sha256 FROM artifact_history
            WHERE id = (
                SELECT MAX(id) FROM artifact_history
                WHERE artifact_no = ? AND commit_lsn_num <= ?
            )
            """,
            (change["artifact_no"], lsn_num),
        ).fetchone()
        if row is None or row["change_type"] == "DELETE":
            return STATUS_NOT_FOUND
        # SHA-256 十六进制大小写不敏感，按小写归一后比较
        if (row["sha256"] or "").lower() == change["actual_sha256"].lower():
            return STATUS_MATCH
        return STATUS_MISMATCH

    def persist_transaction(
        self,
        xid: int,
        commit_lsn: str,
        commit_ts: str | None,
        changes: list[dict[str, Any]],
    ) -> bool:
        """落盘一个已提交源事务。返回 True=新写入，False=重复事务（已跳过）。

        同一源事务内的制品目录变更与回执插入在同一个 SQLite 事务提交，
        回执结论也在其中一次性冻结，保证"按提交顺序、按提交时刻目录判定"。
        """
        lsn_num = lsn_to_num(commit_lsn)
        now = utc_now_iso()
        with self._lock:
            existed = self._conn.execute(
                "SELECT 1 FROM txns WHERE xid=?", (xid,)
            ).fetchone()
            if existed:
                return False
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "INSERT INTO txns(xid, commit_lsn, commit_lsn_num, commit_ts)"
                    " VALUES (?, ?, ?, ?)",
                    (xid, commit_lsn, lsn_num, commit_ts),
                )
                artifact_changes = [
                    c for c in changes if c.get("table") != self._receipt_table
                ]
                receipt_changes = [
                    c
                    for c in changes
                    if c.get("table") == self._receipt_table
                    and c["change_type"] == "INSERT"
                ]
                self._conn.executemany(
                    """
                    INSERT INTO artifact_history(
                        artifact_no, change_type, service_name, version, sha256,
                        xid, commit_lsn, commit_lsn_num, captured_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            c["artifact_no"],
                            c["change_type"],
                            c.get("service_name"),
                            c.get("version"),
                            c.get("sha256"),
                            xid,
                            commit_lsn,
                            lsn_num,
                            now,
                        )
                        for c in artifact_changes
                    ],
                )
                # 先落目录变更、再在同一事务内评估回执：此时本事务的目录变更
                # 已可见并纳入"截至本提交点"的目录；其他事务的提交按 LSN 严格
                # 排序，回执提交之后才发生的换版永远不可见（不拿当前目录预判）。
                for rc in receipt_changes:
                    status = self._evaluate_receipt(rc, lsn_num)
                    self._conn.execute(
                        """
                        INSERT INTO receipt_history(
                            deployment_no, artifact_no, actual_sha256, submitted_at,
                            status, xid, commit_lsn, commit_lsn_num, captured_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            rc["deployment_no"],
                            rc["artifact_no"],
                            rc["actual_sha256"],
                            rc.get("submitted_at"),
                            status,
                            xid,
                            commit_lsn,
                            lsn_num,
                            now,
                        ),
                    )
                    # 只 INSERT 不 UPDATE：结论冻结后永不可被后续换版改写。
                    # 源库主键已保证同号只有一条，冲突即暴露程序缺陷。
                    self._conn.execute(
                        """
                        INSERT INTO receipt_status(
                            deployment_no, artifact_no, actual_sha256, submitted_at,
                            status, xid, commit_lsn, commit_lsn_num, captured_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            rc["deployment_no"],
                            rc["artifact_no"],
                            rc["actual_sha256"],
                            rc.get("submitted_at"),
                            status,
                            xid,
                            commit_lsn,
                            lsn_num,
                            now,
                        ),
                    )
                # 槽位推进位置与数据同事务落盘
                self._set_many(
                    {
                        "last_commit_lsn": commit_lsn,
                        "last_commit_lsn_num": lsn_num,
                        "last_xid": xid,
                    }
                )
                self._conn.execute("COMMIT")
                return True
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    # ------------------------------------------------------------------ reads
    def get_points(self) -> list[dict[str, Any]]:
        with self._lock:
            points: list[dict[str, Any]] = []
            baseline_lsn = self._get_state("baseline_lsn")
            if baseline_lsn:
                count = self._conn.execute(
                    "SELECT COUNT(*) AS c FROM artifact_history"
                    " WHERE change_type='BASELINE'"
                ).fetchone()["c"]
                points.append(
                    {
                        "kind": "BASELINE",
                        "lsn": baseline_lsn,
                        "lsn_num": lsn_to_num(baseline_lsn),
                        "xid": None,
                        "commit_ts": self._get_state("baseline_captured_at"),
                        "change_count": count,
                        "receipt_count": 0,
                    }
                )
            for row in self._conn.execute(
                """
                SELECT t.xid, t.commit_lsn, t.commit_lsn_num, t.commit_ts,
                       (SELECT COUNT(*) FROM artifact_history h
                         WHERE h.xid = t.xid) AS change_count,
                       (SELECT COUNT(*) FROM receipt_history r
                         WHERE r.xid = t.xid) AS receipt_count
                FROM txns t ORDER BY t.commit_lsn_num, t.xid
                """
            ).fetchall():
                points.append(
                    {
                        "kind": "TXN",
                        "lsn": row["commit_lsn"],
                        "lsn_num": row["commit_lsn_num"],
                        "xid": row["xid"],
                        "commit_ts": row["commit_ts"],
                        "change_count": row["change_count"],
                        "receipt_count": row["receipt_count"],
                    }
                )
            return points

    def get_directory_at(self, lsn_num: int) -> list[dict[str, Any]]:
        """查看某个提交点（含）为止的整目录：每个编号取最后一条变更。"""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT artifact_no, service_name, version, sha256, change_type
                FROM artifact_history
                WHERE id IN (
                    SELECT MAX(id) FROM artifact_history
                    WHERE commit_lsn_num <= ?
                    GROUP BY artifact_no
                )
                AND change_type != 'DELETE'
                ORDER BY artifact_no
                """,
                (lsn_num,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_history_of(self, artifact_no: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT artifact_no, change_type, service_name, version, sha256,
                       xid, commit_lsn, commit_lsn_num, captured_at
                FROM artifact_history WHERE artifact_no=?
                ORDER BY id
                """,
                (artifact_no,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_artifact_state_at_point(
        self, artifact_no: int, lsn_num: int
    ) -> dict[str, Any] | None:
        """某编号截至该回执提交点（含同一源事务）的最后状态；无记录/已删返回 None。

        用于回放回执当时的判定依据，与 _evaluate_receipt 同一谓词。
        """
        with self._lock:
            row = self._conn.execute(
                """
                SELECT artifact_no, service_name, version, sha256, change_type
                FROM artifact_history
                WHERE id = (
                    SELECT MAX(id) FROM artifact_history
                    WHERE artifact_no = ? AND commit_lsn_num <= ?
                )
                """,
                (artifact_no, lsn_num),
            ).fetchone()
            if row is None or row["change_type"] == "DELETE":
                return None
            return dict(row)

    # ------------------------------------------------------------- 回执查询
    def get_receipt(self, deployment_no: str) -> dict[str, Any] | None:
        """已捕获回执的冻结状态；未捕获返回 None（调用方据此判定 PENDING）。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM receipt_status WHERE deployment_no=?",
                (deployment_no,),
            ).fetchone()
            return dict(row) if row else None

    def list_receipts(self, limit: int = 200) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM receipt_status
                ORDER BY commit_lsn_num DESC, deployment_no DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def count_receipts(self) -> int:
        with self._lock:
            return self._conn.execute(
                "SELECT COUNT(*) AS c FROM receipt_status"
            ).fetchone()["c"]

    def get_progress(self) -> dict[str, Any]:
        with self._lock:
            state = self.get_state()
            txn_count = self._conn.execute(
                "SELECT COUNT(*) AS c FROM txns"
            ).fetchone()["c"]
            history_rows = self._conn.execute(
                "SELECT COUNT(*) AS c FROM artifact_history"
            ).fetchone()["c"]
            receipt_rows = self._conn.execute(
                "SELECT COUNT(*) AS c FROM receipt_status"
            ).fetchone()["c"]
            return {
                "phase": state.get("phase", PHASE_INITIALIZING),
                "slot_name": state.get("slot_name"),
                "baseline_lsn": state.get("baseline_lsn"),
                "last_commit_lsn": state.get("last_commit_lsn"),
                "last_message_lsn": state.get("last_message_lsn"),
                "last_xid": int(state["last_xid"]) if state.get("last_xid") else None,
                "captured_transactions": txn_count,
                "history_rows": history_rows,
                "receipt_rows": receipt_rows,
                "last_error": state.get("last_error") or None,
                "initialized_at": state.get("initialized_at"),
            }
