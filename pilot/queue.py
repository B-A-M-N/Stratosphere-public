"""Separate local SQLite task queue for the disposable project pilot.

Intentionally decoupled from Stratosphere's registry database so coordination
state never lives inside the transport layer.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Iterator, Optional


class PilotQueue:
    def __init__(self, db_path: Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS pilot_tasks (
                task_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                description TEXT NOT NULL,
                allowed_paths_json TEXT NOT NULL,
                status TEXT NOT NULL,
                scratch_branch TEXT,
                base_commit TEXT,
                scratch_commit TEXT,
                patch_sha256 TEXT,
                test_evidence_json TEXT,
                review_verdict TEXT,
                review_notes TEXT,
                reviewed_commit TEXT,
                owner_approved_merge INTEGER NOT NULL DEFAULT 0,
                merged_commit TEXT,
                error_message TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pilot_audit_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL,
                role TEXT NOT NULL,
                action TEXT NOT NULL,
                agent_id TEXT,
                local_request_id TEXT,
                details_json TEXT,
                created_at TEXT NOT NULL,
                FOREIGN KEY(task_id) REFERENCES pilot_tasks(task_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS relay_jobs (
                job_id TEXT PRIMARY KEY,
                source_bridge_id TEXT NOT NULL,
                source_receipt_id TEXT NOT NULL,
                source_sequence INTEGER NOT NULL,
                source_channel TEXT NOT NULL,
                project_id TEXT NOT NULL,
                test_id TEXT NOT NULL,
                nonce TEXT NOT NULL,
                status TEXT NOT NULL,
                cursor_acked INTEGER NOT NULL DEFAULT 0,
                return_agent_id TEXT NOT NULL,
                return_idempotency_key TEXT NOT NULL,
                return_local_request_id TEXT,
                return_provider_request_id TEXT,
                return_status TEXT,
                return_reply_verified INTEGER NOT NULL DEFAULT 0,
                error_code TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(source_bridge_id, source_receipt_id)
            );
            CREATE TABLE IF NOT EXISTS relay_legs (
                leg_id TEXT PRIMARY KEY,
                job_id TEXT NOT NULL,
                leg_name TEXT NOT NULL,
                provider TEXT NOT NULL,
                agent_id TEXT NOT NULL,
                expected_thread_id TEXT,
                idempotency_key TEXT NOT NULL,
                status TEXT NOT NULL,
                local_request_id TEXT,
                provider_request_id TEXT,
                provider_message_id TEXT,
                observed_thread_id TEXT,
                reply_verified INTEGER NOT NULL DEFAULT 0,
                error_code TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(job_id, leg_name),
                FOREIGN KEY(job_id) REFERENCES relay_jobs(job_id) ON DELETE CASCADE
            );
            """
        )

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        if self._conn.in_transaction:
            yield self._conn
            return
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield self._conn
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def close(self) -> None:
        self._conn.close()

    def enqueue_task(
        self,
        task_id: str,
        title: str,
        description: str,
        allowed_paths: list[str],
    ) -> dict[str, Any]:
        now = datetime.now(timezone.utc).isoformat()
        self._conn.execute(
            """INSERT INTO pilot_tasks
               (task_id, title, description, allowed_paths_json, status, created_at, updated_at)
               VALUES (?,?,?,?,?,?,?)""",
            (task_id, title, description, json.dumps(allowed_paths), "queued", now, now),
        )
        self.record_event(task_id, "queue", "enqueued", details={"allowed_paths": allowed_paths})
        return self.get_task(task_id)  # type: ignore[return-value]

    def claim_queued_task(self, task_id: str, base_commit: str) -> bool:
        with self._transaction() as conn:
            changed = conn.execute(
                """UPDATE pilot_tasks SET status='implementation_running', base_commit=?, updated_at=?
                   WHERE task_id=? AND status='queued'""",
                (base_commit, datetime.now(timezone.utc).isoformat(), task_id),
            )
            return changed.rowcount == 1

    def get_task(self, task_id: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute("SELECT * FROM pilot_tasks WHERE task_id=?", (task_id,)).fetchone()
        if row is None:
            return None
        d = dict(row)
        d["allowed_paths"] = json.loads(d.pop("allowed_paths_json"))
        te = d.pop("test_evidence_json")
        d["test_evidence"] = json.loads(te) if te else None
        d["owner_approved_merge"] = bool(d["owner_approved_merge"])
        return d

    def update_task(self, task_id: str, **fields: Any) -> dict[str, Any]:
        allowed = {
            "status",
            "scratch_branch",
            "base_commit",
            "scratch_commit",
            "patch_sha256",
            "test_evidence",
            "review_verdict",
            "review_notes",
            "reviewed_commit",
            "owner_approved_merge",
            "merged_commit",
            "error_message",
        }
        updates: list[str] = []
        values: list[Any] = []
        for k, v in fields.items():
            if k not in allowed:
                raise ValueError(f"unsupported task field: {k}")
            if k == "test_evidence":
                updates.append("test_evidence_json=?")
                values.append(json.dumps(v) if v is not None else None)
            elif k == "owner_approved_merge":
                updates.append("owner_approved_merge=?")
                values.append(1 if v else 0)
            else:
                updates.append(f"{k}=?")
                values.append(v)
        updates.append("updated_at=?")
        values.append(datetime.now(timezone.utc).isoformat())
        values.append(task_id)
        self._conn.execute(f"UPDATE pilot_tasks SET {', '.join(updates)} WHERE task_id=?", values)
        return self.get_task(task_id)  # type: ignore[return-value]

    def record_event(
        self,
        task_id: str,
        role: str,
        action: str,
        *,
        agent_id: Optional[str] = None,
        local_request_id: Optional[str] = None,
        details: Optional[dict[str, Any]] = None,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        self._conn.execute(
            """INSERT INTO pilot_audit_events
               (task_id, role, action, agent_id, local_request_id, details_json, created_at)
               VALUES (?,?,?,?,?,?,?)""",
            (
                task_id,
                role,
                action,
                agent_id,
                local_request_id,
                json.dumps(details or {}, default=str),
                now,
            ),
        )

    def list_events(self, task_id: str) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM pilot_audit_events WHERE task_id=? ORDER BY event_id ASC",
            (task_id,),
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["details"] = json.loads(d.pop("details_json") or "{}")
            out.append(d)
        return out

    # ------------------------------------------------------------------
    # Transactional relay receipt ledger (deduplicated on source_bridge_id + source_receipt_id)
    # ------------------------------------------------------------------

    @staticmethod
    def _relay_job_id(source_bridge_id: str, source_receipt_id: str) -> str:
        digest = hashlib.sha256(f"{source_bridge_id}|{source_receipt_id}".encode("utf-8")).hexdigest()[:16]
        return f"rjob-{digest}"

    def admit_relay_job(
        self,
        *,
        source_bridge_id: str,
        source_receipt_id: str,
        source_sequence: int,
        source_channel: str,
        project_id: str,
        test_id: str,
        nonce: str,
        return_agent_id: str,
        legs: list[dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        """Atomically admit a source push and its intended per-destination legs in ONE transaction.

        Returns (job_with_legs, created_new). Deduplicates strictly on
        (source_bridge_id, source_receipt_id).
        """
        job_id = self._relay_job_id(source_bridge_id, source_receipt_id)
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM relay_jobs WHERE source_bridge_id=? AND source_receipt_id=?",
                (source_bridge_id, source_receipt_id),
            ).fetchone()
            if existing is not None:
                return self._hydrate_relay_job(conn, existing), False

            return_idem = f"relay-ret:{job_id}"
            conn.execute(
                """INSERT INTO relay_jobs (
                       job_id, source_bridge_id, source_receipt_id, source_sequence,
                       source_channel, project_id, test_id, nonce, status, cursor_acked,
                       return_agent_id, return_idempotency_key, created_at, updated_at
                   ) VALUES (?,?,?,?,?,?,?,?,?,0,?,?,?,?)""",
                (
                    job_id,
                    source_bridge_id,
                    source_receipt_id,
                    int(source_sequence),
                    source_channel,
                    project_id,
                    test_id,
                    nonce,
                    "admitted",
                    return_agent_id,
                    return_idem,
                    now,
                    now,
                ),
            )
            for leg in legs:
                leg_name = str(leg["leg_name"])
                leg_id = f"{job_id}:{leg_name}"
                idem_key = f"relay-leg:{job_id}:{leg_name}"
                conn.execute(
                    """INSERT INTO relay_legs (
                           leg_id, job_id, leg_name, provider, agent_id,
                           expected_thread_id, idempotency_key, status,
                           created_at, updated_at
                       ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                    (
                        leg_id,
                        job_id,
                        leg_name,
                        str(leg["provider"]),
                        str(leg["agent_id"]),
                        leg.get("expected_thread_id"),
                        idem_key,
                        str(leg.get("initial_status") or "pending"),
                        now,
                        now,
                    ),
                )
            row = conn.execute("SELECT * FROM relay_jobs WHERE job_id=?", (job_id,)).fetchone()
            return self._hydrate_relay_job(conn, row), True

    def _hydrate_relay_job(self, conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["cursor_acked"] = bool(d["cursor_acked"])
        d["return_reply_verified"] = bool(d["return_reply_verified"])
        leg_rows = conn.execute(
            "SELECT * FROM relay_legs WHERE job_id=? ORDER BY leg_name ASC",
            (d["job_id"],),
        ).fetchall()
        legs_out = []
        for lr in leg_rows:
            ld = dict(lr)
            ld["reply_verified"] = bool(ld["reply_verified"])
            legs_out.append(ld)
        d["legs"] = legs_out
        return d

    def get_relay_job(self, job_id: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute("SELECT * FROM relay_jobs WHERE job_id=?", (job_id,)).fetchone()
        if row is None:
            return None
        return self._hydrate_relay_job(self._conn, row)

    def list_relay_jobs(self, *, only_incomplete: bool = False) -> list[dict[str, Any]]:
        if only_incomplete:
            rows = self._conn.execute(
                "SELECT * FROM relay_jobs WHERE status NOT IN ('completed', 'failed') ORDER BY created_at ASC"
            ).fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM relay_jobs ORDER BY created_at ASC").fetchall()
        return [self._hydrate_relay_job(self._conn, r) for r in rows]

    def mark_relay_cursor_acked(self, job_id: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            conn.execute(
                "UPDATE relay_jobs SET cursor_acked=1, updated_at=? WHERE job_id=?",
                (now, job_id),
            )

    def update_relay_job(self, job_id: str, **fields: Any) -> dict[str, Any]:
        allowed = {
            "status",
            "cursor_acked",
            "return_local_request_id",
            "return_provider_request_id",
            "return_status",
            "return_reply_verified",
            "error_code",
        }
        updates: list[str] = []
        values: list[Any] = []
        for k, v in fields.items():
            if k not in allowed:
                raise ValueError(f"unsupported relay_job field: {k}")
            if k in ("cursor_acked", "return_reply_verified"):
                updates.append(f"{k}=?")
                values.append(1 if v else 0)
            else:
                updates.append(f"{k}=?")
                values.append(v)
        updates.append("updated_at=?")
        values.append(datetime.now(timezone.utc).isoformat())
        values.append(job_id)
        with self._transaction() as conn:
            conn.execute(f"UPDATE relay_jobs SET {', '.join(updates)} WHERE job_id=?", values)
            row = conn.execute("SELECT * FROM relay_jobs WHERE job_id=?", (job_id,)).fetchone()
            return self._hydrate_relay_job(conn, row)

    def update_relay_leg(self, leg_id: str, **fields: Any) -> dict[str, Any]:
        allowed = {
            "status",
            "local_request_id",
            "provider_request_id",
            "provider_message_id",
            "observed_thread_id",
            "reply_verified",
            "error_code",
        }
        updates: list[str] = []
        values: list[Any] = []
        for k, v in fields.items():
            if k not in allowed:
                raise ValueError(f"unsupported relay_leg field: {k}")
            if k == "reply_verified":
                updates.append("reply_verified=?")
                values.append(1 if v else 0)
            else:
                updates.append(f"{k}=?")
                values.append(v)
        updates.append("updated_at=?")
        values.append(datetime.now(timezone.utc).isoformat())
        values.append(leg_id)
        with self._transaction() as conn:
            conn.execute(f"UPDATE relay_legs SET {', '.join(updates)} WHERE leg_id=?", values)
            row = conn.execute("SELECT * FROM relay_legs WHERE leg_id=?", (leg_id,)).fetchone()
            d = dict(row)
            d["reply_verified"] = bool(d["reply_verified"])
            return d

    def has_seen_muse_message_id(self, provider_message_id: str, *, exclude_leg_id: Optional[str] = None) -> bool:
        if not provider_message_id:
            return False
        if exclude_leg_id:
            row = self._conn.execute(
                "SELECT 1 FROM relay_legs WHERE provider='meta-muse' AND provider_message_id=? AND leg_id!=?",
                (provider_message_id, exclude_leg_id),
            ).fetchone()
        else:
            row = self._conn.execute(
                "SELECT 1 FROM relay_legs WHERE provider='meta-muse' AND provider_message_id=?",
                (provider_message_id,),
            ).fetchone()
        return row is not None
