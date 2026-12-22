"""Local account/agent registry backed by SQLite."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
import secrets
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any, Iterator, Optional

from .models import AccountIdentity, AgentIdentity, Provider, VerificationState


DEFAULT_DB = Path.home() / ".stratosphere" / "stratosphere.db"
DEFAULT_BUSY_TIMEOUT_MS = 15000

_INIT_LOCKS_GUARD = threading.Lock()
_INIT_LOCKS: dict[str, threading.Lock] = {}


def _get_init_lock(db_path: Path) -> threading.Lock:
    key = str(db_path.resolve())
    with _INIT_LOCKS_GUARD:
        lock = _INIT_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _INIT_LOCKS[key] = lock
        return lock


class DuplicateBindingError(ValueError):
    """Raised when an underlying transport binding is already owned by another account."""


class Registry:
    def __init__(self, db_path: Optional[Path] = None, *, busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS):
        if db_path is not None:
            self.db_path = Path(db_path)
        else:
            env_state = os.environ.get("STRATOSPHERE_STATE_DIR", "").strip()
            self.db_path = (Path(env_state) / "stratosphere.db") if env_state else DEFAULT_DB
        self.busy_timeout_ms = max(1000, int(busy_timeout_ms))
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.db_path.parent, 0o700)
        except OSError:
            pass
        self._local = threading.local()
        self._init_schema_locked()

    def _open_connection(self) -> sqlite3.Connection:
        timeout_s = max(1.0, self.busy_timeout_ms / 1000.0)
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=timeout_s,
            isolation_level=None,
            check_same_thread=True,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms}")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _get_conn(self) -> sqlite3.Connection:
        conn: Optional[sqlite3.Connection] = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._open_connection()
            self._local.conn = conn
        return conn

    @property
    def _conn(self) -> sqlite3.Connection:
        """Per-thread SQLite connection (enforces thread affinity, WAL, busy_timeout, foreign_keys)."""
        return self._get_conn()

    @contextmanager
    def _transaction(self, *, immediate: bool = True) -> Iterator[sqlite3.Connection]:
        """Execute a multi-statement transaction on the current thread's dedicated connection."""
        conn = self._get_conn()
        if conn.in_transaction:
            yield conn
            return
        conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    def _init_schema_locked(self) -> None:
        """Run schema creation and migrations under both in-process and cross-process exclusive locks."""
        lock_file = self.db_path.parent / f".{self.db_path.name}.init.lock"
        thread_lock = _get_init_lock(self.db_path)
        with thread_lock:
            fd = os.open(str(lock_file), os.O_RDWR | os.O_CREAT, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                conn = self._get_conn()
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA foreign_keys=ON")
                self._init()
                self._migrate()
            finally:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                finally:
                    os.close(fd)

    def _init(self) -> None:
        conn = self._get_conn()
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS accounts (
                account_id TEXT PRIMARY KEY,
                provider TEXT NOT NULL,
                alias TEXT,
                external_account_id TEXT,
                workspace_id TEXT,
                display_name TEXT,
                enrolled_at TEXT NOT NULL,
                credential_ref TEXT,
                metadata TEXT,
                verification_status TEXT DEFAULT 'configured',
                binding_id TEXT,
                bridge_instance_id TEXT,
                verified_at TEXT,
                verification_evidence TEXT
            );
            CREATE TABLE IF NOT EXISTS agents (
                agent_id TEXT PRIMARY KEY,
                provider TEXT NOT NULL,
                account_id TEXT NOT NULL,
                native_agent_id TEXT,
                display_name TEXT,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS conversations (
                conversation_id TEXT PRIMARY KEY,
                agent_id TEXT NOT NULL,
                provider TEXT NOT NULL,
                account_id TEXT NOT NULL,
                native_conversation_id TEXT,
                title TEXT,
                FOREIGN KEY(agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS event_cursors (
                key TEXT PRIMARY KEY,
                cursor TEXT
            );
            CREATE TABLE IF NOT EXISTS operations (
                local_request_id TEXT PRIMARY KEY,
                provider TEXT NOT NULL,
                account_id TEXT NOT NULL,
                agent_id TEXT NOT NULL,
                bridge_request_id TEXT,
                bridge_event_id TEXT,
                native_message_id TEXT,
                conversation_id TEXT,
                channel TEXT,
                idempotency_key TEXT,
                request_fingerprint TEXT,
                correlation_id TEXT,
                status TEXT NOT NULL,
                delivery_status TEXT,
                reply_status TEXT,
                reply_text TEXT,
                error_code TEXT,
                error_message TEXT,
                prompt_payload TEXT,
                lease_token TEXT,
                lease_expires_at TEXT,
                ack_received_at TEXT,
                attempt_id TEXT,
                prior_attempts_json TEXT,
                override_unresolved INTEGER NOT NULL DEFAULT 0,
                late_evidence_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE,
                FOREIGN KEY(agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS oauth_approval_codes (
                account_id TEXT PRIMARY KEY,
                code_hash TEXT NOT NULL,
                rotated_at TEXT NOT NULL,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS oauth_clients (
                client_id TEXT PRIMARY KEY,
                client_name TEXT NOT NULL,
                redirect_uris TEXT NOT NULL,
                created_at REAL NOT NULL,
                token_endpoint_auth_method TEXT NOT NULL DEFAULT 'none',
                client_secret_hash TEXT,
                publication_id TEXT NOT NULL DEFAULT 'default',
                last_used_at REAL,
                revoked_at REAL
            );
            CREATE TABLE IF NOT EXISTS oauth_consent_nonces (
                nonce TEXT PRIMARY KEY,
                client_id TEXT NOT NULL,
                redirect_uri TEXT NOT NULL,
                code_challenge TEXT NOT NULL,
                state TEXT NOT NULL,
                resource TEXT,
                scope TEXT,
                expires_at REAL NOT NULL,
                consumed_at REAL
            );
            CREATE TABLE IF NOT EXISTS oauth_codes (
                code TEXT PRIMARY KEY,
                client_id TEXT NOT NULL,
                account_id TEXT NOT NULL,
                redirect_uri TEXT NOT NULL,
                code_challenge TEXT NOT NULL,
                resource TEXT,
                scope TEXT,
                expires_at REAL NOT NULL,
                consumed_at REAL,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS oauth_tokens (
                token TEXT PRIMARY KEY,
                token_type TEXT NOT NULL,
                account_id TEXT NOT NULL,
                client_id TEXT NOT NULL,
                resource TEXT,
                scope TEXT,
                expires_at REAL NOT NULL,
                revoked_at REAL,
                rotated_at REAL,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS google_interaction_sessions (
                conversation_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                agent_id TEXT NOT NULL,
                google_agent_id TEXT NOT NULL,
                environment_id TEXT,
                last_completed_interaction_id TEXT,
                last_interaction_id TEXT,
                last_status TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE,
                FOREIGN KEY(agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS gemini_web_workers (
                conversation_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                agent_id TEXT NOT NULL,
                restricted_thread_locator TEXT,
                thread_fingerprint TEXT,
                profile_ref TEXT NOT NULL,
                active_request_id TEXT,
                generation INTEGER NOT NULL DEFAULT 0,
                revision INTEGER NOT NULL DEFAULT 0,
                reconcile_required INTEGER NOT NULL DEFAULT 0,
                last_seen_at TEXT,
                released_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE,
                FOREIGN KEY(agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS gemini_web_runs (
                local_request_id TEXT PRIMARY KEY,
                conversation_id TEXT NOT NULL,
                account_id TEXT NOT NULL,
                agent_id TEXT NOT NULL,
                generation INTEGER NOT NULL,
                marker TEXT NOT NULL,
                turn_anchor TEXT,
                phase TEXT NOT NULL DEFAULT 'reserved',
                last_observed_at TEXT,
                cancel_requested_at TEXT,
                terminal_evidence_digest TEXT,
                partial_text TEXT,
                stale INTEGER NOT NULL DEFAULT 0,
                stale_reason TEXT,
                source TEXT NOT NULL DEFAULT 'driver',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                FOREIGN KEY(local_request_id) REFERENCES operations(local_request_id) ON DELETE CASCADE,
                FOREIGN KEY(conversation_id) REFERENCES gemini_web_workers(conversation_id) ON DELETE CASCADE,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE,
                FOREIGN KEY(agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS gemini_web_commands (
                command_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                payload_fingerprint TEXT NOT NULL,
                operation TEXT NOT NULL,
                conversation_id TEXT,
                target_local_request_id TEXT,
                expected_revision INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL DEFAULT 'send_started',
                result_request_id TEXT,
                error_code TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                FOREIGN KEY(account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS scoped_tokens (
                token_id TEXT PRIMARY KEY,
                token_hash TEXT UNIQUE NOT NULL,
                label TEXT NOT NULL,
                allowed_agent_ids_json TEXT NOT NULL,
                scopes_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                revoked_at TEXT
            );
            """
        )
        conn.execute("PRAGMA foreign_keys=ON")

    def _migrate(self) -> None:
        with self._transaction(immediate=True) as conn:
            oc_cols = {r[1] for r in conn.execute("PRAGMA table_info(oauth_clients)").fetchall()}
            for col, col_type in [
                ("token_endpoint_auth_method", "TEXT NOT NULL DEFAULT 'none'"),
                ("client_secret_hash", "TEXT"),
                ("publication_id", "TEXT NOT NULL DEFAULT 'default'"),
                ("last_used_at", "REAL"),
                ("revoked_at", "REAL"),
            ]:
                if col not in oc_cols:
                    conn.execute(f"ALTER TABLE oauth_clients ADD COLUMN {col} {col_type}")

            acc_cols = {r[1] for r in conn.execute("PRAGMA table_info(accounts)").fetchall()}
            for col, col_type in [
                ("verification_status", "TEXT DEFAULT 'configured'"),
                ("binding_id", "TEXT"),
                ("bridge_instance_id", "TEXT"),
                ("verified_at", "TEXT"),
                ("verification_evidence", "TEXT"),
            ]:
                if col not in acc_cols:
                    conn.execute(f"ALTER TABLE accounts ADD COLUMN {col} {col_type}")

            op_cols = {r[1] for r in conn.execute("PRAGMA table_info(operations)").fetchall()}
            for col, col_type in [
                ("bridge_request_id", "TEXT"),
                ("bridge_event_id", "TEXT"),
                ("channel", "TEXT"),
                ("idempotency_key", "TEXT"),
                ("request_fingerprint", "TEXT"),
                ("correlation_id", "TEXT"),
                ("delivery_status", "TEXT"),
                ("reply_status", "TEXT"),
                ("reply_text", "TEXT"),
                ("error_code", "TEXT"),
                ("error_message", "TEXT"),
                ("prompt_payload", "TEXT"),
                ("lease_token", "TEXT"),
                ("lease_expires_at", "TEXT"),
                ("ack_received_at", "TEXT"),
                ("attempt_id", "TEXT"),
                ("prior_attempts_json", "TEXT"),
                ("override_unresolved", "INTEGER NOT NULL DEFAULT 0"),
                ("late_evidence_json", "TEXT"),
                ("remote_interaction_id", "TEXT"),
                ("remote_environment_id", "TEXT"),
                ("previous_interaction_id", "TEXT"),
                ("remote_status", "TEXT"),
                ("remote_metadata_json", "TEXT"),
                ("updated_at", "TEXT"),
            ]:
                if col not in op_cols:
                    conn.execute(f"ALTER TABLE operations ADD COLUMN {col} {col_type}")

            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_binding_id "
                "ON accounts(binding_id) WHERE binding_id IS NOT NULL"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_provider_ext_id "
                "ON accounts(provider, external_account_id) WHERE external_account_id IS NOT NULL"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_operations_account_idempotency "
                "ON operations(account_id, idempotency_key) WHERE idempotency_key IS NOT NULL"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_operations_provider_claimed_msg "
                "ON operations(provider, account_id, native_message_id) "
                "WHERE native_message_id IS NOT NULL AND status = 'response_received'"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_oauth_clients_pub "
                "ON oauth_clients(publication_id, revoked_at)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_google_sessions_acct_agent "
                "ON google_interaction_sessions(account_id, agent_id)"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_gemini_web_workers_account_locator "
                "ON gemini_web_workers(account_id, restricted_thread_locator) "
                "WHERE restricted_thread_locator IS NOT NULL"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_gemini_web_runs_conv_gen "
                "ON gemini_web_runs(conversation_id, generation)"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_gemini_web_commands_acct_idem "
                "ON gemini_web_commands(account_id, idempotency_key)"
            )

    # Operations
    def record_operation(
        self,
        local_request_id: str,
        provider: str,
        account_id: str,
        agent_id: str,
        native_message_id: Optional[str] = None,
        conversation_id: Optional[str] = None,
        status: str = "pending_dispatch",
        *,
        bridge_request_id: Optional[str] = None,
        bridge_event_id: Optional[str] = None,
        channel: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        request_fingerprint: Optional[str] = None,
        correlation_id: Optional[str] = None,
        delivery_status: Optional[str] = None,
        reply_status: Optional[str] = None,
        reply_text: Optional[str] = None,
        error_code: Optional[str] = None,
        error_message: Optional[str] = None,
        prompt_payload: Optional[str] = None,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        self._conn.execute(
            """INSERT INTO operations (
                   local_request_id, provider, account_id, agent_id,
                   bridge_request_id, bridge_event_id, native_message_id,
                   conversation_id, channel, idempotency_key, request_fingerprint,
                   correlation_id, status, delivery_status, reply_status, reply_text,
                   error_code, error_message, prompt_payload, created_at, updated_at
               )
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                local_request_id,
                provider,
                account_id,
                agent_id,
                bridge_request_id,
                bridge_event_id,
                native_message_id,
                conversation_id,
                channel,
                idempotency_key,
                request_fingerprint,
                correlation_id,
                status,
                delivery_status,
                reply_status,
                reply_text,
                error_code,
                error_message,
                prompt_payload,
                now,
                now,
            ),
        )
        self._conn.commit()

    def get_operation(self, local_request_id: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT * FROM operations WHERE local_request_id=?", (local_request_id,)
        ).fetchone()
        return dict(row) if row else None

    def get_operation_by_idempotency(self, account_id: str, idempotency_key: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT * FROM operations WHERE account_id=? AND idempotency_key=?",
            (account_id, idempotency_key),
        ).fetchone()
        return dict(row) if row else None

    def list_operations(
        self, *, account_id: Optional[str] = None, agent_id: Optional[str] = None
    ) -> list[dict[str, Any]]:
        if account_id and agent_id:
            rows = self._conn.execute(
                "SELECT * FROM operations WHERE account_id=? AND agent_id=? ORDER BY created_at DESC",
                (account_id, agent_id),
            ).fetchall()
        elif account_id:
            rows = self._conn.execute(
                "SELECT * FROM operations WHERE account_id=? ORDER BY created_at DESC",
                (account_id,),
            ).fetchall()
        elif agent_id:
            rows = self._conn.execute(
                "SELECT * FROM operations WHERE agent_id=? ORDER BY created_at DESC",
                (agent_id,),
            ).fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM operations ORDER BY created_at DESC").fetchall()
        return [dict(r) for r in rows]

    def update_operation_status(
        self,
        local_request_id: str,
        status: str,
        native_message_id: Optional[str] = None,
        *,
        bridge_request_id: Optional[str] = None,
        bridge_event_id: Optional[str] = None,
        conversation_id: Optional[str] = None,
        channel: Optional[str] = None,
        delivery_status: Optional[str] = None,
        reply_status: Optional[str] = None,
        reply_text: Optional[str] = None,
        error_code: Optional[str] = None,
        error_message: Optional[str] = None,
        prompt_payload: Optional[str] = None,
        expected_statuses: Optional[tuple[str, ...]] = None,
    ) -> bool:
        """Conditionally update an existing operation ONLY if its account still exists.

        Never recreates deleted rows and never regresses terminal states
        (response_received, revoked) unless explicitly allowed via expected_statuses.
        Returns True if the row was updated, False otherwise.
        """
        sets = ["status=?", "updated_at=?"]
        vals: list[Any] = [status, datetime.now(timezone.utc).isoformat()]
        optional_fields = [
            ("native_message_id", native_message_id),
            ("bridge_request_id", bridge_request_id),
            ("bridge_event_id", bridge_event_id),
            ("conversation_id", conversation_id),
            ("channel", channel),
            ("delivery_status", delivery_status),
            ("reply_status", reply_status),
            ("reply_text", reply_text),
            ("error_code", error_code),
            ("error_message", error_message),
            ("prompt_payload", prompt_payload),
        ]
        for col, val in optional_fields:
            if val is not None:
                sets.append(f"{col}=?")
                vals.append(val)
        where_parts = [
            "local_request_id=?",
            "EXISTS (SELECT 1 FROM accounts WHERE accounts.account_id = operations.account_id)",
        ]
        vals.append(local_request_id)
        if expected_statuses is not None:
            placeholders = ",".join("?" for _ in expected_statuses)
            where_parts.append(f"status IN ({placeholders})")
            vals.extend(expected_statuses)
        else:
            where_parts.append("status NOT IN ('response_received', 'revoked', 'abandoned_local', 'cancelled')")
        with self._transaction() as conn:
            cur = conn.execute(
                f"UPDATE operations SET {', '.join(sets)} WHERE {' AND '.join(where_parts)}",
                vals,
            )
            if cur.rowcount > 0:
                return True

            # STS-R10-001: If the operation was locally abandoned, record late provider
            # evidence separately WITHOUT reopening the abandoned operation or reacquiring admission.
            existing = conn.execute(
                "SELECT status, late_evidence_json FROM operations WHERE local_request_id=?",
                (local_request_id,),
            ).fetchone()
            if existing is not None and existing["status"] == "abandoned_local":
                try:
                    events = json.loads(existing["late_evidence_json"]) if existing["late_evidence_json"] else []
                    if not isinstance(events, list):
                        events = []
                except Exception:
                    events = []
                event: dict[str, Any] = {
                    "recorded_at": datetime.now(timezone.utc).isoformat(),
                    "attempted_status": status,
                }
                for k, v in (
                    ("native_message_id", native_message_id),
                    ("bridge_request_id", bridge_request_id),
                    ("bridge_event_id", bridge_event_id),
                    ("delivery_status", delivery_status),
                    ("reply_status", reply_status),
                    ("reply_text", reply_text),
                    ("error_code", error_code),
                    ("error_message", error_message),
                ):
                    if v is not None:
                        event[k] = v
                events.append(event)
                conn.execute(
                    "UPDATE operations SET late_evidence_json=?, updated_at=? WHERE local_request_id=? AND status='abandoned_local'",
                    (json.dumps(events), datetime.now(timezone.utc).isoformat(), local_request_id),
                )
            return False

    def get_late_operation_evidence(self, local_request_id: str) -> list[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT late_evidence_json FROM operations WHERE local_request_id=?",
            (local_request_id,),
        ).fetchone()
        if not row or not row["late_evidence_json"]:
            return []
        try:
            data = json.loads(row["late_evidence_json"])
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def has_unresolved_operation(
        self,
        provider: str,
        account_id: str,
        conversation_id: Optional[str] = None,
        *,
        exclude_local_request_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        """Return any unresolved operation for (provider, account_id, conversation).

        Enforces durable one-unresolved-operation-per-conversation admission across
        processes and restarts where native request-specific correlation is absent.
        """
        conv_key = conversation_id or "__main__"
        sql = (
            "SELECT * FROM operations "
            "WHERE provider=? AND account_id=? AND COALESCE(conversation_id, '__main__')=? "
            "  AND status IN ('pending_dispatch', 'queued_by_bridge', 'delivery_observed', 'indeterminate_delivery')"
        )
        params: list[Any] = [provider, account_id, conv_key]
        if exclude_local_request_id:
            sql += " AND local_request_id != ?"
            params.append(exclude_local_request_id)
        sql += " ORDER BY created_at ASC LIMIT 1"
        row = self._conn.execute(sql, params).fetchone()
        return dict(row) if row else None

    def complete_operation_response_atomic(
        self,
        local_request_id: str,
        account_id: str,
        reply_text: str,
        *,
        native_message_id: Optional[str] = None,
        expected_statuses: tuple[str, ...] = (
            "pending_dispatch",
            "queued_by_bridge",
            "delivery_observed",
            "indeterminate_delivery",
        ),
    ) -> bool:
        """Atomically transition an awaiting operation to response_received exactly once."""
        outcome = self.complete_operation_response_detailed(
            local_request_id,
            account_id,
            reply_text,
            native_message_id=native_message_id,
            expected_statuses=expected_statuses,
        )
        return outcome == "completed"

    def complete_operation_response_detailed(
        self,
        local_request_id: str,
        account_id: str,
        reply_text: str,
        *,
        native_message_id: Optional[str] = None,
        expected_statuses: tuple[str, ...] = (
            "pending_dispatch",
            "queued_by_bridge",
            "delivery_observed",
            "indeterminate_delivery",
        ),
    ) -> str:
        """Atomically complete an operation and return exact outcome:

        - 'completed': transitioned to response_received now
        - 'idempotent_retry': already response_received with identical reply_text
        - 'conflict': already response_received with different reply_text
        - 'duplicate_native_id': native_message_id already claimed by another operation
        - 'not_awaiting': unknown, deleted, revoked, or not in expected_statuses
        """
        if not expected_statuses:
            return "not_awaiting"
        placeholders = ",".join("?" for _ in expected_statuses)
        now = datetime.now(timezone.utc).isoformat()
        try:
            with self._transaction() as conn:
                cur = conn.execute(
                    f"UPDATE operations "
                    f"SET status='response_received', reply_status='replied', reply_text=?, "
                    f"    native_message_id=COALESCE(?, native_message_id), "
                    f"    lease_token=NULL, lease_expires_at=NULL, updated_at=? "
                    f"WHERE local_request_id=? AND account_id=? "
                    f"  AND status IN ({placeholders}) AND reply_text IS NULL "
                    f"  AND EXISTS (SELECT 1 FROM accounts WHERE accounts.account_id = operations.account_id)",
                    (reply_text, native_message_id, now, local_request_id, account_id, *expected_statuses),
                )
                if cur.rowcount == 1:
                    return "completed"
        except sqlite3.IntegrityError:
            return "duplicate_native_id"

        existing = self.get_operation(local_request_id)
        if existing and existing["account_id"] == account_id and existing["status"] == "response_received":
            if existing.get("reply_text") == reply_text:
                return "idempotent_retry"
            return "conflict"
        return "not_awaiting"

    def claim_spark_tasks_atomic(
        self,
        account_id: str,
        *,
        limit: int = 5,
        lease_seconds: float = 60.0,
    ) -> list[dict[str, Any]]:
        """Transactionally claim queued or lease-expired unacknowledged Spark tasks.

        Prevents two concurrent pollers from claiming the same task and allows
        recovery if an HTTP poll response is lost before acknowledgment.
        """
        import secrets as _secrets
        from datetime import timedelta

        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()
        exp_iso = (now_dt + timedelta(seconds=max(0.05, float(lease_seconds)))).isoformat()
        claimed: list[dict[str, Any]] = []
        with self._transaction() as conn:
            rows = conn.execute(
                """SELECT local_request_id, prompt_payload, correlation_id
                   FROM operations
                   WHERE provider='gemini-spark' AND account_id=?
                     AND (
                         status='queued_by_bridge'
                         OR (status='delivery_observed' AND ack_received_at IS NULL
                             AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?)
                     )
                   ORDER BY created_at ASC
                   LIMIT ?""",
                (account_id, now_iso, max(1, min(20, int(limit)))),
            ).fetchall()
            for r in rows:
                ltok = f"lease-{_secrets.token_urlsafe(12)}"
                att_id = f"att-{_secrets.token_urlsafe(10)}"
                cur = conn.execute(
                    """UPDATE operations
                       SET status='delivery_observed', delivery_status='leased_to_spark',
                           lease_token=?, lease_expires_at=?, attempt_id=?, updated_at=?
                       WHERE local_request_id=? AND account_id=?
                         AND (
                             status='queued_by_bridge'
                             OR (status='delivery_observed' AND ack_received_at IS NULL
                                 AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?)
                         )""",
                    (ltok, exp_iso, att_id, now_iso, r["local_request_id"], account_id, now_iso),
                )
                if cur.rowcount == 1:
                    claimed.append(
                        {
                            "local_request_id": r["local_request_id"],
                            "content": r["prompt_payload"] or "",
                            "correlation_id": r["correlation_id"],
                            "lease_token": ltok,
                            "attempt_id": att_id,
                            "lease_expires_at": exp_iso,
                        }
                    )
        return claimed

    def ack_spark_task_atomic(
        self,
        account_id: str,
        local_request_id: str,
        lease_token: str,
        *,
        attempt_id: Optional[str] = None,
    ) -> bool:
        """Confirm receipt of a leased Spark task only while the lease is still active (STS-R9-006, STS-R10-003)."""
        now_iso = datetime.now(timezone.utc).isoformat()
        if attempt_id is not None:
            cur = self._conn.execute(
                """UPDATE operations
                   SET ack_received_at=?, delivery_status='acknowledged_by_spark', updated_at=?
                   WHERE local_request_id=? AND account_id=? AND lease_token=? AND attempt_id=?
                     AND status='delivery_observed'
                     AND lease_expires_at IS NOT NULL AND lease_expires_at > ?""",
                (now_iso, now_iso, local_request_id, account_id, lease_token, attempt_id, now_iso),
            )
        else:
            cur = self._conn.execute(
                """UPDATE operations
                   SET ack_received_at=?, delivery_status='acknowledged_by_spark', updated_at=?
                   WHERE local_request_id=? AND account_id=? AND lease_token=?
                     AND status='delivery_observed'
                     AND lease_expires_at IS NOT NULL AND lease_expires_at > ?""",
                (now_iso, now_iso, local_request_id, account_id, lease_token, now_iso),
            )
        self._conn.commit()
        return cur.rowcount == 1

    def list_acknowledged_unresolved_spark_tasks(self, account_id: str) -> list[dict[str, Any]]:
        """List Spark tasks acknowledged by the agent but still awaiting a response (STS-R9-006)."""
        rows = self._conn.execute(
            """SELECT * FROM operations
               WHERE provider='gemini-spark' AND account_id=?
                 AND status='delivery_observed' AND ack_received_at IS NOT NULL
               ORDER BY created_at ASC""",
            (account_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def requeue_spark_task_authorized(self, account_id: str, local_request_id: str) -> bool:
        """Explicit operator-authorized requeue of an acknowledged-but-unresolved Spark task (STS-R10-003)."""
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            row = conn.execute(
                """SELECT attempt_id, lease_token, ack_received_at, prior_attempts_json
                   FROM operations
                   WHERE local_request_id=? AND account_id=? AND provider='gemini-spark'
                     AND status='delivery_observed'""",
                (local_request_id, account_id),
            ).fetchone()
            if row is None:
                return False
            try:
                priors = json.loads(row["prior_attempts_json"]) if row["prior_attempts_json"] else []
                if not isinstance(priors, list):
                    priors = []
            except Exception:
                priors = []
            priors.append(
                {
                    "attempt_id": row["attempt_id"],
                    "lease_token": row["lease_token"],
                    "ack_received_at": row["ack_received_at"],
                    "requeued_at": now_iso,
                }
            )
            cur = conn.execute(
                """UPDATE operations
                   SET status='queued_by_bridge', delivery_status='operator_requeued_for_spark',
                       lease_token=NULL, lease_expires_at=NULL, ack_received_at=NULL,
                       attempt_id=NULL, prior_attempts_json=?, updated_at=?
                   WHERE local_request_id=? AND account_id=? AND provider='gemini-spark'
                     AND status='delivery_observed'""",
                (json.dumps(priors), now_iso, local_request_id, account_id),
            )
            return cur.rowcount == 1

    def admit_operation_atomic(
        self,
        local_request_id: str,
        provider: str,
        account_id: str,
        agent_id: str,
        conversation_id: Optional[str],
        *,
        idempotency_key: Optional[str] = None,
        request_fingerprint: Optional[str] = None,
        correlation_id: Optional[str] = None,
        allow_override_unresolved: bool = False,
    ) -> tuple[bool, Optional[dict[str, Any]]]:
        """Transactionally check unresolved conversation ops and insert pending_dispatch (STS-R9-005).

        Returns (True, None) if admitted, or (False, blocking_op_dict) if blocked.
        """
        conv_key = conversation_id or "__main__"
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            blocking = conn.execute(
                """SELECT * FROM operations
                   WHERE provider=? AND account_id=? AND COALESCE(conversation_id, '__main__')=?
                     AND status IN ('pending_dispatch', 'queued_by_bridge', 'delivery_observed', 'indeterminate_delivery')
                   ORDER BY created_at ASC LIMIT 1""",
                (provider, account_id, conv_key),
            ).fetchone()
            if blocking is not None and not allow_override_unresolved:
                return False, dict(blocking)
            override_flag = 1 if (blocking is not None and allow_override_unresolved) else 0
            if override_flag:
                # STS-R11: Mark previously outstanding unresolved operations in this
                # conversation as ambiguous as well, not only the newly admitted operation.
                conn.execute(
                    """UPDATE operations
                       SET override_unresolved=1
                       WHERE provider=? AND account_id=? AND COALESCE(conversation_id, '__main__')=?
                         AND status IN ('pending_dispatch', 'queued_by_bridge', 'delivery_observed', 'indeterminate_delivery')""",
                    (provider, account_id, conv_key),
                )
            conn.execute(
                """INSERT INTO operations (
                       local_request_id, provider, account_id, agent_id,
                       conversation_id, idempotency_key, request_fingerprint,
                       correlation_id, status, override_unresolved, created_at, updated_at
                   )
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    local_request_id,
                    provider,
                    account_id,
                    agent_id,
                    conversation_id,
                    idempotency_key,
                    request_fingerprint,
                    correlation_id,
                    "pending_dispatch",
                    override_flag,
                    now,
                    now,
                ),
            )
            return True, None

    def list_unresolved_operations(
        self, *, account_id: Optional[str] = None, agent_id: Optional[str] = None
    ) -> list[dict[str, Any]]:
        """List all unresolved operations (pending, queued, delivery_observed, indeterminate) (STS-R9-007)."""
        where = ["status IN ('pending_dispatch', 'queued_by_bridge', 'delivery_observed', 'indeterminate_delivery')"]
        params: list[Any] = []
        if account_id:
            where.append("account_id=?")
            params.append(account_id)
        if agent_id:
            where.append("agent_id=?")
            params.append(agent_id)
        rows = self._conn.execute(
            f"SELECT * FROM operations WHERE {' AND '.join(where)} ORDER BY created_at ASC",
            params,
        ).fetchall()
        return [dict(r) for r in rows]

    def abandon_operation_local(
        self,
        local_request_id: str,
        *,
        reason: str = "operator_abandoned_local_observation",
    ) -> Optional[dict[str, Any]]:
        """Abandon local observation of an unresolved operation without claiming remote cancellation (STS-R9-007)."""
        now = datetime.now(timezone.utc).isoformat()
        cur = self._conn.execute(
            """UPDATE operations
               SET status='abandoned_local', error_code='abandoned_local', error_message=?, updated_at=?
               WHERE local_request_id=?
                 AND status IN ('pending_dispatch', 'queued_by_bridge', 'delivery_observed', 'indeterminate_delivery')""",
            (reason[:200], now, local_request_id),
        )
        self._conn.commit()
        if cur.rowcount == 0:
            return None
        return self.get_operation(local_request_id)

    # Transactional OAuth 2.1 Grant Storage (STS-R9-002, STS-R9-003)
    def prune_expired_oauth(self, now: float) -> None:
        with self._transaction() as conn:
            conn.execute("DELETE FROM oauth_consent_nonces WHERE expires_at < ?", (now - 300,))
            conn.execute("DELETE FROM oauth_codes WHERE expires_at < ?", (now - 300,))
            conn.execute("DELETE FROM oauth_tokens WHERE expires_at < ?", (now - 300,))

    def register_oauth_client(
        self,
        client_id: str,
        client_name: str,
        redirect_uris: list[str],
        *,
        max_clients: int = 100,
        token_endpoint_auth_method: str = "none",
        client_secret_hash: Optional[str] = None,
        publication_id: str = "default",
    ) -> bool:
        import time as _time

        now = _time.time()
        pub_key = (publication_id or "default").strip() or "default"
        with self._transaction() as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM oauth_clients WHERE publication_id=? AND revoked_at IS NULL",
                (pub_key,),
            ).fetchone()[0]
            if count >= max_clients:
                return False
            conn.execute(
                """INSERT INTO oauth_clients
                   (client_id, client_name, redirect_uris, created_at, token_endpoint_auth_method, client_secret_hash, publication_id, last_used_at, revoked_at)
                   VALUES (?,?,?,?,?,?,?,?,NULL)""",
                (client_id, client_name, json.dumps(redirect_uris), now, token_endpoint_auth_method, client_secret_hash, pub_key, None),
            )
            return True

    def get_oauth_client(
        self,
        client_id: str,
        *,
        publication_id: Optional[str] = None,
        include_revoked: bool = False,
    ) -> Optional[dict[str, Any]]:
        where = ["client_id=?"]
        params: list[Any] = [client_id]
        if publication_id is not None:
            where.append("publication_id=?")
            params.append(publication_id)
        if not include_revoked:
            where.append("revoked_at IS NULL")
        row = self._conn.execute(
            f"SELECT * FROM oauth_clients WHERE {' AND '.join(where)}",
            params,
        ).fetchone()
        if not row:
            return None
        d = dict(row)
        d["redirect_uris"] = json.loads(d["redirect_uris"])
        return d

    def list_oauth_clients(
        self,
        *,
        publication_id: Optional[str] = None,
        include_revoked: bool = False,
    ) -> list[dict[str, Any]]:
        where: list[str] = []
        params: list[Any] = []
        if publication_id is not None:
            where.append("publication_id=?")
            params.append(publication_id)
        if not include_revoked:
            where.append("revoked_at IS NULL")
        sql = "SELECT * FROM oauth_clients"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at ASC"
        rows = self._conn.execute(sql, params).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["redirect_uris"] = json.loads(d["redirect_uris"])
            out.append(d)
        return out

    def touch_oauth_client(self, client_id: str, now: float) -> None:
        self._conn.execute(
            "UPDATE oauth_clients SET last_used_at=? WHERE client_id=? AND revoked_at IS NULL",
            (now, client_id),
        )

    def revoke_oauth_client(
        self,
        client_id: str,
        now: float,
        *,
        publication_id: Optional[str] = None,
    ) -> bool:
        """Atomically revoke a registered OAuth client and all of its active tokens/codes."""
        with self._transaction() as conn:
            if publication_id is not None:
                cur = conn.execute(
                    "UPDATE oauth_clients SET revoked_at=? WHERE client_id=? AND publication_id=? AND revoked_at IS NULL",
                    (now, client_id, publication_id),
                )
            else:
                cur = conn.execute(
                    "UPDATE oauth_clients SET revoked_at=? WHERE client_id=? AND revoked_at IS NULL",
                    (now, client_id),
                )
            if cur.rowcount != 1:
                return False
            conn.execute("UPDATE oauth_tokens SET revoked_at=? WHERE client_id=? AND revoked_at IS NULL", (now, client_id))
            conn.execute("DELETE FROM oauth_codes WHERE client_id=?", (client_id,))
            conn.execute("DELETE FROM oauth_consent_nonces WHERE client_id=?", (client_id,))
            return True

    def cleanup_abandoned_oauth_clients(
        self,
        *,
        now: float,
        max_idle_seconds: float = 86400.0,
        publication_id: Optional[str] = None,
    ) -> int:
        """Remove abandoned OAuth DCR clients that have no active tokens/codes and are older than max_idle_seconds."""
        cutoff = now - max(0.0, float(max_idle_seconds))
        where = [
            "COALESCE(last_used_at, created_at) < ?",
            "NOT EXISTS (SELECT 1 FROM oauth_tokens t WHERE t.client_id = oauth_clients.client_id AND t.revoked_at IS NULL AND t.expires_at > ?)",
            "NOT EXISTS (SELECT 1 FROM oauth_codes c WHERE c.client_id = oauth_clients.client_id AND c.consumed_at IS NULL AND c.expires_at > ?)",
        ]
        params: list[Any] = [cutoff, now, now]
        if publication_id is not None:
            where.append("publication_id=?")
            params.append(publication_id)
        with self._transaction() as conn:
            cur = conn.execute(
                f"DELETE FROM oauth_clients WHERE {' AND '.join(where)}",
                params,
            )
            return int(cur.rowcount)

    def create_oauth_consent_nonce(
        self,
        nonce: str,
        client_id: str,
        redirect_uri: str,
        code_challenge: str,
        state: str,
        resource: Optional[str],
        scope: Optional[str],
        expires_at: float,
    ) -> None:
        self._conn.execute(
            """INSERT INTO oauth_consent_nonces (nonce, client_id, redirect_uri, code_challenge, state, resource, scope, expires_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (nonce, client_id, redirect_uri, code_challenge, state, resource, scope, expires_at),
        )
        self._conn.commit()

    def consume_oauth_consent_nonce_atomic(self, nonce: str, now: float) -> Optional[dict[str, Any]]:
        with self._transaction() as conn:
            cur = conn.execute(
                "UPDATE oauth_consent_nonces SET consumed_at=? WHERE nonce=? AND consumed_at IS NULL AND expires_at > ?",
                (now, nonce, now),
            )
            if cur.rowcount != 1:
                return None
            row = conn.execute("SELECT * FROM oauth_consent_nonces WHERE nonce=?", (nonce,)).fetchone()
            return dict(row) if row else None

    def save_oauth_code(
        self,
        code: str,
        client_id: str,
        account_id: str,
        redirect_uri: str,
        code_challenge: str,
        resource: Optional[str],
        scope: Optional[str],
        expires_at: float,
    ) -> None:
        self._conn.execute(
            """INSERT INTO oauth_codes (code, client_id, account_id, redirect_uri, code_challenge, resource, scope, expires_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (code, client_id, account_id, redirect_uri, code_challenge, resource, scope, expires_at),
        )
        self._conn.commit()

    def consume_oauth_code_atomic(
        self,
        code: str,
        now: float,
        *,
        expected_account_id: Optional[str] = None,
        expected_client_id: Optional[str] = None,
        expected_redirect_uri: Optional[str] = None,
        expected_resource: Optional[str] = None,
        require_active_account: bool = True,
    ) -> Optional[dict[str, Any]]:
        """Atomically validate publication/client/account constraints and consume a single-use OAuth code.

        Cross-publication or mismatched-client attempts roll back WITHOUT consuming the legitimate code (STS-R15-005).
        """
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT * FROM oauth_codes WHERE code=? AND consumed_at IS NULL AND expires_at > ?",
                (code, now),
            ).fetchone()
            if row is None:
                return None
            rec = dict(row)
            if expected_account_id is not None and rec.get("account_id") != expected_account_id:
                return None
            if expected_client_id is not None and rec.get("client_id") != expected_client_id:
                return None
            if expected_redirect_uri is not None and rec.get("redirect_uri") != expected_redirect_uri:
                return None
            if expected_resource is not None and expected_resource.strip():
                stored_res = (rec.get("resource") or "").strip().rstrip("/")
                want_res = expected_resource.strip().rstrip("/")
                if stored_res and stored_res != want_res:
                    return None
            if require_active_account:
                acc_ok = conn.execute(
                    "SELECT 1 FROM accounts WHERE account_id=?",
                    (rec["account_id"],),
                ).fetchone()
                if acc_ok is None:
                    return None
            cur = conn.execute(
                "UPDATE oauth_codes SET consumed_at=? WHERE code=? AND consumed_at IS NULL",
                (now, code),
            )
            if cur.rowcount != 1:
                return None
            conn.execute(
                "UPDATE oauth_clients SET last_used_at=? WHERE client_id=? AND revoked_at IS NULL",
                (now, rec["client_id"]),
            )
            return rec

    def issue_oauth_tokens(
        self,
        access_token: str,
        refresh_token: str,
        account_id: str,
        client_id: str,
        resource: Optional[str],
        scope: Optional[str],
        access_expires_at: float,
        refresh_expires_at: float,
    ) -> None:
        with self._transaction() as conn:
            conn.execute(
                """INSERT INTO oauth_tokens (token, token_type, account_id, client_id, resource, scope, expires_at)
                   VALUES (?,?,?,?,?,?,?)""",
                (access_token, "access", account_id, client_id, resource, scope, access_expires_at),
            )
            conn.execute(
                """INSERT INTO oauth_tokens (token, token_type, account_id, client_id, resource, scope, expires_at)
                   VALUES (?,?,?,?,?,?,?)""",
                (refresh_token, "refresh", account_id, client_id, resource, scope, refresh_expires_at),
            )

    def mark_operation_override_unresolved(self, local_request_id: str) -> None:
        self._conn.execute(
            "UPDATE operations SET override_unresolved=1 WHERE local_request_id=?",
            (local_request_id,),
        )
        self._conn.commit()

    def mark_conversation_override_unresolved(
        self,
        provider: str,
        account_id: str,
        conversation_id: Optional[str],
    ) -> None:
        """Mark all currently unresolved operations in a conversation as override-ambiguous."""
        conv_key = conversation_id or "__main__"
        self._conn.execute(
            """UPDATE operations
               SET override_unresolved=1
               WHERE provider=? AND account_id=? AND COALESCE(conversation_id, '__main__')=?
                 AND status IN ('pending_dispatch', 'queued_by_bridge', 'delivery_observed', 'indeterminate_delivery')""",
            (provider, account_id, conv_key),
        )
        self._conn.commit()

    def has_ambiguity_hazard(
        self,
        provider: str,
        account_id: str,
        conversation_id: Optional[str],
        *,
        exclude_local_request_id: Optional[str] = None,
    ) -> bool:
        """Return True if sequential response inference in this conversation is ambiguous.

        True when:
        - this operation was admitted/affected by an unresolved-operation override, OR
        - another unresolved operation exists in the same conversation, OR
        - any locally abandoned operation exists in the same conversation (a late
          remote reply from an abandoned request cannot be distinguished from a new reply).
        """
        conv_key = conversation_id or "__main__"
        if exclude_local_request_id:
            self_row = self._conn.execute(
                "SELECT override_unresolved FROM operations WHERE local_request_id=?",
                (exclude_local_request_id,),
            ).fetchone()
            if self_row and self_row["override_unresolved"]:
                return True
        sql = (
            "SELECT 1 FROM operations "
            "WHERE provider=? AND account_id=? AND COALESCE(conversation_id, '__main__')=? "
            "  AND status IN ('pending_dispatch', 'queued_by_bridge', 'delivery_observed', 'indeterminate_delivery', 'abandoned_local')"
        )
        params: list[Any] = [provider, account_id, conv_key]
        if exclude_local_request_id:
            sql += " AND local_request_id != ?"
            params.append(exclude_local_request_id)
        sql += " LIMIT 1"
        return self._conn.execute(sql, params).fetchone() is not None

    def get_oauth_approval_code_hash(self, account_id: str) -> Optional[str]:
        """Return the authoritative SHA-256 hash of a Spark owner approval code, if set (STS-R15-016)."""
        row = self._conn.execute(
            "SELECT code_hash FROM oauth_approval_codes WHERE account_id=?",
            (account_id,),
        ).fetchone()
        return str(row["code_hash"]) if row and row["code_hash"] else None

    def set_oauth_approval_code(self, account_id: str, raw_code: str) -> None:
        """Persist SHA-256 hash of a Spark owner approval code for transactional consumption (STS-R10-002)."""
        import hashlib as _hashlib

        digest = _hashlib.sha256(raw_code.encode("utf-8")).hexdigest()
        now = datetime.now(timezone.utc).isoformat()
        self._conn.execute(
            """INSERT INTO oauth_approval_codes (account_id, code_hash, rotated_at)
               VALUES (?,?,?)
               ON CONFLICT(account_id) DO UPDATE SET code_hash=excluded.code_hash, rotated_at=excluded.rotated_at""",
            (account_id, digest, now),
        )
        self._conn.commit()

    def consume_and_rotate_oauth_approval_code_atomic(
        self,
        account_id: str,
        presented_code: str,
        new_raw_code: str,
        *,
        fallback_expected_code: Optional[str] = None,
    ) -> bool:
        """Atomically verify and rotate a Spark owner approval code inside BEGIN IMMEDIATE (STS-R10-002)."""
        import hashlib as _hashlib
        import secrets as _secrets

        presented_hash = _hashlib.sha256(presented_code.encode("utf-8")).hexdigest()
        new_hash = _hashlib.sha256(new_raw_code.encode("utf-8")).hexdigest()
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT code_hash FROM oauth_approval_codes WHERE account_id=?",
                (account_id,),
            ).fetchone()
            if row is not None:
                expected_hash = row["code_hash"]
            elif fallback_expected_code:
                expected_hash = _hashlib.sha256(fallback_expected_code.encode("utf-8")).hexdigest()
            else:
                return False
            if not _secrets.compare_digest(presented_hash, expected_hash):
                return False
            conn.execute(
                """INSERT INTO oauth_approval_codes (account_id, code_hash, rotated_at)
                   VALUES (?,?,?)
                   ON CONFLICT(account_id) DO UPDATE SET code_hash=excluded.code_hash, rotated_at=excluded.rotated_at""",
                (account_id, new_hash, now),
            )
            return True

    def rotate_oauth_refresh_token_atomic(
        self,
        refresh_token: str,
        client_id: Optional[str],
        new_access_token: str,
        new_refresh_token: str,
        now: float,
        access_expires_at: float,
        refresh_expires_at: float,
        *,
        requested_resource: Optional[str] = None,
        requested_scope: Optional[str] = None,
        expected_account_id: Optional[str] = None,
        expected_resource: Optional[str] = None,
        require_active_account: bool = True,
    ) -> tuple[str, Optional[dict[str, Any]]]:
        """Atomically validate client binding, publication/account/resource/scope and rotate a single-use refresh token.

        Returns (status, old_row) where status is 'ok', 'invalid_grant', 'invalid_target', or 'invalid_scope'.
        Client binding is mandatory: empty/missing client_id is always rejected without rotating.
        Cross-publication attempts roll back WITHOUT rotating or revoking the legitimate token.
        """
        norm_client_id = (client_id or "").strip() if isinstance(client_id, str) else ""
        if not norm_client_id or not refresh_token:
            return "invalid_grant", None

        with self._transaction() as conn:
            row = conn.execute(
                """SELECT * FROM oauth_tokens
                   WHERE token=? AND token_type='refresh' AND client_id=?
                     AND revoked_at IS NULL AND rotated_at IS NULL AND expires_at > ?""",
                (refresh_token, norm_client_id, now),
            ).fetchone()
            if row is None:
                return "invalid_grant", None
            old_row = dict(row)

            # STS-R15-005: Enforce publication account and resource boundary BEFORE rotating token
            if expected_account_id is not None and old_row.get("account_id") != expected_account_id:
                return "invalid_grant", None
            stored_res = (old_row.get("resource") or "").strip().rstrip("/")
            if expected_resource is not None and expected_resource.strip():
                want_res = expected_resource.strip().rstrip("/")
                if stored_res and stored_res != want_res:
                    return "invalid_target", None
            if require_active_account:
                acc_ok = conn.execute(
                    "SELECT 1 FROM accounts WHERE account_id=?",
                    (old_row["account_id"],),
                ).fetchone()
                if acc_ok is None:
                    return "invalid_grant", None

            # STS-R10-002: Enforce refresh resource and scope constraints BEFORE rotating token
            if requested_resource is not None and requested_resource.strip():
                norm_req = requested_resource.strip().rstrip("/")
                if stored_res and norm_req != stored_res:
                    return "invalid_target", None
            eff_scope = old_row.get("scope") or ""
            if requested_scope is not None and requested_scope.strip():
                req_scopes = set(requested_scope.strip().split())
                granted_scopes = set(eff_scope.split())
                if not req_scopes.issubset(granted_scopes):
                    return "invalid_scope", None
                eff_scope = " ".join(sorted(req_scopes))

            cur = conn.execute(
                """UPDATE oauth_tokens
                   SET rotated_at=?, revoked_at=?
                   WHERE token=? AND revoked_at IS NULL AND rotated_at IS NULL""",
                (now, now, refresh_token),
            )
            if cur.rowcount != 1:
                return "invalid_grant", None
            conn.execute(
                """INSERT INTO oauth_tokens (token, token_type, account_id, client_id, resource, scope, expires_at)
                   VALUES (?,?,?,?,?,?,?)""",
                (new_access_token, "access", old_row["account_id"], old_row["client_id"], old_row["resource"], eff_scope, access_expires_at),
            )
            conn.execute(
                """INSERT INTO oauth_tokens (token, token_type, account_id, client_id, resource, scope, expires_at)
                   VALUES (?,?,?,?,?,?,?)""",
                (new_refresh_token, "refresh", old_row["account_id"], old_row["client_id"], old_row["resource"], eff_scope, refresh_expires_at),
            )
            conn.execute(
                "UPDATE oauth_clients SET last_used_at=? WHERE client_id=? AND revoked_at IS NULL",
                (now, norm_client_id),
            )
            old_row["scope"] = eff_scope
            return "ok", old_row

    def get_active_oauth_access_token(self, token: str, now: float) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            """SELECT * FROM oauth_tokens
               WHERE token=? AND token_type='access' AND revoked_at IS NULL AND expires_at > ?""",
            (token, now),
        ).fetchone()
        return dict(row) if row else None

    def get_oauth_token_record(self, token: str) -> Optional[dict[str, Any]]:
        """Look up any OAuth token (access or refresh) for ownership resolution (STS-R15-005)."""
        row = self._conn.execute(
            "SELECT * FROM oauth_tokens WHERE token=?",
            (token,),
        ).fetchone()
        return dict(row) if row else None

    def revoke_oauth_token_for_account(
        self,
        token: str,
        account_id: str,
        now: float,
        *,
        expected_resource: Optional[str] = None,
    ) -> bool:
        """Atomically revoke an access or refresh token ONLY if owned by account_id (and resource if given)."""
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT account_id, resource FROM oauth_tokens WHERE token=?",
                (token,),
            ).fetchone()
            if row is None:
                return False
            if row["account_id"] != account_id:
                return False
            if expected_resource is not None and expected_resource.strip():
                stored_res = (row["resource"] or "").strip().rstrip("/")
                want_res = expected_resource.strip().rstrip("/")
                if stored_res and stored_res != want_res:
                    return False
            conn.execute("UPDATE oauth_tokens SET revoked_at=? WHERE token=?", (now, token))
            return True

    def revoke_oauth_token(self, token: str, now: float) -> None:
        with self._transaction() as conn:
            conn.execute("UPDATE oauth_tokens SET revoked_at=? WHERE token=?", (now, token))

    def revoke_oauth_for_account(self, account_id: str, now: float) -> None:
        with self._transaction() as conn:
            conn.execute("UPDATE oauth_tokens SET revoked_at=? WHERE account_id=?", (now, account_id))
            conn.execute("DELETE FROM oauth_codes WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM oauth_approval_codes WHERE account_id=?", (account_id,))
            try:
                conn.execute("DELETE FROM oauth_consents WHERE account_id=?", (account_id,))
            except sqlite3.OperationalError:
                pass

    def close(self) -> None:
        conn: Optional[sqlite3.Connection] = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass
            self._local.conn = None

    # Accounts
    def _row_to_account(self, row: sqlite3.Row) -> AccountIdentity:
        verified_at = None
        if row["verified_at"]:
            try:
                verified_at = datetime.fromisoformat(row["verified_at"])
            except ValueError:
                verified_at = None
        return AccountIdentity(
            account_id=row["account_id"],
            provider=Provider(row["provider"]),
            alias=row["alias"],
            external_account_id=row["external_account_id"],
            workspace_id=row["workspace_id"],
            display_name=row["display_name"],
            enrolled_at=datetime.fromisoformat(row["enrolled_at"]),
            credential_ref=row["credential_ref"],
            verification_status=row["verification_status"] or VerificationState.CONFIGURED.value,
            binding_id=row["binding_id"],
            bridge_instance_id=row["bridge_instance_id"],
            verified_at=verified_at,
        )

    def upsert_account(self, acc: AccountIdentity, *, verification_evidence: Optional[dict[str, Any]] = None) -> None:
        evidence_json = json.dumps(verification_evidence, default=str) if verification_evidence is not None else None
        try:
            with self._transaction() as conn:
                existing_row = conn.execute("SELECT * FROM accounts WHERE account_id=?", (acc.account_id,)).fetchone()
                if existing_row is not None:
                    existing = self._row_to_account(existing_row)
                    if existing.provider != acc.provider:
                        raise ValueError("account provider mismatch; cannot retarget existing account")
                    if existing.external_account_id and acc.external_account_id and existing.external_account_id != acc.external_account_id:
                        raise ValueError("account external identity mismatch; cannot retarget existing account")
                    if existing.binding_id and acc.binding_id and existing.binding_id != acc.binding_id:
                        raise ValueError("account binding mismatch; cannot retarget existing account")

                if acc.binding_id:
                    conflict = conn.execute(
                        "SELECT account_id FROM accounts WHERE binding_id=? AND account_id!=?",
                        (acc.binding_id, acc.account_id),
                    ).fetchone()
                    if conflict:
                        raise DuplicateBindingError(f"transport binding already owned by account {conflict['account_id']}")

                if acc.external_account_id:
                    conflict = conn.execute(
                        "SELECT account_id FROM accounts WHERE provider=? AND external_account_id=? AND account_id!=?",
                        (acc.provider.value, acc.external_account_id, acc.account_id),
                    ).fetchone()
                    if conflict:
                        raise DuplicateBindingError(
                            f"external account identity already owned by account {conflict['account_id']}"
                        )

                conn.execute(
                    """INSERT INTO accounts (
                           account_id, provider, alias, external_account_id, workspace_id,
                           display_name, enrolled_at, credential_ref, metadata,
                           verification_status, binding_id, bridge_instance_id, verified_at, verification_evidence
                       )
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(account_id) DO UPDATE SET
                         provider=excluded.provider,
                         alias=excluded.alias,
                         external_account_id=COALESCE(excluded.external_account_id, accounts.external_account_id),
                         workspace_id=COALESCE(excluded.workspace_id, accounts.workspace_id),
                         display_name=excluded.display_name,
                         credential_ref=excluded.credential_ref,
                         verification_status=excluded.verification_status,
                         binding_id=COALESCE(excluded.binding_id, accounts.binding_id),
                         bridge_instance_id=COALESCE(excluded.bridge_instance_id, accounts.bridge_instance_id),
                         verified_at=COALESCE(excluded.verified_at, accounts.verified_at),
                         verification_evidence=COALESCE(excluded.verification_evidence, accounts.verification_evidence)""",
                    (
                        acc.account_id,
                        acc.provider.value,
                        acc.alias,
                        acc.external_account_id,
                        acc.workspace_id,
                        acc.display_name,
                        acc.enrolled_at.isoformat(),
                        acc.credential_ref,
                        None,
                        acc.verification_status,
                        acc.binding_id,
                        acc.bridge_instance_id,
                        acc.verified_at.isoformat() if acc.verified_at else None,
                        evidence_json,
                    ),
                )
        except sqlite3.IntegrityError as exc:
            raise DuplicateBindingError("duplicate transport binding or external account identity") from exc

    def update_account_verification(
        self,
        account_id: str,
        verification_status: str,
        *,
        external_account_id: Optional[str] = None,
        verified_at: Optional[datetime] = None,
        evidence: Optional[dict[str, Any]] = None,
    ) -> bool:
        try:
            with self._transaction() as conn:
                existing_row = conn.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
                if existing_row is None:
                    return False
                existing = self._row_to_account(existing_row)
                if external_account_id and existing.external_account_id and existing.external_account_id != external_account_id:
                    raise ValueError("conflicting external account identity")
                if external_account_id:
                    conflict = conn.execute(
                        "SELECT account_id FROM accounts WHERE provider=? AND external_account_id=? AND account_id!=?",
                        (existing.provider.value, external_account_id, account_id),
                    ).fetchone()
                    if conflict:
                        raise DuplicateBindingError("external account identity already owned by another account")
                sets = ["verification_status=?"]
                vals: list[Any] = [verification_status]
                if external_account_id is not None:
                    sets.append("external_account_id=?")
                    vals.append(external_account_id)
                if verified_at is not None:
                    sets.append("verified_at=?")
                    vals.append(verified_at.isoformat())
                if evidence is not None:
                    sets.append("verification_evidence=?")
                    vals.append(json.dumps(evidence, default=str))
                vals.append(account_id)
                cur = conn.execute(
                    f"UPDATE accounts SET {', '.join(sets)} WHERE account_id=?", vals
                )
                return cur.rowcount > 0
        except sqlite3.IntegrityError as exc:
            raise DuplicateBindingError("conflicting external account identity") from exc

    def get_verification_evidence(self, account_id: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT verification_evidence FROM accounts WHERE account_id=?", (account_id,)
        ).fetchone()
        if not row or not row["verification_evidence"]:
            return None
        try:
            return json.loads(row["verification_evidence"])
        except Exception:
            return None

    def get_account(self, account_id: str) -> Optional[AccountIdentity]:
        row = self._conn.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
        if not row:
            return None
        return self._row_to_account(row)

    def get_account_by_binding(self, binding_id: str) -> Optional[AccountIdentity]:
        row = self._conn.execute("SELECT * FROM accounts WHERE binding_id=?", (binding_id,)).fetchone()
        if not row:
            return None
        return self._row_to_account(row)

    def list_accounts(self, provider: Optional[Provider] = None) -> list[AccountIdentity]:
        if provider:
            rows = self._conn.execute("SELECT * FROM accounts WHERE provider=?", (provider.value,)).fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM accounts").fetchall()
        return [self._row_to_account(r) for r in rows]

    def delete_account(self, account_id: str) -> None:
        with self._transaction() as conn:
            conn.execute("DELETE FROM oauth_approval_codes WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM oauth_tokens WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM oauth_codes WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM google_interaction_sessions WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM gemini_web_commands WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM gemini_web_runs WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM gemini_web_workers WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM operations WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM conversations WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM agents WHERE account_id=?", (account_id,))
            conn.execute("DELETE FROM accounts WHERE account_id=?", (account_id,))

    # Agents
    def upsert_agent(self, ag: AgentIdentity) -> None:
        with self._transaction() as conn:
            acc_row = conn.execute("SELECT provider FROM accounts WHERE account_id=?", (ag.account_id,)).fetchone()
            if acc_row is not None and Provider(acc_row["provider"]) != ag.provider:
                raise ValueError("agent provider does not match account provider")
            existing_row = conn.execute("SELECT * FROM agents WHERE agent_id=?", (ag.agent_id,)).fetchone()
            if existing_row is not None:
                if Provider(existing_row["provider"]) != ag.provider or existing_row["account_id"] != ag.account_id:
                    raise ValueError("agent ownership mismatch; cannot retarget existing agent")
                conn.execute(
                    "UPDATE agents SET native_agent_id=?, display_name=? WHERE agent_id=?",
                    (ag.native_agent_id, ag.display_name, ag.agent_id),
                )
                return
            if ag.native_agent_id is not None:
                row = conn.execute(
                    "SELECT agent_id FROM agents WHERE provider=? AND account_id=? AND native_agent_id=?",
                    (ag.provider.value, ag.account_id, ag.native_agent_id),
                ).fetchone()
                if row and row["agent_id"] != ag.agent_id:
                    return
            conn.execute(
                """INSERT INTO agents (agent_id, provider, account_id, native_agent_id, display_name)
                   VALUES (?,?,?,?,?)""",
                (ag.agent_id, ag.provider.value, ag.account_id, ag.native_agent_id, ag.display_name),
            )

    def get_agent(self, agent_id: str) -> Optional[AgentIdentity]:
        row = self._conn.execute("SELECT * FROM agents WHERE agent_id=?", (agent_id,)).fetchone()
        if not row:
            return None
        return AgentIdentity(
            agent_id=row["agent_id"],
            provider=Provider(row["provider"]),
            account_id=row["account_id"],
            native_agent_id=row["native_agent_id"],
            display_name=row["display_name"],
        )

    def list_agents(self, account_id: Optional[str] = None) -> list[AgentIdentity]:
        if account_id:
            rows = self._conn.execute("SELECT * FROM agents WHERE account_id=?", (account_id,)).fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM agents").fetchall()
        return [
            AgentIdentity(
                agent_id=r["agent_id"],
                provider=Provider(r["provider"]),
                account_id=r["account_id"],
                native_agent_id=r["native_agent_id"],
                display_name=r["display_name"],
            )
            for r in rows
        ]

    def delete_agent(self, agent_id: str) -> None:
        self._conn.execute("DELETE FROM agents WHERE agent_id=?", (agent_id,))
        self._conn.commit()

    # Conversations
    def upsert_conversation(self, conv: Any) -> None:
        with self._transaction() as conn:
            ag_row = conn.execute("SELECT provider, account_id FROM agents WHERE agent_id=?", (conv.agent_id,)).fetchone()
            if ag_row is None:
                raise ValueError("unknown agent for conversation")
            prov = conv.provider.value if hasattr(conv.provider, "value") else conv.provider
            if ag_row["provider"] != prov or ag_row["account_id"] != conv.account_id:
                raise ValueError("conversation ownership mismatch")
            conn.execute(
                """INSERT INTO conversations (conversation_id, agent_id, provider, account_id, native_conversation_id, title)
                   VALUES (?,?,?,?,?,?)
                   ON CONFLICT(conversation_id) DO UPDATE SET
                     title=excluded.title, native_conversation_id=excluded.native_conversation_id""",
                (
                    conv.conversation_id,
                    conv.agent_id,
                    prov,
                    conv.account_id,
                    conv.native_conversation_id,
                    conv.title,
                ),
            )

    # Google GenAI Interactions durable sessions & remote execution metadata (Agent 2)
    def get_interaction_session(self, conversation_id: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT * FROM google_interaction_sessions WHERE conversation_id=?",
            (conversation_id,),
        ).fetchone()
        return dict(row) if row else None

    def list_interaction_sessions(
        self,
        *,
        account_id: Optional[str] = None,
        agent_id: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        where: list[str] = []
        params: list[Any] = []
        if account_id:
            where.append("account_id=?")
            params.append(account_id)
        if agent_id:
            where.append("agent_id=?")
            params.append(agent_id)
        sql = "SELECT * FROM google_interaction_sessions"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY updated_at DESC"
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def upsert_interaction_session(
        self,
        conversation_id: str,
        account_id: str,
        agent_id: str,
        google_agent_id: str,
        *,
        environment_id: Optional[str] = None,
        last_interaction_id: Optional[str] = None,
        last_status: Optional[str] = None,
    ) -> dict[str, Any]:
        """Create or update a Google Interactions session WITHOUT advancing last_completed_interaction_id."""
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM google_interaction_sessions WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if existing is not None:
                if existing["account_id"] != account_id or existing["agent_id"] != agent_id:
                    raise PermissionError("interaction session ownership mismatch")
                conn.execute(
                    """UPDATE google_interaction_sessions
                       SET google_agent_id=?,
                           environment_id=COALESCE(?, environment_id),
                           last_interaction_id=COALESCE(?, last_interaction_id),
                           last_status=COALESCE(?, last_status),
                           updated_at=?
                       WHERE conversation_id=?""",
                    (google_agent_id, environment_id, last_interaction_id, last_status, now, conversation_id),
                )
            else:
                conn.execute(
                    """INSERT INTO google_interaction_sessions (
                           conversation_id, account_id, agent_id, google_agent_id,
                           environment_id, last_completed_interaction_id, last_interaction_id,
                           last_status, created_at, updated_at
                       )
                       VALUES (?,?,?,?,?,NULL,?,?,?,?)""",
                    (
                        conversation_id,
                        account_id,
                        agent_id,
                        google_agent_id,
                        environment_id,
                        last_interaction_id,
                        last_status,
                        now,
                        now,
                    ),
                )
            row = conn.execute(
                "SELECT * FROM google_interaction_sessions WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            return dict(row)

    def advance_interaction_session_on_completion(
        self,
        conversation_id: str,
        account_id: str,
        agent_id: str,
        google_agent_id: str,
        *,
        completed_interaction_id: str,
        environment_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """Atomically advance last_completed_interaction_id ONLY after an interaction completes."""
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM google_interaction_sessions WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if existing is not None:
                if existing["account_id"] != account_id or existing["agent_id"] != agent_id:
                    raise PermissionError("interaction session ownership mismatch")
                conn.execute(
                    """UPDATE google_interaction_sessions
                       SET google_agent_id=?,
                           environment_id=COALESCE(?, environment_id),
                           last_completed_interaction_id=?,
                           last_interaction_id=?,
                           last_status='completed',
                           updated_at=?
                       WHERE conversation_id=?""",
                    (
                        google_agent_id,
                        environment_id,
                        completed_interaction_id,
                        completed_interaction_id,
                        now,
                        conversation_id,
                    ),
                )
            else:
                conn.execute(
                    """INSERT INTO google_interaction_sessions (
                           conversation_id, account_id, agent_id, google_agent_id,
                           environment_id, last_completed_interaction_id, last_interaction_id,
                           last_status, created_at, updated_at
                       )
                       VALUES (?,?,?,?,?,?,?,'completed',?,?)""",
                    (
                        conversation_id,
                        account_id,
                        agent_id,
                        google_agent_id,
                        environment_id,
                        completed_interaction_id,
                        completed_interaction_id,
                        now,
                        now,
                    ),
                )
            row = conn.execute(
                "SELECT * FROM google_interaction_sessions WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            return dict(row)

    def reset_interaction_session(
        self,
        conversation_id: str,
        account_id: str,
        agent_id: str,
        *,
        clear_context: bool = False,
        clear_environment: bool = False,
    ) -> Optional[dict[str, Any]]:
        """Explicitly clear previous_interaction_id and/or environment_id for a session."""
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM google_interaction_sessions WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if existing is None:
                return None
            if existing["account_id"] != account_id or existing["agent_id"] != agent_id:
                raise PermissionError("interaction session ownership mismatch")
            sets = ["updated_at=?"]
            vals: list[Any] = [now]
            if clear_context:
                sets.append("last_completed_interaction_id=NULL")
            if clear_environment:
                sets.append("environment_id=NULL")
            vals.append(conversation_id)
            conn.execute(
                f"UPDATE google_interaction_sessions SET {', '.join(sets)} WHERE conversation_id=?",
                vals,
            )
            row = conn.execute(
                "SELECT * FROM google_interaction_sessions WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            return dict(row) if row else None

    def update_operation_interaction_fields(
        self,
        local_request_id: str,
        *,
        status: str,
        remote_interaction_id: Optional[str] = None,
        remote_environment_id: Optional[str] = None,
        previous_interaction_id: Optional[str] = None,
        remote_status: Optional[str] = None,
        remote_metadata: Optional[dict[str, Any]] = None,
        delivery_status: Optional[str] = None,
        reply_status: Optional[str] = None,
        reply_text: Optional[str] = None,
        error_code: Optional[str] = None,
        error_message: Optional[str] = None,
        expected_statuses: Optional[tuple[str, ...]] = None,
    ) -> bool:
        """Atomically update Google Interactions remote execution metadata on an operation row."""
        now = datetime.now(timezone.utc).isoformat()
        sets = ["status=?", "updated_at=?"]
        vals: list[Any] = [status, now]
        for col, val in (
            ("remote_interaction_id", remote_interaction_id),
            ("remote_environment_id", remote_environment_id),
            ("previous_interaction_id", previous_interaction_id),
            ("remote_status", remote_status),
            ("remote_metadata_json", json.dumps(remote_metadata, default=str) if remote_metadata is not None else None),
            ("delivery_status", delivery_status),
            ("reply_status", reply_status),
            ("reply_text", reply_text),
            ("error_code", error_code),
            ("error_message", error_message),
        ):
            if val is not None:
                sets.append(f"{col}=?")
                vals.append(val)
        where = [
            "local_request_id=?",
            "EXISTS (SELECT 1 FROM accounts WHERE accounts.account_id = operations.account_id)",
        ]
        vals.append(local_request_id)
        if expected_statuses is not None:
            placeholders = ",".join("?" for _ in expected_statuses)
            where.append(f"status IN ({placeholders})")
            vals.extend(expected_statuses)
        else:
            where.append("status NOT IN ('response_received', 'revoked', 'abandoned_local', 'cancelled')")
        with self._transaction() as conn:
            cur = conn.execute(
                f"UPDATE operations SET {', '.join(sets)} WHERE {' AND '.join(where)}",
                vals,
            )
            return cur.rowcount == 1

    # Gemini Apps Web durable workers, runs, and commands (Section 6)
    def get_gemini_web_worker(self, conversation_id: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT * FROM gemini_web_workers WHERE conversation_id=?",
            (conversation_id,),
        ).fetchone()
        return dict(row) if row else None

    def list_gemini_web_workers(
        self,
        *,
        account_id: Optional[str] = None,
        agent_id: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        where: list[str] = []
        params: list[Any] = []
        if account_id:
            where.append("account_id=?")
            params.append(account_id)
        if agent_id:
            where.append("agent_id=?")
            params.append(agent_id)
        sql = "SELECT * FROM gemini_web_workers"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY updated_at DESC"
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def get_gemini_web_run(self, local_request_id: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT * FROM gemini_web_runs WHERE local_request_id=?",
            (local_request_id,),
        ).fetchone()
        return dict(row) if row else None

    def list_gemini_web_runs(
        self,
        *,
        conversation_id: Optional[str] = None,
        account_id: Optional[str] = None,
        agent_id: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        where: list[str] = []
        params: list[Any] = []
        if conversation_id:
            where.append("conversation_id=?")
            params.append(conversation_id)
        if account_id:
            where.append("account_id=?")
            params.append(account_id)
        if agent_id:
            where.append("agent_id=?")
            params.append(agent_id)
        sql = "SELECT * FROM gemini_web_runs"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY generation ASC, created_at ASC"
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def get_gemini_web_command(self, account_id: str, idempotency_key: str) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT * FROM gemini_web_commands WHERE account_id=? AND idempotency_key=?",
            (account_id, idempotency_key),
        ).fetchone()
        return dict(row) if row else None

    def reserve_gemini_web_spawn(
        self,
        *,
        account_id: str,
        agent_id: str,
        profile_ref: str,
        conversation_id: str,
        local_request_id: str,
        command_id: str,
        idempotency_key: str,
        payload_fingerprint: str,
        marker: str,
        correlation_id: Optional[str] = None,
    ) -> tuple[str, dict[str, Any]]:
        """Atomically reserve operation, worker, run (gen 1), and command (send_started) for spawn."""
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            existing_cmd = conn.execute(
                "SELECT * FROM gemini_web_commands WHERE account_id=? AND idempotency_key=?",
                (account_id, idempotency_key),
            ).fetchone()
            if existing_cmd is not None:
                cmd = dict(existing_cmd)
                if cmd["payload_fingerprint"] != payload_fingerprint:
                    return "idempotency_conflict", {"command": cmd}
                op = conn.execute(
                    "SELECT * FROM operations WHERE local_request_id=?",
                    (cmd["result_request_id"],),
                ).fetchone()
                run = conn.execute(
                    "SELECT * FROM gemini_web_runs WHERE local_request_id=?",
                    (cmd["result_request_id"],),
                ).fetchone()
                worker = conn.execute(
                    "SELECT * FROM gemini_web_workers WHERE conversation_id=?",
                    (cmd["conversation_id"],),
                ).fetchone()
                return "duplicate", {
                    "command": cmd,
                    "operation": dict(op) if op else None,
                    "run": dict(run) if run else None,
                    "worker": dict(worker) if worker else None,
                }

            conn.execute(
                """INSERT INTO conversations (conversation_id, agent_id, provider, account_id, native_conversation_id, title)
                   VALUES (?,?,?,?,NULL,?)""",
                (conversation_id, agent_id, Provider.GEMINI_APPS_WEB.value, account_id, f"Gemini Task ({marker})"),
            )
            conn.execute(
                """INSERT INTO operations (
                       local_request_id, provider, account_id, agent_id,
                       conversation_id, channel, idempotency_key, request_fingerprint,
                       correlation_id, status, remote_status, created_at, updated_at
                   )
                   VALUES (?,?,?,?,?,?,?,?,?,'pending_dispatch','reserved',?,?)""",
                (
                    local_request_id,
                    Provider.GEMINI_APPS_WEB.value,
                    account_id,
                    agent_id,
                    conversation_id,
                    "spawn",
                    idempotency_key,
                    payload_fingerprint,
                    correlation_id,
                    now,
                    now,
                ),
            )
            conn.execute(
                """INSERT INTO gemini_web_workers (
                       conversation_id, account_id, agent_id, restricted_thread_locator,
                       thread_fingerprint, profile_ref, active_request_id, generation,
                       revision, reconcile_required, last_seen_at, released_at, created_at, updated_at
                   )
                   VALUES (?,?,?,NULL,NULL,?,?,1,1,0,NULL,NULL,?,?)""",
                (conversation_id, account_id, agent_id, profile_ref, local_request_id, now, now),
            )
            conn.execute(
                """INSERT INTO gemini_web_runs (
                       local_request_id, conversation_id, account_id, agent_id,
                       generation, marker, turn_anchor, phase, last_observed_at,
                       cancel_requested_at, terminal_evidence_digest, partial_text,
                       stale, stale_reason, source, created_at, updated_at
                   )
                   VALUES (?,?,?,?,?,?,NULL,'reserved',NULL,NULL,NULL,NULL,0,NULL,'driver',?,?)""",
                (local_request_id, conversation_id, account_id, agent_id, 1, marker, now, now),
            )
            conn.execute(
                """INSERT INTO gemini_web_commands (
                       command_id, account_id, idempotency_key, payload_fingerprint,
                       operation, conversation_id, target_local_request_id, expected_revision,
                       state, result_request_id, error_code, created_at, updated_at
                   )
                   VALUES (?,?,?,?,'spawn',?,NULL,1,'send_started',?,NULL,?,?)""",
                (command_id, account_id, idempotency_key, payload_fingerprint, conversation_id, local_request_id, now, now),
            )
            return "reserved", {
                "command_id": command_id,
                "conversation_id": conversation_id,
                "local_request_id": local_request_id,
                "generation": 1,
                "revision": 1,
            }

    def reserve_gemini_web_steer(
        self,
        *,
        account_id: str,
        agent_id: str,
        conversation_id: str,
        target_local_request_id: str,
        command_id: str,
        idempotency_key: str,
        payload_fingerprint: str,
    ) -> tuple[str, dict[str, Any]]:
        """Atomically validate active run + generation and record a steer command (no new run created)."""
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            existing_cmd = conn.execute(
                "SELECT * FROM gemini_web_commands WHERE account_id=? AND idempotency_key=?",
                (account_id, idempotency_key),
            ).fetchone()
            if existing_cmd is not None:
                cmd = dict(existing_cmd)
                if cmd["payload_fingerprint"] != payload_fingerprint:
                    return "idempotency_conflict", {"command": cmd}
                op = conn.execute(
                    "SELECT * FROM operations WHERE local_request_id=?",
                    (cmd["result_request_id"],),
                ).fetchone()
                run = conn.execute(
                    "SELECT * FROM gemini_web_runs WHERE local_request_id=?",
                    (cmd["result_request_id"],),
                ).fetchone()
                return "duplicate", {
                    "command": cmd,
                    "operation": dict(op) if op else None,
                    "run": dict(run) if run else None,
                }

            worker = conn.execute(
                "SELECT * FROM gemini_web_workers WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if worker is None or worker["account_id"] != account_id or worker["agent_id"] != agent_id:
                return "unauthorized_worker", {}
            if worker["reconcile_required"]:
                return "reconcile_required", {"worker": dict(worker)}
            if worker["active_request_id"] != target_local_request_id:
                return "stale_or_inactive_run", {"worker": dict(worker)}

            run = conn.execute(
                "SELECT * FROM gemini_web_runs WHERE local_request_id=? AND conversation_id=?",
                (target_local_request_id, conversation_id),
            ).fetchone()
            if run is None or run["generation"] != worker["generation"]:
                return "stale_or_inactive_run", {"worker": dict(worker)}
            if run["phase"] in ("completed", "stopped", "failed"):
                return "run_already_terminal", {"run": dict(run)}

            new_rev = int(worker["revision"]) + 1
            conn.execute(
                "UPDATE gemini_web_workers SET revision=?, updated_at=? WHERE conversation_id=?",
                (new_rev, now, conversation_id),
            )
            conn.execute(
                """INSERT INTO gemini_web_commands (
                       command_id, account_id, idempotency_key, payload_fingerprint,
                       operation, conversation_id, target_local_request_id, expected_revision,
                       state, result_request_id, error_code, created_at, updated_at
                   )
                   VALUES (?,?,?,?,'steer',?,?,?,'send_started',?,NULL,?,?)""",
                (
                    command_id,
                    account_id,
                    idempotency_key,
                    payload_fingerprint,
                    conversation_id,
                    target_local_request_id,
                    new_rev,
                    target_local_request_id,
                    now,
                    now,
                ),
            )
            return "reserved", {
                "command_id": command_id,
                "conversation_id": conversation_id,
                "local_request_id": target_local_request_id,
                "generation": int(run["generation"]),
                "revision": new_rev,
                "worker": dict(worker),
                "run": dict(run),
            }

    def reserve_gemini_web_continue(
        self,
        *,
        account_id: str,
        agent_id: str,
        conversation_id: str,
        target_local_request_id: str,
        new_local_request_id: str,
        command_id: str,
        idempotency_key: str,
        payload_fingerprint: str,
        marker: str,
        correlation_id: Optional[str] = None,
    ) -> tuple[str, dict[str, Any]]:
        """Atomically reserve a new run generation in an existing worker after confirmed completion."""
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            existing_cmd = conn.execute(
                "SELECT * FROM gemini_web_commands WHERE account_id=? AND idempotency_key=?",
                (account_id, idempotency_key),
            ).fetchone()
            if existing_cmd is not None:
                cmd = dict(existing_cmd)
                if cmd["payload_fingerprint"] != payload_fingerprint:
                    return "idempotency_conflict", {"command": cmd}
                op = conn.execute(
                    "SELECT * FROM operations WHERE local_request_id=?",
                    (cmd["result_request_id"],),
                ).fetchone()
                run = conn.execute(
                    "SELECT * FROM gemini_web_runs WHERE local_request_id=?",
                    (cmd["result_request_id"],),
                ).fetchone()
                return "duplicate", {
                    "command": cmd,
                    "operation": dict(op) if op else None,
                    "run": dict(run) if run else None,
                }

            worker = conn.execute(
                "SELECT * FROM gemini_web_workers WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if worker is None or worker["account_id"] != account_id or worker["agent_id"] != agent_id:
                return "unauthorized_worker", {}
            if worker["reconcile_required"]:
                return "reconcile_required", {"worker": dict(worker)}
            if worker["active_request_id"] is not None:
                return "run_in_progress", {"worker": dict(worker)}
            if not worker["restricted_thread_locator"]:
                return "missing_thread_binding", {"worker": dict(worker)}

            prev_run = conn.execute(
                "SELECT * FROM gemini_web_runs WHERE local_request_id=? AND conversation_id=?",
                (target_local_request_id, conversation_id),
            ).fetchone()
            if prev_run is None or prev_run["generation"] != worker["generation"]:
                return "stale_generation", {"worker": dict(worker)}
            if prev_run["phase"] != "completed":
                return "target_not_completed", {"run": dict(prev_run)}

            new_gen = int(worker["generation"]) + 1
            new_rev = int(worker["revision"]) + 1
            conn.execute(
                """INSERT INTO operations (
                       local_request_id, provider, account_id, agent_id,
                       conversation_id, channel, idempotency_key, request_fingerprint,
                       correlation_id, status, remote_status, created_at, updated_at
                   )
                   VALUES (?,?,?,?,?,?,?,?,?,'pending_dispatch','reserved',?,?)""",
                (
                    new_local_request_id,
                    Provider.GEMINI_APPS_WEB.value,
                    account_id,
                    agent_id,
                    conversation_id,
                    "continue",
                    idempotency_key,
                    payload_fingerprint,
                    correlation_id,
                    now,
                    now,
                ),
            )
            conn.execute(
                """UPDATE gemini_web_workers
                   SET active_request_id=?, generation=?, revision=?, released_at=NULL, updated_at=?
                   WHERE conversation_id=?""",
                (new_local_request_id, new_gen, new_rev, now, conversation_id),
            )
            conn.execute(
                """INSERT INTO gemini_web_runs (
                       local_request_id, conversation_id, account_id, agent_id,
                       generation, marker, turn_anchor, phase, last_observed_at,
                       cancel_requested_at, terminal_evidence_digest, partial_text,
                       stale, stale_reason, source, created_at, updated_at
                   )
                   VALUES (?,?,?,?,?,?,NULL,'reserved',NULL,NULL,NULL,NULL,0,NULL,'driver',?,?)""",
                (new_local_request_id, conversation_id, account_id, agent_id, new_gen, marker, now, now),
            )
            conn.execute(
                """INSERT INTO gemini_web_commands (
                       command_id, account_id, idempotency_key, payload_fingerprint,
                       operation, conversation_id, target_local_request_id, expected_revision,
                       state, result_request_id, error_code, created_at, updated_at
                   )
                   VALUES (?,?,?,?,'continue',?,?,?,'send_started',?,NULL,?,?)""",
                (
                    command_id,
                    account_id,
                    idempotency_key,
                    payload_fingerprint,
                    conversation_id,
                    target_local_request_id,
                    new_rev,
                    new_local_request_id,
                    now,
                    now,
                ),
            )
            return "reserved", {
                "command_id": command_id,
                "conversation_id": conversation_id,
                "local_request_id": new_local_request_id,
                "generation": new_gen,
                "revision": new_rev,
                "worker": dict(worker),
                "prev_run": dict(prev_run),
            }

    def record_gemini_web_observation(
        self,
        local_request_id: str,
        *,
        operation_status: str,
        remote_status: str,
        phase: str,
        restricted_thread_locator: Optional[str] = None,
        thread_fingerprint: Optional[str] = None,
        turn_anchor: Optional[str] = None,
        reply_text: Optional[str] = None,
        partial_text: Optional[str] = None,
        terminal_evidence_digest: Optional[str] = None,
        error_code: Optional[str] = None,
        error_message: Optional[str] = None,
        remote_metadata: Optional[dict[str, Any]] = None,
        command_id: Optional[str] = None,
        command_state: Optional[str] = None,
        reconcile_required: Optional[bool] = None,
        stale: bool = False,
        stale_reason: Optional[str] = None,
        source: str = "driver",
        clear_active_on_terminal: bool = True,
    ) -> bool:
        """Atomically record a verified Gemini Apps Web observation across worker, run, operation, and command.

        Preserves completion-wins race rule: if an operation is already 'response_received',
        a subsequent stop/cancelled/stale observation will NOT overwrite the completed answer.
        """
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            op = conn.execute("SELECT * FROM operations WHERE local_request_id=?", (local_request_id,)).fetchone()
            run = conn.execute("SELECT * FROM gemini_web_runs WHERE local_request_id=?", (local_request_id,)).fetchone()
            if op is None or run is None:
                return False

            # Completion-wins race rule: never downgrade a confirmed completed answer.
            if op["status"] == "response_received" and operation_status != "response_received":
                if command_id and command_state:
                    conn.execute(
                        "UPDATE gemini_web_commands SET state=?, error_code=?, updated_at=? WHERE command_id=?",
                        (command_state, error_code, now, command_id),
                    )
                return False

            conv_id = run["conversation_id"]
            existing_meta: dict[str, Any] = {}
            if op["remote_metadata_json"]:
                try:
                    existing_meta = json.loads(op["remote_metadata_json"])
                except Exception:
                    existing_meta = {}
            if remote_metadata:
                existing_meta.update(remote_metadata)
            existing_meta["observed_at"] = now
            existing_meta["source"] = source
            existing_meta["stale"] = bool(stale)
            if stale_reason is not None:
                existing_meta["stale_reason"] = stale_reason
            if partial_text is not None:
                existing_meta["partial_text"] = partial_text

            is_terminal = operation_status in (
                "response_received",
                "cancelled",
                "definitively_failed",
                "rejected_before_dispatch",
            )

            conn.execute(
                """UPDATE operations
                   SET status=?,
                       remote_status=?,
                       reply_text=COALESCE(?, reply_text),
                       reply_status=CASE WHEN ?='response_received' THEN 'replied' ELSE reply_status END,
                       delivery_status=?,
                       error_code=?,
                       error_message=?,
                       remote_metadata_json=?,
                       updated_at=?
                   WHERE local_request_id=?""",
                (
                    operation_status,
                    remote_status,
                    reply_text,
                    operation_status,
                    remote_status,
                    error_code,
                    error_message,
                    json.dumps(existing_meta, default=str),
                    now,
                    local_request_id,
                ),
            )
            conn.execute(
                """UPDATE gemini_web_runs
                   SET phase=?,
                       turn_anchor=COALESCE(?, turn_anchor),
                       last_observed_at=?,
                       terminal_evidence_digest=COALESCE(?, terminal_evidence_digest),
                       partial_text=COALESCE(?, partial_text),
                       stale=?,
                       stale_reason=?,
                       source=?,
                       updated_at=?
                   WHERE local_request_id=?""",
                (
                    phase,
                    turn_anchor,
                    now,
                    terminal_evidence_digest,
                    partial_text,
                    1 if stale else 0,
                    stale_reason,
                    source,
                    now,
                    local_request_id,
                ),
            )

            w_sets = ["last_seen_at=?", "updated_at=?"]
            w_vals: list[Any] = [now, now]
            if restricted_thread_locator is not None:
                w_sets.append("restricted_thread_locator=?")
                w_vals.append(restricted_thread_locator)
            if thread_fingerprint is not None:
                w_sets.append("thread_fingerprint=?")
                w_vals.append(thread_fingerprint)
            if reconcile_required is not None:
                w_sets.append("reconcile_required=?")
                w_vals.append(1 if reconcile_required else 0)
            if is_terminal and clear_active_on_terminal:
                w_sets.append("active_request_id=CASE WHEN active_request_id=? THEN NULL ELSE active_request_id END")
                w_vals.append(local_request_id)
            w_vals.append(conv_id)
            conn.execute(
                f"UPDATE gemini_web_workers SET {', '.join(w_sets)} WHERE conversation_id=?",
                w_vals,
            )

            if command_id and command_state:
                conn.execute(
                    "UPDATE gemini_web_commands SET state=?, error_code=?, updated_at=? WHERE command_id=?",
                    (command_state, error_code, now, command_id),
                )
            return True

    def mark_gemini_web_cancel_requested(
        self,
        local_request_id: str,
        *,
        account_id: str,
        agent_id: str,
    ) -> tuple[str, Optional[dict[str, Any]]]:
        """Atomically verify active run/generation and record cancel_requested without claiming stopped."""
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            op = conn.execute("SELECT * FROM operations WHERE local_request_id=?", (local_request_id,)).fetchone()
            run = conn.execute("SELECT * FROM gemini_web_runs WHERE local_request_id=?", (local_request_id,)).fetchone()
            if op is None or run is None or op["account_id"] != account_id or op["agent_id"] != agent_id:
                return "unauthorized", None
            if op["status"] in ("response_received", "cancelled", "definitively_failed", "rejected_before_dispatch"):
                return "already_terminal", {"operation": dict(op), "run": dict(run)}
            worker = conn.execute(
                "SELECT * FROM gemini_web_workers WHERE conversation_id=?",
                (run["conversation_id"],),
            ).fetchone()
            if worker is None or worker["active_request_id"] != local_request_id or worker["generation"] != run["generation"]:
                return "stale_generation", {"operation": dict(op), "run": dict(run), "worker": dict(worker) if worker else None}

            existing_meta: dict[str, Any] = {}
            if op["remote_metadata_json"]:
                try:
                    existing_meta = json.loads(op["remote_metadata_json"])
                except Exception:
                    existing_meta = {}
            existing_meta["cancel_requested"] = True
            existing_meta["cancel_requested_at"] = now
            conn.execute(
                "UPDATE gemini_web_runs SET cancel_requested_at=?, updated_at=? WHERE local_request_id=?",
                (now, now, local_request_id),
            )
            conn.execute(
                "UPDATE operations SET remote_metadata_json=?, updated_at=? WHERE local_request_id=?",
                (json.dumps(existing_meta, default=str), now, local_request_id),
            )
            return "cancel_requested", {"operation": dict(op), "run": dict(run), "worker": dict(worker)}

    def reconcile_gemini_web_send_started(self, account_id: str) -> list[dict[str, Any]]:
        """On restart, mark any uncommitted 'send_started' commands as indeterminate/reconcile_required."""
        now = datetime.now(timezone.utc).isoformat()
        affected: list[dict[str, Any]] = []
        with self._transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM gemini_web_commands WHERE account_id=? AND state='send_started'",
                (account_id,),
            ).fetchall()
            for r in rows:
                cmd = dict(r)
                affected.append(cmd)
                conn.execute(
                    "UPDATE gemini_web_commands SET state='reconcile_required', error_code='restart_before_ack', updated_at=? WHERE command_id=?",
                    (now, cmd["command_id"]),
                )
                if cmd.get("conversation_id"):
                    conn.execute(
                        "UPDATE gemini_web_workers SET reconcile_required=1, updated_at=? WHERE conversation_id=?",
                        (now, cmd["conversation_id"]),
                    )
                if cmd.get("result_request_id") and cmd.get("operation") in ("spawn", "continue"):
                    conn.execute(
                        """UPDATE operations
                           SET status='indeterminate_delivery', remote_status='reconcile_required',
                               error_code='reconcile_required', error_message='Process restarted while submit was in flight',
                               updated_at=?
                           WHERE local_request_id=? AND status='pending_dispatch'""",
                        (now, cmd["result_request_id"]),
                    )
        return affected

    def release_gemini_web_worker(
        self,
        conversation_id: str,
        *,
        account_id: str,
        agent_id: str,
    ) -> tuple[str, Optional[dict[str, Any]]]:
        """Release local worker resources ONLY after confirmed terminal state, retaining all history/results."""
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            worker = conn.execute(
                "SELECT * FROM gemini_web_workers WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if worker is None or worker["account_id"] != account_id or worker["agent_id"] != agent_id:
                return "unauthorized", None
            if worker["active_request_id"] is not None:
                return "run_in_progress", dict(worker)
            conn.execute(
                "UPDATE gemini_web_workers SET released_at=?, updated_at=? WHERE conversation_id=?",
                (now, now, conversation_id),
            )
            updated = conn.execute(
                "SELECT * FROM gemini_web_workers WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            return "released", dict(updated) if updated else None

    # Cursors
    def get_cursor(self, key: str) -> Optional[str]:
        row = self._conn.execute("SELECT cursor FROM event_cursors WHERE key=?", (key,)).fetchone()
        return row["cursor"] if row else None

    def set_cursor(self, key: str, cursor: str) -> None:
        self._conn.execute(
            "INSERT INTO event_cursors (key, cursor) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET cursor=excluded.cursor",
            (key, cursor),
        )
        self._conn.commit()

    # Scoped dispatch tokens (never grant operator/admin enrollment or revocation rights)
    ALLOWED_DISPATCH_SCOPES = frozenset({"dispatch", "read_result", "read_health"})

    def create_scoped_token(
        self,
        label: str,
        allowed_agent_ids: list[str],
        scopes: Optional[list[str]] = None,
    ) -> tuple[dict[str, Any], str]:
        cleaned_label = (label or "").strip()
        if not cleaned_label:
            raise ValueError("token label is required")
        cleaned_agents = sorted({str(a).strip() for a in allowed_agent_ids if str(a).strip()})
        if not cleaned_agents or "*" in cleaned_agents:
            raise ValueError("allowed_agent_ids must name one or more explicit agent IDs (wildcards forbidden)")
        for aid in cleaned_agents:
            if self.get_agent(aid) is None:
                raise ValueError(f"unknown agent_id: {aid}")
        requested_scopes = sorted(
            {str(s).strip() for s in (scopes or ["dispatch", "read_result", "read_health"]) if str(s).strip()}
        )
        if not requested_scopes or not set(requested_scopes).issubset(self.ALLOWED_DISPATCH_SCOPES):
            raise ValueError(f"invalid scopes; allowed: {sorted(self.ALLOWED_DISPATCH_SCOPES)}")
        token_id = self.new_id("tok-")
        raw_token = f"st_tok_{secrets.token_urlsafe(32)}"
        token_hash = hashlib.sha256(raw_token.encode("utf-8")).hexdigest()
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            conn.execute(
                """INSERT INTO scoped_tokens
                   (token_id, token_hash, label, allowed_agent_ids_json, scopes_json, created_at, revoked_at)
                   VALUES (?,?,?,?,?,?,NULL)""",
                (token_id, token_hash, cleaned_label, json.dumps(cleaned_agents), json.dumps(requested_scopes), now),
            )
        meta = {
            "token_id": token_id,
            "label": cleaned_label,
            "allowed_agent_ids": cleaned_agents,
            "scopes": requested_scopes,
            "created_at": now,
            "revoked_at": None,
        }
        return meta, raw_token

    def lookup_scoped_token(self, raw_token: str) -> Optional[dict[str, Any]]:
        if not raw_token or not raw_token.startswith("st_tok_"):
            return None
        token_hash = hashlib.sha256(raw_token.encode("utf-8")).hexdigest()
        row = self._conn.execute(
            "SELECT token_id, label, allowed_agent_ids_json, scopes_json, created_at, revoked_at "
            "FROM scoped_tokens WHERE token_hash=?",
            (token_hash,),
        ).fetchone()
        if row is None or row["revoked_at"] is not None:
            return None
        return {
            "token_id": row["token_id"],
            "label": row["label"],
            "allowed_agent_ids": json.loads(row["allowed_agent_ids_json"]),
            "scopes": json.loads(row["scopes_json"]),
            "created_at": row["created_at"],
            "revoked_at": row["revoked_at"],
        }

    def list_scoped_tokens(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT token_id, label, allowed_agent_ids_json, scopes_json, created_at, revoked_at "
            "FROM scoped_tokens ORDER BY created_at DESC"
        ).fetchall()
        return [
            {
                "token_id": r["token_id"],
                "label": r["label"],
                "allowed_agent_ids": json.loads(r["allowed_agent_ids_json"]),
                "scopes": json.loads(r["scopes_json"]),
                "created_at": r["created_at"],
                "revoked_at": r["revoked_at"],
            }
            for r in rows
        ]

    def revoke_scoped_token(self, token_id: str) -> bool:
        now = datetime.now(timezone.utc).isoformat()
        with self._transaction() as conn:
            cur = conn.execute(
                "UPDATE scoped_tokens SET revoked_at=? WHERE token_id=? AND revoked_at IS NULL",
                (now, token_id),
            )
            return cur.rowcount > 0

    def disable_account(self, account_id: str, *, reason: str = "operator_disabled") -> Optional[AccountIdentity]:
        """Disable a single account binding without deleting audit history or affecting other bindings."""
        acc = self.get_account(account_id)
        if acc is None:
            return None
        now = datetime.now(timezone.utc)
        self.update_account_verification(
            account_id,
            VerificationState.DISABLED.value,
            evidence={"disabled_reason": reason, "disabled_at": now.isoformat()},
        )
        return self.get_account(account_id)

    @staticmethod
    def new_id(prefix: str = "") -> str:
        return f"{prefix}{uuid.uuid4().hex[:12]}"
