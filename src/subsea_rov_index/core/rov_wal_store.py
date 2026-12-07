"""SQLite WAL storage, optimistic epoch locking, config-hash invalidation, and atomic JSON export."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
from typing import Any, Callable


class SubseaRovError(Exception):
    """Base domain exception with structured error code."""

    def __init__(self, error_code: str, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.message = message
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "error_code": self.error_code,
            "message": self.message,
        }
        if self.details:
            payload["details"] = self.details
        return payload


class InvalidPayloadError(SubseaRovError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__("ERR_INVALID_PAYLOAD", message, details)


class InvalidIntervalError(SubseaRovError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__("ERR_INVALID_INTERVAL", message, details)


class StaleEpochVersionError(SubseaRovError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__("ERR_STALE_EPOCH_VERSION", message, details)


class SnapshotNotFoundError(SubseaRovError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__("ERR_SNAPSHOT_NOT_FOUND", message, details)


class SnapshotLineageCycleError(SubseaRovError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__("ERR_SNAPSHOT_LINEAGE_CYCLE", message, details)


class PolicyWeightUnityError(SubseaRovError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__("ERR_POLICY_WEIGHT_UNITY", message, details)


class ReadonlyStorageError(SubseaRovError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__("ERR_READONLY_STORAGE", message, details)


class TombstoneRevokedError(SubseaRovError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__("SLOT_TOMBSTONE_REVOKED", message, details)


@dataclass(frozen=True)
class ActiveEpochState:
    active_epoch: int
    active_version: int
    config_hash: str
    readonly_fallback: bool = False
    fallback_reason: str = ""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def default_config_dir() -> Path:
    return Path(__file__).resolve().parents[3] / "configs"


def load_json_config(path: str | Path) -> dict[str, Any]:
    cfg_path = Path(path)
    with cfg_path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise InvalidPayloadError(f"Config root must be JSON object: {cfg_path}")
    return data


def validate_ranking_weights_unity(weights: dict[str, Any]) -> dict[str, Decimal]:
    if not weights:
        raise PolicyWeightUnityError("Ranking feature weights cannot be empty.")
    total = Decimal("0")
    parsed: dict[str, Decimal] = {}
    for key, raw in weights.items():
        try:
            dec = Decimal(str(raw))
        except (InvalidOperation, ValueError) as exc:
            raise PolicyWeightUnityError(
                f"Non-decimal ranking weight for {key}: {raw!r}"
            ) from exc
        if dec < Decimal("0"):
            raise PolicyWeightUnityError(f"Negative ranking weight for {key}: {dec}")
        parsed[key] = dec
        total += dec
    if total != Decimal("1.0000") and total != Decimal("1"):
        raise PolicyWeightUnityError(
            "Ranking feature weights must sum exactly to 1.0000.",
            {"weight_sum": str(total)},
        )
    return parsed


def compute_config_hash(
    policy_cfg: dict[str, Any],
    swell_cfg: dict[str, Any],
    epoch_seq: int,
    code_version: str = "1.0.0",
) -> str:
    canonical = json.dumps(
        {
            "code_version": code_version,
            "epoch_seq": int(epoch_seq),
            "policy": policy_cfg,
            "swell": swell_cfg,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{dest.name}.",
        suffix=".tmp",
        dir=str(dest.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, dest)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return dest


class RovWalStore:
    """Thread-safe SQLite WAL store with optimistic epoch locking and readonly fallback."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        policy_cfg: dict[str, Any] | None = None,
        swell_cfg: dict[str, Any] | None = None,
        allow_readonly_fallback: bool = True,
    ) -> None:
        cfg_dir = default_config_dir()
        self.policy_cfg = policy_cfg or load_json_config(
            os.environ.get("SRI_POLICY_PATH", cfg_dir / "rov_deck_policy.json")
        )
        self.swell_cfg = swell_cfg or load_json_config(
            os.environ.get("SRI_SWELL_PATH", cfg_dir / "swell_thresholds.json")
        )
        validate_ranking_weights_unity(self.policy_cfg.get("ranking_feature_weights", {}))

        raw_path = db_path or os.environ.get("SRI_DB_PATH", ":memory:")
        self.db_path = str(raw_path)
        self.readonly_fallback = False
        self.fallback_reason = ""
        self._lock = threading.RLock()
        self._observers: dict[str, Callable[[str], None]] = {}
        self._conn = self._open_connection(self.db_path, allow_readonly_fallback)
        self._init_schema()

    def _open_connection(
        self,
        raw_path: str,
        allow_readonly_fallback: bool,
    ) -> sqlite3.Connection:
        if raw_path == ":memory:":
            conn = sqlite3.connect(":memory:", timeout=5.0, isolation_level=None, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            return conn
        target = Path(raw_path)
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                str(target),
                timeout=5.0,
                isolation_level=None,
                check_same_thread=False,
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            return conn
        except (sqlite3.OperationalError, OSError, NotADirectoryError) as exc:
            if not allow_readonly_fallback:
                raise ReadonlyStorageError(
                    f"Cannot open writable SQLite WAL store at {raw_path}: {exc}",
                    {"db_path": raw_path},
                ) from exc
            self.readonly_fallback = True
            self.fallback_reason = f"{type(exc).__name__}: {exc}"
            conn = sqlite3.connect(":memory:", timeout=5.0, isolation_level=None, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            return conn

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS active_pointer (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    active_epoch INTEGER NOT NULL,
                    active_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS epoch_snapshots (
                    epoch_seq INTEGER PRIMARY KEY,
                    parent_epoch INTEGER,
                    label TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    slots_json TEXT NOT NULL,
                    welford_ref_json TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS alias_edges (
                    left_alias TEXT NOT NULL,
                    right_alias TEXT NOT NULL,
                    PRIMARY KEY (left_alias, right_alias)
                );
                CREATE TABLE IF NOT EXISTS dive_slots (
                    canonical_hull_id TEXT NOT NULL,
                    slot_id TEXT NOT NULL,
                    epoch_seq INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    payload_digest TEXT NOT NULL,
                    PRIMARY KEY (canonical_hull_id, slot_id, epoch_seq)
                );
                CREATE TABLE IF NOT EXISTS swell_tombstones (
                    canonical_hull_id TEXT NOT NULL,
                    slot_id TEXT NOT NULL,
                    cancel_seq INTEGER NOT NULL,
                    deck_bay TEXT NOT NULL,
                    hs_meters REAL NOT NULL,
                    tp_seconds REAL NOT NULL,
                    reason_code TEXT NOT NULL,
                    revoked_at_utc TEXT NOT NULL,
                    epoch_seq INTEGER NOT NULL,
                    PRIMARY KEY (canonical_hull_id, slot_id)
                );
                CREATE TABLE IF NOT EXISTS dispatch_vouchers (
                    voucher_id TEXT PRIMARY KEY,
                    voucher_kind TEXT NOT NULL,
                    epoch_seq INTEGER NOT NULL,
                    active_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS dispatch_orders (
                    order_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    signer TEXT NOT NULL DEFAULT '',
                    deck TEXT NOT NULL DEFAULT '',
                    issued_at_utc TEXT NOT NULL,
                    epoch_seq INTEGER NOT NULL,
                    active_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'ISSUED',
                    continuation_of TEXT NOT NULL DEFAULT '',
                    reason_summary TEXT NOT NULL DEFAULT '',
                    items_json TEXT NOT NULL,
                    order_digest TEXT NOT NULL DEFAULT '',
                    created_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS order_adjudications (
                    adjudication_id TEXT PRIMARY KEY,
                    source_entry TEXT NOT NULL,
                    trigger_cancel_seqs_json TEXT NOT NULL,
                    event_count INTEGER NOT NULL DEFAULT 0,
                    affected_order_count INTEGER NOT NULL DEFAULT 0,
                    revoked_line_count INTEGER NOT NULL DEFAULT 0,
                    retained_line_count INTEGER NOT NULL DEFAULT 0,
                    report_json TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS order_line_dispositions (
                    disposition_id TEXT PRIMARY KEY,
                    adjudication_id TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    canonical_hull_id TEXT NOT NULL,
                    slot_id TEXT NOT NULL,
                    deck_bay TEXT NOT NULL DEFAULT '',
                    verdict TEXT NOT NULL,
                    reason_code TEXT NOT NULL DEFAULT '',
                    cancel_seq INTEGER,
                    hs_meters REAL,
                    tp_seconds REAL,
                    tombstone_revoked_at_utc TEXT NOT NULL DEFAULT '',
                    adjudicated_at_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_order_dispositions_order
                    ON order_line_dispositions(order_id);
                CREATE INDEX IF NOT EXISTS idx_dispatch_orders_idem
                    ON dispatch_orders(idempotency_key);
                """
            )
            row = self._conn.execute("SELECT active_epoch FROM active_pointer WHERE id = 1").fetchone()
            if row is None:
                init_hash = compute_config_hash(self.policy_cfg, self.swell_cfg, epoch_seq=0)
                now = utc_now_iso()
                self._conn.execute("BEGIN IMMEDIATE;")
                try:
                    self._conn.execute(
                        """
                        INSERT INTO epoch_snapshots
                        (epoch_seq, parent_epoch, label, config_hash, slots_json, welford_ref_json, created_at_utc)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (0, None, "bootstrap-epoch-0", init_hash, "[]", "{}", now),
                    )
                    self._conn.execute(
                        """
                        INSERT INTO active_pointer
                        (id, active_epoch, active_version, config_hash, updated_at_utc)
                        VALUES (1, 0, 1, ?, ?)
                        """,
                        (init_hash, now),
                    )
                    self._conn.execute("COMMIT;")
                except Exception:
                    self._conn.execute("ROLLBACK;")
                    raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def register_cache_observer(self, name: str, callback: Callable[[str], None]) -> None:
        with self._lock:
            self._observers[name] = callback

    def notify_config_change(self, new_config_hash: str) -> list[str]:
        with self._lock:
            callbacks = list(self._observers.items())
        notified: list[str] = []
        for name, fn in callbacks:
            fn(new_config_hash)
            notified.append(name)
        return notified

    def _require_writable(self) -> None:
        if self.readonly_fallback:
            raise ReadonlyStorageError(
                f"Store is running in readonly fallback mode: {self.fallback_reason}",
                {"db_path": self.db_path, "fallback_reason": self.fallback_reason},
            )

    def active_state(self) -> ActiveEpochState:
        with self._lock:
            row = self._conn.execute(
                "SELECT active_epoch, active_version, config_hash FROM active_pointer WHERE id = 1"
            ).fetchone()
            return ActiveEpochState(
                active_epoch=int(row["active_epoch"]),
                active_version=int(row["active_version"]),
                config_hash=str(row["config_hash"]),
                readonly_fallback=self.readonly_fallback,
                fallback_reason=self.fallback_reason,
            )

    def recompute_active_hash(self) -> str:
        state = self.active_state()
        return compute_config_hash(self.policy_cfg, self.swell_cfg, state.active_epoch)

    def refresh_policy_config(
        self,
        new_policy_cfg: dict[str, Any] | None = None,
        new_swell_cfg: dict[str, Any] | None = None,
        expected_version: int | None = None,
    ) -> ActiveEpochState:
        self._require_writable()
        if new_policy_cfg is not None:
            validate_ranking_weights_unity(new_policy_cfg.get("ranking_feature_weights", {}))
            self.policy_cfg = new_policy_cfg
        if new_swell_cfg is not None:
            self.swell_cfg = new_swell_cfg
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                row = self._conn.execute(
                    "SELECT active_epoch, active_version FROM active_pointer WHERE id = 1"
                ).fetchone()
                cur_epoch = int(row["active_epoch"])
                cur_ver = int(row["active_version"])
                if expected_version is not None and expected_version != cur_ver:
                    raise StaleEpochVersionError(
                        f"Expected version {expected_version}, current active version is {cur_ver}",
                        {"expected_version": expected_version, "active_version": cur_ver},
                    )
                new_hash = compute_config_hash(self.policy_cfg, self.swell_cfg, cur_epoch)
                self._conn.execute(
                    """
                    UPDATE active_pointer
                    SET active_version = active_version + 1, config_hash = ?, updated_at_utc = ?
                    WHERE id = 1 AND active_version = ?
                    """,
                    (new_hash, utc_now_iso(), cur_ver),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
        self.notify_config_change(new_hash)
        return self.active_state()

    def save_alias_edges(self, edges: list[tuple[str, str]]) -> None:
        self._require_writable()
        if not edges:
            return
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                for left, right in edges:
                    a, b = sorted((left, right))
                    self._conn.execute(
                        "INSERT OR IGNORE INTO alias_edges (left_alias, right_alias) VALUES (?, ?)",
                        (a, b),
                    )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def load_alias_edges(self) -> list[tuple[str, str]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT left_alias, right_alias FROM alias_edges ORDER BY left_alias, right_alias"
            ).fetchall()
            return [(str(r["left_alias"]), str(r["right_alias"])) for r in rows]

    def upsert_dive_slot(
        self,
        canonical_hull_id: str,
        slot_id: str,
        epoch_seq: int,
        seq: int,
        payload_dict: dict[str, Any],
        payload_digest: str,
    ) -> str:
        self._require_writable()
        serialized = json.dumps(payload_dict, sort_keys=True, ensure_ascii=False)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                tomb = self._conn.execute(
                    "SELECT cancel_seq, reason_code FROM swell_tombstones WHERE canonical_hull_id = ? AND slot_id = ?",
                    (canonical_hull_id, slot_id),
                ).fetchone()
                if tomb is not None:
                    raise TombstoneRevokedError(
                        f"Slot {slot_id} for hull {canonical_hull_id} is permanently revoked ({tomb['reason_code']})",
                        {
                            "canonical_hull_id": canonical_hull_id,
                            "slot_id": slot_id,
                            "cancel_seq": int(tomb["cancel_seq"]),
                            "reason_code": str(tomb["reason_code"]),
                        },
                    )
                existing = self._conn.execute(
                    """
                    SELECT seq, payload_digest FROM dive_slots
                    WHERE canonical_hull_id = ? AND slot_id = ? AND epoch_seq = ?
                    """,
                    (canonical_hull_id, slot_id, epoch_seq),
                ).fetchone()
                if existing is not None:
                    prev_seq = int(existing["seq"])
                    prev_digest = str(existing["payload_digest"])
                    if seq == prev_seq and payload_digest == prev_digest:
                        self._conn.execute("COMMIT;")
                        return "DUPLICATE_SEQ_IDEMPOTENT"
                    if seq <= prev_seq:
                        self._conn.execute("COMMIT;")
                        return "STALE_DELTA_SEQ_IGNORED"
                    self._conn.execute(
                        """
                        UPDATE dive_slots
                        SET seq = ?, payload_json = ?, payload_digest = ?
                        WHERE canonical_hull_id = ? AND slot_id = ? AND epoch_seq = ?
                        """,
                        (seq, serialized, payload_digest, canonical_hull_id, slot_id, epoch_seq),
                    )
                    self._conn.execute("COMMIT;")
                    return "UPDATED"
                self._conn.execute(
                    """
                    INSERT INTO dive_slots
                    (canonical_hull_id, slot_id, epoch_seq, seq, payload_json, payload_digest)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (canonical_hull_id, slot_id, epoch_seq, seq, serialized, payload_digest),
                )
                self._conn.execute("COMMIT;")
                return "INSERTED"
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def load_epoch_slots(self, epoch_seq: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT payload_json FROM dive_slots
                WHERE epoch_seq = ?
                ORDER BY canonical_hull_id, slot_id
                """,
                (epoch_seq,),
            ).fetchall()
            return [json.loads(str(r["payload_json"])) for r in rows]

    def record_tombstone(
        self,
        canonical_hull_id: str,
        slot_id: str,
        cancel_seq: int,
        deck_bay: str,
        hs_meters: float,
        tp_seconds: float,
        reason_code: str,
        revoked_at_utc: str,
        epoch_seq: int,
    ) -> bool:
        self._require_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute(
                    "SELECT cancel_seq FROM swell_tombstones WHERE canonical_hull_id = ? AND slot_id = ?",
                    (canonical_hull_id, slot_id),
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT;")
                    return False
                self._conn.execute(
                    """
                    INSERT INTO swell_tombstones
                    (canonical_hull_id, slot_id, cancel_seq, deck_bay, hs_meters, tp_seconds, reason_code, revoked_at_utc, epoch_seq)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        canonical_hull_id,
                        slot_id,
                        cancel_seq,
                        deck_bay,
                        hs_meters,
                        tp_seconds,
                        reason_code,
                        revoked_at_utc,
                        epoch_seq,
                    ),
                )
                self._conn.execute("COMMIT;")
                return True
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def load_tombstones(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT canonical_hull_id, slot_id, cancel_seq, deck_bay, hs_meters,
                       tp_seconds, reason_code, revoked_at_utc, epoch_seq
                FROM swell_tombstones
                ORDER BY cancel_seq, canonical_hull_id, slot_id
                """
            ).fetchall()
            return [dict(r) for r in rows]

    def is_slot_revoked(self, canonical_hull_id: str, slot_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM swell_tombstones WHERE canonical_hull_id = ? AND slot_id = ?",
                (canonical_hull_id, slot_id),
            ).fetchone()
            return row is not None

    def save_snapshot(
        self,
        epoch_seq: int,
        parent_epoch: int | None,
        label: str,
        slots_payload: list[dict[str, Any]],
        welford_ref: dict[str, Any],
    ) -> str:
        self._require_writable()
        cfg_hash = compute_config_hash(self.policy_cfg, self.swell_cfg, epoch_seq)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO epoch_snapshots
                    (epoch_seq, parent_epoch, label, config_hash, slots_json, welford_ref_json, created_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        epoch_seq,
                        parent_epoch,
                        label,
                        cfg_hash,
                        json.dumps(slots_payload, sort_keys=True, ensure_ascii=False),
                        json.dumps(welford_ref, sort_keys=True, ensure_ascii=False),
                        utc_now_iso(),
                    ),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
        return cfg_hash

    def get_snapshot(self, epoch_seq: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM epoch_snapshots WHERE epoch_seq = ?",
                (epoch_seq,),
            ).fetchone()
            if row is None:
                return None
            return {
                "epoch_seq": int(row["epoch_seq"]),
                "parent_epoch": int(row["parent_epoch"]) if row["parent_epoch"] is not None else None,
                "label": str(row["label"]),
                "config_hash": str(row["config_hash"]),
                "slots": json.loads(str(row["slots_json"])),
                "welford_ref": json.loads(str(row["welford_ref_json"])),
                "created_at_utc": str(row["created_at_utc"]),
            }

    def list_snapshot_lineage(self) -> list[tuple[int, int | None]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT epoch_seq, parent_epoch FROM epoch_snapshots ORDER BY epoch_seq"
            ).fetchall()
            return [
                (int(r["epoch_seq"]), int(r["parent_epoch"]) if r["parent_epoch"] is not None else None)
                for r in rows
            ]

    def switch_epoch_optimistic(
        self,
        target_epoch: int,
        expected_version: int,
    ) -> ActiveEpochState:
        self._require_writable()
        snap = self.get_snapshot(target_epoch)
        if snap is None:
            raise SnapshotNotFoundError(
                f"Snapshot epoch {target_epoch} does not exist.",
                {"target_epoch": target_epoch},
            )
        new_hash = compute_config_hash(self.policy_cfg, self.swell_cfg, target_epoch)
        now = utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = self._conn.execute(
                    "SELECT active_version FROM active_pointer WHERE id = 1"
                ).fetchone()
                cur_ver = int(cur["active_version"])
                if cur_ver != expected_version:
                    raise StaleEpochVersionError(
                        f"Optimistic lock mismatch: expected version {expected_version}, actual {cur_ver}",
                        {"expected_version": expected_version, "active_version": cur_ver},
                    )
                res = self._conn.execute(
                    """
                    UPDATE active_pointer
                    SET active_epoch = ?, active_version = active_version + 1, config_hash = ?, updated_at_utc = ?
                    WHERE id = 1 AND active_version = ?
                    """,
                    (target_epoch, new_hash, now, expected_version),
                )
                if res.rowcount != 1:
                    raise StaleEpochVersionError(
                        "Concurrent modification rejected by active_version check.",
                        {"expected_version": expected_version},
                    )
                self._conn.execute(
                    "UPDATE epoch_snapshots SET config_hash = ? WHERE epoch_seq = ?",
                    (new_hash, target_epoch),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
        self.notify_config_change(new_hash)
        return self.active_state()

    def save_dispatch_voucher(
        self,
        voucher_id: str,
        voucher_kind: str,
        epoch_seq: int,
        active_version: int,
        config_hash: str,
        payload: dict[str, Any],
    ) -> None:
        self._require_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO dispatch_vouchers
                    (voucher_id, voucher_kind, epoch_seq, active_version, config_hash, payload_json, created_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        voucher_id,
                        voucher_kind,
                        epoch_seq,
                        active_version,
                        config_hash,
                        json.dumps(payload, sort_keys=True, ensure_ascii=False),
                        utc_now_iso(),
                    ),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def list_dispatch_vouchers(self, epoch_seq: int | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if epoch_seq is None:
                rows = self._conn.execute(
                    "SELECT * FROM dispatch_vouchers ORDER BY active_version DESC, created_at_utc DESC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM dispatch_vouchers WHERE epoch_seq = ? ORDER BY active_version DESC",
                    (epoch_seq,),
                ).fetchall()
            result: list[dict[str, Any]] = []
            for r in rows:
                result.append(
                    {
                        "voucher_id": str(r["voucher_id"]),
                        "voucher_kind": str(r["voucher_kind"]),
                        "epoch_seq": int(r["epoch_seq"]),
                        "active_version": int(r["active_version"]),
                        "config_hash": str(r["config_hash"]),
                        "payload": json.loads(str(r["payload_json"])),
                        "created_at_utc": str(r["created_at_utc"]),
                    }
                )
            return result

    # ------------------------------------------------------------------
    # Signed dispatch order ledger (签派单 + 撤后处置)
    # ------------------------------------------------------------------

    @staticmethod
    def _order_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "order_id": str(row["order_id"]),
            "idempotency_key": str(row["idempotency_key"]),
            "signer": str(row["signer"]),
            "deck": str(row["deck"]),
            "issued_at_utc": str(row["issued_at_utc"]),
            "epoch_seq": int(row["epoch_seq"]),
            "active_version": int(row["active_version"]),
            "config_hash": str(row["config_hash"]),
            "status": str(row["status"]),
            "continuation_of": str(row["continuation_of"]),
            "reason_summary": str(row["reason_summary"]),
            "items": json.loads(str(row["items_json"])),
            "order_digest": str(row["order_digest"]),
            "created_at_utc": str(row["created_at_utc"]),
        }

    def sign_dispatch_order(
        self,
        record: dict[str, Any],
    ) -> tuple[str, dict[str, Any]]:
        """Atomically idempotent order signing with a commit-time tombstone guard.

        The idempotency/order lookup and the swell-tombstone check run inside
        one ``BEGIN IMMEDIATE`` transaction, so a cancellation committed by a
        concurrent writer can never be missed by a sign-out that recalled its
        candidates earlier.  Returns ``("INSERTED", row)`` or
        ``("IDEMPOTENT_REPLAY", stored_row)``.
        """
        self._require_writable()
        items = list(record.get("items") or [])
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE idempotency_key = ? OR order_id = ?",
                    (str(record["idempotency_key"]), str(record["order_id"])),
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT;")
                    return "IDEMPOTENT_REPLAY", self._order_row_to_dict(existing)

                blocked: list[dict[str, Any]] = []
                for item in items:
                    canonical_hull = str(item["canonical_hull_id"])
                    slot_id = str(item["slot_id"])
                    tomb = self._conn.execute(
                        "SELECT cancel_seq, reason_code FROM swell_tombstones "
                        "WHERE canonical_hull_id = ? AND slot_id = ?",
                        (canonical_hull, slot_id),
                    ).fetchone()
                    if tomb is not None:
                        blocked.append(
                            {
                                "canonical_hull_id": canonical_hull,
                                "slot_id": slot_id,
                                "cancel_seq": int(tomb["cancel_seq"]),
                                "reason_code": str(tomb["reason_code"]),
                            }
                        )
                if blocked:
                    raise TombstoneRevokedError(
                        "Cannot sign dispatch order: one or more lines are permanently "
                        "revoked by confirmed swell cancellations.",
                        {"blocked_items": blocked},
                    )

                now = utc_now_iso()
                self._conn.execute(
                    """
                    INSERT INTO dispatch_orders
                    (order_id, idempotency_key, signer, deck, issued_at_utc, epoch_seq,
                     active_version, config_hash, status, continuation_of, reason_summary,
                     items_json, order_digest, created_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(record["order_id"]),
                        str(record["idempotency_key"]),
                        str(record.get("signer", "")),
                        str(record.get("deck", "")),
                        str(record["issued_at_utc"]),
                        int(record["epoch_seq"]),
                        int(record["active_version"]),
                        str(record.get("config_hash", "")),
                        str(record.get("status", "ISSUED")),
                        str(record.get("continuation_of", "")),
                        str(record.get("reason_summary", "")),
                        json.dumps(items, sort_keys=True, ensure_ascii=False),
                        str(record.get("order_digest", "")),
                        now,
                    ),
                )
                self._conn.execute("COMMIT;")
                row = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE order_id = ?",
                    (str(record["order_id"]),),
                ).fetchone()
                return "INSERTED", self._order_row_to_dict(row)
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def list_dispatch_orders(
        self,
        order_id: str | None = None,
        idempotency_key: str | None = None,
        slot_id: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM dispatch_orders ORDER BY rowid ASC"
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            data = self._order_row_to_dict(row)
            if order_id is not None and data["order_id"] != order_id:
                continue
            if idempotency_key is not None and data["idempotency_key"] != idempotency_key:
                continue
            if slot_id is not None and not any(
                str(item.get("slot_id")) == slot_id for item in data["items"]
            ):
                continue
            result.append(data)
        return result

    def get_dispatch_order(self, order_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dispatch_orders WHERE order_id = ?",
                (order_id,),
            ).fetchone()
        return self._order_row_to_dict(row) if row is not None else None

    def save_order_adjudication(
        self,
        report: dict[str, Any],
        dispositions: list[dict[str, Any]],
    ) -> None:
        self._require_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO order_adjudications
                    (adjudication_id, source_entry, trigger_cancel_seqs_json, event_count,
                     affected_order_count, revoked_line_count, retained_line_count,
                     report_json, created_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(report["adjudication_id"]),
                        str(report.get("source_entry", "SWELL_CANCEL_ENTRY")),
                        json.dumps(list(report.get("trigger_cancel_seqs", [])), sort_keys=True),
                        int(report.get("event_count", 0)),
                        int(report.get("affected_order_count", len(report.get("orders", [])))),
                        int(report.get("revoked_line_count", 0)),
                        int(report.get("retained_line_count", 0)),
                        json.dumps(report, sort_keys=True, ensure_ascii=False),
                        str(report["created_at_utc"]),
                    ),
                )
                for d in dispositions:
                    self._conn.execute(
                        """
                        INSERT INTO order_line_dispositions
                        (disposition_id, adjudication_id, order_id, canonical_hull_id, slot_id,
                         deck_bay, verdict, reason_code, cancel_seq, hs_meters, tp_seconds,
                         tombstone_revoked_at_utc, adjudicated_at_utc)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            str(d["disposition_id"]),
                            str(d["adjudication_id"]),
                            str(d["order_id"]),
                            str(d["canonical_hull_id"]),
                            str(d["slot_id"]),
                            str(d.get("deck_bay", "")),
                            str(d["verdict"]),
                            str(d.get("reason_code", "")),
                            d.get("cancel_seq"),
                            d.get("hs_meters"),
                            d.get("tp_seconds"),
                            str(d.get("tombstone_revoked_at_utc", "")),
                            str(d["adjudicated_at_utc"]),
                        ),
                    )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def list_order_dispositions(self, order_id: str | None = None) -> list[dict[str, Any]]:
        sql = (
            "SELECT disposition_id, adjudication_id, order_id, canonical_hull_id, slot_id, "
            "deck_bay, verdict, reason_code, cancel_seq, hs_meters, tp_seconds, "
            "tombstone_revoked_at_utc, adjudicated_at_utc FROM order_line_dispositions"
        )
        params: tuple[Any, ...] = ()
        if order_id is not None:
            sql += " WHERE order_id = ?"
            params = (order_id,)
        sql += " ORDER BY rowid ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def list_order_adjudications(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT adjudication_id, source_entry, trigger_cancel_seqs_json, event_count, "
                "affected_order_count, revoked_line_count, retained_line_count, report_json, "
                "created_at_utc FROM order_adjudications ORDER BY rowid ASC"
            ).fetchall()
        result: list[dict[str, Any]] = []
        for r in rows:
            result.append(
                {
                    "adjudication_id": str(r["adjudication_id"]),
                    "source_entry": str(r["source_entry"]),
                    "trigger_cancel_seqs": json.loads(str(r["trigger_cancel_seqs_json"])),
                    "event_count": int(r["event_count"]),
                    "affected_order_count": int(r["affected_order_count"]),
                    "revoked_line_count": int(r["revoked_line_count"]),
                    "retained_line_count": int(r["retained_line_count"]),
                    "report": json.loads(str(r["report_json"])),
                    "created_at_utc": str(r["created_at_utc"]),
                }
            )
        return result
