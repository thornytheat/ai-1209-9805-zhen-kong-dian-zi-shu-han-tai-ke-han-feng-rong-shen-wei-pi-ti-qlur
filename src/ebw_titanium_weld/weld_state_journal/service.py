"""SQLite WAL checkpoint journal with BEGIN IMMEDIATE optimistic concurrency."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import sqlite3
import threading
from typing import Sequence

from ebw_titanium_weld.beam_param_step.contracts import DEFAULT_PARAM_DIM
from ebw_titanium_weld.chamber_reducer.contracts import ChamberShardTotals
from ebw_titanium_weld.chamber_reducer.service import merge_shard_totals
from ebw_titanium_weld.spatter_drift_gate.contracts import QuarantineRecord

from .contracts import (
    CommitOutcome,
    ConcurrencyConflictError,
    FenceEpochConflictError,
    IdempotencyConflictError,
    RetractionOutcome,
    RollbackDecisionRecord,
    RollbackDirective,
    SeamCheckpointRecord,
    WeldSpecRecord,
)

_DDL_STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE IF NOT EXISTS weld_spec_versions ("
    "spec_version INTEGER PRIMARY KEY, revision INTEGER NOT NULL, status TEXT NOT NULL, "
    "step_index INTEGER NOT NULL, weights_json TEXT NOT NULL, note TEXT NOT NULL, created_at TEXT NOT NULL, "
    "fence_epoch INTEGER NOT NULL DEFAULT 1)",
    "CREATE TABLE IF NOT EXISTS seam_checkpoints ("
    "batch_key TEXT PRIMARY KEY, spec_version INTEGER NOT NULL, revision INTEGER NOT NULL, "
    "step_index INTEGER NOT NULL, status TEXT NOT NULL, payload_digest TEXT NOT NULL, "
    "active_frames INTEGER NOT NULL, mean_loss REAL NOT NULL, weights_before_json TEXT NOT NULL, "
    "weights_after_json TEXT NOT NULL, shard_totals_json TEXT NOT NULL, "
    "retract_reason TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, fence_epoch INTEGER NOT NULL DEFAULT 1)",
    "CREATE TABLE IF NOT EXISTS spatter_quarantine ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, batch_key TEXT NOT NULL, frame_id TEXT NOT NULL, "
    "chamber_id TEXT NOT NULL, spec_version INTEGER NOT NULL, vapor_plume_index REAL NOT NULL, "
    "depth_delta_mm REAL NOT NULL, reason TEXT NOT NULL, created_at TEXT NOT NULL, "
    "fence_epoch INTEGER NOT NULL DEFAULT 1)",
    "CREATE TABLE IF NOT EXISTS rollback_decisions ("
    "decision_id INTEGER PRIMARY KEY AUTOINCREMENT, from_spec_version INTEGER NOT NULL, "
    "target_spec_version INTEGER NOT NULL, active_spec_version INTEGER NOT NULL, "
    "from_fence_epoch INTEGER NOT NULL, active_fence_epoch INTEGER NOT NULL, "
    "restored_step_index INTEGER NOT NULL, invalidated_batch_keys_json TEXT NOT NULL, "
    "decision_rule TEXT NOT NULL, reason TEXT NOT NULL, created_at TEXT NOT NULL)",
)

# Additive migration for databases created before the fence_epoch split.
_MIGRATION_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("weld_spec_versions", "fence_epoch", "INTEGER NOT NULL DEFAULT 1"),
    ("seam_checkpoints", "fence_epoch", "INTEGER NOT NULL DEFAULT 1"),
    ("spatter_quarantine", "fence_epoch", "INTEGER NOT NULL DEFAULT 1"),
)

# Adjudicated trade-off resolution: retain the original spec number for process
# attribution while advancing a separate monotonic fence epoch to reject stale writes.
ROLLBACK_DECISION_RULE = (
    "retain_target_spec_version_for_attribution;advance_monotonic_fence_epoch_to_reject_stale_writes"
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class WeldStateJournalService:
    """Persists titanium weld specs, seam checkpoints, and spatter quarantine in SQLite WAL."""

    def __init__(self, db_path: str = ":memory:", initial_weights: Sequence[float] | None = None) -> None:
        self._db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, timeout=5.0, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA busy_timeout = 5000")
        if db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA synchronous = NORMAL")
        self._init_schema(initial_weights)

    def _begin_immediate(self) -> None:
        self._conn.execute("BEGIN IMMEDIATE")

    def _safe_rollback(self) -> None:
        if self._conn.in_transaction:
            self._conn.execute("ROLLBACK")

    def _init_schema(self, initial_weights: Sequence[float] | None) -> None:
        default_w = tuple(float(v) for v in initial_weights) if initial_weights is not None else (
            (18.0,) + (0.0,) * (DEFAULT_PARAM_DIM - 1)
        )
        with self._lock:
            self._begin_immediate()
            try:
                for stmt in _DDL_STATEMENTS:
                    self._conn.execute(stmt)
                self._apply_additive_migrations()
                cnt = int(self._conn.execute("SELECT COUNT(*) AS cnt FROM weld_spec_versions").fetchone()["cnt"])
                if cnt == 0:
                    self._conn.execute(
                        "INSERT INTO weld_spec_versions (spec_version, revision, status, step_index, "
                        "weights_json, note, created_at, fence_epoch) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        (1, 0, "ACTIVE", 0, json.dumps(list(default_w)), "initial_spec", _utc_now(), 1),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._safe_rollback()
                raise

    def _apply_additive_migrations(self) -> None:
        """Add fence_epoch columns to pre-epoch databases without touching existing rows."""
        for table, column, decl in _MIGRATION_COLUMNS:
            cols = {row["name"] for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()}
            if column not in cols:
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _row_to_spec(self, row: sqlite3.Row) -> WeldSpecRecord:
        return WeldSpecRecord(
            spec_version=int(row["spec_version"]),
            revision=int(row["revision"]),
            status=str(row["status"]),
            step_index=int(row["step_index"]),
            weights=tuple(float(v) for v in json.loads(row["weights_json"])),
            note=str(row["note"]),
            created_at=str(row["created_at"]),
            fence_epoch=int(row["fence_epoch"]),
        )

    def _row_to_checkpoint(self, row: sqlite3.Row) -> SeamCheckpointRecord:
        return SeamCheckpointRecord(
            batch_key=str(row["batch_key"]),
            spec_version=int(row["spec_version"]),
            revision=int(row["revision"]),
            step_index=int(row["step_index"]),
            status=str(row["status"]),
            payload_digest=str(row["payload_digest"]),
            active_frames=int(row["active_frames"]),
            mean_loss=float(row["mean_loss"]),
            weights_before=tuple(float(v) for v in json.loads(row["weights_before_json"])),
            weights_after=tuple(float(v) for v in json.loads(row["weights_after_json"])),
            shard_totals=ChamberShardTotals.from_dict(json.loads(row["shard_totals_json"])),
            created_at=str(row["created_at"]),
            fence_epoch=int(row["fence_epoch"]),
        )

    def _row_to_rollback_decision(self, row: sqlite3.Row) -> RollbackDecisionRecord:
        return RollbackDecisionRecord(
            decision_id=int(row["decision_id"]),
            from_spec_version=int(row["from_spec_version"]),
            target_spec_version=int(row["target_spec_version"]),
            active_spec_version=int(row["active_spec_version"]),
            from_fence_epoch=int(row["from_fence_epoch"]),
            active_fence_epoch=int(row["active_fence_epoch"]),
            restored_step_index=int(row["restored_step_index"]),
            invalidated_batch_keys=tuple(json.loads(row["invalidated_batch_keys_json"])),
            decision_rule=str(row["decision_rule"]),
            reason=str(row["reason"]),
            created_at=str(row["created_at"]),
        )

    def _active_spec_unlocked(self) -> WeldSpecRecord:
        row = self._conn.execute(
            "SELECT * FROM weld_spec_versions WHERE status = 'ACTIVE' ORDER BY spec_version DESC LIMIT 1"
        ).fetchone()
        if row is None:
            raise RuntimeError("no ACTIVE weld spec version found")
        return self._row_to_spec(row)

    def get_active_spec(self) -> WeldSpecRecord:
        with self._lock:
            return self._active_spec_unlocked()

    def list_specs(self) -> tuple[WeldSpecRecord, ...]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM weld_spec_versions ORDER BY spec_version ASC").fetchall()
            return tuple(self._row_to_spec(r) for r in rows)

    def list_checkpoints(self, spec_version: int | None = None) -> tuple[SeamCheckpointRecord, ...]:
        with self._lock:
            if spec_version is None:
                rows = self._conn.execute("SELECT * FROM seam_checkpoints ORDER BY revision ASC, batch_key ASC").fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM seam_checkpoints WHERE spec_version = ? ORDER BY revision ASC, batch_key ASC",
                    (spec_version,),
                ).fetchall()
            return tuple(self._row_to_checkpoint(r) for r in rows)

    def list_quarantine(self, batch_key: str | None = None) -> tuple[dict[str, object], ...]:
        """Full durable quarantine audit trail across every epoch (history, never rewritten)."""
        with self._lock:
            if batch_key is None:
                rows = self._conn.execute("SELECT * FROM spatter_quarantine ORDER BY id ASC").fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM spatter_quarantine WHERE batch_key = ? ORDER BY id ASC", (batch_key,)
                ).fetchall()
            return tuple(dict(r) for r in rows)

    def list_active_quarantine(self) -> tuple[dict[str, object], ...]:
        """Quarantine alarms of the current ACTIVE spec line (excludes rolled-back/retracted alerts)."""
        with self._lock:
            active = self._active_spec_unlocked()
            rows = self._conn.execute(
                "SELECT q.* FROM spatter_quarantine q "
                "JOIN seam_checkpoints c ON c.batch_key = q.batch_key "
                "WHERE c.spec_version = ? AND c.status = 'COMMITTED' "
                "ORDER BY q.id ASC",
                (active.spec_version,),
            ).fetchall()
            return tuple(dict(r) for r in rows)

    def list_rollback_decisions(self) -> tuple[RollbackDecisionRecord, ...]:
        """Return the archived system adjudications for every rollback/promotion fence change."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM rollback_decisions ORDER BY decision_id ASC").fetchall()
            return tuple(self._row_to_rollback_decision(r) for r in rows)

    def commit_batch_checkpoint(
        self,
        batch_key: str,
        spec_version: int,
        expected_revision: int,
        step_index: int,
        payload_digest: str,
        active_frames: int,
        mean_loss: float,
        weights_before: Sequence[float],
        weights_after: Sequence[float],
        shard_totals: ChamberShardTotals,
        quarantined: Sequence[QuarantineRecord] = (),
        expected_fence_epoch: int | None = None,
    ) -> CommitOutcome:
        """Atomically persist a seam batch checkpoint with idempotency, revision, and epoch fencing."""
        with self._lock:
            self._begin_immediate()
            try:
                existing = self._conn.execute(
                    "SELECT * FROM seam_checkpoints WHERE batch_key = ?", (batch_key,)
                ).fetchone()
                active_spec = self._active_spec_unlocked()
                if existing is not None:
                    ckpt = self._row_to_checkpoint(existing)
                    if ckpt.payload_digest != payload_digest:
                        raise IdempotencyConflictError(f"batch_key {batch_key} digest conflict")
                    self._conn.execute("COMMIT")
                    return CommitOutcome(
                        ckpt, True, active_spec.spec_version, active_spec.revision, active_spec.fence_epoch
                    )

                if active_spec.spec_version != spec_version:
                    raise ConcurrencyConflictError(f"spec_version mismatch: v{spec_version} != v{active_spec.spec_version}")
                if active_spec.revision != expected_revision:
                    raise ConcurrencyConflictError(f"revision mismatch: {expected_revision} != {active_spec.revision}")
                if expected_fence_epoch is not None and expected_fence_epoch != active_spec.fence_epoch:
                    raise FenceEpochConflictError(
                        f"fence_epoch mismatch: e{expected_fence_epoch} != e{active_spec.fence_epoch}"
                    )

                next_rev = active_spec.revision + 1
                epoch = active_spec.fence_epoch
                now = _utc_now()
                self._conn.execute(
                    "INSERT INTO seam_checkpoints (batch_key, spec_version, revision, step_index, status, "
                    "payload_digest, active_frames, mean_loss, weights_before_json, weights_after_json, "
                    "shard_totals_json, retract_reason, created_at, fence_epoch) "
                    "VALUES (?, ?, ?, ?, 'COMMITTED', ?, ?, ?, ?, ?, ?, '', ?, ?)",
                    (
                        batch_key, spec_version, next_rev, step_index, payload_digest, active_frames,
                        mean_loss, json.dumps(list(weights_before)), json.dumps(list(weights_after)),
                        json.dumps(shard_totals.to_dict()), now, epoch,
                    ),
                )
                for q in quarantined:
                    self._conn.execute(
                        "INSERT INTO spatter_quarantine (batch_key, frame_id, chamber_id, spec_version, "
                        "vapor_plume_index, depth_delta_mm, reason, created_at, fence_epoch) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (batch_key, q.frame_id, q.chamber_id, q.spec_version, q.vapor_plume_index,
                         q.depth_delta_mm, q.reason, now, epoch),
                    )
                self._conn.execute(
                    "UPDATE weld_spec_versions SET revision = ?, step_index = ?, weights_json = ? WHERE spec_version = ?",
                    (next_rev, step_index, json.dumps(list(weights_after)), spec_version),
                )
                saved = self._conn.execute("SELECT * FROM seam_checkpoints WHERE batch_key = ?", (batch_key,)).fetchone()
                self._conn.execute("COMMIT")
                return CommitOutcome(self._row_to_checkpoint(saved), False, spec_version, next_rev, epoch)
            except Exception:
                self._safe_rollback()
                raise

    def promote_spec_version(self, expected_active_version: int, note: str = "spec_promotion") -> WeldSpecRecord:
        """Activate the next monotonic spec_version under BEGIN IMMEDIATE and advance the fence epoch."""
        with self._lock:
            self._begin_immediate()
            try:
                active = self._active_spec_unlocked()
                if active.spec_version != expected_active_version:
                    raise ConcurrencyConflictError(f"expected active v{expected_active_version}, got v{active.spec_version}")
                next_spec = int(self._conn.execute("SELECT MAX(spec_version) AS m FROM weld_spec_versions").fetchone()["m"]) + 1
                next_epoch = int(
                    self._conn.execute("SELECT MAX(fence_epoch) AS m FROM weld_spec_versions").fetchone()["m"]
                ) + 1
                self._conn.execute(
                    "UPDATE weld_spec_versions SET status = 'SUPERSEDED' WHERE spec_version = ?", (active.spec_version,)
                )
                self._conn.execute(
                    "INSERT INTO weld_spec_versions (spec_version, revision, status, step_index, weights_json, "
                    "note, created_at, fence_epoch) VALUES (?, 0, 'ACTIVE', ?, ?, ?, ?, ?)",
                    (next_spec, active.step_index, json.dumps(list(active.weights)), note, _utc_now(), next_epoch),
                )
                row = self._conn.execute("SELECT * FROM weld_spec_versions WHERE spec_version = ?", (next_spec,)).fetchone()
                self._conn.execute(
                    "INSERT INTO rollback_decisions (from_spec_version, target_spec_version, active_spec_version, "
                    "from_fence_epoch, active_fence_epoch, restored_step_index, invalidated_batch_keys_json, "
                    "decision_rule, reason, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        active.spec_version, next_spec, next_spec, active.fence_epoch, next_epoch,
                        active.step_index, json.dumps([]), ROLLBACK_DECISION_RULE, f"promotion:{note}", _utc_now(),
                    ),
                )
                self._conn.execute("COMMIT")
                return self._row_to_spec(row)
            except Exception:
                self._safe_rollback()
                raise

    def retract_batch(self, batch_key: str, reason: str = "late_pass_retraction") -> RetractionOutcome:
        """Retract a committed batch and return its exact integer shard delta for undo."""
        with self._lock:
            self._begin_immediate()
            try:
                ckpt_row = self._conn.execute("SELECT * FROM seam_checkpoints WHERE batch_key = ?", (batch_key,)).fetchone()
                if ckpt_row is None:
                    raise KeyError(f"unknown batch_key: {batch_key}")
                ckpt = self._row_to_checkpoint(ckpt_row)
                active = self._active_spec_unlocked()
                if ckpt.status == "RETRACTED":
                    self._conn.execute("COMMIT")
                    return RetractionOutcome(
                        batch_key, True, ckpt.shard_totals, active.weights, active.step_index,
                        active.spec_version, active.revision, active.fence_epoch,
                    )
                if ckpt.status == "ROLLED_BACK":
                    raise ConcurrencyConflictError(
                        f"batch_key {batch_key} was invalidated by rollback and cannot be retracted"
                    )

                self._conn.execute(
                    "UPDATE seam_checkpoints SET status = 'RETRACTED', retract_reason = ? WHERE batch_key = ?",
                    (reason, batch_key),
                )
                restored_step = max(0, ckpt.step_index - 1)
                next_rev = active.revision + 1
                self._conn.execute(
                    "UPDATE weld_spec_versions SET revision = ?, step_index = ?, weights_json = ? WHERE spec_version = ?",
                    (next_rev, restored_step, json.dumps(list(ckpt.weights_before)), active.spec_version),
                )
                self._conn.execute("COMMIT")
                return RetractionOutcome(
                    batch_key, False, ckpt.shard_totals, ckpt.weights_before, restored_step,
                    active.spec_version, next_rev, active.fence_epoch,
                )
            except Exception:
                self._safe_rollback()
                raise

    def _rebuild_totals_unlocked(self, spec_version: int) -> ChamberShardTotals | None:
        """Recompute the exact integer ledger from surviving COMMITTED checkpoints of the spec line."""
        rows = self._conn.execute(
            "SELECT shard_totals_json FROM seam_checkpoints "
            "WHERE spec_version = ? AND status = 'COMMITTED' ORDER BY revision ASC, batch_key ASC",
            (spec_version,),
        ).fetchall()
        shards = [ChamberShardTotals.from_dict(json.loads(r["shard_totals_json"])) for r in rows]
        if not shards:
            return None
        if len(shards) == 1:
            only = shards[0]
            return ChamberShardTotals(
                f"rebuilt-v{spec_version}", only.spec_version, only.dim, only.active_count,
                only.scaled_vector_sum, only.scaled_weight_sum, only.scaled_loss_sum, only.tree_digest, only.fence_epoch,
            )
        return merge_shard_totals(shards, shard_id=f"rebuilt-v{spec_version}")

    def rollback_to_spec(self, target_spec_version: int, reason: str = "weld_spec_rollback") -> RollbackDirective:
        """Roll back to a prior spec version, retaining its number and advancing a monotonic fence epoch."""
        with self._lock:
            self._begin_immediate()
            try:
                active = self._active_spec_unlocked()
                target_row = self._conn.execute(
                    "SELECT * FROM weld_spec_versions WHERE spec_version = ?", (target_spec_version,)
                ).fetchone()
                if target_row is None:
                    raise KeyError(f"target spec_version not found: {target_spec_version}")
                target = self._row_to_spec(target_row)

                inv_rows = self._conn.execute(
                    "SELECT batch_key FROM seam_checkpoints WHERE spec_version > ? AND status = 'COMMITTED' ORDER BY batch_key ASC",
                    (target_spec_version,),
                ).fetchall()
                inv_keys = tuple(str(r["batch_key"]) for r in inv_rows)

                # Invalidate every checkpoint not belonging to the retained stable process line.
                self._conn.execute(
                    "UPDATE seam_checkpoints SET status = 'ROLLED_BACK', retract_reason = ? "
                    "WHERE spec_version > ? AND status = 'COMMITTED'",
                    (reason, target_spec_version),
                )
                # All non-target spec rows become historical ROLLED_BACK rows (target itself is reactivated).
                self._conn.execute(
                    "UPDATE weld_spec_versions SET status = 'ROLLED_BACK' "
                    "WHERE spec_version <> ?",
                    (target_spec_version,),
                )
                next_epoch = int(
                    self._conn.execute("SELECT MAX(fence_epoch) AS m FROM weld_spec_versions").fetchone()["m"]
                ) + 1
                # Reactivate the target under its ORIGINAL spec number (attribution retained),
                # but on a fresh monotonic fence epoch (stale writes rejected).
                self._conn.execute(
                    "UPDATE weld_spec_versions SET status = 'ACTIVE', revision = 0, fence_epoch = ?, note = ? "
                    "WHERE spec_version = ?",
                    (next_epoch, f"reactivated_v{target_spec_version}:{reason}", target_spec_version),
                )
                restored_totals = self._rebuild_totals_unlocked(target_spec_version)
                surviving_rows = self._conn.execute(
                    "SELECT batch_key FROM seam_checkpoints "
                    "WHERE spec_version = ? AND status = 'COMMITTED' ORDER BY revision ASC, batch_key ASC",
                    (target_spec_version,),
                ).fetchall()
                surviving_keys = tuple(str(r["batch_key"]) for r in surviving_rows)
                now = _utc_now()
                self._conn.execute(
                    "INSERT INTO rollback_decisions (from_spec_version, target_spec_version, active_spec_version, "
                    "from_fence_epoch, active_fence_epoch, restored_step_index, invalidated_batch_keys_json, "
                    "decision_rule, reason, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        active.spec_version, target_spec_version, target_spec_version, active.fence_epoch,
                        next_epoch, target.step_index, json.dumps(list(inv_keys)),
                        ROLLBACK_DECISION_RULE, reason, now,
                    ),
                )
                self._conn.execute("COMMIT")
                return RollbackDirective(
                    from_spec_version=active.spec_version,
                    target_spec_version=target_spec_version,
                    active_spec_version=target_spec_version,
                    active_revision=0,
                    restored_weights=target.weights,
                    restored_step_index=target.step_index,
                    restored_totals=restored_totals,
                    invalidated_batch_keys=inv_keys,
                    reason=reason,
                    active_fence_epoch=next_epoch,
                    from_fence_epoch=active.fence_epoch,
                    surviving_batch_keys=surviving_keys,
                    decision_rule=ROLLBACK_DECISION_RULE,
                )
            except Exception:
                self._safe_rollback()
                raise
