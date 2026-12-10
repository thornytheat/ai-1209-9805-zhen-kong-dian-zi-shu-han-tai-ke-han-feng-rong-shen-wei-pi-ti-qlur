"""Tests for weld_state_journal SQLite WAL, locking, idempotency, retraction, and rollback."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from ebw_titanium_weld.chamber_reducer.contracts import ChamberShardTotals
from ebw_titanium_weld.spatter_drift_gate.contracts import QuarantineRecord
from ebw_titanium_weld.weld_state_journal.contracts import (
    ConcurrencyConflictError,
    FenceEpochConflictError,
    IdempotencyConflictError,
)
from ebw_titanium_weld.weld_state_journal.service import WeldStateJournalService


def _shard(shard_id: str, spec_version: int = 1, vec: tuple[int, ...] = (100, 200, 300, 400, 500)) -> ChamberShardTotals:
    return ChamberShardTotals(shard_id, spec_version, 5, 4, vec, 4 * 10**12, 5 * 10**11, f"digest-{shard_id}")


class TestWeldStateJournal(unittest.TestCase):
    def setUp(self) -> None:
        self.journal = WeldStateJournalService(db_path=":memory:")
        self.w0 = (18.0, 0.0, 0.0, 0.0, 0.0)
        self.w1 = (18.2, 0.05, -0.02, 0.01, -0.03)

    def tearDown(self) -> None:
        self.journal.close()

    def test_wal_file_database_persists_specs_and_quarantine(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = str(Path(tmpdir) / "weld_journal.sqlite3")
            j1 = WeldStateJournalService(db_path=db_file)
            q = QuarantineRecord("F-SPAT", "CH-VAC-02", 1, 4.9, 3.8, "severe_vapor_plume_spatter")
            j1.commit_batch_checkpoint(
                "B-FILE-01", 1, 0, 1, "dig-01", 4, 0.12, self.w0, self.w1, _shard("B-FILE-01"), (q,)
            )
            j1.close()

            j2 = WeldStateJournalService(db_path=db_file)
            try:
                active = j2.get_active_spec()
                self.assertEqual((active.revision, active.step_index), (1, 1))
                self.assertEqual(len(j2.list_checkpoints()), 1)
                self.assertEqual(len(j2.list_quarantine("B-FILE-01")), 1)
            finally:
                j2.close()

    def test_idempotent_batch_key_replay_does_not_double_commit(self) -> None:
        first = self.journal.commit_batch_checkpoint(
            "B-IDEMP-01", 1, 0, 1, "same-digest", 4, 0.2, self.w0, self.w1, _shard("B-IDEMP-01")
        )
        replay = self.journal.commit_batch_checkpoint(
            "B-IDEMP-01", 1, 0, 1, "same-digest", 4, 0.2, self.w0, self.w1, _shard("B-IDEMP-01")
        )
        self.assertFalse(first.was_duplicate)
        self.assertTrue(replay.was_duplicate)
        self.assertEqual(self.journal.get_active_spec().revision, 1)

    def test_idempotent_batch_key_different_digest_raises_conflict(self) -> None:
        self.journal.commit_batch_checkpoint(
            "B-CONFLICT", 1, 0, 1, "digest-a", 4, 0.1, self.w0, self.w1, _shard("B-CONFLICT")
        )
        with self.assertRaises(IdempotencyConflictError):
            self.journal.commit_batch_checkpoint(
                "B-CONFLICT", 1, 1, 2, "digest-b", 4, 0.1, self.w1, self.w0, _shard("B-CONFLICT")
            )

    def test_optimistic_concurrency_rejects_stale_revision(self) -> None:
        self.journal.commit_batch_checkpoint(
            "B-REV-1", 1, 0, 1, "d1", 4, 0.1, self.w0, self.w1, _shard("B-REV-1")
        )
        with self.assertRaises(ConcurrencyConflictError):
            self.journal.commit_batch_checkpoint(
                "B-REV-2", 1, 0, 2, "d2", 4, 0.1, self.w1, self.w0, _shard("B-REV-2")
            )

    def test_late_pass_retraction_returns_exact_shard_and_is_idempotent(self) -> None:
        shard = _shard("B-RET-1", vec=(999, -888, 777, -666, 555))
        self.journal.commit_batch_checkpoint(
            "B-RET-1", 1, 0, 1, "d-ret", 4, 0.3, self.w0, self.w1, shard
        )
        out = self.journal.retract_batch("B-RET-1", reason="late_sensor_drift")
        self.assertFalse(out.already_retracted)
        self.assertEqual(out.retracted_shard.scaled_vector_sum, shard.scaled_vector_sum)
        self.assertEqual(out.restored_weights, self.w0)
        self.assertEqual(self.journal.get_active_spec().weights, self.w0)
        self.assertTrue(self.journal.retract_batch("B-RET-1", reason="repeat").already_retracted)

    def test_promote_and_rollback_retains_spec_number_but_advances_fence_epoch(self) -> None:
        self.journal.commit_batch_checkpoint(
            "B-V1", 1, 0, 1, "d-v1", 4, 0.1, self.w0, self.w1, _shard("B-V1", spec_version=1)
        )
        v2 = self.journal.promote_spec_version(expected_active_version=1, note="v2_cap_pass")
        self.assertEqual(v2.spec_version, 2)
        self.assertEqual(v2.fence_epoch, 2)
        self.journal.commit_batch_checkpoint(
            "B-V2", 2, 0, 2, "d-v2", 4, 0.9, self.w1, (19.5, 0.4, 0.1, 0.1, 0.1), _shard("B-V2", spec_version=2)
        )

        directive = self.journal.rollback_to_spec(target_spec_version=1, reason="drift_detected")
        # Adjudication: retain the original spec number (attribution) while bumping the fence epoch.
        self.assertEqual((directive.from_spec_version, directive.target_spec_version), (2, 1))
        self.assertEqual(directive.active_spec_version, 1)
        self.assertEqual((directive.from_fence_epoch, directive.active_fence_epoch), (2, 3))
        self.assertEqual(self.journal.get_active_spec().spec_version, 1)
        self.assertEqual(self.journal.get_active_spec().fence_epoch, 3)
        self.assertEqual(directive.invalidated_batch_keys, ("B-V2",))
        self.assertEqual(directive.surviving_batch_keys, ("B-V1",))
        # The ledger is rebuilt from the surviving stable-process checkpoint (no empty ledger).
        self.assertIsNotNone(directive.restored_totals)
        self.assertEqual(directive.restored_totals.scaled_vector_sum, (100, 200, 300, 400, 500))
        self.assertEqual(directive.restored_totals.active_count, 4)
        # The adjudication is archived.
        decisions = self.journal.list_rollback_decisions()
        self.assertEqual(len(decisions), 2)  # one promotion record + one rollback record
        self.assertEqual(decisions[-1].active_spec_version, 1)
        self.assertEqual(decisions[-1].active_fence_epoch, 3)
        self.assertIn("retain_target_spec_version", decisions[-1].decision_rule)

    def test_stale_fence_epoch_commit_is_rejected_even_with_same_spec_number(self) -> None:
        self.journal.commit_batch_checkpoint(
            "B-E1", 1, 0, 1, "d-e1", 4, 0.1, self.w0, self.w1, _shard("B-E1")
        )
        self.journal.promote_spec_version(expected_active_version=1, note="v2_trial")
        self.journal.rollback_to_spec(target_spec_version=1, reason="back_to_stable")
        active = self.journal.get_active_spec()
        self.assertEqual(active.spec_version, 1)
        self.assertEqual(active.fence_epoch, 3)
        # A lagging micro-batch carrying the old epoch but the same spec number must be fenced.
        with self.assertRaises(FenceEpochConflictError):
            self.journal.commit_batch_checkpoint(
                "B-LAG", 1, 0, 1, "d-lag", 4, 0.1, self.w0, self.w1,
                _shard("B-LAG"), expected_fence_epoch=1,
            )

    def test_quarantine_is_filtered_to_active_epoch_after_rollback(self) -> None:
        q1 = QuarantineRecord("F-V1", "CH-VAC-01", 1, 4.9, 3.8, "severe_vapor_plume_spatter")
        self.journal.commit_batch_checkpoint(
            "B-Q1", 1, 0, 1, "d-q1", 4, 0.1, self.w0, self.w1, _shard("B-Q1"), (q1,)
        )
        self.journal.promote_spec_version(expected_active_version=1, note="v2_trial")
        q2 = QuarantineRecord("F-V2", "CH-VAC-02", 2, 4.2, 3.1, "severe_vapor_plume_spatter")
        self.journal.commit_batch_checkpoint(
            "B-Q2", 2, 0, 2, "d-q2", 4, 0.1, self.w1, self.w0, _shard("B-Q2", spec_version=2), (q2,)
        )
        self.assertEqual(len(self.journal.list_quarantine()), 2)
        self.journal.rollback_to_spec(target_spec_version=1, reason="alarm_purge")
        # Full history is retained for audit, but the current alarm view only sees the stable line.
        self.assertEqual(len(self.journal.list_quarantine()), 2)
        active_rows = self.journal.list_active_quarantine()
        self.assertEqual({r["frame_id"] for r in active_rows}, {"F-V1"})
        self.assertTrue(all(r["spec_version"] == 1 for r in active_rows))
        self.assertNotIn("F-V2", {r["frame_id"] for r in active_rows})

    def test_rolled_back_checkpoint_cannot_be_retracted(self) -> None:
        self.journal.promote_spec_version(expected_active_version=1, note="v2_trial")
        self.journal.commit_batch_checkpoint(
            "B-RB", 2, 0, 1, "d-rb", 4, 0.1, self.w0, self.w1, _shard("B-RB", spec_version=2)
        )
        self.journal.rollback_to_spec(target_spec_version=1, reason="purge")
        with self.assertRaises(ConcurrencyConflictError):
            self.journal.retract_batch("B-RB")

    def test_additive_migration_adds_fence_epoch_to_legacy_database(self) -> None:
        import sqlite3
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = str(Path(tmpdir) / "legacy.sqlite3")
            conn = sqlite3.connect(db_file)
            conn.execute(
                "CREATE TABLE weld_spec_versions (spec_version INTEGER PRIMARY KEY, revision INTEGER NOT NULL, "
                "status TEXT NOT NULL, step_index INTEGER NOT NULL, weights_json TEXT NOT NULL, note TEXT NOT NULL, "
                "created_at TEXT NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE seam_checkpoints (batch_key TEXT PRIMARY KEY, spec_version INTEGER NOT NULL, "
                "revision INTEGER NOT NULL, step_index INTEGER NOT NULL, status TEXT NOT NULL, payload_digest TEXT NOT NULL, "
                "active_frames INTEGER NOT NULL, mean_loss REAL NOT NULL, weights_before_json TEXT NOT NULL, "
                "weights_after_json TEXT NOT NULL, shard_totals_json TEXT NOT NULL, retract_reason TEXT NOT NULL DEFAULT '', "
                "created_at TEXT NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE spatter_quarantine (id INTEGER PRIMARY KEY AUTOINCREMENT, batch_key TEXT NOT NULL, "
                "frame_id TEXT NOT NULL, chamber_id TEXT NOT NULL, spec_version INTEGER NOT NULL, "
                "vapor_plume_index REAL NOT NULL, depth_delta_mm REAL NOT NULL, reason TEXT NOT NULL, created_at TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT INTO weld_spec_versions VALUES (1, 0, 'ACTIVE', 0, '[]', 'legacy', '2026-01-01T00:00:00Z')"
            )
            conn.commit()
            conn.close()

            migrated = WeldStateJournalService(db_path=db_file)
            try:
                active = migrated.get_active_spec()
                self.assertEqual(active.fence_epoch, 1)
            finally:
                migrated.close()

    def test_unknown_retract_and_rollback_target_raise_key_error(self) -> None:
        with self.assertRaises(KeyError):
            self.journal.retract_batch("NO-SUCH-BATCH")
        with self.assertRaises(KeyError):
            self.journal.rollback_to_spec(target_spec_version=99)


if __name__ == "__main__":
    unittest.main()
