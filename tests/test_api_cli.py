"""Tests for HTTP API router, lightweight localhost server smoke test, and CLI."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
import threading
import unittest
from urllib.request import Request, urlopen

from ebw_titanium_weld.bead_parity_bench.service import generate_synthetic_weld_frames
from ebw_titanium_weld.cli import main as cli_main
from ebw_titanium_weld.http_api import WeldApiRouter, create_http_server
from ebw_titanium_weld.pipeline import WeldAlignmentPipeline


class TestApiAndCli(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = WeldAlignmentPipeline(db_path=":memory:")
        self.router = WeldApiRouter(self.pipeline)
        self.sample_frames = [
            f.to_dict() for f in generate_synthetic_weld_frames(count=8, spec_version=1, seed=33)
        ]

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_router_healthz_routes_and_specs(self) -> None:
        code_h, health = self.router.dispatch("GET", "/healthz")
        self.assertEqual(code_h, 200)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["active_spec_version"], 1)

        code_r, routes = self.router.dispatch("GET", "/routes")
        self.assertEqual(code_r, 200)
        paths = {r["path"] for r in routes["routes"]}
        self.assertIn("/api/v1/welds/commit", paths)
        self.assertIn("/api/v1/welds/rollback", paths)
        self.assertIn("/api/v1/welds/retract", paths)

        code_s, specs = self.router.dispatch("GET", "/api/v1/welds/specs")
        self.assertEqual(code_s, 200)
        self.assertEqual(specs["active_spec"]["spec_version"], 1)

    def test_router_commit_idempotent_and_retract(self) -> None:
        payload = {
            "batch_key": "API-PASS-01",
            "micro_batch_size": 4,
            "frames": self.sample_frames,
        }
        code1, res1 = self.router.dispatch("POST", "/api/v1/welds/commit", payload)
        self.assertEqual(code1, 201)
        self.assertEqual(res1["status"], "committed")

        code2, res2 = self.router.dispatch("POST", "/api/v1/welds/commit", payload)
        self.assertEqual(code2, 200)
        self.assertTrue(res2["was_duplicate"])

        code3, ret = self.router.dispatch(
            "POST",
            "/api/v1/welds/retract",
            {"batch_key": "API-PASS-01", "reason": "late_probe_error"},
        )
        self.assertEqual(code3, 200)
        self.assertEqual(ret["accumulator_weight_sum"], 0)
        self.assertEqual(ret["accumulator_scaled_sum"], [0, 0, 0, 0, 0])

    def test_router_rollback_retains_spec_and_fences_stale_writes(self) -> None:
        self.router.dispatch(
            "POST",
            "/api/v1/welds/commit",
            {"batch_key": "V1-B1", "frames": self.sample_frames},
        )
        self.pipeline.promote_spec(note="trial_v2")
        v2_frames = [
            f.to_dict() for f in generate_synthetic_weld_frames(count=6, spec_version=2, seed=44)
        ]
        code_v2, _ = self.router.dispatch(
            "POST",
            "/api/v1/welds/commit",
            {"batch_key": "V2-B1", "frames": v2_frames},
        )
        self.assertEqual(code_v2, 201)

        code_rb, rb = self.router.dispatch(
            "POST",
            "/api/v1/welds/rollback",
            {"target_spec_version": 1, "reason": "thermal_drift"},
        )
        self.assertEqual(code_rb, 200)
        # Attribution retained: active spec is still v1, but the fence epoch advanced.
        self.assertEqual(rb["directive"]["active_spec_version"], 1)
        self.assertEqual(rb["directive"]["active_fence_epoch"], 3)
        self.assertEqual(rb["gate_spec_version"], 1)
        self.assertEqual(rb["reducer_spec_version"], 1)
        self.assertEqual(rb["active_fence_epoch"], 3)

        # Genuinely different spec versions are still rejected by the gate.
        code_stale, err = self.router.dispatch(
            "POST",
            "/api/v1/welds/commit",
            {"batch_key": "LATE-V2", "frames": v2_frames},
        )
        self.assertEqual(code_stale, 409)
        self.assertEqual(err["error"], "StaleSpecVersionError")

    def test_rollback_keeps_ledger_weights_and_alarms_consistent(self) -> None:
        # Two stable-process batches with a quarantined frame in the first.
        spatter_frames = [
            f.to_dict() for f in generate_synthetic_weld_frames(count=10, spec_version=1, seed=55)
        ]
        spatter_frames[0]["vapor_plume_index"] = 9.9
        code_a, _ = self.router.dispatch(
            "POST", "/api/v1/welds/commit", {"batch_key": "STAB-A", "frames": spatter_frames}
        )
        self.assertEqual(code_a, 201)
        more_frames = [
            f.to_dict() for f in generate_synthetic_weld_frames(count=8, spec_version=1, seed=66)
        ]
        self.router.dispatch(
            "POST", "/api/v1/welds/commit", {"batch_key": "STAB-B", "frames": more_frames}
        )
        before = self.router.dispatch("GET", "/api/v1/welds/specs")[1]
        stable_weight_sum = before["accumulator"]["scaled_weight_sum"]
        stable_count = before["accumulator"]["active_count"]
        stable_weights = before["active_spec"]["weights"]
        self.assertGreater(stable_count, 0)
        self.assertGreater(stable_weight_sum, 0)

        # Drift on a trial version, then roll back to the stable process.
        self.pipeline.promote_spec(note="drift_trial")
        drift_frames = [
            f.to_dict() for f in generate_synthetic_weld_frames(count=6, spec_version=2, seed=77)
        ]
        drift_frames[0]["vapor_plume_index"] = 8.8
        self.router.dispatch(
            "POST", "/api/v1/welds/commit", {"batch_key": "DRIFT-1", "frames": drift_frames}
        )
        code_rb, rb = self.router.dispatch(
            "POST", "/api/v1/welds/rollback", {"target_spec_version": 1, "reason": "recover"}
        )
        self.assertEqual(code_rb, 200)

        after = self.router.dispatch("GET", "/api/v1/welds/specs")[1]
        # Ledger rebuilt (not empty) and equal to the pre-drift stable totals.
        self.assertEqual(after["accumulator"]["scaled_weight_sum"], stable_weight_sum)
        self.assertEqual(after["accumulator"]["active_count"], stable_count)
        # Non-zero model weights survived.
        self.assertEqual(after["active_spec"]["weights"], stable_weights)
        self.assertNotEqual(stable_weights, [0.0, 0.0, 0.0, 0.0, 0.0])
        # Drift alarms are excluded from the current view; stable alarm remains.
        self.assertEqual(after["quarantine_count"], 1)
        self.assertEqual(after["quarantine"][0]["frame_id"], spatter_frames[0]["frame_id"])
        self.assertEqual(after["gate_chamber_quarantine_counts"], {spatter_frames[0]["chamber_id"]: 1})
        # Full audit history still contains both epochs' alarms.
        self.assertEqual(after["quarantine_history_count"], 2)
        self.assertEqual(rb["directive"]["surviving_batch_keys"], ["STAB-A", "STAB-B"])
        self.assertEqual(rb["directive"]["invalidated_batch_keys"], ["DRIFT-1"])

    def test_restart_recomputes_identical_state_from_durable_journal(self) -> None:
        import tempfile
        from pathlib import Path

        frames = [f.to_dict() for f in generate_synthetic_weld_frames(count=10, spec_version=1, seed=88)]
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = str(Path(tmpdir) / "restart.sqlite3")
            p1 = WeldAlignmentPipeline(db_path=db_file)
            r1 = WeldApiRouter(p1)
            r1.dispatch("POST", "/api/v1/welds/commit", {"batch_key": "P1-A", "frames": frames})
            p1.promote_spec(note="trial")
            v2 = [f.to_dict() for f in generate_synthetic_weld_frames(count=6, spec_version=2, seed=91)]
            r1.dispatch("POST", "/api/v1/welds/commit", {"batch_key": "P1-V2", "frames": v2})
            r1.dispatch("POST", "/api/v1/welds/rollback", {"target_spec_version": 1, "reason": "recover"})
            expected = r1.dispatch("GET", "/api/v1/welds/specs")[1]
            p1.close()

            p2 = WeldAlignmentPipeline(db_path=db_file)
            try:
                r2 = WeldApiRouter(p2)
                restarted = r2.dispatch("GET", "/api/v1/welds/specs")[1]
                self.assertEqual(
                    restarted["accumulator"]["scaled_vector_sum"],
                    expected["accumulator"]["scaled_vector_sum"],
                )
                self.assertEqual(
                    restarted["accumulator"]["scaled_weight_sum"],
                    expected["accumulator"]["scaled_weight_sum"],
                )
                self.assertEqual(
                    restarted["accumulator"]["active_count"], expected["accumulator"]["active_count"]
                )
                self.assertEqual(restarted["accumulator"]["state_digest"], expected["accumulator"]["state_digest"])
                self.assertEqual(restarted["active_spec"]["weights"], expected["active_spec"]["weights"])
                self.assertEqual(restarted["active_spec"]["fence_epoch"], expected["active_spec"]["fence_epoch"])
                self.assertEqual(restarted["quarantine_count"], expected["quarantine_count"])
                self.assertEqual(
                    restarted["gate_chamber_quarantine_counts"],
                    expected["gate_chamber_quarantine_counts"],
                )
            finally:
                p2.close()

    def test_lagging_same_spec_micro_batch_is_rejected_by_epoch(self) -> None:
        self.router.dispatch(
            "POST", "/api/v1/welds/commit",
            {"batch_key": "EP-A", "frames": self.sample_frames},
        )
        self.pipeline.promote_spec(note="trial")
        self.router.dispatch(
            "POST", "/api/v1/welds/rollback", {"target_spec_version": 1, "reason": "recover"}
        )
        overview = self.router.dispatch("GET", "/api/v1/welds/specs")[1]
        active_epoch = overview["active_spec"]["fence_epoch"]
        # Same spec_version=1 frames, but the producer still carries the pre-rollback epoch.
        code, err = self.router.dispatch(
            "POST", "/api/v1/welds/commit",
            {
                "batch_key": "EP-LAG",
                "expected_fence_epoch": active_epoch - 2,
                "frames": self.sample_frames,
            },
        )
        self.assertEqual(code, 409)
        self.assertEqual(err["error"], "FenceEpochConflictError")

    def test_router_validation_and_not_found_errors(self) -> None:
        code_bad, _ = self.router.dispatch("POST", "/api/v1/welds/commit", {"batch_key": ""})
        self.assertEqual(code_bad, 400)
        code_nf, _ = self.router.dispatch("GET", "/api/v1/unknown")
        self.assertEqual(code_nf, 404)

    def test_ephemeral_port_http_server_smoke(self) -> None:
        server = create_http_server("127.0.0.1", 0, self.pipeline)
        port = server.server_address[1]
        thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.02},
            daemon=True,
        )
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["status"], "ok")

            req = Request(
                f"http://127.0.0.1:{port}/api/v1/welds/commit",
                data=json.dumps({"batch_key": "HTTP-SMOKE-1", "frames": self.sample_frames}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(req, timeout=3) as resp:
                self.assertEqual(resp.status, 201)
                committed = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(committed["batch_key"], "HTTP-SMOKE-1")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_cli_demo_and_fault_replay_json_output(self) -> None:
        buf_demo = io.StringIO()
        with redirect_stdout(buf_demo):
            rc_demo = cli_main(["demo"])
        self.assertEqual(rc_demo, 0)
        demo_data = json.loads(buf_demo.getvalue())
        self.assertEqual(demo_data["command"], "demo")
        self.assertGreaterEqual(demo_data["commits_processed"], 1)

        buf_fr = io.StringIO()
        with redirect_stdout(buf_fr):
            rc_fr = cli_main(["fault-replay"])
        self.assertEqual(rc_fr, 0)
        fr_data = json.loads(buf_fr.getvalue())
        self.assertTrue(fr_data["all_checks_passed"])

    def test_cli_bench_subcommand_json_output(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "80", "--batches", "4"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["command"], "bench")
        self.assertEqual(data["items"], 80)
        self.assertIn("throughput_items_per_sec", data)
        self.assertIn("p95_ms", data)
        self.assertIn("peak_memory_kb", data)


if __name__ == "__main__":
    unittest.main()
