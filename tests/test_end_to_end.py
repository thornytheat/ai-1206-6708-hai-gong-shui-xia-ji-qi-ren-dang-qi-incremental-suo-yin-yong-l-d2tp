"""End-to-end tests covering CLI, HTTP server, sample data, persistence fallback, and cross-module state."""

from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from subsea_rov_index.cli import main as cli_main, run_degraded_scenario, run_demo_scenario
from subsea_rov_index.core import ReadonlyStorageError, RovWalStore
from subsea_rov_index.server import SubseaRovEngine, create_server, dispatch_request


class TestEndToEndSubseaRov(unittest.TestCase):
    def _sample_dir(self) -> Path:
        return Path(__file__).resolve().parents[1] / "sample_data"

    def test_cli_demo_and_degraded_scenarios_succeed_end_to_end(self) -> None:
        demo_out = run_demo_scenario()
        self.assertEqual(demo_out["scenario"], "demo")
        self.assertEqual(demo_out["rollback_to_epoch_1"]["active_epoch"], 1)
        after_hulls = [
            item["canonical_hull_id"] for item in demo_out["seek_after_rollback"]["ranked"]["items"]
        ]
        # HMS-02 morning slot was aborted by swell and must not resurrect after rollback
        after_slots = [item["slot_id"] for item in demo_out["seek_after_rollback"]["ranked"]["items"]]
        self.assertNotIn("SLOT-HMS02-AM", after_slots)
        self.assertIn("ROV-KP-04", after_hulls)

        deg_out = run_degraded_scenario()
        self.assertEqual(deg_out["scenario"], "degraded")
        self.assertLess(deg_out["batch_invariance_max_diff"], 1e-9)
        self.assertEqual(deg_out["invalid_interval_error"]["error_code"], "ERR_INVALID_INTERVAL")
        self.assertEqual(deg_out["resurrection_blocked_ingest"]["tombstone_blocked_count"], 1)
        self.assertEqual(deg_out["empty_pool_seek"]["status"], "EMPTY_CANDIDATE_POOL")
        self.assertEqual(deg_out["stale_version_error"]["error_code"], "ERR_STALE_EPOCH_VERSION")

    def test_cli_subcommands_ingest_cancel_switch_rollback_seek(self) -> None:
        samples = self._sample_dir()
        schedule = json.loads((samples / "rov_dive_schedule.json").read_text(encoding="utf-8"))
        swell = json.loads((samples / "swell_abort_events.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "cli_e2e.sqlite3"
            delta_file = Path(tmp_dir) / "deltas.json"
            swell_file = Path(tmp_dir) / "swell.json"
            delta_file.write_text(
                json.dumps(
                    {
                        "alias_groups": schedule["alias_groups"],
                        "deltas": schedule["deltas"],
                        "parent_epoch": 0,
                        "label": "cli-epoch-1",
                    }
                ),
                encoding="utf-8",
            )
            swell_file.write_text(json.dumps({"events": swell["swell_events"]}), encoding="utf-8")

            with contextlib.redirect_stdout(io.StringIO()) as buf_ing:
                self.assertEqual(
                    cli_main(["ingest", "--db", str(db_path), "--input", str(delta_file), "--epoch", "1"]),
                    0,
                )
            self.assertEqual(json.loads(buf_ing.getvalue())["ingest"]["accepted_count"], 5)

            with contextlib.redirect_stdout(io.StringIO()) as buf_sw:
                self.assertEqual(
                    cli_main(["switch", "--db", str(db_path), "--epoch", "1", "--expected-version", "1"]),
                    0,
                )
            self.assertEqual(json.loads(buf_sw.getvalue())["active_epoch"], 1)

            with contextlib.redirect_stdout(io.StringIO()) as buf_can:
                self.assertEqual(
                    cli_main(["cancel", "--db", str(db_path), "--input", str(swell_file)]),
                    0,
                )
            self.assertEqual(json.loads(buf_can.getvalue())["cancellation"]["revoked_count"], 2)

            with contextlib.redirect_stdout(io.StringIO()) as buf_seek:
                self.assertEqual(
                    cli_main(
                        [
                            "seek",
                            "--db",
                            str(db_path),
                            "--min-depth",
                            "1800",
                            "--deck-bay",
                            "C-STBD-MOONPOOL",
                            "--start-utc",
                            "2026-06-08T02:00:00Z",
                            "--end-utc",
                            "2026-06-08T06:00:00Z",
                        ]
                    ),
                    0,
                )
            self.assertEqual(json.loads(buf_seek.getvalue())["ranked"]["status"], "OK")

            with contextlib.redirect_stdout(io.StringIO()) as buf_rb:
                self.assertEqual(
                    cli_main(["rollback", "--db", str(db_path), "--target-epoch", "0", "--expected-version", "2"]),
                    0,
                )
            self.assertEqual(json.loads(buf_rb.getvalue())["active_epoch"], 0)

    def test_http_dispatch_all_routes_and_error_handling(self) -> None:
        samples = self._sample_dir()
        schedule = json.loads((samples / "rov_dive_schedule.json").read_text(encoding="utf-8"))
        swell = json.loads((samples / "swell_abort_events.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp_dir:
            engine = SubseaRovEngine(db_path=Path(tmp_dir) / "http_dispatch.sqlite3")
            try:
                code, body = dispatch_request(engine, "GET", "/healthz")
                self.assertEqual(code, 200)
                self.assertEqual(body["status"], "ok")

                code, routes = dispatch_request(engine, "GET", "/routes")
                self.assertEqual(code, 200)
                self.assertEqual(len(routes["routes"]), 15)

                code, _ = dispatch_request(
                    engine,
                    "POST",
                    "/api/rov/delta",
                    json.dumps(
                        {
                            "epoch_seq": 1,
                            "parent_epoch": 0,
                            "alias_groups": schedule["alias_groups"],
                            "deltas": schedule["deltas"],
                            "auto_switch": True,
                        }
                    ).encode("utf-8"),
                )
                self.assertEqual(code, 200)

                code, _ = dispatch_request(
                    engine,
                    "POST",
                    "/api/rov/cancel",
                    json.dumps({"events": swell["swell_events"]}).encode("utf-8"),
                )
                self.assertEqual(code, 200)

                code, seek_res = dispatch_request(
                    engine,
                    "POST",
                    "/api/rov/seek",
                    json.dumps(schedule["default_query"]).encode("utf-8"),
                )
                self.assertEqual(code, 200)
                self.assertEqual(seek_res["ranked"]["status"], "OK")

                code, disp_res = dispatch_request(engine, "GET", "/api/rov/dispatch?epoch=1")
                self.assertEqual(code, 200)
                self.assertGreaterEqual(len(disp_res["active_vouchers"]), 1)

                # Malformed JSON -> HTTP 400
                code, err = dispatch_request(engine, "POST", "/api/rov/seek", b"{not-json")
                self.assertEqual(code, 400)
                self.assertEqual(err["error_code"], "ERR_INVALID_PAYLOAD")

                # Stale expected_version -> HTTP 400
                code, err = dispatch_request(
                    engine,
                    "POST",
                    "/api/rov/snap/rollback",
                    json.dumps({"target_epoch": 0, "expected_version": 1}).encode("utf-8"),
                )
                self.assertEqual(code, 400)
                self.assertEqual(err["error_code"], "ERR_STALE_EPOCH_VERSION")

                # Unknown path -> HTTP 404
                code, err = dispatch_request(engine, "GET", "/api/rov/unknown")
                self.assertEqual(code, 404)
            finally:
                engine.close()

    def test_live_threading_http_server_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            httpd, engine = create_server(host="127.0.0.1", port=0, db_path=Path(tmp_dir) / "live.sqlite3")
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    health = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(health["service"], "subsea_rov_index")

                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/rov/snap/switch",
                    data=json.dumps({"epoch_seq": 99, "expected_version": 1}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=3)
                self.assertEqual(ctx.exception.code, 400)
                err_body = json.loads(ctx.exception.read().decode("utf-8"))
                self.assertEqual(err_body["error_code"], "ERR_SNAPSHOT_NOT_FOUND")
            finally:
                httpd.shutdown()
                httpd.server_close()
                engine.close()

    def test_readonly_persistence_fallback_via_regular_file_parent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            blocker_file = Path(tmp_dir) / "not_a_directory"
            blocker_file.write_text("blocker", encoding="utf-8")
            unwritable_db = blocker_file / "nested.sqlite3"

            store = RovWalStore(db_path=unwritable_db, allow_readonly_fallback=True)
            try:
                state = store.active_state()
                self.assertTrue(state.readonly_fallback)
                self.assertNotEqual(state.fallback_reason, "")
                with self.assertRaises(ReadonlyStorageError):
                    store.switch_epoch_optimistic(target_epoch=0, expected_version=1)
            finally:
                store.close()

    def test_sqlite_wal_persistence_across_reopen(self) -> None:
        samples = self._sample_dir()
        schedule = json.loads((samples / "rov_dive_schedule.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "persist.sqlite3"
            eng1 = SubseaRovEngine(db_path=db_path)
            eng1.ingest_delta_payload(
                {
                    "epoch_seq": 1,
                    "parent_epoch": 0,
                    "alias_groups": schedule["alias_groups"],
                    "deltas": schedule["deltas"],
                    "auto_switch": True,
                }
            )
            eng1.cancel_swell_payload(
                {
                    "events": [
                        {
                            "hull_name": "海马号-B",
                            "slot_id": "SLOT-HMS02-AM",
                            "deck_bay": "A-STERN-LARS",
                            "hs_meters": 4.0,
                            "tp_seconds": 10.0,
                            "cancel_seq": 77,
                            "revoked_at_utc": "2026-06-08T01:00:00Z",
                        }
                    ]
                }
            )
            eng1.close()

            eng2 = SubseaRovEngine(db_path=db_path)
            try:
                self.assertEqual(eng2.store.active_state().active_epoch, 1)
                self.assertTrue(eng2.swell.is_revoked("ROV-HMS-02", "SLOT-HMS02-AM"))
                res = eng2.seek_and_rank_payload(schedule["default_query"])
                returned_slots = [c["slot_id"] for c in res["ranked"]["items"]]
                self.assertNotIn("SLOT-HMS02-AM", returned_slots)
            finally:
                eng2.close()


if __name__ == "__main__":
    unittest.main()
