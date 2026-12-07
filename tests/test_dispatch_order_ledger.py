"""Tests for signed dispatch orders and post-swell-cancel disposition adjudication.

Covers the task invariants:
* late sea-state records enter through the existing swell cancel entry and the
  dispatch ledger exposes post-cancel handling of already-signed orders;
* one order may mix wave-affected and normally-operable dives;
* the original signed order is preserved verbatim and stays queryable;
* adjudication decides which lines remain continuable;
* a confirmed cancellation blocks sign-out of wave-affected slots even when
  candidates were recalled by an earlier concurrent retrieval;
* retrying the same sign request neither duplicates bookkeeping nor changes the
  issuance timestamp.
"""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from subsea_rov_index.core import RovWalStore, TombstoneRevokedError
from subsea_rov_index.dispatch_order import (
    ADJUDICATION_PARTIALLY_AFFECTED,
    VERDICT_RETAINED_CONTINUE,
    VERDICT_WAVE_REVOKED,
    DispatchOrderLedger,
    DispatchOrderService,
)
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.server import SubseaRovEngine, create_server, dispatch_request
from subsea_rov_index.swell_cancel_rev import SwellCancelRevService


SAMPLES_DIR = Path(__file__).resolve().parents[1] / "sample_data"


def mixed_order_request(key: str = "SIGN-MIXED-001") -> dict:
    return {
        "idempotency_key": key,
        "signer": "调度员-林",
        "deck": "南海六号",
        "reason_summary": "2026-06-08 多潜次派单",
        "items": [
            {
                "line_id": "LINE-1",
                "hull_name": "海马号-B",
                "aliases": ["ROV-HMS-02"],
                "slot_id": "SLOT-HMS02-AM",
                "deck_bay": "A-STERN-LARS",
                "depth_rating_m": 3200,
                "start_utc": "2026-06-08T00:00:00Z",
                "end_utc": "2026-06-08T06:00:00Z",
                "metadata_hint": "morning LARS dive",
            },
            {
                "line_id": "LINE-2",
                "hull_name": "ROV-KP-04",
                "slot_id": "SLOT-KP04-DEEP",
                "deck_bay": "C-STBD-MOONPOOL",
                "depth_rating_m": 4200,
                "start_utc": "2026-06-08T02:00:00Z",
                "end_utc": "2026-06-08T10:00:00Z",
            },
        ],
    }


def hms_swell_event(cancel_seq: int = 501, hs: float = 3.9) -> dict:
    return {
        "hull_name": "海马号-B",
        "slot_id": "SLOT-HMS02-AM",
        "deck_bay": "A-STERN-LARS",
        "hs_meters": hs,
        "tp_seconds": 10.0,
        "cancel_seq": cancel_seq,
        "revoked_at_utc": "2026-06-08T01:00:00Z",
        "reason_code": "SWELL_HS_EXCEEDED",
    }


def build_wired_stack(db_path: str | Path | None = None):
    store = RovWalStore(db_path=db_path) if db_path is not None else RovWalStore(":memory:")
    ingest = DiveDeltaIngestService(store=store)
    ingest.register_alias_groups(
        [
            ["海马号-B", "ROV-HMS-02", "HMS-02-TETHER"],
            ["鲲鹏-4000", "ROV-KP-04", "KP04-UMBILICAL"],
        ]
    )
    ledger = DispatchOrderLedger(store=store, ingest_service=ingest)
    swell = SwellCancelRevService(store=store, ingest_service=ingest, order_ledger=ledger)
    return store, ingest, ledger, swell


class TestDispatchOrderAdjudication(unittest.TestCase):
    def test_late_swell_record_through_cancel_entry_adjudicates_mixed_order(self) -> None:
        store, _ingest, ledger, swell = build_wired_stack()
        try:
            order = ledger.sign_order(mixed_order_request())
            self.assertEqual(len(order.items), 2)
            issued_at = order.issued_at_utc

            report = swell.process_cancellations([hms_swell_event()])
            self.assertEqual(report.revoked_count, 1)

            adjudication = swell.last_order_adjudication
            self.assertIsNotNone(adjudication)
            self.assertEqual(adjudication.affected_order_count, 1)
            self.assertEqual(adjudication.revoked_line_count, 1)
            self.assertEqual(adjudication.retained_line_count, 1)
            self.assertEqual(adjudication.trigger_cancel_seqs, (501,))

            view = ledger.get_order_view(order.order_id)
            self.assertIsNotNone(view)
            self.assertEqual(view.adjudication_status, ADJUDICATION_PARTIALLY_AFFECTED)
            verdicts = {d.slot_id: d for d in view.dispositions}
            self.assertEqual(verdicts["SLOT-HMS02-AM"].verdict, VERDICT_WAVE_REVOKED)
            self.assertEqual(verdicts["SLOT-HMS02-AM"].reason_code, "SWELL_HS_EXCEEDED")
            self.assertEqual(verdicts["SLOT-HMS02-AM"].cancel_seq, 501)
            self.assertAlmostEqual(verdicts["SLOT-HMS02-AM"].hs_meters, 3.9)
            self.assertTrue(verdicts["SLOT-HMS02-AM"].to_dict()["wave_affected"])
            self.assertFalse(verdicts["SLOT-HMS02-AM"].to_dict()["continuable"])
            self.assertEqual(verdicts["SLOT-KP04-DEEP"].verdict, VERDICT_RETAINED_CONTINUE)
            self.assertTrue(verdicts["SLOT-KP04-DEEP"].continuable)

            self.assertEqual([i.slot_id for i in view.revoked_items()], ["SLOT-HMS02-AM"])
            self.assertEqual([i.slot_id for i in view.retained_items()], ["SLOT-KP04-DEEP"])

            # The original order must survive unchanged for post-event review.
            original = ledger.get_order(order.order_id)
            self.assertIsNotNone(original)
            self.assertEqual(original.issued_at_utc, issued_at)
            self.assertEqual(len(original.items), 2)
            self.assertEqual(
                [(i.canonical_hull_id, i.slot_id) for i in original.items],
                [("ROV-HMS-02", "SLOT-HMS02-AM"), ("ROV-KP-04", "SLOT-KP04-DEEP")],
            )
            self.assertEqual(original.order_digest, original.compute_digest())
            # Original raw spelling and extra provenance are preserved.
            self.assertEqual(original.items[0].hull_name, "海马号-B")
            self.assertEqual(original.items[0].line_id, "LINE-1")
            self.assertEqual(original.items[1].canonical_hull_id, "ROV-KP-04")

            # Ledger can look the disposition up by revoked slot or alias hull.
            by_slot = ledger.query_ledger(slot_id="SLOT-HMS02-AM")
            self.assertEqual(by_slot.total_order_count, 1)
            self.assertEqual(by_slot.orders[0].order.order_id, order.order_id)
            by_hull = ledger.query_ledger(hull_name="HMS-02-TETHER")
            self.assertEqual(by_hull.total_order_count, 1)
            self.assertEqual(by_hull.orders[0].adjudication_status, ADJUDICATION_PARTIALLY_AFFECTED)
        finally:
            store.close()

    def test_full_wave_affected_order_and_pending_reconcile_idempotent(self) -> None:
        store, _ingest, ledger, swell = build_wired_stack()
        try:
            order = ledger.sign_order(mixed_order_request(key="SIGN-FULL-001"))
            swell.process_cancellations([hms_swell_event(cancel_seq=501)])
            # Second late record revokes the previously-retainable sibling line.
            kp_event = {
                "hull_name": "ROV-KP-04",
                "slot_id": "SLOT-KP04-DEEP",
                "deck_bay": "C-STBD-MOONPOOL",
                "hs_meters": 4.2,
                "tp_seconds": 9.0,
                "cancel_seq": 502,
                "revoked_at_utc": "2026-06-08T01:05:00Z",
            }
            swell.process_cancellations([kp_event])

            view = ledger.get_order_view(order.order_id)
            self.assertEqual(view.adjudication_status, "FULLY_WAVE_AFFECTED")
            self.assertEqual(len(view.revoked_items()), 2)
            self.assertEqual(len(view.retained_items()), 0)

            # Reconciliation against current tombstones changes nothing and writes
            # no extra disposition bookkeeping.
            before = len(store.list_order_dispositions())
            self.assertIsNone(ledger.adjudicate_pending())
            self.assertEqual(len(store.list_order_dispositions()), before)

            plan = ledger.build_continuation_plan(order.order_id)
            self.assertEqual(plan.continuation_items, ())
            self.assertEqual(len(plan.blocked_items), 2)
            with self.assertRaises(Exception) as ctx:
                ledger.continue_order(order.order_id)
            self.assertEqual(ctx.exception.error_code, "ERR_NO_RETAINABLE_ARRANGEMENT")
        finally:
            store.close()

    def test_duplicate_cancel_batch_does_not_duplicate_adjudication(self) -> None:
        store, _ingest, ledger, swell = build_wired_stack()
        try:
            order = ledger.sign_order(mixed_order_request(key="SIGN-DUP-CANCEL"))
            event = hms_swell_event(cancel_seq=501)
            swell.process_cancellations([event])
            # Re-submission of the same tombstone (even with a new cancel_seq).
            swell.process_cancellations([dict(event, cancel_seq=502)])

            self.assertEqual(len(swell.order_adjudications), 1)
            self.assertIsNone(swell.last_order_adjudication)
            self.assertEqual(len(store.list_order_adjudications()), 1)
            self.assertEqual(len(store.list_order_dispositions()), 2)
            view = ledger.get_order_view(order.order_id)
            self.assertEqual(view.adjudication_status, ADJUDICATION_PARTIALLY_AFFECTED)
        finally:
            store.close()

    def test_inmemory_ledger_with_shared_memory_tombstones(self) -> None:
        swell = SwellCancelRevService()
        ledger = DispatchOrderLedger(swell_service=swell)
        swell.attach_order_ledger(ledger)
        order = ledger.sign_order(
            {
                "idempotency_key": "MEM-SIGN-1",
                "items": [
                    {"hull_name": "ROV-HMS-02", "slot_id": "SLOT-MEM-A", "deck_bay": "A-STERN-LARS"},
                    {"hull_name": "ROV-KP-04", "slot_id": "SLOT-MEM-B", "deck_bay": "C-STBD-MOONPOOL"},
                ],
            }
        )
        swell.process_cancellations(
            [
                {
                    "hull_name": "ROV-HMS-02",
                    "slot_id": "SLOT-MEM-A",
                    "deck_bay": "A-STERN-LARS",
                    "hs_meters": 3.9,
                    "tp_seconds": 10.0,
                    "cancel_seq": 901,
                    "revoked_at_utc": "2026-06-08T01:00:00Z",
                }
            ]
        )
        view = ledger.get_order_view(order.order_id)
        self.assertEqual(view.adjudication_status, ADJUDICATION_PARTIALLY_AFFECTED)
        self.assertEqual([d.verdict for d in view.dispositions], [VERDICT_WAVE_REVOKED, VERDICT_RETAINED_CONTINUE])
        snapshot = ledger.query_ledger()
        self.assertEqual(snapshot.total_order_count, 1)
        self.assertEqual(len(snapshot.adjudications), 1)
        self.assertEqual(snapshot.summary()["adjudication_batch_count"], 1)


class TestSignIdempotencyAndCommitGuard(unittest.TestCase):
    def test_retry_same_sign_request_keeps_order_timestamp_and_single_ledger_row(self) -> None:
        store, _ingest, ledger, _swell = build_wired_stack()
        try:
            payload = mixed_order_request()
            first, replayed_first = ledger.sign_order_with_replay(payload)
            second, replayed_second = ledger.sign_order_with_replay(dict(payload))
            third = ledger.sign_order(dict(payload))

            self.assertFalse(replayed_first)
            self.assertTrue(replayed_second)
            self.assertEqual(first.order_id, second.order_id, third.order_id)
            self.assertEqual(first.issued_at_utc, second.issued_at_utc)
            self.assertEqual(first.issued_at_utc, third.issued_at_utc)
            self.assertEqual(len(store.list_dispatch_orders()), 1)
            self.assertEqual(
                store.list_dispatch_orders(idempotency_key="SIGN-MIXED-001")[0]["order_id"],
                first.order_id,
            )

            # The service alias class is the same implementation.
            self.assertIs(DispatchOrderService, DispatchOrderLedger)
            retried_via_alias = DispatchOrderService(store=store).sign_order(dict(payload))
            self.assertEqual(retried_via_alias.order_id, first.order_id)
            self.assertEqual(len(store.list_dispatch_orders()), 1)
        finally:
            store.close()

    def test_content_addressed_retry_without_explicit_key_dedupes(self) -> None:
        store = RovWalStore(":memory:")
        try:
            ledger = DispatchOrderLedger(store=store)
            payload = {
                "signer": "deck",
                "items": [{"hull_name": "ROV-X", "slot_id": "SLOT-X-1"}],
            }
            o1 = ledger.sign_order(payload)
            o2 = ledger.sign_order(dict(payload))
            self.assertEqual(o1.order_id, o2.order_id)
            self.assertEqual(o1.issued_at_utc, o2.issued_at_utc)
            self.assertEqual(len(store.list_dispatch_orders()), 1)
        finally:
            store.close()

    def test_concurrent_retries_of_same_request_bookkeep_once(self) -> None:
        store = RovWalStore(":memory:")
        try:
            ledger = DispatchOrderLedger(store=store)
            payload = {
                "idempotency_key": "SIGN-CONCURRENT-1",
                "items": [
                    {"hull_name": "ROV-HMS-02", "slot_id": "SLOT-CONC-A", "deck_bay": "A-STERN-LARS"},
                    {"hull_name": "ROV-KP-04", "slot_id": "SLOT-CONC-B", "deck_bay": "C-STBD-MOONPOOL"},
                ],
            }
            results: list = []
            errors: list[BaseException] = []
            barrier = threading.Barrier(8)

            def worker() -> None:
                barrier.wait()
                try:
                    results.append(ledger.sign_order(dict(payload)))
                except BaseException as exc:  # pragma: no cover - surfaced below
                    errors.append(exc)

            threads = [threading.Thread(target=worker) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            self.assertEqual(errors, [])
            self.assertEqual(len(results), 8)
            self.assertEqual(len({o.order_id for o in results}), 1)
            self.assertEqual(len({o.issued_at_utc for o in results}), 1)
            self.assertEqual(len(store.list_dispatch_orders()), 1)
        finally:
            store.close()

    def test_sign_after_cancel_blocks_wave_slot_even_for_stale_recalled_candidates(self) -> None:
        schedule = json.loads((SAMPLES_DIR / "rov_dive_schedule.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp_dir:
            engine = SubseaRovEngine(db_path=Path(tmp_dir) / "race.sqlite3")
            try:
                engine.ingest_delta_payload(
                    {
                        "epoch_seq": 1,
                        "parent_epoch": 0,
                        "alias_groups": schedule["alias_groups"],
                        "deltas": schedule["deltas"],
                        "auto_switch": True,
                    }
                )
                # Concurrent retrieval recalled candidates BEFORE the late cancel.
                before_cancel = engine.seek_and_rank_payload(schedule["default_query"])
                recalled_slots = [item["slot_id"] for item in before_cancel["ranked"]["items"]]
                self.assertIn("SLOT-HMS02-AM", recalled_slots)
                hms_candidate = next(
                    item for item in before_cancel["ranked"]["items"] if item["slot_id"] == "SLOT-HMS02-AM"
                )
                kp_candidate = next(
                    item for item in before_cancel["ranked"]["items"] if item["slot_id"] == "SLOT-KP04-DEEP"
                )

                # Cancellation is confirmed through the existing cancel entry.
                code, cancel_body = dispatch_request(
                    engine,
                    "POST",
                    "/api/rov/cancel",
                    json.dumps({"events": [hms_swell_event()]}).encode("utf-8"),
                )
                self.assertEqual(code, 200)
                self.assertEqual(cancel_body["cancellation"]["revoked_count"], 1)

                # Direct service sign-out built from the stale recalled candidate
                # must be rejected at commit time.
                stale_payload = {
                    "idempotency_key": "SIGN-STALE-RECALL",
                    "items": [hms_candidate, kp_candidate],
                }
                with self.assertRaises(TombstoneRevokedError) as ctx:
                    engine.order_ledger.sign_order(stale_payload)
                self.assertEqual(ctx.exception.error_code, "SLOT_TOMBSTONE_REVOKED")
                blocked_slots = {b["slot_id"] for b in ctx.exception.details["blocked_items"]}
                self.assertIn("SLOT-HMS02-AM", blocked_slots)
                self.assertEqual(
                    engine.order_ledger.query_ledger(idempotency_key="SIGN-STALE-RECALL").total_order_count,
                    0,
                )

                # The same guard is enforced over HTTP with the standard error code.
                code, err = dispatch_request(
                    engine,
                    "POST",
                    "/api/rov/orders/sign",
                    json.dumps(stale_payload).encode("utf-8"),
                )
                self.assertEqual(code, 400)
                self.assertEqual(err["error_code"], "SLOT_TOMBSTONE_REVOKED")

                # The unaffected sibling candidate can still be signed out.
                code, ok_body = dispatch_request(
                    engine,
                    "POST",
                    "/api/rov/orders",
                    json.dumps(
                        {"idempotency_key": "SIGN-KP-ONLY", "items": [kp_candidate]}
                    ).encode("utf-8"),
                )
                self.assertEqual(code, 200, ok_body)
                self.assertEqual([i["slot_id"] for i in ok_body["items"]], ["SLOT-KP04-DEEP"])
            finally:
                engine.close()

    def test_invalid_sign_payload_rejected(self) -> None:
        store = RovWalStore(":memory:")
        try:
            ledger = DispatchOrderLedger(store=store)
            with self.assertRaises(Exception) as ctx:
                ledger.sign_order({"idempotency_key": "BAD", "items": []})
            self.assertEqual(ctx.exception.error_code, "ERR_INVALID_PAYLOAD")
            with self.assertRaises(Exception):
                ledger.sign_order({"idempotency_key": "BAD2", "items": [{"hull_name": "ROV-X"}]})
        finally:
            store.close()


class TestContinuationAndHttpLedger(unittest.TestCase):
    def test_continuation_order_contains_only_retainable_lines_and_retries_idempotently(self) -> None:
        store, _ingest, ledger, swell = build_wired_stack()
        try:
            order = ledger.sign_order(mixed_order_request(key="SIGN-CONT-001"))
            swell.process_cancellations([hms_swell_event()])

            plan = ledger.build_continuation_plan(order.order_id)
            self.assertEqual([i.slot_id for i in plan.continuation_items], ["SLOT-KP04-DEEP"])
            self.assertEqual([i.slot_id for i in plan.blocked_items], ["SLOT-HMS02-AM"])
            plan_dict = plan.to_dict()
            self.assertEqual(plan_dict["continuable_count"], 1)
            self.assertEqual(plan_dict["blocked_count"], 1)

            continuation, replayed = ledger.continue_order(order.order_id)
            self.assertFalse(replayed)
            self.assertEqual(continuation.continuation_of, order.order_id)
            self.assertEqual([i.slot_id for i in continuation.items], ["SLOT-KP04-DEEP"])

            again, replay_again = ledger.continue_order(order.order_id)
            self.assertTrue(replay_again)
            self.assertEqual(again.order_id, continuation.order_id)
            self.assertEqual(again.issued_at_utc, continuation.issued_at_utc)
            self.assertEqual(len(store.list_dispatch_orders()), 2)
        finally:
            store.close()

    def test_http_order_routes_dispatch_ledger_and_persistence_reopen(self) -> None:
        schedule = json.loads((SAMPLES_DIR / "rov_dive_schedule.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "orders_http.sqlite3"
            engine = SubseaRovEngine(db_path=db_path)
            try:
                engine.ingest_delta_payload(
                    {
                        "epoch_seq": 1,
                        "alias_groups": schedule["alias_groups"],
                        "deltas": schedule["deltas"],
                        "auto_switch": True,
                    }
                )

                payload = mixed_order_request(key="HTTP-SIGN-001")
                code, body = dispatch_request(
                    engine, "POST", "/api/rov/orders/sign", json.dumps(payload).encode("utf-8")
                )
                self.assertEqual(code, 200, body)
                order_id = body["order_id"]
                self.assertFalse(body["replayed"])
                self.assertEqual(body["item_count"], 2)
                self.assertEqual(body["order"]["order_id"], order_id)
                issued_at = body["issued_at_utc"]

                # Retry through the REST route: no duplicate bookkeeping, same time.
                code, retry_body = dispatch_request(
                    engine, "POST", "/api/rov/orders", json.dumps(payload).encode("utf-8")
                )
                self.assertEqual(code, 200)
                self.assertTrue(retry_body["replayed"])
                self.assertEqual(retry_body["order_id"], order_id)
                self.assertEqual(retry_body["issued_at_utc"], issued_at)

                code, listing = dispatch_request(engine, "GET", "/api/rov/orders")
                self.assertEqual(code, 200)
                self.assertEqual(listing["total_order_count"], 1)

                code, detail = dispatch_request(engine, "GET", f"/api/rov/orders/{order_id}")
                self.assertEqual(code, 200)
                self.assertEqual(detail["order_id"], order_id)
                self.assertEqual(detail["item_count"], 2)

                # Existing cancel entry now produces the post-cancel disposition.
                code, cancel_body = dispatch_request(
                    engine,
                    "POST",
                    "/api/rov/cancel",
                    json.dumps({"events": [hms_swell_event()]}).encode("utf-8"),
                )
                self.assertEqual(code, 200)
                self.assertIsNotNone(cancel_body["order_adjudication"])
                self.assertEqual(
                    cancel_body["order_adjudication"]["orders"][0]["aggregate_status"],
                    ADJUDICATION_PARTIALLY_AFFECTED,
                )

                code, filtered = dispatch_request(
                    engine, "GET", "/api/rov/orders?slot=SLOT-HMS02-AM"
                )
                self.assertEqual(code, 200)
                self.assertEqual(filtered["total_order_count"], 1)
                self.assertEqual(
                    filtered["orders"][0]["adjudication_status"], ADJUDICATION_PARTIALLY_AFFECTED
                )
                self.assertEqual(
                    filtered["orders"][0]["revoked_items"][0]["slot_id"], "SLOT-HMS02-AM"
                )

                # Continue the usable sibling through the HTTP action.
                code, cont_body = dispatch_request(
                    engine,
                    "POST",
                    f"/api/rov/orders/{order_id}/continue",
                    b"{}",
                )
                self.assertEqual(code, 200, cont_body)
                self.assertEqual([i["slot_id"] for i in cont_body["items"]], ["SLOT-KP04-DEEP"])

                # The legacy dispatch ledger endpoint now also carries the order ledger.
                code, dispatch_archive = dispatch_request(engine, "GET", "/api/rov/dispatch?epoch=1")
                self.assertEqual(code, 200)
                self.assertIn("order_ledger", dispatch_archive)
                self.assertGreaterEqual(dispatch_archive["order_ledger"]["total_order_count"], 2)

                # Unknown order -> structured domain error.
                code, err = dispatch_request(engine, "GET", "/api/rov/orders/ORD-NOPE")
                self.assertEqual(code, 400)
                self.assertEqual(err["error_code"], "ERR_DISPATCH_ORDER_NOT_FOUND")
            finally:
                engine.close()

            # Reopen the same database: original order and dispositions persist.
            reopened = SubseaRovEngine(db_path=db_path)
            try:
                snapshot = reopened.order_ledger.query_ledger()
                original = next(o for o in snapshot.orders if o.order.order_id.startswith("ORD-") and o.order.continuation_of == "")
                self.assertEqual(original.order.issued_at_utc, issued_at)
                self.assertEqual(len(original.order.items), 2)
                verdict_by_slot = {d.slot_id: d.verdict for d in original.dispositions}
                self.assertEqual(verdict_by_slot["SLOT-HMS02-AM"], VERDICT_WAVE_REVOKED)
                self.assertEqual(verdict_by_slot["SLOT-KP04-DEEP"], VERDICT_RETAINED_CONTINUE)
                self.assertTrue(reopened.swell.is_revoked("ROV-HMS-02", "SLOT-HMS02-AM"))
            finally:
                reopened.close()


class TestLiveHttpOrderRoutes(unittest.TestCase):
    def test_live_threading_server_sign_cancel_query_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            httpd, engine = create_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp_dir) / "live_orders.sqlite3",
            )
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            # Register aliases through the same engine services used by the routes.
            engine.ingest.register_alias_groups(
                [["海马号-B", "ROV-HMS-02", "HMS-02-TETHER"], ["鲲鹏-4000", "ROV-KP-04"]]
            )

            def post(path: str, body: dict) -> tuple[int, dict]:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=json.dumps(body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))
                except urllib.error.HTTPError as exc:
                    return exc.code, json.loads(exc.read().decode("utf-8"))

            def get(path: str) -> tuple[int, dict]:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))

            try:
                code, signed = post("/api/rov/orders/sign", mixed_order_request(key="LIVE-SIGN-1"))
                self.assertEqual(code, 200, signed)
                order_id = signed["order_id"]

                code, retry = post("/api/rov/orders/sign", mixed_order_request(key="LIVE-SIGN-1"))
                self.assertEqual(code, 200)
                self.assertTrue(retry["replayed"])
                self.assertEqual(retry["order_id"], order_id)

                code, canceled = post("/api/rov/cancel", {"events": [hms_swell_event()]})
                self.assertEqual(code, 200, canceled)
                self.assertEqual(canceled["order_adjudication"]["affected_order_count"], 1)

                code, listing = get("/api/rov/orders?slot=SLOT-HMS02-AM")
                self.assertEqual(code, 200)
                self.assertEqual(listing["orders"][0]["adjudication_status"], ADJUDICATION_PARTIALLY_AFFECTED)

                code, cont = post(f"/api/rov/orders/{order_id}/continue", {})
                self.assertEqual(code, 200, cont)
                self.assertEqual([i["slot_id"] for i in cont["items"]], ["SLOT-KP04-DEEP"])

                # A post-cancel sign of the revoked slot over the real socket is 400.
                code, err = post(
                    "/api/rov/orders",
                    {"idempotency_key": "LIVE-STALE", "items": [
                        {"canonical_hull_id": "ROV-HMS-02", "slot_id": "SLOT-HMS02-AM",
                         "deck_bay": "A-STERN-LARS"}
                    ]},
                )
                self.assertEqual(code, 400)
                self.assertEqual(err["error_code"], "SLOT_TOMBSTONE_REVOKED")
            finally:
                httpd.shutdown()
                httpd.server_close()
                engine.close()


if __name__ == "__main__":
    unittest.main()
