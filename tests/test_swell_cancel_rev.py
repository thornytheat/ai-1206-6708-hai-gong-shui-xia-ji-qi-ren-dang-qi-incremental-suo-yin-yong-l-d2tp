"""Unit tests for swell_cancel_rev module."""

from __future__ import annotations

import unittest

from subsea_rov_index.core import InvalidPayloadError, RovWalStore, TombstoneRevokedError
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.swell_cancel_rev import SwellCancelRevService


class TestSwellCancelRev(unittest.TestCase):
    def _swell_event(
        self,
        hull_name: str = "海马号-B",
        slot_id: str = "SLOT-HMS02-AM",
        deck_bay: str = "A-STERN-LARS",
        hs_meters: float = 3.9,
        tp_seconds: float = 10.0,
        cancel_seq: int = 501,
        reason_code: str = "SWELL_HS_EXCEEDED",
    ) -> dict:
        return {
            "hull_name": hull_name,
            "slot_id": slot_id,
            "deck_bay": deck_bay,
            "hs_meters": hs_meters,
            "tp_seconds": tp_seconds,
            "cancel_seq": cancel_seq,
            "revoked_at_utc": "2026-06-08T01:00:00Z",
            "reason_code": reason_code,
        }

    def test_hs_exceedance_creates_tombstone_across_aliases(self) -> None:
        store = RovWalStore(":memory:")
        try:
            ingest = DiveDeltaIngestService(store=store)
            ingest.register_alias_groups([["海马号-B", "ROV-HMS-02", "HMS-02-TETHER"]])
            swell = SwellCancelRevService(store=store, ingest_service=ingest)

            report = swell.process_cancellations([self._swell_event(hull_name="海马号-B")])
            self.assertEqual(report.revoked_count, 1)
            self.assertTrue(report.rollback_recommended)
            self.assertTrue(swell.is_revoked("ROV-HMS-02", "SLOT-HMS02-AM"))
            self.assertTrue(swell.is_revoked("HMS-02-TETHER", "SLOT-HMS02-AM"))
        finally:
            store.close()

    def test_within_operating_swell_limit_does_not_revoke(self) -> None:
        swell = SwellCancelRevService()
        report = swell.process_cancellations(
            [self._swell_event(deck_bay="C-STBD-MOONPOOL", hs_meters=2.5, tp_seconds=9.0)]
        )
        self.assertEqual(report.revoked_count, 0)
        self.assertEqual(report.within_limit_count, 1)
        self.assertFalse(report.rollback_recommended)
        self.assertFalse(swell.is_revoked("海马号-B", "SLOT-HMS02-AM"))

    def test_lars_resonance_period_triggers_revocation_even_at_low_hs(self) -> None:
        swell = SwellCancelRevService()
        report = swell.process_cancellations(
            [self._swell_event(deck_bay="A-STERN-LARS", hs_meters=1.8, tp_seconds=18.5)]
        )
        self.assertEqual(report.revoked_count, 1)
        self.assertEqual(report.outcomes[0].reason_code, "LARS_RESONANCE_PERIOD")

    def test_tombstone_prevents_slot_resurrection_on_replay_delta(self) -> None:
        store = RovWalStore(":memory:")
        try:
            ingest = DiveDeltaIngestService(store=store)
            ingest.register_alias_groups([["海马号-B", "ROV-HMS-02", "HMS-02-TETHER"]])
            swell = SwellCancelRevService(store=store, ingest_service=ingest)

            swell.process_cancellations([self._swell_event(hull_name="海马号-B", slot_id="SLOT-ABORT")])
            replay_report = ingest.ingest_deltas(
                [
                    {
                        "hull_name": "HMS-02-TETHER",
                        "aliases": ["ROV-HMS-02"],
                        "slot_id": "SLOT-ABORT",
                        "seq": 9999,
                        "depth_rating_m": 3200,
                        "deck_bay": "A-STERN-LARS",
                        "start_utc": "2026-06-08T00:00:00Z",
                        "end_utc": "2026-06-08T06:00:00Z",
                        "telemetry_vector": [420.0, 980.0, 215.0, 0.94],
                        "feature_metrics": {"thruster_health": 0.9},
                    }
                ]
            )
            self.assertEqual(replay_report.accepted_count, 0)
            self.assertEqual(replay_report.tombstone_blocked_count, 1)
            self.assertEqual(replay_report.outcomes[0].status, "REVOKED_TOMBSTONE_BLOCKED")
        finally:
            store.close()

    def test_duplicate_tombstone_submission_is_idempotent(self) -> None:
        swell = SwellCancelRevService()
        r1 = swell.process_cancellations([self._swell_event()])
        r2 = swell.process_cancellations([self._swell_event(cancel_seq=502)])
        self.assertEqual(r1.revoked_count, 1)
        self.assertEqual(r2.revoked_count, 0)
        self.assertEqual(r2.already_revoked_count, 1)

    def test_assert_not_revoked_raises_tombstone_revoked_error(self) -> None:
        swell = SwellCancelRevService()
        swell.process_cancellations([self._swell_event(hull_name="ROV-KP-04", slot_id="S-KP")])
        with self.assertRaises(TombstoneRevokedError):
            swell.assert_not_revoked("ROV-KP-04", "S-KP")

    def test_invalid_swell_event_payload_rejected(self) -> None:
        swell = SwellCancelRevService()
        with self.assertRaises(InvalidPayloadError):
            swell.process_cancellations([{"hull_name": "ROV-HMS-02", "hs_meters": -1.0}])


if __name__ == "__main__":
    unittest.main()
