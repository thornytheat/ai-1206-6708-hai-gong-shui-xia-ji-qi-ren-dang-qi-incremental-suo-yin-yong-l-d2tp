"""Unit tests for dive_delta_ingest module."""

from __future__ import annotations

import unittest

from subsea_rov_index.core import InvalidIntervalError, InvalidPayloadError, RovWalStore
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.dive_delta_ingest.hull_alias_uf import (
    HullAliasUnionFind,
    compute_booked_hours_and_conflicts,
    parse_half_open_utc_window,
)


class TestDiveDeltaIngest(unittest.TestCase):
    def _sample_delta(
        self,
        hull_name: str = "海马号-B",
        aliases: list[str] | None = None,
        slot_id: str = "SLOT-A",
        seq: int = 1,
        start_utc: str = "2026-06-08T00:00:00Z",
        end_utc: str = "2026-06-08T06:00:00Z",
    ) -> dict:
        return {
            "hull_name": hull_name,
            "aliases": aliases if aliases is not None else ["ROV-HMS-02"],
            "slot_id": slot_id,
            "seq": seq,
            "depth_rating_m": 3200,
            "deck_bay": "A-STERN-LARS",
            "start_utc": start_utc,
            "end_utc": end_utc,
            "telemetry_vector": [420.0, 980.0, 215.0, 0.94],
            "feature_metrics": {
                "thruster_health": 0.95,
                "tether_margin": 0.88,
                "crane_clearance": 0.91,
                "ips_affinity": 0.82,
            },
            "exposure_propensity": 0.9,
        }

    def test_union_find_order_invariant_canonical_hull(self) -> None:
        edges_forward = [("海马号-B", "HMS-02-TETHER"), ("HMS-02-TETHER", "ROV-HMS-02")]
        edges_reversed = [("ROV-HMS-02", "HMS-02-TETHER"), ("HMS-02-TETHER", "海马号-B")]

        uf_a = HullAliasUnionFind()
        for left, right in edges_forward:
            uf_a.union(left, right)

        uf_b = HullAliasUnionFind()
        for left, right in edges_reversed:
            uf_b.union(left, right)

        for alias in ("海马号-B", "HMS-02-TETHER", "ROV-HMS-02"):
            self.assertEqual(uf_a.canonical_of(alias), "ROV-HMS-02")
            self.assertEqual(uf_b.canonical_of(alias), "ROV-HMS-02")

    def test_half_open_utc_intervals_adjacent_sum_and_tz(self) -> None:
        w1 = parse_half_open_utc_window("2026-06-08T00:00:00Z", "2026-06-08T06:00:00Z")
        # +08:00 14:00 == 06:00Z, +08:00 20:00 == 12:00Z
        w2 = parse_half_open_utc_window("2026-06-08T14:00:00+08:00", "2026-06-08T20:00:00+08:00")
        self.assertFalse(w1.overlaps(w2))
        self.assertFalse(w1.contains_timestamp(w1.end_ts))
        self.assertTrue(w2.contains_timestamp(w1.end_ts))

        total_hours, conflicts = compute_booked_hours_and_conflicts(
            {"A-STERN-LARS": [("S1", w1), ("S2", w2)]}
        )
        self.assertAlmostEqual(total_hours, 12.0, places=9)
        self.assertEqual(conflicts, ())

    def test_invalid_interval_zero_length_and_naive_tz_rejected(self) -> None:
        with self.assertRaises(InvalidIntervalError):
            parse_half_open_utc_window("2026-06-08T06:00:00Z", "2026-06-08T06:00:00Z")
        with self.assertRaises(InvalidIntervalError):
            parse_half_open_utc_window("2026-06-08T08:00:00Z", "2026-06-08T06:00:00Z")
        with self.assertRaises(InvalidIntervalError):
            parse_half_open_utc_window("2026-06-08T00:00:00", "2026-06-08T06:00:00Z")

    def test_seq_dedup_idempotent_and_stale_ignored_across_aliases(self) -> None:
        store = RovWalStore(":memory:")
        try:
            svc = DiveDeltaIngestService(store=store)
            r1 = svc.ingest_deltas(
                [
                    self._sample_delta(hull_name="海马号-B", aliases=["ROV-HMS-02"], slot_id="S1", seq=10),
                    # Exact replay via canonical alias and same seq -> idempotent dedup
                    self._sample_delta(hull_name="ROV-HMS-02", aliases=["海马号-B"], slot_id="S1", seq=10),
                    # Older seq -> stale ignored
                    self._sample_delta(hull_name="海马号-B", aliases=[], slot_id="S1", seq=9),
                ]
            )
            self.assertEqual(r1.accepted_count, 1)
            self.assertEqual(r1.deduplicated_count, 1)
            self.assertEqual(r1.stale_ignored_count, 1)
        finally:
            store.close()

    def test_higher_seq_updates_existing_slot_cleanly(self) -> None:
        store = RovWalStore(":memory:")
        try:
            svc = DiveDeltaIngestService(store=store)
            svc.ingest_deltas([self._sample_delta(slot_id="S-UPD", seq=5)])
            r2 = svc.ingest_deltas(
                [
                    self._sample_delta(
                        hull_name="ROV-HMS-02",
                        aliases=[],
                        slot_id="S-UPD",
                        seq=6,
                        end_utc="2026-06-08T08:00:00Z",
                    )
                ]
            )
            self.assertEqual(r2.accepted_count, 1)
            self.assertAlmostEqual(r2.total_booked_hours, 8.0, places=6)
        finally:
            store.close()

    def test_overlapping_deck_bay_intervals_flagged_in_report(self) -> None:
        svc = DiveDeltaIngestService()
        report = svc.ingest_deltas(
            [
                self._sample_delta(
                    hull_name="ROV-HMS-02",
                    aliases=[],
                    slot_id="SLOT-1",
                    seq=1,
                    start_utc="2026-06-08T00:00:00Z",
                    end_utc="2026-06-08T06:00:00Z",
                ),
                self._sample_delta(
                    hull_name="ROV-KP-04",
                    aliases=[],
                    slot_id="SLOT-2",
                    seq=1,
                    start_utc="2026-06-08T04:00:00Z",
                    end_utc="2026-06-08T09:00:00Z",
                ),
            ]
        )
        self.assertEqual(len(report.deck_overlap_conflicts), 1)
        self.assertIn("A-STERN-LARS:SLOT-1<->SLOT-2", report.deck_overlap_conflicts)

    def test_malformed_delta_payload_raises_invalid_payload(self) -> None:
        svc = DiveDeltaIngestService()
        with self.assertRaises(InvalidPayloadError):
            svc.ingest_deltas([{"hull_name": "ROV-HMS-02", "seq": 0}])


if __name__ == "__main__":
    unittest.main()
