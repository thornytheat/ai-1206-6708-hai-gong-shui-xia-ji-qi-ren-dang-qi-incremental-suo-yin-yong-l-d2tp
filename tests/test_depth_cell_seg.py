"""Unit tests for depth_cell_seg module."""

from __future__ import annotations

import unittest

from subsea_rov_index.core import RovWalStore, default_config_dir, load_json_config
from subsea_rov_index.depth_cell_seg import DepthCellSegService, SegmentQueryFilter
from subsea_rov_index.dive_delta_ingest import CanonicalDiveSlot, DiveDeltaIngestService, HalfOpenUtcWindow


class TestDepthCellSeg(unittest.TestCase):
    def _make_slot(
        self,
        hull: str = "ROV-HMS-02",
        slot_id: str = "SLOT-1",
        depth_m: int = 3200,
        bay: str = "A-STERN-LARS",
        start_utc: str = "2026-06-08T00:00:00Z",
        end_utc: str = "2026-06-08T08:00:00Z",
    ) -> CanonicalDiveSlot:
        win = DiveDeltaIngestService.parse_window(start_utc, end_utc)
        return CanonicalDiveSlot(
            canonical_hull_id=hull,
            raw_hull_name=hull,
            slot_id=slot_id,
            seq=1,
            depth_rating_m=depth_m,
            deck_bay=bay,
            window=win,
            telemetry_vector=(420.0, 980.0, 215.0, 0.94),
            feature_metrics={"thruster_health": 0.9, "tether_margin": 0.85, "crane_clearance": 0.9, "ips_affinity": 0.8},
            exposure_propensity=0.8,
            epoch_seq=1,
        )

    def test_build_inverted_segment_tiers_and_bay_postings(self) -> None:
        policy = load_json_config(default_config_dir() / "rov_deck_policy.json")
        svc = DepthCellSegService()
        slots = [
            self._make_slot("ROV-HMS-02", "S1", 3200, "A-STERN-LARS"),
            self._make_slot("ROV-WAL-07", "S2", 1400, "D-AUX-DAVIT"),
        ]
        seg = svc.build_standalone_segment(slots, epoch_seq=1, config_hash="hash-e1", policy_cfg=policy)
        self.assertEqual(seg.total_entries(), 2)
        self.assertIn(("ROV-HMS-02", "S1"), seg.tier_postings["HADAL_4500"])
        self.assertNotIn(("ROV-WAL-07", "S2"), seg.tier_postings.get("HADAL_4500", ()))
        self.assertIn(("ROV-WAL-07", "S2"), seg.bay_postings["D-AUX-DAVIT"])

    def test_half_open_window_coverage_and_boundary_exclusion(self) -> None:
        policy = load_json_config(default_config_dir() / "rov_deck_policy.json")
        svc = DepthCellSegService()
        slots = [
            self._make_slot(
                "ROV-HMS-02",
                "S-MORNING",
                3200,
                "A-STERN-LARS",
                start_utc="2026-06-08T00:00:00Z",
                end_utc="2026-06-08T06:00:00Z",
            )
        ]
        seg = svc.build_standalone_segment(slots, epoch_seq=1, config_hash="h1", policy_cfg=policy)
        exact_fit = SegmentQueryFilter(
            min_depth_m=2000,
            deck_bays=("A-STERN-LARS",),
            query_window=DiveDeltaIngestService.parse_window("2026-06-08T00:00:00Z", "2026-06-08T06:00:00Z"),
        )
        self.assertEqual(len(svc.match_segment(exact_fit, policy_cfg=policy, segment=seg)), 1)

        adjacent_next = SegmentQueryFilter(
            min_depth_m=2000,
            deck_bays=("A-STERN-LARS",),
            query_window=DiveDeltaIngestService.parse_window("2026-06-08T06:00:00Z", "2026-06-08T08:00:00Z"),
        )
        self.assertEqual(len(svc.match_segment(adjacent_next, policy_cfg=policy, segment=seg)), 0)

    def test_depth_and_deck_bay_intersection_filtering(self) -> None:
        policy = load_json_config(default_config_dir() / "rov_deck_policy.json")
        svc = DepthCellSegService()
        slots = [
            self._make_slot("ROV-KP-04", "S-DEEP", 4200, "C-STBD-MOONPOOL"),
            self._make_slot("ROV-DLW-01", "S-MID", 2200, "B-PORT-CRANE"),
        ]
        seg = svc.build_standalone_segment(slots, epoch_seq=1, config_hash="h2", policy_cfg=policy)
        flt = SegmentQueryFilter(
            min_depth_m=3500,
            deck_bays=("C-STBD-MOONPOOL", "B-PORT-CRANE"),
            query_window=DiveDeltaIngestService.parse_window("2026-06-08T01:00:00Z", "2026-06-08T05:00:00Z"),
        )
        hits = svc.match_segment(flt, policy_cfg=policy, segment=seg)
        self.assertEqual([h[0].canonical_hull_id for h in hits], ["ROV-KP-04"])

    def test_tether_headroom_ratio_reflects_bay_capacity(self) -> None:
        policy = load_json_config(default_config_dir() / "rov_deck_policy.json")
        svc = DepthCellSegService()
        slots = [
            self._make_slot("ROV-HMS-02", "S-A", 2400, "A-STERN-LARS"),  # max 4800 -> 0.5
            self._make_slot("ROV-DLW-01", "S-B", 2400, "B-PORT-CRANE"),  # max 3200 -> 0.25
        ]
        seg = svc.build_standalone_segment(slots, epoch_seq=1, config_hash="h3", policy_cfg=policy)
        self.assertAlmostEqual(seg.entries_by_key[("ROV-HMS-02", "S-A")].tether_margin_ratio, 0.5, places=6)
        self.assertAlmostEqual(seg.entries_by_key[("ROV-DLW-01", "S-B")].tether_margin_ratio, 0.25, places=6)

    def test_config_hash_cache_hit_and_invalidation_on_policy_change(self) -> None:
        store = RovWalStore(":memory:")
        try:
            ingest = DiveDeltaIngestService(store=store)
            ingest.ingest_deltas(
                [
                    {
                        "hull_name": "ROV-HMS-02",
                        "slot_id": "S1",
                        "seq": 1,
                        "depth_rating_m": 3200,
                        "deck_bay": "A-STERN-LARS",
                        "start_utc": "2026-06-08T00:00:00Z",
                        "end_utc": "2026-06-08T06:00:00Z",
                        "telemetry_vector": [420.0, 980.0, 215.0, 0.94],
                        "feature_metrics": {"thruster_health": 0.9, "tether_margin": 0.9, "crane_clearance": 0.9, "ips_affinity": 0.9},
                    }
                ]
            )
            seg_svc = DepthCellSegService(store=store)
            seg1 = seg_svc.get_active_segment()
            seg2 = seg_svc.get_active_segment()
            self.assertEqual(seg1.config_hash, seg2.config_hash)
            self.assertEqual(seg_svc.stats().cache_hits, 2)  # seg2 hit + stats() hit

            updated_policy = dict(store.policy_cfg)
            updated_policy["rrf_k"] = 45
            store.refresh_policy_config(new_policy_cfg=updated_policy)

            st = seg_svc.stats()
            self.assertGreaterEqual(st.cache_evictions, 1)
            self.assertNotEqual(st.config_hash, seg1.config_hash)
        finally:
            store.close()

    def test_empty_standalone_segment_raises_clear_error(self) -> None:
        svc = DepthCellSegService()
        with self.assertRaises(ValueError):
            svc.get_active_segment()


if __name__ == "__main__":
    unittest.main()
