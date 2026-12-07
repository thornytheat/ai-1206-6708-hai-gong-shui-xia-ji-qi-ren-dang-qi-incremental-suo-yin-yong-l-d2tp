"""Unit tests for rov_window_seek module."""

from __future__ import annotations

import unittest

from subsea_rov_index.core import RovWalStore
from subsea_rov_index.depth_cell_seg import DepthCellSegService
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.rov_window_seek import RovWindowSeekService
from subsea_rov_index.rov_window_seek.multipath_rrf import evaluate_seek_metrics, safe_cosine_similarity
from subsea_rov_index.swell_cancel_rev import SwellCancelRevService


class TestRovWindowSeek(unittest.TestCase):
    def _seed_store(self) -> RovWalStore:
        store = RovWalStore(":memory:")
        ingest = DiveDeltaIngestService(store=store)
        ingest.ingest_deltas(
            [
                {
                    "hull_name": "ROV-HMS-02",
                    "slot_id": "S-STERN",
                    "seq": 1,
                    "depth_rating_m": 3400,
                    "deck_bay": "A-STERN-LARS",
                    "start_utc": "2026-06-08T00:00:00Z",
                    "end_utc": "2026-06-08T10:00:00Z",
                    "telemetry_vector": [420.0, 980.0, 215.0, 0.94],
                    "feature_metrics": {"thruster_health": 0.9, "tether_margin": 0.85, "crane_clearance": 0.9, "ips_affinity": 0.8},
                    "exposure_propensity": 0.92,
                },
                {
                    "hull_name": "ROV-KP-04",
                    "slot_id": "S-MOONPOOL",
                    "seq": 1,
                    "depth_rating_m": 3200,
                    "deck_bay": "C-STBD-MOONPOOL",
                    "start_utc": "2026-06-08T00:00:00Z",
                    "end_utc": "2026-06-08T10:00:00Z",
                    "telemetry_vector": [425.0, 1000.0, 218.0, 0.96],
                    "feature_metrics": {"thruster_health": 0.95, "tether_margin": 0.92, "crane_clearance": 0.94, "ips_affinity": 0.91},
                    "exposure_propensity": 0.54,
                },
                {
                    "hull_name": "ROV-WAL-07",
                    "slot_id": "S-DAVIT",
                    "seq": 1,
                    "depth_rating_m": 3000,
                    "deck_bay": "D-AUX-DAVIT",
                    "start_utc": "2026-06-08T00:00:00Z",
                    "end_utc": "2026-06-08T10:00:00Z",
                    "telemetry_vector": [424.0, 998.0, 217.0, 0.95],
                    "feature_metrics": {"thruster_health": 0.88, "tether_margin": 0.86, "crane_clearance": 0.85, "ips_affinity": 0.84},
                    "exposure_propensity": 0.31,
                },
            ]
        )
        return store

    def test_rrf_ranking_invariant_under_arbitrary_positive_score_scaling(self) -> None:
        store = self._seed_store()
        try:
            seek_svc = RovWindowSeekService(store=store)
            base_q = {
                "min_depth_m": 2500,
                "deck_bays": ["A-STERN-LARS", "C-STBD-MOONPOOL", "D-AUX-DAVIT"],
                "start_utc": "2026-06-08T02:00:00Z",
                "end_utc": "2026-06-08T06:00:00Z",
                "target_telemetry": [425.0, 1000.0, 218.0, 0.96],
                "top_k": 5,
                "apply_ips_debias": False,
                "seg_score_scale": 1.0,
                "cos_score_scale": 1.0,
            }
            scaled_q = dict(base_q)
            scaled_q["seg_score_scale"] = 1000.0
            scaled_q["cos_score_scale"] = 0.01

            r_base = seek_svc.seek(base_q)
            r_scaled = seek_svc.seek(scaled_q)
            self.assertEqual(
                [(c.canonical_hull_id, c.slot_id) for c in r_base.candidates],
                [(c.canonical_hull_id, c.slot_id) for c in r_scaled.candidates],
            )
        finally:
            store.close()

    def test_ips_debiasing_lifts_low_exposure_tail_bay_rov(self) -> None:
        store = self._seed_store()
        try:
            seek_svc = RovWindowSeekService(store=store)
            q = {
                "min_depth_m": 2500,
                "deck_bays": ["A-STERN-LARS", "C-STBD-MOONPOOL", "D-AUX-DAVIT"],
                "start_utc": "2026-06-08T02:00:00Z",
                "end_utc": "2026-06-08T06:00:00Z",
                "target_telemetry": [425.0, 1000.0, 218.0, 0.96],
                "top_k": 5,
                "apply_ips_debias": True,
            }
            res = seek_svc.seek(q)
            self.assertEqual(res.status, "OK")
            # Tail bay D-AUX-DAVIT (propensity=0.31) gets higher IPS weight than A-STERN-LARS (0.92)
            by_hull = {c.canonical_hull_id: c for c in res.candidates}
            self.assertGreater(by_hull["ROV-WAL-07"].ips_weight, by_hull["ROV-HMS-02"].ips_weight)
            self.assertEqual(res.candidates[0].canonical_hull_id, "ROV-WAL-07")
        finally:
            store.close()

    def test_empty_candidate_pool_returns_safe_code_after_all_revoked(self) -> None:
        store = self._seed_store()
        try:
            swell = SwellCancelRevService(store=store)
            swell.process_cancellations(
                [
                    {
                        "hull_name": "ROV-HMS-02",
                        "slot_id": "S-STERN",
                        "deck_bay": "A-STERN-LARS",
                        "hs_meters": 4.0,
                        "tp_seconds": 9.0,
                        "cancel_seq": 1,
                        "revoked_at_utc": "2026-06-08T00:10:00Z",
                    }
                ]
            )
            seek_svc = RovWindowSeekService(store=store, swell_service=swell)
            res = seek_svc.seek(
                {
                    "min_depth_m": 2500,
                    "deck_bays": ["A-STERN-LARS"],
                    "start_utc": "2026-06-08T02:00:00Z",
                    "end_utc": "2026-06-08T06:00:00Z",
                    "target_telemetry": [420.0, 980.0, 215.0, 0.94],
                }
            )
            self.assertEqual(res.status, "EMPTY_CANDIDATE_POOL")
            self.assertEqual(res.filtered_revoked_count, 1)
            self.assertEqual(res.candidates, ())
        finally:
            store.close()

    def test_evaluate_seek_metrics_zero_relevant_safe(self) -> None:
        report = evaluate_seek_metrics(
            ranked_keys=[("ROV-HMS-02", "S-STERN")],
            relevant_keys=set(),
            k=5,
        )
        self.assertEqual(report.status, "NO_RELEVANT_SLOTS")
        self.assertIsNone(report.ndcg_at_k)
        self.assertIsNone(report.recall_at_k)
        self.assertEqual(report.empty_query_count, 1)

    def test_safe_cosine_similarity_zero_vector_returns_zero(self) -> None:
        self.assertEqual(safe_cosine_similarity((0.0, 0.0, 0.0, 0.0), (1.0, 2.0, 3.0, 4.0)), 0.0)
        self.assertAlmostEqual(safe_cosine_similarity((1.0, 0.0), (1.0, 0.0)), 1.0, places=9)

    def test_config_hash_change_invalidates_seek_cache(self) -> None:
        store = self._seed_store()
        try:
            seg = DepthCellSegService(store=store)
            seek_svc = RovWindowSeekService(store=store, segment_service=seg)
            q = {
                "min_depth_m": 2500,
                "deck_bays": ["A-STERN-LARS", "C-STBD-MOONPOOL"],
                "start_utc": "2026-06-08T02:00:00Z",
                "end_utc": "2026-06-08T06:00:00Z",
                "target_telemetry": [425.0, 1000.0, 218.0, 0.96],
            }
            r1 = seek_svc.seek(q)
            r2 = seek_svc.seek(q)
            self.assertFalse(r1.cache_hit)
            self.assertTrue(r2.cache_hit)

            new_policy = dict(store.policy_cfg)
            new_policy["rrf_k"] = 30
            store.refresh_policy_config(new_policy_cfg=new_policy)

            r3 = seek_svc.seek(q)
            self.assertFalse(r3.cache_hit)
            self.assertNotEqual(r3.config_hash, r1.config_hash)
            self.assertGreaterEqual(seek_svc.eviction_count, 1)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
