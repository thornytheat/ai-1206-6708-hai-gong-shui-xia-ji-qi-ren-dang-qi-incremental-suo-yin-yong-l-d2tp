"""Unit tests for rov_snap_registry module."""

from __future__ import annotations

import unittest

from subsea_rov_index.core import (
    RovWalStore,
    SnapshotLineageCycleError,
    SnapshotNotFoundError,
    StaleEpochVersionError,
)
from subsea_rov_index.depth_cell_seg import DepthCellSegService
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.dive_ready_rank import DiveReadyRankService
from subsea_rov_index.rov_dispatch_log import RovDispatchLogService
from subsea_rov_index.rov_snap_registry import RovSnapRegistryService
from subsea_rov_index.rov_snap_registry.epoch_controller import detect_lineage_cycle
from subsea_rov_index.rov_window_seek import RovWindowSeekService
from subsea_rov_index.swell_cancel_rev import SwellCancelRevService


class TestRovSnapRegistry(unittest.TestCase):
    def _delta(self, hull: str, slot_id: str, seq: int = 1, depth_m: int = 3200) -> dict:
        return {
            "hull_name": hull,
            "aliases": [],
            "slot_id": slot_id,
            "seq": seq,
            "depth_rating_m": depth_m,
            "deck_bay": "A-STERN-LARS",
            "start_utc": "2026-06-08T00:00:00Z",
            "end_utc": "2026-06-08T08:00:00Z",
            "telemetry_vector": [420.0, 980.0, 215.0, 0.94],
            "feature_metrics": {
                "thruster_health": 0.92,
                "tether_margin": 0.88,
                "crane_clearance": 0.90,
                "ips_affinity": 0.81,
            },
            "exposure_propensity": 0.85,
        }

    def _build_services(self, store: RovWalStore) -> tuple[
        RovSnapRegistryService,
        DepthCellSegService,
        RovWindowSeekService,
        RovDispatchLogService,
        SwellCancelRevService,
    ]:
        ingest = DiveDeltaIngestService(store=store)
        seg = DepthCellSegService(store=store)
        swell = SwellCancelRevService(store=store, ingest_service=ingest)
        seek = RovWindowSeekService(store=store, segment_service=seg, swell_service=swell)
        rank = DiveReadyRankService(store=store)
        dispatch = RovDispatchLogService(store=store)
        reg = RovSnapRegistryService(
            store=store,
            ingest_service=ingest,
            segment_service=seg,
            swell_service=swell,
            seek_service=seek,
            rank_service=rank,
            dispatch_service=dispatch,
        )
        return reg, seg, seek, dispatch, swell

    def test_optimistic_lock_rejects_stale_expected_version(self) -> None:
        store = RovWalStore(":memory:")
        try:
            reg, _, _, _, _ = self._build_services(store)
            reg.stage_epoch_snapshot(1, "ep-1", [self._delta("ROV-HMS-02", "S1")], parent_epoch=0)
            reg.stage_epoch_snapshot(2, "ep-2", [self._delta("ROV-KP-04", "S2")], parent_epoch=1)

            r1 = reg.switch_epoch(target_epoch=1, expected_version=1)
            self.assertEqual(r1.active_epoch, 1)
            self.assertEqual(r1.active_version, 2)

            # Stale expected_version=1 must fail and preserve active_epoch=1
            with self.assertRaises(StaleEpochVersionError):
                reg.switch_epoch(target_epoch=2, expected_version=1)
            self.assertEqual(store.active_state().active_epoch, 1)
            self.assertEqual(store.active_state().active_version, 2)
        finally:
            store.close()

    def test_switch_propagates_config_hash_invalidation_across_three_modules(self) -> None:
        store = RovWalStore(":memory:")
        try:
            reg, seg, seek, dispatch, _ = self._build_services(store)
            reg.stage_epoch_snapshot(1, "ep-1", [self._delta("ROV-HMS-02", "S1")], parent_epoch=0)
            reg.stage_epoch_snapshot(2, "ep-2", [self._delta("ROV-KP-04", "S2")], parent_epoch=1)

            reg.switch_epoch(target_epoch=1, expected_version=1)
            query = {
                "min_depth_m": 2000,
                "deck_bays": ["A-STERN-LARS"],
                "start_utc": "2026-06-08T01:00:00Z",
                "end_utc": "2026-06-08T05:00:00Z",
                "target_telemetry": [420.0, 980.0, 215.0, 0.94],
            }
            s1 = seek.seek(query)
            dispatch.query_archive()
            seg.get_active_segment()

            # Switch to epoch 2 (expected_version=2) -> must invalidate seg, seek, and dispatch caches
            r2 = reg.switch_epoch(target_epoch=2, expected_version=2)
            self.assertEqual(
                set(r2.invalidated_modules),
                {"depth_cell_seg", "rov_window_seek", "rov_dispatch_log"},
            )
            self.assertGreaterEqual(seg.stats().cache_evictions, 1)
            self.assertGreaterEqual(seek.eviction_count, 1)
            self.assertGreaterEqual(dispatch.query_archive().cache_evictions, 1)

            s2 = seek.seek(query)
            self.assertFalse(s2.cache_hit)
            self.assertNotEqual(s1.config_hash, s2.config_hash)
            self.assertEqual(s2.candidates[0].canonical_hull_id, "ROV-KP-04")
        finally:
            store.close()

    def test_rollback_preserves_swell_tombstones_no_resurrection(self) -> None:
        store = RovWalStore(":memory:")
        try:
            reg, _, seek, _, swell = self._build_services(store)
            reg.stage_epoch_snapshot(
                1,
                "ep-1",
                [self._delta("ROV-HMS-02", "S-ABORT"), self._delta("ROV-KP-04", "S-SAFE")],
                parent_epoch=0,
            )
            reg.switch_epoch(target_epoch=1, expected_version=1)
            reg.stage_epoch_snapshot(2, "ep-2", [self._delta("ROV-KP-04", "S-SAFE")], parent_epoch=1)
            reg.switch_epoch(target_epoch=2, expected_version=2)

            # Swell revokes S-ABORT which existed in epoch 1
            swell.process_cancellations(
                [
                    {
                        "hull_name": "ROV-HMS-02",
                        "slot_id": "S-ABORT",
                        "deck_bay": "A-STERN-LARS",
                        "hs_meters": 4.2,
                        "tp_seconds": 10.0,
                        "cancel_seq": 88,
                        "revoked_at_utc": "2026-06-08T01:00:00Z",
                    }
                ]
            )
            rb = reg.rollback_epoch(target_epoch=1, expected_version=3, reason="SWELL_ABORT_ROLLBACK")
            self.assertEqual(rb.action, "ROLLBACK")
            self.assertEqual(rb.active_epoch, 1)

            res = seek.seek(
                {
                    "min_depth_m": 2000,
                    "deck_bays": ["A-STERN-LARS"],
                    "start_utc": "2026-06-08T01:00:00Z",
                    "end_utc": "2026-06-08T05:00:00Z",
                    "target_telemetry": [420.0, 980.0, 215.0, 0.94],
                }
            )
            returned_slots = [c.slot_id for c in res.candidates]
            self.assertNotIn("S-ABORT", returned_slots)
            self.assertIn("S-SAFE", returned_slots)
        finally:
            store.close()

    def test_non_recursive_cycle_detection_blocks_deep_and_short_cycles(self) -> None:
        # Deep linear chain > 1500 nodes must not overflow recursion stack
        deep_adj = {i: [i - 1] for i in range(1, 1600)}
        deep_adj[0] = []
        self.assertIsNone(detect_lineage_cycle(deep_adj))

        # Cycle 10 -> 20 -> 30 -> 10
        cyclic_adj = {10: [20], 20: [30], 30: [10]}
        cycle = detect_lineage_cycle(cyclic_adj)
        self.assertIsNotNone(cycle)
        self.assertEqual(cycle[0], cycle[-1])

    def test_stage_epoch_snapshot_rejects_lineage_cycle(self) -> None:
        store = RovWalStore(":memory:")
        try:
            reg, _, _, _, _ = self._build_services(store)
            with self.assertRaises(SnapshotLineageCycleError):
                reg.stage_epoch_snapshot(
                    epoch_seq=5,
                    label="self-loop",
                    raw_deltas=[],
                    parent_epoch=5,
                )
        finally:
            store.close()

    def test_switch_unknown_snapshot_raises_not_found(self) -> None:
        store = RovWalStore(":memory:")
        try:
            reg, _, _, _, _ = self._build_services(store)
            with self.assertRaises(SnapshotNotFoundError):
                reg.switch_epoch(target_epoch=999, expected_version=1)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
