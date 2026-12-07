"""Unit tests for rov_dispatch_log module."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from subsea_rov_index.core import RovWalStore
from subsea_rov_index.dive_ready_rank import RankedDiveResult, RankedRovItem
from subsea_rov_index.rov_dispatch_log import RovDispatchLogService
from subsea_rov_index.swell_cancel_rev import SwellTombstoneEntry


class TestRovDispatchLog(unittest.TestCase):
    def _sample_ranked(self, epoch_seq: int = 1, cfg_hash: str = "hash-1") -> RankedDiveResult:
        return RankedDiveResult(
            status="OK",
            reason_code="BATCH_INVARIANT_RANKED",
            epoch_seq=epoch_seq,
            config_hash=cfg_hash,
            active_candidate_count=1,
            padded_masked_count=0,
            items=(
                RankedRovItem(
                    rank=1,
                    canonical_hull_id="ROV-KP-04",
                    slot_id="SLOT-KP04-DEEP",
                    deck_bay="C-STBD-MOONPOOL",
                    depth_rating_m=4200,
                    readiness_score=0.912345,
                    normalized_features={"thruster_health": 0.5},
                    fused_seek_score=0.031,
                ),
            ),
        )

    def _sample_tombstone(self) -> SwellTombstoneEntry:
        return SwellTombstoneEntry(
            canonical_hull_id="ROV-HMS-02",
            slot_id="SLOT-HMS02-AM",
            cancel_seq=502,
            deck_bay="A-STERN-LARS",
            hs_meters=3.9,
            tp_seconds=10.2,
            reason_code="SWELL_HS_EXCEEDED",
            revoked_at_utc="2026-06-08T00:50:00Z",
            epoch_seq=1,
        )

    def test_record_and_verify_dispatch_voucher_digest(self) -> None:
        svc = RovDispatchLogService()
        voucher = svc.record_voucher(
            voucher_kind="DISPATCH_VIEW",
            ranked_result=self._sample_ranked(),
            tombstones=[self._sample_tombstone()],
            reason_summary="READY_FOR_DISPATCH",
            epoch_seq=1,
            active_version=2,
            config_hash="hash-1",
        )
        self.assertTrue(svc.verify_voucher(voucher))
        self.assertEqual(len(voucher.items), 1)
        self.assertEqual(len(voucher.revoked_tombstones), 1)

    def test_tampered_voucher_fails_digest_verification(self) -> None:
        svc = RovDispatchLogService()
        voucher = svc.record_voucher(
            voucher_kind="SWELL_ROLLBACK_VOUCHER",
            ranked_result=None,
            tombstones=[self._sample_tombstone()],
            reason_summary="ORIGINAL_REASON",
            epoch_seq=1,
            active_version=3,
            config_hash="hash-rb",
        )
        tampered = type(voucher)(
            voucher_id=voucher.voucher_id,
            voucher_kind=voucher.voucher_kind,
            epoch_seq=voucher.epoch_seq,
            active_version=voucher.active_version,
            config_hash=voucher.config_hash,
            items=voucher.items,
            revoked_tombstones=voucher.revoked_tombstones,
            reason_summary="TAMPERED_REASON",
            created_at_utc=voucher.created_at_utc,
            voucher_digest=voucher.voucher_digest,
        )
        self.assertFalse(svc.verify_voucher(tampered))

    def test_atomic_json_export_creates_valid_file_without_leftover_tmp(self) -> None:
        svc = RovDispatchLogService()
        svc.record_voucher(
            voucher_kind="DISPATCH_VIEW",
            ranked_result=self._sample_ranked(),
            tombstones=[],
            reason_summary="EXPORT_CHECK",
            epoch_seq=1,
            active_version=2,
            config_hash="hash-exp",
        )
        with tempfile.TemporaryDirectory() as tmp_dir:
            export_path = Path(tmp_dir) / "nested" / "vouchers.json"
            receipt = svc.export_archive_json(export_path=export_path)
            self.assertTrue(export_path.exists())
            leftover_tmps = list(export_path.parent.glob("*.tmp"))
            self.assertEqual(leftover_tmps, [])
            loaded = json.loads(export_path.read_text(encoding="utf-8"))
            self.assertEqual(loaded["voucher_count"], 1)
            self.assertEqual(receipt.voucher_count, 1)

    def test_config_hash_change_separates_active_and_historical_vouchers(self) -> None:
        store = RovWalStore(":memory:")
        try:
            svc = RovDispatchLogService(store=store)
            state1 = store.active_state()
            svc.record_voucher(
                voucher_kind="DISPATCH_VIEW",
                ranked_result=self._sample_ranked(state1.active_epoch, state1.config_hash),
                tombstones=[],
                reason_summary="BEFORE_POLICY_REFRESH",
            )
            snap1 = svc.query_archive()
            self.assertEqual(len(snap1.active_vouchers), 1)
            self.assertEqual(len(snap1.historical_vouchers), 0)

            new_policy = dict(store.policy_cfg)
            new_policy["rrf_k"] = 50
            store.refresh_policy_config(new_policy_cfg=new_policy)

            snap2 = svc.query_archive()
            self.assertEqual(len(snap2.active_vouchers), 0)
            self.assertEqual(len(snap2.historical_vouchers), 1)
            self.assertGreaterEqual(snap2.cache_evictions, 1)
        finally:
            store.close()

    def test_filter_vouchers_by_epoch_seq(self) -> None:
        store = RovWalStore(":memory:")
        try:
            svc = RovDispatchLogService(store=store)
            state = store.active_state()
            svc.record_voucher("DISPATCH_VIEW", None, [], "EP0", epoch_seq=0, active_version=1, config_hash=state.config_hash)
            svc.record_voucher("DISPATCH_VIEW", None, [], "EP2", epoch_seq=2, active_version=2, config_hash="other-hash")

            ep0_archive = svc.query_archive(epoch_seq=0)
            self.assertEqual(len(ep0_archive.active_vouchers), 1)
            self.assertEqual(ep0_archive.historical_vouchers, ())
        finally:
            store.close()

    def test_empty_archive_query_and_export(self) -> None:
        svc = RovDispatchLogService()
        snap = svc.query_archive()
        self.assertEqual(snap.active_vouchers, ())
        self.assertEqual(snap.historical_vouchers, ())
        with tempfile.TemporaryDirectory() as tmp_dir:
            receipt = svc.export_archive_json(export_path=Path(tmp_dir) / "empty.json")
            self.assertEqual(receipt.voucher_count, 0)


if __name__ == "__main__":
    unittest.main()
