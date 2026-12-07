"""Service facade coordinating optimistic epoch switch/rollback and downstream invalidation."""

from __future__ import annotations

from typing import Any

from subsea_rov_index.core import RovWalStore, compute_config_hash
from subsea_rov_index.depth_cell_seg import DepthCellSegService
from subsea_rov_index.dive_delta_ingest import CanonicalDiveSlot, DiveDeltaIngestService
from subsea_rov_index.dive_ready_rank import DiveReadyRankService
from subsea_rov_index.rov_dispatch_log import RovDispatchLogService
from subsea_rov_index.rov_snap_registry.contracts import (
    EpochStageSummary,
    SnapshotSwitchReceipt,
)
from subsea_rov_index.rov_snap_registry.epoch_controller import (
    assert_acyclic_lineage,
    detect_lineage_cycle,
)
from subsea_rov_index.rov_window_seek import RovWindowSeekService
from subsea_rov_index.swell_cancel_rev import SwellCancelRevService


class RovSnapRegistryService:
    """Orchestrates snapshot staging, optimistic switching/rollback, and multi-module invalidation."""

    def __init__(
        self,
        store: RovWalStore,
        ingest_service: DiveDeltaIngestService | None = None,
        segment_service: DepthCellSegService | None = None,
        swell_service: SwellCancelRevService | None = None,
        seek_service: RovWindowSeekService | None = None,
        rank_service: DiveReadyRankService | None = None,
        dispatch_service: RovDispatchLogService | None = None,
    ) -> None:
        self._store = store
        self._ingest = ingest_service or DiveDeltaIngestService(store=store)
        self._segment = segment_service or DepthCellSegService(store=store)
        self._swell = swell_service or SwellCancelRevService(store=store, ingest_service=self._ingest)
        self._seek = seek_service or RovWindowSeekService(
            store=store,
            segment_service=self._segment,
            swell_service=self._swell,
        )
        self._rank = rank_service or DiveReadyRankService(store=store)
        self._dispatch = dispatch_service or RovDispatchLogService(store=store)

    def stage_epoch_snapshot(
        self,
        epoch_seq: int,
        label: str,
        raw_deltas: list[dict[str, Any]],
        parent_epoch: int | None = None,
        alias_groups: list[list[str]] | None = None,
        extra_lineage_edges: list[tuple[int, int | None]] | None = None,
    ) -> EpochStageSummary:
        existing_lineage = self._store.list_snapshot_lineage()
        if extra_lineage_edges:
            existing_lineage = existing_lineage + list(extra_lineage_edges)
        assert_acyclic_lineage(existing_lineage, epoch_seq, parent_epoch)

        self._ingest.ingest_deltas(
            raw_deltas=raw_deltas,
            alias_groups=alias_groups,
            target_epoch=epoch_seq,
        )
        raw_slots = self._store.load_epoch_slots(epoch_seq)
        active_slots: list[dict[str, Any]] = []
        revoked_filtered = 0
        for raw_slot in raw_slots:
            slot = CanonicalDiveSlot.from_dict(raw_slot)
            if self._swell.is_revoked(slot.canonical_hull_id, slot.slot_id):
                revoked_filtered += 1
                continue
            active_slots.append(raw_slot)

        cfg_hash = compute_config_hash(self._store.policy_cfg, self._store.swell_cfg, epoch_seq)
        feature_rows = [dict(s.get("feature_metrics", {})) for s in active_slots]
        welford_ref = self._rank.fit_and_register_reference(
            feature_rows=feature_rows,
            epoch_seq=epoch_seq,
            config_hash=cfg_hash,
        )
        saved_hash = self._store.save_snapshot(
            epoch_seq=epoch_seq,
            parent_epoch=parent_epoch,
            label=label,
            slots_payload=active_slots,
            welford_ref=welford_ref.to_dict(),
        )
        return EpochStageSummary(
            epoch_seq=epoch_seq,
            parent_epoch=parent_epoch,
            label=label,
            config_hash=saved_hash,
            slot_count=len(active_slots),
            revoked_filtered_count=revoked_filtered,
        )

    def verify_lineage_dag(self, extra_edges: dict[int, list[int]] | None = None) -> None:
        adjacency: dict[int, list[int]] = {}
        for epoch_seq, parent_epoch in self._store.list_snapshot_lineage():
            adjacency.setdefault(epoch_seq, [])
            if parent_epoch is not None:
                adjacency[epoch_seq].append(parent_epoch)
        if extra_edges:
            for src, dsts in extra_edges.items():
                adjacency.setdefault(src, []).extend(dsts)
        cycle = detect_lineage_cycle(adjacency)
        if cycle is not None:
            assert_acyclic_lineage([], cycle[0], cycle[1] if len(cycle) > 1 else cycle[0])

    def _propagate_invalidation(self, active_hash: str) -> tuple[str, ...]:
        self._segment.invalidate_for_config(active_hash)
        self._seek.invalidate_for_config(active_hash)
        self._dispatch.invalidate_for_config(active_hash)
        return ("depth_cell_seg", "rov_window_seek", "rov_dispatch_log")

    def switch_epoch(
        self,
        target_epoch: int,
        expected_version: int,
        reason: str = "EPOCH_SWITCH",
    ) -> SnapshotSwitchReceipt:
        prev_epoch = self._store.active_state().active_epoch
        new_state = self._store.switch_epoch_optimistic(
            target_epoch=target_epoch,
            expected_version=expected_version,
        )
        invalidated = self._propagate_invalidation(new_state.config_hash)
        self._segment.get_active_segment(force_rebuild=True)
        tombstones = self._swell.list_tombstones()
        voucher = self._dispatch.record_voucher(
            voucher_kind="DISPATCH_VIEW",
            ranked_result=None,
            tombstones=tombstones,
            reason_summary=reason,
            epoch_seq=new_state.active_epoch,
            active_version=new_state.active_version,
            config_hash=new_state.config_hash,
        )
        return SnapshotSwitchReceipt(
            action="SWITCH",
            previous_epoch=prev_epoch,
            active_epoch=new_state.active_epoch,
            active_version=new_state.active_version,
            config_hash=new_state.config_hash,
            invalidated_modules=invalidated,
            voucher_id=voucher.voucher_id,
            reason=reason,
        )

    def rollback_epoch(
        self,
        target_epoch: int,
        expected_version: int,
        reason: str = "SWELL_ROLLBACK",
    ) -> SnapshotSwitchReceipt:
        prev_epoch = self._store.active_state().active_epoch
        new_state = self._store.switch_epoch_optimistic(
            target_epoch=target_epoch,
            expected_version=expected_version,
        )
        invalidated = self._propagate_invalidation(new_state.config_hash)
        self._segment.get_active_segment(force_rebuild=True)
        tombstones = self._swell.list_tombstones()
        voucher = self._dispatch.record_voucher(
            voucher_kind="SWELL_ROLLBACK_VOUCHER",
            ranked_result=None,
            tombstones=tombstones,
            reason_summary=reason,
            epoch_seq=new_state.active_epoch,
            active_version=new_state.active_version,
            config_hash=new_state.config_hash,
        )
        return SnapshotSwitchReceipt(
            action="ROLLBACK",
            previous_epoch=prev_epoch,
            active_epoch=new_state.active_epoch,
            active_version=new_state.active_version,
            config_hash=new_state.config_hash,
            invalidated_modules=invalidated,
            voucher_id=voucher.voucher_id,
            reason=reason,
        )
