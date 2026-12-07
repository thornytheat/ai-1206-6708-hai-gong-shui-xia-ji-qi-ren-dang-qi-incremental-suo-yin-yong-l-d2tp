"""Service facade for depth-cell inverted segment indexing with config-hash cache invalidation."""

from __future__ import annotations

import threading
from typing import Any

from subsea_rov_index.core import RovWalStore
from subsea_rov_index.depth_cell_seg.contracts import (
    DepthDeckSegment,
    SegmentEntry,
    SegmentQueryFilter,
    SegmentStats,
    slots_from_dicts,
)
from subsea_rov_index.depth_cell_seg.segment_builder import (
    build_inverted_segment,
    query_inverted_segment,
)
from subsea_rov_index.dive_delta_ingest.contracts import CanonicalDiveSlot


class DepthCellSegService:
    """Maintains config-hash-bound immutable depth-deck inverted segments."""

    def __init__(self, store: RovWalStore | None = None) -> None:
        self._store = store
        self._lock = threading.RLock()
        self._cache: dict[str, DepthDeckSegment] = {}
        self._cache_hits = 0
        self._cache_misses = 0
        self._cache_evictions = 0
        if self._store is not None:
            self._store.register_cache_observer("depth_cell_seg", self.invalidate_for_config)

    def invalidate_for_config(self, active_config_hash: str) -> int:
        with self._lock:
            stale_keys = [k for k in self._cache if k != active_config_hash]
            for k in stale_keys:
                del self._cache[k]
                self._cache_evictions += 1
            return len(stale_keys)

    def build_standalone_segment(
        self,
        slots: list[CanonicalDiveSlot],
        epoch_seq: int,
        config_hash: str,
        policy_cfg: dict[str, Any],
    ) -> DepthDeckSegment:
        segment = build_inverted_segment(slots, epoch_seq, config_hash, policy_cfg)
        with self._lock:
            self.invalidate_for_config(config_hash)
            self._cache[config_hash] = segment
        return segment

    def get_active_segment(self, force_rebuild: bool = False) -> DepthDeckSegment:
        if self._store is None:
            with self._lock:
                if not self._cache:
                    raise ValueError("No standalone segment built and no store attached.")
                return next(iter(self._cache.values()))

        state = self._store.active_state()
        expected_hash = self._store.recompute_active_hash()
        active_hash = state.config_hash if state.config_hash == expected_hash else expected_hash

        with self._lock:
            self.invalidate_for_config(active_hash)
            if not force_rebuild and active_hash in self._cache:
                self._cache_hits += 1
                return self._cache[active_hash]

            self._cache_misses += 1
            snap = self._store.get_snapshot(state.active_epoch)
            if snap is not None and snap.get("slots"):
                slots = slots_from_dicts(snap["slots"])
            else:
                slots = slots_from_dicts(self._store.load_epoch_slots(state.active_epoch))
            segment = build_inverted_segment(
                slots=slots,
                epoch_seq=state.active_epoch,
                config_hash=active_hash,
                policy_cfg=self._store.policy_cfg,
            )
            self._cache[active_hash] = segment
            return segment

    def match_segment(
        self,
        flt: SegmentQueryFilter,
        policy_cfg: dict[str, Any] | None = None,
        segment: DepthDeckSegment | None = None,
    ) -> list[tuple[SegmentEntry, float]]:
        seg = segment if segment is not None else self.get_active_segment()
        cfg = policy_cfg or (self._store.policy_cfg if self._store is not None else {})
        return query_inverted_segment(seg, flt, cfg)

    def stats(self) -> SegmentStats:
        seg = self.get_active_segment()
        with self._lock:
            return SegmentStats(
                epoch_seq=seg.epoch_seq,
                config_hash=seg.config_hash,
                entry_count=seg.total_entries(),
                tier_counts={k: len(v) for k, v in sorted(seg.tier_postings.items())},
                bay_counts={k: len(v) for k, v in sorted(seg.bay_postings.items())},
                cache_hits=self._cache_hits,
                cache_misses=self._cache_misses,
                cache_evictions=self._cache_evictions,
                slot_source_count=seg.total_entries(),
            )
