"""Service facade for multi-path ROV window retrieval with config-hash cache invalidation."""

from __future__ import annotations

import threading
from typing import Any

from subsea_rov_index.core import RovWalStore, default_config_dir, load_json_config
from subsea_rov_index.depth_cell_seg import DepthCellSegService, SegmentQueryFilter
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.rov_window_seek.contracts import SeekQuery, SeekResult
from subsea_rov_index.rov_window_seek.multipath_rrf import fuse_multipath_candidates
from subsea_rov_index.swell_cancel_rev import SwellCancelRevService


class RovWindowSeekService:
    """Executes RRF + IPS multi-path ROV retrieval while excluding revoked tombstones."""

    def __init__(
        self,
        store: RovWalStore | None = None,
        segment_service: DepthCellSegService | None = None,
        swell_service: SwellCancelRevService | None = None,
        policy_cfg: dict[str, Any] | None = None,
    ) -> None:
        self._store = store
        self._segment_service = segment_service or DepthCellSegService(store=store)
        self._swell_service = swell_service or SwellCancelRevService(store=store)
        self._policy_cfg = policy_cfg or (
            store.policy_cfg
            if store is not None
            else load_json_config(default_config_dir() / "rov_deck_policy.json")
        )
        self._lock = threading.RLock()
        self._cache: dict[tuple[str, str], SeekResult] = {}
        self._evictions = 0
        if self._store is not None:
            self._store.register_cache_observer("rov_window_seek", self.invalidate_for_config)

    def invalidate_for_config(self, active_config_hash: str) -> int:
        with self._lock:
            stale = [key for key in self._cache if key[0] != active_config_hash]
            for key in stale:
                del self._cache[key]
                self._evictions += 1
            return len(stale)

    @property
    def eviction_count(self) -> int:
        with self._lock:
            return self._evictions

    def seek(self, raw_query: dict[str, Any] | SeekQuery) -> SeekResult:
        query = raw_query if isinstance(raw_query, SeekQuery) else SeekQuery.from_dict(raw_query)
        window = DiveDeltaIngestService.parse_window(query.start_utc, query.end_utc)

        if self._store is not None:
            state = self._store.active_state()
            expected_hash = self._store.recompute_active_hash()
            active_hash = state.config_hash if state.config_hash == expected_hash else expected_hash
            epoch_seq = state.active_epoch
            policy_cfg = self._store.policy_cfg
        else:
            seg = self._segment_service.get_active_segment()
            active_hash = seg.config_hash
            epoch_seq = seg.epoch_seq
            policy_cfg = self._policy_cfg

        self.invalidate_for_config(active_hash)
        cache_key = (active_hash, query.digest())
        with self._lock:
            cached = self._cache.get(cache_key)
            if cached is not None:
                return SeekResult(
                    status=cached.status,
                    reason_code=cached.reason_code,
                    epoch_seq=cached.epoch_seq,
                    config_hash=cached.config_hash,
                    filtered_revoked_count=cached.filtered_revoked_count,
                    candidates=cached.candidates,
                    cache_hit=True,
                )

        flt = SegmentQueryFilter(
            min_depth_m=query.min_depth_m,
            deck_bays=query.deck_bays,
            query_window=window,
        )
        raw_hits = self._segment_service.match_segment(flt, policy_cfg=policy_cfg)
        eligible_hits = []
        revoked_filtered = 0
        for entry, seg_score in raw_hits:
            if self._swell_service.is_revoked(entry.canonical_hull_id, entry.slot_id):
                revoked_filtered += 1
                continue
            eligible_hits.append((entry, seg_score))

        if not eligible_hits:
            result = SeekResult(
                status="EMPTY_CANDIDATE_POOL",
                reason_code="ALL_SLOTS_REVOKED_OR_OUT_OF_RANGE",
                epoch_seq=epoch_seq,
                config_hash=active_hash,
                filtered_revoked_count=revoked_filtered,
                candidates=(),
                cache_hit=False,
            )
        else:
            fused = fuse_multipath_candidates(
                segment_hits=eligible_hits,
                target_telemetry=query.target_telemetry,
                policy_cfg=policy_cfg,
                top_k=query.top_k,
                apply_ips_debias=query.apply_ips_debias,
                seg_score_scale=query.seg_score_scale,
                cos_score_scale=query.cos_score_scale,
            )
            result = SeekResult(
                status="OK",
                reason_code="ELIGIBLE_CANDIDATES_FOUND",
                epoch_seq=epoch_seq,
                config_hash=active_hash,
                filtered_revoked_count=revoked_filtered,
                candidates=tuple(fused),
                cache_hit=False,
            )

        with self._lock:
            self._cache[cache_key] = result
        return result
