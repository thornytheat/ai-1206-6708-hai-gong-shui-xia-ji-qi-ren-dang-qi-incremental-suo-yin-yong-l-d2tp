"""Service facade for Welford streaming normalization and batch-invariant ROV ranking."""

from __future__ import annotations

from typing import Any

from subsea_rov_index.core import RovWalStore, default_config_dir, load_json_config
from subsea_rov_index.dive_ready_rank.contracts import (
    EpochFeatureReference,
    RankableCandidate,
    RankedDiveResult,
)
from subsea_rov_index.dive_ready_rank.welford_scorer import (
    fit_epoch_welford_reference,
    score_batch_invariant,
)
from subsea_rov_index.rov_window_seek.contracts import SeekResult


class DiveReadyRankService:
    """Provides zero-variance-safe Welford normalization & batch-invariant ranking."""

    def __init__(
        self,
        store: RovWalStore | None = None,
        policy_cfg: dict[str, Any] | None = None,
    ) -> None:
        self._store = store
        self._policy_cfg = policy_cfg or (
            store.policy_cfg
            if store is not None
            else load_json_config(default_config_dir() / "rov_deck_policy.json")
        )
        self._references: dict[str, EpochFeatureReference] = {}

    def _feature_names(self) -> tuple[str, ...]:
        weights = self._policy_cfg.get("ranking_feature_weights", {})
        return tuple(sorted(str(k) for k in weights.keys()))

    def fit_and_register_reference(
        self,
        feature_rows: list[dict[str, float]],
        epoch_seq: int,
        config_hash: str,
    ) -> EpochFeatureReference:
        ref = fit_epoch_welford_reference(
            feature_rows=feature_rows,
            feature_names=self._feature_names(),
            epoch_seq=epoch_seq,
            config_hash=config_hash,
        )
        self._references[config_hash] = ref
        return ref

    def get_active_reference(self) -> EpochFeatureReference:
        if self._store is None:
            if not self._references:
                return EpochFeatureReference(epoch_seq=0, config_hash="", stats={})
            return next(reversed(self._references.values()))

        state = self._store.active_state()
        if state.config_hash in self._references:
            return self._references[state.config_hash]

        snap = self._store.get_snapshot(state.active_epoch)
        if snap is not None and snap.get("welford_ref"):
            ref = EpochFeatureReference.from_dict(snap["welford_ref"])
            if ref.config_hash == state.config_hash:
                self._references[state.config_hash] = ref
                return ref

        slot_dicts = (
            snap["slots"]
            if snap is not None and snap.get("slots")
            else self._store.load_epoch_slots(state.active_epoch)
        )
        feature_rows = [dict(slot.get("feature_metrics", {})) for slot in slot_dicts]
        return self.fit_and_register_reference(
            feature_rows=feature_rows,
            epoch_seq=state.active_epoch,
            config_hash=state.config_hash,
        )

    def rank_seek_result(
        self,
        seek_result: SeekResult,
        extra_padding: int = 0,
        reference: EpochFeatureReference | None = None,
    ) -> RankedDiveResult:
        ref = reference or self.get_active_reference()
        if seek_result.status == "EMPTY_CANDIDATE_POOL" or not seek_result.candidates:
            return RankedDiveResult(
                status="EMPTY_CANDIDATE_POOL",
                reason_code=seek_result.reason_code,
                epoch_seq=seek_result.epoch_seq,
                config_hash=seek_result.config_hash,
                active_candidate_count=0,
                padded_masked_count=max(0, extra_padding),
                items=(),
            )
        candidates = [RankableCandidate.from_seek_candidate(c) for c in seek_result.candidates]
        for pad_i in range(max(0, extra_padding)):
            candidates.append(RankableCandidate.padding_dummy(pad_i))
        policy_cfg = self._store.policy_cfg if self._store is not None else self._policy_cfg
        return score_batch_invariant(candidates, ref, policy_cfg)

    def rank_candidates(
        self,
        candidates: list[RankableCandidate],
        reference: EpochFeatureReference | None = None,
    ) -> RankedDiveResult:
        ref = reference or self.get_active_reference()
        policy_cfg = self._store.policy_cfg if self._store is not None else self._policy_cfg
        return score_batch_invariant(candidates, ref, policy_cfg)
