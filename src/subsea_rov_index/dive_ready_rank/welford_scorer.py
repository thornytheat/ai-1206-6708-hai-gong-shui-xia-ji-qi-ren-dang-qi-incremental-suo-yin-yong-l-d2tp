"""One-pass Welford feature statistics and batch-invariant readiness scoring."""

from __future__ import annotations

import math
from typing import Any

from subsea_rov_index.core import validate_ranking_weights_unity
from subsea_rov_index.dive_ready_rank.contracts import (
    EpochFeatureReference,
    FeatureColumnStat,
    RankableCandidate,
    RankedDiveResult,
    RankedRovItem,
)

_ZERO_VARIANCE_FLOOR = 1e-18


class WelfordAccumulator:
    """Numerically stable single-pass mean and variance accumulator."""

    def __init__(self, feature_name: str) -> None:
        self.feature_name = feature_name
        self.count = 0
        self.mean = 0.0
        self._m2 = 0.0

    def update(self, value: float) -> None:
        if not math.isfinite(value):
            return
        self.count += 1
        delta = value - self.mean
        self.mean += delta / float(self.count)
        delta2 = value - self.mean
        self._m2 += delta * delta2

    def finalize(self) -> FeatureColumnStat:
        if self.count <= 0:
            return FeatureColumnStat(self.feature_name, 0, 0.0, 0.0)
        variance = max(0.0, self._m2 / float(self.count))
        return FeatureColumnStat(
            feature_name=self.feature_name,
            count=self.count,
            mean=self.mean,
            variance=variance,
        )


def fit_epoch_welford_reference(
    feature_rows: list[dict[str, float]],
    feature_names: tuple[str, ...],
    epoch_seq: int,
    config_hash: str,
) -> EpochFeatureReference:
    accumulators = {name: WelfordAccumulator(name) for name in feature_names}
    for row in feature_rows:
        for name in feature_names:
            if name in row:
                accumulators[name].update(float(row[name]))
    return EpochFeatureReference(
        epoch_seq=epoch_seq,
        config_hash=config_hash,
        stats={name: acc.finalize() for name, acc in accumulators.items()},
    )


def normalize_feature_value(value: float, stat: FeatureColumnStat, eps: float) -> float:
    if not math.isfinite(value) or stat.count <= 0:
        return 0.0
    if stat.variance <= _ZERO_VARIANCE_FLOOR:
        return 0.0
    denom = math.sqrt(stat.variance + max(eps, 1e-15))
    if denom <= 0.0 or not math.isfinite(denom):
        return 0.0
    z_val = (value - stat.mean) / denom
    return z_val if math.isfinite(z_val) else 0.0


def score_batch_invariant(
    candidates: list[RankableCandidate],
    reference: EpochFeatureReference,
    policy_cfg: dict[str, Any],
) -> RankedDiveResult:
    """Rank unpadded candidates independently using frozen epoch Welford statistics."""
    dec_weights = validate_ranking_weights_unity(policy_cfg.get("ranking_feature_weights", {}))
    float_weights = {k: float(v) for k, v in dec_weights.items()}
    eps = float(policy_cfg.get("welford_eps", 1e-12))

    padded_count = 0
    scored_rows: list[tuple[RankableCandidate, float, dict[str, float]]] = []
    for cand in candidates:
        if cand.is_padded:
            padded_count += 1
            continue
        norm_feats: dict[str, float] = {}
        weighted_z = 0.0
        for feat_name, weight in float_weights.items():
            raw_val = float(cand.feature_metrics.get(feat_name, 0.0))
            stat = reference.stats.get(
                feat_name,
                FeatureColumnStat(feat_name, 0, 0.0, 0.0),
            )
            z_val = normalize_feature_value(raw_val, stat, eps)
            norm_feats[feat_name] = z_val
            weighted_z += weight * z_val

        # Combine frozen Welford feature utility with RRF/IPS seek affinity per-item independently
        readiness = weighted_z + (0.25 * cand.fused_score)
        scored_rows.append((cand, readiness, norm_feats))

    if not scored_rows:
        return RankedDiveResult(
            status="EMPTY_CANDIDATE_POOL",
            reason_code="NO_UNPADDED_CANDIDATES",
            epoch_seq=reference.epoch_seq,
            config_hash=reference.config_hash,
            active_candidate_count=0,
            padded_masked_count=padded_count,
            items=(),
        )

    scored_rows.sort(
        key=lambda row: (-row[1], row[0].canonical_hull_id, row[0].slot_id)
    )
    ranked_items = tuple(
        RankedRovItem(
            rank=idx,
            canonical_hull_id=cand.canonical_hull_id,
            slot_id=cand.slot_id,
            deck_bay=cand.deck_bay,
            depth_rating_m=cand.depth_rating_m,
            readiness_score=readiness,
            normalized_features=norm_feats,
            fused_seek_score=cand.fused_score,
        )
        for idx, (cand, readiness, norm_feats) in enumerate(scored_rows, start=1)
    )
    return RankedDiveResult(
        status="OK",
        reason_code="BATCH_INVARIANT_RANKED",
        epoch_seq=reference.epoch_seq,
        config_hash=reference.config_hash,
        active_candidate_count=len(ranked_items),
        padded_masked_count=padded_count,
        items=ranked_items,
    )
