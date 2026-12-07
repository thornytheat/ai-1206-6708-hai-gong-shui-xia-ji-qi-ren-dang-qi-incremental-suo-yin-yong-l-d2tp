"""Public contracts for Welford normalization and batch-invariant readiness ranking."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from subsea_rov_index.rov_window_seek.contracts import SeekCandidate


@dataclass(frozen=True)
class FeatureColumnStat:
    feature_name: str
    count: int
    mean: float
    variance: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "count": self.count,
            "mean": self.mean,
            "variance": self.variance,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FeatureColumnStat:
        return cls(
            feature_name=str(data["feature_name"]),
            count=int(data["count"]),
            mean=float(data["mean"]),
            variance=float(data["variance"]),
        )


@dataclass(frozen=True)
class EpochFeatureReference:
    """Frozen per-epoch Welford reference statistics ensuring batch invariance."""

    epoch_seq: int
    config_hash: str
    stats: dict[str, FeatureColumnStat]

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_seq": self.epoch_seq,
            "config_hash": self.config_hash,
            "stats": {k: v.to_dict() for k, v in sorted(self.stats.items())},
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> EpochFeatureReference:
        raw_stats = data.get("stats", {})
        return cls(
            epoch_seq=int(data.get("epoch_seq", 0)),
            config_hash=str(data.get("config_hash", "")),
            stats={str(k): FeatureColumnStat.from_dict(v) for k, v in raw_stats.items()},
        )


@dataclass(frozen=True)
class RankableCandidate:
    canonical_hull_id: str
    slot_id: str
    deck_bay: str
    depth_rating_m: int
    fused_score: float
    feature_metrics: dict[str, float]
    is_padded: bool = False

    @classmethod
    def from_seek_candidate(cls, cand: SeekCandidate) -> RankableCandidate:
        return cls(
            canonical_hull_id=cand.canonical_hull_id,
            slot_id=cand.slot_id,
            deck_bay=cand.deck_bay,
            depth_rating_m=cand.depth_rating_m,
            fused_score=cand.fused_score,
            feature_metrics=dict(cand.feature_metrics),
            is_padded=False,
        )

    @classmethod
    def padding_dummy(cls, pad_idx: int = 0) -> RankableCandidate:
        return cls(
            canonical_hull_id=f"__PAD_{pad_idx}__",
            slot_id=f"__PAD_SLOT_{pad_idx}__",
            deck_bay="PAD-BAY",
            depth_rating_m=0,
            fused_score=-9999.0,
            feature_metrics={
                "thruster_health": 0.0,
                "tether_margin": 0.0,
                "crane_clearance": 0.0,
                "ips_affinity": 0.0,
            },
            is_padded=True,
        )


@dataclass(frozen=True)
class RankedRovItem:
    rank: int
    canonical_hull_id: str
    slot_id: str
    deck_bay: str
    depth_rating_m: int
    readiness_score: float
    normalized_features: dict[str, float]
    fused_seek_score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "canonical_hull_id": self.canonical_hull_id,
            "slot_id": self.slot_id,
            "deck_bay": self.deck_bay,
            "depth_rating_m": self.depth_rating_m,
            "readiness_score": round(self.readiness_score, 12),
            "normalized_features": {k: round(v, 12) for k, v in sorted(self.normalized_features.items())},
            "fused_seek_score": round(self.fused_seek_score, 9),
        }


@dataclass(frozen=True)
class RankedDiveResult:
    status: str
    reason_code: str
    epoch_seq: int
    config_hash: str
    active_candidate_count: int
    padded_masked_count: int
    items: tuple[RankedRovItem, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "reason_code": self.reason_code,
            "epoch_seq": self.epoch_seq,
            "config_hash": self.config_hash,
            "active_candidate_count": self.active_candidate_count,
            "padded_masked_count": self.padded_masked_count,
            "items": [item.to_dict() for item in self.items],
        }
