"""Public contracts for multi-path ROV window retrieval."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from typing import Any

from subsea_rov_index.core import InvalidPayloadError


@dataclass(frozen=True)
class SeekQuery:
    min_depth_m: int
    deck_bays: tuple[str, ...]
    start_utc: str
    end_utc: str
    target_telemetry: tuple[float, ...]
    top_k: int = 5
    apply_ips_debias: bool = True
    seg_score_scale: float = 1.0
    cos_score_scale: float = 1.0

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SeekQuery:
        if not isinstance(raw, dict):
            raise InvalidPayloadError("Seek query must be a JSON object.")
        required = ("min_depth_m", "start_utc", "end_utc", "target_telemetry")
        missing = [k for k in required if k not in raw]
        if missing:
            raise InvalidPayloadError(
                f"Missing required seek fields: {', '.join(missing)}",
                {"missing_fields": missing},
            )
        try:
            min_depth_m = int(raw["min_depth_m"])
            top_k = int(raw.get("top_k", 5))
        except (TypeError, ValueError) as exc:
            raise InvalidPayloadError("min_depth_m and top_k must be integers.") from exc
        if min_depth_m <= 0 or top_k < 1:
            raise InvalidPayloadError("min_depth_m must be > 0 and top_k >= 1.")

        raw_bays = raw.get("deck_bays", [])
        if not isinstance(raw_bays, list):
            raise InvalidPayloadError("deck_bays must be a list of strings.")
        deck_bays = tuple(str(b).strip() for b in raw_bays if str(b).strip())

        raw_vec = raw["target_telemetry"]
        if not isinstance(raw_vec, list) or len(raw_vec) != 4:
            raise InvalidPayloadError("target_telemetry must be a 4-element numeric list.")
        try:
            target_telemetry = tuple(float(v) for v in raw_vec)
        except (TypeError, ValueError) as exc:
            raise InvalidPayloadError("target_telemetry must contain finite numbers.") from exc

        return cls(
            min_depth_m=min_depth_m,
            deck_bays=deck_bays,
            start_utc=str(raw["start_utc"]).strip(),
            end_utc=str(raw["end_utc"]).strip(),
            target_telemetry=target_telemetry,
            top_k=top_k,
            apply_ips_debias=bool(raw.get("apply_ips_debias", True)),
            seg_score_scale=float(raw.get("seg_score_scale", 1.0)),
            cos_score_scale=float(raw.get("cos_score_scale", 1.0)),
        )

    def digest(self) -> str:
        payload = {
            "min_depth_m": self.min_depth_m,
            "deck_bays": list(self.deck_bays),
            "start_utc": self.start_utc,
            "end_utc": self.end_utc,
            "target_telemetry": [round(x, 9) for x in self.target_telemetry],
            "top_k": self.top_k,
            "apply_ips_debias": self.apply_ips_debias,
            "seg_score_scale": round(self.seg_score_scale, 9),
            "cos_score_scale": round(self.cos_score_scale, 9),
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()


@dataclass(frozen=True)
class SeekCandidate:
    canonical_hull_id: str
    slot_id: str
    depth_rating_m: int
    deck_bay: str
    segment_score: float
    cosine_score: float
    seg_rank: int
    cos_rank: int
    rrf_score: float
    ips_weight: float
    fused_score: float
    feature_metrics: dict[str, float]
    tether_margin_ratio: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_hull_id": self.canonical_hull_id,
            "slot_id": self.slot_id,
            "depth_rating_m": self.depth_rating_m,
            "deck_bay": self.deck_bay,
            "segment_score": round(self.segment_score, 9),
            "cosine_score": round(self.cosine_score, 9),
            "seg_rank": self.seg_rank,
            "cos_rank": self.cos_rank,
            "rrf_score": round(self.rrf_score, 9),
            "ips_weight": round(self.ips_weight, 9),
            "fused_score": round(self.fused_score, 9),
            "feature_metrics": dict(self.feature_metrics),
            "tether_margin_ratio": round(self.tether_margin_ratio, 6),
        }


@dataclass(frozen=True)
class SeekResult:
    status: str
    reason_code: str
    epoch_seq: int
    config_hash: str
    filtered_revoked_count: int
    candidates: tuple[SeekCandidate, ...] = field(default_factory=tuple)
    cache_hit: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "reason_code": self.reason_code,
            "epoch_seq": self.epoch_seq,
            "config_hash": self.config_hash,
            "filtered_revoked_count": self.filtered_revoked_count,
            "cache_hit": self.cache_hit,
            "candidates": [c.to_dict() for c in self.candidates],
        }


@dataclass(frozen=True)
class SeekMetricsReport:
    status: str
    ndcg_at_k: float | None
    recall_at_k: float | None
    empty_query_count: int
    relevant_count: int
