"""Public contracts for depth-rating and deck-crane inverted segment indexing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from subsea_rov_index.dive_delta_ingest.contracts import CanonicalDiveSlot, HalfOpenUtcWindow


@dataclass(frozen=True)
class SegmentEntry:
    """Immutable inverted segment posting entry for an ROV dive slot."""

    canonical_hull_id: str
    slot_id: str
    depth_rating_m: int
    depth_tiers: tuple[str, ...]
    deck_bay: str
    tether_margin_ratio: float
    window: HalfOpenUtcWindow
    telemetry_vector: tuple[float, ...]
    feature_metrics: dict[str, float]
    exposure_propensity: float
    segment_score: float

    def key(self) -> tuple[str, str]:
        return (self.canonical_hull_id, self.slot_id)

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_hull_id": self.canonical_hull_id,
            "slot_id": self.slot_id,
            "depth_rating_m": self.depth_rating_m,
            "depth_tiers": list(self.depth_tiers),
            "deck_bay": self.deck_bay,
            "tether_margin_ratio": round(self.tether_margin_ratio, 6),
            "window": self.window.to_dict(),
            "segment_score": round(self.segment_score, 6),
        }


@dataclass(frozen=True)
class SegmentQueryFilter:
    min_depth_m: int
    deck_bays: tuple[str, ...]
    query_window: HalfOpenUtcWindow


@dataclass(frozen=True)
class DepthDeckSegment:
    """Immutable epoch-bound inverted index segment."""

    epoch_seq: int
    config_hash: str
    entries_by_key: dict[tuple[str, str], SegmentEntry]
    tier_postings: dict[str, tuple[tuple[str, str], ...]]
    bay_postings: dict[str, tuple[tuple[str, str], ...]]

    def total_entries(self) -> int:
        return len(self.entries_by_key)


@dataclass(frozen=True)
class SegmentStats:
    epoch_seq: int
    config_hash: str
    entry_count: int
    tier_counts: dict[str, int]
    bay_counts: dict[str, int]
    cache_hits: int
    cache_misses: int
    cache_evictions: int
    slot_source_count: int = 0
    notes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_seq": self.epoch_seq,
            "config_hash": self.config_hash,
            "entry_count": self.entry_count,
            "tier_counts": dict(self.tier_counts),
            "bay_counts": dict(self.bay_counts),
            "cache_hits": self.cache_hits,
            "cache_misses": self.cache_misses,
            "cache_evictions": self.cache_evictions,
            "slot_source_count": self.slot_source_count,
            "notes": list(self.notes),
        }


def slots_from_dicts(raw_slots: list[dict[str, Any]]) -> list[CanonicalDiveSlot]:
    return [CanonicalDiveSlot.from_dict(item) for item in raw_slots]
