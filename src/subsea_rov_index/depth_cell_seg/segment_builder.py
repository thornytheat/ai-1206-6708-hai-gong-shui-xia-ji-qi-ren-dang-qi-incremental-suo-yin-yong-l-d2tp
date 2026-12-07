"""Immutable depth-rating & deck-crane inverted segment builder and window matcher."""

from __future__ import annotations

from typing import Any

from subsea_rov_index.depth_cell_seg.contracts import (
    DepthDeckSegment,
    SegmentEntry,
    SegmentQueryFilter,
)
from subsea_rov_index.dive_delta_ingest.contracts import CanonicalDiveSlot, HalfOpenUtcWindow


def resolve_depth_tiers(depth_rating_m: int, depth_tiers_cfg: list[dict[str, Any]]) -> tuple[str, ...]:
    matched: list[str] = []
    for tier in depth_tiers_cfg:
        min_d = int(tier["min_depth_m"])
        if depth_rating_m > min_d:
            matched.append(str(tier["tier_id"]))
    return tuple(matched)


def compute_tether_margin_ratio(
    depth_rating_m: int,
    deck_bay: str,
    bays_cfg: dict[str, Any],
) -> float:
    bay_info = bays_cfg.get(deck_bay, {})
    max_tether = float(bay_info.get("max_tether_m", max(depth_rating_m, 1)))
    if max_tether <= 0.0:
        return 0.0
    headroom = max_tether - float(depth_rating_m)
    return max(0.0, min(1.0, headroom / max_tether))


def build_inverted_segment(
    slots: list[CanonicalDiveSlot],
    epoch_seq: int,
    config_hash: str,
    policy_cfg: dict[str, Any],
) -> DepthDeckSegment:
    tiers_cfg = list(policy_cfg.get("depth_tiers", []))
    bays_cfg = dict(policy_cfg.get("deck_crane_bays", {}))

    entries_by_key: dict[tuple[str, str], SegmentEntry] = {}
    tier_buckets: dict[str, list[tuple[str, str]]] = {}
    bay_buckets: dict[str, list[tuple[str, str]]] = {}

    for slot in sorted(slots, key=lambda s: (-s.depth_rating_m, s.canonical_hull_id, s.slot_id)):
        tiers = resolve_depth_tiers(slot.depth_rating_m, tiers_cfg)
        tether_ratio = compute_tether_margin_ratio(slot.depth_rating_m, slot.deck_bay, bays_cfg)
        bay_propensity = float(
            bays_cfg.get(slot.deck_bay, {}).get("position_propensity", slot.exposure_propensity)
        )
        # Segment affinity score combines depth capability, tether reserve, and bay readiness
        seg_score = (
            min(100.0, (slot.depth_rating_m / 45.0))
            + (tether_ratio * 25.0)
            + (slot.window.duration_hours * 1.5)
        )
        key = (slot.canonical_hull_id, slot.slot_id)
        entry = SegmentEntry(
            canonical_hull_id=slot.canonical_hull_id,
            slot_id=slot.slot_id,
            depth_rating_m=slot.depth_rating_m,
            depth_tiers=tiers,
            deck_bay=slot.deck_bay,
            tether_margin_ratio=tether_ratio,
            window=slot.window,
            telemetry_vector=slot.telemetry_vector,
            feature_metrics=dict(slot.feature_metrics),
            exposure_propensity=bay_propensity if bay_propensity > 0 else slot.exposure_propensity,
            segment_score=seg_score,
        )
        entries_by_key[key] = entry
        for tier_id in tiers:
            tier_buckets.setdefault(tier_id, []).append(key)
        bay_buckets.setdefault(slot.deck_bay, []).append(key)

    return DepthDeckSegment(
        epoch_seq=epoch_seq,
        config_hash=config_hash,
        entries_by_key=entries_by_key,
        tier_postings={k: tuple(v) for k, v in tier_buckets.items()},
        bay_postings={k: tuple(v) for k, v in bay_buckets.items()},
    )


def window_covers_half_open(slot_win: HalfOpenUtcWindow, req_win: HalfOpenUtcWindow) -> bool:
    """Return True if slot's available half-open window [s, e) fully covers requested [qs, qe)."""
    return slot_win.start_ts <= req_win.start_ts and slot_win.end_ts >= req_win.end_ts


def query_inverted_segment(
    segment: DepthDeckSegment,
    flt: SegmentQueryFilter,
    policy_cfg: dict[str, Any],
) -> list[tuple[SegmentEntry, float]]:
    """Query depth-rating & deck-bay inverted segment with strict half-open window coverage."""
    tiers_cfg = list(policy_cfg.get("depth_tiers", []))
    required_tier: str | None = None
    for tier in tiers_cfg:
        if int(tier["min_depth_m"]) < flt.min_depth_m <= int(tier["max_depth_m"]):
            required_tier = str(tier["tier_id"])
            break

    candidate_keys: set[tuple[str, str]]
    if required_tier is not None:
        candidate_keys = set(segment.tier_postings.get(required_tier, ()))
    else:
        candidate_keys = set(segment.entries_by_key.keys())

    if flt.deck_bays:
        bay_keys: set[tuple[str, str]] = set()
        for bay in flt.deck_bays:
            bay_keys.update(segment.bay_postings.get(bay, ()))
        candidate_keys &= bay_keys

    matched: list[tuple[SegmentEntry, float]] = []
    for key in sorted(candidate_keys):
        entry = segment.entries_by_key[key]
        if entry.depth_rating_m < flt.min_depth_m:
            continue
        if not window_covers_half_open(entry.window, flt.query_window):
            continue
        depth_surplus = (entry.depth_rating_m - flt.min_depth_m) / max(1.0, float(flt.min_depth_m))
        score = entry.segment_score + min(25.0, depth_surplus * 20.0)
        matched.append((entry, score))

    matched.sort(key=lambda pair: (-pair[1], pair[0].canonical_hull_id, pair[0].slot_id))
    return matched
