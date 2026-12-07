"""RRF multi-path score fusion, clipped IPS debiasing, and empty-pool evaluation."""

from __future__ import annotations

import math
from typing import Any

from subsea_rov_index.depth_cell_seg.contracts import SegmentEntry
from subsea_rov_index.rov_window_seek.contracts import SeekCandidate, SeekMetricsReport


def safe_cosine_similarity(vec_a: tuple[float, ...], vec_b: tuple[float, ...]) -> float:
    if len(vec_a) != len(vec_b) or not vec_a:
        return 0.0
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for a, b in zip(vec_a, vec_b):
        dot += a * b
        norm_a += a * a
        norm_b += b * b
    if norm_a <= 1e-18 or norm_b <= 1e-18:
        return 0.0
    denom = math.sqrt(norm_a) * math.sqrt(norm_b)
    if denom <= 1e-18:
        return 0.0
    return max(-1.0, min(1.0, dot / denom))


def clipped_ips_weight(propensity: float, policy_cfg: dict[str, Any]) -> float:
    clip_cfg = policy_cfg.get("ips_propensity_clip", {})
    p_min = float(clip_cfg.get("min_propensity", 0.15))
    p_max = float(clip_cfg.get("max_propensity", 1.0))
    bounded = min(p_max, max(p_min, propensity))
    return 1.0 / bounded


def fuse_multipath_candidates(
    segment_hits: list[tuple[SegmentEntry, float]],
    target_telemetry: tuple[float, ...],
    policy_cfg: dict[str, Any],
    top_k: int,
    apply_ips_debias: bool = True,
    seg_score_scale: float = 1.0,
    cos_score_scale: float = 1.0,
) -> list[SeekCandidate]:
    """Fuse inverted depth-deck & thruster cosine paths via RRF + clipped IPS debiasing."""
    if not segment_hits:
        return []

    scale_a = seg_score_scale if seg_score_scale > 0.0 else 1.0
    scale_b = cos_score_scale if cos_score_scale > 0.0 else 1.0

    rrf_k = int(policy_cfg.get("rrf_k", 60))
    rrf_weights = policy_cfg.get("rrf_weights", {})
    w_seg = float(rrf_weights.get("inverted_segment", 0.55))
    w_cos = float(rrf_weights.get("thruster_cosine", 0.45))

    seg_ranked = sorted(
        [(entry, raw_score * scale_a, raw_score) for entry, raw_score in segment_hits],
        key=lambda item: (-item[1], item[0].canonical_hull_id, item[0].slot_id),
    )
    cos_ranked = sorted(
        [
            (
                entry,
                safe_cosine_similarity(entry.telemetry_vector, target_telemetry) * scale_b,
                safe_cosine_similarity(entry.telemetry_vector, target_telemetry),
            )
            for entry, _ in segment_hits
        ],
        key=lambda item: (-item[1], item[0].canonical_hull_id, item[0].slot_id),
    )

    seg_ranks: dict[tuple[str, str], tuple[int, float]] = {}
    for idx, (entry, _, orig_seg) in enumerate(seg_ranked, start=1):
        seg_ranks[entry.key()] = (idx, orig_seg)

    cos_ranks: dict[tuple[str, str], tuple[int, float]] = {}
    for idx, (entry, _, orig_cos) in enumerate(cos_ranked, start=1):
        cos_ranks[entry.key()] = (idx, orig_cos)

    candidates: list[SeekCandidate] = []
    for entry, _ in segment_hits:
        key = entry.key()
        seg_rank, orig_seg = seg_ranks[key]
        cos_rank, orig_cos = cos_ranks[key]
        rrf = (w_seg / float(rrf_k + seg_rank)) + (w_cos / float(rrf_k + cos_rank))
        ips = clipped_ips_weight(entry.exposure_propensity, policy_cfg)
        fused = (rrf * ips) if apply_ips_debias else rrf
        candidates.append(
            SeekCandidate(
                canonical_hull_id=entry.canonical_hull_id,
                slot_id=entry.slot_id,
                depth_rating_m=entry.depth_rating_m,
                deck_bay=entry.deck_bay,
                segment_score=orig_seg,
                cosine_score=orig_cos,
                seg_rank=seg_rank,
                cos_rank=cos_rank,
                rrf_score=rrf,
                ips_weight=ips,
                fused_score=fused,
                feature_metrics=dict(entry.feature_metrics),
                tether_margin_ratio=entry.tether_margin_ratio,
            )
        )

    candidates.sort(key=lambda c: (-c.fused_score, c.canonical_hull_id, c.slot_id))
    return candidates[:top_k]


def evaluate_seek_metrics(
    ranked_keys: list[tuple[str, str]],
    relevant_keys: set[tuple[str, str]],
    k: int,
) -> SeekMetricsReport:
    """Compute NDCG@k and Recall@k safely when relevant_keys is empty (zero-division safe)."""
    if not relevant_keys:
        return SeekMetricsReport(
            status="NO_RELEVANT_SLOTS",
            ndcg_at_k=None,
            recall_at_k=None,
            empty_query_count=1,
            relevant_count=0,
        )
    window = ranked_keys[:k]
    hits = sum(1 for item in window if item in relevant_keys)
    recall = hits / float(len(relevant_keys))
    dcg = 0.0
    for rank, item in enumerate(window, start=1):
        if item in relevant_keys:
            dcg += 1.0 / math.log2(rank + 1.0)
    ideal_hits = min(k, len(relevant_keys))
    idcg = sum(1.0 / math.log2(r + 1.0) for r in range(1, ideal_hits + 1))
    ndcg = (dcg / idcg) if idcg > 0.0 else 0.0
    return SeekMetricsReport(
        status="OK",
        ndcg_at_k=ndcg,
        recall_at_k=recall,
        empty_query_count=0,
        relevant_count=len(relevant_keys),
    )
