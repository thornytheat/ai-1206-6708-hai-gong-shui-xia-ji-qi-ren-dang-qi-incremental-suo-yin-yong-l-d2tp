"""Public data contracts for offshore ROV dive-window delta ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from typing import Any

from subsea_rov_index.core import InvalidPayloadError


@dataclass(frozen=True)
class HalfOpenUtcWindow:
    """Strict half-open UTC time interval [start_ts, end_ts)."""

    start_utc: str
    end_utc: str
    start_ts: int
    end_ts: int

    @property
    def duration_seconds(self) -> int:
        return self.end_ts - self.start_ts

    @property
    def duration_hours(self) -> float:
        return self.duration_seconds / 3600.0

    def overlaps(self, other: HalfOpenUtcWindow) -> bool:
        return self.start_ts < other.end_ts and other.start_ts < self.end_ts

    def contains_timestamp(self, ts_epoch_s: int) -> bool:
        return self.start_ts <= ts_epoch_s < self.end_ts

    def to_dict(self) -> dict[str, Any]:
        return {
            "start_utc": self.start_utc,
            "end_utc": self.end_utc,
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "duration_hours": round(self.duration_hours, 6),
        }


@dataclass(frozen=True)
class DiveDeltaInput:
    """Validated raw dive-window delta submitted by vessel deck logs."""

    hull_name: str
    aliases: tuple[str, ...]
    slot_id: str
    seq: int
    depth_rating_m: int
    deck_bay: str
    start_utc: str
    end_utc: str
    telemetry_vector: tuple[float, ...]
    feature_metrics: dict[str, float]
    exposure_propensity: float

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> DiveDeltaInput:
        if not isinstance(raw, dict):
            raise InvalidPayloadError("Dive delta record must be a JSON object.")
        required = (
            "hull_name",
            "slot_id",
            "seq",
            "depth_rating_m",
            "deck_bay",
            "start_utc",
            "end_utc",
            "telemetry_vector",
            "feature_metrics",
        )
        missing = [field_name for field_name in required if field_name not in raw]
        if missing:
            raise InvalidPayloadError(
                f"Missing required dive delta fields: {', '.join(missing)}",
                {"missing_fields": missing},
            )
        hull_name = str(raw["hull_name"]).strip()
        slot_id = str(raw["slot_id"]).strip()
        deck_bay = str(raw["deck_bay"]).strip()
        if not hull_name or not slot_id or not deck_bay:
            raise InvalidPayloadError("hull_name, slot_id, and deck_bay must be non-empty.")

        try:
            seq = int(raw["seq"])
            depth_rating_m = int(raw["depth_rating_m"])
        except (TypeError, ValueError) as exc:
            raise InvalidPayloadError("seq and depth_rating_m must be integers.") from exc
        if seq < 1 or depth_rating_m <= 0:
            raise InvalidPayloadError(
                "seq must be >= 1 and depth_rating_m must be > 0.",
                {"seq": seq, "depth_rating_m": depth_rating_m},
            )

        raw_aliases = raw.get("aliases", [])
        if not isinstance(raw_aliases, list):
            raise InvalidPayloadError("aliases must be a list of strings.")
        aliases = tuple(str(a).strip() for a in raw_aliases if str(a).strip())

        raw_vec = raw["telemetry_vector"]
        if not isinstance(raw_vec, list) or len(raw_vec) != 4:
            raise InvalidPayloadError("telemetry_vector must be a 4-element numeric list.")
        try:
            telemetry_vector = tuple(float(v) for v in raw_vec)
        except (TypeError, ValueError) as exc:
            raise InvalidPayloadError("telemetry_vector entries must be finite numbers.") from exc

        raw_feats = raw["feature_metrics"]
        if not isinstance(raw_feats, dict):
            raise InvalidPayloadError("feature_metrics must be a numeric dictionary.")
        feature_metrics: dict[str, float] = {}
        for k, v in raw_feats.items():
            try:
                feature_metrics[str(k)] = float(v)
            except (TypeError, ValueError) as exc:
                raise InvalidPayloadError(f"Non-numeric feature metric {k!r}") from exc

        try:
            propensity = float(raw.get("exposure_propensity", 0.5))
        except (TypeError, ValueError) as exc:
            raise InvalidPayloadError("exposure_propensity must be numeric.") from exc

        return cls(
            hull_name=hull_name,
            aliases=aliases,
            slot_id=slot_id,
            seq=seq,
            depth_rating_m=depth_rating_m,
            deck_bay=deck_bay,
            start_utc=str(raw["start_utc"]).strip(),
            end_utc=str(raw["end_utc"]).strip(),
            telemetry_vector=telemetry_vector,
            feature_metrics=feature_metrics,
            exposure_propensity=propensity,
        )


@dataclass(frozen=True)
class CanonicalDiveSlot:
    """Canonicalized dive slot bound to a Disjoint-Set representative hull ID."""

    canonical_hull_id: str
    raw_hull_name: str
    slot_id: str
    seq: int
    depth_rating_m: int
    deck_bay: str
    window: HalfOpenUtcWindow
    telemetry_vector: tuple[float, ...]
    feature_metrics: dict[str, float]
    exposure_propensity: float
    epoch_seq: int

    def payload_digest(self) -> str:
        body = {
            "canonical_hull_id": self.canonical_hull_id,
            "slot_id": self.slot_id,
            "seq": self.seq,
            "depth_rating_m": self.depth_rating_m,
            "deck_bay": self.deck_bay,
            "start_ts": self.window.start_ts,
            "end_ts": self.window.end_ts,
            "telemetry_vector": [round(v, 9) for v in self.telemetry_vector],
            "feature_metrics": {k: round(v, 9) for k, v in sorted(self.feature_metrics.items())},
            "exposure_propensity": round(self.exposure_propensity, 9),
        }
        encoded = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_hull_id": self.canonical_hull_id,
            "raw_hull_name": self.raw_hull_name,
            "slot_id": self.slot_id,
            "seq": self.seq,
            "depth_rating_m": self.depth_rating_m,
            "deck_bay": self.deck_bay,
            "window": self.window.to_dict(),
            "telemetry_vector": list(self.telemetry_vector),
            "feature_metrics": dict(self.feature_metrics),
            "exposure_propensity": self.exposure_propensity,
            "epoch_seq": self.epoch_seq,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CanonicalDiveSlot:
        win = data["window"]
        return cls(
            canonical_hull_id=str(data["canonical_hull_id"]),
            raw_hull_name=str(data.get("raw_hull_name", data["canonical_hull_id"])),
            slot_id=str(data["slot_id"]),
            seq=int(data["seq"]),
            depth_rating_m=int(data["depth_rating_m"]),
            deck_bay=str(data["deck_bay"]),
            window=HalfOpenUtcWindow(
                start_utc=str(win["start_utc"]),
                end_utc=str(win["end_utc"]),
                start_ts=int(win["start_ts"]),
                end_ts=int(win["end_ts"]),
            ),
            telemetry_vector=tuple(float(x) for x in data["telemetry_vector"]),
            feature_metrics={str(k): float(v) for k, v in data["feature_metrics"].items()},
            exposure_propensity=float(data["exposure_propensity"]),
            epoch_seq=int(data["epoch_seq"]),
        )


@dataclass(frozen=True)
class IngestedSlotOutcome:
    canonical_hull_id: str
    slot_id: str
    seq: int
    status: str
    detail: str = ""


@dataclass(frozen=True)
class DeltaIngestReport:
    epoch_seq: int
    accepted_count: int
    deduplicated_count: int
    stale_ignored_count: int
    tombstone_blocked_count: int
    total_booked_hours: float
    deck_overlap_conflicts: tuple[str, ...] = field(default_factory=tuple)
    outcomes: tuple[IngestedSlotOutcome, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_seq": self.epoch_seq,
            "accepted_count": self.accepted_count,
            "deduplicated_count": self.deduplicated_count,
            "stale_ignored_count": self.stale_ignored_count,
            "tombstone_blocked_count": self.tombstone_blocked_count,
            "total_booked_hours": round(self.total_booked_hours, 6),
            "deck_overlap_conflicts": list(self.deck_overlap_conflicts),
            "outcomes": [
                {
                    "canonical_hull_id": o.canonical_hull_id,
                    "slot_id": o.slot_id,
                    "seq": o.seq,
                    "status": o.status,
                    "detail": o.detail,
                }
                for o in self.outcomes
            ],
        }
