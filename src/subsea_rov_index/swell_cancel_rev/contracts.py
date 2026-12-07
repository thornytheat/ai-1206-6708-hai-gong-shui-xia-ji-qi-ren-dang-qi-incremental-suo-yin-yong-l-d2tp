"""Public contracts for sea-state swell cancellation tombstones."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from subsea_rov_index.core import InvalidPayloadError


@dataclass(frozen=True)
class SwellCancelEvent:
    """Incoming sea-state Hs exceedance or LARS abort order."""

    hull_name: str
    slot_id: str
    deck_bay: str
    hs_meters: float
    tp_seconds: float
    cancel_seq: int
    revoked_at_utc: str
    reason_code: str = "SWELL_HS_EXCEEDED"

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SwellCancelEvent:
        if not isinstance(raw, dict):
            raise InvalidPayloadError("Swell cancellation event must be a JSON object.")
        required = (
            "hull_name",
            "slot_id",
            "deck_bay",
            "hs_meters",
            "tp_seconds",
            "cancel_seq",
            "revoked_at_utc",
        )
        missing = [k for k in required if k not in raw]
        if missing:
            raise InvalidPayloadError(
                f"Missing required swell event fields: {', '.join(missing)}",
                {"missing_fields": missing},
            )
        hull_name = str(raw["hull_name"]).strip()
        slot_id = str(raw["slot_id"]).strip()
        deck_bay = str(raw["deck_bay"]).strip()
        if not hull_name or not slot_id or not deck_bay:
            raise InvalidPayloadError("hull_name, slot_id, and deck_bay must be non-empty.")
        try:
            hs_meters = float(raw["hs_meters"])
            tp_seconds = float(raw["tp_seconds"])
            cancel_seq = int(raw["cancel_seq"])
        except (TypeError, ValueError) as exc:
            raise InvalidPayloadError("hs_meters, tp_seconds, and cancel_seq must be numeric.") from exc
        if hs_meters < 0.0 or tp_seconds <= 0.0 or cancel_seq < 1:
            raise InvalidPayloadError(
                "hs_meters must be >= 0, tp_seconds > 0, and cancel_seq >= 1.",
                {"hs_meters": hs_meters, "tp_seconds": tp_seconds, "cancel_seq": cancel_seq},
            )
        return cls(
            hull_name=hull_name,
            slot_id=slot_id,
            deck_bay=deck_bay,
            hs_meters=hs_meters,
            tp_seconds=tp_seconds,
            cancel_seq=cancel_seq,
            revoked_at_utc=str(raw["revoked_at_utc"]).strip(),
            reason_code=str(raw.get("reason_code", "SWELL_HS_EXCEEDED")).strip(),
        )


@dataclass(frozen=True)
class SwellTombstoneEntry:
    canonical_hull_id: str
    slot_id: str
    cancel_seq: int
    deck_bay: str
    hs_meters: float
    tp_seconds: float
    reason_code: str
    revoked_at_utc: str
    epoch_seq: int

    def key(self) -> tuple[str, str]:
        return (self.canonical_hull_id, self.slot_id)

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_hull_id": self.canonical_hull_id,
            "slot_id": self.slot_id,
            "cancel_seq": self.cancel_seq,
            "deck_bay": self.deck_bay,
            "hs_meters": self.hs_meters,
            "tp_seconds": self.tp_seconds,
            "reason_code": self.reason_code,
            "revoked_at_utc": self.revoked_at_utc,
            "epoch_seq": self.epoch_seq,
        }


@dataclass(frozen=True)
class SwellCancelOutcome:
    canonical_hull_id: str
    slot_id: str
    status: str
    hs_limit_meters: float
    hs_meters: float
    reason_code: str


@dataclass(frozen=True)
class SwellEvaluationReport:
    epoch_seq: int
    revoked_count: int
    already_revoked_count: int
    within_limit_count: int
    rollback_recommended: bool
    outcomes: tuple[SwellCancelOutcome, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_seq": self.epoch_seq,
            "revoked_count": self.revoked_count,
            "already_revoked_count": self.already_revoked_count,
            "within_limit_count": self.within_limit_count,
            "rollback_recommended": self.rollback_recommended,
            "outcomes": [
                {
                    "canonical_hull_id": o.canonical_hull_id,
                    "slot_id": o.slot_id,
                    "status": o.status,
                    "hs_limit_meters": o.hs_limit_meters,
                    "hs_meters": o.hs_meters,
                    "reason_code": o.reason_code,
                }
                for o in self.outcomes
            ],
        }
