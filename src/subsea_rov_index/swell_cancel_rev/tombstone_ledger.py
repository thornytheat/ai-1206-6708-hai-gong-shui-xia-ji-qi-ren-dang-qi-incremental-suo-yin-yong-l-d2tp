"""Tombstone evaluation rules and non-resurrection guard for sea-state cancellations."""

from __future__ import annotations

from typing import Any

from subsea_rov_index.core import TombstoneRevokedError
from subsea_rov_index.swell_cancel_rev.contracts import (
    SwellCancelEvent,
    SwellTombstoneEntry,
)

_MANDATORY_ABORT_REASONS = {"MASTER_ABORT_ORDER", "TETHER_SNAP_RISK"}


def resolve_bay_hs_limit(deck_bay: str, swell_cfg: dict[str, Any]) -> float:
    limits = swell_cfg.get("deck_bay_hs_limits", {})
    if deck_bay in limits:
        return float(limits[deck_bay])
    return float(swell_cfg.get("default_max_hs_meters", 3.2))


def evaluate_swell_breach(
    event: SwellCancelEvent,
    swell_cfg: dict[str, Any],
) -> tuple[bool, float, str]:
    """Determine if a swell event breaches LARS Hs/Tp limits or carries a mandatory abort."""
    hs_limit = resolve_bay_hs_limit(event.deck_bay, swell_cfg)
    tp_min = float(swell_cfg.get("peak_period_tp_sec_min", 5.5))
    tp_max = float(swell_cfg.get("peak_period_tp_sec_max", 16.0))

    if event.reason_code in _MANDATORY_ABORT_REASONS:
        return True, hs_limit, event.reason_code
    if event.hs_meters > hs_limit:
        return True, hs_limit, "SWELL_HS_EXCEEDED"
    if event.tp_seconds < tp_min or event.tp_seconds > tp_max:
        return True, hs_limit, "LARS_RESONANCE_PERIOD"
    return False, hs_limit, "WITHIN_OPERATING_SWELL"


class InMemoryTombstoneSet:
    """Immutable-append tombstone registry enforcing zero-resurrection guarantees."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], SwellTombstoneEntry] = {}

    def record(self, entry: SwellTombstoneEntry) -> bool:
        key = entry.key()
        if key in self._entries:
            return False
        self._entries[key] = entry
        return True

    def contains(self, canonical_hull_id: str, slot_id: str) -> bool:
        return (canonical_hull_id, slot_id) in self._entries

    def assert_active(self, canonical_hull_id: str, slot_id: str) -> None:
        entry = self._entries.get((canonical_hull_id, slot_id))
        if entry is not None:
            raise TombstoneRevokedError(
                f"ROV slot {slot_id} for hull {canonical_hull_id} is permanently revoked.",
                entry.to_dict(),
            )

    def all_entries(self) -> list[SwellTombstoneEntry]:
        return sorted(self._entries.values(), key=lambda e: (e.cancel_seq, e.canonical_hull_id, e.slot_id))
