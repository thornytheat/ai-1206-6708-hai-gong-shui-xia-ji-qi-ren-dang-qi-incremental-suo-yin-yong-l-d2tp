"""Public contracts for ROV snapshot epoch staging, switching, and rollback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from subsea_rov_index.core import InvalidPayloadError


@dataclass(frozen=True)
class EpochStageSummary:
    epoch_seq: int
    parent_epoch: int | None
    label: str
    config_hash: str
    slot_count: int
    revoked_filtered_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_seq": self.epoch_seq,
            "parent_epoch": self.parent_epoch,
            "label": self.label,
            "config_hash": self.config_hash,
            "slot_count": self.slot_count,
            "revoked_filtered_count": self.revoked_filtered_count,
        }


@dataclass(frozen=True)
class SnapshotSwitchReceipt:
    action: str
    previous_epoch: int
    active_epoch: int
    active_version: int
    config_hash: str
    invalidated_modules: tuple[str, ...] = field(default_factory=tuple)
    voucher_id: str = ""
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "previous_epoch": self.previous_epoch,
            "active_epoch": self.active_epoch,
            "active_version": self.active_version,
            "config_hash": self.config_hash,
            "invalidated_modules": list(self.invalidated_modules),
            "voucher_id": self.voucher_id,
            "reason": self.reason,
        }


def parse_switch_request(raw: dict[str, Any], is_rollback: bool = False) -> tuple[int, int, str]:
    if not isinstance(raw, dict):
        raise InvalidPayloadError("Snapshot transition request must be a JSON object.")
    epoch_key = "target_epoch" if is_rollback else "epoch_seq"
    if epoch_key not in raw:
        # Support target_epoch / epoch_seq flexibly if explicit key missing
        alt_key = "epoch_seq" if is_rollback else "target_epoch"
        if alt_key in raw:
            epoch_key = alt_key
        else:
            raise InvalidPayloadError(f"Missing required field: {epoch_key}")
    if "expected_version" not in raw:
        raise InvalidPayloadError("Missing required field: expected_version")
    try:
        target_epoch = int(raw[epoch_key])
        expected_version = int(raw["expected_version"])
    except (TypeError, ValueError) as exc:
        raise InvalidPayloadError("Epoch and expected_version must be integers.") from exc
    if target_epoch < 0 or expected_version < 1:
        raise InvalidPayloadError("target_epoch must be >= 0 and expected_version >= 1.")
    reason = str(raw.get("reason", "SWELL_ROLLBACK" if is_rollback else "EPOCH_SWITCH")).strip()
    return target_epoch, expected_version, reason
