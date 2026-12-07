"""Public contracts for dispatch snapshot & swell-cancellation rollback vouchers."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from typing import Any


@dataclass(frozen=True)
class DispatchVoucher:
    voucher_id: str
    voucher_kind: str
    epoch_seq: int
    active_version: int
    config_hash: str
    items: tuple[dict[str, Any], ...]
    revoked_tombstones: tuple[dict[str, Any], ...]
    reason_summary: str
    created_at_utc: str
    voucher_digest: str = ""

    def compute_digest(self) -> str:
        body = {
            "voucher_id": self.voucher_id,
            "voucher_kind": self.voucher_kind,
            "epoch_seq": self.epoch_seq,
            "active_version": self.active_version,
            "config_hash": self.config_hash,
            "items": list(self.items),
            "revoked_tombstones": list(self.revoked_tombstones),
            "reason_summary": self.reason_summary,
        }
        return hashlib.sha256(
            json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        ).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "voucher_kind": self.voucher_kind,
            "epoch_seq": self.epoch_seq,
            "active_version": self.active_version,
            "config_hash": self.config_hash,
            "items": list(self.items),
            "revoked_tombstones": list(self.revoked_tombstones),
            "reason_summary": self.reason_summary,
            "created_at_utc": self.created_at_utc,
            "voucher_digest": self.voucher_digest or self.compute_digest(),
        }

    @classmethod
    def from_stored(cls, stored: dict[str, Any]) -> DispatchVoucher:
        payload = stored.get("payload", {})
        return cls(
            voucher_id=str(stored["voucher_id"]),
            voucher_kind=str(stored["voucher_kind"]),
            epoch_seq=int(stored["epoch_seq"]),
            active_version=int(stored["active_version"]),
            config_hash=str(stored["config_hash"]),
            items=tuple(payload.get("items", [])),
            revoked_tombstones=tuple(payload.get("revoked_tombstones", [])),
            reason_summary=str(payload.get("reason_summary", "")),
            created_at_utc=str(stored["created_at_utc"]),
            voucher_digest=str(payload.get("voucher_digest", "")),
        )


@dataclass(frozen=True)
class ExportReceipt:
    export_path: str
    voucher_count: int
    active_epoch: int
    config_hash: str
    export_sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "export_path": self.export_path,
            "voucher_count": self.voucher_count,
            "active_epoch": self.active_epoch,
            "config_hash": self.config_hash,
            "export_sha256": self.export_sha256,
        }


@dataclass(frozen=True)
class DispatchArchiveSnapshot:
    active_epoch: int
    active_version: int
    config_hash: str
    cache_evictions: int
    active_vouchers: tuple[DispatchVoucher, ...] = field(default_factory=tuple)
    historical_vouchers: tuple[DispatchVoucher, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_epoch": self.active_epoch,
            "active_version": self.active_version,
            "config_hash": self.config_hash,
            "cache_evictions": self.cache_evictions,
            "active_vouchers": [v.to_dict() for v in self.active_vouchers],
            "historical_vouchers": [v.to_dict() for v in self.historical_vouchers],
        }
