"""Voucher builder, digest verification, and atomic JSON archive export."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from subsea_rov_index.core import atomic_write_json, utc_now_iso
from subsea_rov_index.dive_ready_rank.contracts import RankedDiveResult
from subsea_rov_index.rov_dispatch_log.contracts import DispatchVoucher, ExportReceipt
from subsea_rov_index.swell_cancel_rev.contracts import SwellTombstoneEntry


def build_dispatch_voucher(
    voucher_kind: str,
    epoch_seq: int,
    active_version: int,
    config_hash: str,
    ranked_result: RankedDiveResult | None,
    tombstones: list[SwellTombstoneEntry],
    reason_summary: str,
) -> DispatchVoucher:
    items = tuple(item.to_dict() for item in ranked_result.items) if ranked_result is not None else ()
    tomb_dicts = tuple(entry.to_dict() for entry in tombstones)
    short_hash = config_hash[:10] if config_hash else "0000000000"
    voucher_id = f"VCH-{voucher_kind[:4].upper()}-E{epoch_seq}-V{active_version}-{short_hash}"
    draft = DispatchVoucher(
        voucher_id=voucher_id,
        voucher_kind=voucher_kind,
        epoch_seq=epoch_seq,
        active_version=active_version,
        config_hash=config_hash,
        items=items,
        revoked_tombstones=tomb_dicts,
        reason_summary=reason_summary,
        created_at_utc=utc_now_iso(),
    )
    digest = draft.compute_digest()
    return DispatchVoucher(
        voucher_id=draft.voucher_id,
        voucher_kind=draft.voucher_kind,
        epoch_seq=draft.epoch_seq,
        active_version=draft.active_version,
        config_hash=draft.config_hash,
        items=draft.items,
        revoked_tombstones=draft.revoked_tombstones,
        reason_summary=draft.reason_summary,
        created_at_utc=draft.created_at_utc,
        voucher_digest=digest,
    )


def verify_voucher_integrity(voucher: DispatchVoucher) -> bool:
    if not voucher.voucher_digest:
        return False
    return voucher.voucher_digest == voucher.compute_digest()


def export_vouchers_atomically(
    export_path: str | Path,
    vouchers: list[DispatchVoucher],
    active_epoch: int,
    config_hash: str,
) -> ExportReceipt:
    payload: dict[str, Any] = {
        "active_epoch": active_epoch,
        "config_hash": config_hash,
        "exported_at_utc": utc_now_iso(),
        "voucher_count": len(vouchers),
        "vouchers": [v.to_dict() for v in vouchers],
    }
    dest = atomic_write_json(export_path, payload)
    raw_bytes = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(raw_bytes).hexdigest()
    return ExportReceipt(
        export_path=str(dest),
        voucher_count=len(vouchers),
        active_epoch=active_epoch,
        config_hash=config_hash,
        export_sha256=digest,
    )
