"""Service facade for dispatch snapshot & swell-cancellation rollback voucher archive."""

from __future__ import annotations

import os
from pathlib import Path
import threading

from subsea_rov_index.core import RovWalStore
from subsea_rov_index.dive_ready_rank.contracts import RankedDiveResult
from subsea_rov_index.rov_dispatch_log.contracts import (
    DispatchArchiveSnapshot,
    DispatchVoucher,
    ExportReceipt,
)
from subsea_rov_index.rov_dispatch_log.voucher_archive import (
    build_dispatch_voucher,
    export_vouchers_atomically,
    verify_voucher_integrity,
)
from subsea_rov_index.swell_cancel_rev.contracts import SwellTombstoneEntry


class RovDispatchLogService:
    """Archives config-hash-bound ROV dispatch views and swell rollback vouchers."""

    def __init__(self, store: RovWalStore | None = None) -> None:
        self._store = store
        self._lock = threading.RLock()
        self._active_cache: dict[str, list[DispatchVoucher]] = {}
        self._memory_archive: list[DispatchVoucher] = []
        self._evictions = 0
        if self._store is not None:
            self._store.register_cache_observer("rov_dispatch_log", self.invalidate_for_config)

    def invalidate_for_config(self, active_config_hash: str) -> int:
        with self._lock:
            stale = [h for h in self._active_cache if h != active_config_hash]
            for h in stale:
                del self._active_cache[h]
                self._evictions += 1
            return len(stale)

    @property
    def eviction_count(self) -> int:
        with self._lock:
            return self._evictions

    def record_voucher(
        self,
        voucher_kind: str,
        ranked_result: RankedDiveResult | None,
        tombstones: list[SwellTombstoneEntry],
        reason_summary: str,
        epoch_seq: int | None = None,
        active_version: int | None = None,
        config_hash: str | None = None,
    ) -> DispatchVoucher:
        if self._store is not None:
            state = self._store.active_state()
            eff_epoch = state.active_epoch if epoch_seq is None else epoch_seq
            eff_ver = state.active_version if active_version is None else active_version
            eff_hash = state.config_hash if config_hash is None else config_hash
        else:
            eff_epoch = 0 if epoch_seq is None else epoch_seq
            eff_ver = 1 if active_version is None else active_version
            eff_hash = "" if config_hash is None else config_hash

        voucher = build_dispatch_voucher(
            voucher_kind=voucher_kind,
            epoch_seq=eff_epoch,
            active_version=eff_ver,
            config_hash=eff_hash,
            ranked_result=ranked_result,
            tombstones=tombstones,
            reason_summary=reason_summary,
        )
        if self._store is not None:
            self._store.save_dispatch_voucher(
                voucher_id=voucher.voucher_id,
                voucher_kind=voucher.voucher_kind,
                epoch_seq=voucher.epoch_seq,
                active_version=voucher.active_version,
                config_hash=voucher.config_hash,
                payload={
                    "items": list(voucher.items),
                    "revoked_tombstones": list(voucher.revoked_tombstones),
                    "reason_summary": voucher.reason_summary,
                    "voucher_digest": voucher.voucher_digest,
                },
            )
        with self._lock:
            self._memory_archive.append(voucher)
            self._active_cache.setdefault(eff_hash, []).append(voucher)
        return voucher

    def query_archive(self, epoch_seq: int | None = None) -> DispatchArchiveSnapshot:
        if self._store is not None:
            state = self._store.active_state()
            expected_hash = self._store.recompute_active_hash()
            active_hash = state.config_hash if state.config_hash == expected_hash else expected_hash
            self.invalidate_for_config(active_hash)
            stored = self._store.list_dispatch_vouchers(epoch_seq=epoch_seq)
            all_vouchers = [DispatchVoucher.from_stored(row) for row in stored]
            active_epoch = state.active_epoch
            active_ver = state.active_version
        else:
            active_hash = self._memory_archive[-1].config_hash if self._memory_archive else ""
            active_epoch = epoch_seq or 0
            active_ver = 1
            all_vouchers = [
                v for v in reversed(self._memory_archive) if epoch_seq is None or v.epoch_seq == epoch_seq
            ]

        active_vouchers = tuple(v for v in all_vouchers if v.config_hash == active_hash)
        historical_vouchers = tuple(v for v in all_vouchers if v.config_hash != active_hash)
        with self._lock:
            self._active_cache[active_hash] = list(active_vouchers)
            evictions = self._evictions

        return DispatchArchiveSnapshot(
            active_epoch=active_epoch,
            active_version=active_ver,
            config_hash=active_hash,
            cache_evictions=evictions,
            active_vouchers=active_vouchers,
            historical_vouchers=historical_vouchers,
        )

    def verify_voucher(self, voucher: DispatchVoucher) -> bool:
        return verify_voucher_integrity(voucher)

    def export_archive_json(
        self,
        export_path: str | Path | None = None,
        epoch_seq: int | None = None,
    ) -> ExportReceipt:
        snapshot = self.query_archive(epoch_seq=epoch_seq)
        target = export_path
        if target is None:
            export_dir = Path(os.environ.get("SRI_EXPORT_DIR", "data/exports"))
            target = export_dir / f"rov_dispatch_epoch_{snapshot.active_epoch}_v{snapshot.active_version}.json"
        vouchers = list(snapshot.active_vouchers) + list(snapshot.historical_vouchers)
        return export_vouchers_atomically(
            export_path=target,
            vouchers=vouchers,
            active_epoch=snapshot.active_epoch,
            config_hash=snapshot.config_hash,
        )
