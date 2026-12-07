"""Service facade for swell-threshold cancellation tombstones and non-resurrection checks."""

from __future__ import annotations

from typing import Any

from subsea_rov_index.core import RovWalStore, TombstoneRevokedError, default_config_dir, load_json_config
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.swell_cancel_rev.contracts import (
    SwellCancelEvent,
    SwellCancelOutcome,
    SwellEvaluationReport,
    SwellTombstoneEntry,
)
from subsea_rov_index.swell_cancel_rev.tombstone_ledger import (
    InMemoryTombstoneSet,
    evaluate_swell_breach,
)


class SwellCancelRevService:
    """Manages immutable swell-cancellation tombstones across epochs and alias spellings."""

    def __init__(
        self,
        store: RovWalStore | None = None,
        ingest_service: DiveDeltaIngestService | None = None,
        swell_cfg: dict[str, Any] | None = None,
    ) -> None:
        self._store = store
        self._ingest = ingest_service or DiveDeltaIngestService(store=store)
        self._swell_cfg = swell_cfg or (
            store.swell_cfg
            if store is not None
            else load_json_config(default_config_dir() / "swell_thresholds.json")
        )
        self._memory_set = InMemoryTombstoneSet()
        if self._store is not None:
            for row in self._store.load_tombstones():
                self._memory_set.record(
                    SwellTombstoneEntry(
                        canonical_hull_id=str(row["canonical_hull_id"]),
                        slot_id=str(row["slot_id"]),
                        cancel_seq=int(row["cancel_seq"]),
                        deck_bay=str(row["deck_bay"]),
                        hs_meters=float(row["hs_meters"]),
                        tp_seconds=float(row["tp_seconds"]),
                        reason_code=str(row["reason_code"]),
                        revoked_at_utc=str(row["revoked_at_utc"]),
                        epoch_seq=int(row["epoch_seq"]),
                    )
                )

    def process_cancellations(
        self,
        raw_events: list[dict[str, Any]],
        epoch_seq: int | None = None,
    ) -> SwellEvaluationReport:
        active_epoch = (
            epoch_seq
            if epoch_seq is not None
            else (self._store.active_state().active_epoch if self._store is not None else 0)
        )
        revoked = 0
        already = 0
        within_limit = 0
        outcomes: list[SwellCancelOutcome] = []

        for raw in raw_events:
            event = SwellCancelEvent.from_dict(raw)
            canonical_hull = self._ingest.resolve_canonical_hull(event.hull_name)
            breached, hs_limit, resolved_reason = evaluate_swell_breach(event, self._swell_cfg)
            if not breached:
                within_limit += 1
                outcomes.append(
                    SwellCancelOutcome(
                        canonical_hull_id=canonical_hull,
                        slot_id=event.slot_id,
                        status="WITHIN_SWELL_LIMIT",
                        hs_limit_meters=hs_limit,
                        hs_meters=event.hs_meters,
                        reason_code=resolved_reason,
                    )
                )
                continue

            entry = SwellTombstoneEntry(
                canonical_hull_id=canonical_hull,
                slot_id=event.slot_id,
                cancel_seq=event.cancel_seq,
                deck_bay=event.deck_bay,
                hs_meters=event.hs_meters,
                tp_seconds=event.tp_seconds,
                reason_code=resolved_reason,
                revoked_at_utc=event.revoked_at_utc,
                epoch_seq=active_epoch,
            )
            inserted = self._memory_set.record(entry)
            if self._store is not None:
                inserted = self._store.record_tombstone(
                    canonical_hull_id=entry.canonical_hull_id,
                    slot_id=entry.slot_id,
                    cancel_seq=entry.cancel_seq,
                    deck_bay=entry.deck_bay,
                    hs_meters=entry.hs_meters,
                    tp_seconds=entry.tp_seconds,
                    reason_code=entry.reason_code,
                    revoked_at_utc=entry.revoked_at_utc,
                    epoch_seq=entry.epoch_seq,
                )
            if inserted:
                revoked += 1
                status = "TOMBSTONE_REVOKED"
            else:
                already += 1
                status = "ALREADY_REVOKED_IDEMPOTENT"

            outcomes.append(
                SwellCancelOutcome(
                    canonical_hull_id=canonical_hull,
                    slot_id=event.slot_id,
                    status=status,
                    hs_limit_meters=hs_limit,
                    hs_meters=event.hs_meters,
                    reason_code=resolved_reason,
                )
            )

        auto_rollback = bool(self._swell_cfg.get("auto_rollback_on_swell_breach", True)) and revoked > 0
        return SwellEvaluationReport(
            epoch_seq=active_epoch,
            revoked_count=revoked,
            already_revoked_count=already,
            within_limit_count=within_limit,
            rollback_recommended=auto_rollback,
            outcomes=tuple(outcomes),
        )

    def is_revoked(self, hull_name: str, slot_id: str) -> bool:
        canonical_hull = self._ingest.resolve_canonical_hull(hull_name)
        if self._store is not None and self._store.is_slot_revoked(canonical_hull, slot_id):
            return True
        return self._memory_set.contains(canonical_hull, slot_id)

    def assert_not_revoked(self, hull_name: str, slot_id: str) -> None:
        canonical_hull = self._ingest.resolve_canonical_hull(hull_name)
        if self._store is not None and self._store.is_slot_revoked(canonical_hull, slot_id):
            raise TombstoneRevokedError(
                f"Slot {slot_id} for hull {canonical_hull} is revoked in WAL tombstones.",
                {"canonical_hull_id": canonical_hull, "slot_id": slot_id},
            )
        self._memory_set.assert_active(canonical_hull, slot_id)

    def list_tombstones(self) -> list[SwellTombstoneEntry]:
        if self._store is not None:
            return [
                SwellTombstoneEntry(
                    canonical_hull_id=str(row["canonical_hull_id"]),
                    slot_id=str(row["slot_id"]),
                    cancel_seq=int(row["cancel_seq"]),
                    deck_bay=str(row["deck_bay"]),
                    hs_meters=float(row["hs_meters"]),
                    tp_seconds=float(row["tp_seconds"]),
                    reason_code=str(row["reason_code"]),
                    revoked_at_utc=str(row["revoked_at_utc"]),
                    epoch_seq=int(row["epoch_seq"]),
                )
                for row in self._store.load_tombstones()
            ]
        return self._memory_set.all_entries()
