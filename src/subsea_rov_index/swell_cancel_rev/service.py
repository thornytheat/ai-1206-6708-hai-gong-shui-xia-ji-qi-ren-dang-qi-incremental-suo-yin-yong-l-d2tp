"""Service facade for swell-threshold cancellation tombstones and non-resurrection checks."""

from __future__ import annotations

from typing import Any, Callable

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
        order_ledger: Any | None = None,
        post_cancel_sink: Callable[[SwellEvaluationReport, list[dict[str, Any]]], Any] | None = None,
    ) -> None:
        self._store = store
        self._ingest = ingest_service or DiveDeltaIngestService(store=store)
        self._swell_cfg = swell_cfg or (
            store.swell_cfg
            if store is not None
            else load_json_config(default_config_dir() / "swell_thresholds.json")
        )
        self._memory_set = InMemoryTombstoneSet()
        # Late-arriving sea-state records flow through this same cancel entry;
        # the optional order ledger adjudicates already-signed dispatch orders.
        # When a shared store is present but no ledger was injected, provision a
        # store-backed ledger so cancel-triggered adjudication is available to
        # direct service callers as well (they may own another ledger instance
        # over the same store and will observe the persisted dispositions).
        if order_ledger is None and store is not None:
            from subsea_rov_index.dispatch_order import DispatchOrderLedger

            order_ledger = DispatchOrderLedger(
                store=store,
                ingest_service=self._ingest,
                swell_service=self,
            )
        self._order_ledger = order_ledger
        self._post_cancel_sink = post_cancel_sink
        self.last_order_adjudication: Any = None
        self.order_adjudications: list[Any] = []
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
        report = SwellEvaluationReport(
            epoch_seq=active_epoch,
            revoked_count=revoked,
            already_revoked_count=already,
            within_limit_count=within_limit,
            rollback_recommended=auto_rollback,
            outcomes=tuple(outcomes),
        )
        self.last_order_adjudication = self._run_post_cancel_adjudication(report, raw_events)
        if self.last_order_adjudication is not None:
            self.order_adjudications.append(self.last_order_adjudication)
        return report

    def attach_order_ledger(self, order_ledger: Any) -> None:
        """Attach the signed-order ledger so this cancel entry adjudicates orders."""
        self._order_ledger = order_ledger

    def set_post_cancel_sink(
        self,
        sink: Callable[[SwellEvaluationReport, list[dict[str, Any]]], Any],
    ) -> None:
        """Register a callback invoked once after each cancellation batch."""
        self._post_cancel_sink = sink

    def _run_post_cancel_adjudication(
        self,
        report: SwellEvaluationReport,
        raw_events: list[dict[str, Any]],
    ) -> Any:
        """Drive post-cancel disposition of already-signed dispatch orders.

        The order ledger is the preferred collaborator (duck-typed); a raw sink
        callback is supported as well.  Adjudication failures must not mask the
        already-committed tombstone result, so they propagate as domain errors
        only when the caller explicitly drives the ledger itself; here the
        ledger call is part of the cancel transaction boundary and exceptions
        are allowed to surface to the HTTP/CLI caller.
        """
        if self._order_ledger is not None and hasattr(self._order_ledger, "adjudicate_cancellations"):
            return self._order_ledger.adjudicate_cancellations(
                report=report,
                raw_events=raw_events,
            )
        if self._post_cancel_sink is not None:
            return self._post_cancel_sink(report, raw_events)
        return None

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
