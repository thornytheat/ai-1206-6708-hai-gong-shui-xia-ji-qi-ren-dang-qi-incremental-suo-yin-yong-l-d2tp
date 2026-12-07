"""Dispatch-order ledger service: idempotent signing and post-cancel adjudication.

The service is the coordination point between the existing swell cancel entry
(``SwellCancelRevService.process_cancellations`` / ``POST /api/rov/cancel``)
and the signed-order ledger:

1. ``sign_order`` signs a multi-dive order.  Retries with the same
   ``idempotency_key`` return the stored order unchanged (same ``order_id`` and
   ``issued_at_utc``) and never add ledger rows.  Every line is re-checked
   against confirmed tombstones inside the storage transaction, so candidates
   recalled before a concurrent/late cancellation can never be signed out for a
   wave-revoked slot.
2. ``adjudicate_cancellations`` runs the pure adjudicator over every signed
   order touched by newly revoked tombstones, appending per-line dispositions
   while leaving the original order row untouched.
3. ``query_ledger`` / ``get_order_view`` expose the original signed content
   together with the 撤后处置 verdicts for post-event review.
4. ``build_continuation_plan`` / ``continue_order`` hand the deck the exact
   subset of lines adjudicated retainable so operations can resume immediately.
"""

from __future__ import annotations

import threading
import uuid
from typing import Any

from subsea_rov_index.core import (
    InvalidPayloadError,
    RovWalStore,
    SubseaRovError,
    TombstoneRevokedError,
    utc_now_iso,
)
from subsea_rov_index.dive_delta_ingest import DiveDeltaIngestService
from subsea_rov_index.dispatch_order.adjudicator import (
    adjudicate_order,
    disposition_signature,
    new_adjudication_id,
    tombstone_map_from_rows,
)
from subsea_rov_index.dispatch_order.contracts import (
    ADJUDICATION_FULLY_AFFECTED,
    ADJUDICATION_NO_IMPACT,
    ADJUDICATION_PARTIALLY_AFFECTED,
    SOURCE_PENDING_RECONCILE,
    SOURCE_SWELL_CANCEL_ENTRY,
    AdjudicationReport,
    ContinuationPlan,
    DispatchLedgerSnapshot,
    DispatchOrder,
    DispatchOrderItem,
    DispatchOrderView,
    LineDisposition,
    OrderAdjudicationResult,
    SignDispatchOrderRequest,
    VERDICT_WAVE_REVOKED,
)


class DispatchOrderNotFoundError(SubseaRovError):
    def __init__(self, order_id: str) -> None:
        super().__init__(
            "ERR_DISPATCH_ORDER_NOT_FOUND",
            f"Dispatch order {order_id!r} does not exist in the ledger.",
            {"order_id": order_id},
        )


class NoRetainableArrangementError(SubseaRovError):
    def __init__(self, order_id: str) -> None:
        super().__init__(
            "ERR_NO_RETAINABLE_ARRANGEMENT",
            f"Dispatch order {order_id!r} has no line that may continue after swell adjudication.",
            {"order_id": order_id},
        )


class DispatchOrderLedger:
    """Append-only dispatch-order ledger with idempotent signing and adjudication."""

    def __init__(
        self,
        store: RovWalStore | None = None,
        ingest_service: DiveDeltaIngestService | None = None,
        swell_service: Any | None = None,
    ) -> None:
        self._store = store
        self._ingest = ingest_service or DiveDeltaIngestService(store=store)
        self._swell = swell_service
        self._lock = threading.RLock()
        # In-memory fallback used when no SQLite store is supplied.
        self._mem_orders: dict[str, DispatchOrder] = {}
        self._mem_key_index: dict[str, str] = {}
        self._mem_dispositions: list[LineDisposition] = []
        self._mem_adjudications: list[AdjudicationReport] = []

    # ------------------------------------------------------------------
    # Collaborator wiring
    # ------------------------------------------------------------------

    def attach_swell_service(self, swell_service: Any) -> None:
        self._swell = swell_service

    def attach_ingest_service(self, ingest_service: DiveDeltaIngestService) -> None:
        self._ingest = ingest_service

    def process_swell_cancellations(
        self,
        raw_events: list[dict[str, Any]],
        epoch_seq: int | None = None,
    ) -> Any:
        """Run the existing swell cancel entry through an attached swell service.

        The cancel service's post-cancel hook (or this ledger's wiring) then
        adjudicates the signed-order ledger.  This is a convenience facade for
        direct service-level callers; HTTP/CLI use ``/api/rov/cancel``.
        """
        if self._swell is None or not hasattr(self._swell, "process_cancellations"):
            raise SubseaRovError(
                "ERR_SWELL_SERVICE_NOT_ATTACHED",
                "DispatchOrderLedger has no attached SwellCancelRevService; "
                "process events through SwellCancelRevService directly.",
            )
        return self._swell.process_cancellations(raw_events, epoch_seq=epoch_seq)

    #: Vocabulary aliases for the late-arriving sea-state entry.
    process_late_swell_records = process_swell_cancellations
    handle_swell_cancel_events = process_swell_cancellations

    # ------------------------------------------------------------------
    # Tombstone access
    # ------------------------------------------------------------------

    def _tombstone_map(self) -> dict[tuple[str, str], dict[str, Any]]:
        if self._store is not None:
            return tombstone_map_from_rows(self._store.load_tombstones())
        if self._swell is not None and hasattr(self._swell, "list_tombstones"):
            return tombstone_map_from_rows(self._swell.list_tombstones())
        return {}

    def _resolve_hull(self, hull_name: str) -> str:
        return str(self._ingest.resolve_canonical_hull(hull_name) or hull_name)

    # ------------------------------------------------------------------
    # Signing (签单 / 签出) with idempotency and commit-time guard
    # ------------------------------------------------------------------

    def sign_order(self, raw_request: dict[str, Any] | SignDispatchOrderRequest) -> DispatchOrder:
        order, _replayed = self.sign_order_with_replay(raw_request)
        return order

    #: Semantic aliases for callers that prefer dispatch vocabulary.
    sign_dispatch_order = sign_order
    issue_order = sign_order
    create_order = sign_order

    def sign_order_with_replay(
        self,
        raw_request: dict[str, Any] | SignDispatchOrderRequest,
    ) -> tuple[DispatchOrder, bool]:
        request = (
            raw_request
            if isinstance(raw_request, SignDispatchOrderRequest)
            else SignDispatchOrderRequest.from_dict(raw_request)
        )
        items = tuple(
            DispatchOrderItem.from_raw(item, self._resolve_hull)
            for item in request.items_raw
        )
        if not items:
            raise InvalidPayloadError("Dispatch order must contain at least one dive arrangement.")

        order_id = request.order_id or f"ORD-{uuid.uuid4().hex[:12].upper()}"
        issued_at = utc_now_iso()
        epoch_seq, active_version, config_hash = self._context_coordinates(request)

        draft = DispatchOrder(
            order_id=order_id,
            idempotency_key=request.idempotency_key,
            issued_at_utc=issued_at,
            items=items,
            signer=request.signer,
            deck=request.deck,
            epoch_seq=epoch_seq,
            active_version=active_version,
            config_hash=config_hash,
            continuation_of=request.continuation_of,
            reason_summary=request.reason_summary,
        ).with_digest()

        if self._store is not None:
            status, row = self._store.sign_dispatch_order(
                record={
                    "order_id": draft.order_id,
                    "idempotency_key": draft.idempotency_key,
                    "signer": draft.signer,
                    "deck": draft.deck,
                    "issued_at_utc": draft.issued_at_utc,
                    "epoch_seq": draft.epoch_seq,
                    "active_version": draft.active_version,
                    "config_hash": draft.config_hash,
                    "status": draft.status,
                    "continuation_of": draft.continuation_of,
                    "reason_summary": draft.reason_summary,
                    "order_digest": draft.order_digest,
                    "items": [item.to_dict() for item in draft.items],
                }
            )
            if status == "IDEMPOTENT_REPLAY":
                return DispatchOrder.from_stored_row(row), True
            return draft, False

        with self._lock:
            existing_id = self._mem_key_index.get(draft.idempotency_key)
            if existing_id is None and draft.order_id in self._mem_orders:
                existing_id = draft.order_id
            if existing_id is not None and existing_id in self._mem_orders:
                return self._mem_orders[existing_id], True

            tombstone_map = self._tombstone_map()
            blocked = [
                item.to_dict()
                for item in items
                if item.key() in tombstone_map
            ]
            if blocked:
                raise TombstoneRevokedError(
                    "Cannot sign dispatch order: one or more lines are permanently "
                    "revoked by confirmed swell cancellations.",
                    {"blocked_items": blocked},
                )

            self._mem_orders[draft.order_id] = draft
            self._mem_key_index[draft.idempotency_key] = draft.order_id
            return draft, False

    def _context_coordinates(
        self, request: SignDispatchOrderRequest
    ) -> tuple[int, int, str]:
        if self._store is not None:
            state = self._store.active_state()
            epoch = request.epoch_seq if request.epoch_seq is not None else state.active_epoch
            version = (
                request.active_version if request.active_version is not None else state.active_version
            )
            config_hash = request.config_hash if request.config_hash is not None else state.config_hash
            return int(epoch), int(version), str(config_hash)
        return (
            int(request.epoch_seq if request.epoch_seq is not None else 0),
            int(request.active_version if request.active_version is not None else 1),
            str(request.config_hash or ""),
        )

    # ------------------------------------------------------------------
    # Ledger reads
    # ------------------------------------------------------------------

    def _load_order_rows(
        self,
        order_id: str | None = None,
        idempotency_key: str | None = None,
        slot_id: str | None = None,
    ) -> list[DispatchOrder]:
        if self._store is not None:
            rows = self._store.list_dispatch_orders(
                order_id=order_id,
                idempotency_key=idempotency_key,
                slot_id=slot_id,
            )
            return [DispatchOrder.from_stored_row(row) for row in rows]
        orders = list(self._mem_orders.values())
        if order_id is not None:
            orders = [o for o in orders if o.order_id == order_id]
        if idempotency_key is not None:
            orders = [o for o in orders if o.idempotency_key == idempotency_key]
        if slot_id is not None:
            orders = [o for o in orders if any(item.slot_id == slot_id for item in o.items)]
        return orders

    def _load_disposition_rows(self) -> list[LineDisposition]:
        if self._store is not None:
            rows = self._store.list_order_dispositions()
            return [self._disposition_from_row(row) for row in rows]
        return list(self._mem_dispositions)

    @staticmethod
    def _disposition_from_row(row: dict[str, Any]) -> LineDisposition:
        return LineDisposition(
            disposition_id=str(row["disposition_id"]),
            adjudication_id=str(row["adjudication_id"]),
            order_id=str(row["order_id"]),
            canonical_hull_id=str(row["canonical_hull_id"]),
            slot_id=str(row["slot_id"]),
            verdict=str(row["verdict"]),
            adjudicated_at_utc=str(row["adjudicated_at_utc"]),
            deck_bay=str(row.get("deck_bay", "") or ""),
            reason_code=str(row.get("reason_code", "") or ""),
            cancel_seq=int(row["cancel_seq"]) if row.get("cancel_seq") is not None else None,
            hs_meters=float(row["hs_meters"]) if row.get("hs_meters") is not None else None,
            tp_seconds=float(row["tp_seconds"]) if row.get("tp_seconds") is not None else None,
            tombstone_revoked_at_utc=str(row.get("tombstone_revoked_at_utc", "") or ""),
        )

    def _latest_dispositions(
        self, dispositions: list[LineDisposition]
    ) -> dict[tuple[str, str], LineDisposition]:
        latest: dict[tuple[str, str], LineDisposition] = {}
        for disposition in dispositions:  # append order => last write wins
            latest[(disposition.order_id, disposition.key())] = disposition
        return latest

    def _build_view(
        self,
        order: DispatchOrder,
        latest: dict[tuple[str, str], LineDisposition],
    ) -> DispatchOrderView:
        order_dispositions = tuple(
            latest[(order.order_id, item.key())]
            for item in order.items
            if (order.order_id, item.key()) in latest
        )
        revoked = [d for d in order_dispositions if d.verdict == VERDICT_WAVE_REVOKED]
        if not order_dispositions:
            status = ADJUDICATION_NO_IMPACT
        elif len(revoked) == len(order.items):
            status = ADJUDICATION_FULLY_AFFECTED
        elif revoked:
            status = ADJUDICATION_PARTIALLY_AFFECTED
        else:
            status = ADJUDICATION_NO_IMPACT
        return DispatchOrderView(order=order, dispositions=order_dispositions, adjudication_status=status)

    def get_order(self, order_id: str) -> DispatchOrder | None:
        orders = self._load_order_rows(order_id=order_id)
        return orders[0] if orders else None

    def get_order_view(self, order_id: str) -> DispatchOrderView | None:
        order = self.get_order(order_id)
        if order is None:
            return None
        latest = self._latest_dispositions(self._load_disposition_rows())
        return self._build_view(order, latest)

    def require_order_view(self, order_id: str) -> DispatchOrderView:
        view = self.get_order_view(order_id)
        if view is None:
            raise DispatchOrderNotFoundError(order_id)
        return view

    def query_ledger(
        self,
        order_id: str | None = None,
        idempotency_key: str | None = None,
        hull_name: str | None = None,
        slot_id: str | None = None,
        adjudication_status: str | None = None,
    ) -> DispatchLedgerSnapshot:
        canonical_hull = self._resolve_hull(hull_name) if hull_name else None
        orders = self._load_order_rows(
            order_id=order_id,
            idempotency_key=idempotency_key,
            slot_id=slot_id,
        )
        if canonical_hull is not None:
            orders = [
                order
                for order in orders
                if any(item.canonical_hull_id == canonical_hull for item in order.items)
            ]

        latest = self._latest_dispositions(self._load_disposition_rows())
        views = [self._build_view(order, latest) for order in orders]
        # Newest signed order first (storage returns insertion order ascending).
        views = list(reversed(views))

        if adjudication_status:
            wanted = str(adjudication_status).strip().upper()
            aliases = {
                "PARTIAL": "PARTIALLY_WAVE_AFFECTED",
                "PARTIALLY_AFFECTED": "PARTIALLY_WAVE_AFFECTED",
                "PARTIALLY_CANCELLED": "PARTIALLY_WAVE_AFFECTED",
                "MIXED": "PARTIALLY_WAVE_AFFECTED",
                "FULL": "FULLY_WAVE_AFFECTED",
                "FULLY_CANCELLED": "FULLY_WAVE_AFFECTED",
                "CLEAR": "NO_CANCEL_IMPACT",
                "UNAFFECTED": "NO_CANCEL_IMPACT",
            }
            wanted = aliases.get(wanted, wanted)
            views = [view for view in views if view.adjudication_status == wanted]

        adjudications = self._load_adjudication_reports()
        disposition_count = len(self._load_disposition_rows())
        affected = sum(
            1 for view in views if view.adjudication_status != ADJUDICATION_NO_IMPACT
        )
        return DispatchLedgerSnapshot(
            orders=tuple(views),
            adjudications=tuple(adjudications),
            total_order_count=len(views),
            affected_order_count=affected,
            total_disposition_count=disposition_count,
        )

    def _load_adjudication_reports(self) -> list[AdjudicationReport]:
        if self._store is not None:
            rows = self._store.list_order_adjudications()
            return [AdjudicationReport.from_dict(row["report"]) for row in rows]
        return list(self._mem_adjudications)

    # ------------------------------------------------------------------
    # Adjudication triggered from the existing swell cancel entry
    # ------------------------------------------------------------------

    def on_cancel_processed(self, report: Any = None, raw_events: list[dict[str, Any]] | None = None) -> AdjudicationReport | None:
        """Sink compatible with ``SwellCancelRevService`` post-cancel hooks."""
        return self.adjudicate_cancellations(report=report, raw_events=raw_events)

    def adjudicate_cancellations(
        self,
        report: Any = None,
        raw_events: list[dict[str, Any]] | None = None,
        events: list[dict[str, Any]] | None = None,
        trigger_keys: set[tuple[str, str]] | list[tuple[str, str]] | None = None,
    ) -> AdjudicationReport | None:
        """Adjudicate signed orders touching newly confirmed tombstone keys."""
        tmap = self._tombstone_map()
        triggers: set[tuple[str, str]] = set()
        trigger_seqs: set[int] = set()

        if trigger_keys:
            triggers.update(trigger_keys)

        if report is not None and hasattr(report, "outcomes"):
            # Only tombstones newly inserted by THIS cancel batch can trigger a
            # fresh adjudication; duplicate submissions stay idempotent.
            for outcome in report.outcomes:
                if getattr(outcome, "status", "") == "TOMBSTONE_REVOKED":
                    key = (str(outcome.canonical_hull_id), str(outcome.slot_id))
                    triggers.add(key)
                    tomb = tmap.get(key)
                    if tomb and tomb.get("cancel_seq") is not None:
                        trigger_seqs.add(int(tomb["cancel_seq"]))
        else:
            # Direct callers passing raw events without a report: the cancel has
            # already been processed, so an event counts once its tombstone exists.
            for event in list(raw_events or []) + list(events or []):
                if not isinstance(event, dict):
                    continue
                hull_raw = event.get("canonical_hull_id") or event.get("hull_name") or event.get("hull")
                slot = event.get("slot_id") or event.get("slot")
                if hull_raw is None or slot is None:
                    continue
                canonical = str(event.get("canonical_hull_id") or self._resolve_hull(str(hull_raw)))
                key = (canonical, str(slot))
                if key in tmap:
                    triggers.add(key)
                    tomb = tmap.get(key) or {}
                    if tomb.get("cancel_seq") is not None:
                        trigger_seqs.add(int(tomb["cancel_seq"]))
                    elif event.get("cancel_seq") is not None:
                        try:
                            trigger_seqs.add(int(event["cancel_seq"]))
                        except (TypeError, ValueError):
                            pass

        if not triggers:
            return None

        event_count = len(raw_events or events or [])
        return self._adjudicate_orders(
            trigger_keys=triggers,
            trigger_seqs=sorted(trigger_seqs),
            event_count=event_count,
            source=SOURCE_SWELL_CANCEL_ENTRY,
        )

    def adjudicate_pending(self) -> AdjudicationReport | None:
        """Reconcile every order against current tombstones (idempotent).

        Orders whose latest dispositions already match the current verdict
        fingerprint are skipped, so repeated reconciliation never duplicates
        bookkeeping.
        """
        tmap = self._tombstone_map()
        affected_orders = [
            order
            for order in self._load_order_rows()
            if any(item.key() in tmap for item in order.items)
        ]
        if not affected_orders:
            return None

        latest = self._latest_dispositions(self._load_disposition_rows())
        adjudicated: list[OrderAdjudicationResult] = []
        adjudication_id = new_adjudication_id()
        now = utc_now_iso()
        for order in affected_orders:
            expected = adjudicate_order(order, tmap, adjudication_id, now)
            current_signature: dict[tuple[str, str], tuple[str, int | None]] = {}
            for item in order.items:
                existing = latest.get((order.order_id, item.key()))
                if existing is not None:
                    current_signature[item.key()] = (existing.verdict, existing.cancel_seq)
            if current_signature and disposition_signature(expected) == current_signature:
                continue
            adjudicated.append(expected)

        if not adjudicated:
            return None

        trigger_seqs = tuple(sorted({
            int(tmap[item.key()]["cancel_seq"])
            for order in affected_orders
            for item in order.items
            if item.key() in tmap and tmap[item.key()].get("cancel_seq") is not None
        }))
        report = AdjudicationReport(
            adjudication_id=adjudication_id,
            created_at_utc=now,
            source_entry=SOURCE_PENDING_RECONCILE,
            trigger_cancel_seqs=trigger_seqs,
            event_count=0,
            results=tuple(adjudicated),
        )
        self._persist_report(report)
        return report

    def _adjudicate_orders(
        self,
        trigger_keys: set[tuple[str, str]],
        trigger_seqs: list[int],
        event_count: int,
        source: str,
    ) -> AdjudicationReport | None:
        orders = self._load_order_rows()
        target_orders = [
            order for order in orders
            if any(item.key() in trigger_keys for item in order.items)
        ]
        if not target_orders:
            return None

        adjudication_id = new_adjudication_id()
        now = utc_now_iso()
        tmap = self._tombstone_map()
        results = tuple(
            adjudicate_order(order, tmap, adjudication_id, now)
            for order in target_orders
        )
        report = AdjudicationReport(
            adjudication_id=adjudication_id,
            created_at_utc=now,
            source_entry=source,
            trigger_cancel_seqs=tuple(trigger_seqs),
            event_count=event_count,
            results=results,
        )
        self._persist_report(report)
        return report

    def _persist_report(self, report: AdjudicationReport) -> None:
        disposition_dicts = [
            d.to_dict()
            for result in report.results
            for d in result.dispositions
        ]
        with self._lock:
            if self._store is not None:
                self._store.save_order_adjudication(report.to_dict(), disposition_dicts)
            else:
                self._mem_adjudications.append(report)
                self._mem_dispositions.extend(
                    LineDisposition(
                        disposition_id=d["disposition_id"],
                        adjudication_id=d["adjudication_id"],
                        order_id=d["order_id"],
                        canonical_hull_id=d["canonical_hull_id"],
                        slot_id=d["slot_id"],
                        verdict=d["verdict"],
                        adjudicated_at_utc=d["adjudicated_at_utc"],
                        line_id=d.get("line_id", ""),
                        deck_bay=d.get("deck_bay", ""),
                        reason_code=d.get("reason_code", ""),
                        cancel_seq=d.get("cancel_seq"),
                        hs_meters=d.get("hs_meters"),
                        tp_seconds=d.get("tp_seconds"),
                        tombstone_revoked_at_utc=d.get("tombstone_revoked_at_utc", ""),
                    )
                    for d in disposition_dicts
                )

    # ------------------------------------------------------------------
    # Deck continuation of retainable arrangements
    # ------------------------------------------------------------------

    def build_continuation_plan(self, order_id: str) -> ContinuationPlan:
        view = self.require_order_view(order_id)
        tmap = self._tombstone_map()
        latest = {d.key(): d for d in view.dispositions}
        continuable: list[DispatchOrderItem] = []
        blocked: list[DispatchOrderItem] = []
        for item in view.order.items:
            disposition = latest.get(item.key())
            is_revoked = (
                item.key() in tmap
                or (disposition is not None and disposition.verdict == VERDICT_WAVE_REVOKED)
            )
            if is_revoked:
                blocked.append(item)
            else:
                continuable.append(item)
        return ContinuationPlan(
            order_id=order_id,
            continuation_of=order_id,
            adjudication_status=view.adjudication_status,
            continuation_items=tuple(continuable),
            blocked_items=tuple(blocked),
        )

    def continue_order(
        self,
        order_id: str,
        idempotency_key: str | None = None,
        signer: str | None = None,
        reason_summary: str | None = None,
    ) -> tuple[DispatchOrder, bool]:
        """Sign a continuation order containing only adjudicated-retainable lines."""
        view = self.require_order_view(order_id)
        plan = self.build_continuation_plan(order_id)
        if not plan.continuation_items:
            raise NoRetainableArrangementError(order_id)

        payload = {
            "idempotency_key": idempotency_key or f"CONT-{order_id}",
            "order_id": f"CONT-{order_id}" if idempotency_key is None else "",
            "continuation_of": order_id,
            "signer": signer or view.order.signer,
            "reason_summary": reason_summary or f"CONTINUATION_AFTER_SWELL_ADJUDICATION:{order_id}",
            "items": [item.to_dict() for item in plan.continuation_items],
        }
        return self.sign_order_with_replay(payload)

    #: Alias used by HTTP/CLI layers.
    issue_continuation = continue_order

    # ------------------------------------------------------------------
    # Compatibility / vocabulary aliases
    # ------------------------------------------------------------------

    def list_orders(
        self,
        order_id: str | None = None,
        idempotency_key: str | None = None,
        hull_name: str | None = None,
        slot_id: str | None = None,
    ) -> list[DispatchOrder]:
        canonical_hull = self._resolve_hull(hull_name) if hull_name else None
        orders = self._load_order_rows(
            order_id=order_id,
            idempotency_key=idempotency_key,
            slot_id=slot_id,
        )
        if canonical_hull is not None:
            orders = [
                order
                for order in orders
                if any(item.canonical_hull_id == canonical_hull for item in order.items)
            ]
        return list(reversed(orders))

    def get_dispatch_order(self, order_id: str) -> DispatchOrder | None:
        return self.get_order(order_id)

    def query_dispatch_ledger(
        self,
        order_id: str | None = None,
        idempotency_key: str | None = None,
        hull_name: str | None = None,
        slot_id: str | None = None,
        adjudication_status: str | None = None,
    ) -> DispatchLedgerSnapshot:
        return self.query_ledger(
            order_id=order_id,
            idempotency_key=idempotency_key,
            hull_name=hull_name,
            slot_id=slot_id,
            adjudication_status=adjudication_status,
        )

    def sign_dispatch_order_with_replay(
        self,
        raw_request: dict[str, Any] | SignDispatchOrderRequest,
    ) -> tuple[DispatchOrder, bool]:
        return self.sign_order_with_replay(raw_request)

    def adjudicate_after_cancel(
        self,
        report: Any = None,
        raw_events: list[dict[str, Any]] | None = None,
    ) -> AdjudicationReport | None:
        return self.adjudicate_cancellations(report=report, raw_events=raw_events)


# Public alias matching the project's ``*Service`` naming convention.
DispatchOrderService = DispatchOrderLedger
