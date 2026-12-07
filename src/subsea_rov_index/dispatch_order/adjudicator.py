"""Pure adjudication rules deciding which signed arrangements survive a swell cancel.

The adjudicator never mutates orders.  Given an immutable :class:`DispatchOrder`
and the current tombstone map ``(canonical_hull_id, slot_id) -> tombstone`` it
produces one :class:`LineDisposition` per original line:

* tombstoned line  -> ``WAVE_REVOKED`` (the dive cannot be signed out again);
* all other lines  -> ``RETAINED_CONTINUE`` (operations may proceed as usual).

The order-level aggregate is ``FULLY_WAVE_AFFECTED`` only when every line is
revoked, otherwise ``PARTIALLY_WAVE_AFFECTED`` when at least one line is.
"""

from __future__ import annotations

import uuid
from typing import Any

from subsea_rov_index.dispatch_order.contracts import (
    ADJUDICATION_FULLY_AFFECTED,
    ADJUDICATION_PARTIALLY_AFFECTED,
    DispatchOrder,
    LineDisposition,
    OrderAdjudicationResult,
    VERDICT_RETAINED_CONTINUE,
    VERDICT_WAVE_REVOKED,
)


def new_adjudication_id() -> str:
    return f"ADJ-{uuid.uuid4().hex[:12].upper()}"


def new_disposition_id(adjudication_id: str, line_index: int) -> str:
    return f"{adjudication_id}-L{line_index + 1:03d}"


def tombstone_map_from_rows(rows: list[dict[str, Any]] | tuple[Any, ...]) -> dict[tuple[str, str], dict[str, Any]]:
    """Normalize store rows or ``SwellTombstoneEntry`` objects into a key map."""
    mapping: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        if hasattr(row, "to_dict"):
            data = row.to_dict()
        else:
            data = dict(row)
        key = (str(data["canonical_hull_id"]), str(data["slot_id"]))
        mapping[key] = data
    return mapping


def build_line_disposition(
    *,
    disposition_id: str,
    adjudication_id: str,
    order_id: str,
    line_index: int,
    item: Any,
    tombstone: dict[str, Any] | None,
    adjudicated_at_utc: str,
) -> LineDisposition:
    if tombstone is not None:
        cancel_seq = tombstone.get("cancel_seq")
        hs_meters = tombstone.get("hs_meters")
        tp_seconds = tombstone.get("tp_seconds")
        return LineDisposition(
            disposition_id=disposition_id,
            adjudication_id=adjudication_id,
            order_id=order_id,
            canonical_hull_id=item.canonical_hull_id,
            slot_id=item.slot_id,
            verdict=VERDICT_WAVE_REVOKED,
            adjudicated_at_utc=adjudicated_at_utc,
            line_id=item.line_id,
            deck_bay=item.deck_bay or str(tombstone.get("deck_bay", "") or ""),
            reason_code=str(tombstone.get("reason_code", "SWELL_HS_EXCEEDED") or "SWELL_HS_EXCEEDED"),
            cancel_seq=int(cancel_seq) if cancel_seq is not None else None,
            hs_meters=float(hs_meters) if hs_meters is not None else None,
            tp_seconds=float(tp_seconds) if tp_seconds is not None else None,
            tombstone_revoked_at_utc=str(tombstone.get("revoked_at_utc", "") or ""),
        )
    return LineDisposition(
        disposition_id=disposition_id,
        adjudication_id=adjudication_id,
        order_id=order_id,
        canonical_hull_id=item.canonical_hull_id,
        slot_id=item.slot_id,
        verdict=VERDICT_RETAINED_CONTINUE,
        adjudicated_at_utc=adjudicated_at_utc,
        line_id=item.line_id,
        deck_bay=item.deck_bay,
        reason_code="NO_SWELL_TOMBSTONE",
    )


def adjudicate_order(
    order: DispatchOrder,
    tombstone_map: dict[tuple[str, str], dict[str, Any]],
    adjudication_id: str,
    adjudicated_at_utc: str,
) -> OrderAdjudicationResult:
    """Adjudicate every line of one original order against current tombstones."""
    dispositions: list[LineDisposition] = []
    revoked = 0
    for index, item in enumerate(order.items):
        tombstone = tombstone_map.get(item.key())
        disposition = build_line_disposition(
            disposition_id=new_disposition_id(adjudication_id, index),
            adjudication_id=adjudication_id,
            order_id=order.order_id,
            line_index=index,
            item=item,
            tombstone=tombstone,
            adjudicated_at_utc=adjudicated_at_utc,
        )
        if disposition.verdict == VERDICT_WAVE_REVOKED:
            revoked += 1
        dispositions.append(disposition)

    if revoked == 0:
        # Defensive: callers only adjudicate orders touched by cancellations,
        # but keep a well-defined aggregate for pure reuse.
        aggregate = "NO_CANCEL_IMPACT"
    elif revoked == len(order.items):
        aggregate = ADJUDICATION_FULLY_AFFECTED
    else:
        aggregate = ADJUDICATION_PARTIALLY_AFFECTED

    return OrderAdjudicationResult(
        order_id=order.order_id,
        aggregate_status=aggregate,
        dispositions=tuple(dispositions),
    )


def disposition_signature(result: OrderAdjudicationResult) -> dict[tuple[str, str], tuple[str, int | None]]:
    """Current-verdict fingerprint used to make pending reconciliation idempotent."""
    return {
        d.key(): (d.verdict, d.cancel_seq)
        for d in result.dispositions
    }
