"""Contracts for signed dispatch orders and post-swell-cancel dispositions.

A *dispatch order* (签派单) is the immutable record of what the deck actually
signed out at issue time.  One order may carry several dive arrangements
(潜次): some ``(canonical_hull_id, slot_id)`` lines may later be hit by a
late-arriving swell tombstone while sibling lines remain operable.

The ledger never mutates the original order: cancellation handling is
recorded as append-only per-line dispositions (撤后处置) linked by
``order_id``, and every sign request is deduplicated by its idempotency key
so retries return the original order with its original issuance timestamp.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
import hashlib
import json
from typing import Any, Callable

from subsea_rov_index.core import InvalidPayloadError

# ---- Adjudication vocabularies (uppercase, matching the rest of the system) ----

ORDER_STATUS_ISSUED = "ISSUED"
"""The original signed order is immutable and stays in the ledger."""

VERDICT_WAVE_REVOKED = "WAVE_REVOKED"
"""Line belongs to a wave-tombstoned slot: it must never be signed out."""

VERDICT_RETAINED_CONTINUE = "RETAINED_CONTINUE"
"""Line has no swell tombstone: the arrangement may continue as usual."""

DISPOSITION_STATUS_REVOKED = "REVOKED"
DISPOSITION_STATUS_RETAINED = "RETAINED"
DISPOSITION_CONTINUABLE = "CONTINUABLE"
DISPOSITION_WAVE_AFFECTED = "WAVE_AFFECTED"

ADJUDICATION_NO_IMPACT = "NO_CANCEL_IMPACT"
ADJUDICATION_PARTIALLY_AFFECTED = "PARTIALLY_WAVE_AFFECTED"
ADJUDICATION_FULLY_AFFECTED = "FULLY_WAVE_AFFECTED"

SOURCE_SWELL_CANCEL_ENTRY = "SWELL_CANCEL_ENTRY"
SOURCE_PENDING_RECONCILE = "PENDING_RECONCILE"

_SLOT_KEYS = ("slot_id", "slot", "dive_slot_id", "dive_slot", "slot_ref")
_DECK_KEYS = ("deck_bay", "deck", "bay", "crane_bay")
_DEPTH_KEYS = ("depth_rating_m", "depth_rating", "rated_depth_m", "depth")
_START_KEYS = ("start_utc", "start_time_utc", "window_start_utc", "start")
_END_KEYS = ("end_utc", "end_time_utc", "window_end_utc", "end")
_LINE_ID_KEYS = ("line_id", "item_id", "arrangement_id", "id")
_NOTE_KEYS = ("note", "remark", "arrangement", "description", "plan_note")

_IDEMPOTENCY_KEYS = (
    "idempotency_key",
    "idempotencyKey",
    "sign_request_id",
    "signRequestId",
    "request_id",
    "requestId",
    "idem_key",
    "dedupe_key",
    "client_request_id",
    "clientRequestId",
)
_ORDER_ID_KEYS = ("order_id", "dispatch_order_id", "dispatchOrderId", "ticket_id", "order_no", "orderNo")
_SIGNER_KEYS = ("signer", "dispatcher", "issued_by", "operator", "signed_by", "deck_officer", "dispatcher_name")
_DECK_NAME_KEYS = ("deck", "deck_name", "mother_ship", "vessel", "ship_name", "platform")
_REASON_KEYS = ("reason_summary", "summary", "reason", "note", "remark", "purpose")
_CONTINUATION_KEYS = ("continuation_of", "parent_order_id", "based_on_order_id", "reissue_of", "source_order_id")
_ITEM_LIST_KEYS = ("items", "lines", "dives", "arrangements", "order_items", "dive_items", "assignments")


def _first_nonempty(raw: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in raw and raw[key] is not None:
            value = raw[key]
            if isinstance(value, str):
                value = value.strip()
                if value:
                    return value
            elif value != "":
                return value
    return None


def canonical_json_bytes(payload: Any) -> bytes:
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def content_idempotency_key(raw_items: list[dict[str, Any]], signer: str, continuation_of: str) -> str:
    """Deterministic dedupe key for a sign request without an explicit key."""
    digest = hashlib.sha256(
        canonical_json_bytes(
            {
                "items": raw_items,
                "signer": signer,
                "continuation_of": continuation_of,
            }
        )
    ).hexdigest()[:16]
    return f"REQ-{digest.upper()}"


@dataclass(frozen=True)
class DispatchOrderItem:
    """One signed dive arrangement line of a dispatch order."""

    canonical_hull_id: str
    slot_id: str
    hull_name: str = ""
    line_id: str = ""
    deck_bay: str = ""
    depth_rating_m: int | None = None
    start_utc: str = ""
    end_utc: str = ""
    note: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)

    def key(self) -> tuple[str, str]:
        return (self.canonical_hull_id, self.slot_id)

    @classmethod
    def from_raw(
        cls,
        raw: dict[str, Any],
        resolve_canonical: Callable[[str], str] | None = None,
    ) -> "DispatchOrderItem":
        if not isinstance(raw, dict):
            raise InvalidPayloadError("Dispatch order item must be a JSON object.")

        slot_id = _first_nonempty(raw, _SLOT_KEYS)
        # Prefer the original signed spelling (hull_name); canonical_hull_id is
        # the normalized identity and must not overwrite the reviewable spelling.
        raw_hull = _first_nonempty(raw, ("hull_name", "hull", "rov_name", "vehicle"))
        explicit_canonical = _first_nonempty(raw, ("canonical_hull_id", "canonical_hull"))
        if raw_hull is None and explicit_canonical is not None:
            raw_hull = explicit_canonical
        if slot_id is None or str(slot_id).strip() == "":
            raise InvalidPayloadError(
                "Each dispatch order item requires a non-empty slot_id.",
                {"raw_item": raw},
            )
        if raw_hull is None or str(raw_hull).strip() == "":
            raise InvalidPayloadError(
                "Each dispatch order item requires a hull_name or canonical_hull_id.",
                {"slot_id": str(slot_id), "raw_item": raw},
            )
        slot_id = str(slot_id).strip()
        raw_hull = str(raw_hull).strip()

        canonical_hull = str(explicit_canonical).strip() if explicit_canonical else ""
        if not canonical_hull and resolve_canonical is not None:
            canonical_hull = str(resolve_canonical(raw_hull) or "").strip()
        if not canonical_hull:
            canonical_hull = raw_hull

        depth_raw = _first_nonempty(raw, _DEPTH_KEYS)
        depth_rating: int | None = None
        if depth_raw is not None:
            try:
                depth_rating = int(float(depth_raw))
            except (TypeError, ValueError):
                raise InvalidPayloadError(
                    f"depth_rating_m for slot {slot_id} must be numeric.",
                    {"depth_rating_m": depth_raw},
                ) from None
            if depth_rating <= 0:
                raise InvalidPayloadError(
                    f"depth_rating_m for slot {slot_id} must be > 0.",
                    {"depth_rating_m": depth_rating},
                )

        metadata: dict[str, Any] = {}
        for extra_key in (
            "rank",
            "readiness_score",
            "fused_seek_score",
            "fused_score",
            "candidate",
            "telemetry_vector",
            "feature_metrics",
            "exposure_propensity",
            "seq",
        ):
            if extra_key in raw and raw[extra_key] is not None:
                metadata[extra_key] = raw[extra_key]
        if isinstance(raw.get("metadata"), dict):
            metadata.update(raw["metadata"])

        line_id = _first_nonempty(raw, _LINE_ID_KEYS)
        deck_bay = _first_nonempty(raw, _DECK_KEYS)
        start_utc = _first_nonempty(raw, _START_KEYS)
        end_utc = _first_nonempty(raw, _END_KEYS)
        note = _first_nonempty(raw, _NOTE_KEYS)

        return cls(
            canonical_hull_id=canonical_hull,
            slot_id=slot_id,
            hull_name=raw_hull,
            line_id=str(line_id).strip() if line_id else "",
            deck_bay=str(deck_bay).strip() if deck_bay else "",
            depth_rating_m=depth_rating,
            start_utc=str(start_utc).strip() if start_utc else "",
            end_utc=str(end_utc).strip() if end_utc else "",
            note=str(note).strip() if note else "",
            metadata=metadata,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "line_id": self.line_id,
            "hull_name": self.hull_name or self.canonical_hull_id,
            "canonical_hull_id": self.canonical_hull_id,
            "slot_id": self.slot_id,
            "deck_bay": self.deck_bay,
            "depth_rating_m": self.depth_rating_m,
            "start_utc": self.start_utc,
            "end_utc": self.end_utc,
            "note": self.note,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class SignDispatchOrderRequest:
    """Normalized sign-request envelope with its retry identity."""

    idempotency_key: str
    order_id: str
    signer: str
    deck: str
    reason_summary: str
    continuation_of: str
    epoch_seq: int | None
    active_version: int | None
    config_hash: str | None
    items_raw: tuple[dict[str, Any], ...]
    source_payload: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SignDispatchOrderRequest":
        if not isinstance(raw, dict):
            raise InvalidPayloadError("Dispatch order sign request must be a JSON object.")

        raw_items = raw.get("items")
        if raw_items is None:
            for key in _ITEM_LIST_KEYS:
                if key in raw and isinstance(raw[key], list):
                    raw_items = raw[key]
                    break
        if raw_items is None and ("slot_id" in raw or "slot" in raw):
            raw_items = [raw]
        if not isinstance(raw_items, list) or not raw_items:
            raise InvalidPayloadError(
                "Dispatch order sign request requires a non-empty 'items' list of dive arrangements.",
            )
        items_raw: list[dict[str, Any]] = []
        for index, item in enumerate(raw_items):
            if not isinstance(item, dict):
                raise InvalidPayloadError(f"Order item #{index + 1} must be a JSON object.")
            items_raw.append(dict(item))

        signer = _first_nonempty(raw, _SIGNER_KEYS) or "DECK_DISPATCHER"
        deck = _first_nonempty(raw, _DECK_NAME_KEYS) or ""
        reason_summary = _first_nonempty(raw, _REASON_KEYS) or "DISPATCH_ORDER_SIGNED"
        continuation_of = _first_nonempty(raw, _CONTINUATION_KEYS) or ""
        order_id = _first_nonempty(raw, _ORDER_ID_KEYS) or ""

        idempotency_key = _first_nonempty(raw, _IDEMPOTENCY_KEYS)
        if not idempotency_key:
            if order_id:
                idempotency_key = f"ORDER:{order_id}"
            else:
                idempotency_key = content_idempotency_key(items_raw, str(signer), str(continuation_of))
        idempotency_key = str(idempotency_key).strip()

        def _optional_int(key: str) -> int | None:
            value = raw.get(key)
            if value is None or value == "":
                return None
            try:
                return int(value)
            except (TypeError, ValueError) as exc:
                raise InvalidPayloadError(f"{key} must be an integer.") from exc

        config_hash = raw.get("config_hash")
        return cls(
            idempotency_key=idempotency_key,
            order_id=str(order_id).strip(),
            signer=str(signer).strip(),
            deck=str(deck).strip(),
            reason_summary=str(reason_summary).strip(),
            continuation_of=str(continuation_of).strip(),
            epoch_seq=_optional_int("epoch_seq"),
            active_version=_optional_int("active_version"),
            config_hash=str(config_hash).strip() if config_hash else None,
            items_raw=tuple(items_raw),
            source_payload=dict(raw),
        )


@dataclass(frozen=True)
class DispatchOrder:
    """Immutable signed dispatch order (the original signed content)."""

    order_id: str
    idempotency_key: str
    issued_at_utc: str
    items: tuple[DispatchOrderItem, ...]
    signer: str = "DECK_DISPATCHER"
    deck: str = ""
    epoch_seq: int = 0
    active_version: int = 1
    config_hash: str = ""
    status: str = ORDER_STATUS_ISSUED
    continuation_of: str = ""
    reason_summary: str = ""
    order_digest: str = ""

    def compute_digest(self) -> str:
        body = {
            "order_id": self.order_id,
            "idempotency_key": self.idempotency_key,
            "issued_at_utc": self.issued_at_utc,
            "signer": self.signer,
            "deck": self.deck,
            "epoch_seq": self.epoch_seq,
            "active_version": self.active_version,
            "config_hash": self.config_hash,
            "status": self.status,
            "continuation_of": self.continuation_of,
            "reason_summary": self.reason_summary,
            "items": [item.to_dict() for item in self.items],
        }
        return hashlib.sha256(canonical_json_bytes(body)).hexdigest()

    def with_digest(self) -> "DispatchOrder":
        return replace(self, order_digest=self.compute_digest())

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "idempotency_key": self.idempotency_key,
            "status": self.status,
            "signer": self.signer,
            "deck": self.deck,
            "issued_at_utc": self.issued_at_utc,
            "epoch_seq": self.epoch_seq,
            "active_version": self.active_version,
            "config_hash": self.config_hash,
            "continuation_of": self.continuation_of,
            "reason_summary": self.reason_summary,
            "item_count": len(self.items),
            "items": [item.to_dict() for item in self.items],
            "order_digest": self.order_digest or self.compute_digest(),
        }

    @classmethod
    def from_stored_row(cls, row: dict[str, Any]) -> "DispatchOrder":
        raw_items = row.get("items")
        if isinstance(raw_items, str):
            raw_items = json.loads(raw_items)
        items = tuple(DispatchOrderItem.from_raw(d) for d in (raw_items or []))
        return cls(
            order_id=str(row["order_id"]),
            idempotency_key=str(row["idempotency_key"]),
            issued_at_utc=str(row["issued_at_utc"]),
            items=items,
            signer=str(row.get("signer", "") or "DECK_DISPATCHER"),
            deck=str(row.get("deck", "") or ""),
            epoch_seq=int(row.get("epoch_seq", 0) or 0),
            active_version=int(row.get("active_version", 1) or 1),
            config_hash=str(row.get("config_hash", "") or ""),
            status=str(row.get("status", ORDER_STATUS_ISSUED) or ORDER_STATUS_ISSUED),
            continuation_of=str(row.get("continuation_of", "") or ""),
            reason_summary=str(row.get("reason_summary", "") or ""),
            order_digest=str(row.get("order_digest", "") or ""),
        )


@dataclass(frozen=True)
class LineDisposition:
    """Adjudicated post-cancellation verdict for one order line."""

    disposition_id: str
    adjudication_id: str
    order_id: str
    canonical_hull_id: str
    slot_id: str
    verdict: str
    adjudicated_at_utc: str
    line_id: str = ""
    deck_bay: str = ""
    reason_code: str = ""
    cancel_seq: int | None = None
    hs_meters: float | None = None
    tp_seconds: float | None = None
    tombstone_revoked_at_utc: str = ""

    def key(self) -> tuple[str, str]:
        return (self.canonical_hull_id, self.slot_id)

    @property
    def continuable(self) -> bool:
        return self.verdict == VERDICT_RETAINED_CONTINUE

    def to_dict(self) -> dict[str, Any]:
        is_revoked = self.verdict == VERDICT_WAVE_REVOKED
        return {
            "disposition_id": self.disposition_id,
            "adjudication_id": self.adjudication_id,
            "order_id": self.order_id,
            "line_id": self.line_id,
            "canonical_hull_id": self.canonical_hull_id,
            "slot_id": self.slot_id,
            "deck_bay": self.deck_bay,
            "verdict": self.verdict,
            # Compatibility aliases for ledger consumers.
            "status": DISPOSITION_STATUS_REVOKED if is_revoked else DISPOSITION_STATUS_RETAINED,
            "disposition": DISPOSITION_WAVE_AFFECTED if is_revoked else DISPOSITION_CONTINUABLE,
            "continuable": not is_revoked,
            "wave_affected": is_revoked,
            "reason_code": self.reason_code,
            "cancel_seq": self.cancel_seq,
            "hs_meters": self.hs_meters,
            "tp_seconds": self.tp_seconds,
            "tombstone_revoked_at_utc": self.tombstone_revoked_at_utc,
            "adjudicated_at_utc": self.adjudicated_at_utc,
        }


@dataclass(frozen=True)
class OrderAdjudicationResult:
    """Per-order outcome of one adjudication batch."""

    order_id: str
    aggregate_status: str
    dispositions: tuple[LineDisposition, ...]

    @property
    def revoked_count(self) -> int:
        return sum(1 for d in self.dispositions if d.verdict == VERDICT_WAVE_REVOKED)

    @property
    def retained_count(self) -> int:
        return sum(1 for d in self.dispositions if d.verdict == VERDICT_RETAINED_CONTINUE)

    def revoked_keys(self) -> tuple[tuple[str, str], ...]:
        return tuple(d.key() for d in self.dispositions if d.verdict == VERDICT_WAVE_REVOKED)

    def retained_keys(self) -> tuple[tuple[str, str], ...]:
        return tuple(d.key() for d in self.dispositions if d.verdict == VERDICT_RETAINED_CONTINUE)

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "aggregate_status": self.aggregate_status,
            "original_order_preserved": True,
            "total_line_count": len(self.dispositions),
            "revoked_line_count": self.revoked_count,
            "retained_line_count": self.retained_count,
            "revoked_slots": [
                {"canonical_hull_id": d.canonical_hull_id, "slot_id": d.slot_id}
                for d in self.dispositions
                if d.verdict == VERDICT_WAVE_REVOKED
            ],
            "retained_slots": [
                {"canonical_hull_id": d.canonical_hull_id, "slot_id": d.slot_id}
                for d in self.dispositions
                if d.verdict == VERDICT_RETAINED_CONTINUE
            ],
            "dispositions": [d.to_dict() for d in self.dispositions],
        }


@dataclass(frozen=True)
class AdjudicationReport:
    """A batch of post-swell adjudications triggered through the cancel entry."""

    adjudication_id: str
    created_at_utc: str
    source_entry: str
    trigger_cancel_seqs: tuple[int, ...]
    event_count: int
    results: tuple[OrderAdjudicationResult, ...] = field(default_factory=tuple)

    @property
    def affected_order_count(self) -> int:
        return len(self.results)

    @property
    def revoked_line_count(self) -> int:
        return sum(r.revoked_count for r in self.results)

    @property
    def retained_line_count(self) -> int:
        return sum(r.retained_count for r in self.results)

    def to_dict(self) -> dict[str, Any]:
        return {
            "adjudication_id": self.adjudication_id,
            "created_at_utc": self.created_at_utc,
            "source_entry": self.source_entry,
            "trigger_cancel_seqs": list(self.trigger_cancel_seqs),
            "event_count": self.event_count,
            "affected_order_count": self.affected_order_count,
            "revoked_line_count": self.revoked_line_count,
            "retained_line_count": self.retained_line_count,
            "orders": [r.to_dict() for r in self.results],
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "AdjudicationReport":
        results: list[OrderAdjudicationResult] = []
        for order_raw in raw.get("orders", []):
            dispositions = tuple(
                LineDisposition(
                    disposition_id=str(d["disposition_id"]),
                    adjudication_id=str(d["adjudication_id"]),
                    order_id=str(d["order_id"]),
                    canonical_hull_id=str(d["canonical_hull_id"]),
                    slot_id=str(d["slot_id"]),
                    verdict=str(d["verdict"]),
                    adjudicated_at_utc=str(d["adjudicated_at_utc"]),
                    line_id=str(d.get("line_id", "")),
                    deck_bay=str(d.get("deck_bay", "")),
                    reason_code=str(d.get("reason_code", "")),
                    cancel_seq=int(d["cancel_seq"]) if d.get("cancel_seq") is not None else None,
                    hs_meters=float(d["hs_meters"]) if d.get("hs_meters") is not None else None,
                    tp_seconds=float(d["tp_seconds"]) if d.get("tp_seconds") is not None else None,
                    tombstone_revoked_at_utc=str(d.get("tombstone_revoked_at_utc", "")),
                )
                for d in order_raw.get("dispositions", [])
            )
            results.append(
                OrderAdjudicationResult(
                    order_id=str(order_raw["order_id"]),
                    aggregate_status=str(order_raw.get("aggregate_status", "")),
                    dispositions=dispositions,
                )
            )
        return cls(
            adjudication_id=str(raw["adjudication_id"]),
            created_at_utc=str(raw["created_at_utc"]),
            source_entry=str(raw.get("source_entry", SOURCE_SWELL_CANCEL_ENTRY)),
            trigger_cancel_seqs=tuple(int(x) for x in raw.get("trigger_cancel_seqs", [])),
            event_count=int(raw.get("event_count", 0)),
            results=tuple(results),
        )


@dataclass(frozen=True)
class DispatchOrderView:
    """Ledger read model: immutable original order plus current dispositions."""

    order: DispatchOrder
    dispositions: tuple[LineDisposition, ...] = field(default_factory=tuple)
    adjudication_status: str = ADJUDICATION_NO_IMPACT

    def revoked_items(self) -> tuple[DispatchOrderItem, ...]:
        revoked_keys = {d.key() for d in self.dispositions if d.verdict == VERDICT_WAVE_REVOKED}
        return tuple(item for item in self.order.items if item.key() in revoked_keys)

    def retained_items(self) -> tuple[DispatchOrderItem, ...]:
        revoked_keys = {d.key() for d in self.dispositions if d.verdict == VERDICT_WAVE_REVOKED}
        adjudicated_keys = {d.key() for d in self.dispositions}
        return tuple(
            item
            for item in self.order.items
            if item.key() not in revoked_keys and item.key() in adjudicated_keys
        )

    def to_dict(self) -> dict[str, Any]:
        order_dict = self.order.to_dict()
        revoked_items = [item.to_dict() for item in self.revoked_items()]
        retained_items = [item.to_dict() for item in self.retained_items()]
        return {
            **order_dict,
            "adjudication_status": self.adjudication_status,
            "wave_affected": self.adjudication_status != ADJUDICATION_NO_IMPACT,
            "dispositions": [d.to_dict() for d in self.dispositions],
            "revoked_items": revoked_items,
            "retained_items": retained_items,
            "revoked_line_count": len(revoked_items),
            "retained_line_count": len(retained_items),
            "original_order": order_dict,
        }


@dataclass(frozen=True)
class DispatchLedgerSnapshot:
    """Full dispatch-order ledger query result."""

    orders: tuple[DispatchOrderView, ...] = field(default_factory=tuple)
    adjudications: tuple[AdjudicationReport, ...] = field(default_factory=tuple)
    total_order_count: int = 0
    affected_order_count: int = 0
    total_disposition_count: int = 0

    def summary(self) -> dict[str, Any]:
        return {
            "total_order_count": self.total_order_count,
            "affected_order_count": self.affected_order_count,
            "clear_order_count": self.total_order_count - self.affected_order_count,
            "total_disposition_count": self.total_disposition_count,
            "adjudication_batch_count": len(self.adjudications),
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.summary(),
            "orders": [view.to_dict() for view in self.orders],
            "adjudications": [report.to_dict() for report in self.adjudications],
        }


@dataclass(frozen=True)
class ContinuationPlan:
    """Adjudicated set of arrangements the deck may continue immediately."""

    order_id: str
    continuation_of: str
    adjudication_status: str
    continuation_items: tuple[DispatchOrderItem, ...] = field(default_factory=tuple)
    blocked_items: tuple[DispatchOrderItem, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "continuation_of": self.continuation_of,
            "adjudication_status": self.adjudication_status,
            "continuable_count": len(self.continuation_items),
            "blocked_count": len(self.blocked_items),
            "continuation_items": [item.to_dict() for item in self.continuation_items],
            "blocked_items": [item.to_dict() for item in self.blocked_items],
        }
