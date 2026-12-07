"""Service facade for ingesting dive-window deltas and canonicalizing ROV hulls."""

from __future__ import annotations

from typing import Any

from subsea_rov_index.core import RovWalStore, TombstoneRevokedError
from subsea_rov_index.dive_delta_ingest.contracts import (
    CanonicalDiveSlot,
    DeltaIngestReport,
    DiveDeltaInput,
    HalfOpenUtcWindow,
    IngestedSlotOutcome,
)
from subsea_rov_index.dive_delta_ingest.hull_alias_uf import (
    HullAliasUnionFind,
    compute_booked_hours_and_conflicts,
    parse_half_open_utc_window,
)


class DiveDeltaIngestService:
    """Ingests vessel ROV dive-window deltas with order-invariant Union-Find & seq dedup."""

    def __init__(self, store: RovWalStore | None = None) -> None:
        self._store = store
        self._uf = HullAliasUnionFind()
        if self._store is not None:
            for left, right in self._store.load_alias_edges():
                self._uf.union(left, right)

    def register_alias_groups(self, alias_groups: list[list[str]]) -> dict[str, list[str]]:
        edges: list[tuple[str, str]] = []
        for group in alias_groups:
            cleaned = [str(item).strip() for item in group if str(item).strip()]
            if not cleaned:
                continue
            anchor = cleaned[0]
            self._uf.add(anchor)
            for member in cleaned[1:]:
                self._uf.union(anchor, member)
                edges.append((anchor, member))
        if self._store is not None and edges:
            self._store.save_alias_edges(edges)
        return self._uf.equivalence_classes()

    def resolve_canonical_hull(self, hull_name: str) -> str:
        if self._store is not None:
            for left, right in self._store.load_alias_edges():
                self._uf.union(left, right)
        return self._uf.canonical_of(hull_name)

    @staticmethod
    def parse_window(start_utc: str, end_utc: str) -> HalfOpenUtcWindow:
        return parse_half_open_utc_window(start_utc, end_utc)

    def ingest_deltas(
        self,
        raw_deltas: list[dict[str, Any]],
        alias_groups: list[list[str]] | None = None,
        target_epoch: int | None = None,
    ) -> DeltaIngestReport:
        if alias_groups:
            self.register_alias_groups(alias_groups)

        epoch_seq = target_epoch
        if epoch_seq is None:
            epoch_seq = self._store.active_state().active_epoch if self._store is not None else 0

        parsed_inputs = [DiveDeltaInput.from_dict(item) for item in raw_deltas]
        new_edges: list[tuple[str, str]] = []
        for item in parsed_inputs:
            self._uf.add(item.hull_name)
            for alias in item.aliases:
                self._uf.union(item.hull_name, alias)
                new_edges.append((item.hull_name, alias))
        if self._store is not None and new_edges:
            self._store.save_alias_edges(new_edges)

        accepted = 0
        dedup = 0
        stale = 0
        blocked = 0
        outcomes: list[IngestedSlotOutcome] = []
        in_memory_seen: dict[tuple[str, str], tuple[int, str]] = {}
        slots_by_bay: dict[str, list[tuple[str, HalfOpenUtcWindow]]] = {}

        for item in parsed_inputs:
            canonical_hull = self._uf.canonical_of(item.hull_name)
            window = parse_half_open_utc_window(item.start_utc, item.end_utc)
            slot = CanonicalDiveSlot(
                canonical_hull_id=canonical_hull,
                raw_hull_name=item.hull_name,
                slot_id=item.slot_id,
                seq=item.seq,
                depth_rating_m=item.depth_rating_m,
                deck_bay=item.deck_bay,
                window=window,
                telemetry_vector=item.telemetry_vector,
                feature_metrics=dict(item.feature_metrics),
                exposure_propensity=item.exposure_propensity,
                epoch_seq=epoch_seq,
            )
            digest = slot.payload_digest()

            if self._store is not None:
                try:
                    status = self._store.upsert_dive_slot(
                        canonical_hull_id=canonical_hull,
                        slot_id=slot.slot_id,
                        epoch_seq=epoch_seq,
                        seq=slot.seq,
                        payload_dict=slot.to_dict(),
                        payload_digest=digest,
                    )
                except TombstoneRevokedError as exc:
                    blocked += 1
                    outcomes.append(
                        IngestedSlotOutcome(
                            canonical_hull_id=canonical_hull,
                            slot_id=slot.slot_id,
                            seq=slot.seq,
                            status="REVOKED_TOMBSTONE_BLOCKED",
                            detail=exc.message,
                        )
                    )
                    continue
            else:
                key = (canonical_hull, slot.slot_id)
                prev = in_memory_seen.get(key)
                if prev is not None:
                    prev_seq, prev_digest = prev
                    if slot.seq == prev_seq and digest == prev_digest:
                        status = "DUPLICATE_SEQ_IDEMPOTENT"
                    elif slot.seq <= prev_seq:
                        status = "STALE_DELTA_SEQ_IGNORED"
                    else:
                        in_memory_seen[key] = (slot.seq, digest)
                        status = "UPDATED"
                else:
                    in_memory_seen[key] = (slot.seq, digest)
                    status = "INSERTED"

            if status in ("INSERTED", "UPDATED"):
                accepted += 1
                slots_by_bay.setdefault(slot.deck_bay, []).append((slot.slot_id, slot.window))
            elif status == "DUPLICATE_SEQ_IDEMPOTENT":
                dedup += 1
            elif status == "STALE_DELTA_SEQ_IGNORED":
                stale += 1

            outcomes.append(
                IngestedSlotOutcome(
                    canonical_hull_id=canonical_hull,
                    slot_id=slot.slot_id,
                    seq=slot.seq,
                    status=status,
                )
            )

        if self._store is not None:
            slots_by_bay.clear()
            for raw_slot in self._store.load_epoch_slots(epoch_seq):
                loaded = CanonicalDiveSlot.from_dict(raw_slot)
                if not self._store.is_slot_revoked(loaded.canonical_hull_id, loaded.slot_id):
                    slots_by_bay.setdefault(loaded.deck_bay, []).append((loaded.slot_id, loaded.window))

        booked_hours, conflicts = compute_booked_hours_and_conflicts(slots_by_bay)
        return DeltaIngestReport(
            epoch_seq=epoch_seq,
            accepted_count=accepted,
            deduplicated_count=dedup,
            stale_ignored_count=stale,
            tombstone_blocked_count=blocked,
            total_booked_hours=booked_hours,
            deck_overlap_conflicts=conflicts,
            outcomes=tuple(outcomes),
        )
