"""Disjoint-set ROV hull alias canonicalization and half-open UTC interval logic."""

from __future__ import annotations

from datetime import datetime, timezone
import re
import unicodedata

from subsea_rov_index.core import InvalidIntervalError
from subsea_rov_index.dive_delta_ingest.contracts import HalfOpenUtcWindow

_STANDARD_ROV_CODE_RE = re.compile(r"^ROV-[A-Z0-9]+(?:-[A-Z0-9]+)*$")
_ASCII_CODE_RE = re.compile(r"^[A-Z0-9][A-Z0-9\-_]*$")


def normalize_alias_token(raw_name: str) -> str:
    cleaned = unicodedata.normalize("NFKC", raw_name).strip()
    return re.sub(r"\s+", " ", cleaned)


def _representative_rank_key(token: str) -> tuple[int, int, str]:
    upper = token.upper()
    if _STANDARD_ROV_CODE_RE.match(upper):
        return (0, len(token), upper)
    if _ASCII_CODE_RE.match(upper):
        return (1, len(token), upper)
    return (2, len(token), token)


class HullAliasUnionFind:
    """Order-invariant Union-Find for ROV hull and tether aliases."""

    def __init__(self) -> None:
        self._parent: dict[str, str] = {}
        self._canonical: dict[str, str] = {}

    def add(self, name: str) -> str:
        token = normalize_alias_token(name)
        if not token:
            return ""
        if token not in self._parent:
            self._parent[token] = token
            self._canonical[token] = token
        return token

    def find_root(self, name: str) -> str:
        token = self.add(name)
        if not token:
            return ""
        curr = token
        while self._parent[curr] != curr:
            self._parent[curr] = self._parent[self._parent[curr]]
            curr = self._parent[curr]
        return curr

    def union(self, left_name: str, right_name: str) -> str:
        root_a = self.find_root(left_name)
        root_b = self.find_root(right_name)
        if not root_a:
            return self._canonical.get(root_b, "")
        if not root_b:
            return self._canonical.get(root_a, "")
        if root_a == root_b:
            return self._canonical[root_a]

        canon_a = self._canonical[root_a]
        canon_b = self._canonical[root_b]
        winner = canon_a if _representative_rank_key(canon_a) <= _representative_rank_key(canon_b) else canon_b
        if root_a < root_b:
            self._parent[root_b] = root_a
            self._canonical[root_a] = winner
            del self._canonical[root_b]
        else:
            self._parent[root_a] = root_b
            self._canonical[root_b] = winner
            del self._canonical[root_a]
        return winner

    def canonical_of(self, name: str) -> str:
        root = self.find_root(name)
        if not root:
            return ""
        return self._canonical[root]

    def equivalence_classes(self) -> dict[str, list[str]]:
        groups: dict[str, list[str]] = {}
        for member in sorted(self._parent):
            rep = self.canonical_of(member)
            groups.setdefault(rep, []).append(member)
        return groups


def parse_half_open_utc_window(start_utc: str, end_utc: str) -> HalfOpenUtcWindow:
    """Parse ISO-8601 timestamps into strict UTC half-open [start_ts, end_ts) bounds."""
    try:
        start_dt = datetime.fromisoformat(start_utc.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(end_utc.replace("Z", "+00:00"))
    except ValueError as exc:
        raise InvalidIntervalError(
            f"Malformed ISO-8601 timestamp in [{start_utc}, {end_utc}): {exc}",
            {"start_utc": start_utc, "end_utc": end_utc},
        ) from exc

    if start_dt.tzinfo is None or end_dt.tzinfo is None:
        raise InvalidIntervalError(
            "Timestamps must carry explicit timezone offsets (e.g. Z or +08:00).",
            {"start_utc": start_utc, "end_utc": end_utc},
        )

    start_utc_dt = start_dt.astimezone(timezone.utc)
    end_utc_dt = end_dt.astimezone(timezone.utc)
    start_ts = int(start_utc_dt.timestamp())
    end_ts = int(end_utc_dt.timestamp())
    if end_ts <= start_ts:
        raise InvalidIntervalError(
            f"Half-open window must satisfy end_utc > start_utc, got [{start_utc}, {end_utc}).",
            {"start_ts": start_ts, "end_ts": end_ts},
        )

    return HalfOpenUtcWindow(
        start_utc=start_utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        end_utc=end_utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        start_ts=start_ts,
        end_ts=end_ts,
    )


def compute_booked_hours_and_conflicts(
    slots_by_bay: dict[str, list[tuple[str, HalfOpenUtcWindow]]],
) -> tuple[float, tuple[str, ...]]:
    """Verify half-open [start, end) deck bay intervals and sum booked hours without boundary double-count."""
    total_seconds = 0
    conflicts: list[str] = []
    for bay, entries in sorted(slots_by_bay.items()):
        ordered = sorted(entries, key=lambda item: (item[1].start_ts, item[1].end_ts, item[0]))
        prev_slot_id: str | None = None
        prev_win: HalfOpenUtcWindow | None = None
        merged_end = -1
        for slot_id, win in ordered:
            if prev_win is not None and prev_win.overlaps(win):
                conflicts.append(f"{bay}:{prev_slot_id}<->{slot_id}")
            if merged_end < 0 or win.start_ts >= merged_end:
                total_seconds += win.duration_seconds
                merged_end = win.end_ts
            elif win.end_ts > merged_end:
                total_seconds += win.end_ts - merged_end
                merged_end = win.end_ts
            prev_slot_id = slot_id
            prev_win = win
    return total_seconds / 3600.0, tuple(conflicts)
