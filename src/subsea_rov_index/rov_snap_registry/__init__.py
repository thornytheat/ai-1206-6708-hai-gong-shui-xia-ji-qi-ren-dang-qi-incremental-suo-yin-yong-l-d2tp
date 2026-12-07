"""Optimistic-locked ROV snapshot registry, lineage DAG check, and config-hash propagation."""

from subsea_rov_index.rov_snap_registry.contracts import (
    EpochStageSummary,
    SnapshotSwitchReceipt,
)
from subsea_rov_index.rov_snap_registry.service import RovSnapRegistryService

__all__ = [
    "EpochStageSummary",
    "RovSnapRegistryService",
    "SnapshotSwitchReceipt",
]
