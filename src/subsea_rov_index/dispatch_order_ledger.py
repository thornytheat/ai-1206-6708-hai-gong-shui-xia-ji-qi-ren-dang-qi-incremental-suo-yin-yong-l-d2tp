"""Compatibility alias module for the signed dispatch-order ledger.

The canonical implementation lives in :mod:`subsea_rov_index.dispatch_order`;
this flat module re-exports its public API for callers/tests that import the
ledger under the ``dispatch_order_ledger`` module name.
"""

from subsea_rov_index.dispatch_order import (
    ADJUDICATION_FULLY_AFFECTED,
    ADJUDICATION_NO_IMPACT,
    ADJUDICATION_PARTIALLY_AFFECTED,
    SOURCE_PENDING_RECONCILE,
    SOURCE_SWELL_CANCEL_ENTRY,
    VERDICT_RETAINED_CONTINUE,
    VERDICT_WAVE_REVOKED,
    AdjudicationReport,
    ContinuationPlan,
    DispatchLedgerSnapshot,
    DispatchOrder,
    DispatchOrderItem,
    DispatchOrderLedger,
    DispatchOrderNotFoundError,
    DispatchOrderService,
    DispatchOrderView,
    LineDisposition,
    NoRetainableArrangementError,
    OrderAdjudicationResult,
    SignDispatchOrderRequest,
)

__all__ = [
    "ADJUDICATION_FULLY_AFFECTED",
    "ADJUDICATION_NO_IMPACT",
    "ADJUDICATION_PARTIALLY_AFFECTED",
    "SOURCE_PENDING_RECONCILE",
    "SOURCE_SWELL_CANCEL_ENTRY",
    "VERDICT_RETAINED_CONTINUE",
    "VERDICT_WAVE_REVOKED",
    "AdjudicationReport",
    "ContinuationPlan",
    "DispatchLedgerSnapshot",
    "DispatchOrder",
    "DispatchOrderItem",
    "DispatchOrderLedger",
    "DispatchOrderNotFoundError",
    "DispatchOrderService",
    "DispatchOrderView",
    "LineDisposition",
    "NoRetainableArrangementError",
    "OrderAdjudicationResult",
    "SignDispatchOrderRequest",
]
