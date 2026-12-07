"""Compatibility alias module for dispatch-order post-cancel adjudication.

The canonical implementation lives in :mod:`subsea_rov_index.dispatch_order`;
this module mirrors the ``swell_cancel_rev`` naming family and re-exports the
ledger service and its contracts.
"""

from subsea_rov_index.dispatch_order import (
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

#: Naming variant used by callers that think of the subsystem as the
#: dispatch-order cancellation/revision service.
DispatchOrderRevService = DispatchOrderLedger
DispatchOrderCancelService = DispatchOrderLedger

__all__ = [
    "AdjudicationReport",
    "ContinuationPlan",
    "DispatchLedgerSnapshot",
    "DispatchOrder",
    "DispatchOrderItem",
    "DispatchOrderLedger",
    "DispatchOrderNotFoundError",
    "DispatchOrderRevService",
    "DispatchOrderCancelService",
    "DispatchOrderService",
    "DispatchOrderView",
    "LineDisposition",
    "NoRetainableArrangementError",
    "OrderAdjudicationResult",
    "SignDispatchOrderRequest",
]
