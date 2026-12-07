"""Compatibility alias module for the dispatch ledger / order adjudication API."""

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

#: The ledger service is also commonly named ``DispatchLedger``.
DispatchLedger = DispatchOrderLedger

__all__ = [
    "AdjudicationReport",
    "ContinuationPlan",
    "DispatchLedger",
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
