"""Order reconciliation interface."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

_COMPARED_FIELDS = ("status", "quantity")


@dataclass
class ReconciliationResult:
    matched: int
    local_only: list[str]
    broker_only: list[str]
    mismatched: list[str]

    @property
    def clean(self) -> bool:
        return not (self.local_only or self.broker_only or self.mismatched)


class OrderReconciler:
    def reconcile(self, local: list[dict[str, Any]], broker: list[dict[str, Any]]) -> ReconciliationResult:
        local_by_id = {str(item["order_id"]): item for item in local}
        broker_by_id = {str(item["order_id"]): item for item in broker}

        shared_ids = sorted(local_by_id.keys() & broker_by_id.keys())
        mismatched = [
            order_id
            for order_id in shared_ids
            if any(
                field in local_by_id[order_id]
                and field in broker_by_id[order_id]
                and local_by_id[order_id][field] != broker_by_id[order_id][field]
                for field in _COMPARED_FIELDS
            )
        ]

        return ReconciliationResult(
            matched=len(shared_ids),
            local_only=sorted(local_by_id.keys() - broker_by_id.keys()),
            broker_only=sorted(broker_by_id.keys() - local_by_id.keys()),
            mismatched=mismatched,
        )
