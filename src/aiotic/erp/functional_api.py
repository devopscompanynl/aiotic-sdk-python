"""Template adapter for an ERP with a *functional* API (the ERP validates the order itself).

Copy this file, rename the class, and replace the three ``_map_*`` methods and the two HTTP calls
with your ERP's endpoints. Keep the contract: return :class:`ErpCreateResult`, raise
:class:`ErpRejected` for business refusals (the text goes back to the operator), raise
:class:`ErpHasOrder` when the order is there but its number is not, and let other exceptions
propagate (the outcome is then unknown, and the operator is told to check the ERP).

**Required ERP capability.** The external reference (``externalReference`` below) must be unique in
the ERP: a second create with the same value has to fail, which this template expects as HTTP 409.
The adapter then looks the order up and returns it with ``created=False``, so two deliveries of the
same ``request_id`` — even to different service instances — end in one sales order. An ERP can use 409
for other conflicts too. Put the exact error codes of yours in the four sets below: a conflict that is in
none of them is answered as unknown, never as booked or refused. If your ERP does
not enforce that uniqueness, add it (a unique index or a duplicate check inside one transaction)
before relying on this adapter; nothing on the client side can replace it.
"""

from __future__ import annotations

from typing import Any

import httpx

from ..models import ErpPurchaseOrder
from .ports import ErpCreateResult, ErpHasOrder, ErpRejected, usable_order_number


class FunctionalApiAdapter:
    """Example: a REST ERP with ``GET /salesOrders?externalReference=`` and ``POST /salesOrders``, whose errors read
    ``{"error": {"code": "…", "message": "…"}}``."""

    # What a 409 of your ERP means. Compared as a whole, never as part of a text: "duplicate" is also in the message
    # about a duplicate line, and an answer can repeat the external reference without being about it.
    DUPLICATE_REFERENCE_CODES: frozenset[str] = frozenset({"DUPLICATE_EXTERNAL_REFERENCE"})
    REFUSAL_CODES: frozenset[str] = frozenset({"CREDIT_LIMIT", "CUSTOMER_BLOCKED", "DUPLICATE_LINE"})
    # Only for an ERP that gives no code: complete messages, in lower case.
    DUPLICATE_REFERENCE_MESSAGES: frozenset[str] = frozenset({"duplicate external reference"})
    REFUSAL_MESSAGES: frozenset[str] = frozenset({"credit limit exceeded"})

    def __init__(self, base_url: str, token: str, *, timeout: float = 20.0, client: httpx.Client | None = None):
        self._http = client or httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout, headers={"Authorization": f"Bearer {token}"})

    # ---- mapping (adapt to your ERP) ---------------------------------------------------
    def _map_header(self, request_id: str, o: ErpPurchaseOrder) -> dict[str, Any]:
        return {
            "externalReference": request_id,  # AIOTIC request id → idempotency + traceability
            "customerNumber": o.customer.customer_id,
            "customerPurchaseOrderNumber": o.order_number,
            "orderDate": o.order_date,
            "requestedDeliveryDate": o.delivery_date,
            "currencyCode": o.currency,
            "shipTo": self._map_ship_to(o),
            "note": o.additional_information,
            "lines": [self._map_line(i, idx) for idx, i in enumerate(o.items, start=1)],
        }

    def _map_ship_to(self, o: ErpPurchaseOrder) -> dict[str, Any]:
        r = o.shipping_details.recipient
        return {"name": r.company, "contact": r.contact_person, "street": r.address.street, "postalCode": r.address.postal_code, "city": r.address.city, "countryCode": r.address.country}

    def _map_line(self, item: Any, line_no: int) -> dict[str, Any]:
        return {"lineNo": line_no, "itemNo": item.article_number, "description": item.description, "quantity": item.quantity, "unitOfMeasure": item.unit, "unitPrice": item.price}

    # ---- ErpPort -----------------------------------------------------------------------
    def find_order_by_request_id(self, request_id: str) -> ErpCreateResult | None:
        r = self._http.get("/salesOrders", params={"externalReference": request_id})
        r.raise_for_status()
        body = r.json()
        rows = body["value"] if isinstance(body, dict) else body
        if not isinstance(rows, list):  # not an answer to the question, so not "there is none" either
            raise ValueError("the ERP's order lookup did not return a list")
        if not rows:
            return None
        number = usable_order_number(rows[0].get("number")) if isinstance(rows[0], dict) else None
        if not number:
            raise ErpHasOrder("The ERP has this order from an earlier send, but gave no number for it.")
        return ErpCreateResult(order_number=number, created=False)

    @staticmethod
    def _error(r: httpx.Response) -> tuple[str, str]:
        """The error's code and message, each empty when the answer has none."""
        try:
            error = r.json()["error"]
            code, message = error.get("code"), error.get("message")
        except (ValueError, KeyError, TypeError, AttributeError):
            return "", ""
        return (code.strip() if isinstance(code, str) else ""), (message.strip() if isinstance(message, str) else "")

    def _error_message(self, r: httpx.Response) -> str:
        return (self._error(r)[1] or r.text)[:500]

    def _conflict(self, r: httpx.Response) -> str:
        """What a 409 says: ``duplicate`` (this external reference exists), ``refused`` (a business reason, nothing
        was created) or ``unknown``. A code decides when there is one, and otherwise the complete message."""
        code, message = self._error(r)
        value = code or message.casefold().rstrip(".")
        if value in (self.DUPLICATE_REFERENCE_CODES if code else self.DUPLICATE_REFERENCE_MESSAGES):
            return "duplicate"
        return "refused" if value in (self.REFUSAL_CODES if code else self.REFUSAL_MESSAGES) else "unknown"

    def create_sales_order(self, request_id: str, order: ErpPurchaseOrder) -> ErpCreateResult:
        r = self._http.post("/salesOrders", json=self._map_header(request_id, order))
        if r.status_code == 409:
            # Mostly a duplicate external reference: another delivery of this request_id won. Answer with its order.
            conflict = self._conflict(r)
            try:
                existing = self.find_order_by_request_id(request_id)
            except ErpHasOrder:
                raise
            except Exception:  # no answer, or one that cannot be read
                if conflict != "duplicate":
                    raise
                existing = None
            if existing:
                return existing
            if conflict == "duplicate":  # booked, its number cannot be found: not a refusal, or it is booked twice
                raise ErpHasOrder(self._error_message(r))
            if conflict == "refused":
                raise ErpRejected(self._error_message(r))
            r.raise_for_status()  # a conflict this adapter does not know: the outcome is unknown
        if r.status_code in (400, 422):
            # Functional ERPs return a business reason — pass it on to the operator verbatim.
            raise ErpRejected(self._error_message(r))
        r.raise_for_status()
        body = r.json()
        number = usable_order_number(body.get("number"))
        if number:
            return ErpCreateResult(order_number=number, created=True, details=body)
        # Accepted without a number. Ask for it; when the order is not there either, the outcome is unknown.
        created = self.find_order_by_request_id(request_id)
        if not created:
            raise ValueError("the ERP accepted the order but gave no number, and the order cannot be found")
        return ErpCreateResult(order_number=created.order_number, created=True, details=body)
