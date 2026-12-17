"""The ERP receive endpoint — the HTTP endpoint AIOTIC calls with a reviewed order.

Contract (see the guide → *Receiving orders*):

* ``POST <your URL>`` with ``X-API-KEY: <key you gave AIOTIC>`` and a JSON body
  ``{"request_id": "...", "purchase_order": {...}}``.
* Reply with JSON ``{"success": true, "order_number": "..."}`` or ``{"success": false, "error": "..."}``.
  A boolean ``success`` is authoritative at any HTTP status. Without one, AIOTIC accepts only a 2xx answer;
  a body that is not JSON is a failed send at any status.
* With ``success: false`` two statuses say more. 409: you already have this order from an earlier send. 504: you do
  not know whether the order was created, and the operator is told to check your ERP before sending again.
* A ``success: false`` needs an ``error`` text. Without one AIOTIC has no refusal to show and treats the outcome as
  unknown, at any status.
* ``{"success": false, "error": "...", "retryable": true}`` makes AIOTIC send the same order again, 2 more
  times by default. Only say so when a repeat cannot create the order twice.
* ``request_id`` is the same on every send of an order → be idempotent.

:class:`ErpReceiver` implements all of that framework-independently; :func:`create_receive_router`
wraps it for FastAPI. Wire it into Flask/Django/anything by calling ``receiver.handle(...)``.
"""

import hmac
import logging
import sqlite3
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

from pydantic import ValidationError

from .erp.ports import ErpCreateResult, ErpHasOrder, ErpPort, ErpRejected, usable_order_number
from .models import ErpReceiveRequest, ErpReceiveResponse
from .pipeline import Pipeline, Verdict

log = logging.getLogger("aiotic.receive")


class IdempotencyStore(Protocol):
    """Remembers ``request_id → ERP order number`` so a retried send never books twice."""

    def get(self, request_id: str) -> str | None: ...

    def put(self, request_id: str, order_number: str) -> None: ...

    # SeenOrdersStore for the duplicate-order rule
    def seen(self, key: str) -> bool: ...

    def remember(self, key: str, value: str) -> None: ...


class InMemoryStore:
    def __init__(self) -> None:
        self._d: dict[str, str] = {}
        self._lock = threading.Lock()

    def get(self, request_id: str) -> str | None:
        return self._d.get(f"req:{request_id}")

    def put(self, request_id: str, order_number: str) -> None:
        with self._lock:
            self._d[f"req:{request_id}"] = order_number

    def seen(self, key: str) -> bool:
        return f"key:{key}" in self._d

    def remember(self, key: str, value: str) -> None:
        with self._lock:
            self._d[f"key:{key}"] = value


class SqliteStore:
    """Durable store in a single SQLite file — enough for one service instance. Use your DB for more."""

    def __init__(self, path: str = "aiotic-integration.db"):
        self.path = path
        self._lock = threading.Lock()
        with sqlite3.connect(self.path) as c:
            c.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT, ts DATETIME DEFAULT CURRENT_TIMESTAMP)")

    def _get(self, k: str) -> str | None:
        with sqlite3.connect(self.path) as c:
            row = c.execute("SELECT v FROM kv WHERE k = ?", (k,)).fetchone()
            return row[0] if row else None

    def _put(self, k: str, v: str) -> None:
        with self._lock, sqlite3.connect(self.path) as c:
            c.execute("INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)", (k, v))

    def get(self, request_id: str) -> str | None:
        return self._get(f"req:{request_id}")

    def put(self, request_id: str, order_number: str) -> None:
        self._put(f"req:{request_id}", order_number)

    def seen(self, key: str) -> bool:
        return self._get(f"key:{key}") is not None

    def remember(self, key: str, value: str) -> None:
        self._put(f"key:{key}", value)


@dataclass(slots=True)
class ReceiveOutcome:
    response: ErpReceiveResponse
    verdict: Verdict | None
    result: ErpCreateResult | None
    http_status: int = 200


class ErpReceiver:
    """Framework-agnostic handler for the receive endpoint.

    ``handle()`` never raises for business problems; it returns a :class:`ReceiveOutcome` whose
    ``response`` and ``http_status`` are exactly what to send back to AIOTIC. An unexpected exception from the
    adapter leaves open whether the order was created. It is answered with ``success: false``, a generic message (the
    details go to your logs) and status 504, so that AIOTIC tells the operator to check the ERP before sending again.

    **Idempotency, and who guarantees what.** Deliveries with the same ``request_id`` are serialised
    by one receiver instance: the second waits for the first and then answers with the stored result, so
    one receiver never creates two orders for one id. Across instances or receivers, after a restart that lost
    the store, or when the ERP accepted an order but the response was lost, the guarantee comes from the
    ERP: ``create_sales_order`` must store the ``request_id`` as a unique external reference and return
    the existing order when it already exists (see :class:`aiotic.erp.ports.ErpPort`). The receiver asks
    ``find_order_by_request_id`` before every create, but only the ERP's uniqueness makes
    "one ``request_id`` → at most one sales order" true everywhere.
    """

    def __init__(
        self,
        erp: ErpPort,
        *,
        api_key: str,
        pipeline: Pipeline | None = None,
        store: IdempotencyStore | None = None,
        on_accepted: Callable[[ErpReceiveRequest, ErpCreateResult, Verdict | None], None] | None = None,
        on_rejected: Callable[[ErpReceiveRequest, ErpReceiveResponse, Verdict | None], None] | None = None,
        generic_error: str = "The ERP did not confirm the order. Check whether it exists before sending it again.",
    ):
        if not api_key:
            raise ValueError("api_key is required — it is the value AIOTIC sends in X-API-KEY")
        self.erp = erp
        self.api_key = api_key
        self.pipeline = pipeline
        self.store = store or InMemoryStore()
        self.on_accepted = on_accepted
        self.on_rejected = on_rejected
        self.generic_error = generic_error
        self._inflight: dict[str, list[Any]] = {}  # request_id → [lock, waiters]
        self._inflight_guard = threading.Lock()

    def verify_key(self, provided: str | None) -> bool:
        return bool(provided) and hmac.compare_digest(provided.encode(), self.api_key.encode())

    # One delivery per request_id at a time for this receiver instance. The entry disappears when nobody waits on it.
    def _enter(self, rid: str) -> list[Any]:
        with self._inflight_guard:
            entry = self._inflight.get(rid)
            if entry is None:
                entry = self._inflight[rid] = [threading.Lock(), 0]
            entry[1] += 1
        entry[0].acquire()
        return entry

    def _leave(self, rid: str, entry: list[Any]) -> None:
        entry[0].release()
        with self._inflight_guard:
            entry[1] -= 1
            if entry[1] == 0:
                self._inflight.pop(rid, None)

    def handle(self, body: dict[str, Any] | bytes | str, *, api_key_header: str | None) -> ReceiveOutcome:
        if not self.verify_key(api_key_header):
            return ReceiveOutcome(ErpReceiveResponse.rejected("Unauthorized: invalid X-API-KEY"), None, None, http_status=401)
        try:
            req = ErpReceiveRequest.model_validate_json(body) if isinstance(body, (bytes, str)) else ErpReceiveRequest.model_validate(body)
        except ValidationError as exc:
            log.warning("receive: malformed payload: %s", exc)
            return ReceiveOutcome(ErpReceiveResponse.rejected(f"Malformed payload: {exc.errors()[0]['msg']}"), None, None, http_status=400)

        rid = str(req.request_id)
        entry = self._enter(rid)
        try:
            return self._process(req, rid)
        finally:
            self._leave(rid, entry)

    def _unknown(self, verdict: Verdict | None = None) -> ReceiveOutcome:
        """The answer when nobody can say whether the ERP has the order: AIOTIC reads a 504 as exactly that."""
        return ReceiveOutcome(ErpReceiveResponse.rejected(self.generic_error), verdict, None, http_status=504)

    def _refused(self, req: ErpReceiveRequest, exc: ErpRejected, verdict: Verdict | None = None) -> ReceiveOutcome:
        """The answer to a refusal of the ERP. It always has a text: AIOTIC reads a refusal without one as unknown."""
        resp = ErpReceiveResponse.rejected(str(exc).strip() or "The ERP refused the order without giving a reason.", retryable=getattr(exc, "retryable", False))
        if self.on_rejected:
            self.on_rejected(req, resp, verdict)
        return ReceiveOutcome(resp, verdict, None, http_status=409 if isinstance(exc, ErpHasOrder) else 200)

    def _process(self, req: ErpReceiveRequest, rid: str) -> ReceiveOutcome:
        # 1. Idempotency — same request id → same answer, no second booking.
        try:
            existing = self.store.get(rid)
            if not existing and (found := self.erp.find_order_by_request_id(rid)):
                existing = usable_order_number(found.order_number)
                if not existing:  # it is there, so creating it again is the one thing not to do
                    raise ErpHasOrder("The ERP has this order from an earlier send, but gave no number for it.")
        except ErpHasOrder as exc:
            return self._refused(req, exc)
        except Exception:  # an earlier delivery may have created the order, and nobody can tell now
            log.exception("receive: ERP lookup failed for %s", rid)
            return self._unknown()
        if existing:
            log.info("receive: %s already booked as %s (replay)", rid, existing)
            return ReceiveOutcome(ErpReceiveResponse.accepted(existing), None, ErpCreateResult(existing, created=False))

        # 2. Pipeline — the validation layer (essential for data-API ERPs).
        verdict: Verdict | None = None
        order = req.purchase_order
        if self.pipeline:
            verdict = self.pipeline.run(order, {"request_id": rid})
            order = verdict.order
            if not verdict.ok:
                resp = ErpReceiveResponse.rejected(verdict.error_message())
                if self.on_rejected:
                    self.on_rejected(req, resp, verdict)
                return ReceiveOutcome(resp, verdict, None)

        # 3. Create in the ERP.
        try:
            result = self.erp.create_sales_order(rid, order)
            number = usable_order_number(result.order_number)
            if not number:  # booked: success without a reference would mark the order as sent under nothing
                raise ErpHasOrder("The ERP booked this order, but gave no number for it.")
            result.order_number = number
        except ErpRejected as exc:
            return self._refused(req, exc, verdict)
        except Exception:
            log.exception("receive: ERP create failed for %s", rid)
            return self._unknown(verdict)

        self.store.put(rid, result.order_number)
        self.store.remember(f"{order.customer.customer_id or '?'}::{order.order_number.upper()}", result.order_number)
        if self.on_accepted:
            self.on_accepted(req, result, verdict)
        log.info("receive: %s booked as %s", rid, result.order_number)
        return ReceiveOutcome(ErpReceiveResponse.accepted(result.order_number), verdict, result)


def create_receive_router(receiver: ErpReceiver, *, path: str = "/aiotic/orders") -> Any:
    """FastAPI router exposing the receive endpoint. Requires the ``server`` extra."""
    from fastapi import APIRouter, Header, Request, Response

    router = APIRouter()

    @router.post(path, summary="AIOTIC ERP receive endpoint")
    async def receive(request: Request, response: Response, x_api_key: str | None = Header(default=None, alias="X-API-KEY")) -> dict[str, Any]:
        body = await request.body()
        outcome = receiver.handle(body, api_key_header=x_api_key)
        response.status_code = outcome.http_status
        return outcome.response.model_dump(mode="json", exclude_none=True)

    return router
