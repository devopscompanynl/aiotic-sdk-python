"""Exception hierarchy. Every error carries the HTTP status and the server's ``detail`` (string or object)."""

from __future__ import annotations

from typing import Any

from pydantic import ValidationError

from .models import ReviewNote


class AioticError(Exception):
    """Base class for all SDK errors."""

    def __init__(self, message: str, *, status: int | None = None, detail: Any = None, request_id: str | None = None, code: str | None = None):
        super().__init__(message)
        self.message = message
        self.status = status
        self.detail = detail
        self.request_id = request_id
        #: Which refusal this is, when the API names it: ``POST /erp/send`` answers with one, such as
        #: ``ORDER_ALREADY_SENT`` or ``UNIT_MISMATCH``. ``None`` elsewhere. An answer without a code can come from
        #: AIOTIC (a 401) or from a gateway, and does not tell whether the request was carried out. New codes can
        #: be added.
        self.code = code
        #: True when an earlier attempt of the same call ended without an answer that settles it (a dropped
        #: connection after sending, a 502, 503 or 504). The request may have been carried out by that attempt,
        #: whatever this error says about the last one.
        self.earlier_attempt_unanswered = False

    def __str__(self) -> str:  # pragma: no cover - trivial
        return f"{self.message}" + (f" (HTTP {self.status})" if self.status else "")


class AioticAuthError(AioticError):
    """401 — missing or invalid API key (or the key is not accepted on this endpoint)."""


class AioticNotFoundError(AioticError):
    """404 — order, customer, product or mapping does not exist."""


class AioticConflictError(AioticError):
    """409 — the order is not in a sendable status, is already being sent, a reprocess is already claimed, the
    tenant does not accept direct uploads, or a new customer carries the ``id`` of another customer.

    For ``erp.send()``, ``code`` tells these apart (``ORDER_ALREADY_SENT``, ``ORDER_BEING_SENT``,
    ``ORDER_NOT_SENDABLE``) and ``order_status`` holds the order's status when AIOTIC gave it.
    """

    def __init__(self, message: str, *, order_status: str | None = None, **kw: Any):
        super().__init__(message, **kw)
        self.order_status = order_status


class AioticValidationError(AioticError):
    """400 / 413 / 415 / 422 — the request was rejected (malformed id, unsupported file, not a purchase order, a
    record AIOTIC refuses, a bulk sync that is too large, …). For a refused record or bulk sync ``detail`` is the
    list of problems, each with the field (and for a bulk sync the row's position) in ``loc``.

    For ``/order/raw/upload`` the ``detail`` attribute is the structured rejection object
    (``error``, ``category``, ``subject``, …) when the e-mail was not a purchase order.
    """


class AioticErpRejectedError(AioticError):
    """422 on ``POST /erp/send`` — the order was refused and needs a person before it is sent again.

    Raised as this class when your ERP receive endpoint answered ``success: false``: ``erp_error`` then holds the
    ``error`` text it returned (also shown to operators). Two refusals have a class of their own, so catch them
    first: :class:`AioticErpHasOrderError` and :class:`AioticUnitMismatchError`.
    """

    def __init__(self, message: str, *, erp_error: str | None, **kw: Any):
        super().__init__(message, **kw)
        self.erp_error = erp_error


class AioticErpHasOrderError(AioticErpRejectedError):
    """422 on ``POST /erp/send`` with code ``ERP_HAS_ORDER`` — your endpoint answered ``success: false`` with status
    409: it already has this order from an earlier send. Do not send it again."""


class AioticUnitMismatchError(AioticErpRejectedError):
    """422 on ``POST /erp/send`` with code ``UNIT_MISMATCH`` — a line is in another unit than your ERP expects.

    AIOTIC refused the send itself and did not call your endpoint, so ``erp_error`` is ``None``. ``notes`` holds one
    :class:`~aiotic.models.ReviewNote` per line; correct the units in the AIOTIC app. Their positions count the lines
    of the order as it would be sent, which differ from ``result.items`` after an operator removed or added a line.
    """

    def __init__(self, message: str, *, notes: list[ReviewNote] | None = None, erp_error: str | None = None, **kw: Any):
        super().__init__(message, erp_error=erp_error, **kw)
        self.notes = notes or []


class AioticUnavailableError(AioticError):
    """503 — tenant not initialised, classification or ERP integration not configured, or the request was refused by
    a gateway in front of AIOTIC (for example the rate limit per client IP address). The status alone does not say
    which, and a gateway's answer carries no JSON ``detail``."""


class AioticServerError(AioticError):
    """5xx — server-side failure (also used when the ERP endpoint returned a non-JSON body)."""


class AioticTransportError(AioticError):
    """Network problem after all retries were exhausted."""


class AioticOutcomeUnknownError(AioticError):
    """The request was sent, no usable answer came back, and the SDK could not establish what happened.

    Raised by ``orders.upload()`` when the upload may or may not have been stored (``request_id`` holds the id to
    look up before you decide to upload again), and by the bulk syncs when an attempt ended without an answer and no
    later attempt settled it (AIOTIC finishes a bulk sync it has started, so the data set may already be replaced).
    """


class AioticSendUnconfirmedError(AioticOutcomeUnknownError, AioticServerError):
    """500 on ``POST /erp/send`` with code ``SEND_UNCONFIRMED`` — AIOTIC tried to call your endpoint and does not know
    whether the order arrived: it could not be reached, timed out, answered something that is not a verdict (also a
    ``success: false`` without an ``error`` text), or said so itself (504).

    The order's status rolled back, so it can be sent again. First look the ``request_id`` up in your ERP.
    """


class AioticIdentifierError(AioticError, ValueError):
    """A customer number, item number, file name or search text cannot be sent safely as one URL path segment
    (it is empty, a dot segment, or contains a control character, a backslash or, except in a product's item number
    and a customer's own item number, a slash). Raised before any request is made."""


def _notes(value: Any) -> list[ReviewNote]:
    """The notes in an error body. One that cannot be read is left out: it must not hide the error itself."""
    notes = []
    for entry in value if isinstance(value, list) else []:
        try:
            notes.append(ReviewNote.model_validate(entry))
        except ValidationError:
            continue
    return notes


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def error_for_status(status: int, detail: Any, *, path: str, request_id: str | None = None, body: dict[str, Any] | None = None) -> AioticError:
    """Map an HTTP status + body to the right exception. ``body`` is the whole JSON object of the answer, for the
    fields that stand next to ``detail``."""
    body = body or {}
    code = _text(body.get("code"))
    text = detail if isinstance(detail, str) else (detail.get("message") if isinstance(detail, dict) else None)
    msg = f"{path}: {text or detail or 'request failed'}"
    kw = {"status": status, "detail": detail, "request_id": request_id, "code": code}
    if status == 401:
        return AioticAuthError(msg, **kw)
    if status == 404:
        return AioticNotFoundError(msg, **kw)
    if status == 409:
        return AioticConflictError(msg, order_status=_text(body.get("status")), **kw)
    if status == 422 and path.startswith("/erp/send"):
        if code == "UNIT_MISMATCH":
            return AioticUnitMismatchError(msg, notes=_notes(body.get("notes")), **kw)
        erp_error = _text(body.get("erp_error")) or (text.removeprefix("ERP error: ") if isinstance(text, str) else None)
        if code == "ERP_HAS_ORDER":
            return AioticErpHasOrderError(msg, erp_error=erp_error, **kw)
        return AioticErpRejectedError(msg, erp_error=erp_error, **kw)
    if status in (400, 413, 415, 422):
        return AioticValidationError(msg, **kw)
    if status == 503:
        return AioticUnavailableError(msg, **kw)
    if code == "SEND_UNCONFIRMED":
        return AioticSendUnconfirmedError(msg, **kw)
    return AioticServerError(msg, **kw)
