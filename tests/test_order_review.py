"""Review notes, send refusals by code, the unit of a product, and the deprecated processing webhook."""

from __future__ import annotations

import asyncio
import uuid
import warnings

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from aiotic import (
    AioticClient,
    AioticConflictError,
    AioticError,
    AioticErpHasOrderError,
    AioticErpRejectedError,
    AioticNotFoundError,
    AioticOutcomeUnknownError,
    AioticSendUnconfirmedError,
    AioticServerError,
    AioticUnavailableError,
    AioticUnitMismatchError,
    AioticValidationError,
    AsyncAioticClient,
    Settings,
)
from aiotic.erp import ErpCreateResult, ErpHasOrder, ErpRejected, ErpTemporaryRefusal
from aiotic.erp.functional_api import FunctionalApiAdapter
from aiotic.mock import create_mock_app
from aiotic.models import OrderStatus, ProductBulkRow
from aiotic.receive import ErpReceiver, InMemoryStore
from aiotic.service import build_app
from aiotic.sync import ChangeEvent
from aiotic.webhooks import ProcessingWebhookReceiver, create_webhook_routers, parse_change_events

ORDER = {"request_id": str(uuid.uuid4()), "status": "ATTENTION", "timestamp": "2026-03-02T09:30:00Z"}


def _client(handler) -> AioticClient:
    c = AioticClient(base_url="https://acme.example", api_key="k", max_retries=2, rate_limit=0)
    c._http = httpx.Client(base_url="https://acme.example", transport=httpx.MockTransport(handler))
    return c


def _refusal(status: int, body: object) -> AioticError:
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(status, json=body) if not isinstance(body, str) else httpx.Response(status, text=body)

    with pytest.raises(AioticError) as caught:
        _client(handler).erp.send(uuid.uuid4())
    assert len(calls) == 1  # a refused or unconfirmed send is never repeated by the SDK
    return caught.value


# ---- send refusals ------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "code", "kind"),
    [
        (400, "INVALID_REQUEST_ID", AioticValidationError),
        (404, "ORDER_NOT_FOUND", AioticNotFoundError),
        (409, "ORDER_ALREADY_SENT", AioticConflictError),
        (409, "ORDER_BEING_SENT", AioticConflictError),
        (409, "ORDER_NOT_SENDABLE", AioticConflictError),
        (422, "ERP_REFUSED", AioticErpRejectedError),
        (422, "ERP_HAS_ORDER", AioticErpHasOrderError),
        (422, "UNIT_MISMATCH", AioticUnitMismatchError),
        (422, "SOMETHING_NEW", AioticErpRejectedError),
        (500, "SEND_FAILED", AioticServerError),
        (500, "SEND_UNCONFIRMED", AioticSendUnconfirmedError),
        (503, "ERP_NOT_CONFIGURED", AioticUnavailableError),
    ],
)
def test_every_refusal_of_a_send_has_its_code(status: int, code: str, kind: type[AioticError]) -> None:
    error = _refusal(status, {"detail": "No.", "code": code})
    assert type(error) is kind and error.code == code and error.status == status and error.detail == "No."


def test_a_refusal_carries_the_fields_that_go_with_its_code() -> None:
    assert _refusal(409, {"detail": "Sent.", "code": "ORDER_ALREADY_SENT", "status": "SENT"}).order_status == "SENT"
    assert _refusal(409, {"detail": "Busy.", "code": "ORDER_BEING_SENT"}).order_status is None
    refused = _refusal(422, {"detail": "ERP error: Customer is blocked", "code": "ERP_REFUSED", "erp_error": "Customer is blocked"})
    assert refused.erp_error == "Customer is blocked"
    note = {"id": str(uuid.uuid4()), "code": "unit_mismatch", "params": {"line": 2}, "message": "Line 2", "fields": ["items[1].unit"], "source": {"kind": "catalog", "name": None}}
    units = _refusal(422, {"detail": "Line 2", "code": "UNIT_MISMATCH", "notes": [note, "not a note"]})
    assert units.erp_error is None and [n.line for n in units.notes] == [1]


def test_answers_without_a_code_map_as_before() -> None:
    refused = _refusal(422, {"detail": "ERP error: Customer is blocked"})
    assert type(refused) is AioticErpRejectedError and refused.erp_error == "Customer is blocked" and refused.code is None
    assert type(_refusal(500, {"detail": "ERP server error"})) is AioticServerError
    gateway = _refusal(503, "<html>busy</html>")
    assert type(gateway) is AioticUnavailableError and gateway.code is None
    assert _refusal(500, {"detail": "x", "code": 12}).code is None  # a code is text


def test_code_that_caught_the_earlier_classes_still_catches() -> None:
    assert issubclass(AioticUnitMismatchError, AioticErpRejectedError) and issubclass(AioticErpHasOrderError, AioticErpRejectedError)
    assert issubclass(AioticSendUnconfirmedError, AioticServerError) and issubclass(AioticSendUnconfirmedError, AioticOutcomeUnknownError)


# ---- the mock behaves as documented, against a real receiver ------------------------------------------------------


class _Erp:
    """An ERP whose connection breaks after it booked the order."""

    def __init__(self) -> None:
        self.booked: dict[str, str] = {}
        self.lose_answer = True

    def find_order_by_request_id(self, request_id: str) -> ErpCreateResult | None:
        number = self.booked.get(request_id)
        return ErpCreateResult(number, created=False) if number else None

    def create_sales_order(self, request_id: str, order: object) -> ErpCreateResult:
        self.booked[request_id] = f"SO-{len(self.booked) + 1}"
        if self.lose_answer:
            raise TimeoutError("no answer")
        return ErpCreateResult(self.booked[request_id], created=True)


def _order(client: AioticClient, name: str) -> OrderStatus:
    up = client.orders.upload([(name, b"x")])
    return client.orders.wait(up.request_id, timeout=10, initial_interval=0.05)


def test_an_unconfirmed_send_is_told_apart_and_the_repeat_books_nothing_new(client: AioticClient, http: httpx.Client) -> None:
    from test_receive_and_pipeline import _run_receive_service

    erp = _Erp()
    url, server = _run_receive_service(ErpReceiver(erp, api_key="erp-secret"))
    try:
        http.post("/_mock/config", json={"erp_url": f"{url}/aiotic/orders", "erp_key": "erp-secret"})
        order = _order(client, "PO-8101.pdf")
        with pytest.raises(AioticSendUnconfirmedError) as caught:
            client.erp.send(order.request_id)
        assert caught.value.code == "SEND_UNCONFIRMED" and client.orders.get(order.request_id).status.is_sendable
        assert client.erp.send(order.request_id).erp_order_number == "SO-1" and len(erp.booked) == 1
        with pytest.raises(AioticConflictError) as again:
            client.erp.send(order.request_id)
        assert again.value.code == "ORDER_ALREADY_SENT" and again.value.order_status == "SENT"
    finally:
        http.post("/_mock/config", json={"erp_url": None})
        server.should_exit = True


def test_a_lookup_that_fails_is_answered_as_unknown() -> None:
    class Down:
        def find_order_by_request_id(self, request_id: str) -> None:
            raise ConnectionError("down")

        def create_sales_order(self, request_id: str, order: object) -> ErpCreateResult:
            raise AssertionError("nothing may be created when the lookup failed")

    body = {"request_id": str(uuid.uuid4()), "purchase_order": {"order_number": "PO-1", "items": []}}
    outcome = ErpReceiver(Down(), api_key="k").handle(body, api_key_header="k")
    assert outcome.http_status == 504 and outcome.response.success is False


class _Lookup:
    """An ERP of which only the lookup is asked."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def find_order_by_request_id(self, request_id: str) -> None:
        raise self.error

    def create_sales_order(self, request_id: str, order: object) -> ErpCreateResult:
        raise AssertionError("nothing may be created when the lookup did not say that the order is new")


BODY = {"request_id": str(uuid.uuid4()), "purchase_order": {"order_number": "PO-1", "items": []}}


def test_a_lookup_that_knows_the_order_but_not_its_number_is_answered_as_a_duplicate() -> None:
    refused = []
    outcome = ErpReceiver(_Lookup(ErpHasOrder("Already booked")), api_key="k", on_rejected=lambda *a: refused.append(a)).handle(BODY, api_key_header="k")
    assert outcome.http_status == 409 and len(refused) == 1
    assert outcome.response.model_dump(exclude_none=True) == {"success": False, "error": "Already booked"}


@pytest.mark.parametrize("error", [ErpHasOrder(), ErpHasOrder("  "), ErpRejected(""), ErpTemporaryRefusal()])
def test_a_refusal_always_has_a_text(error: ErpRejected) -> None:
    class Erp(_Erp):
        def create_sales_order(self, request_id: str, order: object) -> ErpCreateResult:
            raise error

    outcome = ErpReceiver(Erp(), api_key="k").handle(BODY, api_key_header="k")
    assert outcome.response.success is False and outcome.response.error.strip()


class _FunctionalErp:
    """A receiver in front of the template adapter. The lookups answer in turn, every create gives ``created``."""

    def __init__(self, created: httpx.Response, *lookups: httpx.Response) -> None:
        self.created, self.lookups, self.posts = created, list(lookups), 0
        http = httpx.Client(base_url="https://erp.example", transport=httpx.MockTransport(self.answer))
        self.accepted: list[str] = []
        self.receiver = ErpReceiver(FunctionalApiAdapter("https://erp.example", "t", client=http), api_key="k", on_accepted=lambda req, result, verdict: self.accepted.append(result.order_number))

    def answer(self, request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return self.lookups.pop(0)
        self.posts += 1
        return self.created

    def deliver(self) -> tuple[int, dict]:
        delivery = _sample_delivery()
        outcome = self.receiver.handle(delivery, api_key_header="k")
        answer = outcome.response.model_dump(exclude_none=True)
        assert answer["success"] or answer["error"].strip()
        if not answer["success"]:
            assert self.receiver.store.get(delivery["request_id"]) is None and self.accepted == []
        return outcome.http_status, answer


def _found(*rows: object) -> httpx.Response:
    return httpx.Response(200, json={"value": list(rows)})


DUPLICATE = {"error": {"code": "DUPLICATE_EXTERNAL_REFERENCE", "message": "This reference is in use"}}
CREDIT = {"error": {"code": "CREDIT_LIMIT", "message": "Credit limit exceeded"}}
NO_NUMBER = [{"number": None}, {"number": ""}, {"number": "  "}, {}, {"number": False}]


@pytest.mark.parametrize(
    ("conflict", "status", "error"),
    [
        (DUPLICATE, 409, "This reference is in use"),
        ({"error": {"message": "Duplicate external reference."}}, 409, "Duplicate external reference."),  # an ERP without codes
        (CREDIT, 200, "Credit limit exceeded"),
        ({"error": {"message": "Credit limit exceeded"}}, 200, "Credit limit exceeded"),
        ({**CREDIT, "externalReference": "7f0c2b6e-1c2a-4f0e-9d4c-2c1a0b7e5a11"}, 200, "Credit limit exceeded"),  # only repeats it
        ({"error": {"code": "DUPLICATE_LINE", "message": "Duplicate line item"}}, 200, "Duplicate line item"),
        ({"error": {"code": "SOMETHING_ELSE", "message": "Duplicate external reference"}}, 504, None),  # the code decides
        ({"error": {"message": "Duplicate line item"}}, 504, None),
        ({"error": {"message": "Conflict"}}, 504, None),
        ({"error": "Conflict"}, 504, None),
        (["Conflict"], 504, None),
    ],
)
def test_a_conflict_is_booked_refused_or_unknown(conflict: object, status: int, error: str | None) -> None:
    erp = _FunctionalErp(httpx.Response(409, json=conflict), _found(), _found())
    http_status, answer = erp.deliver()
    assert http_status == status and answer["success"] is False and "retryable" not in answer
    assert error is None or answer["error"] == error


@pytest.mark.parametrize("second", [httpx.Response(500), httpx.Response(200, text="<html>busy</html>"), httpx.Response(200, json={}), httpx.Response(200, json={"value": None})])
def test_a_known_duplicate_survives_a_lookup_that_fails(second: httpx.Response) -> None:
    assert _FunctionalErp(httpx.Response(409, json=DUPLICATE), _found(), second).deliver()[0] == 409
    assert _FunctionalErp(httpx.Response(409, json=CREDIT), _found(), second).deliver()[0] == 504  # nobody could look


@pytest.mark.parametrize("conflict", [DUPLICATE, CREDIT, {"error": {"message": "Conflict"}}])
def test_an_order_that_is_found_completes_the_send(conflict: dict) -> None:
    erp = _FunctionalErp(httpx.Response(409, json=conflict), _found(), _found({"number": "SO-7"}))
    assert erp.deliver() == (200, {"success": True, "order_number": "SO-7"})
    first = _FunctionalErp(httpx.Response(500), _found({"number": 981}))
    assert first.deliver() == (200, {"success": True, "order_number": "981"}) and first.posts == 0


@pytest.mark.parametrize("row", NO_NUMBER)
def test_a_match_without_a_number_is_never_a_success_and_never_created_again(row: dict) -> None:
    first = _FunctionalErp(httpx.Response(201, json={"number": "SO-8"}), _found(row))
    status, answer = first.deliver()
    assert status == 409 and "retryable" not in answer and first.posts == 0
    second = _FunctionalErp(httpx.Response(409, json=DUPLICATE), _found(), _found(row))
    assert second.deliver()[0] == 409 and second.posts == 1


@pytest.mark.parametrize("body", NO_NUMBER)
def test_an_accepted_create_without_a_number_is_looked_up(body: dict) -> None:
    created = httpx.Response(201, json=body)
    assert _FunctionalErp(created, _found(), _found({"number": "SO-7"})).deliver() == (200, {"success": True, "order_number": "SO-7"})
    assert _FunctionalErp(created, _found(), _found(body)).deliver()[0] == 409  # there, still without a number
    assert _FunctionalErp(created, _found(), _found()).deliver()[0] == 504
    assert _FunctionalErp(created, _found(), httpx.Response(500)).deliver()[0] == 504


@pytest.mark.parametrize("number", [None, "", "  "])
def test_the_receiver_guards_every_adapter_against_an_empty_number(number: str | None) -> None:
    class Erp:
        def __init__(self, existing: bool) -> None:
            self.existing, self.created = existing, 0

        def find_order_by_request_id(self, request_id: str) -> ErpCreateResult | None:
            return ErpCreateResult(number, created=False) if self.existing else None

        def create_sales_order(self, request_id: str, order: object) -> ErpCreateResult:
            self.created += 1
            return ErpCreateResult(number)

    for existing in (True, False):
        erp = Erp(existing)
        receiver = ErpReceiver(erp, api_key="k")
        outcome = receiver.handle(BODY, api_key_header="k")
        assert outcome.http_status == 409 and outcome.response.success is False and outcome.response.error
        assert erp.created == (0 if existing else 1) and receiver.store.get(BODY["request_id"]) is None


def _sample_delivery() -> dict:
    from test_receive_and_pipeline import SAMPLE

    return {"request_id": str(uuid.uuid4()), "purchase_order": SAMPLE}


class _Endpoint:
    """A receive endpoint that gives one fixed answer and keeps what it got."""

    def __init__(self, status: int, body: object) -> None:
        self.app, self.got = FastAPI(), []

        @self.app.post("/orders")
        async def orders(request: Request) -> JSONResponse:
            self.got.append(await request.json())
            return JSONResponse(body, status_code=status)


@pytest.fixture
def endpoint(http: httpx.Client):
    from test_receive_and_pipeline import run_app

    servers = []

    def start(status: int, body: object) -> _Endpoint:
        point = _Endpoint(status, body)
        url, server = run_app(point.app)
        servers.append(server)
        http.post("/_mock/config", json={"erp_url": f"{url}/orders", "erp_key": "k", "erp_retries": 0})
        return point

    yield start
    http.post("/_mock/config", json={"erp_url": None, "erp_retries": 2})
    for server in servers:
        server.should_exit = True


@pytest.mark.parametrize("status", [200, 409, 504])
@pytest.mark.parametrize("body", [{"success": False}, {"success": False, "error": ""}, {"success": False, "error": "Customer is blocked"}])
def test_a_refusal_without_a_text_is_unconfirmed_in_the_mock_too(client: AioticClient, endpoint, status: int, body: dict) -> None:
    endpoint(status, body)
    with pytest.raises(AioticError) as caught:
        client.erp.send(_order(client, "PO-8103.pdf").request_id)
    expected = {200: "ERP_REFUSED", 409: "ERP_HAS_ORDER", 504: "SEND_UNCONFIRMED"}[status] if body.get("error") else "SEND_UNCONFIRMED"
    assert caught.value.code == expected and caught.value.status == (500 if expected == "SEND_UNCONFIRMED" else 422)


def test_a_line_reaches_the_endpoint_in_the_spelling_of_the_product(client: AioticClient, http: httpx.Client, endpoint) -> None:
    point = endpoint(200, {"success": True, "order_number": "SO-1"})
    http.post("/_mock/config", json={"unit_check": True})
    before = client.products.get("PROD-001", "nl")
    try:
        client.products.upsert("PROD-001", "nl", {"description": before.description, "unit": " st "})
        order = _order(client, "PO-8104.pdf")
        assert order.status == "PROCESSED"
        client.erp.send(order.request_id)
        assert [i["unit"] for i in point.got[0]["purchase_order"]["items"]] == ["st", "ROL"]  # the second product has no unit
        assert [i.unit for i in client.orders.get(order.request_id).result.items] == ["ST", "ROL"]
    finally:
        client.products.upsert("PROD-001", "nl", {"description": before.description})
        http.post("/_mock/config", json={"unit_check": False})


def test_the_unit_check_of_the_mock(client: AioticClient, http: httpx.Client) -> None:
    http.post("/_mock/config", json={"unit_check": True, "erp_url": "http://127.0.0.1:1/never-called"})
    before = client.products.get("PROD-001", "nl")
    try:
        client.products.upsert("PROD-001", "nl", {"description": before.description, "unit": "BOX"})
        assert client.products.get("PROD-001", "nl").unit == "BOX"
        order = _order(client, "PO-8102.pdf")
        assert order.status == "ATTENTION" and [n.code for n in order.review_notes] == ["unit_mismatch"]
        assert order.unresolved_items == []  # the article is known; only its unit is in question
        with pytest.raises(AioticUnitMismatchError) as caught:
            client.erp.send(order.request_id)
        assert caught.value.notes[0].line == 0 and caught.value.notes[0].params["expected"] == "BOX"
        client.products.upsert("PROD-001", "nl", {"description": before.description})
        assert client.products.get("PROD-001", "nl").unit is None  # a write without it clears it
    finally:
        client.products.upsert("PROD-001", "nl", {"description": before.description})
        http.post("/_mock/config", json={"unit_check": False, "erp_url": None})


def test_an_order_without_a_number_gets_its_request_id(client: AioticClient) -> None:
    order = _order(client, "scan.pdf")
    assert order.status == "PROCESSED" and order.result.order_number == str(order.request_id)
    assert [n.code for n in order.explanations] == ["order_number_from_request"] and order.review_notes is None


# ---- models -------------------------------------------------------------------------------------------------------


def test_orders_without_notes_and_notes_of_a_newer_version_are_read() -> None:
    old = OrderStatus.model_validate(ORDER)
    assert old.review_notes is None and old.explanations is None and old.unresolved_items == []
    newer = OrderStatus.model_validate({**ORDER, "review_notes": [{"code": "new_reason", "source": {"kind": "new_kind"}, "later": 1}]})
    assert newer.review_notes[0].source.kind == "new_kind" and newer.review_notes[0].line is None


def test_the_line_of_a_note() -> None:
    def line(*fields: str) -> int | None:
        return OrderStatus.model_validate({**ORDER, "review_notes": [{"code": "c", "fields": list(fields)}]}).review_notes[0].line

    assert line("items[4]") == 4 and line("items[0].unit", "items[0].quantity") == 0
    assert line("items[0].quantity", "items[1].quantity") is None and line("items") is None and line("customer") is None and line() is None


@pytest.mark.parametrize("fields", [{}, {"fields": []}])
def test_notes_stored_before_they_had_fields_still_name_their_line(fields: dict) -> None:
    note = {"code": "article_unknown", "params": {"line": 2, "article_number": "PROD-999"}, "message": "Line 2: article PROD-999 is not in the catalog.", **fields}
    result = {"order_number": "PO-1", "supplier": {"company": "Acme", "address": {"street": "s", "postal_code": "p", "city": "c"}}, "items": [{"article_number": "PROD-001"}, {"article_number": "PROD-999"}]}
    order = OrderStatus.model_validate({**ORDER, "result": result, "review_notes": [note]})
    assert order.review_notes[0].line == 1 and [i.article_number for i in order.unresolved_items] == ["PROD-999"]


def test_the_params_name_the_line_only_when_there_are_no_paths() -> None:
    def line(params: dict, *fields: str) -> int | None:
        return OrderStatus.model_validate({**ORDER, "review_notes": [{"code": "c", "params": params, "fields": list(fields)}]}).review_notes[0].line

    assert line({"line": 3}, "items[0].unit") == 0 and line({"line": 3}, "customer") is None
    assert line({"line": 3}, "items[0].unit", "items[1].unit") is None
    assert [line({"line": value}) for value in (0, -1, "2", True, None, 1.5)] == [None] * 6


# ---- the unit of a product ----------------------------------------------------------------------------------------


def test_the_unit_travels_with_every_way_to_sync_a_product() -> None:
    event = ChangeEvent.product_upsert("PROD-001", "nl", description="LED Driver", unit="ST")
    assert event.data == {"description": "LED Driver", "unit": "ST"}
    (parsed,) = parse_change_events({"events": [{"kind": "product", "item_number": "PROD-001", "language_code": "nl", "description": "LED Driver", "unit": "ST"}]})
    assert parsed.fingerprint == event.fingerprint
    without = ChangeEvent.product_upsert("PROD-001", "nl", description="LED Driver")
    assert without.data == {"description": "LED Driver"}  # fingerprints of records without a unit stay as they were
    assert ProductBulkRow(item_number="PROD-001", language_code="nl", description="LED Driver", unit="ST").unit == "ST"


def test_the_unit_column_of_a_file_is_sent(tmp_path) -> None:
    from aiotic.cli import _bulk_rows, _load

    example = tmp_path / "example.csv"
    example.write_text("item_number,language_code,description,remark,unit\nPROD-001,nl,LED Driver 48V 100W,,ST\nCBL-3015,nl,Kabel 3x1.5 mm² (100 m),,ROL\n", encoding="utf-8")
    assert [e.data.get("unit") for e in _load("products", example)] == ["ST", "ROL"]
    assert [r.get("unit") for r in _bulk_rows("products", example)] == ["ST", "ROL"]
    source = tmp_path / "products.csv"
    source.write_text("item_number,language_code,description,unit\nPROD-001,nl,LED Driver,ST\nPROD-002,nl,LED Panel,\n")
    assert [e.data.get("unit") for e in _load("products", source)] == ["ST", None]
    assert [r.get("unit") for r in _bulk_rows("products", source)] == ["ST", None]


# ---- the processing webhook ---------------------------------------------------------------------------------------


def test_the_processing_webhook_is_deprecated_but_still_mounts() -> None:
    with pytest.warns(DeprecationWarning, match="OrderWatcher"):
        receiver = ProcessingWebhookReceiver("k", lambda req: None)
    assert [r.path for r in create_webhook_routers(processing=receiver).routes] == ["/aiotic/processing"]
    with pytest.warns(DeprecationWarning):
        create_mock_app(webhook_url="http://127.0.0.1:1/x")
    with pytest.warns(DeprecationWarning):
        build_app(settings=Settings(erp_receive_key="k", webhook_key="w"), erp=_Erp(), store=InMemoryStore())


def test_a_service_without_the_webhook_key_warns_about_nothing() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        app = build_app(settings=Settings(erp_receive_key="k"), erp=_Erp(), store=InMemoryStore())
    assert TestClient(app).post("/aiotic/processing", json={}).status_code == 404


def test_the_async_client_raises_the_same_errors(mock_url: str) -> None:
    async def run() -> None:
        async with AsyncAioticClient(base_url=mock_url, api_key="mock-integration-key", rate_limit=0) as c:
            with pytest.raises(AioticUnavailableError) as caught:
                await c.erp.send(uuid.uuid4())
            assert caught.value.code == "ERP_NOT_CONFIGURED"

    asyncio.run(run())
