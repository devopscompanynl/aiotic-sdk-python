# Changelog

All notable changes to the AIOTIC Python SDK (`aiotic-sdk`). The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow [Semantic Versioning](https://semver.org/).
Dates are release dates. The full documentation is at <https://developers.aiotic.ai>.

## Unreleased

## 0.3.0 — 2026-12-17

### Added

- **Review notes.** `OrderStatus.review_notes` says why an order needs a person and `OrderStatus.explanations` how AIOTIC
  worked out a value: lists of `ReviewNote` (`code`, `message`, `params`, `fields`, `source`, `id`), or `None`.
  `ReviewNote.line` is the index in `result.items` of the line a note is about, also for a note that was stored before
  notes had `fields`. The notes of a refused send count the lines of the order as it would be sent.
- **`OrderStatus.unresolved_items`**: the lines whose article is not one of yours. `PurchaseOrder.unresolved_items` only
  finds lines without an article number, and a line whose code is unknown keeps the code.
- **Codes of a refused send.** Every error has `.code` (`None` when the answer had none), and `erp.send()` tells apart
  what you handle differently: `AioticSendUnconfirmedError` (the order may be in your ERP: look it up before you send
  again), `AioticErpHasOrderError` (it is there already) and `AioticUnitMismatchError` (`.notes` has one note per line).
  They are subclasses of what was raised before (`AioticServerError` for the first, `AioticErpRejectedError` for the
  others), so existing handlers keep working. `AioticConflictError.order_status` is the order's status.
- **The unit of a product**: `unit` on `ProductUpsert`, `ProductBulkRow` and `Product`, in `ChangeEvent.product_upsert`,
  in `POST /erp/events` and as a column of the CLI's product files.
- `ErpHasOrder`, for an adapter whose ERP has the order but cannot give its number, also from
  `find_order_by_request_id`; the receiver answers status 409. `usable_order_number` turns the number an ERP gave into
  text, or into `None` when there is none.
- `OrderItem.line_id`. `aiotic.API_VERSION`.
- Mock tenant: review notes, explanations, `line_id`, the codes of `/erp/send`, the statuses 409 and 504 of a receive
  endpoint, and `unit_check`.

### Changed

- **`ErpReceiver` answers status 504 instead of 500 when an adapter raises an unexpected exception**, and also when
  `find_order_by_request_id` fails. AIOTIC reads a 500 with `success: false` as a refusal, so an operator could be told that
  nothing was booked while the ERP had the order. With a 504 the operator is told to check the ERP first. The default text
  (`generic_error`) says so too. Raise `ErpRejected` for a refusal, as before.
- `FunctionalApiAdapter` tells the ERP's 409s apart by their error code when the order cannot be looked up: a duplicate
  reference (`DUPLICATE_REFERENCE_CODES`) is answered with 409, a business reason (`REFUSAL_CODES`) as a refusal, and any
  other conflict with 504. Put your ERP's codes in these sets. Before, every such 409 was a refusal, which told the
  operator that nothing was booked.
- `ErpReceiver` always gives a refusal an `error` text. AIOTIC reads a `success: false` without one as an unknown outcome,
  and the mock now does too.
- `ChangeEvent.product_upsert` and the product commands of the CLI no longer drop `unit`. A product written without it
  loses the unit AIOTIC held. Records without a unit keep their fingerprint, so an upgrade sends nothing again.
- Mock tenant: the unknown line of an `attention` order holds the code `PROD-999` instead of no article number, as a real
  tenant does. An order also lands in `ATTENTION` when the mock's products lack one of its articles, and an order without a
  number in its file name gets its `request_id` as `order_number`.

### Fixed

- **An order for which the ERP gave no number is no longer reported as sent.** `FunctionalApiAdapter` turned a missing
  number (`null`) into the text `"None"`, so the order became `SENT` with that reference, and an empty number on the
  lookup led to a second create. The adapter now asks for the number again, and the receiver checks the number of every
  adapter: without one it answers status 409, remembers nothing and does not create the order again.

### Deprecated

- `ProcessingWebhookReceiver`, `ProcessingWebhookRequest`, `AIOTIC_WEBHOOK_KEY` and the `webhook_url` / `webhook_key` of
  the mock: AIOTIC does not call the processing webhook. Use `OrderWatcher`. `aiotic init` no longer writes the variable,
  and the mock no longer calls the webhook.

## 0.2.0 — 2026-11-18

### Added

- **Bulk sync.** `customers.bulk_sync(rows)`, `products.bulk_sync(rows)` and `customer_products.bulk_sync(rows)` send
  a data set's complete content in one gzip-compressed call (`POST /customer/bulk`, `/product/bulk`,
  `/customer-product/bulk`), on both clients. AIOTIC stores the rows and removes every record the call does not
  contain; the result carries `inserted`, `updated`, `unchanged`, `deleted` and, per data set, `mappings_deleted` or
  `skipped_total` with the skipped rows. The timeout is `Settings.bulk_timeout` (`AIOTIC_BULK_TIMEOUT`, 120 s). When
  an attempt ends without an answer the same body is sent again and `result.attempts` says so; when an attempt went
  unanswered and no later attempt brought a result, `AioticOutcomeUnknownError` is raised, also when that later
  attempt could not connect or was refused.
- **A safeguard for bulk sync.** `SyncEngine.bulk_sync(customers=…, products=…, mappings=…)` compares each data set
  with what AIOTIC holds before anything is sent, and raises `BulkSyncRefused` when more than 10 % of the held
  records would be removed (`max_delete_fraction`) or when a mapping points at a customer or product that AIOTIC
  will not hold. A mapping that AIOTIC would remove because its row is skipped counts as removed, so approving
  skipped rows never approves a large removal. Nothing is sent unless every data set passes.
  `approve_deletions=True` and `approve_skipped=True` are the explicit overrides; `dry_run=True` on the engine
  only reports. The checks are the SDK's: the API itself only refuses an empty data set. CLI: `aiotic sync bulk --customers … --products … --mappings …`, exit code 2 when
  refused. A bulk file is sent as it is: products and mappings need the `language_code` column (no default), a
  record whose key value is blank or not text stops the run, and `created_at` is passed on.
- **`source_updated_at`** on customers, products and mappings: when your ERP last changed the record. It needs a zone
  or offset and is returned in UTC. The list methods take `sort="-source_updated_at"`, and
  `latest_source_update()` returns the newest moment AIOTIC holds. `ChangeEvent.product_upsert` and
  `mapping_upsert` accept it; `customer_upsert` takes it as a field.
- **`CursorChangeSource`**: an incremental sync that continues from the newest `source_updated_at` in AIOTIC instead
  of a locally stored watermark. It sends changes oldest first, stops at the first one that fails and restarts at or
  before the cursor, so a failed change is never skipped. `SyncEngine.apply_in_order()` is the building block.
- **An order's files and e-mail**: `orders.files(request_id)` lists them with what each one is (`OrderFile.source`),
  `orders.email(request_id, "raw_email" | "email_body")` downloads the e-mail an order came from.
- **Temporary refusals from your receive endpoint**: `ErpReceiveResponse.rejected(error, retryable=True)` and the
  adapter exception `ErpTemporaryRefusal` answer `"retryable": true`, which makes AIOTIC send the same order again.
  Use them only when a repeat cannot create the order twice.

### Changed

- **`orders.upload()` no longer repeats an upload whose outcome is unknown.** AIOTIC processes an upload again when
  it arrives a second time under the same `request_id`, and puts that order back into `QUEUED` whatever its status
  was, so the id is not an idempotency key. After a lost response, a 502, 503 or 504 the client now looks the
  `request_id` up for `confirm_timeout` seconds (30 by default): it returns normally when the order appears and
  raises `AioticOutcomeUnknownError` with the `request_id` otherwise. `resend_if_missing=True` uploads once more at
  that point. An upload that provably did not arrive is still sent again.
- **A customer needs a name.** `CustomerUpsert.name` is required and may not be blank, as the API now requires;
  `ChangeEvent.customer_upsert` and `aiotic sync customers` refuse a record without one before any request.
  `Customer` (what the API returns) keeps an optional name for records stored earlier.
- **A blank or malformed key in a sync file is an error.** `aiotic sync customers | products | mappings | reconcile`
  stop on a record whose customer number, item number or customer item number is blank, instead of sending it
  under the text `None`, and on one that is a list, an object, true/false or a decimal number in a JSON file. A
  whole number is still read as text.
- **A slash is allowed in item numbers.** A product's item number and a customer's own item number may contain `/`
  and travel as `%2F`; a value that starts or ends with a slash or holds two in a row is still refused. Customer
  numbers, language codes and file names remain one path segment.
- `PurchaseOrder.order_date` may be `None`. AIOTIC fills in the date the e-mail was received when the document shows
  no order date, so this is rare, but the API allows it.
- `Customer` and `CustomerProduct` no longer inherit from their `…Upsert` models; the fields are the same.
- HTTP 413 raises `AioticValidationError`.
- The mock tenant follows the API in all of the above: bulk sync, sorting, `source_updated_at`, the refusals (422 for
  a customer without a name, 409 for a taken `id`, 404 naming the missing customer or product), deleting a customer
  or product removes its mappings, an upload under an existing `request_id` is processed again, and `/erp/send`
  accepts an answer without a boolean `success` only with a 2xx status and repeats a refusal marked retryable.
  `direct_upload=False` makes both upload endpoints answer 409.
- The author contact in the package metadata is `dev@aiotic.ai`.

## 0.1.2 — 2026-10-04

### Fixed

- The README's changelog and license links also work when viewed on PyPI.

## 0.1.1 — 2026-10-04

First release on PyPI: `pip install "aiotic-sdk[all]"`. Verified against AIOTIC API 1.0.0.

### Fixed

- `AioticClient` and `AsyncAioticClient` work on a private copy of the `Settings` they are given. Two clients that
  share one `Settings` object, or a caller that keeps changing it, no longer affect each other's base URL or keys.
- Identifiers in URLs (customer numbers, item numbers, language codes, customer item numbers, file names, search
  text) are percent-encoded as one path segment, so `C#1` addresses `C#1` and not `C`. Values that cannot travel as
  one segment (empty, `.`, `..`, a slash, a backslash, control characters) raise the new `AioticIdentifierError`
  before any request is made.
- `orders.upload()` sends a `request_id` on every call, generating one when you do not pass it, so a request that is
  repeated after a lost response creates no second order. File objects are read once, so a repeated request carries
  the complete body. Requests the API does not declare idempotent (`upload_raw_email`, `orders.retry`,
  `rejected.reprocess`, `erp.send`, `mailbox.fetch_all`) are repeated only when the request provably was not
  processed: connection failures before sending and HTTP 408, 425, 429. A 502, 503 or 504 on those requests is
  surfaced, because an intermediary can answer it after the backend accepted the request. GET, PUT, DELETE and
  `orders.upload` keep the full retry policy.
- `build_app()` refuses to start without `AIOTIC_ERP_RECEIVE_KEY`; the placeholder key is gone. `POST /erp/events`
  exists only when a sync engine is configured and always requires a key: `AIOTIC_ERP_EVENTS_KEY`, falling back to
  the receive key. `create_webhook_routers()` raises when `on_change_events` is passed without `erp_events_key`.
- One `ErpReceiver` instance handles deliveries with the same `request_id` one at a time, so concurrent
  duplicates to that receiver book one order. The `ErpPort` contract now says what the ERP must provide for every
  other case: `create_sales_order` must be safe to call twice with the same `request_id` (a unique external
  reference). `FunctionalApiAdapter` treats HTTP 409 as "already booked" and returns the existing order;
  `DataApiAdapter` resolves a unique-constraint conflict the same way.
- `aiotic sync …` validates its input before anything is sent: comma- and semicolon-separated CSV files (with or
  without a byte order mark) are read correctly — a one-row comma file used to parse as empty — required columns are
  checked per kind, a header with duplicate names (after trimming, ignoring case), a row whose width differs from
  the header or malformed quoting (an unterminated quoted field, characters after a closing quote) is refused, and
  malformed JSON, an unexpected JSON shape or a record with a duplicate key is a usage error instead of an empty or
  reshaped data set. Correctly quoted multi-line values, delimiters and quotes inside quotes work as before.
- `SyncEngine.reconcile()` refuses to delete when a data set is empty while records of that kind were sent earlier;
  the report carries one failure that says so. `allow_empty=True` (CLI: `--allow-empty`) is the explicit opt-in.
- `SyncEngine.apply_many()` applies the events of one record in the order given and never concurrently, and keeps
  the dependencies between records: a mapping after the customer and product events before it, a customer or
  product delete after the mapping events before it; independent events run in parallel, parents first for upserts
  and children first for deletes. A delete followed by a re-create ends with the record present, and a batch that
  creates and then removes a customer, a product and their mapping succeeds in source order. Report counters are
  exact under concurrency.
- `Product` responses accept a missing or null `description`, as the API allows; `ProductUpsert` still requires
  one. `bootstrap_state_from_aiotic()` skips such products instead of failing on the whole page.

### Changed

- Package metadata: links to the changelog, the source repository and the issue tracker (shown on PyPI).
- `AioticTransportError` and `AioticIdentifierError` are exported from the package root.
- README: the package installs from PyPI; the wheel and the sdist stay attached to every GitHub release.
- Releases are published to PyPI by this repository's `publish-pypi` workflow (trusted publishing, the files of the
  GitHub release).
- README: a quick start with the first call from Python and links to the guide.

## 0.1.0 — 2026-10-04

First release. Verified against AIOTIC API 1.0.0.

- `AioticClient` and `AsyncAioticClient`: a typed method for every public endpoint, retries with backoff,
  client-side rate limiting and automatic routing of master-data calls to the sync key.
- `aiotic.models`: Pydantic models pinned to the public OpenAPI document, including the order status values.
- `aiotic.receive`: the ERP receive endpoint with API-key check, idempotency and the `{success, …}` response contract.
- `aiotic.pipeline`: sanitizers, validators and business rules for ERPs that expose only a data API.
- `aiotic.erp`: the `ErpPort` interface with `FunctionalApiAdapter`, `DataApiAdapter` and `InMemoryErp` templates.
- `aiotic.sync`: event-driven master-data sync with hash-based reconciliation, never a full re-upload.
- `aiotic.watch`: `OrderWatcher`, which polls order status and emits transitions.
- `aiotic.webhooks` and `aiotic.service`: receivers for the processing webhook and your ERP's change events, and
  `build_app()` for a complete integration service in one call.
- The `aiotic` command line (`init`, `doctor`, `serve`, `mock`) and `aiotic.mock`, a mock AIOTIC tenant for local
  development and CI.
