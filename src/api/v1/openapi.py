"""The public API's published contract: the v1 app's own schema, corrected for customers.

FastAPI describes its default error body, one status per route and no error codes. This
adds what the code really does. Scopes come from the auth dependency, limits and webhook
timings from the constants that enforce them; the sentences and per-operation codes below
are the only hand-written part, and tests/test_public_openapi.py holds them to the code.

Used by scripts/export_openapi.py only: the running API serves no spec.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field
from pydantic.json_schema import models_json_schema

from src.api import webhook_endpoints as we
from src.api.middleware.rate_limit import zone_limit
from src.api.public_keys import MAX_ACTIVE_KEYS
from src.api.v1.app import app
from src.api.v1.errors import PREFIX
from src.workers import webhooks as sender

SERVER = "https://api.bridgeleads.io" + PREFIX

# code -> (status, meaning). None: any 4xx (a refusal the API has no code of its own for).
ERRORS: dict[str, tuple[int | None, str]] = {
    "bad_request": (400, "The request body could not be read."),
    "missing_api_key": (401, "No Authorization: Bearer header was sent."),
    "invalid_api_key": (401, "The key is unknown, expired, revoked or signed out."),
    "ended": (402, "The account's paid access has ended."),
    "frozen": (402, "The account cannot start runs right now."),
    "not_entitled": (402, "The plan does not include this county or record type, or its "
                          "county limit is reached."),
    "over_limit": (402, "The account has reached its record limit."),
    "insufficient_scope": (403, "The key lacks the permission this request needs."),
    "legal_acceptance_required": (403, "The account owner must accept updated terms in the "
                                       "dashboard."),
    "plan_required": (403, "API access needs a Business or Agency plan."),
    "lead_not_found": (404, "No delivered lead with that id in this account."),
    "not_found": (404, "Nothing at this address, or no such endpoint or delivery."),
    "run_not_found": (404, "No run with that id in this account."),
    "scraper_not_found": (404, "No scraper with that id in this account."),
    "method_not_allowed": (405, "The address exists but not with this method."),
    "run_in_flight": (409, "This scraper already has a run in progress."),
    "scraper_deleted": (409, "The scraper this Idempotency-Key created was deleted."),
    "scraper_paused": (409, "The scraper this Idempotency-Key created is paused by the "
                            "current plan."),
    "webhook_delivery_not_retryable": (409, "Only an exhausted or cancelled delivery of an "
                                            "event the endpoint still subscribes to can be "
                                            "retried: once, within 30 days, and never a test."),
    "webhook_endpoint_deleted": (409, "The endpoint this Idempotency-Key was used for was "
                                      "deleted."),
    "webhook_endpoint_disabled": (409, "The endpoint is switched off."),
    "webhook_endpoint_limit": (409, "The account already has its maximum number of endpoints."),
    "webhook_endpoint_unverified": (409, "The endpoint has to be verified before it can be "
                                         "switched on."),
    "webhook_test_in_progress": (409, "A test is already on its way to this endpoint."),
    "api_run_unsupported": (422, "The scraper has delivery, contact lookups, a schedule or a "
                                 "batch. Run it from the dashboard."),
    "connector_unavailable": (422, "The county source is not available right now."),
    "idempotency_key_reused": (422, "The Idempotency-Key was already used for a different "
                                    "request."),
    "invalid_cursor": (422, "The cursor did not come from this API."),
    "invalid_delivered_range": (422, "delivered_after and delivered_before take years 1900 "
                                     "to 2099."),
    "invalid_doc_types": (422, "These document types are not available for this scraper."),
    "invalid_record_type": (422, "The record_type is not one GET /record-types lists."),
    "invalid_verification_code": (422, "Not the verification_code this endpoint was sent."),
    "invalid_request": (422, "Something in the request is missing or not valid. "
                             "error.details names the field when one is at fault."),
    "invalid_tod_toggle": (422, "include_living_owner_tod is for probate only."),
    "invalid_webhook_url": (422, "The URL must be a public https address on port 443."),
    "record_type_unsupported": (422, "This county does not offer this record type."),
    "run_refused": (None, "The run cannot start. Check the account in the dashboard."),
    "scraper_refused": (None, "The scraper cannot be created. Try it in the dashboard."),
    "rate_limited": (429, "Too many requests. Wait for Retry-After seconds."),
    "internal_error": (500, "Something failed on our side. Quote the request_id if it "
                            "persists."),
    "query_timeout": (503, "The query took too long. Narrow the filters or try again."),
    "service_unavailable": (503, "Temporarily unavailable. Try again after Retry-After "
                                 "seconds."),
}
_ALWAYS = ("missing_api_key", "invalid_api_key", "plan_required", "legal_acceptance_required",
           "rate_limited", "internal_error", "service_unavailable")
_LIST = ("invalid_request", "invalid_cursor", "query_timeout")
_ENDPOINT = ("invalid_request", "not_found", "query_timeout")

# operation id (the route function's name) -> (title, description, codes besides _ALWAYS)
OPERATIONS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "me": ("Check a key", "The key making the request, its permissions, the account's plan and "
           "its rate limits. Works with any valid key.", ()),
    "counties": ("List counties", "Every county with a source that is available now, and the "
                 "record types each offers. The list is not paged.", ("invalid_request",)),
    "record_types": ("List record types", "Every record type, whether the account's plan "
                     "includes it, and how many counties offer it.", ()),
    "usage": ("Get usage", "Records used and left in the current period, and whether the "
              "account can start a run.", ()),
    "list_leads": (
        "List leads", "The leads delivered to the account, newest delivery first. This is a "
        "live feed: new leads appear at the front, never in pages already read. A later change "
        "to a lead does not move its delivered_at. Reading leads never bills or starts a "
        "contact lookup.", (*_LIST, "invalid_record_type", "invalid_delivered_range")),
    "get_lead": ("Get a lead", "One delivered lead.",
                 ("invalid_request", "lead_not_found", "query_timeout")),
    "list_scrapers": ("List scrapers", "The account's active scrapers, newest first. Delivery "
                      "settings are never returned.", (*_LIST, "invalid_record_type")),
    "create_scraper": (
        "Create a scraper", "Creates a scraper that runs only when started and only collects "
        "leads. It does not start a run. 201 for a new scraper, 200 when the Idempotency-Key "
        "already created one.",
        ("not_entitled", "scraper_deleted", "scraper_paused", "invalid_request",
         "invalid_record_type", "idempotency_key_reused", "connector_unavailable",
         "record_type_unsupported", "invalid_doc_types", "invalid_tod_toggle",
         "scraper_refused", "query_timeout")),
    "get_scraper": ("Get a scraper", "One active scraper, and whether the API can run it now.",
                    ("invalid_request", "scraper_not_found", "query_timeout")),
    "start_scraper_run": (
        "Start a run", "Starts a run of a scraper the API can run. The run only collects leads: "
        "nothing is emailed, sent to a dialer or looked up. New leads count toward the plan's "
        "record limit. 201 for a new run, 200 when the Idempotency-Key already started one.",
        ("ended", "frozen", "not_entitled", "over_limit", "run_refused", "scraper_not_found",
         "run_in_flight", "api_run_unsupported", "connector_unavailable",
         "idempotency_key_reused", "invalid_request", "query_timeout")),
    "list_runs": ("List runs", "The account's runs, newest first, including runs of scrapers "
                  "since deleted.", _LIST),
    "get_run": ("Get a run", "One run and its current status.",
                ("invalid_request", "run_not_found", "query_timeout")),
    "list_webhook_endpoints": ("List webhook endpoints", "Every endpoint the account has. The "
                               "list is not paged.", ("query_timeout",)),
    "create_webhook_endpoint": (
        "Add a webhook endpoint", "The endpoint starts switched off: send it a test, then verify it "
        "with the verification_code it receives. 201 with the signing secret, which is shown only in this "
        "answer. 200 with no secret when the Idempotency-Key was used in the last 30 days: if "
        "the first answer was lost, replace the secret with a new Idempotency-Key.",
        ("invalid_request", "invalid_webhook_url", "idempotency_key_reused",
         "webhook_endpoint_limit", "webhook_endpoint_deleted", "query_timeout")),
    "get_webhook_endpoint": ("Get a webhook endpoint", "One endpoint. Its address is shown "
                             "without the path, which can hold a credential.", _ENDPOINT),
    "update_webhook_endpoint": (
        "Change a webhook endpoint", "Changes the description or events, or switches it on or "
        "off. Switching it off cancels the deliveries it is still owed. A new endpoint is switched "
        "on by verifying it. The URL cannot change: add a new endpoint instead.",
        (*_ENDPOINT, "webhook_endpoint_unverified")),
    "delete_webhook_endpoint": ("Delete a webhook endpoint", "Removes the endpoint and its "
                                "delivery history. A request already on its way still arrives.",
                                _ENDPOINT),
    "rotate_webhook_secret": (
        "Replace a signing secret", "201 with the new secret, shown only in this answer. The "
        "one before it keeps signing for 24 hours; replacing the secret again drops it at once. "
        "200 with no secret for a repeated Idempotency-Key.",
        (*_ENDPOINT, "idempotency_key_reused", "webhook_endpoint_deleted")),
    "send_webhook_test": ("Send a test", "Queues one webhook.test event for this endpoint. It "
                          "gets one attempt and never counts against the endpoint. Until the "
                          "endpoint is verified, its body carries a verification_code.",
                          (*_ENDPOINT, "webhook_endpoint_disabled", "webhook_test_in_progress")),
    "verify_webhook_endpoint": (
        "Verify a webhook endpoint", "Proves you receive at this address, and switches the "
        "endpoint on. Send a test, then give back the verification_code from the body your "
        "server received. The code does not change. An endpoint that is already verified is "
        "returned as it is.", (*_ENDPOINT, "invalid_verification_code")),
    "list_webhook_deliveries": ("List deliveries", "The endpoint's deliveries, newest first, "
                                "whether or not they were sent. Kept for about 30 days.", (*_LIST, "not_found")),
    "get_webhook_delivery": ("Get a delivery", "One delivery, with the body it carries.",
                             _ENDPOINT),
    "retry_webhook_delivery": (
        "Retry a delivery", "Sends an exhausted or cancelled delivery again with the same "
        "webhook-id and a full new set of attempts: once per delivery, within 30 days of its "
        "event, while the endpoint is on and still subscribes to it. A test cannot be retried.",
        (*_ENDPOINT, "webhook_endpoint_disabled", "webhook_delivery_not_retryable")),
}

# Fields whose meaning is not in their name. Models shared with the dashboard are described
# here, because describing them there would change its schema too.
_FIELDS = {
    "JobStatus": "pending, queued, probing, scraping and enriching are in progress. done, "
                 "failed and cancelled are final.",
    "Usage": "A snapshot: the account is checked again when a run starts.",
    "Usage.records_limit": "-1 means unlimited.",
    "Usage.records_remaining": "Null when the limit is unlimited.",
    "Usage.next_reset_at": "Null when nothing resets by itself.",
    "UsageRunEligibility": "Branch on code, never on message.",
    "MeRateLimits": "Requests a minute. The caller's IP address has a limit of its own.",
    "WebhookEndpointFields.url": "A public https address on port 443, without credentials.",
    "WebhookEndpointItem.url_origin": "Scheme and host only. Null if it cannot be read.",
    "WebhookEndpointItem.disabled_reason": "unverified (new), user (switched off), gone (the server answered 410) "
                                           "or failing (3 days of failures).",
    "WebhookEndpointItem.verified_at": "Null until it is verified: only tests are sent to it.",
    "WebhookEndpointItem.previous_secret_expires_at": "Until then both secrets sign.",
    "WebhookDeliveryItem.event_id": "The webhook-id header, the same on every attempt.",
    "WebhookDeliveryItem.status": "exhausted: no automatic attempt is left, or the server "
                                  "answered 410.",
    "WebhookDeliveryItem.attempts": "Since the manual retry, if there was one.",
    "WebhookDeliveryItem.last_error": "A short code, never the receiver's own text.",
    "WebhookDeliveryItem.next_attempt_at": "Set while the status is pending.",
    "WebhookDeliveryItem.retried_at": "When it was retried by hand.",
    "WebhookDeliveryDetail.body": "What its requests carry, except a test's verification_code, "
                                  "which is never shown here. A cancelled delivery may have "
                                  "sent none.",
}
_FIELDS |= {k.replace("DeliveryItem", "DeliveryDetail"): v for k, v in _FIELDS.items()
            if k.startswith("WebhookDeliveryItem.")}
_INCLUDE_CONTACTS = ("Adds each lead's stored phone numbers and emails. The key also needs the "
                     "contacts:read permission. Never starts a lookup.")


# ── webhook events: what migrations 197 and 201 record and utils.webhooks.event_body sends ──

class _Event(BaseModel):
    model_config = ConfigDict(extra="forbid")


class RunEventData(_Event):
    run_id: str
    scraper_id: str
    status: Literal["done", "failed", "cancelled"]
    trigger: Literal["manual", "scheduled", "test", "api", "unknown"]
    new_leads: int | None = Field(description="Leads this run delivered as it finished. Null "
                                              "unless the run completed.")
    date_from: date | None
    date_to: date | None
    started_at: datetime | None
    finished_at: datetime | None


class BatchEventData(_Event):
    batch_id: str
    batch_run_id: str
    status: Literal["done", "partial", "failed"]
    partial: bool = Field(description="True when some of the batch's runs did not finish.")
    new_leads: int | None
    failure_count: int = Field(description="Parts of the batch that did not finish, "
                                           "or that the plan kept from starting.")
    completed_at: datetime | None


class TestEventData(_Event):
    endpoint_id: str
    verification_code: str | None = Field(
        default=None, description="Sent until the endpoint is verified: give it back to verify it.")


class RunEvent(_Event):
    type: Literal["run.completed", "run.failed", "run.cancelled"]
    timestamp: datetime
    data: RunEventData


class BatchEvent(_Event):
    type: Literal["batch.completed", "batch.failed"]
    timestamp: datetime
    data: BatchEventData


class TestEvent(_Event):
    type: Literal["webhook.test"]
    timestamp: datetime
    data: TestEventData


EVENTS: dict[str, tuple[type[_Event], str]] = {
    "run.completed": (RunEvent, "A run finished. Runs that are part of a batch send no event of "
                                "their own."),
    "run.failed": (RunEvent, "A run ended without finishing."),
    "run.cancelled": (RunEvent, "A run was cancelled."),
    "batch.completed": (BatchEvent, "A batch finished, in full or in part."),
    "batch.failed": (BatchEvent, "No run of the batch finished."),
    "webhook.test": (TestEvent, "A test you asked for. Endpoints cannot subscribe to it."),
}


class ErrorDetail(BaseModel):
    loc: list[str | int] = Field(description="Where the problem is, such as body, county.")
    type: str | None
    message: str


class ErrorBody(BaseModel):
    type: str = Field(description="The family of the error. Branch on code instead.")
    code: str = Field(description="Stable and machine-readable.")
    message: str = Field(description="For people. It can change.")
    request_id: str = Field(description="The same value as the X-Request-Id header.")
    details: list[ErrorDetail] | None = Field(
        default=None, description="Sent with invalid_request only.")


class Error(BaseModel):
    error: ErrorBody


def _header(description: str, kind: str = "string") -> dict:
    return {"description": description, "schema": {"type": kind}}


def _error_responses(codes: tuple[str, ...]) -> dict:
    by_status: dict[str, list[str]] = {}
    for code in sorted(set(codes), key=lambda c: (ERRORS[c][0] is None, c)):
        status = ERRORS[code][0]
        # A code without a status of its own can come with any refusal's.
        refusals = by_status.keys() & {"400", "402", "409", "422"}
        for key in [str(status)] if status else ["default", *refusals]:
            by_status.setdefault(key, []).append(code)
    out = {}
    for status, listed in sorted(by_status.items()):
        headers = {"X-Request-Id": {"$ref": "#/components/headers/RequestId"}}
        if status in ("429", "503"):
            headers["Retry-After"] = {"$ref": "#/components/headers/RetryAfter"}
        out[status] = {
            "description": ", ".join(listed), "headers": headers, "x-error-codes": listed,
            "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}}
    return out


def _webhook(name: str) -> dict:
    model, description = EVENTS[name]
    headers = {"webhook-id": "The event's id, the same on every attempt. Drop repeats by it.",
               "webhook-timestamp": "When this attempt was signed, in Unix seconds.",
               "webhook-signature": "One or more v1 signatures, separated by spaces."}
    return {"post": {
        "operationId": "on_" + name.replace(".", "_"), "summary": name,
        "description": description,
        "parameters": [{"name": n, "in": "header", "required": True, "description": d,
                        "schema": {"type": "string"}} for n, d in headers.items()],
        "requestBody": {"required": True, "content": {"application/json": {
            "schema": {"$ref": f"#/components/schemas/{model.__name__}"}}}},
        "responses": {"2XX": {"description": "Received." if name == "webhook.test" else
                              "Received. Any other answer is tried again, except 410, which "
                              "switches the endpoint off."}}}}


def public_openapi() -> dict:
    # Renamed: two modules have a RunEligibility, and FastAPI falls back to module paths.
    text = json.dumps(app.openapi())
    for path, name in (("src__api__v1__coverage__RunEligibility", "UsageRunEligibility"),
                       ("src__api__v1__scrapers__RunEligibility", "ScraperRunEligibility")):
        text = text.replace(path, name)
    spec = json.loads(text)
    spec["info"]["description"] = "Read delivered leads, run scrapers and receive webhooks."
    spec["servers"] = [{"url": SERVER}]

    schemas = spec["components"]["schemas"]
    for unused in ("HTTPValidationError", "ValidationError"):
        del schemas[unused]
    _, extra = models_json_schema(
        [(m, "serialization") for m in (Error, RunEvent, BatchEvent, TestEvent)],
        ref_template="#/components/schemas/{model}")
    schemas |= extra["$defs"]
    for where, sentence in _FIELDS.items():
        name, _, field = where.partition(".")
        (schemas[name]["properties"][field] if field else schemas[name])["description"] = sentence
    spec["components"]["headers"] = {
        "RequestId": _header("This request's id. Quote it when you ask for help."),
        "RetryAfter": _header("Seconds to wait before trying again.", "integer"),
    }

    for operations in spec["paths"].values():
        for op in operations.values():
            # FastAPI's summary is the function name in title case.
            op["operationId"] = op["summary"].lower().replace(" ", "_")
            op["summary"], op["description"], codes = OPERATIONS[op["operationId"]]
            [[scopes]] = [list(s.values()) for s in op["security"]]
            if scopes:
                codes = (*codes, "insufficient_scope")
            if "requestBody" in op:
                codes = (*codes, "bad_request")
            for status, response in op["responses"].items():
                if status.startswith("2"):
                    response["headers"] = {
                        "X-Request-Id": {"$ref": "#/components/headers/RequestId"}}
            op["responses"].pop("422", None)
            op["responses"] |= _error_responses((*_ALWAYS, *codes))
            for param in op.get("parameters", []):
                if param["name"] == "include_contacts":
                    param["description"] = _INCLUDE_CONTACTS

    spec["webhooks"] = {name: _webhook(name) for name in EVENTS}
    spec["x-error-codes"] = {code: {"status": status, "meaning": meaning}
                             for code, (status, meaning) in ERRORS.items()}
    spec["x-limits"] = {
        "reads_per_minute_per_key": zone_limit("api_key_read")[0],
        "writes_per_minute_per_key": zone_limit("api_key_write")[0],
        "requests_per_minute_per_account": zone_limit("account")[0],
        "requests_per_minute_per_ip": zone_limit("api_preauth_ip")[0],
        "run_requests_per_minute_per_account": zone_limit("job_requests")[0],
        "run_starts_per_minute_per_account": zone_limit("jobs")[0],
        "creates_per_minute_per_account": zone_limit("writes")[0],
        "webhook_tests_and_retries_per_minute_per_account": zone_limit("webhook_sends")[0],
        "active_keys_per_account": MAX_ACTIVE_KEYS,
        "webhook_endpoints_per_account": we.MAX_ENDPOINTS,
    }
    spec["x-webhook-delivery"] = {
        "timeout_seconds": sender.HTTP_DEADLINE_S,
        "retry_waits_seconds": list(sender.BACKOFF_S),  # each up to 20% shorter or longer
        "retry_jitter_percent": 20,
        "max_attempts": sender.MAX_ATTEMPTS,
        "disabled_after_days_of_failures": sender.DISABLE_AFTER.days,
        "history_days": sender.RETENTION.days,
        "previous_secret_hours": int(we.ROTATION_OVERLAP.total_seconds() // 3600),
    }
    return spec
