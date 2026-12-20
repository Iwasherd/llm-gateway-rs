"""Generates proto/fixtures/error-classes.json (run from the repo root):

    python3 scripts/fixtures/gen_error_classes.py > proto/fixtures/error-classes.json

The vectors are written by hand from the policy, not derived from the Rust
code, and `tests/contract_fixtures.rs` asserts the Rust classification
against them.
"""
import json

M, C = "messages", "chat_completions"


def h(style, status, error_type, retry_after, cls, note=None):
    d = {"style": style, "status": status, "error_type": error_type,
         "retry_after": retry_after, "class": "ERROR_CLASS_" + cls}
    if note:
        d["note"] = note
    return d


http = [
    h(M, 400, "invalid_request_error", False, "INVALID_REQUEST", "our request is malformed"),
    h(M, 422, "invalid_request_error", False, "PROVIDER_REJECTED",
      "invalid_request_error counts only with status 400"),
    h(M, 401, "authentication_error", False, "AUTH"),
    h(M, 403, "permission_error", False, "AUTH"),
    h(M, 402, None, False, "CREDIT_EXHAUSTED"),
    h(M, 400, "billing_error", False, "CREDIT_EXHAUSTED", "billing_error wins over the status"),
    h(M, 404, "not_found_error", False, "PROVIDER_REJECTED",
      "for example an unknown model: another route may serve it"),
    h(M, 404, None, False, "PROVIDER_REJECTED"),
    h(M, 413, "request_too_large", False, "INVALID_REQUEST", "the status decides: 413 is the request size"),
    h(M, 413, None, False, "INVALID_REQUEST"),
    h(M, 429, "rate_limit_error", True, "RATE_LIMITED"),
    h(M, 429, None, False, "RATE_LIMITED"),
    h(M, 500, "api_error", False, "HTTP_5XX"),
    h(M, 502, None, False, "HTTP_5XX"),
    h(M, 504, "timeout_error", False, "TIMEOUT"),
    h(M, 504, None, False, "TIMEOUT"),
    h(M, 529, "overloaded_error", False, "OVERLOADED"),
    h(M, 529, None, False, "OVERLOADED"),
    h(M, 418, None, False, "PROVIDER_REJECTED", "any other 4xx"),
    h(M, 400, None, False, "PROVIDER_REJECTED", "a 400 without invalid_request_error"),
    h(C, 400, None, False, "PROVIDER_REJECTED", "only 413 is INVALID_REQUEST in this style"),
    h(C, 404, None, False, "PROVIDER_REJECTED"),
    h(C, 413, None, False, "INVALID_REQUEST"),
    h(C, 422, None, False, "PROVIDER_REJECTED"),
    h(C, 401, None, False, "AUTH"),
    h(C, 403, None, False, "AUTH"),
    h(C, 402, None, False, "CREDIT_EXHAUSTED"),
    h(C, 429, None, True, "RATE_LIMITED"),
    h(C, 429, None, False, "RATE_LIMITED"),
    h(C, 429, "insufficient_quota", False, "CREDIT_EXHAUSTED", "the account's quota is gone"),
    h(C, 408, None, False, "TIMEOUT"),
    h(C, 500, None, False, "HTTP_5XX"),
    h(C, 503, None, False, "HTTP_5XX"),
]

transport = [
    {"failure": "timeout", "class": "ERROR_CLASS_TIMEOUT"},
    {"failure": "network", "class": "ERROR_CLASS_NETWORK"},
    {"failure": "cancelled", "class": "ERROR_CLASS_CANCELLED"},
]


def s(style, reason, cls):
    return {"style": style, "stop_reason": reason, "class": None if cls is None else "ERROR_CLASS_" + cls}


stops = [
    s(M, "end_turn", None), s(M, "stop_sequence", None), s(M, "max_tokens", "INVALID_OUTPUT"),
    s(M, "refusal", "REFUSAL"), s(M, "tool_use", "INVALID_OUTPUT"),
    s(M, "pause_turn", "INVALID_OUTPUT"),
    s(C, "stop", None), s(C, "length", "INVALID_OUTPUT"), s(C, "content_filter", "REFUSAL"),
    s(C, "tool_calls", "INVALID_OUTPUT"),
]


def c(name, circuit, fallback, pages=False):
    return {"class": "ERROR_CLASS_" + name, "circuit": circuit, "fallback": fallback, "pages": pages}


classes = [
    c("TIMEOUT", "count_failure", "next_step"),
    c("HTTP_5XX", "count_failure", "next_step"),
    c("OVERLOADED", "count_failure", "next_step"),
    c("RATE_LIMITED", "count_failure", "next_step"),
    c("AUTH", "count_failure", "next_step", True),
    c("CREDIT_EXHAUSTED", "open_now", "next_step", True),
    c("NETWORK", "count_failure", "next_step"),
    c("INVALID_OUTPUT", "none", "once_if_rule_allows"),
    c("EMPTY_REPLY", "none", "next_step"),
    c("MODEL_MISMATCH", "none", "next_step", True),
    c("REFUSAL", "none", "stop"),
    c("INVALID_REQUEST", "none", "once"),
    c("CANCELLED", "none", "stop"),
    c("INTERNAL", "none", "next_step"),
    c("PROVIDER_REJECTED", "count_failure", "next_step", True),
]

credit = [
    {"target": "primary", "open": "for_seconds_then_half_open_probe", "seconds": 3600,
     "note": "prepaid credits can be topped up at any time"},
    {"target": "secondary", "open": "until_next_utc_day", "seconds": None,
     "note": "a daily consumption cap resets at 00:00 UTC"},
]

doc = {
    "version": 1,
    "description": (
        "Error class vectors. http: a non-2xx provider answer reduced to status, error.type and "
        "whether a retry-after header was present; in the messages style error.type is read "
        "before the status. transport: calls without an HTTP answer. stop_reasons: 2xx answers; "
        "class null means the answer is usable. classes: circuit effect (count_failure: 3 in 60 s "
        "opens for 5 min; open_now; none), fallback (next_step; once: at most one fallback per "
        "request for this class; once_if_rule_allows: the same, and only if the rule's "
        "fallback_on_invalid_output is true; stop) and whether the class pages at once. "
        "credit_exhausted_circuit: how long a target's circuit stays open after CREDIT_EXHAUSTED."
    ),
    "http": http, "transport": transport, "stop_reasons": stops, "classes": classes,
    "credit_exhausted_circuit": credit,
}
print(json.dumps(doc, indent=2, ensure_ascii=False))
