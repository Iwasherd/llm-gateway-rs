"""Generates proto/fixtures/input-hash.json (run from the repo root):

    python3 scripts/fixtures/gen_input_hash.py > proto/fixtures/input-hash.json

This is an independent implementation of the canonical request hash (the
Rust one is `src/proto/canonical.rs` and `src/domain/input_hash.rs`). The
test `tests/contract_fixtures.rs` asserts that both agree, so a client in any
language can check its own implementation against the same vectors.

Rules: see the module comment of `src/proto/canonical.rs`.
"""
import copy
import hashlib
import json

META_EXCLUDED = {"request_id", "trace_parent", "deadline_ms", "plan"}
IMAGE_EXCLUDED = {"url", "expires_unix_ms"}


def keep(value):
    """A proto3 default is left out."""
    return value not in ("", 0, False, None, [])


def canonical_meta(meta):
    out = {}
    for key, value in meta.items():
        if key in META_EXCLUDED:
            continue
        if key == "sticky":
            sticky = {k: v for k, v in value.items() if keep(v)}
            if sticky:
                out["sticky"] = sticky
        elif keep(value):
            out[key] = value
    return out


def canonical_input(inp):
    out = {}
    for key, value in inp.items():
        if key == "parts":
            if value:
                out["parts"] = [{k: v for k, v in part.items() if keep(v)} for part in value]
        elif key == "images":
            if value:
                out["images"] = [
                    {k: v for k, v in image.items() if k not in IMAGE_EXCLUDED and keep(v)}
                    for image in value
                ]
        elif keep(value):
            out[key] = value
    return out


def canonical_json(request):
    root = {}
    canon_input = canonical_input(request["input"])
    canon_meta = canonical_meta(request["meta"])
    if canon_input:
        root["input"] = canon_input
    if canon_meta:
        root["meta"] = canon_meta
    # JSON.stringify escaping equals Python's with ensure_ascii off.
    return json.dumps(root, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def vector(name, request, description, same_hash_as=None):
    text = canonical_json(request)
    entry = {"name": name, "description": description}
    if same_hash_as:
        entry["same_hash_as"] = same_hash_as
    entry["request"] = request
    entry["canonical_json"] = text
    entry["input_hash"] = "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()
    return entry


SYNC, ASYNC = 1, 2
STANDARD = 2

minimal = {
    "meta": {
        "request_id": "00000000-0000-4000-8000-000000000001",
        "operation": "summarize",
        "mode": SYNC,
        "priority": STANDARD,
    },
    "input": {"system": "Summarize the text.", "parts": [{"text": "Hello", "cacheable": False}]},
}

minimal_defaults = copy.deepcopy(minimal)
minimal_defaults["meta"].update({"request_id": "00000000-0000-4000-8000-000000000002",
                                 "channel": "", "subject_ids": [], "deadline_ms": 0})
minimal_defaults["input"].update({"response_schema_json": "", "images": [],
                                  "max_output_tokens": 0, "reasoning_effort": ""})

full = {
    "meta": {
        "request_id": "00000000-0000-4000-8000-000000000003",
        "operation": "chat_reply",
        "mode": ASYNC,
        "priority": 1,
        "channel": "assistant",
        "tenant_id": "11111111-1111-4111-8111-111111111111",
        "actor_id": "22222222-2222-4222-8222-222222222222",
        "subject_ids": [
            "33333333-3333-4333-8333-333333333333",
            "44444444-4444-4444-8444-444444444444",
        ],
        "plan": {"code": "pro", "limits": {"daily_subject_limit": 200}},
        "deadline_ms": 30000,
        "sticky": {"sticky_key": "conversation-7"},
        "trace_parent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        "prompt_version": "chat-v3",
        "caller_ref": "ticket:991",
    },
    "input": {
        "system": "You are a helpful assistant.",
        "parts": [
            {"text": "Shared context.", "cacheable": True},
            {"text": "The question.", "cacheable": False},
        ],
        "response_schema_json": "{\"type\":\"object\"}",
        "images": [
            {"url": "https://cdn.example.com/a.png?sig=1", "sha256": "ab" * 32,
             "size_bytes": 2048, "content_type": "image/png", "expires_unix_ms": 1900000000000}
        ],
        "reasoning_effort": "low",
        "max_output_tokens": 512,
    },
}

full_other = copy.deepcopy(full)
full_other["meta"].update({
    "request_id": "00000000-0000-4000-8000-000000000004",
    "trace_parent": "00-11111111111111111111111111111111-2222222222222222-00",
    "deadline_ms": 5000,
    "plan": {"code": "free"},
})
full_other["input"]["images"][0].update({
    "url": "https://cdn.example.com/a.png?sig=2", "expires_unix_ms": 1900000999999})

image_differs = copy.deepcopy(full)
image_differs["input"]["images"][0]["sha256"] = "cd" * 32

plan_ignored = copy.deepcopy(minimal)
plan_ignored["meta"]["plan"] = {"code": "pro", "limits": {"daily_subject_limit": 0}}
plan_ignored["meta"]["trace_parent"] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

escaping = copy.deepcopy(minimal)
escaping["input"]["parts"] = [
    {"text": "quote \" backslash \\ newline \n tab \t bell \u0007 unit-sep \u001f del \u007f"},
    {"text": "unicode é 中 \U0001F600 slash / <tag> & done"},
]

part_order = copy.deepcopy(minimal)
part_order["input"]["parts"] = [{"text": "B"}, {"text": "A"}]
part_order_swapped = copy.deepcopy(minimal)
part_order_swapped["input"]["parts"] = [{"text": "A"}, {"text": "B"}]

doc = {
    "version": 1,
    "description": (
        "Input hash vectors. input_hash = \"sha256:\" + hex(sha256(utf8(canonical_json))). "
        "canonical_json = canonical JSON of {\"input\": AiInput, \"meta\": RequestMeta} with sorted "
        "keys and JSON.stringify escaping. Not hashed: meta.request_id, meta.trace_parent, "
        "meta.deadline_ms, meta.plan, and an image url and expires_unix_ms (an image is its sha256, "
        "size_bytes and content_type). Keys are proto field names; enums are numbers; fields equal "
        "to their proto3 default are omitted; a message whose canonical object is empty is omitted; "
        "repeated fields keep order. Generated by scripts/fixtures/gen_input_hash.py, an "
        "implementation independent of the Rust one; both are asserted by tests/contract_fixtures.rs."
    ),
    "vectors": [
        vector("minimal", minimal, "one operation, one part"),
        vector("minimal_with_explicit_defaults", minimal_defaults,
               "default values are the same as unset fields", "minimal"),
        vector("full", full, "every hashed field set"),
        vector("full_other_excluded_fields", full_other,
               "other request_id, trace_parent, deadline_ms, plan and image URL", "full"),
        vector("image_bytes_differ", image_differs, "another image digest is another request"),
        vector("plan_is_ignored", plan_ignored, "a plan change asks the same question", "minimal"),
        vector("escaping", escaping, "JSON.stringify escaping of control and non-ASCII characters"),
        vector("part_order", part_order, "part order matters"),
        vector("part_order_swapped", part_order_swapped, "the same parts in the other order"),
    ],
}
print(json.dumps(doc, indent=2, ensure_ascii=False))
