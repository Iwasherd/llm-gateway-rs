# llm-gateway

A gRPC gateway that sits between an application and its LLM providers. The
application names an *operation* (`summarize`, `classify`, ...). The gateway
decides which provider and model serve it, enforces spend budgets and
per-subject quotas, makes retries safe, and records every attempt.

It is written in Rust (tonic, sqlx, tokio) and keeps all state in Postgres.
There is no other moving part: no broker, no cache, no sidecar.

## Why

Calling a model API directly from application code spreads the same problems
over every call site: which model for which feature, what to do when a
provider is down or out of credit, how to keep a month of spend under a cap,
what a retry costs, and what happens to a paid answer when the caller hangs
up. This service puts those decisions in one place, keeps them in data
(rows, not code), and makes them testable.

What it does:

- **Routing by operation.** An operation has a rule and an ordered list of
  route steps. Each step names a route (a provider slot), a model and limits.
  A failed attempt falls back to the next step according to its error class.
- **Budgets and quotas.** Paid routes reserve estimated spend against capped
  scopes before the call and settle the real cost after it. A per-subject
  daily counter limits how often one subject can use an operation.
- **Idempotency.** A request is identified by `request_id` plus a canonical
  hash of its input. The same pair replays the stored answer. The same id
  with different input is refused.
- **Async jobs.** `Submit` stores the request and a job in one transaction.
  Workers claim jobs per priority lane. `Get` long-polls for the result.
- **Observability.** Prometheus metrics, health and readiness endpoints,
  structured logs, and one row per attempt, skip and cost in Postgres.

What it deliberately is not: a prompt library, a chat product, a
streaming proxy, or a multi-region system. See [Limits](#limits-and-cuts).

## Architecture

```mermaid
flowchart LR
    App[Application] -- "gRPC + bearer token" --> Svc

    subgraph GW[llm-gateway]
        Svc[interface: gRPC service<br/>auth, validation, mapping]
        UC[application: use cases<br/>admission, run, submit, query,<br/>executor, bookkeeping, sweep]
        Dom[domain: pure rules<br/>routing order, circuit, fallback,<br/>budget math, input hash]
        Wk[job workers<br/>one lane per priority]
        Svc --> UC
        Wk --> UC
        UC --> Dom
    end

    UC -- ports --> PG[(Postgres<br/>rules, budgets, requests,<br/>attempts, ledger, jobs)]
    UC -- Provider trait --> P1[primary]
    UC -- Provider trait --> P2[secondary]
    UC -- Provider trait --> P3[local]
    Wk -- "SKIP LOCKED claim" --> PG
    Prom[Prometheus] -- "/metrics" --> GW
```

The code follows a layered layout, and imports point inward only:

| Layer | Path | Contents |
|---|---|---|
| domain | `src/domain` | Pure types and rules. No I/O. Unit-testable without a database. |
| application | `src/application` | Use cases and the ports they need (`ports.rs`, `provider_port.rs`). |
| infrastructure | `src/infrastructure` | Postgres adapters, HTTP and mock providers, metrics. |
| interface | `src/interface` | The tonic service, bearer-token auth, the axum health/metrics server. |
| bootstrap | `src/bootstrap` | Configuration from the environment and the composition root. |

### Life of a request

```mermaid
sequenceDiagram
    participant C as Caller
    participant G as Gateway
    participant DB as Postgres
    participant P as Provider

    C->>G: Run(meta, input)
    G->>G: admission (rule exists? deadline, images)
    G->>DB: insert request by (request_id, input_hash)
    alt same id and hash, already finished
        DB-->>G: stored result
        G-->>C: replayed answer
    else same id, other hash
        G-->>C: ALREADY_EXISTS
    else new
        G->>DB: take the lease
        loop route steps, in order
            G->>DB: preflight: circuit, budget reservation, daily quota
            alt a check fails
                G->>DB: record skip, go to next step
            else
                G->>P: call (model, max tokens, timeout)
                P-->>G: answer or classified error
                G->>DB: attempt row, usage ledger row, circuit update
            end
        end
        G->>DB: store result, release lease
        G-->>C: answer, route, usage, attempts
    end
```

## Key design decisions

**Rules are data.** `operation_rules` and `route_steps` live in Postgres and
are reloaded on an interval (`CONFIG_REFRESH_SECS`). Changing a model, a
timeout or the order of a chain needs an `UPDATE`, not a deploy. Triggers bump
a `config_version` row so every replica notices.

**A closed set of routes.** A route is one of `primary`, `secondary`, `local`.
Each is bound to one provider adapter at start-up. Operations choose among
routes; they never name a provider URL or key. The set is closed on purpose:
budgets, circuit breakers and metrics are keyed by route, and `CHECK`
constraints in the schema match the Rust enums, so a typo is a failed insert,
not a silent new route. `local` is free (no reservation); the other two are paid.

**Fallback is a table, not a code path.** Every failure is classified into an
`ErrorClass` (timeout, 5xx, rate limit, credit exhausted, refusal, invalid
output, ...). One policy table says, per class, whether it counts toward the
circuit breaker, whether the chain moves on, and whether it needs a human.
The same table exists as a JSON fixture generated by an independent Python
script (`scripts/fixtures/gen_error_classes.py`); a contract test asserts the
Rust code against it. Provider adapters only translate wire formats into
classes (HTTP status, `error.type`, stop reasons).

**A refused or truncated answer is billed and rejected.** If a provider stops
with `max_tokens` or a content filter, the tokens were spent. The attempt is
ledgered like any other, then treated as a failure so the chain can continue.
A reply that fails the operation's JSON schema is handled the same way.

**Circuit breaker per route, in Postgres.** Three failures in 60 s open a
route for five minutes; after that one half-open probe decides. Credit
exhaustion opens it at once, with a per-route reopening rule (a fixed delay
then a probe for prepaid credit, the next UTC day for a daily cap). State
lives in `provider_health` so all replicas share it.

**Budgets with reservations, serialized by an advisory lock.** A budget has a
provider, a scope (`global`, one `channel`, or the `remainder` that every
channel without its own row shares, stored under the key `other`) and a
period cap (`month` or `day`, UTC). An
attempt runs only if every scope it spends from still has room for its
*estimate*. The check and the reservation insert run under
`pg_advisory_xact_lock` keyed by provider, so two replicas cannot both take
the last dollar. A reservation counts against the cap until the attempt's
usage row exists. A trigger on `usage_events` rolls actual cost into
`spend_totals`, so reads are cheap.

**The ledger survives lost answers.** If a replica dies mid-call, or the write
of the usage row fails, the reservation stays and keeps counting. A
reconciler (`application/sweep.rs`, run by every replica, idempotent) later
writes an *estimated* ledger row, marked as such. Spend never silently leaves
the budget. A metric counts estimated rows so drift is visible.

Reservations are not filtered by budget period, on purpose: the check sums
the ones that are still live (not expired, or started without a usage row)
whatever period they were made in. A reservation held across a period
rollover therefore counts against the new period until its usage row or its
estimated row exists. That over-counts for a short time at most and never
lets real spend escape a cap, which is the safe side for money; the cap only
resets for spend that is already recorded.

**Idempotency by canonical hash.** `request_id` is the key. The hash covers
every field of the request that changes the answer, serialized as canonical
JSON (sorted keys, defaults omitted) and hashed with SHA-256. It excludes
`request_id`, `trace_parent`, `deadline_ms`, `plan` and the expiry of signed
image URLs, because retrying with a different deadline is the same request.
A table (`FIELD_RULES`) lists every proto field as hashed or excluded, and a
test compares it with the compiled proto descriptor, so adding a field
without deciding fails the build. Hash vectors live in
`proto/fixtures/input-hash.json` so clients in other languages can check
their implementation.

**Leases and fencing.** A running request holds a time-limited lease. Every
write that follows (start attempt, finish attempt, store result) is fenced on
the lease owner, so a replica that stalled and lost its lease cannot overwrite
the work of the replica that took over. A sync `Run` is driven on its own
task: if the caller disconnects mid-call the paid answer is still stored, and a
retry with the same id replays it.

**Quotas by subject.** Operations may carry a per-subject daily limit on one
route (`daily_subject_limit`, `daily_limit_route`). A claim is held before the
call, becomes *used* on success and is *released* on failure, so failures do
not burn quota. A caller can pass a plan with a different limit for one
request; the plan is not part of the idempotency hash.

**A job queue in Postgres, not a broker.** `Submit` inserts the request row
and the job row in one transaction, so there is no window where one exists
without the other. Workers claim with `FOR UPDATE SKIP LOCKED`, hide a
claimed job for a visibility timeout, and count deliveries in the row, so a
poison job is dropped after `JOB_MAX_DELIVERIES` even across restarts. A
worker heartbeats (extends the timeout every third of it) while a job runs,
so a job with a ten-minute deadline is not delivered twice under a 90 s
timeout, and a crashed worker's job still comes back within one timeout.
On shutdown every lane stops claiming and waits for the jobs it started
(tracked tasks, bounded by a drain budget), so a deploy does not cut a paid
call off. Priority lanes
(interactive, standard, background, bulk) each have their own prefetch.
Expired jobs are removed by a loop and failed as timeouts. The trade-off is
throughput: the queue is polled and bounded by one Postgres, so it suits
workloads of modest rate (it has not been benchmarked here) rather than very
high message rates.

**Authentication is a bearer token.** Tokens are configured by name, stored
as SHA-256 digests and compared in constant time. A caller sees only requests
it created, except admin callers, which can also `CancelSubject`. If you need
mutual TLS, terminate it in front of the gateway or add a tonic interceptor;
the service layer only needs a caller name.

**Providers are a trait.** `Provider::call` takes an attempt and returns an
answer or a classified failure. Shipped adapters: `messages` (an
`x-api-key` plus `/v1/messages` style API, with a version header whose
value is `*_API_VERSION`, default `2023-06-01`), `chat` (a Bearer plus
`/v1/chat/completions` style API) and a scriptable `mock`. Image inputs are
passed by URL and checked against a host allow-list; the gateway never
handles image bytes.

## Observability

- `GET /healthz` (liveness) and `GET /readyz` (database reachable, routing
  configuration loaded, not shutting down) on `HEALTH_PORT`. It does not
  check the job workers.
- `GET /metrics` in Prometheus text format, all prefixed `llm_gateway_`:
  request and attempt counters and latency histograms, fallbacks by reason,
  route skips by reason, in-flight runs, daily-limit hits, circuit state and
  transitions, budget used/spent/cap, queue depth and wait per lane, estimated
  ledger rows, reconcile and bookkeeping failures.
- JSON logs with `LOG_FORMAT=json`, `trace_parent` carried from the request.
- Every attempt, skip and cost is a row: `request_attempts`, `request_skips`,
  `usage_events`, and the view `tenant_spend_daily`.

## Run it

Requirements: Rust (stable, edition 2024), Docker for Postgres.

```sh
# 1. a throwaway Postgres on a random local port
scripts/test-env.sh up
source .test-env
export DATABASE_URL=${TEST_DATABASE_URL}

# 2. the gateway in demo mode: mock providers and the demo rule set
CALLER_TOKENS=app=demo-token-0123456789 DEMO_MODE=1 \
  cargo run --release

# 3. in another shell: a walk through the API
GATEWAY_TOKEN=demo-token-0123456789 cargo run --example demo_client
curl -s localhost:9090/readyz
curl -s localhost:9090/metrics | grep llm_gateway_requests

# clean up
scripts/test-env.sh down
```

The example prints a sync run, an idempotent replay, an idempotency conflict,
and an async submit collected with `Get`.

`DEMO_MODE=1` binds every route to the mock provider and applies
`seed/demo.sql`: three operations (`summarize`, `classify`, `chat_reply`),
made-up prices and budgets. To use real providers, leave `DEMO_MODE` unset and
configure each route:

| Variable | Meaning |
|---|---|
| `DATABASE_URL` | Postgres connection string (required). Migrations run at start-up. |
| `CALLER_TOKENS` | `name=token` pairs, comma separated; tokens have at least 16 characters. A name prefixed with `admin:` is an admin caller. Required. |
| `{PRIMARY,SECONDARY,LOCAL}_PROVIDER` | `none`, `mock`, `messages` or `chat`. |
| `{PRIMARY,SECONDARY,LOCAL}_BASE_URL`, `_API_KEY` | Required for `messages` and `chat`. |
| `{PRIMARY,SECONDARY,LOCAL}_API_VERSION` | Version header value of the `messages` style (default `2023-06-01`). |
| `DEMO_MODE`, `APPLY_DEMO_SEED` | Mock providers by default, and apply `seed/demo.sql`. |
| `LISTEN_HOST`, `GRPC_PORT`, `HEALTH_PORT` | Defaults `127.0.0.1`, `50051`, `9090`. |
| `IMAGE_HOST_ALLOWLIST` | Hosts image URLs may point at. |
| `PREFETCH_{INTERACTIVE,STANDARD,BACKGROUND,BULK}` | Concurrent jobs per lane. |
| `JOB_MAX_DELIVERIES`, `JOB_VISIBILITY_SECS`, `JOB_POLL_MS` | Queue behaviour. |
| `CONFIG_REFRESH_SECS`, `SWEEP_PERIOD_SECS`, `GAUGE_PERIOD_SECS` | Background loops. |
| `DB_POOL_MAX`, `LOG_FORMAT` | Pool size; `json` for structured logs. |

A route with no provider is not an error: its steps are skipped as an outage
and the chain moves on.

Your own rules are rows. For example, to add an operation:

```sql
INSERT INTO ai.operation_rules (operation, channel, priority, default_deadline_ms, max_deadline_ms)
VALUES ('extract', 'pipeline', 'background', 60000, 120000);
INSERT INTO ai.route_steps (operation, position, route, enabled, model, max_tokens, min_remaining_ms)
VALUES ('extract', 1, 'secondary', true, 'demo-medium', 500, 3000),
       ('extract', 2, 'local', true, 'demo-local', 500, 3000);
```

The gateway picks the change up within `CONFIG_REFRESH_SECS`.

A container image is built with `docker build -t llm-gateway .`.

## Test it

```sh
scripts/test-env.sh up && source .test-env     # Postgres for the integration tests
cargo test                                     # unit + integration + contract tests
cargo clippy --all-targets -- -D warnings
cargo fmt --all -- --check
scripts/check-file-size.sh                     # source files stay under 600 lines
scripts/test-env.sh down
```

Without `TEST_DATABASE_URL`, integration tests return early; with
`LLM_IT_REQUIRED=1` (as in CI) a missing database fails them instead.

What the tests cover:

- `src/**` unit tests: routing order, circuit breaker, fallback policy, budget
  math, hashing, config parsing, provider adapters, metrics.
- `tests/contract_fixtures.rs`: error-class and input-hash vectors, and the
  check that every proto field is classified as hashed or excluded.
- `tests/gateway_sync.rs`, `gateway_async.rs`, `job_queue.rs`: the API and the
  queue against a real Postgres, with mock providers.
- `tests/gateway_money.rs`, `gateway_limits.rs`: reservations, the ledger,
  reconciliation and daily quotas.
- `tests/gateway_fencing.rs`, `gateway_takeover.rs`, `gateway_bookkeeping.rs`:
  lease expiry, takeover by another replica, and injected failures of the
  bookkeeping writes (`tests/support/faults.rs`).
- `tests/gateway_security.rs`: authentication and caller isolation.

## API

`proto/llmgw/v1/gateway.proto`:

| RPC | Purpose |
|---|---|
| `Run` | Sync: execute and return the answer. |
| `Submit` | Async: store the request and its job, return `QUEUED`. |
| `Get` | State or result by `request_id`; `wait_ms` long-polls up to 30 s. |
| `Cancel` | Cancel one request. |
| `CancelSubject` | Cancel every open request about a subject (admin callers). |

Errors use plain gRPC codes: `ALREADY_EXISTS` for a reused id with other
input, `INVALID_ARGUMENT` for malformed metadata, `FAILED_PRECONDITION` for an
operation with no enabled route (nothing was stored, nothing ran),
`UNAVAILABLE` for a dependency that is down (retry with the same id),
`UNAUTHENTICATED` and `PERMISSION_DENIED` for auth.

## Limits and cuts

- **No streaming.** `Run` returns a complete answer. Streaming interacts with
  budgets, fallback and replay in ways this project does not attempt.
- **Three fixed routes.** Adding a fourth means a migration and an enum
  variant. That is intentional (see above) but it is a limit.
- **Postgres is the queue.** Fine for LLM-call volumes. Not a Kafka
  replacement.
- **Bearer tokens only.** No mTLS, no token rotation API; tokens come from the
  environment.
- **Cost estimates are approximate until settled.** The estimate prices the
  prompt as fresh input plus the step's `max_tokens` of output; the ledger holds the real figure
  once the provider reports usage, or an estimated row if it never does.
- **No per-tenant budgets in the schema.** Budgets are per provider and
  channel. Per-tenant spend is reported (`tenant_spend_daily`) but not capped.
  The mechanism extends naturally, the demo does not ship it.

## Layout

```
proto/llmgw/v1/      gRPC contract; proto/fixtures/ holds contract vectors
migrations/          one embedded schema migration (schema `ai`)
seed/demo.sql        the demo rule set, budgets and prices
src/                 domain, application, infrastructure, interface, bootstrap
tests/               integration and contract tests; tests/support is the harness
examples/            demo_client: a walk through the API
scripts/             test database, fixture generators, file-size check
```

## License

Not chosen yet; see `LICENSE.TODO`.
