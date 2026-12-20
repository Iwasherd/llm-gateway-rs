-- Schema of the LLM gateway. One migration, embedded in the binary
-- (`sqlx::migrate!`) and applied at start-up.
--
-- Vocabularies in the CHECK constraints are the exact strings of the Rust
-- enums (`domain::route`, `domain::request`, `domain::rules`). A unit test in
-- `tests/schema_vocabulary.rs` keeps them from drifting.

CREATE SCHEMA IF NOT EXISTS ai;

-- 1. Routing configuration. Every change bumps ai.config_version, which the
-- gateway polls and reloads from when it moves.

CREATE TABLE ai.operation_rules (
  operation TEXT PRIMARY KEY CHECK (operation ~ '^[a-z0-9_]{1,100}$'),
  -- The budget channel: spend of this operation counts against the channel's
  -- budget row, or the shared remainder when the channel has none.
  channel TEXT NOT NULL CHECK (channel ~ '^[a-z0-9_]{1,40}$'),
  priority TEXT NOT NULL CHECK (priority IN ('interactive', 'standard', 'background', 'bulk')),
  default_deadline_ms INTEGER NOT NULL CHECK (default_deadline_ms BETWEEN 1000 AND 600000),
  max_deadline_ms INTEGER NOT NULL CHECK (max_deadline_ms BETWEEN 1000 AND 600000),
  -- Successful replies per subject and UTC day on `daily_limit_route`; a plan
  -- in the request may override the number.
  daily_subject_limit INTEGER CHECK (daily_subject_limit IS NULL OR daily_subject_limit >= 0),
  daily_limit_route TEXT CHECK (daily_limit_route IS NULL OR daily_limit_route IN ('primary', 'secondary')),
  fallback_on_invalid_output BOOLEAN NOT NULL DEFAULT true,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (default_deadline_ms <= max_deadline_ms),
  CHECK ((daily_subject_limit IS NULL) = (daily_limit_route IS NULL))
);

CREATE TABLE ai.route_steps (
  operation TEXT NOT NULL REFERENCES ai.operation_rules(operation) ON DELETE CASCADE,
  position SMALLINT NOT NULL CHECK (position BETWEEN 1 AND 10),
  route TEXT NOT NULL CHECK (route IN ('primary', 'secondary', 'local')),
  enabled BOOLEAN NOT NULL DEFAULT false,
  model TEXT NOT NULL CHECK (length(model) BETWEEN 1 AND 100),
  max_tokens INTEGER NOT NULL CHECK (max_tokens BETWEEN 1 AND 128000),
  allow_images BOOLEAN NOT NULL DEFAULT false,
  -- A step is skipped with `deadline` when less than this remains.
  min_remaining_ms INTEGER NOT NULL CHECK (min_remaining_ms BETWEEN 0 AND 600000),
  -- Attempt cap below the remaining time; NULL means the remaining time.
  timeout_ms INTEGER CHECK (timeout_ms IS NULL OR timeout_ms BETWEEN 1000 AND 600000),
  cache_ttl TEXT NOT NULL DEFAULT '5m' CHECK (cache_ttl IN ('5m', '1h')),
  PRIMARY KEY (operation, position),
  UNIQUE (operation, route)
);

CREATE TABLE ai.budgets (
  provider TEXT NOT NULL CHECK (provider IN ('primary', 'secondary')),
  -- global: the provider total; channel: one channel's cap; remainder: one
  -- shared cap for every channel without its own row (scope_key 'other').
  scope_kind TEXT NOT NULL CHECK (scope_kind IN ('global', 'channel', 'remainder')),
  scope_key TEXT NOT NULL CHECK (scope_key ~ '^[a-z0-9_]{1,40}$'),
  label TEXT NOT NULL CHECK (length(label) BETWEEN 1 AND 80),
  -- A UTC calendar month or a UTC day.
  period TEXT NOT NULL CHECK (period IN ('month', 'day')),
  cap_micro_usd BIGINT NOT NULL CHECK (cap_micro_usd >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (provider, scope_kind, scope_key),
  CHECK (scope_kind <> 'global' OR scope_key = provider),
  CHECK (scope_kind <> 'remainder' OR scope_key = 'other'),
  -- The channel named 'other' spends from the remainder, never its own row.
  CHECK (scope_kind <> 'channel' OR scope_key <> 'other')
);

-- Prices per million tokens. `long_*` is the band that applies to the whole
-- call once the prompt (all input tokens) exceeds `long_prompt_above`.
CREATE TABLE ai.model_prices (
  provider TEXT NOT NULL CHECK (provider IN ('primary', 'secondary', 'local')),
  model TEXT NOT NULL CHECK (length(model) BETWEEN 1 AND 100),
  effective_from DATE NOT NULL,
  input_usd_per_mtok NUMERIC(10, 4) NOT NULL CHECK (input_usd_per_mtok >= 0),
  cache_read_usd_per_mtok NUMERIC(10, 4) NOT NULL CHECK (cache_read_usd_per_mtok >= 0),
  cache_write_5m_usd_per_mtok NUMERIC(10, 4) NOT NULL CHECK (cache_write_5m_usd_per_mtok >= 0),
  cache_write_1h_usd_per_mtok NUMERIC(10, 4) NOT NULL CHECK (cache_write_1h_usd_per_mtok >= 0),
  output_usd_per_mtok NUMERIC(10, 4) NOT NULL CHECK (output_usd_per_mtok >= 0),
  long_prompt_above INTEGER CHECK (long_prompt_above IS NULL OR long_prompt_above > 0),
  long_input_usd_per_mtok NUMERIC(10, 4),
  long_output_usd_per_mtok NUMERIC(10, 4),
  pricing_version TEXT NOT NULL CHECK (length(pricing_version) BETWEEN 1 AND 60),
  PRIMARY KEY (provider, model, effective_from),
  CHECK ((long_prompt_above IS NULL) = (long_input_usd_per_mtok IS NULL)
     AND (long_prompt_above IS NULL) = (long_output_usd_per_mtok IS NULL))
);

-- One row, bumped by a statement trigger on every config table.
CREATE TABLE ai.config_version (
  singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
  version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
  changed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO ai.config_version (singleton) VALUES (true);

CREATE FUNCTION ai.bump_config_version()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
  UPDATE ai.config_version SET version = version + 1, changed_at = now() WHERE singleton;
  RETURN NULL;
END
$$;

CREATE TRIGGER operation_rules_bump_config
  AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON ai.operation_rules
  FOR EACH STATEMENT EXECUTE FUNCTION ai.bump_config_version();
CREATE TRIGGER route_steps_bump_config
  AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON ai.route_steps
  FOR EACH STATEMENT EXECUTE FUNCTION ai.bump_config_version();
CREATE TRIGGER budgets_bump_config
  AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON ai.budgets
  FOR EACH STATEMENT EXECUTE FUNCTION ai.bump_config_version();
CREATE TRIGGER model_prices_bump_config
  AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON ai.model_prices
  FOR EACH STATEMENT EXECUTE FUNCTION ai.bump_config_version();

-- The budget scope key a provider's spend in a channel counts against: the
-- channel when it has its own budget row, otherwise the remainder 'other'.
-- Shared by the spend trigger and the gateway, so the two never disagree.
CREATE FUNCTION ai.budget_scope_key(provider TEXT, channel TEXT)
RETURNS TEXT
LANGUAGE sql
STABLE
PARALLEL SAFE
SET search_path = pg_catalog, pg_temp
AS $$
  SELECT COALESCE((
    SELECT budget.scope_key FROM ai.budgets budget
     WHERE budget.provider = $1 AND budget.scope_kind = 'channel' AND budget.scope_key = $2
  ), 'other')
$$;

-- 2. Budgets at run time. ai.spend_totals is maintained by the trigger on
-- ai.usage_events below; nobody writes it directly.

CREATE TABLE ai.spend_totals (
  -- The UTC day. A monthly budget sums the days of its month, so a budget's
  -- period can change without losing what was already spent.
  period_start DATE NOT NULL,
  provider TEXT NOT NULL CHECK (provider IN ('primary', 'secondary')),
  scope_kind TEXT NOT NULL CHECK (scope_kind IN ('global', 'channel', 'remainder')),
  scope_key TEXT NOT NULL,
  spent_micro_usd BIGINT NOT NULL DEFAULT 0 CHECK (spent_micro_usd >= 0),
  calls BIGINT NOT NULL DEFAULT 0 CHECK (calls >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (period_start, provider, scope_kind, scope_key)
);

-- A hold on the budget for one attempt: the estimate counts until the
-- attempt's usage row exists. No foreign key on purpose: a reservation must
-- outlive its request's retention until the reconciler has billed it.
CREATE TABLE ai.spend_reservations (
  request_id UUID NOT NULL,
  attempt SMALLINT NOT NULL CHECK (attempt >= 1),
  provider TEXT NOT NULL CHECK (provider IN ('primary', 'secondary')),
  period_start DATE NOT NULL,
  operation TEXT NOT NULL,
  channel TEXT NOT NULL,
  est_micro_usd BIGINT NOT NULL CHECK (est_micro_usd >= 0),
  expires_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (request_id, attempt)
);
CREATE INDEX spend_reservations_expires_idx ON ai.spend_reservations (expires_at);

CREATE TABLE ai.daily_counters (
  counter_key TEXT NOT NULL CHECK (length(counter_key) BETWEEN 1 AND 120),
  subject_id UUID NOT NULL,
  day DATE NOT NULL,
  used INTEGER NOT NULL DEFAULT 0 CHECK (used >= 0),
  PRIMARY KEY (counter_key, subject_id, day)
);

-- One claim per request: held while the attempt runs, used when it answered,
-- released when it did not. Released exactly once.
CREATE TABLE ai.daily_counter_claims (
  request_id UUID PRIMARY KEY,
  counter_key TEXT NOT NULL,
  subject_id UUID NOT NULL,
  day DATE NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('held', 'used', 'released')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  FOREIGN KEY (counter_key, subject_id, day)
    REFERENCES ai.daily_counters (counter_key, subject_id, day) ON DELETE CASCADE
);

-- 3. Requests. The durable record of idempotency, leases, Get and Cancel.

CREATE TABLE ai.requests (
  id UUID PRIMARY KEY,
  caller TEXT NOT NULL CHECK (length(caller) BETWEEN 1 AND 100),
  mode TEXT NOT NULL CHECK (mode IN ('sync', 'async')),
  operation TEXT NOT NULL CHECK (operation ~ '^[a-z0-9_]{1,100}$'),
  channel TEXT NOT NULL CHECK (length(channel) BETWEEN 1 AND 40),
  priority TEXT NOT NULL CHECK (priority IN ('interactive', 'standard', 'background', 'bulk')),
  state TEXT NOT NULL CHECK (state IN ('queued', 'running', 'completed', 'failed', 'cancelled')),
  input_hash TEXT NOT NULL CHECK (input_hash ~ '^sha256:[0-9a-f]{64}$'),
  -- RequestMeta without prompt text.
  meta JSONB NOT NULL,
  subject_ids UUID[] NOT NULL DEFAULT '{}',
  sticky_key TEXT CHECK (sticky_key IS NULL OR length(sticky_key) BETWEEN 1 AND 200),
  deadline_at TIMESTAMPTZ NOT NULL,
  admitted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- The sync holder, or the async worker that took the job.
  lease_owner TEXT CHECK (lease_owner IS NULL OR length(lease_owner) BETWEEN 1 AND 200),
  lease_until TIMESTAMPTZ,
  attempts SMALLINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  cancel_requested BOOLEAN NOT NULL DEFAULT false,
  version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1)
);
-- The recovery sweep: open requests past their deadline.
CREATE INDEX requests_open_deadline_idx
  ON ai.requests (deadline_at) WHERE state IN ('queued', 'running');
-- CancelSubject: open requests about a subject.
CREATE INDEX requests_open_subjects_idx
  ON ai.requests USING gin (subject_ids) WHERE state IN ('queued', 'running');
CREATE INDEX requests_admitted_idx ON ai.requests (admitted_at);

CREATE TABLE ai.request_attempts (
  request_id UUID NOT NULL REFERENCES ai.requests(id) ON DELETE CASCADE,
  attempt SMALLINT NOT NULL CHECK (attempt >= 1),
  route TEXT NOT NULL CHECK (route IN ('primary', 'secondary', 'local')),
  provider TEXT NOT NULL CHECK (length(provider) BETWEEN 1 AND 40),
  model TEXT NOT NULL CHECK (length(model) BETWEEN 1 AND 100),
  started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ,
  outcome TEXT CHECK (outcome IS NULL OR outcome IN ('ok', 'error', 'lost')),
  error_class TEXT CHECK (error_class IS NULL OR error_class IN (
    'timeout', 'http_5xx', 'overloaded', 'rate_limited', 'auth', 'credit_exhausted', 'network',
    'invalid_output', 'empty_reply', 'model_mismatch', 'refusal', 'invalid_request', 'cancelled',
    'internal', 'provider_rejected'
  )),
  fallback_reason TEXT CHECK (fallback_reason IS NULL OR fallback_reason IN (
    'budget', 'daily_limit', 'outage', 'timeout', 'invalid_output', 'deadline',
    'images_unsupported', 'sticky'
  )),
  PRIMARY KEY (request_id, attempt),
  CHECK ((finished_at IS NULL) = (outcome IS NULL))
);
-- The reconciler of lost attempts.
CREATE INDEX request_attempts_unfinished_idx
  ON ai.request_attempts (started_at) WHERE finished_at IS NULL;

-- Why a route step was not tried (first match wins).
CREATE TABLE ai.request_skips (
  request_id UUID NOT NULL REFERENCES ai.requests(id) ON DELETE CASCADE,
  position SMALLINT NOT NULL CHECK (position BETWEEN 1 AND 10),
  route TEXT NOT NULL CHECK (route IN ('primary', 'secondary', 'local')),
  reason TEXT NOT NULL CHECK (reason IN (
    'deadline', 'images_unsupported', 'outage', 'budget', 'daily_limit'
  )),
  at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (request_id, route)
);

-- One result per request: read by Get and by idempotent replay.
CREATE TABLE ai.request_results (
  request_id UUID PRIMARY KEY REFERENCES ai.requests(id) ON DELETE CASCADE,
  outcome TEXT NOT NULL CHECK (outcome IN ('completed', 'failed', 'cancelled', 'refused')),
  answer JSONB,
  answer_text TEXT,
  route TEXT CHECK (route IS NULL OR route IN ('primary', 'secondary', 'local')),
  provider TEXT CHECK (provider IS NULL OR length(provider) BETWEEN 1 AND 40),
  model TEXT CHECK (model IS NULL OR length(model) BETWEEN 1 AND 100),
  usage JSONB,
  error_class TEXT CHECK (error_class IS NULL OR error_class IN (
    'timeout', 'http_5xx', 'overloaded', 'rate_limited', 'auth', 'credit_exhausted', 'network',
    'invalid_output', 'empty_reply', 'model_mismatch', 'refusal', 'invalid_request', 'cancelled',
    'internal', 'provider_rejected', 'all_routes_unavailable'
  )),
  -- A fixed operator sentence, never model output.
  error_message TEXT CHECK (error_message IS NULL OR length(error_message) <= 300),
  completed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  purged_at TIMESTAMPTZ,
  CHECK (purged_at IS NULL OR (answer IS NULL AND answer_text IS NULL))
);

-- One route per conversation turn (a short TTL).
CREATE TABLE ai.sticky_routes (
  sticky_key TEXT PRIMARY KEY CHECK (length(sticky_key) BETWEEN 1 AND 200),
  route TEXT NOT NULL CHECK (route IN ('primary', 'secondary', 'local')),
  provider TEXT NOT NULL CHECK (length(provider) BETWEEN 1 AND 40),
  expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX sticky_routes_expires_idx ON ai.sticky_routes (expires_at);

-- Circuit breakers, one per route.
CREATE TABLE ai.provider_health (
  target TEXT PRIMARY KEY CHECK (target IN ('primary', 'secondary', 'local')),
  -- A provider adapter is bound to the route on this deployment.
  configured BOOLEAN NOT NULL DEFAULT false,
  state TEXT NOT NULL DEFAULT 'closed' CHECK (state IN ('closed', 'open', 'half_open')),
  failures SMALLINT NOT NULL DEFAULT 0 CHECK (failures >= 0),
  window_started_at TIMESTAMPTZ,
  open_until TIMESTAMPTZ,
  probe_token UUID,
  probe_until TIMESTAMPTZ,
  last_error_class TEXT CHECK (last_error_class IS NULL OR length(last_error_class) BETWEEN 1 AND 40),
  changed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
  CHECK (state <> 'open' OR open_until IS NOT NULL)
);
INSERT INTO ai.provider_health (target) VALUES ('primary'), ('secondary'), ('local');

-- 4. The job queue of async requests. The row is inserted in the same
-- transaction as its request.

CREATE TABLE ai.jobs (
  request_id UUID PRIMARY KEY REFERENCES ai.requests(id) ON DELETE CASCADE,
  priority TEXT NOT NULL CHECK (priority IN ('interactive', 'standard', 'background', 'bulk')),
  -- The `AsyncJob` protobuf: request meta and prompt input.
  body BYTEA NOT NULL,
  deadline_at TIMESTAMPTZ NOT NULL,
  enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- A claim pushes this forward (the visibility timeout); a release sets it
  -- to the retry time.
  visible_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  deliveries INTEGER NOT NULL DEFAULT 0 CHECK (deliveries >= 0)
);
CREATE INDEX jobs_lane_idx ON ai.jobs (priority, visible_at, enqueued_at);
CREATE INDEX jobs_deadline_idx ON ai.jobs (deadline_at);

-- 5. The usage ledger: one row per attempt that reached a provider. Append
-- only; (request_id, attempt) is unique so the write is idempotent.

CREATE TABLE ai.usage_events (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  request_id UUID NOT NULL,
  attempt SMALLINT NOT NULL CHECK (attempt >= 1),
  operation TEXT NOT NULL,
  channel TEXT NOT NULL,
  route TEXT NOT NULL CHECK (route IN ('primary', 'secondary', 'local')),
  provider TEXT NOT NULL,
  model TEXT NOT NULL,
  tenant_id UUID,
  subject_id UUID,
  fallback_reason TEXT CHECK (fallback_reason IS NULL OR fallback_reason IN (
    'budget', 'daily_limit', 'outage', 'timeout', 'invalid_output', 'deadline',
    'images_unsupported', 'sticky'
  )),
  outcome TEXT NOT NULL CHECK (outcome IN ('ok', 'error', 'lost')),
  error_class TEXT CHECK (error_class IS NULL OR error_class IN (
    'timeout', 'http_5xx', 'overloaded', 'rate_limited', 'auth', 'credit_exhausted', 'network',
    'invalid_output', 'empty_reply', 'model_mismatch', 'refusal', 'invalid_request', 'cancelled',
    'internal', 'provider_rejected'
  )),
  usage_reported BOOLEAN NOT NULL DEFAULT false,
  input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
  cache_read_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cache_read_tokens >= 0),
  cache_write_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cache_write_tokens >= 0),
  output_tokens BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
  reasoning_tokens BIGINT NOT NULL DEFAULT 0 CHECK (reasoning_tokens >= 0),
  -- NULL for a free route and for an unpriced error.
  cost_micro_usd BIGINT CHECK (cost_micro_usd IS NULL OR cost_micro_usd >= 0),
  -- billed: from the provider response; estimated: a lost or unpriced
  -- attempt, priced by the reconciler; free: nothing was spent.
  cost_basis TEXT NOT NULL CHECK (cost_basis IN ('billed', 'estimated', 'free')),
  pricing_version TEXT,
  stop_reason TEXT CHECK (stop_reason IS NULL OR length(stop_reason) BETWEEN 1 AND 40),
  latency_ms INTEGER NOT NULL DEFAULT 0 CHECK (latency_ms >= 0),
  queue_ms INTEGER NOT NULL DEFAULT 0 CHECK (queue_ms >= 0),
  prompt_version TEXT NOT NULL DEFAULT '',
  UNIQUE (request_id, attempt)
);
CREATE INDEX usage_events_created_idx ON ai.usage_events (created_at);
CREATE INDEX usage_events_tenant_idx ON ai.usage_events (tenant_id, created_at) WHERE tenant_id IS NOT NULL;

-- Spend rollup: every priced row on a paid route adds to the UTC day's total
-- of the provider (global) and of the row's channel when it has its own
-- budget, otherwise of the shared remainder. The row and its spend commit in
-- one statement, so the budget never sees one without the other.
CREATE FUNCTION ai.ledger_spend_rollup()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  spend_scope TEXT;
BEGIN
  IF NEW.cost_micro_usd IS NULL OR NEW.route NOT IN ('primary', 'secondary') THEN
    RETURN NULL;
  END IF;
  spend_scope := ai.budget_scope_key(NEW.route, NEW.channel);
  INSERT INTO ai.spend_totals AS total
    (period_start, provider, scope_kind, scope_key, spent_micro_usd, calls)
  VALUES
    ((NEW.created_at AT TIME ZONE 'UTC')::date, NEW.route, 'global', NEW.route,
     NEW.cost_micro_usd, 1),
    ((NEW.created_at AT TIME ZONE 'UTC')::date, NEW.route,
     CASE WHEN spend_scope = 'other' THEN 'remainder' ELSE 'channel' END,
     spend_scope, NEW.cost_micro_usd, 1)
  ON CONFLICT (period_start, provider, scope_kind, scope_key) DO UPDATE
    SET spent_micro_usd = total.spent_micro_usd + EXCLUDED.spent_micro_usd,
        calls = total.calls + 1,
        updated_at = now();
  RETURN NULL;
END
$$;

CREATE TRIGGER usage_events_spend_rollup
  AFTER INSERT ON ai.usage_events
  FOR EACH ROW EXECUTE FUNCTION ai.ledger_spend_rollup();

-- Spend per tenant and UTC day, for dashboards and chargeback.
CREATE VIEW ai.tenant_spend_daily AS
SELECT (created_at AT TIME ZONE 'UTC')::date AS day,
       tenant_id, operation, route,
       count(*) AS calls,
       COALESCE(sum(cost_micro_usd), 0)::bigint AS cost_micro_usd,
       COALESCE(sum(input_tokens), 0)::bigint AS input_tokens,
       COALESCE(sum(output_tokens), 0)::bigint AS output_tokens
FROM ai.usage_events
GROUP BY 1, 2, 3, 4;
