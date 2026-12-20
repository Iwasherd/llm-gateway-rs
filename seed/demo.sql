-- A small demo configuration: three operations, made-up budgets and prices.
-- Idempotent; safe to apply on every start of a demo deployment.

INSERT INTO ai.operation_rules
  (operation, channel, priority, default_deadline_ms, max_deadline_ms,
   daily_subject_limit, daily_limit_route, fallback_on_invalid_output)
VALUES
  ('summarize',  'assistant', 'standard',    60000, 120000, NULL, NULL,      true),
  ('classify',   'pipeline',  'background', 120000, 300000, NULL, NULL,      true),
  ('chat_reply', 'assistant', 'interactive', 30000,  60000, 20,   'primary', true)
ON CONFLICT (operation) DO NOTHING;

-- Every operation tries the large model first and falls back down the list.
INSERT INTO ai.route_steps
  (operation, position, route, enabled, model, max_tokens, allow_images,
   min_remaining_ms, timeout_ms, cache_ttl)
VALUES
  ('summarize',  1, 'primary',   true, 'demo-large',  2000, true,  5000, 40000, '5m'),
  ('summarize',  2, 'secondary', true, 'demo-medium', 2000, false, 5000, 40000, '5m'),
  ('summarize',  3, 'local',     true, 'demo-local',  1000, false, 3000, NULL,  '5m'),
  ('classify',   1, 'secondary', true, 'demo-medium',  300, false, 3000, 30000, '5m'),
  ('classify',   2, 'local',     true, 'demo-local',   300, false, 3000, NULL,  '5m'),
  ('chat_reply', 1, 'primary',   true, 'demo-large',  1500, false, 4000, 30000, '5m'),
  ('chat_reply', 2, 'secondary', true, 'demo-medium', 1500, false, 4000, 30000, '5m')
ON CONFLICT (operation, position) DO NOTHING;

INSERT INTO ai.budgets (provider, scope_kind, scope_key, label, period, cap_micro_usd)
VALUES
  ('primary',   'global',    'primary',   'Primary total',        'month', 50000000),
  ('primary',   'channel',   'assistant', 'Primary, assistant',   'month', 30000000),
  ('primary',   'remainder', 'other',     'Primary, the rest',    'month', 10000000),
  ('secondary', 'global',    'secondary', 'Secondary total',      'month', 20000000),
  ('secondary', 'remainder', 'other',     'Secondary, the rest',  'month', 20000000)
ON CONFLICT (provider, scope_kind, scope_key) DO NOTHING;

INSERT INTO ai.model_prices
  (provider, model, effective_from, input_usd_per_mtok, cache_read_usd_per_mtok,
   cache_write_5m_usd_per_mtok, cache_write_1h_usd_per_mtok, output_usd_per_mtok,
   pricing_version)
VALUES
  ('primary',   'demo-large',  '2020-01-01', 3.0000, 0.3000, 3.7500, 6.0000, 15.0000, 'demo-1'),
  ('secondary', 'demo-medium', '2020-01-01', 0.5000, 0.0500, 0.6250, 1.0000,  2.0000, 'demo-1'),
  ('local',     'demo-local',  '2020-01-01', 0.0000, 0.0000, 0.0000, 0.0000,  0.0000, 'demo-1')
ON CONFLICT (provider, model, effective_from) DO NOTHING;
