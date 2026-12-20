//! Database faults for the integration tests: row triggers (created by the
//! admin role) that fail or slow down the gateway's writes.

use super::Harness;

/// Makes the matching row writes fail: the first `times` of them, or all.
/// `query_like` narrows it to one statement (a `LIKE` on `current_query()`).
pub async fn fail_writes(
    h: &Harness,
    name: &str,
    target: (&str, &str),
    when: &str,
    query_like: Option<&str>,
    times: Option<i64>,
) {
    let (table, event) = target;
    let limit = times.unwrap_or(i64::MAX);
    let query = query_like
        .map(|q| format!("AND current_query() LIKE '{q}'"))
        .unwrap_or_default();
    h.sql(&format!(
        "CREATE SEQUENCE public.test_fail_{name}; \
         CREATE FUNCTION public.test_fail_{name}() RETURNS trigger LANGUAGE plpgsql \
           SECURITY DEFINER AS $$ BEGIN \
             IF true {query} AND nextval('public.test_fail_{name}') <= {limit} THEN \
               RAISE EXCEPTION 'blocked by the test ({name})'; \
             END IF; RETURN NEW; END $$; \
         CREATE TRIGGER test_fail_{name} BEFORE {event} ON {table} FOR EACH ROW \
           WHEN ({when}) EXECUTE FUNCTION public.test_fail_{name}();"
    ))
    .await;
}

/// How often the `fail_writes` trigger `name` matched (failed or not).
pub async fn matched(h: &Harness, name: &str) -> i64 {
    h.scalar_i64(&format!(
        "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM public.test_fail_{name}"
    ))
    .await
}

/// Drops every `fail_writes` trigger (also those a panicked test left).
pub async fn clear_failures(h: &Harness) {
    h.sql(
        "DO $$ DECLARE t record; BEGIN \
           FOR t IN SELECT tgname, tgrelid::regclass AS rel FROM pg_trigger \
             WHERE tgname LIKE 'test_fail_%' LOOP \
             EXECUTE format('DROP TRIGGER %I ON %s', t.tgname, t.rel); \
           END LOOP; \
           FOR t IN SELECT p.oid::regprocedure AS f FROM pg_proc p \
             WHERE p.proname LIKE 'test_fail_%' LOOP \
             EXECUTE format('DROP FUNCTION %s', t.f); \
           END LOOP; \
           FOR t IN SELECT c.relname FROM pg_class c \
             WHERE c.relkind = 'S' AND c.relname LIKE 'test_fail_%' LOOP \
             EXECUTE format('DROP SEQUENCE public.%I', t.relname); \
           END LOOP; END $$;",
    )
    .await;
}

/// Makes the matching row writes of `table` (`event`, e.g. "INSERT") sleep
/// `seconds` first.
pub async fn slow_writes(h: &Harness, name: &str, target: (&str, &str), seconds: f64) {
    let (table, event) = target;
    h.sql(&format!(
        "CREATE FUNCTION public.test_fail_{name}() RETURNS trigger LANGUAGE plpgsql \
           SECURITY DEFINER AS $$ BEGIN PERFORM pg_sleep({seconds}); RETURN NEW; END $$; \
         CREATE TRIGGER test_fail_{name} BEFORE {event} ON {table} FOR EACH ROW \
           EXECUTE FUNCTION public.test_fail_{name}();"
    ))
    .await;
}

pub fn bookkeeping_failures(h: &Harness, write: &str) -> u64 {
    let text = h.metrics.encode();
    let prefix = format!("llm_gateway_bookkeeping_failures_total{{write=\"{write}\"}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .map(|n| n.trim().parse().unwrap())
        .unwrap_or(0)
}
