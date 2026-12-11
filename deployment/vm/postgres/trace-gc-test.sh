#!/usr/bin/env bash
# Test for trace-gc.sql, in a throwaway Postgres container. Fills the trace tables with
# random history, then checks that everything the app reads is identical before and after
# the cleanup: each handler's newest 10 traces as the editor queries them (routes with
# wildcards too), each function's newest 10, the function results of all of those, and
# each cron's latest run. Also checks the dry run deletes nothing and a real run deletes a lot.
#   deployment/vm/postgres/trace-gc-test.sh
set -euo pipefail
cd "$(dirname "$0")"
name=trace-gc-test-$$
docker run -d --rm --name "$name" -e POSTGRES_PASSWORD=x postgres:16 > /dev/null
trap 'docker rm -f "$name" > /dev/null' EXIT
psql_() { docker exec -i "$name" psql -U postgres -v ON_ERROR_STOP=1 -qtA "$@"; }
until psql_ -c 'select 1' > /dev/null 2>&1; do sleep 0.5; done

psql_ > /dev/null <<'SQL'
-- the tables as the migrations create them (backend/migrations), with their indexes
CREATE TABLE canvases (id uuid PRIMARY KEY);
CREATE TABLE stored_events_v2 (canvas_id uuid REFERENCES canvases(id) NOT NULL, module text NOT NULL,
  path text NOT NULL, modifier text NOT NULL, timestamp timestamptz NOT NULL, value text NOT NULL,
  trace_id uuid NOT NULL);
CREATE INDEX ON stored_events_v2 (canvas_id, module, path, modifier, timestamp DESC);
CREATE INDEX ON stored_events_v2 (canvas_id, trace_id);
CREATE TABLE function_arguments (canvas_id uuid REFERENCES canvases(id) NOT NULL, tlid bigint NOT NULL,
  timestamp timestamptz NOT NULL, arguments_json text NOT NULL, trace_id uuid NOT NULL);
CREATE INDEX ON function_arguments (canvas_id, tlid, timestamp DESC);
CREATE INDEX ON function_arguments (canvas_id, tlid, trace_id);
CREATE TABLE function_results_v3 (canvas_id uuid REFERENCES canvases(id) NOT NULL, tlid bigint NOT NULL,
  fnname text NOT NULL, id bigint NOT NULL, hash text NOT NULL, timestamp timestamptz NOT NULL,
  value text NOT NULL, trace_id uuid NOT NULL, hash_version integer);
CREATE INDEX ON function_results_v3 (canvas_id, trace_id, tlid, timestamp DESC);
CREATE TABLE cron_records (id serial PRIMARY KEY, tlid bigint NOT NULL,
  canvas_id uuid REFERENCES canvases(id) NOT NULL, ran_at timestamp NOT NULL DEFAULT now());
CREATE INDEX ON cron_records (tlid, canvas_id, id DESC);
CREATE INDEX ON cron_records (canvas_id);

SELECT setseed(0.42);
INSERT INTO canvases SELECT gen_random_uuid() FROM generate_series(1, 30);

-- Stored events over 60 days: HTTP paths that a wildcard route matches (/user/1 ... /user/20),
-- fixed HTTP paths, workers and crons. Some handlers busy, some with only a few old events.
INSERT INTO stored_events_v2
SELECT c.id, m.module, m.path, m.modifier,
       now() - random() * interval '60 days', 'v', gen_random_uuid()
FROM canvases c,
     LATERAL (SELECT * FROM (VALUES
        ('HTTP', '/user/' || (1 + floor(random() * 20))::int, 'GET'),
        ('HTTP', '/home', 'GET'),
        ('HTTP', '/home', 'POST'),
        ('WORKER', 'emailer', '_'),
        ('CRON', 'nightly', 'Daily')) v(module, path, modifier)) m,
     generate_series(1, (random() * 60)::int);
-- a handler whose events are all recent, and one with exactly 3 old ones
INSERT INTO stored_events_v2
SELECT c.id, 'HTTP', '/fresh', 'GET', now() - random() * interval '6 days', 'v', gen_random_uuid()
FROM canvases c, generate_series(1, 25);
INSERT INTO stored_events_v2
SELECT c.id, 'WORKER', 'rare', '_', now() - interval '30 days' - random() * interval '9 days', 'v', gen_random_uuid()
FROM canvases c, generate_series(1, 3);

-- function calls: per canvas, 3 functions, each trace with 1-3 argument rows
INSERT INTO function_arguments
SELECT c.id, f.tlid, t.ts + (k * interval '1 second'), '{}', t.trace_id
FROM canvases c, generate_series(1, 3) f(tlid),
     LATERAL (SELECT gen_random_uuid() trace_id, now() - random() * interval '60 days' ts
              FROM generate_series(1, (random() * 40)::int)) t,
     generate_series(1, 1 + (random() * 2)::int) k;

-- function results for handler traces and function traces, plus orphans (old and recent)
INSERT INTO function_results_v3
SELECT canvas_id, 7, 'Http::get', 1, 'h', timestamp, 'r', trace_id, 2 FROM stored_events_v2;
INSERT INTO function_results_v3
SELECT DISTINCT canvas_id, tlid, 'DB::set', 2, 'h', timestamp, 'r', trace_id, 2 FROM function_arguments;
INSERT INTO function_results_v3
SELECT c.id, 7, 'orphan', 3, 'h', now() - random() * interval '60 days', 'r', gen_random_uuid(), 2
FROM canvases c, generate_series(1, 20);

-- cron runs: 2 crons per canvas, every 15 minutes for 30 days (stored without zone, UTC)
INSERT INTO cron_records (tlid, canvas_id, ran_at)
SELECT t, c.id, (now() AT TIME ZONE 'UTC') - g * interval '15 minutes'
FROM canvases c, generate_series(1, 2) t, generate_series(0, 2880) g;

-- What the app reads, as one sorted text blob per check:
CREATE FUNCTION snapshot() RETURNS TABLE (what text, md5 text, n bigint) LANGUAGE sql AS $$
  -- editor: newest 10 per route (TraceInputs.loadEventIDs), incl. the wildcard route
  WITH routes(module, pattern, modifier) AS (VALUES
         ('HTTP', '/user/%', 'GET'), ('HTTP', '/home', 'GET'), ('HTTP', '/home', 'POST'),
         ('HTTP', '/fresh', 'GET'), ('WORKER', 'emailer', '_'), ('WORKER', 'rare', '_'),
         ('CRON', 'nightly', 'Daily')),
  handler_traces AS (
    SELECT c.id canvas_id, r.module, r.pattern, e.trace_id, e.path, e.timestamp, e.value
    FROM canvases c CROSS JOIN routes r,
         LATERAL (SELECT trace_id, path, timestamp, value FROM stored_events_v2 s
                  WHERE s.canvas_id = c.id AND s.module = r.module AND s.path LIKE r.pattern
                    AND s.modifier = r.modifier
                  ORDER BY timestamp DESC LIMIT 10) e),
  -- editor: newest 10 traces per function (TraceFunctionArguments.loadTraceIDs)
  fn_traces AS (
    SELECT f.canvas_id, f.tlid, q.trace_id
    FROM (SELECT DISTINCT canvas_id, tlid FROM function_arguments) f,
         LATERAL (SELECT trace_id FROM (
                    SELECT DISTINCT ON (trace_id) trace_id, timestamp FROM function_arguments a
                    WHERE a.canvas_id = f.canvas_id AND a.tlid = f.tlid
                    ORDER BY trace_id, timestamp DESC) x
                  ORDER BY timestamp DESC LIMIT 10) q),
  shown AS (SELECT canvas_id, trace_id FROM handler_traces
            UNION SELECT canvas_id, trace_id FROM fn_traces)
  SELECT 'handler traces', md5(string_agg(concat_ws('|', canvas_id, module, pattern, trace_id, path, timestamp, value), ',' ORDER BY canvas_id, module, pattern, timestamp, trace_id)), count(*) FROM handler_traces
  UNION ALL
  SELECT 'function traces', md5(string_agg(concat_ws('|', canvas_id, tlid, trace_id), ',' ORDER BY canvas_id, tlid, trace_id)), count(*) FROM fn_traces
  UNION ALL
  SELECT 'their function args', md5(string_agg(concat_ws('|', a.canvas_id, a.tlid, a.trace_id, a.timestamp), ',' ORDER BY a.canvas_id, a.tlid, a.trace_id, a.timestamp)), count(*)
    FROM function_arguments a JOIN fn_traces t USING (canvas_id, tlid, trace_id)
  UNION ALL
  SELECT 'their function results', md5(string_agg(concat_ws('|', r.canvas_id, r.trace_id, r.tlid, r.fnname, r.timestamp), ',' ORDER BY r.canvas_id, r.trace_id, r.tlid, r.fnname, r.timestamp)), count(*)
    FROM function_results_v3 r JOIN shown USING (canvas_id, trace_id)
  UNION ALL
  -- cron checker: latest run per cron (Cron.fs)
  SELECT 'latest cron runs', md5(string_agg(concat_ws('|', canvas_id, tlid, ran_at), ',' ORDER BY canvas_id, tlid)), count(*)
    FROM (SELECT DISTINCT ON (canvas_id, tlid) canvas_id, tlid, ran_at FROM cron_records
          ORDER BY canvas_id, tlid, id DESC) l
  UNION ALL
  -- and nothing from the last 7 days goes (cron ran_at is UTC without zone)
  SELECT 'last 7 days', md5(string_agg(x, ',' ORDER BY x)), count(*) FROM (
    SELECT concat_ws('|', 'e', trace_id) x FROM stored_events_v2 WHERE timestamp >= now() - interval '7 days' + interval '1 minute'
    UNION ALL SELECT concat_ws('|', 'a', trace_id, timestamp) FROM function_arguments WHERE timestamp >= now() - interval '7 days' + interval '1 minute'
    UNION ALL SELECT concat_ws('|', 'r', trace_id, fnname) FROM function_results_v3 WHERE timestamp >= now() - interval '7 days' + interval '1 minute'
    UNION ALL SELECT concat_ws('|', 'c', id) FROM cron_records WHERE ran_at >= (now() AT TIME ZONE 'UTC') - interval '7 days' + interval '1 minute') r
$$;
CREATE FUNCTION totals() RETURNS text LANGUAGE sql AS $$
  SELECT concat_ws(' ', (SELECT count(*) FROM stored_events_v2), (SELECT count(*) FROM function_arguments),
                        (SELECT count(*) FROM function_results_v3), (SELECT count(*) FROM cron_records)) $$;
SQL

before=$(psql_ -c "SELECT * FROM snapshot()")
totals0=$(psql_ -c "SELECT totals()")
echo "rows before (events args results crons): $totals0"

echo "-- dry run"
psql_ -v delete=n -v days=7 -v keep=10 < trace-gc.sql 2>&1 | sed 's/^psql:<stdin>:[0-9]*: NOTICE:  /   /'
[[ $(psql_ -c "SELECT totals()") == "$totals0" ]] || { echo "FAIL: dry run deleted rows"; exit 1; }

echo "-- refuses a looser rule"
if psql_ -v delete=y -v days=3 -v keep=10 < trace-gc.sql > /dev/null 2>&1; then echo "FAIL: ran with days=3"; exit 1; fi
if psql_ -v delete=y -v days=7 -v keep=5 < trace-gc.sql > /dev/null 2>&1; then echo "FAIL: ran with keep=5"; exit 1; fi
[[ $(psql_ -c "SELECT totals()") == "$totals0" ]] || { echo "FAIL: refused run deleted rows"; exit 1; }

echo "-- real run"
psql_ -v delete=y -v days=7 -v keep=10 < trace-gc.sql 2>&1 | sed 's/^psql:<stdin>:[0-9]*: NOTICE:  /   /'
after=$(psql_ -c "SELECT * FROM snapshot()")
totals1=$(psql_ -c "SELECT totals()")
echo "rows after  (events args results crons): $totals1"

if [[ "$before" != "$after" ]]; then
  echo "FAIL: what the app reads changed"; diff <(echo "$before") <(echo "$after"); exit 1
fi
echo "$after" | awk -F'|' '{printf "   unchanged: %-24s %s rows\n", $1, $3}'
read -r e0 a0 r0 c0 <<< "$totals0"; read -r e1 a1 r1 c1 <<< "$totals1"
for pair in "$e0 $e1 stored_events_v2" "$a0 $a1 function_arguments" "$r0 $r1 function_results_v3" "$c0 $c1 cron_records"; do
  read -r x y t <<< "$pair"
  ((y < x)) || { echo "FAIL: nothing deleted from $t"; exit 1; }
done

echo "PASS"
