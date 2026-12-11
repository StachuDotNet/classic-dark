-- Trace cleanup (run by host/trace-gc.sh; see OPERATIONS.md "Trace cleanup").
--
-- The rule: anything from the last 7 days stays, and so does each handler's and each
-- function's newest 10 traces, however old. Everything else goes.
--
-- What the app reads, and why this keeps all of it:
-- - The editor shows a handler's newest 10 stored events matching its route
--   (TraceInputs.loadEventIDs). We keep the newest 10 per exact (module, path, modifier),
--   a superset: an HTTP route matching many paths keeps 10 per path.
-- - A function's traces are its newest 10 trace_ids in function_arguments
--   (TraceFunctionArguments.loadTraceIDs). We keep the newest 10 per tlid.
-- - function_results_v3 rows are looked up by trace_id, so they stay while any stored
--   event or function argument with their trace_id stays (or they're under 7 days old).
-- - The cron checker only reads each cron's latest cron_records row (Cron.fs). We keep
--   the newest 10 per cron.
-- - traces_v0 (Cloud Storage traces) and user_data are never touched.
--
-- One canvas per transaction, so locks, memory and WAL per step stay small, and a stop
-- part-way loses nothing. With gc.delete = 'n' every delete is rolled back: the counts are
-- exactly what a real run would delete.
--
-- Takes psql variables: delete (y/n), days (default 7), keep (default 10).

SET gc.delete = :'delete';
SET gc.days = :'days';
SET gc.keep = :'keep';

DO $gc$
DECLARE
  do_delete boolean := current_setting('gc.delete') = 'y';
  cutoff timestamptz := now() - make_interval(days => current_setting('gc.days')::int);
  keep int := current_setting('gc.keep')::int;
  c uuid;
  n bigint;
  ev bigint := 0; args bigint := 0; res bigint := 0; crons bigint := 0;
  started timestamptz := clock_timestamp();
BEGIN
  IF keep < 10 OR current_setting('gc.days')::int < 7 THEN
    RAISE EXCEPTION 'refusing: the agreed rule is at least 7 days and 10 traces';
  END IF;
  RAISE NOTICE 'trace-gc: % rows older than % (keeping newest % per handler/function/cron)',
    CASE WHEN do_delete THEN 'deleting' ELSE 'counting (dry run)' END, cutoff, keep;

  FOR c IN SELECT id FROM canvases ORDER BY id LOOP
    n := 0;

    -- stored events: per exact handler description, past the newest `keep`, and old
    DELETE FROM stored_events_v2 s
    USING (SELECT ctid FROM (
             SELECT ctid, timestamp,
                    row_number() OVER (PARTITION BY module, path, modifier
                                       ORDER BY timestamp DESC) AS rn
             FROM stored_events_v2 WHERE canvas_id = c) x
           WHERE rn > keep AND timestamp < cutoff) d
    WHERE s.canvas_id = c AND s.ctid = d.ctid;
    GET DIAGNOSTICS n = ROW_COUNT; ev := ev + n;

    -- function arguments: per function, traces past the newest `keep`, and old
    DELETE FROM function_arguments f
    USING (SELECT tlid, trace_id FROM (
             SELECT tlid, trace_id, ts,
                    row_number() OVER (PARTITION BY tlid ORDER BY ts DESC) AS rn
             FROM (SELECT tlid, trace_id, max(timestamp) AS ts
                   FROM function_arguments WHERE canvas_id = c
                   GROUP BY tlid, trace_id) t) x
           WHERE rn > keep AND ts < cutoff) d
    WHERE f.canvas_id = c AND f.tlid = d.tlid AND f.trace_id = d.trace_id;
    GET DIAGNOSTICS n = ROW_COUNT; args := args + n;

    -- function results: old, and their trace is no longer kept anywhere
    DELETE FROM function_results_v3 r
    WHERE r.canvas_id = c AND r.timestamp < cutoff
      AND NOT EXISTS (SELECT 1 FROM stored_events_v2 s
                      WHERE s.canvas_id = c AND s.trace_id = r.trace_id)
      AND NOT EXISTS (SELECT 1 FROM function_arguments f
                      WHERE f.canvas_id = c AND f.trace_id = r.trace_id);
    GET DIAGNOSTICS n = ROW_COUNT; res := res + n;

    -- cron runs: per cron, past the newest `keep`, and old (ran_at is UTC without zone)
    DELETE FROM cron_records cr
    USING (SELECT id FROM (
             SELECT id, ran_at,
                    row_number() OVER (PARTITION BY tlid ORDER BY id DESC) AS rn
             FROM cron_records WHERE canvas_id = c) x
           WHERE rn > keep AND ran_at < (cutoff AT TIME ZONE 'UTC')) d
    WHERE cr.id = d.id;
    GET DIAGNOSTICS n = ROW_COUNT; crons := crons + n;

    IF do_delete THEN COMMIT; ELSE ROLLBACK; END IF;
  END LOOP;

  RAISE NOTICE 'trace-gc: % stored_events_v2, % function_arguments, % function_results_v3, % cron_records % in %',
    ev, args, res, crons, CASE WHEN do_delete THEN 'deleted' ELSE 'would be deleted' END,
    date_trunc('second', clock_timestamp() - started);
END
$gc$;
