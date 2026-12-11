#!/usr/bin/env bash
# Trace cleanup: delete trace and cron history older than 7 days, always keeping each
# handler's, function's and cron's newest 10. The rule and why it's safe: postgres/trace-gc.sql.
#   host/trace-gc.sh            count what would be deleted (changes nothing)
#   host/trace-gc.sh --delete   delete it (nightly via classic-trace-gc.timer)
# Deleted space is reused by new rows but not returned to the disk; to shrink the files,
# see OPERATIONS.md "Trace cleanup".
set -euo pipefail
cd "$(dirname "$0")/.."
delete=n
case "${1:-}" in
  --delete) delete=y ;;
  "") ;;
  *) echo "usage: $0 [--delete]" >&2; exit 2 ;;
esac
psql_() {
  docker compose -p classic --env-file images.env exec -T postgres \
    sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -qtA "$@"' psql "$@"
}
# During the cutover's rollback window every change is recorded for copy-back; deleting
# millions of trace rows then would bloat that log and the replay. Wait until it's removed.
if [[ $delete == y && -n $(psql_ -c "SELECT to_regclass('public.copyback_log')") ]]; then
  echo "trace-gc: copy-back is recording changes (cutover rollback window); not deleting" >&2
  exit 0
fi
psql_ -v delete=$delete -v days=7 -v keep=10 < postgres/trace-gc.sql 2>&1 | sed 's/^psql:<stdin>:[0-9]*: NOTICE:  //'
