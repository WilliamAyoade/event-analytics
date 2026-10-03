#!/usr/bin/env bash
# Start local Redis and PostgreSQL for development and tests (data under ./.devdata).
set -euo pipefail
cd "$(dirname "$0")/.."
D=.devdata; mkdir -p $D
PGBIN=${PGBIN:-$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | tail -1)}
PGBIN=${PGBIN:-$(dirname "$(command -v pg_ctl)")}
redis-cli ping >/dev/null 2>&1 || redis-server --daemonize yes --save "" --appendonly no --dir "$D"
AS=""; if [ "$(id -u)" = 0 ]; then AS="runuser -u postgres --"; chown -R postgres "$D" 2>/dev/null || true; fi
if [ ! -d $D/pg ]; then $AS "$PGBIN/initdb" -D $D/pg -U postgres -A trust -E UTF8 --locale=C >/dev/null; fi
$AS "$PGBIN/pg_ctl" -D $D/pg status >/dev/null 2>&1 || $AS "$PGBIN/pg_ctl" -D $D/pg -l $D/pg.log -o "-k /tmp" start >/dev/null
sleep 1
psql -h localhost -U postgres -tc "SELECT 1 FROM pg_database WHERE datname='events'" | grep -q 1 || psql -h localhost -U postgres -c "CREATE DATABASE events" >/dev/null
echo "redis + postgres up"
