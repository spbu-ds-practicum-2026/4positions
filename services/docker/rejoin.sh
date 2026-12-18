#!/bin/bash
set -euo pipefail
# Only a stopped, fenced node may run the recovery helper.
test -f "/cluster/fenced-$NODE_NAME"
test -n "$REJOIN_SOURCE"
if [ -d "$PGDATA" ]; then
    # Retain the former data directory. No old confirmed data is deleted.
    backup="$PGDATA.fenced-$(date +%s)-$$"
    mv "$PGDATA" "$backup"
    echo "Preserved previous data: $backup"
fi
mkdir -p "$PGDATA"
chown postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"
gosu postgres pg_basebackup -d "host=$REJOIN_SOURCE port=5432 user=replicator password=local_replication application_name=replica" \
    -D "$PGDATA" -R -X stream -c fast --no-password
test -s "$PGDATA/PG_VERSION"
test -f "$PGDATA/standby.signal"
