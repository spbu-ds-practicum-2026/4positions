#!/bin/bash
set -euo pipefail
if [ -f "/cluster/fenced-$NODE_NAME" ]; then
    echo "$NODE_NAME is fenced." >&2
    exit 1
fi
mkdir -p "$PGDATA"
chown postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"
if [ ! -s "$PGDATA/PG_VERSION" ]; then
    if [ -f "/cluster/promoted-$NODE_NAME" ] || [ -f "/cluster/rejoined-$NODE_NAME" ]; then
        echo "Promoted node has lost its data; manual recovery required." >&2
        exit 1
    fi
    # A failed backup must never be treated as an initialized standby.
    if [ -n "$(ls -A "$PGDATA")" ]; then
        echo "Incomplete replica data directory. Inspect it before recreating the replica volume." >&2
        exit 1
    fi
    gosu postgres pg_basebackup -d "host=$PRIMARY_HOST port=5432 user=replicator password=local_replication application_name=replica" \
      -D "$PGDATA" -R -X stream -c fast --no-password
fi
if [ ! -f "$PGDATA/standby.signal" ] && [ ! -f "/cluster/promoted-$NODE_NAME" ]; then
    echo "$NODE_NAME is missing standby.signal." >&2
    exit 1
fi
exec gosu postgres postgres -c listen_addresses='*' -c wal_level=replica -c max_wal_senders=10 -c wal_keep_size=256MB
