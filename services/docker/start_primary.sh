#!/bin/bash
set -euo pipefail
if [ -f "/cluster/fenced-$NODE_NAME" ]; then
    echo "$NODE_NAME is fenced; recover it as a standby before starting it." >&2
    exit 1
fi
if [ -f "/cluster/rejoined-$NODE_NAME" ] || [ -f "/cluster/promoted-$NODE_NAME" ]; then
    if [ ! -s "$PGDATA/PG_VERSION" ]; then
        echo "Recovered node lost its data; manual recovery required." >&2
        exit 1
    fi
    if [ ! -f "$PGDATA/standby.signal" ] && [ ! -f "/cluster/promoted-$NODE_NAME" ]; then
        echo "Rejoined node is missing standby.signal." >&2
        exit 1
    fi
    exec gosu postgres postgres -c listen_addresses='*' -c wal_level=replica -c max_wal_senders=10 -c wal_keep_size=256MB
fi
exec docker-entrypoint.sh postgres -c wal_level=replica -c max_wal_senders=10 -c wal_keep_size=256MB
