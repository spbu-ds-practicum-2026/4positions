#!/bin/bash
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v shard_id="$SHARD_ID" -v booking_id_start="$BOOKING_ID_START" -f /seed/init_seed.sql
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -c "CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'local_replication';"
echo 'host replication replicator all scram-sha-256' >> "$PGDATA/pg_hba.conf"
# Persist sync mode without reloading the temporary initdb server.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -c "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (replica)';"
