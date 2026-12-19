-- Keep the private multi-shard cluster small enough for a local development PC.
ALTER SYSTEM SET shared_buffers = '16MB';
ALTER SYSTEM SET max_connections = '32';
