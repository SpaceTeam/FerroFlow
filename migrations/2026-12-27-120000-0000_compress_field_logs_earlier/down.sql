-- This file should undo anything in `up.sql`
SELECT remove_compression_policy('field_logs');
SELECT add_compression_policy('field_logs', INTERVAL '7 days');

SELECT set_chunk_time_interval('field_logs', INTERVAL '7 days');
