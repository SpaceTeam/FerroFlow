-- The field metadata repeats in every row, which costs almost nothing once a chunk is compressed
-- but nearly doubles the size of uncompressed rows. Only whole chunks older than the policy's
-- age are compressed, so with the default 7-day chunks data stayed uncompressed for 1-2 weeks.
SELECT set_chunk_time_interval('field_logs', INTERVAL '1 hour');

SELECT remove_compression_policy('field_logs');
SELECT add_compression_policy('field_logs', INTERVAL '1 hour', schedule_interval => INTERVAL '30 minutes');
