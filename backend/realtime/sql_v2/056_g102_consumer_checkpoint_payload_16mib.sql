-- G102 R111 (Nov 20 2026): the Options flow consumer's per-shard checkpoint outgrew the 1 MiB payload bound.
-- On Nov 20 (a monthly expiry) shard 7 of option_flow_stream_v1 reached 1,000,957 compressed bytes at 16:32 UTC; the
-- code bound (1,000,000) refused it, flow and the Options window crash-looped until LATE_START reset flow at 16:44,
-- and two Options windows were lost. The code bound is now a setting (REALTIME_V3_FLOW_MAX_CHECKPOINT_BYTES, flow role)
-- with a zlib-9 retry for an oversize shard; this migration raises the table's own CHECK so the setting can go above
-- 1 MiB. 16 MiB leaves room for a full heavy session (shard 7 grew ~3-8 KB/min at zlib 3 on Nov 20).
-- Widening only: every stored row (<= 1,048,576 bytes) still satisfies the new CHECK; the table is small, so the
-- validating scan holds its ACCESS EXCLUSIVE lock for milliseconds. Rollback: re-add the 1,048,576 bound once no row
-- is larger (the flow setting back to <= 1,040,000 first).
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE rt.consumer_checkpoints
    DROP CONSTRAINT consumer_checkpoints_state_payload_check;

ALTER TABLE rt.consumer_checkpoints
    ADD CONSTRAINT consumer_checkpoints_state_payload_check CHECK (
        octet_length(state_payload) >= 1
        AND octet_length(state_payload) <= 16777216
    );
