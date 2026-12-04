-- V1: Schema owned by VoteProcessor
-- VoteProcessor owns processed_events (idempotency for the Kafka consumer).
-- users, polls and votes are owned by poll-service and are NOT created here.
-- Note: gen_random_uuid() used by later migrations is built into PostgreSQL 13+
-- (deployment uses PostgreSQL 15), so no extension needs to be created here.

CREATE TABLE IF NOT EXISTS processed_events (
    event_id        UUID        PRIMARY KEY,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);