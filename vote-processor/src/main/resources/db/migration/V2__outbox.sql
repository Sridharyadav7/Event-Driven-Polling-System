-- V2: Transactional outbox for reliable Redis counter updates
-- The outbox row is written in the same transaction as the vote insert.
-- A separate relay process reads PENDING/PROCESSING rows and applies HINCRBY to Redis.

CREATE TABLE IF NOT EXISTS outbox_events (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id        UUID        NOT NULL UNIQUE,
    event_type      VARCHAR(100) NOT NULL,
    payload         TEXT        NOT NULL,
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    retry_count     INTEGER     NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    next_retry_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    claimed_at      TIMESTAMPTZ,
    claim_token     UUID,
    last_error      TEXT,
    CONSTRAINT chk_outbox_events_status CHECK (status IN ('PENDING', 'PROCESSING', 'DONE', 'FAILED')),
    CONSTRAINT chk_outbox_events_retry_count CHECK (retry_count >= 0)
);

-- Relay claim: SELECT ... WHERE status = 'PENDING' AND next_retry_at <= NOW()
--            ORDER BY next_retry_at LIMIT :batchSize FOR UPDATE SKIP LOCKED
CREATE INDEX IF NOT EXISTS idx_outbox_events_pending
    ON outbox_events (status, next_retry_at);

-- Crash recovery: find stale PROCESSING rows WHERE claimed_at < :threshold
CREATE INDEX IF NOT EXISTS idx_outbox_events_processing
    ON outbox_events (status, claimed_at);