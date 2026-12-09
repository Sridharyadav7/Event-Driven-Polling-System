-- V2: Durable vote acceptance and transactional outbox for VoteCastEvent publication.
--
-- Poll Service keeps an authoritative acceptance row when a vote is accepted.
-- The corresponding Kafka publication intent is written in the same transaction.
-- The existing votes table remains the Vote Processor projection used for
-- results and Redis counter updates.

CREATE TABLE IF NOT EXISTS vote_acceptances (
    vote_id         UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    poll_id         UUID        NOT NULL REFERENCES polls(poll_id) ON DELETE CASCADE,
    voter_id        UUID        NOT NULL REFERENCES users(id)      ON DELETE CASCADE,
    option_id       VARCHAR(100) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_vote_acceptances_poll_voter UNIQUE (poll_id, voter_id)
);

CREATE INDEX IF NOT EXISTS idx_vote_acceptances_poll_id
    ON vote_acceptances (poll_id);

CREATE INDEX IF NOT EXISTS idx_vote_acceptances_poll_option
    ON vote_acceptances (poll_id, option_id);

-- Backfill acceptances for votes already projected by the Vote Processor.
INSERT INTO vote_acceptances (vote_id, poll_id, voter_id, option_id, created_at)
SELECT vote_id, poll_id, voter_id, option_id, created_at
  FROM votes
ON CONFLICT (poll_id, voter_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS poll_outbox_events (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id        UUID        NOT NULL UNIQUE,
    event_type      VARCHAR(100) NOT NULL,
    aggregate_id    UUID        NOT NULL,
    payload         TEXT        NOT NULL,
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    retry_count     INTEGER     NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    next_retry_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    claimed_at      TIMESTAMPTZ,
    claim_token     UUID,
    published_at    TIMESTAMPTZ,
    last_error      TEXT,
    CONSTRAINT chk_poll_outbox_events_status
        CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT chk_poll_outbox_events_retry_count
        CHECK (retry_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_poll_outbox_events_pending
    ON poll_outbox_events (status, next_retry_at);

CREATE INDEX IF NOT EXISTS idx_poll_outbox_events_processing
    ON poll_outbox_events (status, claimed_at);

CREATE INDEX IF NOT EXISTS idx_poll_outbox_events_aggregate
    ON poll_outbox_events (aggregate_id);
