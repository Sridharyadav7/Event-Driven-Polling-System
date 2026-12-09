-- Test-only schema for the vote-processor integration test.
-- In production the votes table is owned by poll-service; the vote-processor
-- module only maps it. Testcontainers starts a fresh database containing only
-- vote-processor's Flyway migrations, so this minimal compatible table is
-- created before the Spring context validates the JPA mappings.
CREATE TABLE IF NOT EXISTS votes (
    vote_id     UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    poll_id     UUID        NOT NULL,
    voter_id    UUID        NOT NULL,
    option_id   VARCHAR(100) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_votes_poll_voter UNIQUE (poll_id, voter_id)
);
