package com.polling.outbox;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * JDBC access for Poll Service outbox claims.
 *
 * PostgreSQL row locking and FOR UPDATE SKIP LOCKED provide the cross-instance
 * mutual exclusion needed by concurrent relay workers.
 */
@Repository
@RequiredArgsConstructor
public class PollOutboxRelayRepository {

    private final JdbcTemplate jdbcTemplate;

    /**
     * Recover abandoned PROCESSING rows. Recovery consumes one retry attempt so
     * repeatedly crashing workers cannot loop forever; exhausted rows are parked
     * as FAILED. Claim-token checks fence a stale worker that resumes later.
     */
    public List<StalePollOutboxRecovery> recoverStale(
            Instant staleBefore, Instant now, int maxRetries) {
        return jdbcTemplate.query("""
                UPDATE poll_outbox_events
                   SET retry_count = retry_count + 1,
                       status = CASE
                                    WHEN retry_count + 1 >= ? THEN 'FAILED'
                                    ELSE 'PENDING'
                                END,
                       claim_token = NULL,
                       claimed_at = NULL,
                       next_retry_at = ?,
                       last_error = COALESCE(last_error, 'stale claim recovered')
                 WHERE status = 'PROCESSING'
                   AND claimed_at < ?
                RETURNING id, status
                """,
                (rs, rowNum) -> new StalePollOutboxRecovery(
                        rs.getObject("id", UUID.class),
                        rs.getString("status")),
                maxRetries,
                Timestamp.from(now),
                Timestamp.from(staleBefore));
    }

    /**
     * Atomically claim up to batchSize PENDING rows. The candidate subquery uses
     * FOR UPDATE SKIP LOCKED, so two relay instances cannot claim the same row.
     */
    public List<ClaimedPollOutboxEvent> claimBatch(
            int batchSize, Instant now, UUID claimToken) {
        return jdbcTemplate.query("""
                WITH candidates AS (
                    SELECT id
                      FROM poll_outbox_events
                     WHERE status = 'PENDING'
                       AND next_retry_at <= ?
                     ORDER BY next_retry_at
                     LIMIT ?
                       FOR UPDATE SKIP LOCKED
                )
                UPDATE poll_outbox_events o
                   SET status = 'PROCESSING',
                       claim_token = ?,
                       claimed_at = ?
                  FROM candidates c
                 WHERE o.id = c.id
                RETURNING o.id, o.event_id, o.event_type, o.aggregate_id,
                          o.payload, o.retry_count
                """,
                (rs, rowNum) -> new ClaimedPollOutboxEvent(
                        rs.getObject("id", UUID.class),
                        rs.getObject("event_id", UUID.class),
                        rs.getString("event_type"),
                        rs.getObject("aggregate_id", UUID.class),
                        rs.getString("payload"),
                        rs.getInt("retry_count")),
                Timestamp.from(now),
                batchSize,
                claimToken,
                Timestamp.from(now));
    }

    /**
     * Mark a claimed row PUBLISHED. The claim token fences stale workers.
     */
    public int markPublished(UUID id, UUID claimToken, Instant now) {
        return jdbcTemplate.update("""
                UPDATE poll_outbox_events
                   SET status = 'PUBLISHED',
                       claim_token = NULL,
                       claimed_at = NULL,
                       published_at = ?,
                       last_error = NULL
                 WHERE id = ?
                   AND status = 'PROCESSING'
                   AND claim_token = ?
                """,
                Timestamp.from(now),
                id,
                claimToken);
    }

    /**
     * Record a failed publication attempt, schedule its next retry, or park it
     * as FAILED when the retry budget is exhausted.
     */
    public int markFailed(UUID id,
                          UUID claimToken,
                          String status,
                          Instant nextRetryAt,
                          String lastError) {
        return jdbcTemplate.update("""
                UPDATE poll_outbox_events
                   SET status = ?,
                       retry_count = retry_count + 1,
                       claim_token = NULL,
                       claimed_at = NULL,
                       next_retry_at = ?,
                       last_error = ?
                 WHERE id = ?
                   AND status = 'PROCESSING'
                   AND claim_token = ?
                """,
                status,
                Timestamp.from(nextRetryAt),
                lastError,
                id,
                claimToken);
    }
}
