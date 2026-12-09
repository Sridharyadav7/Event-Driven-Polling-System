package com.voteprocessor.outbox;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * JDBC access for outbox relay operations. Native SQL is used because the claim
 * and fencing semantics rely on PostgreSQL features (FOR UPDATE SKIP LOCKED,
 * UPDATE ... RETURNING) that are awkward to express through JPA entities.
 */
@Repository
@RequiredArgsConstructor
public class OutboxRelayRepository {

    private final JdbcTemplate jdbcTemplate;

    /**
     * Reset abandoned PROCESSING rows and consume one retry attempt. A row that
     * exhausts the budget is parked as FAILED instead of being recovered forever.
     * A stale worker that resumes later will be fenced out because its
     * claim_token no longer matches the row (or the row is no longer PROCESSING).
     */
    public List<StaleRecoveryResult> recoverStale(Instant staleBefore, Instant now, int maxRetries) {
        return jdbcTemplate.query("""
                UPDATE outbox_events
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
                (rs, rowNum) -> new StaleRecoveryResult(
                        rs.getObject("id", UUID.class),
                        rs.getString("status")),
                maxRetries,
                Timestamp.from(now),
                Timestamp.from(staleBefore));
    }

    /**
     * Atomically claim up to batchSize eligible PENDING rows. The candidate
     * subquery uses FOR UPDATE SKIP LOCKED so multiple relay instances never
     * claim the same row.
     */
    public List<ClaimedOutboxEvent> claimBatch(int batchSize, Instant now, UUID claimToken) {
        return jdbcTemplate.query("""
                WITH candidates AS (
                    SELECT id
                      FROM outbox_events
                     WHERE status = 'PENDING'
                       AND next_retry_at <= ?
                     ORDER BY next_retry_at
                     LIMIT ?
                       FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox_events o
                   SET status = 'PROCESSING',
                       claim_token = ?,
                       claimed_at = ?
                  FROM candidates c
                 WHERE o.id = c.id
                RETURNING o.id, o.event_id, o.event_type, o.payload, o.retry_count
                """,
                (rs, rowNum) -> new ClaimedOutboxEvent(
                        rs.getObject("id", UUID.class),
                        rs.getObject("event_id", UUID.class),
                        rs.getString("event_type"),
                        rs.getString("payload"),
                        rs.getInt("retry_count")),
                Timestamp.from(now),
                batchSize,
                claimToken,
                Timestamp.from(now));
    }

    /**
     * Mark a claimed row DONE. The claim_token predicate fences stale workers:
     * returns 0 when another worker has already reclaimed the row.
     */
    public int markDone(UUID id, UUID claimToken, Instant now) {
        return jdbcTemplate.update("""
                UPDATE outbox_events
                   SET status = 'DONE',
                       claim_token = NULL,
                       claimed_at = NULL,
                       next_retry_at = ?,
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
     * Record a failed delivery attempt using the same claim_token fence.
     */
    public int markFailed(UUID id,
                          UUID claimToken,
                          String status,
                          Instant nextRetryAt,
                          Instant now,
                          String lastError) {
        return jdbcTemplate.update("""
                UPDATE outbox_events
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
