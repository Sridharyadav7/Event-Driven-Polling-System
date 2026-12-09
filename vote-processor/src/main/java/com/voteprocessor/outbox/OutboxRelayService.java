package com.voteprocessor.outbox;

import com.voteprocessor.entity.OutboxEvent.Status;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Transactional half of the outbox relay.
 *
 * Every method here is deliberately short: the relay claims rows, commits,
 * performs the Redis call outside any database transaction, and then opens a
 * second short transaction to record the outcome. This bean is separate from
 * {@link OutboxRelay} so Spring's transactional proxy is always applied
 * (no self-invocation).
 */
@Service
@Slf4j
public class OutboxRelayService {

    private final OutboxRelayRepository outboxRelayRepository;
    private final OutboxRelayProperties properties;

    public OutboxRelayService(OutboxRelayRepository outboxRelayRepository,
                              OutboxRelayProperties properties) {
        this.outboxRelayRepository = outboxRelayRepository;
        this.properties = properties;
    }

    /**
     * Stale PROCESSING rows are treated as a failed delivery attempt: they
     * consume the same retry budget as an ordinary Redis/processing failure.
     * This bounds recovery loops caused by repeatedly crashing workers.
     */
    @Transactional
    public List<StaleRecoveryResult> recoverStaleClaims(Instant now) {
        Instant staleBefore = subtractMillisSaturating(
                now, properties.getStaleClaimTimeoutMs());
        List<StaleRecoveryResult> recovered = outboxRelayRepository.recoverStale(
                staleBefore, now, properties.getMaxRetries());

        if (!recovered.isEmpty()) {
            long exhausted = recovered.stream()
                    .filter(result -> Status.FAILED.name().equals(result.status()))
                    .count();
            log.warn("Recovered {} stale PROCESSING outbox event(s) older than {}; {} exhausted retries",
                    recovered.size(), staleBefore, exhausted);
        }
        return recovered;
    }

    @Transactional
    public List<ClaimedOutboxEvent> claimBatch(UUID claimToken) {
        return outboxRelayRepository.claimBatch(
                properties.getBatchSize(), Instant.now(), claimToken);
    }

    @Transactional
    public boolean markDone(UUID id, UUID claimToken) {
        return outboxRelayRepository.markDone(id, claimToken, Instant.now()) > 0;
    }

    /**
     * Persists a failed attempt. Retries use exponential backoff and are capped
     * at maxRetries; after that the row is parked as FAILED rather than DONE.
     */
    @Transactional
    public boolean markFailed(ClaimedOutboxEvent event, UUID claimToken, String errorMessage) {
        int newRetryCount = event.retryCount() + 1;
        Instant now = Instant.now();

        Status status;
        Instant nextRetryAt;
        if (newRetryCount >= properties.getMaxRetries()) {
            status = Status.FAILED;
            nextRetryAt = now;
        } else {
            status = Status.PENDING;
            nextRetryAt = addMillisSaturating(now, retryDelayMillis(newRetryCount));
        }

        String lastError = truncate(errorMessage);
        int updated = outboxRelayRepository.markFailed(
                event.id(), claimToken, status.name(), nextRetryAt, now, lastError);

        if (updated > 0) {
            log.warn("Outbox event {} failed attempt {} -> {} (next retry at {})",
                    event.id(), newRetryCount, status, nextRetryAt);
        }
        return updated > 0;
    }

    /**
     * Delay before the given 1-based retry attempt: base, 2x base, 4x base...
     * capped by maxBackoffMs. The doubling is overflow-safe.
     */
    long retryDelayMillis(int retryAttempt) {
        long maxBackoffMs = properties.getMaxBackoffMs();
        long delay = Math.min(properties.getBaseBackoffMs(), maxBackoffMs);

        for (int i = 1; i < retryAttempt && delay < maxBackoffMs; i++) {
            if (delay > maxBackoffMs / 2L) {
                delay = maxBackoffMs;
            } else {
                delay *= 2L;
            }
        }
        return Math.min(delay, maxBackoffMs);
    }

    /**
     * Subtracts millis without allowing DateTimeException/ArithmeticException to
     * escape into the scheduled relay. Underflow is clamped to Instant.MIN,
     * which means "all PROCESSING rows are stale".
     */
    static Instant subtractMillisSaturating(Instant base, long millis) {
        if (millis <= 0L) {
            return base;
        }
        try {
            return base.minusMillis(millis);
        } catch (DateTimeException | ArithmeticException overflow) {
            return Instant.MIN;
        }
    }

    /**
     * Adds millis without allowing DateTimeException/ArithmeticException to
     * escape into the scheduled relay. Overflow is clamped to Instant.MAX.
     */
    static Instant addMillisSaturating(Instant base, long millis) {
        if (millis <= 0L) {
            return base;
        }
        try {
            return base.plusMillis(millis);
        } catch (DateTimeException | ArithmeticException overflow) {
            return Instant.MAX;
        }
    }

    private String truncate(String value) {
        if (value == null) {
            return null;
        }
        return value.length() <= 4000 ? value : value.substring(0, 4000);
    }
}
