package com.polling.outbox;

import com.polling.entity.PollOutboxEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Transactional half of the Poll Service outbox relay.
 *
 * Claims and outcome updates are short database transactions. Kafka publication
 * happens outside those transactions, so a slow broker never holds row locks.
 */
@Service
@Slf4j
public class PollOutboxRelayService {

    private final PollOutboxRelayRepository outboxRelayRepository;
    private final PollOutboxRelayProperties properties;

    public PollOutboxRelayService(PollOutboxRelayRepository outboxRelayRepository,
                                  PollOutboxRelayProperties properties) {
        this.outboxRelayRepository = outboxRelayRepository;
        this.properties = properties;
    }

    @Transactional
    public List<StalePollOutboxRecovery> recoverStaleClaims(Instant now) {
        Instant staleBefore = subtractMillisSaturating(
                now, properties.getStaleClaimTimeoutMs());
        List<StalePollOutboxRecovery> recovered =
                outboxRelayRepository.recoverStale(staleBefore, now, properties.getMaxRetries());

        if (!recovered.isEmpty()) {
            long exhausted = recovered.stream()
                    .filter(result -> PollOutboxEvent.Status.FAILED.name().equals(result.status()))
                    .count();
            log.warn("Recovered {} stale PROCESSING outbox event(s) older than {}; {} exhausted retries",
                    recovered.size(), staleBefore, exhausted);
        }
        return recovered;
    }

    @Transactional
    public List<ClaimedPollOutboxEvent> claimBatch(UUID claimToken) {
        return outboxRelayRepository.claimBatch(
                properties.getBatchSize(), Instant.now(), claimToken);
    }

    @Transactional
    public boolean markPublished(UUID id, UUID claimToken) {
        return outboxRelayRepository.markPublished(id, claimToken, Instant.now()) > 0;
    }

    @Transactional
    public boolean markFailed(ClaimedPollOutboxEvent event, UUID claimToken, String errorMessage) {
        int newRetryCount = event.retryCount() + 1;
        Instant now = Instant.now();

        PollOutboxEvent.Status status;
        Instant nextRetryAt;
        if (newRetryCount >= properties.getMaxRetries()) {
            status = PollOutboxEvent.Status.FAILED;
            nextRetryAt = now;
        } else {
            status = PollOutboxEvent.Status.PENDING;
            nextRetryAt = addMillisSaturating(now, retryDelayMillis(newRetryCount));
        }

        String lastError = truncate(errorMessage);
        int updated = outboxRelayRepository.markFailed(
                event.id(), claimToken, status.name(), nextRetryAt, lastError);

        if (updated > 0) {
            log.warn("Outbox event {} failed attempt {} -> {} (next retry at {})",
                    event.id(), newRetryCount, status, nextRetryAt);
        }
        return updated > 0;
    }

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
