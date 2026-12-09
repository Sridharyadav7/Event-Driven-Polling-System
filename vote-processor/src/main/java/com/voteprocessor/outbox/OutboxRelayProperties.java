package com.voteprocessor.outbox;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import org.springframework.validation.annotation.Validated;

/**
 * Tunables for the outbox relay. Defaults are intentionally conservative and
 * can be overridden through application.yml / environment variables.
 */
@Component
@ConfigurationProperties(prefix = "outbox.relay")
@Validated
@Getter
@Setter
public class OutboxRelayProperties {

    private static final long ONE_HOUR_MS = 3_600_000L;
    private static final long MILLIS_PER_SECOND = 1000L;

    /**
     * Redis converts EX seconds to milliseconds and then adds the current
     * server time to compute an absolute expiration timestamp. Both operations
     * must stay inside signed 64-bit range.
     */
    private static final long MAX_REDIS_EXPIRATION_SECONDS =
            Long.MAX_VALUE / MILLIS_PER_SECOND;

    /**
     * Small guard against the delay between this calculation and Redis's own
     * command timestamp. It only matters for values near the 64-bit boundary.
     */
    private static final long REDIS_EXPIRATION_SAFETY_MARGIN_MS = 60_000L;

    /** Allows the relay to be disabled (for example in focused repository tests). */
    private boolean enabled = true;

    @Min(1)
    private int batchSize = 50;

    /** Maximum delivery attempts before a record is parked as FAILED. */
    @Min(1)
    private int maxRetries = 10;

    /** First retry delay; doubled after every failed attempt. */
    @Positive
    private long baseBackoffMs = 1000L;

    @Positive
    private long maxBackoffMs = 60000L;

    /** PROCESSING rows older than this are considered abandoned by their worker. */
    @PositiveOrZero
    private long staleClaimTimeoutMs = 300000L;

    @Positive
    private long pollIntervalMs = 1000L;

    /**
     * Explicit Redis idempotency-marker lifetime. When 0, the lifetime is
     * derived from the maximum possible retry/crash horizon below. Negative
     * values are rejected by startup validation.
     */
    @PositiveOrZero
    private long idempotencyMarkerTtlMs = 0L;

    /**
     * The relay only automatically replays PENDING/PROCESSING rows. A row stops
     * being replayable once it reaches DONE/FAILED. Therefore the marker only
     * has to outlive the maximum automatic retry horizon:
     *
     *   maxRetries * (maxBackoff + staleClaimTimeout + polling interval)
     *
     * The safety factor covers clock skew and in-flight processing. Terminal
     * outbox rows are retained in PostgreSQL, but they are never re-claimed.
     * Manual replay of a terminal row after this window is outside the automatic
     * replay policy and must use a new outbox id or rebuild the Redis counters.
     */
    public long resolvedIdempotencyMarkerTtlMs() {
        if (idempotencyMarkerTtlMs > 0L) {
            return idempotencyMarkerTtlMs;
        }

        long attempts = Math.max(1, maxRetries);
        long retryStep = saturatedAdd(
                saturatedAdd(
                        Math.max(1L, maxBackoffMs),
                        Math.max(0L, staleClaimTimeoutMs)),
                Math.max(1L, pollIntervalMs));
        long horizon = saturatedMultiply(attempts, retryStep);
        long withSafetyMargin = saturatedMultiply(horizon, 2L);

        // One hour minimum avoids an unrealistically short TTL for small configs.
        return Math.max(withSafetyMargin, ONE_HOUR_MS);
    }

    public long resolvedIdempotencyMarkerTtlSeconds() {
        return resolvedIdempotencyMarkerTtlSeconds(System.currentTimeMillis());
    }

    /**
     * Package-private overload for deterministic boundary tests.
     */
    long resolvedIdempotencyMarkerTtlSeconds(long nowEpochMillis) {
        long ttlMs = resolvedIdempotencyMarkerTtlMs();
        long seconds = ttlMs / MILLIS_PER_SECOND;
        if (ttlMs % MILLIS_PER_SECOND != 0L) {
            seconds = saturatedAdd(seconds, 1L);
        }

        long clampedNow = Math.max(0L, nowEpochMillis);
        long latestAllowedNow = Long.MAX_VALUE - REDIS_EXPIRATION_SAFETY_MARGIN_MS;
        long availableAbsoluteMs = clampedNow >= latestAllowedNow
                ? 0L
                : latestAllowedNow - clampedNow;
        long maxSecondsForAbsoluteExpiry = availableAbsoluteMs / MILLIS_PER_SECOND;
        long maxSeconds = Math.min(MAX_REDIS_EXPIRATION_SECONDS,
                maxSecondsForAbsoluteExpiry);

        long requiredSeconds = Math.max(1L, seconds);
        if (requiredSeconds > maxSeconds) {
            throw new IllegalStateException(
                    "Required Redis idempotency-marker TTL of " + requiredSeconds
                            + " seconds (" + ttlMs + " ms) exceeds the maximum safe Redis"
                            + " expiration of " + maxSeconds + " seconds at time "
                            + nowEpochMillis + " ms");
        }
        return requiredSeconds;
    }

    @AssertTrue(message = "maxBackoffMs must be greater than or equal to baseBackoffMs")
    public boolean isMaxBackoffAtLeastBaseBackoff() {
        return maxBackoffMs >= baseBackoffMs;
    }

    private static long saturatedAdd(long left, long right) {
        try {
            return Math.addExact(left, right);
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    private static long saturatedMultiply(long left, long right) {
        try {
            return Math.multiplyExact(left, right);
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }
}
