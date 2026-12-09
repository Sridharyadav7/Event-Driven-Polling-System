package com.voteprocessor.outbox;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxRelayPropertiesTest {

    private static final long ONE_HOUR_MS = 3_600_000L;
    private static final long NOW_MS = 1_700_000_000_000L;

    private static void assertExpirationRepresentable(long nowMs, long seconds) {
        long ttlMs = Math.multiplyExact(seconds, 1000L);
        long expiration = Math.addExact(nowMs, ttlMs);
        assertThat(expiration).isLessThanOrEqualTo(Long.MAX_VALUE);
    }

    private static void assertUnsafeTtlThrows(OutboxRelayProperties properties, long nowMs) {
        assertThatThrownBy(() -> properties.resolvedIdempotencyMarkerTtlSeconds(nowMs))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Required Redis idempotency-marker TTL")
                .hasMessageContaining("exceeds the maximum safe Redis expiration");
    }

    @Test
    void defaultConfigurationProducesExpectedTtl() {
        OutboxRelayProperties properties = new OutboxRelayProperties();

        // 10 * (60000 + 300000 + 1000) * 2 = 7,220,000 ms.
        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(7_220_000L);
        assertThat(properties.resolvedIdempotencyMarkerTtlSeconds()).isEqualTo(7_220L);
    }

    @Test
    void explicitPositiveTtlOverridesDerivedCalculation() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setIdempotencyMarkerTtlMs(123_000L);

        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(123_000L);
        assertThat(properties.resolvedIdempotencyMarkerTtlSeconds()).isEqualTo(123L);
    }

    @Test
    void zeroTtlTriggersAutomaticCalculation() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setIdempotencyMarkerTtlMs(0L);

        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(7_220_000L);
    }

    @Test
    void veryLargeMaxRetriesDoesNotOverflowTtlCalculation() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setMaxRetries(Integer.MAX_VALUE);
        properties.setMaxBackoffMs(5_000_000_000L);
        properties.setStaleClaimTimeoutMs(0L);
        properties.setPollIntervalMs(1L);

        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(Long.MAX_VALUE);
        assertUnsafeTtlThrows(properties, NOW_MS);
    }

    @Test
    void extremelyLargeDerivedTtlThrowsInsteadOfSilentlyCapping() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setMaxBackoffMs(Long.MAX_VALUE);

        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(Long.MAX_VALUE);
        assertUnsafeTtlThrows(properties, NOW_MS);
    }

    @Test
    void largeStaleTimeoutAndPollingValuesDoNotOverflowTtlCalculation() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setMaxBackoffMs(1L);
        properties.setStaleClaimTimeoutMs(Long.MAX_VALUE - 5L);
        properties.setPollIntervalMs(Long.MAX_VALUE - 10L);

        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(Long.MAX_VALUE);
        assertUnsafeTtlThrows(properties, NOW_MS);
    }

    @Test
    void extremelyLargeExplicitTtlThrowsInsteadOfSilentlyCapping() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setIdempotencyMarkerTtlMs(Long.MAX_VALUE);

        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(Long.MAX_VALUE);
        assertUnsafeTtlThrows(properties, NOW_MS);
    }

    @Test
    void absoluteExpirationNearLongMaxRemainsRepresentableForRepresentableTtl() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setIdempotencyMarkerTtlMs(60_000L);
        long nowMs = Long.MAX_VALUE - 120_000L;

        long seconds = properties.resolvedIdempotencyMarkerTtlSeconds(nowMs);

        assertThat(seconds).isEqualTo(60L);
        assertExpirationRepresentable(nowMs, seconds);
    }

    @Test
    void impossibleExpirationNearLongMaxFailsExplicitly() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setIdempotencyMarkerTtlMs(Long.MAX_VALUE);

        assertThatThrownBy(() -> properties.resolvedIdempotencyMarkerTtlSeconds(Long.MAX_VALUE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Required Redis idempotency-marker TTL")
                .hasMessageContaining("exceeds the maximum safe Redis expiration");
    }

    @Test
    void oneHourMinimumIsPreserved() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setMaxRetries(1);
        properties.setMaxBackoffMs(1L);
        properties.setStaleClaimTimeoutMs(0L);
        properties.setPollIntervalMs(1L);

        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(ONE_HOUR_MS);
        assertThat(properties.resolvedIdempotencyMarkerTtlSeconds()).isEqualTo(3600L);
    }

    @Test
    void invalidNegativeValuesFallBackToSafeDefaults() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setMaxRetries(-100);
        properties.setMaxBackoffMs(-100L);
        properties.setStaleClaimTimeoutMs(-100L);
        properties.setPollIntervalMs(-100L);
        properties.setIdempotencyMarkerTtlMs(-100L);

        assertThat(properties.resolvedIdempotencyMarkerTtlMs()).isEqualTo(ONE_HOUR_MS);
        assertThat(properties.resolvedIdempotencyMarkerTtlSeconds()).isEqualTo(3600L);
    }
}
