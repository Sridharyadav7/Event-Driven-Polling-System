package com.voteprocessor.outbox;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OutboxRelayServiceTest {

    @Mock OutboxRelayRepository repository;

    private OutboxRelayProperties properties;
    private OutboxRelayService service;

    @BeforeEach
    void setUp() {
        properties = new OutboxRelayProperties();
        properties.setBaseBackoffMs(1000L);
        properties.setMaxBackoffMs(8000L);
        properties.setMaxRetries(4);
        properties.setStaleClaimTimeoutMs(60000L);
        service = new OutboxRelayService(repository, properties);
    }

    @Test
    void retryDelayGrowsExponentiallyAndIsCapped() {
        assertThat(service.retryDelayMillis(1)).isEqualTo(1000L);
        assertThat(service.retryDelayMillis(2)).isEqualTo(2000L);
        assertThat(service.retryDelayMillis(3)).isEqualTo(4000L);
        assertThat(service.retryDelayMillis(4)).isEqualTo(8000L);
        assertThat(service.retryDelayMillis(5)).isEqualTo(8000L);
    }

    @Test
    void retryDelayNearLongMaxValueNeverOverflows() {
        properties.setBaseBackoffMs(1L);
        properties.setMaxBackoffMs(Long.MAX_VALUE);

        long delay = service.retryDelayMillis(100);

        assertThat(delay).isEqualTo(Long.MAX_VALUE);
        assertThat(delay).isPositive();
    }

    @Test
    void retryDelayNeverExceedsMaxBackoff() {
        long maxBackoff = Long.MAX_VALUE - 1L;
        properties.setBaseBackoffMs(Long.MAX_VALUE / 2L + 10L);
        properties.setMaxBackoffMs(maxBackoff);

        for (int attempt = 1; attempt <= 20; attempt++) {
            long delay = service.retryDelayMillis(attempt);
            assertThat(delay).isGreaterThanOrEqualTo(0L);
            assertThat(delay).isLessThanOrEqualTo(maxBackoff);
        }
    }

    @Test
    void extremeStaleClaimTimeoutIsHandledWithoutCrashing() {
        properties.setStaleClaimTimeoutMs(Long.MAX_VALUE);
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        when(repository.recoverStale(any(), any(), eq(4))).thenReturn(List.of());

        service.recoverStaleClaims(now);

        ArgumentCaptor<Instant> staleCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(repository).recoverStale(staleCaptor.capture(), eq(now), eq(4));
        assertThat(staleCaptor.getValue()).isEqualTo(now.minusMillis(Long.MAX_VALUE));
        assertThat(staleCaptor.getValue()).isBefore(now);
    }

    @Test
    void extremeRetryDelayTimestampCalculationsSaturateSafely() {
        assertThat(OutboxRelayService.addMillisSaturating(
                Instant.MAX.minusMillis(1L), Long.MAX_VALUE)).isEqualTo(Instant.MAX);
        assertThat(OutboxRelayService.subtractMillisSaturating(
                Instant.MIN.plusMillis(1L), Long.MAX_VALUE)).isEqualTo(Instant.MIN);
    }

    @Test
    void markFailedWithExtremeBackoffStillRecordsPendingRetry() {
        properties.setBaseBackoffMs(1L);
        properties.setMaxBackoffMs(Long.MAX_VALUE);
        properties.setMaxRetries(1000);
        UUID id = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        ClaimedOutboxEvent event = new ClaimedOutboxEvent(
                id, UUID.randomUUID(), "VOTE_COUNTER_INCREMENT", "{}", 99);
        when(repository.markFailed(any(), any(), any(), any(), any(), any())).thenReturn(1);

        boolean updated = service.markFailed(event, token, "redis down");

        ArgumentCaptor<Instant> nextRetryCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(repository).markFailed(
                eq(id), eq(token), eq("PENDING"), nextRetryCaptor.capture(), any(), any());
        assertThat(updated).isTrue();
        assertThat(nextRetryCaptor.getValue()).isAfter(Instant.now().minusSeconds(1));
    }

    @Test
    void markFailedSchedulesPendingRetryWithBackoff() {
        UUID id = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        ClaimedOutboxEvent event = new ClaimedOutboxEvent(
                id, UUID.randomUUID(), "VOTE_COUNTER_INCREMENT", "{}", 1);
        when(repository.markFailed(any(), any(), any(), any(), any(), any())).thenReturn(1);

        boolean updated = service.markFailed(event, token, "redis down");

        ArgumentCaptor<Instant> nextRetryCaptor = ArgumentCaptor.forClass(Instant.class);
        ArgumentCaptor<Instant> nowCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(repository).markFailed(
                eq(id), eq(token), eq("PENDING"),
                nextRetryCaptor.capture(), nowCaptor.capture(), eq("redis down"));

        long delay = Duration.between(nowCaptor.getValue(), nextRetryCaptor.getValue()).toMillis();
        assertThat(delay).isEqualTo(2000L);
        assertThat(updated).isTrue();
    }

    @Test
    void markFailedParksRecordAsFailedAfterMaxRetries() {
        UUID id = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        ClaimedOutboxEvent event = new ClaimedOutboxEvent(
                id, UUID.randomUUID(), "VOTE_COUNTER_INCREMENT", "{}", 3);
        when(repository.markFailed(any(), any(), any(), any(), any(), any())).thenReturn(1);

        boolean updated = service.markFailed(event, token, "still down");

        verify(repository).markFailed(
                eq(id), eq(token), eq("FAILED"), any(), any(), eq("still down"));
        assertThat(updated).isTrue();
    }

    @Test
    void staleRecoveryUsesConfiguredThresholdAndConsumesRetryBudget() {
        UUID pendingId = UUID.randomUUID();
        UUID failedId = UUID.randomUUID();
        when(repository.recoverStale(any(), any(), eq(4))).thenReturn(List.of(
                new StaleRecoveryResult(pendingId, "PENDING"),
                new StaleRecoveryResult(failedId, "FAILED")));

        List<StaleRecoveryResult> recovered = service.recoverStaleClaims(Instant.now());

        ArgumentCaptor<Instant> staleCaptor = ArgumentCaptor.forClass(Instant.class);
        ArgumentCaptor<Instant> nowCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(repository).recoverStale(staleCaptor.capture(), nowCaptor.capture(), eq(4));
        assertThat(Duration.between(staleCaptor.getValue(), nowCaptor.getValue()).toMillis())
                .isEqualTo(60000L);
        assertThat(recovered).hasSize(2);
        assertThat(recovered).extracting(StaleRecoveryResult::status)
                .containsExactly("PENDING", "FAILED");
    }

    @Test
    void markDoneReturnsFalseWhenClaimTokenIsFenced() {
        UUID id = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        when(repository.markDone(eq(id), eq(token), any())).thenReturn(0);

        assertThat(service.markDone(id, token)).isFalse();
    }
}
