package com.polling.outbox;

import com.polling.entity.PollOutboxEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PollOutboxRelayServiceTest {

    @Mock PollOutboxRelayRepository repository;

    private PollOutboxRelayProperties properties;
    private PollOutboxRelayService service;

    @BeforeEach
    void setUp() {
        properties = new PollOutboxRelayProperties();
        properties.setMaxRetries(3);
        properties.setBaseBackoffMs(100);
        properties.setMaxBackoffMs(1000);
        service = new PollOutboxRelayService(repository, properties);
    }

    @Test
    void retryBackoffIsExponentialAndCapped() {
        assertThat(service.retryDelayMillis(1)).isEqualTo(100);
        assertThat(service.retryDelayMillis(2)).isEqualTo(200);
        assertThat(service.retryDelayMillis(3)).isEqualTo(400);
        assertThat(service.retryDelayMillis(4)).isEqualTo(800);
        assertThat(service.retryDelayMillis(5)).isEqualTo(1000);
    }

    @Test
    void failureBelowLimitReturnsRowToPending() {
        ClaimedPollOutboxEvent row = row(0);
        when(repository.markFailed(eq(row.id()), any(), eq("PENDING"), any(), anyString()))
                .thenReturn(1);

        boolean updated = service.markFailed(row, UUID.randomUUID(), "boom");

        assertThat(updated).isTrue();
        verify(repository).markFailed(eq(row.id()), any(), eq("PENDING"), any(), anyString());
    }

    @Test
    void failureAtLimitParksRowAsFailed() {
        ClaimedPollOutboxEvent row = row(2);
        when(repository.markFailed(eq(row.id()), any(), eq("FAILED"), any(), anyString()))
                .thenReturn(1);

        boolean updated = service.markFailed(row, UUID.randomUUID(), "boom");

        assertThat(updated).isTrue();
        verify(repository).markFailed(eq(row.id()), any(), eq("FAILED"), any(), anyString());
    }

    @Test
    void successfulMarkPublishedUsesClaimToken() {
        UUID id = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        when(repository.markPublished(eq(id), eq(token), any())).thenReturn(1);

        assertThat(service.markPublished(id, token)).isTrue();
        verify(repository).markPublished(eq(id), eq(token), any());
    }

    @Test
    void failedMarkPublishedReturnsFalseWhenFenced() {
        UUID id = UUID.randomUUID();
        when(repository.markPublished(eq(id), any(), any())).thenReturn(0);

        assertThat(service.markPublished(id, UUID.randomUUID())).isFalse();
    }

    @Test
    void errorMessageIsTruncatedBeforePersisting() {
        ClaimedPollOutboxEvent row = row(0);
        when(repository.markFailed(eq(row.id()), any(), eq("PENDING"), any(), anyString()))
                .thenReturn(1);

        service.markFailed(row, UUID.randomUUID(), "x".repeat(5000));

        ArgumentCaptor<String> error = ArgumentCaptor.forClass(String.class);
        verify(repository).markFailed(eq(row.id()), any(), eq("PENDING"), any(), error.capture());
        assertThat(error.getValue()).hasSize(4000);
    }

    private ClaimedPollOutboxEvent row(int retryCount) {
        return new ClaimedPollOutboxEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                PollOutboxEvent.VOTE_CAST_EVENT_TYPE,
                UUID.randomUUID(),
                "{}",
                retryCount);
    }
}
