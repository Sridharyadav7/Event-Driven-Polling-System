package com.voteprocessor.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.voteprocessor.service.RedisCounterService;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    @Mock OutboxRelayService outboxRelayService;
    @Mock RedisCounterService redisCounterService;

    private OutboxRelay relay;
    private OutboxRelayProperties properties;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        properties = new OutboxRelayProperties();
        meterRegistry = new SimpleMeterRegistry();
        relay = new OutboxRelay(
                outboxRelayService,
                redisCounterService,
                new ObjectMapper(),
                meterRegistry,
                properties);
    }

    private ClaimedOutboxEvent claimedEvent(UUID id, UUID pollId) {
        String payload = "{\"pollId\":\"" + pollId + "\",\"optionId\":\"opt-1\"}";
        return new ClaimedOutboxEvent(
                id, UUID.randomUUID(), OutboxRelay.VOTE_COUNTER_EVENT_TYPE, payload, 0);
    }

    private double counter(String name) {
        return meterRegistry.get(name).counter().count();
    }

    @Test
    void successfulRedisUpdateMarksDone() {
        UUID id = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        ClaimedOutboxEvent event = claimedEvent(id, pollId);

        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(event));
        when(redisCounterService.incrementCounterIdempotent(id, pollId, "opt-1")).thenReturn(true);
        when(outboxRelayService.markDone(eq(id), any())).thenReturn(true);

        relay.relayOnce();

        verify(outboxRelayService).recoverStaleClaims(any());
        verify(redisCounterService).incrementCounterIdempotent(id, pollId, "opt-1");
        verify(outboxRelayService).markDone(eq(id), any());
        verify(outboxRelayService, never()).markFailed(any(), any(), any());
        assertThat(counter("outbox.events.claimed.total")).isEqualTo(1.0);
        assertThat(counter("outbox.events.processed.total")).isEqualTo(1.0);
    }

    @Test
    void alreadyAppliedEventIsSkippedButStillMarkedDone() {
        UUID id = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        ClaimedOutboxEvent event = claimedEvent(id, pollId);

        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(event));
        when(redisCounterService.incrementCounterIdempotent(id, pollId, "opt-1")).thenReturn(false);
        when(outboxRelayService.markDone(eq(id), any())).thenReturn(true);

        relay.relayOnce();

        verify(outboxRelayService).markDone(eq(id), any());
        assertThat(counter("outbox.events.idempotent.skip.total")).isEqualTo(1.0);
    }

    @Test
    void redisFailureRecordsRetryAndNeverMarksDone() {
        UUID id = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        ClaimedOutboxEvent event = claimedEvent(id, pollId);

        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(event));
        when(redisCounterService.incrementCounterIdempotent(id, pollId, "opt-1"))
                .thenThrow(new RuntimeException("redis down"));
        when(outboxRelayService.markFailed(eq(event), any(), contains("redis down")))
                .thenReturn(true);

        relay.relayOnce();

        verify(outboxRelayService, never()).markDone(any(), any());
        verify(outboxRelayService).markFailed(eq(event), any(), contains("redis down"));
        assertThat(counter("outbox.events.failed.total")).isEqualTo(1.0);
    }

    @Test
    void circuitBreakerOpenDoesNotMarkEventDone() {
        UUID id = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        ClaimedOutboxEvent event = claimedEvent(id, pollId);
        CallNotPermittedException circuitOpen = CallNotPermittedException
                .createCallNotPermittedException(CircuitBreaker.ofDefaults("redis-test"));

        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(event));
        when(redisCounterService.incrementCounterIdempotent(id, pollId, "opt-1"))
                .thenThrow(circuitOpen);
        when(outboxRelayService.markFailed(eq(event), any(), contains("CallNotPermitted")))
                .thenReturn(true);

        relay.relayOnce();

        verify(outboxRelayService, never()).markDone(any(), any());
        verify(outboxRelayService).markFailed(eq(event), any(), contains("CallNotPermitted"));
        assertThat(counter("outbox.events.circuit.open.total")).isEqualTo(1.0);
    }

    @Test
    void staleWorkerIsFencedWhenAnotherWorkerReclaimedRow() {
        UUID id = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        ClaimedOutboxEvent event = claimedEvent(id, pollId);

        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(event));
        when(redisCounterService.incrementCounterIdempotent(id, pollId, "opt-1")).thenReturn(false);
        when(outboxRelayService.markDone(eq(id), any())).thenReturn(false);

        relay.relayOnce();

        verify(outboxRelayService).markDone(eq(id), any());
        verify(outboxRelayService, never()).markFailed(any(), any(), any());
        assertThat(counter("outbox.events.fenced.total")).isEqualTo(1.0);
    }

    @Test
    void recoveredStaleRowsAreCountedAndProcessingContinues() {
        UUID id = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        ClaimedOutboxEvent event = claimedEvent(id, pollId);

        when(outboxRelayService.recoverStaleClaims(any())).thenReturn(List.of(
                new StaleRecoveryResult(UUID.randomUUID(), "PENDING"),
                new StaleRecoveryResult(UUID.randomUUID(), "FAILED")));
        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(event));
        when(redisCounterService.incrementCounterIdempotent(id, pollId, "opt-1")).thenReturn(true);
        when(outboxRelayService.markDone(eq(id), any())).thenReturn(true);

        relay.relayOnce();

        verify(redisCounterService).incrementCounterIdempotent(id, pollId, "opt-1");
        verify(outboxRelayService).markDone(eq(id), any());
        assertThat(counter("outbox.events.recovered.total")).isEqualTo(2.0);
        assertThat(counter("outbox.events.exhausted.total")).isEqualTo(1.0);
    }

    @Test
    void oneEventFailureDoesNotPreventTheRestOfTheBatch() {
        UUID failedId = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        UUID successfulId = UUID.randomUUID();
        ClaimedOutboxEvent failed = claimedEvent(failedId, pollId);
        ClaimedOutboxEvent successful = claimedEvent(successfulId, pollId);

        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(failed, successful));
        when(redisCounterService.incrementCounterIdempotent(failedId, pollId, "opt-1"))
                .thenThrow(new RuntimeException("redis down"));
        when(redisCounterService.incrementCounterIdempotent(successfulId, pollId, "opt-1"))
                .thenReturn(true);
        when(outboxRelayService.markFailed(eq(failed), any(), any())).thenReturn(true);
        when(outboxRelayService.markDone(eq(successfulId), any())).thenReturn(true);

        relay.relayOnce();

        verify(outboxRelayService).markFailed(eq(failed), any(), any());
        verify(outboxRelayService).markDone(eq(successfulId), any());
        verify(outboxRelayService, never()).markDone(eq(failedId), any());
    }

    @Test
    void statusUpdateFailureDoesNotPreventTheRestOfTheBatch() {
        UUID failedId = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        UUID successfulId = UUID.randomUUID();
        ClaimedOutboxEvent failed = claimedEvent(failedId, pollId);
        ClaimedOutboxEvent successful = claimedEvent(successfulId, pollId);

        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(failed, successful));
        when(redisCounterService.incrementCounterIdempotent(failedId, pollId, "opt-1"))
                .thenThrow(new RuntimeException("redis down"));
        when(redisCounterService.incrementCounterIdempotent(successfulId, pollId, "opt-1"))
                .thenReturn(true);
        when(outboxRelayService.markFailed(eq(failed), any(), any()))
                .thenThrow(new RuntimeException("database down"));
        when(outboxRelayService.markDone(eq(successfulId), any())).thenReturn(true);

        relay.relayOnce();

        verify(outboxRelayService).markFailed(eq(failed), any(), any());
        verify(outboxRelayService).markDone(eq(successfulId), any());
        assertThat(counter("outbox.events.status.update.failures.total")).isEqualTo(1.0);
    }

    @Test
    void disabledRelayDoesNothing() {
        properties.setEnabled(false);

        relay.relayOnce();

        verifyNoInteractions(outboxRelayService, redisCounterService);
    }
}
