package com.voteprocessor.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.voteprocessor.entity.OutboxEvent.Status;
import com.voteprocessor.service.RedisCounterService;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Scheduled outbox relay.
 *
 * Guarantees:
 * - Database rows are claimed and updated in short transactions.
 * - Redis is never called while a database transaction/lock is held.
 * - A row is marked DONE only after the Redis Lua script succeeds.
 * - Rows whose Redis update fails are retried with exponential backoff.
 * - Stale workers cannot overwrite newer claims because every status update is
 *   fenced by the claim_token.
 *
 * This is at-least-once delivery between PostgreSQL and Redis. The Lua
 * idempotency marker keyed by the outbox id makes repeated delivery of the same
 * row a no-op for the counter, so the observable counter update is applied at
 * most once per outbox row.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelay {

    public static final String VOTE_COUNTER_EVENT_TYPE = "VOTE_COUNTER_INCREMENT";

    private final OutboxRelayService outboxRelayService;
    private final RedisCounterService redisCounterService;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final OutboxRelayProperties properties;

    @Scheduled(fixedDelayString = "${outbox.relay.poll-interval-ms:1000}")
    public void relayOnce() {
        if (!properties.isEnabled()) {
            return;
        }

        try {
            List<StaleRecoveryResult> recovered =
                    outboxRelayService.recoverStaleClaims(Instant.now());
            if (!recovered.isEmpty()) {
                incrementCounter("outbox.events.recovered.total", recovered.size());
                long exhausted = recovered.stream()
                        .filter(result -> Status.FAILED.name().equals(result.status()))
                        .count();
                if (exhausted > 0) {
                    incrementCounter("outbox.events.exhausted.total", exhausted);
                }
            }

            UUID claimToken = UUID.randomUUID();
            List<ClaimedOutboxEvent> batch = outboxRelayService.claimBatch(claimToken);
            if (!batch.isEmpty()) {
                incrementCounter("outbox.events.claimed.total", batch.size());
            }
            for (ClaimedOutboxEvent event : batch) {
                processClaimedEvent(event, claimToken);
            }
        } catch (Exception e) {
            // A failing cycle must not kill the scheduler thread. Individual
            // outbox rows stay PROCESSING and are recovered once stale.
            log.error("Outbox relay cycle failed", e);
        }
    }

    private void processClaimedEvent(ClaimedOutboxEvent event, UUID claimToken) {
        try {
            if (!VOTE_COUNTER_EVENT_TYPE.equals(event.eventType())) {
                throw new IllegalStateException(
                        "Unsupported outbox event type: " + event.eventType());
            }

            OutboxPayload payload = objectMapper.readValue(event.payload(), OutboxPayload.class);

            // Redis call happens with no database transaction open.
            boolean applied = redisCounterService.incrementCounterIdempotent(
                    event.id(), payload.pollId(), payload.optionId());
            if (!applied) {
                incrementCounter("outbox.events.idempotent.skip.total");
            }

            // Only a successful Redis call reaches this point.
            if (outboxRelayService.markDone(event.id(), claimToken)) {
                incrementCounter("outbox.events.processed.total");
                log.info("Outbox event {} applied to Redis and marked DONE", event.id());
            } else {
                // Another worker reclaimed the row while we were in Redis. The
                // Lua marker still guarantees the counter was incremented once.
                incrementCounter("outbox.events.fenced.total");
                log.warn("Outbox event {} was reclaimed by another worker; DONE update fenced",
                        event.id());
            }
        } catch (Exception e) {
            recordFailure(event, claimToken, e);
        }
    }

    /**
     * Failures are isolated per event. In particular, a database outage while
     * recording the failure must not prevent the rest of the claimed batch from
     * being attempted. The row remains PROCESSING and becomes recoverable once
     * its claim is stale.
     */
    private void recordFailure(ClaimedOutboxEvent event, UUID claimToken, Exception failure) {
        if (failure instanceof CallNotPermittedException) {
            incrementCounter("outbox.events.circuit.open.total");
        }

        String error = failure.getClass().getSimpleName() + ": " + failure.getMessage();
        try {
            boolean updated = outboxRelayService.markFailed(event, claimToken, error);
            if (updated) {
                incrementCounter("outbox.events.failed.total");
                if (event.retryCount() + 1 >= properties.getMaxRetries()) {
                    incrementCounter("outbox.events.exhausted.total");
                }
                log.error("Outbox event {} could not be applied (attempt {}); "
                                + "it will be retried or parked as FAILED",
                        event.id(), event.retryCount() + 1, failure);
            } else {
                incrementCounter("outbox.events.fenced.total");
                log.warn("Outbox event {} failure update fenced by another worker; "
                        + "that worker owns the row now", event.id());
            }
        } catch (Exception statusUpdateFailure) {
            // Do not rethrow: the loop continues with the remaining events, and
            // stale-claim recovery will eventually reclaim this PROCESSING row.
            incrementCounter("outbox.events.status.update.failures.total");
            log.error("Could not record failure for outbox event {}; row remains PROCESSING "
                            + "and will be recovered after the stale timeout",
                    event.id(), statusUpdateFailure);
        }
    }

    private void incrementCounter(String name) {
        incrementCounter(name, 1.0);
    }

    private void incrementCounter(String name, double amount) {
        Counter.builder(name).register(meterRegistry).increment(amount);
    }
}
