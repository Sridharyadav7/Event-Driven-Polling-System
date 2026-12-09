package com.polling.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.polling.config.KafkaConfig;
import com.polling.entity.PollOutboxEvent;
import com.polling.event.VoteCastEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Scheduled Kafka outbox relay for Poll Service.
 *
 * Guarantees:
 * - Rows are claimed with FOR UPDATE SKIP LOCKED and a fencing claim token.
 * - Kafka is never called while a database row lock is held.
 * - A row is marked PUBLISHED only after Kafka confirms the send.
 * - Failures use bounded exponential backoff and eventually park as FAILED.
 * - Abandoned PROCESSING rows are recovered after the stale-claim timeout.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class PollOutboxRelay {

    private final PollOutboxRelayService outboxRelayService;
    private final KafkaTemplate<String, VoteCastEvent> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final PollOutboxRelayProperties properties;

    @Scheduled(fixedDelayString = "${app.outbox.relay.poll-interval-ms:1000}")
    public void relayOnce() {
        if (!properties.isEnabled()) {
            return;
        }

        try {
            List<StalePollOutboxRecovery> recovered =
                    outboxRelayService.recoverStaleClaims(Instant.now());
            if (!recovered.isEmpty()) {
                incrementCounter("poll.outbox.events.recovered.total", recovered.size());
                long exhausted = recovered.stream()
                        .filter(result -> PollOutboxEvent.Status.FAILED.name().equals(result.status()))
                        .count();
                if (exhausted > 0) {
                    incrementCounter("poll.outbox.events.exhausted.total", exhausted);
                }
            }

            UUID claimToken = UUID.randomUUID();
            List<ClaimedPollOutboxEvent> batch = outboxRelayService.claimBatch(claimToken);
            if (!batch.isEmpty()) {
                incrementCounter("poll.outbox.events.claimed.total", batch.size());
            }

            for (ClaimedPollOutboxEvent event : batch) {
                publishClaimedEvent(event, claimToken);
            }
        } catch (Exception e) {
            // A failing cycle must not kill the scheduler thread. Any claimed row
            // that cannot be updated remains PROCESSING and is recovered when stale.
            log.error("Poll outbox relay cycle failed", e);
        }
    }

    private void publishClaimedEvent(ClaimedPollOutboxEvent event, UUID claimToken) {
        MDC.put("outboxId", event.id().toString());
        MDC.put("eventId", event.eventId().toString());
        MDC.put("retryCount", Integer.toString(event.retryCount()));
        try {
            if (!PollOutboxEvent.VOTE_CAST_EVENT_TYPE.equals(event.eventType())) {
                throw new IllegalStateException(
                        "Unsupported outbox event type: " + event.eventType());
            }

            VoteCastEvent payload = objectMapper.readValue(event.payload(), VoteCastEvent.class);
            SendResult<String, VoteCastEvent> result = kafkaTemplate
                    .send(KafkaConfig.VOTE_CAST_TOPIC, event.aggregateId().toString(), payload)
                    .get(properties.getSendTimeoutMs(), TimeUnit.MILLISECONDS);

            // Kafka acknowledged the record; only now may we mark it published.
            if (outboxRelayService.markPublished(event.id(), claimToken)) {
                incrementCounter("poll.outbox.events.published.total");
                log.info("Published outbox event {} to topic {} partition {} offset {}",
                        event.id(),
                        KafkaConfig.VOTE_CAST_TOPIC,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                incrementCounter("poll.outbox.events.fenced.total");
                log.warn("Outbox event {} was reclaimed by another worker; PUBLISHED update fenced",
                        event.id());
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            recordFailure(event, claimToken, e);
        } finally {
            MDC.remove("outboxId");
            MDC.remove("eventId");
            MDC.remove("retryCount");
        }
    }

    private void recordFailure(ClaimedPollOutboxEvent event, UUID claimToken, Exception failure) {
        incrementCounter("poll.outbox.events.publish.failures.total");
        String error = failure.getClass().getSimpleName() + ": " + failure.getMessage();
        try {
            boolean updated = outboxRelayService.markFailed(event, claimToken, error);
            if (updated) {
                incrementCounter("poll.outbox.events.failed.total");
                if (event.retryCount() + 1 >= properties.getMaxRetries()) {
                    incrementCounter("poll.outbox.events.exhausted.total");
                }
                log.error("Outbox event {} could not be published (attempt {}); "
                                + "it will be retried or parked as FAILED",
                        event.id(), event.retryCount() + 1, failure);
            } else {
                incrementCounter("poll.outbox.events.fenced.total");
                log.warn("Outbox event {} failure update fenced by another worker; "
                        + "that worker owns the row now", event.id());
            }
        } catch (Exception statusUpdateFailure) {
            // Do not rethrow: continue with the rest of the batch and let stale
            // claim recovery reclaim this PROCESSING row later.
            incrementCounter("poll.outbox.events.status.update.failures.total");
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
