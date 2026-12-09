package com.polling.outbox;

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
 * Tunables for the Poll Service Kafka outbox relay.
 */
@Component
@ConfigurationProperties(prefix = "app.outbox.relay")
@Validated
@Getter
@Setter
public class PollOutboxRelayProperties {

    private boolean enabled = true;

    @Min(1)
    private int batchSize = 50;

    /** Maximum attempt count before a row is parked as FAILED. */
    @Min(1)
    private int maxRetries = 10;

    /** First retry delay; doubled after every failed attempt. */
    @Positive
    private long baseBackoffMs = 1000L;

    @Positive
    private long maxBackoffMs = 60000L;

    /** PROCESSING rows older than this are recoverable by another worker. */
    @PositiveOrZero
    private long staleClaimTimeoutMs = 300000L;

    @Positive
    private long pollIntervalMs = 1000L;

    /** Maximum time to wait for Kafka send confirmation before treating it as failed. */
    @Positive
    private long sendTimeoutMs = 30000L;

    @AssertTrue(message = "maxBackoffMs must be greater than or equal to baseBackoffMs")
    public boolean isMaxBackoffAtLeastBaseBackoff() {
        return maxBackoffMs >= baseBackoffMs;
    }
}
