package com.polling.outbox;

import java.util.UUID;

/**
 * Immutable snapshot of a claimed Poll Service outbox row.
 */
public record ClaimedPollOutboxEvent(
        UUID id,
        UUID eventId,
        String eventType,
        UUID aggregateId,
        String payload,
        int retryCount
) {
}
