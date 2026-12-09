package com.voteprocessor.outbox;

import java.util.UUID;

/**
 * Immutable snapshot of an outbox row claimed by a relay worker.
 * The claimToken is intentionally not part of the row data: all updates are
 * fenced by the token passed alongside this snapshot.
 */
public record ClaimedOutboxEvent(
        UUID id,
        UUID eventId,
        String eventType,
        String payload,
        int retryCount
) {
}
