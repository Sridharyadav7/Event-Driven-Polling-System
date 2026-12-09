package com.polling.outbox;

import java.util.UUID;

/**
 * Outcome of recovering one abandoned PROCESSING outbox row.
 */
public record StalePollOutboxRecovery(UUID id, String status) {
}
