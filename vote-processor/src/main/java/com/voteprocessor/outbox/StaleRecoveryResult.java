package com.voteprocessor.outbox;

import java.util.UUID;

/**
 * Outcome of recovering one abandoned PROCESSING row.
 */
public record StaleRecoveryResult(UUID id, String status) {
}
