package com.voteprocessor.outbox;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.UUID;

/**
 * JSON payload persisted in outbox_events.payload.
 * Contains exactly the information required to update the Redis live counter.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record OutboxPayload(UUID pollId, String optionId) {
}
