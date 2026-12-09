package com.polling.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;

import java.time.Instant;
import java.util.UUID;

/**
 * Durable Kafka publication intent written in the same transaction as a vote
 * acceptance. A relay claims PENDING rows, publishes them, and marks them
 * PUBLISHED only after Kafka acknowledges the send.
 */
@Entity
@Table(name = "poll_outbox_events")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class PollOutboxEvent {

    public static final String VOTE_CAST_EVENT_TYPE = "VOTE_CAST";

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(name = "id", updatable = false, nullable = false)
    private UUID id;

    /** VoteCastEvent.eventId. UNIQUE prevents duplicate publication intents. */
    @Column(name = "event_id", nullable = false, unique = true)
    private UUID eventId;

    @Column(name = "event_type", nullable = false, length = 100)
    private String eventType;

    /** Kafka partition key, currently the pollId. */
    @Column(name = "aggregate_id", nullable = false)
    private UUID aggregateId;

    @Column(name = "payload", nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    @Builder.Default
    private Status status = Status.PENDING;

    @Column(name = "retry_count", nullable = false)
    @Builder.Default
    private int retryCount = 0;

    @CreationTimestamp
    @Column(name = "created_at", updatable = false, nullable = false)
    private Instant createdAt;

    @Column(name = "next_retry_at", nullable = false)
    @Builder.Default
    private Instant nextRetryAt = Instant.now();

    @Column(name = "claimed_at")
    private Instant claimedAt;

    @Column(name = "claim_token")
    private UUID claimToken;

    @Column(name = "published_at")
    private Instant publishedAt;

    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;

    public enum Status {
        PENDING, PROCESSING, PUBLISHED, FAILED
    }
}
