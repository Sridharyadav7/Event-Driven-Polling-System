package com.voteprocessor.repository;

import com.voteprocessor.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.UUID;

@Repository
public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

    boolean existsByEventId(UUID eventId);

    /**
     * Idempotent insert for the consumer dedup table. Concurrent deliveries of
     * the same Kafka event may both pass the existsBy check, so the database
     * unique constraint is the final arbiter.
     */
    @Modifying
    @Query(value = """
            INSERT INTO processed_events (event_id, processed_at)
            VALUES (:eventId, :processedAt)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIgnoreDuplicate(@Param("eventId") UUID eventId,
                              @Param("processedAt") Instant processedAt);
}
