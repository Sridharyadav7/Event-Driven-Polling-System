package com.polling.repository;

import com.polling.entity.PollOutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public interface PollOutboxRepository extends JpaRepository<PollOutboxEvent, UUID> {

    Optional<PollOutboxEvent> findByEventId(UUID eventId);

    long countByAggregateId(UUID aggregateId);
}
