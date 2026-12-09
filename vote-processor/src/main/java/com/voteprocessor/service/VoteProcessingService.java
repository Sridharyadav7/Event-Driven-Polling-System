package com.voteprocessor.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.voteprocessor.entity.OutboxEvent;
import com.voteprocessor.event.VoteCastEvent;
import com.voteprocessor.outbox.OutboxPayload;
import com.voteprocessor.outbox.OutboxRelay;
import com.voteprocessor.repository.OutboxRepository;
import com.voteprocessor.repository.ProcessedEventRepository;
import com.voteprocessor.repository.VoteRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.UUID;

/**
 * Core idempotent vote processing logic:
 *
 * 1. Check processed_events table — skip if eventId already seen.
 * 2. INSERT ... ON CONFLICT DO NOTHING (handles concurrent duplicate votes at DB level).
 * 3. If a new vote row was inserted, write an outbox_events row in the SAME transaction.
 * 4. Mark the Kafka event as processed in the SAME transaction.
 * 5. Commit. The Kafka consumer acknowledges only after this method returns.
 *
 * Redis is not touched here. A separate relay applies the outbox row to Redis,
 * which keeps the database transaction free of external I/O.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class VoteProcessingService {

    private final VoteRepository voteRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    @Transactional
    public void processVote(VoteCastEvent event) {
        log.info("Processing VoteCastEvent {} for poll {} voter {}",
                event.getEventId(), event.getPollId(), event.getVoterId());

        // Step 1: Idempotency check using processed_events table
        if (processedEventRepository.existsByEventId(event.getEventId())) {
            log.info("Duplicate event {} — already processed, skipping", event.getEventId());
            incrementCounterAfterCommit("votes.skipped.duplicate.total");
            return;
        }

        // Step 2: Insert vote with ON CONFLICT DO NOTHING.
        // Returns 1 if inserted, 0 if the unique constraint (poll_id, voter_id) prevented it.
        int inserted;
        try {
            inserted = voteRepository.insertIgnoreDuplicate(
                    UUID.randomUUID(),
                    event.getPollId(),
                    event.getVoterId(),
                    event.getOptionId()
            );
        } catch (DataIntegrityViolationException e) {
            // ON CONFLICT covers the expected duplicate-vote race. Any other
            // constraint violation (for example a missing poll/voter FK) must
            // roll the transaction back so Kafka can redeliver or route to DLT.
            // It is NOT a duplicate vote and must not be counted as one.
            incrementCounter("votes.processing.errors.total");
            log.warn("Vote insert failed for poll {} voter {}: {}",
                    event.getPollId(), event.getVoterId(), e.getMessage());
            throw e;
        }

        if (inserted > 0) {
            // Step 3: Persist the Redis counter update intent atomically with the vote.
            outboxRepository.save(OutboxEvent.builder()
                    .eventId(event.getEventId())
                    .eventType(OutboxRelay.VOTE_COUNTER_EVENT_TYPE)
                    .payload(serializePayload(event))
                    .status(OutboxEvent.Status.PENDING)
                    .retryCount(0)
                    .nextRetryAt(Instant.now())
                    .build());
            incrementCounterAfterCommit("votes.processed.total");
            log.info("Vote inserted for poll {} voter {}", event.getPollId(), event.getVoterId());
        } else {
            // Vote already in DB (duplicate from a different event path).
            log.info("Vote already exists in DB for poll {} voter {} — no DB change",
                    event.getPollId(), event.getVoterId());
            incrementCounterAfterCommit("votes.skipped.duplicate.total");
        }

        // Step 4: Mark this event as processed — prevents reprocessing on Kafka redeliver.
        processedEventRepository.insertIgnoreDuplicate(event.getEventId(), Instant.now());

        log.info("Event {} marked as processed", event.getEventId());
    }

    private String serializePayload(VoteCastEvent event) {
        try {
            return objectMapper.writeValueAsString(
                    new OutboxPayload(event.getPollId(), event.getOptionId()));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(
                    "Failed to serialize outbox payload for event " + event.getEventId(), e);
        }
    }

    private void incrementCounterAfterCommit(String name) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                    new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            incrementCounter(name);
                        }
                    });
            return;
        }
        incrementCounter(name);
    }

    private void incrementCounter(String name) {
        Counter.builder(name).register(meterRegistry).increment();
    }
}
