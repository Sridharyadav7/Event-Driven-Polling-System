package com.polling.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.polling.dto.CreatePollRequest;
import com.polling.dto.PollResponse;
import com.polling.dto.VoteRequest;
import com.polling.entity.Poll;
import com.polling.entity.PollOutboxEvent;
import com.polling.entity.User;
import com.polling.entity.VoteAcceptance;
import com.polling.event.VoteCastEvent;
import com.polling.exception.*;
import com.polling.repository.PollOutboxRepository;
import com.polling.repository.PollRepository;
import com.polling.repository.UserRepository;
import com.polling.repository.VoteAcceptanceRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Core business logic for poll management and vote submission.
 *
 * Vote flow:
 * 1. Validate poll is active and option is valid.
 * 2. Reject duplicate votes early with HTTP 409.
 * 3. Persist the vote acceptance and its Kafka outbox event in one transaction.
 * 4. Return 200 once the transaction commits. The outbox relay publishes the
 *    event asynchronously and VoteProcessor handles the projection/Redis writes.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class PollService {

    private final PollRepository pollRepository;
    private final UserRepository userRepository;
    private final VoteAcceptanceRepository voteAcceptanceRepository;
    private final PollOutboxRepository pollOutboxRepository;
    private final ObjectMapper objectMapper;
    private final ResultsService resultsService;
    private final MeterRegistry meterRegistry;

    @Transactional
    public PollResponse createPoll(UUID creatorId, CreatePollRequest request) {
        User creator = userRepository.findById(creatorId)
                .orElseThrow(() -> new RuntimeException("User not found: " + creatorId));

        List<Poll.PollOption> options = request.getOptions().stream()
                .map(text -> Poll.PollOption.builder()
                        .optionId(UUID.randomUUID().toString())
                        .text(text)
                        .build())
                .collect(Collectors.toList());

        Poll poll = Poll.builder()
                .creator(creator)
                .question(request.getQuestion())
                .options(options)
                .startTime(Instant.now())
                .endTime(request.getEndTime())
                .status(Poll.Status.ACTIVE)
                .build();

        poll = pollRepository.save(poll);
        log.info("Poll created: {} by user: {}", poll.getPollId(), creatorId);

        // Track custom metric
        Counter.builder("polls.created.total")
                .description("Total polls created")
                .register(meterRegistry)
                .increment();

        return toResponse(poll);
    }

    @Transactional(readOnly = true)
    public Page<PollResponse> listPolls(Pageable pageable) {
        return pollRepository.findAllByOrderByCreatedAtDesc(pageable)
                .map(this::toResponse);
    }

    @Transactional(readOnly = true)
    public PollResponse getPoll(UUID pollId) {
        Poll poll = findActivePollOrThrow(pollId);
        PollResponse response = toResponse(poll);
        response.setVoteCounts(resultsService.getVoteCounts(pollId));
        return response;
    }

    /**
     * Cast a vote:
     * - Validates poll is active and optionId is valid.
     * - Rejects duplicate vote early with HTTP 409.
     * - Persists the vote acceptance and its Kafka publication intent atomically.
     * - Returns after the database commit; publication is handled by the relay.
     */
    @Transactional
    public void castVote(UUID pollId, UUID voterId, VoteRequest request) {
        Poll poll = pollRepository.findById(pollId)
                .orElseThrow(() -> new PollNotFoundException("Poll not found: " + pollId));

        if (!poll.isActive()) {
            throw new PollClosedException("Poll " + pollId + " is closed or expired");
        }

        // Validate optionId belongs to this poll
        boolean validOption = poll.getOptions().stream()
                .anyMatch(o -> o.getOptionId().equals(request.getOptionId()));
        if (!validOption) {
            throw new InvalidOptionException("Option '" + request.getOptionId() + "' is not valid for this poll");
        }

        // Fast duplicate path. The unique constraint below is the final arbiter
        // for concurrent duplicate requests.
        if (voteAcceptanceRepository.existsByPollIdAndVoterId(pollId, voterId)) {
            throw new DuplicateVoteException("User has already voted on poll " + pollId);
        }

        try {
            voteAcceptanceRepository.saveAndFlush(VoteAcceptance.builder()
                    .pollId(pollId)
                    .voterId(voterId)
                    .optionId(request.getOptionId())
                    .build());
        } catch (DataIntegrityViolationException e) {
            throw new DuplicateVoteException("User has already voted on poll " + pollId);
        }

        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(pollId)
                .voterId(voterId)
                .optionId(request.getOptionId())
                .timestamp(Instant.now())
                .build();

        // The outbox row and acceptance row commit together. No Kafka call is
        // made in the request transaction.
        pollOutboxRepository.save(PollOutboxEvent.builder()
                .eventId(event.getEventId())
                .eventType(PollOutboxEvent.VOTE_CAST_EVENT_TYPE)
                .aggregateId(pollId)
                .payload(serialize(event))
                .status(PollOutboxEvent.Status.PENDING)
                .nextRetryAt(Instant.now())
                .build());

        recordAcceptedVote();
        log.info("Queued VoteCastEvent {} for poll {} by voter {}",
                event.getEventId(), pollId, voterId);
    }

    /** Scheduled job: closes polls whose end time has passed. Runs every minute. */
    @Scheduled(fixedDelayString = "${app.poll.close-check-interval-ms:60000}")
    @Transactional
    public void closeExpiredPolls() {
        int closed = pollRepository.closeExpiredPolls(Instant.now());
        if (closed > 0) {
            log.info("Closed {} expired polls", closed);
        }
    }

    // ---- Mapper ----

    private PollResponse toResponse(Poll poll) {
        PollResponse response = new PollResponse();
        response.setPollId(poll.getPollId());
        response.setQuestion(poll.getQuestion());
        response.setStartTime(poll.getStartTime());
        response.setEndTime(poll.getEndTime());
        response.setStatus(poll.getStatus());
        response.setCreatedAt(poll.getCreatedAt());
        response.setCreatorId(poll.getCreator().getId());
        response.setCreatorEmail(poll.getCreator().getEmail());

        List<PollResponse.OptionDto> optionDtos = poll.getOptions().stream()
                .map(o -> {
                    PollResponse.OptionDto dto = new PollResponse.OptionDto();
                    dto.setOptionId(o.getOptionId());
                    dto.setText(o.getText());
                    return dto;
                }).collect(Collectors.toList());
        response.setOptions(optionDtos);
        return response;
    }

    private Poll findActivePollOrThrow(UUID pollId) {
        return pollRepository.findById(pollId)
                .orElseThrow(() -> new PollNotFoundException("Poll not found: " + pollId));
    }

    private String serialize(VoteCastEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(
                    "Failed to serialize outbox payload for event " + event.getEventId(), e);
        }
    }

    private void recordAcceptedVote() {
        Runnable increment = () -> {
            incrementCounter("votes.submitted.total");
            incrementCounter("poll.outbox.events.enqueued.total");
        };
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                    new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            increment.run();
                        }
                    });
        } else {
            increment.run();
        }
    }

    private void incrementCounter(String name) {
        Counter.builder(name).register(meterRegistry).increment();
    }
}
