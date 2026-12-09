package com.polling.service;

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
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PollServiceTest {

    @Mock PollRepository pollRepository;
    @Mock UserRepository userRepository;
    @Mock VoteAcceptanceRepository voteAcceptanceRepository;
    @Mock PollOutboxRepository pollOutboxRepository;
    @Mock ResultsService resultsService;
    @Spy ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();
    @Spy MeterRegistry meterRegistry = new SimpleMeterRegistry();
    @InjectMocks PollService pollService;

    private User sampleUser() {
        return User.builder()
                .id(UUID.randomUUID())
                .email("alice@test.com")
                .name("Alice")
                .build();
    }

    private Poll samplePoll(User creator) {
        return Poll.builder()
                .pollId(UUID.randomUUID())
                .creator(creator)
                .question("Favorite color?")
                .options(List.of(
                        new Poll.PollOption("opt-1", "Red"),
                        new Poll.PollOption("opt-2", "Blue")))
                .startTime(Instant.now().minusSeconds(60))
                .endTime(Instant.now().plus(1, ChronoUnit.HOURS))
                .status(Poll.Status.ACTIVE)
                .build();
    }

    @Test
    void createPoll_success() {
        User creator = sampleUser();
        when(userRepository.findById(creator.getId())).thenReturn(Optional.of(creator));

        Poll savedPoll = samplePoll(creator);
        when(pollRepository.save(any(Poll.class))).thenReturn(savedPoll);

        CreatePollRequest req = new CreatePollRequest();
        req.setQuestion("Favorite color?");
        req.setOptions(List.of("Red", "Blue"));
        req.setEndTime(Instant.now().plus(1, ChronoUnit.HOURS));

        PollResponse response = pollService.createPoll(creator.getId(), req);

        assertThat(response.getQuestion()).isEqualTo("Favorite color?");
        assertThat(response.getOptions()).hasSize(2);
        verify(pollRepository).save(any(Poll.class));
    }

    @Test
    void castVote_persistsAcceptanceAndOutboxAtomically() throws Exception {
        User voter = sampleUser();
        Poll poll = samplePoll(voter);
        UUID pollId = poll.getPollId();
        UUID voterId = voter.getId();

        when(pollRepository.findById(pollId)).thenReturn(Optional.of(poll));
        when(voteAcceptanceRepository.existsByPollIdAndVoterId(pollId, voterId))
                .thenReturn(false);

        VoteRequest req = new VoteRequest();
        req.setOptionId("opt-1");

        pollService.castVote(pollId, voterId, req);

        ArgumentCaptor<VoteAcceptance> acceptanceCaptor =
                ArgumentCaptor.forClass(VoteAcceptance.class);
        verify(voteAcceptanceRepository).saveAndFlush(acceptanceCaptor.capture());
        assertThat(acceptanceCaptor.getValue().getPollId()).isEqualTo(pollId);
        assertThat(acceptanceCaptor.getValue().getVoterId()).isEqualTo(voterId);
        assertThat(acceptanceCaptor.getValue().getOptionId()).isEqualTo("opt-1");

        ArgumentCaptor<PollOutboxEvent> outboxCaptor =
                ArgumentCaptor.forClass(PollOutboxEvent.class);
        verify(pollOutboxRepository).save(outboxCaptor.capture());

        PollOutboxEvent outbox = outboxCaptor.getValue();
        assertThat(outbox.getEventType()).isEqualTo(PollOutboxEvent.VOTE_CAST_EVENT_TYPE);
        assertThat(outbox.getAggregateId()).isEqualTo(pollId);
        assertThat(outbox.getStatus()).isEqualTo(PollOutboxEvent.Status.PENDING);
        assertThat(outbox.getRetryCount()).isZero();
        assertThat(outbox.getNextRetryAt()).isNotNull();

        VoteCastEvent payload = objectMapper.readValue(outbox.getPayload(), VoteCastEvent.class);
        assertThat(payload.getEventId()).isEqualTo(outbox.getEventId());
        assertThat(payload.getPollId()).isEqualTo(pollId);
        assertThat(payload.getVoterId()).isEqualTo(voterId);
        assertThat(payload.getOptionId()).isEqualTo("opt-1");
    }

    @Test
    void castVote_duplicateVote_doesNotPersistOutbox() {
        User voter = sampleUser();
        Poll poll = samplePoll(voter);
        UUID pollId = poll.getPollId();
        UUID voterId = voter.getId();

        when(pollRepository.findById(pollId)).thenReturn(Optional.of(poll));
        when(voteAcceptanceRepository.existsByPollIdAndVoterId(pollId, voterId))
                .thenReturn(true);

        VoteRequest req = new VoteRequest();
        req.setOptionId("opt-1");

        assertThatThrownBy(() -> pollService.castVote(pollId, voterId, req))
                .isInstanceOf(DuplicateVoteException.class)
                .hasMessageContaining("already voted");

        verify(voteAcceptanceRepository, never()).saveAndFlush(any());
        verify(pollOutboxRepository, never()).save(any());
    }

    @Test
    void castVote_databaseDuplicateRace_doesNotPersistOutbox() {
        User voter = sampleUser();
        Poll poll = samplePoll(voter);
        UUID pollId = poll.getPollId();
        UUID voterId = voter.getId();

        when(pollRepository.findById(pollId)).thenReturn(Optional.of(poll));
        when(voteAcceptanceRepository.existsByPollIdAndVoterId(pollId, voterId))
                .thenReturn(false);
        when(voteAcceptanceRepository.saveAndFlush(any(VoteAcceptance.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate"));

        VoteRequest req = new VoteRequest();
        req.setOptionId("opt-1");

        assertThatThrownBy(() -> pollService.castVote(pollId, voterId, req))
                .isInstanceOf(DuplicateVoteException.class);

        verify(pollOutboxRepository, never()).save(any());
    }

    @Test
    void castVote_closedPoll_throws() {
        User voter = sampleUser();
        Poll poll = Poll.builder()
                .pollId(UUID.randomUUID())
                .creator(voter)
                .question("Q?")
                .options(List.of(new Poll.PollOption("opt-1", "Yes")))
                .startTime(Instant.now().minusSeconds(3600))
                .endTime(Instant.now().minusSeconds(1))
                .status(Poll.Status.ACTIVE)
                .build();

        when(pollRepository.findById(poll.getPollId())).thenReturn(Optional.of(poll));

        VoteRequest req = new VoteRequest();
        req.setOptionId("opt-1");

        assertThatThrownBy(() -> pollService.castVote(poll.getPollId(), voter.getId(), req))
                .isInstanceOf(PollClosedException.class);

        verifyNoInteractions(voteAcceptanceRepository, pollOutboxRepository);
    }

    @Test
    void castVote_invalidOption_throws() {
        User voter = sampleUser();
        Poll poll = samplePoll(voter);
        UUID pollId = poll.getPollId();
        UUID voterId = voter.getId();

        when(pollRepository.findById(pollId)).thenReturn(Optional.of(poll));

        VoteRequest req = new VoteRequest();
        req.setOptionId("INVALID_OPTION");

        assertThatThrownBy(() -> pollService.castVote(pollId, voterId, req))
                .isInstanceOf(InvalidOptionException.class);

        verifyNoInteractions(voteAcceptanceRepository, pollOutboxRepository);
    }

    @Test
    void getPoll_notFound_throws() {
        UUID pollId = UUID.randomUUID();
        when(pollRepository.findById(pollId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> pollService.getPoll(pollId))
                .isInstanceOf(PollNotFoundException.class);
    }
}
