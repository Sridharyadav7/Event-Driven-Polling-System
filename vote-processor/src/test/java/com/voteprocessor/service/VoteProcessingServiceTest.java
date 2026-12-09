package com.voteprocessor.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.voteprocessor.entity.OutboxEvent;
import com.voteprocessor.event.VoteCastEvent;
import com.voteprocessor.outbox.OutboxPayload;
import com.voteprocessor.outbox.OutboxRelay;
import com.voteprocessor.repository.OutboxRepository;
import com.voteprocessor.repository.ProcessedEventRepository;
import com.voteprocessor.repository.VoteRepository;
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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class VoteProcessingServiceTest {

    @Mock VoteRepository voteRepository;
    @Mock ProcessedEventRepository processedEventRepository;
    @Mock OutboxRepository outboxRepository;
    @Spy  SimpleMeterRegistry meterRegistry;
    @Spy  ObjectMapper objectMapper = new ObjectMapper();
    @InjectMocks VoteProcessingService service;

    private VoteCastEvent sampleEvent() {
        return VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(UUID.randomUUID())
                .voterId(UUID.randomUUID())
                .optionId("opt-1")
                .timestamp(Instant.now())
                .build();
    }

    @Test
    void processVote_newEvent_insertsVoteCreatesOutboxAndMarksProcessed() throws Exception {
        VoteCastEvent event = sampleEvent();
        when(processedEventRepository.existsByEventId(event.getEventId())).thenReturn(false);
        when(voteRepository.insertIgnoreDuplicate(
                any(UUID.class), eq(event.getPollId()), eq(event.getVoterId()), eq("opt-1")))
                .thenReturn(1);

        service.processVote(event);

        verify(voteRepository).insertIgnoreDuplicate(
                any(UUID.class), eq(event.getPollId()), eq(event.getVoterId()), eq("opt-1"));

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());
        OutboxEvent outbox = outboxCaptor.getValue();
        assertThat(outbox.getEventId()).isEqualTo(event.getEventId());
        assertThat(outbox.getEventType()).isEqualTo(OutboxRelay.VOTE_COUNTER_EVENT_TYPE);
        assertThat(outbox.getStatus()).isEqualTo(OutboxEvent.Status.PENDING);
        assertThat(outbox.getRetryCount()).isZero();
        assertThat(outbox.getNextRetryAt()).isNotNull();

        OutboxPayload payload = objectMapper.readValue(outbox.getPayload(), OutboxPayload.class);
        assertThat(payload.pollId()).isEqualTo(event.getPollId());
        assertThat(payload.optionId()).isEqualTo("opt-1");

        verify(processedEventRepository)
                .insertIgnoreDuplicate(eq(event.getEventId()), any(Instant.class));
        assertThat(meterRegistry.get("votes.processed.total").counter().count()).isEqualTo(1.0);
    }

    @Test
    void processVote_duplicateEvent_skipsEverything() {
        VoteCastEvent event = sampleEvent();
        when(processedEventRepository.existsByEventId(event.getEventId())).thenReturn(true);

        service.processVote(event);

        verifyNoInteractions(voteRepository);
        verifyNoInteractions(outboxRepository);
        verify(processedEventRepository, never()).insertIgnoreDuplicate(any(), any());
    }

    @Test
    void processVote_duplicateVote_noOutboxButMarksProcessed() {
        VoteCastEvent event = sampleEvent();
        when(processedEventRepository.existsByEventId(event.getEventId())).thenReturn(false);
        // ON CONFLICT DO NOTHING — 0 rows inserted
        when(voteRepository.insertIgnoreDuplicate(any(), any(), any(), any())).thenReturn(0);

        service.processVote(event);

        verifyNoInteractions(outboxRepository);
        // Event must still be marked processed to prevent retry storms.
        verify(processedEventRepository)
                .insertIgnoreDuplicate(eq(event.getEventId()), any(Instant.class));
    }

    @Test
    void processVote_dataIntegrityViolation_propagatesAndWritesNothing() {
        VoteCastEvent event = sampleEvent();
        when(processedEventRepository.existsByEventId(event.getEventId())).thenReturn(false);
        when(voteRepository.insertIgnoreDuplicate(any(), any(), any(), any()))
                .thenThrow(new DataIntegrityViolationException("foreign key violation"));

        assertThatThrownBy(() -> service.processVote(event))
                .isInstanceOf(DataIntegrityViolationException.class);

        verifyNoInteractions(outboxRepository);
        verify(processedEventRepository, never()).insertIgnoreDuplicate(any(), any());
        assertThat(meterRegistry.get("votes.processing.errors.total").counter().count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.find("votes.skipped.duplicate.total").counter()).isNull();
    }
}
