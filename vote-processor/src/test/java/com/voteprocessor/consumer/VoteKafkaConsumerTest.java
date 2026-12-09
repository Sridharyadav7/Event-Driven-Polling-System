package com.voteprocessor.consumer;

import com.voteprocessor.event.VoteCastEvent;
import com.voteprocessor.service.VoteProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class VoteKafkaConsumerTest {

    @Mock VoteProcessingService voteProcessingService;
    @Mock Acknowledgment acknowledgment;

    @Test
    void acknowledgesOnlyAfterProcessingReturns() {
        VoteKafkaConsumer consumer = new VoteKafkaConsumer(voteProcessingService);
        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(UUID.randomUUID())
                .voterId(UUID.randomUUID())
                .optionId("opt-1")
                .timestamp(Instant.now())
                .build();
        ConsumerRecord<String, VoteCastEvent> record =
                new ConsumerRecord<>("vote_cast", 0, 42L, "key", event);

        consumer.consumeVoteCastEvent(record, acknowledgment);

        InOrder inOrder = inOrder(voteProcessingService, acknowledgment);
        inOrder.verify(voteProcessingService).processVote(event);
        inOrder.verify(acknowledgment).acknowledge();
    }

    @Test
    void failureIsPropagatedAndRecordIsNotAcknowledged() {
        VoteKafkaConsumer consumer = new VoteKafkaConsumer(voteProcessingService);
        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(UUID.randomUUID())
                .voterId(UUID.randomUUID())
                .optionId("opt-1")
                .timestamp(Instant.now())
                .build();
        ConsumerRecord<String, VoteCastEvent> record =
                new ConsumerRecord<>("vote_cast", 0, 43L, "key", event);

        doThrow(new RuntimeException("database unavailable"))
                .when(voteProcessingService).processVote(event);

        assertThatThrownBy(() -> consumer.consumeVoteCastEvent(record, acknowledgment))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("database unavailable");

        verify(voteProcessingService).processVote(event);
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void redeliverySucceedsAfterTransientFailure() {
        VoteKafkaConsumer consumer = new VoteKafkaConsumer(voteProcessingService);
        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(UUID.randomUUID())
                .voterId(UUID.randomUUID())
                .optionId("opt-1")
                .timestamp(Instant.now())
                .build();
        ConsumerRecord<String, VoteCastEvent> record =
                new ConsumerRecord<>("vote_cast", 0, 44L, "key", event);

        doThrow(new RuntimeException("transient database error"))
                .doNothing()
                .when(voteProcessingService).processVote(event);

        assertThatThrownBy(() -> consumer.consumeVoteCastEvent(record, acknowledgment))
                .isInstanceOf(RuntimeException.class);
        verifyNoInteractions(acknowledgment);

        consumer.consumeVoteCastEvent(record, acknowledgment);

        verify(voteProcessingService, times(2)).processVote(event);
        verify(acknowledgment).acknowledge();
    }
}
