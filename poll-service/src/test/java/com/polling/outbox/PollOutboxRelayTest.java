package com.polling.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.polling.config.KafkaConfig;
import com.polling.event.VoteCastEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PollOutboxRelayTest {

    @Mock PollOutboxRelayService outboxRelayService;
    @Mock KafkaTemplate<String, VoteCastEvent> kafkaTemplate;

    @Test
    void successfulKafkaAckMarksOutboxPublished() throws Exception {
        PollOutboxRelayProperties properties = properties();
        PollOutboxRelay relay = new PollOutboxRelay(
                outboxRelayService, kafkaTemplate,
                new ObjectMapper().findAndRegisterModules(),
                new SimpleMeterRegistry(), properties);

        ClaimedPollOutboxEvent row = claimedRow(0);
        when(outboxRelayService.recoverStaleClaims(any())).thenReturn(List.of());
        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(row));

        SendResult<String, VoteCastEvent> sendResult = mock(SendResult.class);
        RecordMetadata metadata = mock(RecordMetadata.class);
        when(metadata.partition()).thenReturn(0);
        when(metadata.offset()).thenReturn(42L);
        when(sendResult.getRecordMetadata()).thenReturn(metadata);
        when(kafkaTemplate.send(eq(KafkaConfig.VOTE_CAST_TOPIC),
                eq(row.aggregateId().toString()), any(VoteCastEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));
        when(outboxRelayService.markPublished(eq(row.id()), any())).thenReturn(true);

        relay.relayOnce();

        verify(outboxRelayService).markPublished(eq(row.id()), any(UUID.class));
        verify(outboxRelayService, never()).markFailed(any(), any(), anyString());
    }

    @Test
    void failedKafkaPublicationIsRetriedAndNotMarkedPublished() throws Exception {
        PollOutboxRelayProperties properties = properties();
        PollOutboxRelay relay = new PollOutboxRelay(
                outboxRelayService, kafkaTemplate,
                new ObjectMapper().findAndRegisterModules(),
                new SimpleMeterRegistry(), properties);

        ClaimedPollOutboxEvent row = claimedRow(1);
        when(outboxRelayService.recoverStaleClaims(any())).thenReturn(List.of());
        when(outboxRelayService.claimBatch(any())).thenReturn(List.of(row));

        CompletableFuture<SendResult<String, VoteCastEvent>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafkaTemplate.send(eq(KafkaConfig.VOTE_CAST_TOPIC),
                eq(row.aggregateId().toString()), any(VoteCastEvent.class)))
                .thenReturn(failed);
        when(outboxRelayService.markFailed(eq(row), any(), contains("broker unavailable")))
                .thenReturn(true);

        relay.relayOnce();

        verify(outboxRelayService).markFailed(
                eq(row), any(UUID.class), contains("broker unavailable"));
        verify(outboxRelayService, never()).markPublished(any(), any());
    }

    private PollOutboxRelayProperties properties() {
        PollOutboxRelayProperties properties = new PollOutboxRelayProperties();
        properties.setEnabled(true);
        properties.setMaxRetries(3);
        properties.setBaseBackoffMs(100);
        properties.setMaxBackoffMs(1000);
        properties.setSendTimeoutMs(1000);
        return properties;
    }

    private ClaimedPollOutboxEvent claimedRow(int retryCount) throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(eventId)
                .pollId(pollId)
                .voterId(UUID.randomUUID())
                .optionId("opt-1")
                .timestamp(Instant.now())
                .build();
        String payload = new ObjectMapper().findAndRegisterModules().writeValueAsString(event);
        return new ClaimedPollOutboxEvent(
                UUID.randomUUID(), eventId,
                com.polling.entity.PollOutboxEvent.VOTE_CAST_EVENT_TYPE,
                pollId, payload, retryCount);
    }
}
