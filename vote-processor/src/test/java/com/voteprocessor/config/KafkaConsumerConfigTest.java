package com.voteprocessor.config;

import com.voteprocessor.event.VoteCastEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaConsumerConfigTest {

    @Mock KafkaTemplate<String, VoteCastEvent> kafkaTemplate;
    @Mock Consumer<String, VoteCastEvent> consumer;
    @Mock MessageListenerContainer container;
    @Mock RetryListener retryListener;

    private KafkaConsumerConfig config;

    @BeforeEach
    void setUp() {
        config = new KafkaConsumerConfig(new KafkaSecurityProperties());
        ReflectionTestUtils.setField(config, "voteCastDltTopic", "vote_cast.DLT");
    }

    @Test
    void dltTopicUsesAivenPartitionAndReplicationSettings() {
        NewTopic topic = config.voteCastDltTopic();

        assertThat(topic.name()).isEqualTo("vote_cast.DLT");
        assertThat(topic.numPartitions()).isEqualTo(2);
        assertThat(topic.replicationFactor()).isEqualTo((short) 2);
    }

    @Test
    @SuppressWarnings("unchecked")
    void exhaustedRetriesPublishOriginalPayloadAndExceptionMetadataToDlt() {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        DefaultErrorHandler errorHandler = config.kafkaErrorHandler(kafkaTemplate);

        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(UUID.randomUUID())
                .voterId(UUID.randomUUID())
                .optionId("opt-1")
                .timestamp(Instant.now())
                .build();
        ConsumerRecord<String, VoteCastEvent> record =
                new ConsumerRecord<>("vote_cast", 0, 99L, "key", event);
        RuntimeException failure = new RuntimeException("processing failed");

        // Initial delivery plus three bounded retry attempts.
        for (int attempt = 0; attempt < 4; attempt++) {
            errorHandler.handleOne(failure, record, consumer, container);
        }

        ArgumentCaptor<ProducerRecord> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, VoteCastEvent> deadLetter = captor.getValue();
        assertThat(deadLetter.topic()).isEqualTo("vote_cast.DLT");
        assertThat(deadLetter.value()).isSameAs(event);

        Header exceptionType = deadLetter.headers().lastHeader("kafka_dlt-exception-fqcn");
        Header originalTopic = deadLetter.headers().lastHeader("kafka_dlt-original-topic");
        assertThat(exceptionType).isNotNull();
        assertThat(new String(exceptionType.value(), StandardCharsets.UTF_8))
                .isEqualTo(RuntimeException.class.getName());
        assertThat(originalTopic).isNotNull();
        assertThat(new String(originalTopic.value(), StandardCharsets.UTF_8))
                .isEqualTo("vote_cast");
    }

    @Test
    void dltPublicationFailureIsNotTreatedAsRecovered() {
        CompletableFuture<SendResult<String, VoteCastEvent>> failedSend =
                new CompletableFuture<>();
        failedSend.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedSend);

        DefaultErrorHandler errorHandler = config.kafkaErrorHandler(kafkaTemplate);
        errorHandler.setRetryListeners(retryListener);

        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(UUID.randomUUID())
                .voterId(UUID.randomUUID())
                .optionId("opt-1")
                .timestamp(Instant.now())
                .build();
        ConsumerRecord<String, VoteCastEvent> record =
                new ConsumerRecord<>("vote_cast", 0, 100L, "key", event);
        RuntimeException failure = new RuntimeException("processing failed");

        boolean recovered = false;
        for (int attempt = 0; attempt < 4; attempt++) {
            recovered = errorHandler.handleOne(failure, record, consumer, container);
        }

        assertThat(recovered).isFalse();
        ArgumentCaptor<Exception> recoveryFailure = ArgumentCaptor.forClass(Exception.class);
        verify(retryListener).recoveryFailed(eq(record), eq(failure), recoveryFailure.capture());
        assertThat(recoveryFailure.getValue())
                .isInstanceOf(KafkaException.class)
                .hasMessageContaining("Dead-letter publication");
        verify(kafkaTemplate).send(any(ProducerRecord.class));
    }

    @Test
    void dltPublicationFailureDoesNotCommitOriginalOffset() {
        CompletableFuture<SendResult<String, VoteCastEvent>> failedSend =
                new CompletableFuture<>();
        failedSend.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedSend);

        DefaultErrorHandler errorHandler = config.kafkaErrorHandler(kafkaTemplate);

        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(UUID.randomUUID())
                .voterId(UUID.randomUUID())
                .optionId("opt-1")
                .timestamp(Instant.now())
                .build();
        ConsumerRecord<String, VoteCastEvent> record =
                new ConsumerRecord<>("vote_cast", 0, 101L, "key", event);
        RuntimeException failure = new RuntimeException("processing failed");

        // DefaultErrorHandler.seekAfterError is true, so the container uses
        // handleRemaining for record listeners.
        for (int attempt = 0; attempt < 4; attempt++) {
            assertThatThrownBy(() -> errorHandler.handleRemaining(
                    failure, List.of(record), consumer, container))
                    .isInstanceOf(org.springframework.kafka.KafkaException.class);
        }

        verify(consumer, never()).commitSync(anyMap());
        verify(consumer, never()).commitSync(anyMap(), any(Duration.class));
        verify(consumer, never()).commitAsync(
                org.mockito.ArgumentMatchers.<TopicPartition, OffsetAndMetadata>anyMap(),
                any(OffsetCommitCallback.class));
        verify(kafkaTemplate).send(any(ProducerRecord.class));
    }
}
