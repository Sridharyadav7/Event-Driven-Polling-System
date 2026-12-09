package com.voteprocessor.config;

import com.voteprocessor.event.VoteCastEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import lombok.RequiredArgsConstructor;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka consumer configuration with:
 * - Manual acknowledgment for reliable offset management.
 * - Bounded in-process retries with exponential backoff.
 * - Dead Letter Topic publishing after retries are exhausted.
 *
 * The listener deliberately does not acknowledge failed records. Exceptions
 * propagate to this error handler; only a successful DLT publication is
 * treated as a terminal recovery and allows the offset to advance.
 */
@Configuration
@RequiredArgsConstructor
public class KafkaConsumerConfig {

    private final KafkaSecurityProperties kafkaSecurityProperties;

    private static final long INITIAL_RETRY_INTERVAL_MS = 1000L;
    private static final long MAX_RETRY_INTERVAL_MS = 5000L;
    private static final int MAX_RETRIES = 3;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id:vote-processor-group}")
    private String groupId;

    @Value("${kafka.topic.vote-cast-dlt:vote_cast.DLT}")
    private String voteCastDltTopic;

    @Bean
    public ConsumerFactory<String, VoteCastEvent> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.voteprocessor.event,com.polling.event");
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE, VoteCastEvent.class.getName());
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        kafkaSecurityProperties.applyTo(config);
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public org.apache.kafka.clients.admin.NewTopic voteCastDltTopic() {
        return TopicBuilder.name(voteCastDltTopic)
                .partitions(2)
                .replicas(2)
                .build();
    }

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, VoteCastEvent> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, exception) -> new org.apache.kafka.common.TopicPartition(
                        voteCastDltTopic, record.partition()));
        // Wait for the broker acknowledgement; surface publication failures so the
        // original record is not treated as recovered.
        recoverer.setFailIfSendResultIsError(true);

        ExponentialBackOffWithMaxRetries backOff =
                new ExponentialBackOffWithMaxRetries(MAX_RETRIES);
        backOff.setInitialInterval(INITIAL_RETRY_INTERVAL_MS);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(MAX_RETRY_INTERVAL_MS);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
        // DLT publication is an explicit terminal recovery decision. Only after
        // it succeeds may the failed record's offset be committed.
        errorHandler.setCommitRecovered(true);
        return errorHandler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, VoteCastEvent> kafkaListenerContainerFactory(
            DefaultErrorHandler kafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, VoteCastEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        // Manual acknowledgment: commit offset only after successful processing
        // or after the error handler publishes the record to the DLT.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        // Parallelism: 2 threads (one per partition)
        factory.setConcurrency(2);
        return factory;
    }
}
