package com.polling.config;

import com.polling.event.VoteCastEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;
import lombok.RequiredArgsConstructor;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka producer configuration for the Poll Service.
 * Creates the vote_cast topic with 2 partitions and replication factor 2 for Aiven.
 */
@Configuration
@RequiredArgsConstructor
public class KafkaConfig {

    private final KafkaSecurityProperties kafkaSecurityProperties;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    public static final String VOTE_CAST_TOPIC = "vote_cast";

    @Bean
    public NewTopic voteCastTopic() {
        return TopicBuilder.name(VOTE_CAST_TOPIC)
                .partitions(2)
                .replicas(2)
                .build();
    }

    @Bean
    public ProducerFactory<String, VoteCastEvent> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        // Idempotent producer avoids duplicate messages on network retries
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, 3);
        kafkaSecurityProperties.applyTo(config);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, VoteCastEvent> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
