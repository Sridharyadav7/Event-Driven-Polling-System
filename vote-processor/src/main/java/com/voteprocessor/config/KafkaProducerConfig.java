package com.voteprocessor.config;

import com.voteprocessor.event.VoteCastEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import lombok.RequiredArgsConstructor;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Kafka producer configuration for the VoteProcessor.
 * Supports DLT publication and integration-test event publishing.
 */
@Configuration
@RequiredArgsConstructor
public class KafkaProducerConfig {

    private final KafkaSecurityProperties kafkaSecurityProperties;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    @SuppressWarnings({"rawtypes", "unchecked"})
    public ProducerFactory<String, VoteCastEvent> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        kafkaSecurityProperties.applyTo(config);

        Map<Class<?>, Serializer<?>> valueSerializers = new LinkedHashMap<>();
        valueSerializers.put(VoteCastEvent.class, new JsonSerializer<>());
        // Deserialization failures are published to the DLT as the original byte[].
        valueSerializers.put(byte[].class, new ByteArraySerializer());
        Serializer<VoteCastEvent> valueSerializer =
                (Serializer) new DelegatingByTypeSerializer(valueSerializers);

        return new DefaultKafkaProducerFactory<>(config,
                new StringSerializer(), valueSerializer);
    }

    @Bean
    public KafkaTemplate<String, VoteCastEvent> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
