package com.voteprocessor.config;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaAdminConfigTest {

    @Test
    void devConfigurationKeepsKafkaAdminUnsecured() {
        KafkaProperties properties = new KafkaProperties();
        properties.setBootstrapServers(List.of("localhost:9092"));

        KafkaAdmin admin = new KafkaAdminConfig(new KafkaSecurityProperties())
                .kafkaAdmin(properties, sslBundles());

        Map<String, Object> config = admin.getConfigurationProperties();
        assertThat(config.get(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG))
                .isNotEqualTo("SASL_SSL");
        assertThat(config).doesNotContainKey(SaslConfigs.SASL_MECHANISM);
        assertThat(config).doesNotContainKey(SaslConfigs.SASL_JAAS_CONFIG);
    }

    @Test
    void productionSecurityIsAppliedToKafkaAdmin() {
        KafkaProperties properties = new KafkaProperties();
        properties.setBootstrapServers(List.of("broker:9093"));

        KafkaSecurityProperties security = new KafkaSecurityProperties();
        security.setProtocol("SASL_SSL");
        security.setSaslMechanism("SCRAM-SHA-512");
        security.setSaslUsername("user");
        security.setSaslPassword("password");

        KafkaAdmin admin = new KafkaAdminConfig(security)
                .kafkaAdmin(properties, sslBundles());

        Map<String, Object> config = admin.getConfigurationProperties();
        assertThat(config)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
        assertThat(config.get(SaslConfigs.SASL_JAAS_CONFIG).toString())
                .contains("ScramLoginModule")
                .contains("user");
    }

    @SuppressWarnings("unchecked")
    private ObjectProvider<SslBundles> sslBundles() {
        ObjectProvider<SslBundles> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(null);
        return provider;
    }
}
