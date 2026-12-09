package com.voteprocessor.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaRedisSecurityValidatorTest {

    @Test
    void validSecurityConfigurationPasses() {
        assertThatCode(() -> new KafkaRedisSecurityValidator(
                kafka("SASL_SSL", "SCRAM-SHA-512"),
                redis(true)))
                .doesNotThrowAnyException();
    }

    @Test
    void missingKafkaProtocolFails() {
        assertThatThrownBy(() -> new KafkaRedisSecurityValidator(
                kafka(null, "SCRAM-SHA-512"),
                redis(true)))
                .hasMessageContaining("KAFKA_SECURITY_PROTOCOL");
    }

    @Test
    void insecureKafkaProtocolFails() {
        assertThatThrownBy(() -> new KafkaRedisSecurityValidator(
                kafka("PLAINTEXT", "SCRAM-SHA-512"),
                redis(true)))
                .hasMessageContaining("SASL_SSL or SSL");
    }

    @Test
    void missingSaslCredentialsFails() {
        KafkaSecurityProperties kafka = kafka("SASL_SSL", "SCRAM-SHA-512");
        kafka.setSaslJaasConfig(null);
        kafka.setSaslUsername(null);
        kafka.setSaslPassword(null);

        assertThatThrownBy(() -> new KafkaRedisSecurityValidator(kafka, redis(true)))
                .hasMessageContaining("KAFKA_SASL_JAAS_CONFIG");
    }

    @Test
    void redisTlsRequiredFailsWhenDisabled() {
        assertThatThrownBy(() -> new KafkaRedisSecurityValidator(
                kafka("SASL_SSL", "SCRAM-SHA-512"),
                redis(false)))
                .hasMessageContaining("REDIS_TLS_ENABLED");
    }

    private KafkaSecurityProperties kafka(String protocol, String mechanism) {
        KafkaSecurityProperties properties = new KafkaSecurityProperties();
        properties.setProtocol(protocol);
        properties.setSaslMechanism(mechanism);
        properties.setSaslUsername("user");
        properties.setSaslPassword("password");
        return properties;
    }

    private RedisTlsProperties redis(boolean tls) {
        RedisTlsProperties properties = new RedisTlsProperties();
        properties.setTlsEnabled(tls);
        return properties;
    }
}
