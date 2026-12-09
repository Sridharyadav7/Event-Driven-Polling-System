package com.voteprocessor.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.net.URL;
import java.nio.file.Path;
import java.util.Locale;

/**
 * Fail-fast validation for production Kafka and Redis transport security.
 * Secret values are never logged.
 */
@Component
@Profile("prod")
@Slf4j
public class KafkaRedisSecurityValidator {

    public KafkaRedisSecurityValidator(KafkaSecurityProperties kafka,
                                       RedisTlsProperties redis) {
        validateKafka(kafka);
        validateRedis(redis);
        log.info("Production Kafka and Redis security configuration validated");
    }

    private static void validateKafka(KafkaSecurityProperties kafka) {
        String protocol = kafka.getProtocol();
        if (!StringUtils.hasText(protocol)) {
            throw new IllegalStateException("Required production property is missing: KAFKA_SECURITY_PROTOCOL");
        }
        String normalized = protocol.trim().toUpperCase(Locale.ROOT);
        if (!"SASL_SSL".equals(normalized) && !"SSL".equals(normalized)) {
            throw new IllegalStateException(
                    "KAFKA_SECURITY_PROTOCOL must be SASL_SSL or SSL in production");
        }

        if (normalized.startsWith("SASL")) {
            if (!StringUtils.hasText(kafka.getSaslMechanism())) {
                throw new IllegalStateException(
                        "Required production property is missing: KAFKA_SASL_MECHANISM");
            }
            boolean hasJaas = StringUtils.hasText(kafka.getSaslJaasConfig());
            boolean hasCredentials = StringUtils.hasText(kafka.getSaslUsername())
                    && StringUtils.hasText(kafka.getSaslPassword());
            if (!hasJaas && !hasCredentials) {
                throw new IllegalStateException(
                        "Kafka SASL requires KAFKA_SASL_JAAS_CONFIG or both "
                                + "KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD");
            }
        }

        validateStore("KAFKA_SSL_TRUSTSTORE_LOCATION",
                kafka.getSslTruststoreLocation(),
                kafka.getSslTruststorePassword(),
                kafka.getSslTruststoreType());
        validateStore("KAFKA_SSL_KEYSTORE_LOCATION",
                kafka.getSslKeystoreLocation(),
                kafka.getSslKeystorePassword(),
                kafka.getSslKeystoreType());
    }

    private static void validateRedis(RedisTlsProperties redis) {
        if (!redis.isTlsEnabled()) {
            throw new IllegalStateException(
                    "REDIS_TLS_ENABLED must be true in production");
        }
        validateStore("REDIS_SSL_TRUSTSTORE_LOCATION",
                redis.getTruststoreLocation(),
                redis.getTruststorePassword(),
                redis.getTruststoreType());
    }

    private static void validateStore(String name,
                                      String location,
                                      String password,
                                      String type) {
        if (!StringUtils.hasText(location)) {
            return;
        }
        if (!isReadable(location)) {
            throw new IllegalStateException(name + " is not readable: " + location);
        }
        String normalizedType = type == null ? "" : type.toUpperCase(Locale.ROOT);
        if (("JKS".equals(normalizedType) || "PKCS12".equals(normalizedType))
                && !StringUtils.hasText(password)) {
            throw new IllegalStateException(name + "_PASSWORD is required for " + type);
        }
    }

    private static boolean isReadable(String location) {
        try {
            if (location.startsWith("classpath:")) {
                String resource = location.substring("classpath:".length());
                return KafkaRedisSecurityValidator.class.getClassLoader().getResource(resource) != null;
            }
            if (location.startsWith("file:")) {
                return Path.of(new URL(location).toURI()).toFile().canRead();
            }
            return Path.of(location).toFile().canRead();
        } catch (Exception e) {
            return false;
        }
    }
}
