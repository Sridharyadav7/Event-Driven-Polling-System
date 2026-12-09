package com.polling.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;

/**
 * Fail-fast validation for the production profile.
 *
 * Only property names are included in failure messages; secret values are never
 * logged or exposed.
 */
@Component
@Profile("prod")
@Slf4j
public class ProductionConfigurationValidator {

    private static final Set<String> KNOWN_JWT_PLACEHOLDERS = Set.of(
            "thisisaverysecretkeyforjwtsigningthatislongenough256bits",
            "changethistosecurekeyinproductionatleast32chars!",
            "your-jwt-secret-at-least-32-chars",
            "replace-with-at-least-32-random-characters",
            "changeme",
            "change-me",
            "secret",
            "password"
    );

    private static final Set<String> DEVELOPMENT_DB_PASSWORDS = Set.of(
            "admin", "pollpassword", "password", "postgres", "changeme", "change-me"
    );

    public ProductionConfigurationValidator(
            @Value("${spring.datasource.url:}") String databaseUrl,
            @Value("${spring.datasource.username:}") String databaseUsername,
            @Value("${spring.datasource.password:}") String databasePassword,
            @Value("${spring.kafka.bootstrap-servers:}") String kafkaBootstrapServers,
            @Value("${spring.data.redis.host:}") String redisHost,
            @Value("${spring.data.redis.password:}") String redisPassword,
            @Value("${app.jwt.secret:}") String jwtSecret) {

        require("SPRING_DATASOURCE_URL", databaseUrl);
        require("SPRING_DATASOURCE_USERNAME", databaseUsername);
        require("SPRING_DATASOURCE_PASSWORD", databasePassword);
        require("KAFKA_BOOTSTRAP_SERVERS", kafkaBootstrapServers);
        require("REDIS_HOST", redisHost);
        require("REDIS_PASSWORD", redisPassword);
        rejectDevelopmentDatabasePassword(databasePassword);
        validateJwtSecret(jwtSecret);

        log.info("Production configuration validated for poll-service");
    }

    private static void validateJwtSecret(String secret) {
        require("JWT_SECRET", secret);
        if (secret.getBytes(StandardCharsets.UTF_8).length < 32) {
            throw new IllegalStateException("JWT_SECRET must be at least 32 bytes");
        }
        String normalized = secret.toLowerCase(Locale.ROOT);
        if (KNOWN_JWT_PLACEHOLDERS.contains(normalized)
                || normalized.startsWith("replace")
                || normalized.contains("change")
                || normalized.contains("placeholder")) {
            throw new IllegalStateException("JWT_SECRET must not be a known placeholder");
        }
    }

    private static void rejectDevelopmentDatabasePassword(String password) {
        if (DEVELOPMENT_DB_PASSWORDS.contains(password.toLowerCase(Locale.ROOT))) {
            throw new IllegalStateException(
                    "SPRING_DATASOURCE_PASSWORD must not use a development default");
        }
    }

    private static void require(String propertyName, String value) {
        if (!StringUtils.hasText(value)) {
            throw new IllegalStateException(
                    "Required production property is missing: " + propertyName);
        }
    }
}
