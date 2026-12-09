package com.voteprocessor.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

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

    private static final Set<String> DEVELOPMENT_DB_PASSWORDS = Set.of(
            "admin", "pollpassword", "password", "postgres", "changeme", "change-me"
    );

    public ProductionConfigurationValidator(
            @Value("${spring.datasource.url:}") String databaseUrl,
            @Value("${spring.datasource.username:}") String databaseUsername,
            @Value("${spring.datasource.password:}") String databasePassword,
            @Value("${spring.kafka.bootstrap-servers:}") String kafkaBootstrapServers,
            @Value("${spring.data.redis.host:}") String redisHost,
            @Value("${spring.data.redis.password:}") String redisPassword) {

        require("SPRING_DATASOURCE_URL", databaseUrl);
        require("SPRING_DATASOURCE_USERNAME", databaseUsername);
        require("SPRING_DATASOURCE_PASSWORD", databasePassword);
        require("KAFKA_BOOTSTRAP_SERVERS", kafkaBootstrapServers);
        require("REDIS_HOST", redisHost);
        require("REDIS_PASSWORD", redisPassword);
        rejectDevelopmentDatabasePassword(databasePassword);

        log.info("Production configuration validated for vote-processor");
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
