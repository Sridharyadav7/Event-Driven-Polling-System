package com.polling.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProductionConfigurationValidatorTest {

    private static final String VALID_JWT =
            "r8sT2vQ6mN4xK9pL7cW3zB5yH1jF0dG2aE6uI4oP8";
    private static final String VALID_DB_PASSWORD = "prod-db-password-9f3a7c";

    @Test
    void validProductionConfigurationStarts() {
        assertThatCode(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb?sslmode=require",
                "polluser",
                VALID_DB_PASSWORD,
                "kafka:9092",
                "redis",
                "prod-redis-password",
                VALID_JWT))
                .doesNotThrowAnyException();
    }

    @Test
    void missingDatabasePasswordFails() {
        assertThatThrownBy(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb",
                "polluser",
                "",
                "kafka:9092",
                "redis",
                "prod-redis-password",
                VALID_JWT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("SPRING_DATASOURCE_PASSWORD");
    }

    @Test
    void developmentDatabasePasswordFails() {
        assertThatThrownBy(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb",
                "polluser",
                "admin",
                "kafka:9092",
                "redis",
                "prod-redis-password",
                VALID_JWT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("development default");
    }

    @Test
    void shortJwtSecretFails() {
        assertThatThrownBy(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb",
                "polluser",
                VALID_DB_PASSWORD,
                "kafka:9092",
                "redis",
                "prod-redis-password",
                "too-short"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at least 32 bytes");
    }

    @Test
    void knownJwtPlaceholderFails() {
        assertThatThrownBy(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb",
                "polluser",
                VALID_DB_PASSWORD,
                "kafka:9092",
                "redis",
                "prod-redis-password",
                "ThisIsAVerySecretKeyForJWTSigningThatIsLongEnough256bits"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("known placeholder");
    }

    @Test
    void missingConnectionPropertyFails() {
        assertThatThrownBy(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb",
                "polluser",
                VALID_DB_PASSWORD,
                "",
                "redis",
                "prod-redis-password",
                VALID_JWT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("KAFKA_BOOTSTRAP_SERVERS");
    }
}
